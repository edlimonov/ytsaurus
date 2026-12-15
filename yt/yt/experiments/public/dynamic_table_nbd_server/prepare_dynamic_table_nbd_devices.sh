#!/usr/bin/env bash

set -euo pipefail

usage() {
    cat <<'EOF'
Create a dynamic table for persistent NBD devices and format every device as ext4.

Usage:
  prepare_dynamic_table_nbd_devices.sh --yes-format --table-path PATH [options]

Required:
  --yes-format                 Confirm that mkfs.ext4 may destroy existing data.
  --table-path PATH            Dynamic table used as block storage.

Device options:
  --task-name NAME             Device-id prefix (default: dynamic_table_nbd_test).
  --job-count N                Prepare job cookies 0 ... (N-1) (default: 1).
  --volume-id ID               Append /ID to each device id for a path-mounted
                               NBD volume (default: no suffix, legacy root NBD).
  --size BYTES                 Size of every device (default: 1073741824).
  --block-size BYTES           Backend block size (default: 4096).
  --read-batch-size N          Read batch size (default: 16).
  --write-batch-size N         Write batch size (default: 16).
  --max-cached-block-count N   Block cache capacity (default: 1024).

YT/server options:
  --cluster-user USER          YT user for the server (default: current user).
  --yt-cli PATH                YT CLI (default: yt).
  --server-bin PATH            dynamic_table_nbd_server binary.
  --tablet-cell-bundle NAME    Bundle assigned to a newly created table
                               (default: sys).
  --server-ready-timeout SEC   Export registration timeout (default: 120).

NBD options:
  --transport tcp|unix         Temporary server transport (default: tcp).
  --nbd-host HOST              TCP host for nbd-client (default: 127.0.0.1).
  --nbd-port PORT              TCP port (default: 10809).
  --socket-path PATH           Unix socket path (default: a /tmp path).
  --nbd-device PATH            Local kernel NBD device (default: /dev/nbd0).
  --nbd-client-extra-args STR  Extra nbd-client arguments (default: -g).

The script is intentionally destructive for the selected device ids. Run it only
once when provisioning new devices; ordinary job restarts only reattach them.
For path-mounted volumes with different sizes, run it once per volume id and
pass that volume's disk_space as --size each time.
EOF
}

die() {
    echo "Error: $*" >&2
    exit 1
}

yson_escape() {
    local value=$1
    value=${value//\\/\\\\}
    value=${value//\"/\\\"}
    value=${value//$'\n'/\\n}
    value=${value//$'\r'/\\r}
    printf '%s' "$value"
}

YT_CLI=yt
TABLE_PATH=
TASK_NAME=dynamic_table_nbd_test
JOB_COUNT=1
VOLUME_ID=
DEVICE_SIZE=1073741824
BLOCK_SIZE=4096
READ_BATCH_SIZE=16
WRITE_BATCH_SIZE=16
MAX_CACHED_BLOCK_COUNT=1024
CLUSTER_USER=${USER:-$(id -un)}
SERVER_BIN=
TABLET_CELL_BUNDLE=sys
TRANSPORT=tcp
NBD_HOST=127.0.0.1
NBD_PORT=10809
SOCKET_PATH=
NBD_DEVICE=/dev/nbd0
NBD_CLIENT_EXTRA_ARGS=-g
SERVER_READY_TIMEOUT=120
YES_FORMAT=false

while (($#)); do
    case "$1" in
        --yes-format) YES_FORMAT=true; shift ;;
        --table-path) TABLE_PATH=${2:?missing value for --table-path}; shift 2 ;;
        --task-name) TASK_NAME=${2:?missing value for --task-name}; shift 2 ;;
        --job-count) JOB_COUNT=${2:?missing value for --job-count}; shift 2 ;;
        --volume-id) VOLUME_ID=${2:?missing value for --volume-id}; shift 2 ;;
        --size) DEVICE_SIZE=${2:?missing value for --size}; shift 2 ;;
        --block-size) BLOCK_SIZE=${2:?missing value for --block-size}; shift 2 ;;
        --read-batch-size) READ_BATCH_SIZE=${2:?missing value for --read-batch-size}; shift 2 ;;
        --write-batch-size) WRITE_BATCH_SIZE=${2:?missing value for --write-batch-size}; shift 2 ;;
        --max-cached-block-count) MAX_CACHED_BLOCK_COUNT=${2:?missing value for --max-cached-block-count}; shift 2 ;;
        --cluster-user) CLUSTER_USER=${2:?missing value for --cluster-user}; shift 2 ;;
        --yt-cli) YT_CLI=${2:?missing value for --yt-cli}; shift 2 ;;
        --server-bin) SERVER_BIN=${2:?missing value for --server-bin}; shift 2 ;;
        --tablet-cell-bundle) TABLET_CELL_BUNDLE=${2:?missing value for --tablet-cell-bundle}; shift 2 ;;
        --transport) TRANSPORT=${2:?missing value for --transport}; shift 2 ;;
        --nbd-host) NBD_HOST=${2:?missing value for --nbd-host}; shift 2 ;;
        --nbd-port) NBD_PORT=${2:?missing value for --nbd-port}; shift 2 ;;
        --socket-path) SOCKET_PATH=${2:?missing value for --socket-path}; shift 2 ;;
        --nbd-device) NBD_DEVICE=${2:?missing value for --nbd-device}; shift 2 ;;
        --nbd-client-extra-args) NBD_CLIENT_EXTRA_ARGS=${2-}; shift 2 ;;
        --server-ready-timeout) SERVER_READY_TIMEOUT=${2:?missing value for --server-ready-timeout}; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) die "unknown argument: $1" ;;
    esac
done

[[ "$YES_FORMAT" == true ]] || die "refusing to run mkfs.ext4 without --yes-format"
[[ -n "$TABLE_PATH" ]] || die "--table-path is required"
[[ "$TRANSPORT" == tcp || "$TRANSPORT" == unix ]] || die "--transport must be tcp or unix"

make_device_id() {
    local job_cookie=$1
    local device_id="${TASK_NAME}/${job_cookie}"
    if [[ -n "$VOLUME_ID" ]]; then
        device_id="${device_id}/${VOLUME_ID}"
    fi
    printf '%s' "$device_id"
}

for value_name in JOB_COUNT DEVICE_SIZE BLOCK_SIZE READ_BATCH_SIZE WRITE_BATCH_SIZE MAX_CACHED_BLOCK_COUNT SERVER_READY_TIMEOUT; do
    value=${!value_name}
    [[ "$value" =~ ^[0-9]+$ ]] || die "$value_name must be a non-negative integer"
done
((JOB_COUNT > 0)) || die "--job-count must be positive"
((DEVICE_SIZE > 0)) || die "--size must be positive"
((BLOCK_SIZE > 0)) || die "--block-size must be positive"
((MAX_CACHED_BLOCK_COUNT > 0)) || die "--max-cached-block-count must be positive"
((DEVICE_SIZE % BLOCK_SIZE == 0)) || die "--size must be divisible by --block-size"
if [[ "$TRANSPORT" == tcp ]]; then
    [[ "$NBD_PORT" =~ ^[0-9]+$ ]] && ((NBD_PORT > 0 && NBD_PORT <= 65535)) || die "invalid --nbd-port"
fi

if [[ -z "$SERVER_BIN" ]]; then
    SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
    SERVER_BIN="${SCRIPT_DIR}/dynamic_table_nbd_server"
fi
if [[ -z "$SOCKET_PATH" ]]; then
    SOCKET_PATH="/tmp/dynamic-table-nbd-${$}.sock"
fi

for command in "$YT_CLI" "$SERVER_BIN" sudo nbd-client mkfs.ext4 blockdev; do
    if [[ "$command" == */* ]]; then
        [[ -x "$command" ]] || die "executable not found: $command"
    else
        command -v "$command" >/dev/null || die "command not found: $command"
    fi
done
[[ -b "$NBD_DEVICE" ]] || die "$NBD_DEVICE is not a block device (load the nbd kernel module first)"

CONFIG_PATH=$(mktemp /tmp/dynamic-table-nbd-config.XXXXXX.yson)
SERVER_LOG=$(mktemp /tmp/dynamic-table-nbd-server.XXXXXX.log)
SERVER_PID=
NBD_CONNECTED=false

cleanup() {
    local status=$?
    trap - EXIT INT TERM
    if [[ "$NBD_CONNECTED" == true ]]; then
        sudo nbd-client -d "$NBD_DEVICE" >/dev/null 2>&1 || true
    fi
    if [[ -n "$SERVER_PID" ]]; then
        kill "$SERVER_PID" >/dev/null 2>&1 || true
        wait "$SERVER_PID" >/dev/null 2>&1 || true
    fi
    [[ "$TRANSPORT" != unix ]] || rm -f -- "$SOCKET_PATH"
    echo "Generated dynamic_table_nbd_server config was left at: $CONFIG_PATH"
    echo "dynamic_table_nbd_server log was left at: $SERVER_LOG"
    exit "$status"
}
trap cleanup EXIT INT TERM

TABLE_EXISTS=$("$YT_CLI" exists "$TABLE_PATH")
TABLE_EXISTS=${TABLE_EXISTS//[[:space:]]/}
if [[ "$TABLE_EXISTS" != %true && "$TABLE_EXISTS" != true ]]; then
    echo "Creating dynamic table $TABLE_PATH"
    "$YT_CLI" create table "$TABLE_PATH" --attributes \
        '{dynamic=%true;schema=<strict=%true;unique_keys=%true>[{name=device_id;type=int64;sort_order=ascending};{name=block_id;type=int64;sort_order=ascending};{name=block_payload;type=string}]}'
    echo "Setting tablet cell bundle $TABLET_CELL_BUNDLE"
    "$YT_CLI" set "${TABLE_PATH}/@tablet_cell_bundle" "\"$(yson_escape "$TABLET_CELL_BUNDLE")\""
else
    echo "Using existing table $TABLE_PATH"
fi

TABLET_STATE=$("$YT_CLI" get "${TABLE_PATH}/@tablet_state" 2>/dev/null || true)
TABLET_STATE=${TABLET_STATE//[[:space:]]/}
if [[ "$TABLET_STATE" != '"mounted"' && "$TABLET_STATE" != mounted ]]; then
    echo "Mounting dynamic table $TABLE_PATH"
    "$YT_CLI" mount-table "$TABLE_PATH" --sync
fi

# Plain `--format yson` may emit binary YSON, which cannot be embedded into this
# textual config. Explicitly request text YSON.
CLUSTER_CONNECTION=$("$YT_CLI" get //sys/@cluster_connection --format '<format=text>yson')

{
    printf '{\n'
    printf '    cluster_user = "%s";\n' "$(yson_escape "$CLUSTER_USER")"
    printf '    cluster_connection = %s;\n' "$CLUSTER_CONNECTION"
    printf '    nbd_server = {\n'
    if [[ "$TRANSPORT" == tcp ]]; then
        printf '        internet_domain_socket = {port = %s; max_backlog_size = 1000;};\n' "$NBD_PORT"
    else
        printf '        unix_domain_socket = {path = "%s"; max_backlog_size = 1000;};\n' "$(yson_escape "$SOCKET_PATH")"
    fi
    printf '        thread_count = 2;\n'
    printf '    };\n'
    printf '    dynamic_table_block_devices = {\n'
    for ((job_index = 0; job_index < JOB_COUNT; ++job_index)); do
        device_id=$(make_device_id "$job_index")
        printf '        "%s" = {\n' "$(yson_escape "$device_id")"
        printf '            size = %s;\n' "$DEVICE_SIZE"
        printf '            block_size = %s;\n' "$BLOCK_SIZE"
        printf '            read_batch_size = %s;\n' "$READ_BATCH_SIZE"
        printf '            write_batch_size = %s;\n' "$WRITE_BATCH_SIZE"
        printf '            max_cached_block_count = %s;\n' "$MAX_CACHED_BLOCK_COUNT"
        printf '            table_path = "%s";\n' "$(yson_escape "$TABLE_PATH")"
        printf '        };\n'
    done
    printf '    };\n'
    printf '    thread_count = 2;\n'
    printf '}\n'
} >"$CONFIG_PATH"

echo "Generated dynamic_table_nbd_server config: $CONFIG_PATH"
echo "Starting dynamic_table_nbd_server"
"$SERVER_BIN" --config "$CONFIG_PATH" >"$SERVER_LOG" 2>&1 &
SERVER_PID=$!

echo "Waiting for NBD exports to be registered"
deadline=$((SECONDS + SERVER_READY_TIMEOUT))
for ((job_index = 0; job_index < JOB_COUNT; ++job_index)); do
    device_id=$(make_device_id "$job_index")
    registration="Registered device (Name: ${device_id},"
    until grep -Fq -- "$registration" "$SERVER_LOG"; do
        kill -0 "$SERVER_PID" 2>/dev/null || die "dynamic_table_nbd_server exited; check $SERVER_LOG"
        ((SECONDS < deadline)) || die "timed out waiting for export $device_id; check $SERVER_LOG"
        sleep 0.2
    done
done

read -r -a NBD_EXTRA_ARGS <<<"$NBD_CLIENT_EXTRA_ARGS"
for ((job_index = 0; job_index < JOB_COUNT; ++job_index)); do
    device_id=$(make_device_id "$job_index")
    echo "Formatting $device_id on $NBD_DEVICE"

    if [[ "$TRANSPORT" == tcp ]]; then
        sudo nbd-client "${NBD_EXTRA_ARGS[@]}" "$NBD_HOST" "$NBD_PORT" -N "$device_id" "$NBD_DEVICE"
    else
        sudo nbd-client "${NBD_EXTRA_ARGS[@]}" -u "$SOCKET_PATH" -N "$device_id" "$NBD_DEVICE"
    fi
    NBD_CONNECTED=true

    actual_size=$(sudo blockdev --getsize64 "$NBD_DEVICE")
    if [[ "$actual_size" != "$DEVICE_SIZE" ]]; then
        die "unexpected NBD device size for $device_id: expected $DEVICE_SIZE, got $actual_size; check $CONFIG_PATH and $SERVER_LOG"
    fi

    sudo mkfs.ext4 -F "$NBD_DEVICE"
    sync
    sudo nbd-client -d "$NBD_DEVICE"
    NBD_CONNECTED=false
done

echo "Prepared $JOB_COUNT persistent ext4 device(s) in $TABLE_PATH"
