# Shared by the timed comparators. Source this from a Bash launcher with
# errexit and register benchmark_pg_stop in its EXIT trap before startup.
benchmark_pg_data=
benchmark_pg_url=

benchmark_pg_tool() {
    local tool=$1
    shift
    if [[ -n ${PG_LIB_DIR:-} ]]; then
        LD_LIBRARY_PATH="$PG_LIB_DIR" "$benchmark_pg_bin/$tool" "$@"
    else
        "$benchmark_pg_bin/$tool" "$@"
    fi
}

benchmark_pg_sql() {
    benchmark_pg_tool psql -X -v ON_ERROR_STOP=1 -d "$benchmark_pg_url" "$@"
}

benchmark_pg_stop() {
    [[ -n $benchmark_pg_data ]] || return 0
    if [[ -f $benchmark_pg_data/postmaster.pid ]]; then
        benchmark_pg_tool pg_ctl -D "$benchmark_pg_data" -w -t 60 -m fast stop >/dev/null || return 1
    fi
    # Only the mktemp child belongs to this invocation.
    rm -rf -- "$benchmark_pg_data" || return 1
    benchmark_pg_data=
    benchmark_pg_url=
}

benchmark_pg_start() {
    local root=$1 role=$2 database=$3 connections=$4 version=${5:-19} buffers=${6:-128MB}
    local tool password observed
    [[ -z $benchmark_pg_data && $role =~ ^[a-z_]+$ && $database =~ ^[a-z_]+$ ]] || return 1
    [[ $connections =~ ^[0-9]+$ && $buffers =~ ^[0-9]+MB$ ]] || return 1
    if [[ -n ${PG_BIN_DIR:-} ]]; then
        benchmark_pg_bin=$PG_BIN_DIR
    elif command -v initdb >/dev/null; then
        benchmark_pg_bin=$(dirname "$(command -v initdb)")
    else
        benchmark_pg_bin=$(pg_config --bindir 2>/dev/null || true)
    fi
    for tool in postgres initdb pg_ctl psql pg_isready; do
        if [[ $benchmark_pg_bin != /* || ! -x $benchmark_pg_bin/$tool ]]; then
            echo "Native PostgreSQL $version required. Set PG_BIN_DIR to the server bin directory (missing $tool)." >&2
            return 1
        fi
    done
    observed=$(LC_ALL=C benchmark_pg_tool postgres --version) || return 1
    if [[ $observed != "postgres (PostgreSQL) $version."* && $observed != "postgres (PostgreSQL) $version" && $observed != "postgres (PostgreSQL) $version "* ]]; then
        echo "Native PostgreSQL $version required. Check PG_BIN_DIR." >&2
        return 1
    fi
    mkdir -p -- "$root"
    root=$(cd "$root" && pwd -P)
    benchmark_pg_data=$(mktemp -d "$root/pg.XXXXXXXX")
    benchmark_pg_port=$(python3 -c 'import socket
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    print(sock.getsockname()[1])')
    password=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
    benchmark_pg_tool initdb -D "$benchmark_pg_data" -U "$role" \
        --locale=C.UTF-8 --encoding=UTF8 --auth=scram-sha-256 --pwfile=/dev/stdin \
        --no-instructions <<<"$password" >/dev/null
    cat >>"$benchmark_pg_data/postgresql.conf" <<EOF
listen_addresses = '127.0.0.1'
port = $benchmark_pg_port
unix_socket_directories = ''
fsync = on
synchronous_commit = on
full_page_writes = on
shared_buffers = $buffers
max_connections = $connections
work_mem = 4MB
timezone = 'UTC'
EOF
    benchmark_pg_tool pg_ctl -D "$benchmark_pg_data" -l "$benchmark_pg_data/server.log" -t 60 -w start >/dev/null
    benchmark_pg_url="postgresql://$role:$password@127.0.0.1:$benchmark_pg_port/postgres"
    if [[ $database != postgres ]]; then
        benchmark_pg_sql -qc "CREATE DATABASE $database"
        benchmark_pg_url="${benchmark_pg_url%/*}/$database"
    fi
    observed=$(benchmark_pg_sql -Atc "SELECT current_setting('data_directory'), current_setting('fsync'),
        current_setting('full_page_writes'), current_setting('synchronous_commit'), current_setting('max_connections')")
    if [[ $observed != "$benchmark_pg_data|on|on|on|$connections" ]]; then
        echo "PostgreSQL directory, durability or connection limit mismatch" >&2
        return 1
    fi
    printf 'Native PostgreSQL on loopback (%s)\n' "$(benchmark_pg_tool postgres --version)" >&2
}
