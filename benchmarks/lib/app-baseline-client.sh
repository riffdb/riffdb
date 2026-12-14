# Common options for the Go, Python and TypeScript TicketDesk launchers.
# Parse connection flags here so the client never receives two conflicting URLs.
benchmark_client_options() {
    backend=both
    want_postgres=1
    want_riffdb=1
    filtered_args=()
    postgres_url=${RIFFDB_APP_BASELINE_POSTGRES_URL:-}
    while (($#)); do
        case "$1" in
            --backend) (($# >= 2)) || usage; backend=$2; shift ;;
            --backend=*) backend=${1#*=} ;;
            --postgres-url)
                (($# >= 2)) && [[ -n $2 && $2 != --* ]] || usage
                postgres_url=$2
                shift ;;
            --postgres-url=*) postgres_url=${1#*=}; [[ -n $postgres_url ]] || usage ;;
            *) filtered_args+=("$1") ;;
        esac
        shift
    done
    case "$backend" in
        postgres) want_riffdb=0 ;;
        riffdb) want_postgres=0 ;;
        both) ;;
        *) usage ;;
    esac
}

benchmark_client_postgres() {
    local language=$1 arg connections=100
    if ((!want_postgres)); then
        export RIFFDB_APP_BASELINE_POSTGRES_CONNECT_PATH=disabled
    elif [[ -n $postgres_url ]]; then
        export RIFFDB_APP_BASELINE_POSTGRES_CONNECT_PATH=external
        echo 'External PostgreSQL override (diagnostic only)' >&2
    else
        for arg in "${filtered_args[@]}"; do
            if [[ $arg == --load-concurrency-sweep ]]; then connections=200; fi
        done
        benchmark_pg_start "$repo_root/target/perf-db/app-baseline-$language" riffdb riffdb_app_baseline "$connections"
        export RIFFDB_APP_BASELINE_POSTGRES_CONNECT_PATH=native_loopback
        postgres_url=$benchmark_pg_url
        if [[ $language == golang ]]; then postgres_url+='?sslmode=disable'; fi
    fi
}
