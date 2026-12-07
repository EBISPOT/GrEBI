# Sourced by the tasks of queries.nf that need the database.
#
# The database of an environment is a server (the PG* variables, as for
# populate_external_postgres) or, where there is none (a release unpacked on a
# laptop, the end to end tests), the PostgreSQL data directory of the release,
# which this starts for the length of the task, as create_postgres does.
#
#   use_database <data directory, or empty for the server of PG*>
use_database() {
    local data="$1"
    if [ -z "$data" ]; then
        : "${PGHOST:?PGHOST must be set, or a PostgreSQL data directory given (--postgres_data)}"
        return 0
    fi
    data=$(readlink -f "$data")
    if ! getent passwd "$(id -u)" > /dev/null 2>&1; then
        echo "grebi:x:$(id -u):$(id -g):PostgreSQL:/tmp:/bin/bash" >> /etc/passwd
    fi
    # The directory is this task's while it runs: the stack holds the same
    # lock while its PostgreSQL does (webapp/combined_start_postgres.sh). A
    # postmaster.pid says nothing between containers, so it is the lock that
    # keeps two servers off one directory. The server started below keeps the
    # descriptor, and with it the lock, until it stops.
    exec 9> "$(dirname "$data")/.$(basename "$data").lock"
    if ! flock -n 9; then
        echo "ERROR: $data is in use: its stack is running, or another update of its queries. Stop it first." >&2
        return 1
    fi
    local sock=/tmp/pg_sock_$$
    mkdir -p "$sock"
    chmod 0700 "$data"
    rm -f "$data/postmaster.pid"
    trap "pg_ctl -D '$data' stop -m fast >/dev/null 2>&1 || true" EXIT
    pg_ctl -D "$data" -l "$PWD/postgres.log" -w start -o "-p 5433 -k $sock -c listen_addresses=''" > /dev/null || {
        cat "$PWD/postgres.log" >&2
        return 1
    }
    export PGHOST="$sock" PGPORT=5433 PGUSER=grebi PGDATABASE=grebi
}
