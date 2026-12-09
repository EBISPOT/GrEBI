#!/bin/bash
set -Eeuo pipefail

NEO_MEM=$1

export HEAP_SIZE=$NEO_MEM
export JAVA_OPTS="--add-modules jdk.incubator.vector --add-opens=java.base/java.nio=ALL-UNNAMED -Xms$NEO_MEM -Xmx$NEO_MEM"
export NEO4J_dbms_memory_transaction_total_max=0
export NEO4J_dbms_memory_transaction_max=0

function get_nodes {
    for f in ./neo_nodes_*
    do
        echo -n "--nodes=$f "
    done
}


function get_edges {
    for f in ./neo_edges_*
    do
        echo -n "--relationships=$f "
    done
}


# Parse memory value to MB and scale read buffer to fit in heap
NEO_MEM_NUM=$(echo "$NEO_MEM" | sed -E 's/[^0-9]//g')
case "$NEO_MEM" in
  *[gG]) NEO_MEM_MB=$(( NEO_MEM_NUM * 1024 )) ;;
  *)     NEO_MEM_MB=$NEO_MEM_NUM ;;
esac
THREADS=$(nproc)
# read-buffer-size * threads must fit well within heap; use 1/4 of heap divided by threads
# Cap at 256 MB to avoid integer overflow in Neo4j's Java int parsing
READ_BUF_MB=$(( NEO_MEM_MB / 4 / THREADS ))
if [ "$READ_BUF_MB" -lt 1 ]; then READ_BUF_MB=1; fi
if [ "$READ_BUF_MB" -gt 256 ]; then READ_BUF_MB=256; fi

neo4j-admin database import full \
    $(get_nodes) \
    $(get_edges) \
    --ignore-empty-strings=true \
    --array-delimiter="U+001F" \
    --threads=$THREADS \
    --max-off-heap-memory=$NEO_MEM \
    --verbose \
    --read-buffer-size=${READ_BUF_MB}m

sleep 5

neo4j start
sleep 20

echo Creating neo4j indexes...

cypher-shell -a neo4j://127.0.0.1:7687 --non-interactive -f /opt/grebi_dataload/06_create_neo_db/cypher/ic_scores_1.cypher
sleep 20
cypher-shell -a neo4j://127.0.0.1:7687 --non-interactive -f /opt/grebi_dataload/06_create_neo_db/cypher/ic_scores_2.cypher
sleep 20
cypher-shell -a neo4j://127.0.0.1:7687 --non-interactive -f /opt/grebi_dataload/06_create_neo_db/cypher/create_indexes.cypher

echo Creating neo4j indexes done

sleep 20
neo4j stop

sleep 20
ls -hl $NEO4J_HOME/run

# The import gives every property that is an array, or a string too long for
# its property record, records of its own in the array or the string store:
# 128 bytes each, 8 of them a header. Every GrEBI property is an array, most of
# one short value that many nodes and edges have (a datasource, a type, the id
# of a source), so the store is mostly the same few values again and padding
# after them: in the December 2026 build of ebi_monarch_xspecies the array
# store was 1,049 GB of a 1,431 GB store, under half of its bytes data, and of
# the arrays sampled one in ten was a value not already seen (issue 96).
#
# grebi_optimise_neo writes the two stores again with each value once, and
# points every property that has it at that one copy. Neo4j reads the result
# as it reads any store, and every query answers as before. It must not write
# to it: taking a value from one node (removing the property, setting another)
# frees the records the others still point at. So this is the last thing done
# to the store, after the scores and the indexes, whatever they come to write;
# and from here on the store is read-only.
if [ "${GREBI_NEO4J_OPTIMISE:-true}" = "true" ]; then
    grebi_optimise_neo --database "$NEO4J_HOME/data/databases/neo4j"

    # Neo4j is started on what was written, once, while the store can still be
    # written to: it makes the two stores' files of free ids again, and a
    # store it cannot open or read is found here, not by whoever is sent it.
    neo4j start
    for _ in $(seq 1 360); do
        if cypher-shell -a neo4j://127.0.0.1:7687 --non-interactive "RETURN 1" > /dev/null 2>&1; then break; fi
        sleep 5
    done
    cypher-shell -a neo4j://127.0.0.1:7687 --non-interactive --format plain \
        'MATCH (n:GraphNode) WITH n LIMIT 100000 RETURN count(n) AS nodes_read, count(n.`grebi:datasources`) AS with_datasources'
    neo4j stop
    sleep 5

    # The store goes out with its own conf (it is a whole Neo4j home), so that
    # is where it says it is for reading only: a Neo4j started on it refuses
    # writes. The web stack and the runs of the materialised queries start
    # theirs on a copy of this conf. Neo4j rejects a conf that has a setting
    # twice.
    if ! grep -q '^server.databases.read_only=' "$NEO4J_HOME/conf/neo4j.conf"; then
        cat >> "$NEO4J_HOME/conf/neo4j.conf" <<'CONF'

# GrEBI: this database is for reading only. Each array and long string in it
# is stored once, for all the nodes and relationships that have it
# (grebi_optimise_neo), and a write that removed or replaced such a value on
# one of them would take it from the others. See READ_ONLY.txt beside conf/.
server.databases.read_only=neo4j
CONF
    fi
    cat > "$NEO4J_HOME/READ_ONLY.txt" <<'NOTE'
This Neo4j database is for reading only.

GrEBI builds it with neo4j-admin import and then rewrites its array and string
stores so that each value is stored once, however many nodes and relationships
have it (grebi_optimise_neo, in the GrEBI repository under
dataload/06_create_neo_db). That is what makes it a fraction of the size the
import wrote, and Neo4j reads it as it reads any other store: every query
answers as it would have.

It must not be written to. A property whose value is shared does not own the
records the value is in: removing the property, or setting it to something
else, frees those records for every other node and relationship that has the
same value, and what they then return is undefined. Adding nodes,
relationships and properties does no harm in itself, but Neo4j cannot be told
to allow that and refuse the rest.

So conf/neo4j.conf sets server.databases.read_only=neo4j, and a Neo4j started
on this directory refuses writes. Leave that setting in place, and carry it
over if the data directory is put under another Neo4j's conf.

To have a graph that can be changed, copy the data into a new database through
Neo4j (for example export it with Cypher or APOC and import that): a new
database stores each value for itself. Copying the files, or neo4j-admin dump
and load, copies the sharing with them.
NOTE
fi

# Neo4j's own check of the whole store, when asked for: the end to end tests
# ask, so that a Neo4j that makes something else of what grebi_optimise_neo
# wrote is found there. It reads every record, which a real store is too big
# for.
if [ "${GREBI_NEO4J_CHECK:-false}" = "true" ]; then
    neo4j-admin database check neo4j --report-path="$NEO4J_HOME/logs"
fi
