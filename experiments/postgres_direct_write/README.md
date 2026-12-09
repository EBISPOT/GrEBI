# PostgreSQL relation files written from Rust: an experiment

Material for [issue 97](https://github.com/EBISPOT/GrEBI/issues/97), kept on this branch so that the work can be picked up. It is an experiment, not part of the pipeline: nothing here is built into the image, registered in `dataload/Cargo.toml` or run by CI, and the branch is not meant to be merged as it is.

The question was whether GrEBI could write its PostgreSQL database files itself instead of loading tables through a server with `COPY` and building every index with `CREATE INDEX`. What was found, on PostgreSQL 18.6 (the version in `ghcr.io/ebispot/grebi_combined:dev`):

- **A server reads relation files written outside it.** `pgdirect_toy` writes the heap, the visibility map and the loader's eight B-tree indexes of an edges table from the pipeline's COPY BINARY files. Put in place of empty relations the server created, they pass `pg_checksums`, `amcheck` and comparison with a `COPY FREEZE` load, and the index files are byte for byte the ones the server builds (`notes/swap_in_run2.log`, 6 million edges).
- **The catalogs need no server.** `initdb` and then `postgres --single` create the database, the extensions, the empty tables and every index the loader declares, and say where each relation's file goes (`notes/single_user_ddl.log`). Index builds in single-user mode are serial (`notes/single_user_index_build.log`).
- **Where the time of the load goes** on a synthetic graph, and what cheaper changes to the loader give: `REPORT.md`, sections 2 and 5.

`REPORT.md` is the full account: what each kind of relation needs, with the PostgreSQL source files the layouts come from, every measurement, and what was not verified.

## What is here

| | |
|---|---|
| `REPORT.md` | the findings |
| `pgdirect_toy/` | the writer: one source file, no dependencies. `pgdirect_toy OUT_DIR NCOLS file.pgbin ...` |
| `scripts/gen_synth.py` | synthetic table files of GrEBI's shape (edges, nodes with embeddings, blobs, autocomplete, one query table), in the format the `grebi_make_postgres_*` crates write |
| `scripts/pg_init.sh` | a scratch cluster with the settings `create_postgres.nf` builds with |
| `scripts/swap_in.sh`, `compare_files.py` | the writer's files put in place of relations the server created, and every check on them |
| `scripts/run_load.sh` | the real loader (`load_postgres.py`) on the synthetic files, timed |
| `scripts/time_indexes.py`, `concurrent_indexes.py`, `edges_only.sh` | the loader's own index statements timed one at a time, several at a time, and on a RAM disk with and without WAL |
| `scripts/single_user_ddl.sh`, `single_user_index_build.sh` | the catalogs made by `postgres --single`; how it builds indexes |
| `notes/` | the logs and timing tables the report quotes |

The notes, by what they record:

- `swap_in_run1.log`, `swap_in_run2.log`: the writer's files checked at 6 million edges (run 2 is the one reported). `swap_in_rerun_600k.log`: the same from this directory at 600,000 edges.
- `load_base2.log`, `load_base2g.log`, `load_base320.log`: whole runs of the loader, with 2 GB and 320 MB of `maintenance_work_mem`.
- `idx_base2g.tsv`, `idx_mwm320.tsv`, `idx_mwm64.tsv`, `idx_serial.tsv`: each index statement, at 2 GB, 320 MB and 64 MB, and without parallel workers. Columns: index, kind, table, bytes, seconds of each repetition.
- `idx_ram_build.tsv`, `idx_ram_replica.tsv`: the edge indexes on a RAM disk, with the build's settings and with WAL as a serving database has it.
- `idx_hnsw.tsv`, `idx_hnsw_ram.tsv`, `idx_mix.tsv`: the HNSW build by workers and memory, and alone against overlapped with other builds.
- `concurrent_indexes.log`: the edge index statements one, three and nine at a time.
- `single_user_ddl.log`, `single_user_index_build.log`: the two single-user checks.

## What the writer does and does not do

It writes, for an edges table of TEXT and TEXT[] columns: the heap as `COPY FREEZE` into a `fillfactor=100` table lays it out (frozen tuples, all-visible pages, page checksums, 1 GB segments), its visibility map, and the eight B-trees `load_postgres.py` declares on edges, including the partial ones and the ones with INCLUDE columns.

It does not write, and stops on: TOAST (a row over 8,160 bytes), NULL array elements, arrays of more than one dimension. It has no other table than edges, no `lower(name)` index, no bytea primary key, no GIN, trigram or HNSW index. It sorts every index's keys in memory. It is correct only for the C collation, which `initdb --no-locale` gives.

## Running it again

The commands below were run from this directory as they stand, at 600,000 edges. The defaults (6 million edges, 3 million nodes) make 16 GB of table files; everything the scripts write goes under `work/`, which git ignores. The image is the one the repository builds (`docker build -t ghcr.io/ebispot/grebi_combined:dev .` at the root).

```bash
cd experiments/postgres_direct_write
REPO=$(git rev-parse --show-toplevel)

# A container to run PostgreSQL in: this directory at /scratch, the checkout at /repo.
docker run -d --name pgdirect-pg --shm-size=16g -u $(id -u):$(id -g) \
    -v "$PWD":/scratch -v "$REPO":/repo:ro --entrypoint bash ghcr.io/ebispot/grebi_combined:dev \
    -c 'echo "grebi:x:$(id -u):$(id -g)::/tmp:/bin/bash" >> /etc/passwd; sleep infinity'
IN="docker exec pgdirect-pg"

# 1. Synthetic table files, into work/synth (E edges, M nodes, Q rows of a query table).
$IN /scratch/scripts/pg_init.sh gen
$IN env PGHOST=/tmp/pgsock_gen PGPORT=5433 PGUSER=grebi PGDATABASE=grebi \
    E=600000 M=300000 Q=300000 python3 /scratch/scripts/gen_synth.py
$IN pg_ctl -D /scratch/work/gen stop -m fast

# 2. The writer, on the host: 68 is the number of columns of the synthetic edges table.
(cd pgdirect_toy && cargo build --release)
pgdirect_toy/target/release/pgdirect_toy work/direct_edges 68 work/synth/postgres_edges_synth_00000?.pgbin

# 3. Its files in place of the server's empty relations, and the checks.
#    It leaves a cluster called "direct" running; stop it and remove work/direct before running it again.
$IN /scratch/scripts/swap_in.sh

# 4. The loader as it is, timed, in a cluster called "rerun" that it leaves running...
$IN /scratch/scripts/run_load.sh rerun
# ...and on that cluster the loader's index statements, one at a time and three at a time.
$IN bash -c 'cd /scratch/work/synth && export PGHOST=/tmp/pgsock_rerun PGPORT=5433 PGUSER=grebi PGDATABASE=grebi &&
    python3 /scratch/scripts/time_indexes.py /scratch/work/idx_rerun.tsv --only idx_edges &&
    python3 /scratch/scripts/concurrent_indexes.py 3 --only idx_edges'

# 5. The edges table alone on a RAM disk (the container's /dev/shm), with the build's settings.
$IN /scratch/scripts/edges_only.sh ram build

# 6. The catalogs without a server. These two start nothing that stays.
for s in single_user_ddl single_user_index_build; do
    docker run --rm --name pgdirect-single -u $(id -u):$(id -g) -v "$PWD":/scratch \
        --entrypoint bash ghcr.io/ebispot/grebi_combined:dev /scratch/scripts/$s.sh
done

# When done.
docker rm -f pgdirect-pg
rm -rf work
```

The scripts take the loader and its index statements from the checkout at `/repo`, so they time the loader as that checkout has it. `run_load.sh` and `edges_only.sh` leave their logs in `notes/`, under the name given (`load_rerun.log`, `idx_ram.tsv`).
