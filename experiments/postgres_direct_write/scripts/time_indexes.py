#!/usr/bin/env python3
"""
Time each index statement of the real loader on an already-loaded scratch
cluster: for every statement create_indexes_for_subgraph() would run for the
subgraph, drop the index, run the statement REPS times (dropping in between)
and record every wall time. The statements are taken from load_postgres.py
itself (run_index_statements is intercepted), so they are the loader's, not a copy.

  time_indexes.py OUT.tsv [--reps 3] [--mwm 2GB] [--workers N] [--only REGEX]
                  [--set "name=value" ...]

--workers N  does what the loader's --parallel-workers does (ALTER TABLE ... SET
             (parallel_workers = N) and max_parallel_maintenance_workers = N);
             without it the planner picks, as in the local build.
Inside pgdirect-pg, with PGHOST etc. pointing at the cluster; cwd = the table files.
"""
import argparse, os, re, subprocess, sys, time
sys.path.insert(0, os.environ.get("REPO", "/repo") + "/dataload/nextflow/processes/08_create_postgres")
import load_postgres as lp

ap = argparse.ArgumentParser()
ap.add_argument("out")
ap.add_argument("--reps", type=int, default=3)
ap.add_argument("--mwm", default="")
ap.add_argument("--workers", type=int, default=0)
ap.add_argument("--only", default="")
ap.add_argument("--set", action="append", default=[])
ap.add_argument("--sg", default="synth")
args = ap.parse_args()

captured = {}
def capture(sg, stmts, tables, psql_base, parallel_workers, maintenance_work_mem):
    captured["stmts"], captured["tables"] = stmts, tables
lp.run_index_statements = capture
lp.create_indexes_for_subgraph(args.sg, f"postgres_nodes_columns_{args.sg}_000000.txt")
stmts = captured["stmts"]
with open(f"matq_{args.sg}_q1.indexes") as f:
    stmts += [l.strip() for l in f if l.strip()]

def psql(sql):
    p = subprocess.run(["psql", "-v", "ON_ERROR_STOP=1", "-q"], input=sql, text=True, capture_output=True)
    if p.returncode != 0:
        sys.exit("psql failed: " + p.stderr[:2000] + "\n" + sql)
    return p.stderr

prefix = ""
if args.mwm:
    prefix += f"SET maintenance_work_mem = '{args.mwm}';\n"
if args.workers:
    prefix += f"SET max_parallel_maintenance_workers = {args.workers};\n"
    for t in captured["tables"] + [f'"matq_{args.sg}_q1"']:
        psql(f"ALTER TABLE {t} SET (parallel_workers = {args.workers});")
for s in args.set:
    prefix += f"SET {s};\n"

with open(args.out, "a") as out:
    out.write(f"# {time.strftime('%FT%T')} reps={args.reps} mwm={args.mwm or '(server)'} workers={args.workers or '(planner)'} set={args.set}\n")
    for stmt in stmts:
        m = re.match(r'CREATE INDEX "([^"]+)" ON "([^"]+)" (?:USING (\w+))?', stmt)
        if m:
            name, table, am = m.group(1), m.group(2), m.group(3) or "btree"
            drop = f'DROP INDEX IF EXISTS "{name}";'
        else:
            m = re.match(r'ALTER TABLE "([^"]+)" ADD PRIMARY KEY', stmt)
            table = m.group(1); name, am = f"{table}_pkey", "btree"
            drop = f'ALTER TABLE "{table}" DROP CONSTRAINT IF EXISTS "{name}";'
        if args.only and not re.search(args.only, name):
            continue
        times, notices = [], ""
        for _ in range(args.reps):
            psql(drop)
            t0 = time.time()
            notices = psql(prefix + stmt)
            times.append(time.time() - t0)
        size = subprocess.run(["psql", "-At", "-c", f"select pg_relation_size('\"{name}\"')"], text=True, capture_output=True).stdout.strip()
        note = "NOTICE:" + " ".join(notices.split())[:160] if notices.strip() else ""
        line = f"{name}\t{am}\t{table}\t{size}\t" + "\t".join(f"{t:.2f}" for t in times) + f"\t{note}"
        print(line, flush=True)
        out.write(line + "\n")
if args.workers:
    for t in captured["tables"] + [f'"matq_{args.sg}_q1"']:
        psql(f"ALTER TABLE {t} RESET (parallel_workers);")
