#!/usr/bin/env python3
"""
The cheap alternative to one-at-a-time index builds: the loader's own index
statements, run J at a time in separate sessions (each build may still use
parallel workers). Drops the indexes first, then times the whole set.

  concurrent_indexes.py J [--only REGEX] [--mwm 2GB] [--workers N] [--reps 2]

Inside pgdirect-pg, PGHOST etc. set, cwd = the table files.
"""
import argparse, os, re, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, os.environ.get("REPO", "/repo") + "/dataload/nextflow/processes/08_create_postgres")
import load_postgres as lp

ap = argparse.ArgumentParser()
ap.add_argument("jobs", type=int)
ap.add_argument("--only", default="")
ap.add_argument("--mwm", default="")
ap.add_argument("--workers", type=int, default=0)
ap.add_argument("--reps", type=int, default=2)
ap.add_argument("--sg", default="synth")
args = ap.parse_args()

got = {}
lp.run_index_statements = lambda sg, stmts, *a: got.update(stmts=stmts)
lp.create_indexes_for_subgraph(args.sg, f"postgres_nodes_columns_{args.sg}_000000.txt")

def name_and_drop(stmt):
    m = re.match(r'CREATE INDEX "([^"]+)"', stmt)
    if m:
        return m.group(1), f'DROP INDEX IF EXISTS "{m.group(1)}";'
    t = re.match(r'ALTER TABLE "([^"]+)" ADD PRIMARY KEY', stmt).group(1)
    return f"{t}_pkey", f'ALTER TABLE "{t}" DROP CONSTRAINT IF EXISTS "{t}_pkey";'

stmts = [s for s in got["stmts"] if not args.only or re.search(args.only, name_and_drop(s)[0])]
prefix = (f"SET maintenance_work_mem = '{args.mwm}';\n" if args.mwm else "") + \
         (f"SET max_parallel_maintenance_workers = {args.workers};\n" if args.workers else "")

def psql(sql):
    p = subprocess.run(["psql", "-v", "ON_ERROR_STOP=1", "-q"], input=sql, text=True, capture_output=True)
    if p.returncode != 0:
        sys.exit("psql failed: " + p.stderr[:1000])

def run(stmt):
    t0 = time.time()
    psql(prefix + stmt)
    return name_and_drop(stmt)[0], time.time() - t0

for rep in range(args.reps):
    for s in stmts:
        psql(name_and_drop(s)[1])
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=args.jobs) as ex:
        each = list(ex.map(run, stmts))
    wall = time.time() - t0
    print(f"J={args.jobs} mwm={args.mwm or '(server)'} workers={args.workers or '(planner)'} {len(stmts)} statements: wall {wall:.1f} s; "
          f"sum of statement times {sum(t for _, t in each):.1f} s; slowest {max(each, key=lambda x: x[1])[0]} {max(t for _, t in each):.1f} s", flush=True)
