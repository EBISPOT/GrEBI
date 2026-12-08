# Design: fold `materialised_queries` into `query_templates`

Status: **implemented.** Stage 1 + Stage 2 are built; see
[Implementation status](#implementation-status) for exactly what landed, the final
YAML schema, and which templates are materialised vs kept live. The original
design rationale (from an investigation + a full materialisation-sizing experiment
on the 2026-07-08 `ebi_monarch_xspecies` snapshot, see
[Appendix A](#appendix-a-validated-materialisation-sizes)) is preserved below.

## Goal

Eliminate the separate `materialised_queries/` concept and make it a capability of
`query_templates/`. A query template should be able to be **materialised** —
precomputed into Postgres at dataload — so that at query time most templates are
served by a cheap indexed Postgres lookup instead of live Cypher.

## Why (motivation)

- Two parallel systems today (see [Current state](#current-state)) with **zero
  shared code** — duplicated formats, pipelines, serving, and UI. One concept is
  simpler to author and maintain.
- Live Cypher counts are the latency villain for the wide GWAS templates
  (measured 15–108 s cold; see the earlier perf work), and cold-cache tails are
  brutal (`disease_to_genes` first page 85 s cold → 0.2 s warm). Precomputed
  tables give flat, predictable latency and take Neo4j off the hot path.
- We now have **measured sizes** for materialising every template (Appendix A):
  almost all are ≤ ~13 M rows and build in minutes — materialisation is viable.

## Current state (what exists)

Two fully separate subsystems:

| aspect | `query_templates` | `materialised_queries` |
|---|---|---|
| definition | YAML on disk, `GREBI_QUERY_TEMPLATES_PATH` (rich: fragments, params, result_columns, examples, topics) | YAML in `materialised_queries/` (`cypher_query`, `run_for_subgraphs`, `uses_datasources`, `title`, `description`) |
| dataload | copied into release tarball only; **never precomputed** (`construct_release.nf:11,38`) | run at dataload (`run_queries.dockerpy`) → link → pgbin → table |
| storage | none (live) | Postgres `materialised_queries_{sg}` (`query_id TEXT, row_number INT, data JSONB`) |
| serving | live Cypher via `GrebiCypherRepo` (paginated + streamed CSV) | Postgres search `GrebiPostgresClient.searchMaterialisedQueryResults` (text/filter/facet over JSONB) |
| API | `/graphs/{g}/query_templates[/{id}]`, `/graphs/{g}/query/{id}[.csv]` | `/materialised_queries`, `/graphs/{g}/materialised_queries/{id}` |
| defs listed from | the repo (filesystem) | `graph_metadata.materialised_queries` JSON |
| UI | `/queries` — `QueryInterface`, param autocomplete via `param_opts`→`/search` | `/tables` — `MaterialisedQueryTable` + browsable `ResultsTable` |
| model | rich `QueryTemplate.java` / `.ts` | thin `{graph, id}` + freeform metadata |

### The generic, reusable dataload path

The dataload flow for a materialised query is mostly **generic** and can be reused
verbatim for template materialisation:

```
yaml (cypher_query)
  → run_queries.dockerpy         run Cypher vs Neo4j, one {id}.results.jsonl per query
  → grebi_link_results           enrich each row: add _refs (resolved node metadata),
                                  _node_ids, id (sha1 of the row) — so the UI renders
                                  results without re-querying
  → grebi_make_postgres_mat_queries   → PGCOPY binary (query_id, row_number, data JSONB)
  → load_postgres.py             CREATE TABLE materialised_queries_{sg} + COPY FREEZE
                                  + btree(query_id), btree(query_id,row_number)
  metadata branch:
  run_queries.dockerpy metadata (queries.json)
  → add_query_metadatas_to_graph_metadata.py   graph_metadata['materialised_queries'] = [...]
  download branch:
  {id}.results.jsonl + {id}.json
  → grebi_make_download_tables   query_results/{graph}/{id}.csv.gz and .parquet, the
                                  files a release publishes and the Tables tab links to
```

Key files: `dataload/07_run_queries/run_queries.dockerpy`,
`.../grebi_link_results/src/main.rs`, `.../add_query_metadatas_to_graph_metadata.py`,
`dataload/08_create_postgres/grebi_make_postgres_mat_queries/src/main.rs`,
`dataload/nextflow/processes/08_create_postgres/load_postgres.py:162-163,291-293`.
Yaml dir is hardwired to `$GREBI_HOME/materialised_queries` in
`dataload/scripts/dataload_*.sh` → `params.query_yamls_path` (`main.nf:37`).

## The hard part: materialisation is NOT "free the param"

**This is the crux and the most expensive lesson of the investigation.** Naively
materialising a parameterised template by removing the `{id: $param}` anchor and
counting the result set is wrong on two counts:

1. **Domain constraints live only in `param_opts`** (a UI autocomplete hint, fed to
   `/search`), not in the Cypher. Freeing the param lets the anchor roam the whole
   graph. Measured impact: `disease_to_processes` went from a faithful **178 k** rows
   to a bogus **20 M** because the freed `disease` matched non-disease nodes that
   happened to have process edges. Fix: constrain the freed node to its domain —
   a **label** for type roots (`hgnc:Gene`, `impc:MouseGene`, `biolink:ChemicalEntity`)
   or an **Id-indexed broad_match** for ontology-CURIE roots
   (`(:Id {id:'mondo:0000001'})<-[:sourceId]-(root)<-[:biolink:broad_match*0..1]-(var)`).
   (`biolink:broad_match` is a precomputed transitive closure, so a single `*0..1`
   hop reaches all ancestors.)

2. **Roll-up templates blow up if you enumerate the `_root`.** Templates like
   `gwas_by_cell_type` bind the queried node as `cl_root` and roll a base term up to
   it (`WHERE cl_term = cl_root OR (cl_term)->broad_match->(cl_root)`), with the
   **base term (`cl_term`), not `cl_root`, in the `DISTINCT`**. Freeing `cl_root` and
   keeping the roll-up makes it enumerate all 6,172 cells and regenerate every
   `(gene, cl_term, trait, snp)` row once per cell-type ancestor — a quadratic
   intermediate that `DISTINCT` then throws away. Result: **12 h timeout** even on a
   256 GB-heap node. The correct materialisation **keys on the base term and drops
   the `_root` enumeration**, constraining the base term to its domain directly:

   ```cypher
   // WRONG (my first transform): enumerate cl_root, roll cl_term up to it → 12h timeout
   // RIGHT: key on cl_term, do the cell-closure at SERVING time
   MATCH (cl_term)-[:`biolink:broad_match`*0..1]->(dr)-[:sourceId]->(:Id {id:'cl:0000000'})
   MATCH (cl_term)<-[r:(...)]-(matched_trait)
   ... WITH DISTINCT cl_term, trait, snp, gene, study, or_or_beta, edge_id RETURN count(*)
   ```

   Same query, base-keyed: **1.47 M rows in ~2–13 min** instead of 12 h. Confirmed
   for all four fan-outs (Appendix A).

**General principle: materialise by keying on the base node the row is *about*
(`specific_disease`, `cl_term`, `location`), constrain it to its `param_opts`
domain, and do the ancestor/descendant closure at SERVING time** (in Postgres,
using the precomputed `broad_match` closure) — never by enumerating the queried
`_root` and expanding the closure into storage.

3. **Per-param `ORDER BY … LIMIT` silently goes global when you free the param.**
   `gwas_trait_to_mouse_models_via_embeddings` (the "embeddings" query — note its
   KNN is *precomputed* `ols_top_k:matches` edges, not a live vector search) does a
   **per-trait** top-K: `... ORDER BY emb_dist ASC LIMIT $n_embedding_candidates`.
   Freeing `trait_id` turns that into a single **global** top-50 across all traits —
   wrong semantics *and* a giant global sort — plus `trait` (no `param_opts`) roamed
   all 95 M nodes → 12 h timeout. The fix is the same family as the fan-outs:
   constrain `trait` to its domain (the GWAS traits) and do the top-K **per trait in
   a correlated subquery**:
   ```cypher
   MATCH (:`gwas:SNP`)-[:`gwas:associated_with`]->(trait) WITH DISTINCT trait
   CALL (trait) {
     MATCH (trait)-[emb:`ols_top_k:matches`]->(any_term)
     WITH any_term, toFloat(emb.`ols_top_k:distance`[0]) AS emb_dist ORDER BY emb_dist ASC LIMIT 50
     WITH any_term, emb_dist WHERE "Ontologies.mp" IN any_term.`grebi:datasources`
     WITH any_term AS mp_phenotype ORDER BY emb_dist ASC LIMIT 5 RETURN mp_phenotype
   }
   ... downstream ...
   ```
   Result: **18,015 rows in ~50 min** on the weak dev box (minutes on codon) — a
   third instance of "don't naively free the param," and it removes the last
   supposed exception. When a template has a per-param `LIMIT`, the materialise
   derivation must wrap it in a `CALL (key) { … }` subquery, not just substitute the
   root.

## The resolution: one body, the param is a closure root (no second Cypher)

The two lessons above do **not** mean a materialisable template needs a separate
`materialise` query. They mean the template should be authored in a **canonical
base-keyed form** where the `SourceId` param is expressed as the *closure root* of
the base column:

```cypher
MATCH (cl_term)-[:`biolink:broad_match`*0..1]->(x)-[:sourceId]->(:Id {id: $cell_type_id})
... rest of the body, keyed on cl_term ...
WITH DISTINCT cl_term, trait, snp, gene, study, or_or_beta, edge_id RETURN ...
```

This single body yields all three modes by only changing what `$cell_type_id`
binds to:

- **Live** — `$cell_type_id` = the queried cell. (`(base)-[:broad_match*0..1]->…->(:Id{queried})`
  = "base is the queried node or a descendant of it" — exactly today's semantics.)
- **Materialise** — substitute `$cell_type_id` = the `param_opts` domain root
  (`cl:0000000`). Run once, store keyed on `cl_term`. **Auto-derived — a literal
  substitution, no hand-written second query.**
- **Serve materialised** — given queried `C`, Postgres filters
  `data->'cell_type'->>'id' = ANY(descendants(C))` using the precomputed closure.

For **type-label** params (`hgnc:Gene`, `impc:MouseGene`, `biolink:ChemicalEntity`)
the base has no closure — the param is an exact match on a labelled node, so live =
`(gene:\`hgnc:Gene\`)-[:sourceId]->(:Id{$gene_id})` and materialise = `(gene:\`hgnc:Gene\`)`
(domain = the label). Same "substitute the root" mechanic.

### It is also *faster* live — measured

The unified base-keyed form isn't a performance compromise for the live path; it's a
**win**. Head-to-head on the snapshot for `gwas_by_cell_type`, single param, count query:

| queried cell | today's form (anchor + `subclass_of\|broad_match` rollup) | unified base-keyed form |
|---|--:|--:|
| leukocyte (high fan-out) | 398,142 in **25.1 s** | 398,142 in **12.3 s** |
| platelet | 48,383 in 2.8 s | 48,383 in 2.7 s |

Identical results; ~2× faster on the heavy case (the unified form goes straight
through the single precomputed `broad_match` closure hop instead of an intermediate
`cl_root` + a `subclass_of` alternative). **So rewriting the roll-up templates to the
base-keyed form is a standalone live-latency improvement — independent of
materialisation.**

**Consequence for this design:** no per-template second Cypher. The work is a
**one-time rewrite** of the parameterised templates into the canonical base-keyed /
param-as-closure-root form (Appendix B has the four hard ones), after which
materialise is a mechanical root-substitution and serving is a closure filter.

## Target architecture

One YAML format in `query_templates/`. A template is one of three kinds:

1. **Live parameterised** (unchanged): fragments + params, served via Cypher.
2. **Standalone materialised** (= today's `materialised_queries`): a `cypher_query`
   with no params; always precomputed; served as a browsable table.
3. **Materialised parameterised** (the end goal): a parameterised template authored
   in the canonical base-keyed form and flagged `materialise`. Its live body doubles
   as the materialise query (root-substituted); precomputed and served from Postgres
   with closure-at-query-time; falls back to live Cypher if not built.

### Unified YAML schema (superset)

```yaml
# --- always ---
title: ...
description: ...
graphs: [ebi_monarch_xspecies]
topics: [...]

# --- live parameterised (kinds 1 & 3) ---
question: "What [genes]{gene} are associated with {disease_id}?"
cypher_match_fragment: |- ...
cypher_return_fragment: |- ...
cypher_count_fragment: |- ...
params: [ {param_id, param_name, param_type, param_default?, param_opts?} ]
result_columns: [ {column_id, column_type, optional?} ]
examples: [ {title, params} ]

# --- materialisation (kinds 2 & 3), optional ---
materialise: true                      # opt in (or auto per the rule below)
run_for_subgraphs: [impc_x_gwas]       # from mat queries (optional)
uses_datasources: [IMPC, GWAS]         # display only (optional)

# per-param: which result column the param filters, and the closure direction.
# For a parameterised template authored in the canonical base-keyed form this is
# mostly derivable from param_opts (ontology-CURIE root => descendants of a base
# column; type-label root => exact match), but declare it explicitly to be safe:
params:
  - param_id: cell_type_id
    ...
    filters_column: cell_type          # the base column this param constrains
    closure: descendants               # descendants | ancestors | exact
```

Notes:
- **No separate `materialise.cypher`.** The materialise query is the template's own
  (canonical base-keyed) body with each param's closure root substituted by its
  `param_opts` domain root — a mechanical substitution done by the pipeline. Kind 2
  (standalone) is the degenerate case: no params, so the body *is* the materialise
  query.
- The auto-materialise rule from the original proposal — "one param without a
  default and no `materialise: false`" — can gate *whether* a template is
  materialised, but it only works once templates are in the canonical form (else it
  recreates the blow-up). So: rewrite to canonical form first, then the rule is safe.
- A **build-size budget** must gate the pipeline (refuse/warn above N M rows) so a
  new template can't silently 10× the dataload (Appendix A shows the range).

## Implementation plan

### Stage 1 — unify the concept (fold standalone mat queries in) — ~1 day, low risk

Satisfies the literal ask ("get rid of materialised_queries") without the hard
serving work.

Dataload:
- Move `materialised_queries/hello_world.yaml`, `impc_x_gwas.yaml` into
  `query_templates/` as **standalone-materialised** templates (`materialise.cypher`
  = the old `cypher_query`; carry `run_for_subgraphs`, `uses_datasources`).
- Point the `run_materialised_queries` step at `query_templates/`, selecting only
  templates that have a `materialise` block (skip live-only templates). Update
  `run_queries.dockerpy` to read `template['materialise']['cypher']` and honour
  `run_for_subgraphs`. Everything downstream (link → pgbin → `materialised_queries_{sg}`
  → `graph_metadata`) is unchanged.
- Update the yaml-dir wiring in `dataload/scripts/dataload_*.sh` (`GREBI_QUERY_YAMLS_PATH`)
  to point at `query_templates` (or drop it — reuse the templates path).
- Delete `materialised_queries/`.

Webapp:
- `/tables` list + serving is unchanged on the backend (still reads
  `graph_metadata.materialised_queries` + the `materialised_queries_{sg}` table).
  Only the *source* of the definitions changed (now authored in `query_templates/`),
  which is transparent to the API.
- Optional: fix the `MaterialisedQueryTable.tsx` GitHub link (currently hardcoded to
  `materialised_queries/{id}.yaml`) to point at the new template path.

Result: one authoring dir, one pipeline entry, `materialised_queries/` gone.
Parameterised templates still served live.

### Stage 2 — materialise parameterised templates + serve from Postgres — multi-day

The user's end goal ("don't do cypher at query time for most templates").

Prerequisite (one-time):
- **Rewrite the parameterised templates into the canonical base-keyed /
  param-as-closure-root form.** This is also a live-latency improvement (2× on the
  `gwas_by_cell_type` stress case — see above), so it's worth doing regardless. The
  four roll-up templates are the main work (Appendix B); the disease-anchored ones
  just need the `param_opts` domain baked into the anchor.

Dataload:
- For each materialised template, derive the materialise query by substituting each
  param's closure root with its `param_opts` domain root, then run it through the
  same link→pgbin→table path. The serving key column(s) are already present in the
  stored `data` (the base node is a result column).
- Enforce the build-size budget.

Serving (the **new** component — closure-at-query-time):
- New endpoint / branch that, given a materialised parameterised template + a param
  value P, returns the stored rows whose serving-key column is in `closure(P)`
  (descendants or self, via the precomputed `broad_match` closure available in
  Postgres as node properties / an edges table). Concretely: resolve P → its
  descendant base-node ids → `SELECT data FROM materialised_queries_{sg} WHERE
  query_id = ... AND data->key->>'id' = ANY(descendant_ids)` (+ paging, the same
  text/filter/facet machinery already in `searchMaterialisedQueryResults`).
- Route the existing `/graphs/{g}/query/{id}` and `.csv` endpoints to the Postgres
  path when a built materialisation exists, else fall back to `GrebiCypherRepo`.
- Counts become `count(*)` over the filtered rows — flat and cheap (kills the
  15–108 s live count problem).

UI:
- The `/queries` interactive UI can stay identical (it just calls the same
  `/query/{id}` endpoint, now Postgres-backed). Optionally merge `/tables` and
  `/queries` sections since they become one concept.

### Also worth doing (from the perf work, orthogonal but related)

- **Bake the `param_opts` domain into the template Cypher** (a label for type roots,
  a `broad_match` filter for ontology roots) so the live query is robust to direct
  API calls and materialisation is trivial. The four `gwas_by_gene_*` /
  `gene_to_diseases` templates were already given the `(gene:\`hgnc:Gene\`)` label
  (behaviour-preserving — verified). See the perf review.
- **Counts-only precompute** for any template too big to fully materialise: store one
  integer per param value (cheap), which alone kills the live-count latency.

## Migration / compatibility

- `graph_metadata.materialised_queries` stays as the list source in Stage 1, so the
  API and `/tables` UI need no change. The `/materialised_queries` array-nesting
  "botched dataload" hack (`GrebiApi.java:265-269`) can be removed once rebuilt.
- The MCP resource `grebi://query_templates` and the docs/snapshot integration tests
  (`test_query_templates.nf`) should be extended to cover materialised templates.
- One snapshot detail: the dev/experiment snapshots predate a datasource-tag rename
  (`OLS.*` → `Ontologies.*`); templates use the new `Ontologies.*`. Not relevant to
  this refactor except when testing against old snapshots.

## Open questions

1. Do we merge the `/tables` and `/queries` UI sections, or keep "browsable table"
   vs "interactive query" as two presentations of one underlying concept?
2. Per-param `closure` direction (descendants / ancestors / exact) and the
   `filters_column` it targets — mostly derivable from `param_opts`, but declare and
   validate per template.
3. Build-size budget threshold and what happens on exceed (skip + warn, or fail).
4. The two gene↔disease association tables dedup small (`gene_to_diseases` 270 k;
   `disease_to_genes` pending) but take **hours** to build (125 M-edge scans). Fine
   to materialise, but the dataload cost is real — consider whether they need a
   `materialise: false` or a cheaper build path. (The embeddings query is **no longer
   an exception** — it materialises at 18 k, see Lesson 3.)

---

## Implementation status

Both stages are implemented. `materialised_queries/` is gone; every template is
precomputed unless it opts out with `materialise: false`.

### Final YAML schema

```yaml
# --- always ---
title: ...
description: ...
graphs: [ebi_monarch_xspecies]     # (parameterised only; standalone uses run_for_subgraphs)
topics: [...]

# --- parameterised: fragments + params (materialised unless materialise: false) ---
question: ...
cypher_match_fragment: |- ...
cypher_return_fragment: |- ...
cypher_count_fragment: |- ...
params: [...]
result_columns: [...]
examples: [...]
matrix:                             # optional: the axes its matrix view opens with
  rows: exposure                    #   two result columns: GraphNodeId, string or DatasourceList
  columns: trait
  cells: distinct:study             #   count (the default), distinct:<column> or sum:<column>

# --- standalone materialised (kind 2): a body with no params ---
result_columns: [...]               # required: they define its typed storage table
materialise:
  cypher: |-  RETURN ...            # the query to run (was cypher_query)
  run_for_subgraphs: [impc_x_gwas]  # optional; absent => every subgraph
  uses_datasources: [IMPC, GWAS]    # display only

# --- parameterised: its own body doubles as the materialise query ---
params:
  - param_id: cell_type_id
    param_name: Cell Type
    param_type: SourceId
    values_under: 'cl:0000000'      # value space: this node or a broad_match descendant
  # values_with_type: 'hgnc:Gene'   # ...or: any node carrying this type label
  # (neither)                       # ...or: unconstrained
materialise:                # optional settings block; absent = materialised with defaults
  budget_rows: 15000000     # per-template row budget override
  allow_empty: true         # a template that may legitimately build no rows

# --- opting out: served live via Cypher, never precomputed ---
materialise: false
```

Every template is materialised unless it says `materialise: false`; there is no
other mode (the old `mode:` key, including `counts_only`, is rejected). A
template with no params and no `materialise.cypher` has nothing to materialise
and must say `materialise: false`.

`matrix:` is a hint for the matrix view of the template (the pivot of its rows
over two result columns that `/query/{id}/matrix` serves, the **Matrix** link of
its query page and `<grebi-matrix>`): the two columns and the cell the view
opens with when its address or the element names none. They are the `rows`,
`columns` and `cells` of the endpoint and are held to its rules; a hint that
breaks them is dropped when the template is loaded, with an error in the log,
and the view falls back to the template's first two node or string columns,
counting rows. Nothing is built for it: the matrix is computed from the
template's table when it is asked for. An API from before the matrix view does
not know the key and, as with any key it does not know, skips the whole
template: give a template a hint only once every instance that reads the
templates has been updated.

Each SourceId parameter declares **only its value space** (`values_under` /
`values_with_type` / neither). Everything else is derived
(`dataload/07_run_queries/grebi_materialise.py`):

- **filters_column** — the result column the parameter constrains at serving —
  is the param_id minus its `_id` suffix, validated against `result_columns`.
- **matching** follows from the anchor's shape in the match fragment:
  closure-root form `(base)-[:broad_match*0..1]->(x)-[:sourceId]->(:Id {id: $p})`
  serves *descendants* (stored base = queried node or a descendant); a bare
  anchor `(base)-[:sourceId]->(:Id {id: $p})` serves *exact*. The body is the
  declaration, so the two cannot disagree. Guard: the variable returned
  `AS <filters_column>` must be the anchored variable — a template returning a
  separate roll-up variable under that alias (the old reversed-broad_match
  style) is rejected; rewrite it in closure-root form.

**Derivation (no separate materialise Cypher).** At dataload each param's Id
anchor is rewritten so the base ranges over its whole value space:

- `values_under` + closure-root anchor — substitute `$p` → the root CURIE literal.
- `values_under` + bare anchor — wrap the anchor into
  `-[:broad_match*0..1]->(__p_dom)-[:sourceId]->(:Id {id: 'root'})`.
- `values_with_type` (or no values at all) — drop the anchor, hop included; the
  base keeps its type label (e.g. `(gene:\`hgnc:Gene\`)`, required to match
  `values_with_type`) or, unconstrained, whatever the rest of the body allows.

Remaining non-SourceId params are substituted with their `param_default`. The
derived query is validated (no unbound `$params`; the derived filter column is a
real result column) before it runs. A build-size budget gates parameterised
templates (fail unless `GREBI_MATERIALISE_BUDGET_OVERRIDE=true`); standalone
queries are budgeted only if they set `materialise.budget_rows`. Opt a template
out entirely with `materialise: false` — then it is served live via Cypher.

### Storage (typed per-query tables)

Each materialised query — parameterised and standalone alike — gets its own typed
table `matq_{sg}_{query_id}` (truncated + 8-char sha1 suffix only past Postgres's
63-byte identifier limit; the name is computed once at materialise time and
recorded in the metadata, never re-derived). The physical schema is derived from
`result_columns` by `grebi_make_postgres_mat_queries`:

- `GraphNodeId` → `"<col>_nid" TEXT` (the base node's id, graph prefix
  stripped; btree-indexed when it is a closure filter column) +
  `"<col>_name" TEXT`
- `DatasourceList` → `"<col>" TEXT[]`; `float` → `double precision`;
  `string`/`EdgeId` → `TEXT`
- plus `row_number INT` and `payload BYTEA` — the row's exact linked JSON,
  served verbatim so the response shape is independent of the typed projection.

The writer emits `.columns`/`.indexes` DDL sidecars alongside the pgbin (like the
nodes/edges writers); `load_postgres.py` builds the tables and indexes from them.

### Download tables (the files of a release)

Every materialised query is also published whole, as `query_results/{graph}/{id}.csv.gz`
and `query_results/{graph}/{id}.parquet` (`grebi_make_download_tables`, from the same
`{id}.results.jsonl` and metadata as the Postgres table). The Tables tab of the UI
links to them on the FTP and lists them from `/api/v1/graphs/{graph}/tables`.

The files have the columns of the query's CSV export: a `GraphNodeId` column is
`"<col>_id"` and `"<col>_label"`, and `EdgeId` columns are left out. The identifier
is not the node id the Postgres table stores. A node stands for every identifier
merged into it, and a node column says which it is about in its `id_prefixes`, most
wanted first:

```yaml
result_columns:
  - column_id: disease
    column_type: GraphNodeId
    id_prefixes: ['mondo:', 'efo:', 'doid:', 'orpha:']
```

The node is named by the first of its identifiers with the first of those prefixes
it has an identifier for; then by a list of preferred prefixes shared with the API
(`PREFERRED_ID_PREFIXES`); then by its node id. Without `id_prefixes` a disease that
is also a phenotype comes out as its HP id, `hp:` being preferred to `mondo:` in that
list: in the Sept 2026 build that was 37–85% of the rows of a disease column. The
API's CSV export of a query names nodes by the same rule.

### Serving (closure-at-query-time, metadata-driven)

Serving reads its directives — table, columns, per-param `filters_column` +
closure semantics — from the query's entry as it was built (`MaterialisedBuild`),
not from the deployed YAML, so it always matches the stored rows even when
the templates have moved on since the table was built. The entries are the rows
of the `graph_queries` table, one per query, loaded with the query tables; the
API composes `materialised_templates` and `materialised_queries` from them and
reads them again every `GREBI_GRAPH_QUERIES_POLL_SECONDS`, so a table loaded
between dataloads (see "Updating the queries without a dataload" in
`deploying.md`) is served without a restart. A database loaded before
`graph_queries` existed has the entries in lists inside `graph_metadata`, and is
served from those. Metadata without a `table` (a pre-typed-table build) falls
back to live Cypher.

`GrebiPostgresClient.searchMaterialisedParameterised` resolves the queried value P
to the set of node ids in its closure — P plus its `biolink:broad_match`
descendants (or just P for `exact`) via partial broad_match indexes on
`edges_{sg}`, ~0.2s even for an ontology root's ~80k nodes — then keeps the
stored rows where `"<col>_nid" = ANY(node ids)` (btree). A node is in the
closure exactly when its clique ids overlap the closure's curies, so this is
equivalent to the curie-array overlap older builds used (`closure_key` absent in
their metadata; still served that way) without the ~360k-curie expansion an
ontology root needed. Counts are `count(*)` over the filtered rows (flat, cheap).
`GrebiApi.serveQueryTemplate` routes `/query/{id}` and `.csv`
to Postgres when a build exists in `graph_metadata.materialised_templates`, else
falls back to live Cypher.

### Faceting + free-text (materialised only)

Because the rows sit in an indexed Postgres table, the materialised path can offer
two things the live Cypher path can't do cheaply over a streamed result:

- **Facets** — a top-N value breakdown (`GROUP BY`) for each result column marked
  `facet: true`, over the closure-filtered rows. The extraction depends on the
  column type: `unnest("<col>")` for a `DatasourceList`, `"<col>_name"` for a
  `GraphNodeId`, the typed column for a `string`.
  Counted however many rows match, and capped at `FACET_MAX_VALUES` per column.
  The breakdown of a column over its whole table, which is what a query shows
  before anything narrows it, is counted once and kept until a load of queries
  changes the tables. Returned in the page's `facetFieldToCounts`.
- **Free-text** — an optional `q=` narrows the closure-filtered rows
  (`convert_from(payload,'UTF8') ILIKE %q%`), and is reflected in the facets,
  counts, paging and CSV.

Both are served only from the materialised Postgres path; live templates ignore
`q` and return no facets. The `/queries` UI shows the facet
breakdown and the filter box only for materialised templates.

### What is materialised

Everything, by default. The API reports it per template as `materialised` (the
UI shows the free-text filter on those); a template's rows come from Postgres
once a dataload has built its table, and from live Cypher until then.

- **Standalone** (`materialise.cypher`, browsable `/tables`): `hello_world_tester`,
  `impc_x_gwas`.
- **Parameterised**: every other real template.
- **`materialise: false`** (live): only test fixtures — `hello_world` and the
  `test/test_gwas_*` templates.

The four Appendix B roll-ups were rewritten to the canonical base-keyed form (single
`biolink:broad_match` hop, `_root` enumeration dropped); the gwas gene templates were
given the behaviour-preserving `(gene:\`hgnc:Gene\`)` label.

### Testing

- `dataload/07_run_queries/test_grebi_materialise.py` — unit tests for the derivation
  transforms, plus a smoke pass over every real template (no unbound `$params`,
  valid `filters_column`).
- `webapp/.../MaterialisedClosureServingTest.java` — exercises the real
  `GrebiPostgresClient` closure serving against a live Postgres (descendants /
  ancestors / exact, unknown-node, text filter, prefix stripping).
  Skipped unless `GREBI_TEST_POSTGRES=true`.
- `query_templates/test/test_ubergraph_subtypes.yaml` — a parameterised materialised
  template scoped to the `test_ubergraph` E2E subgraph (which has a real
  `biolink:broad_match` closure). It exercises the full Nextflow→Neo4j→Postgres path
  in CI: the pipeline derives its materialise query, runs it, stores the rows, and
  records the build in `graph_metadata.materialised_templates`. Its derived and live
  queries were verified against a Neo4j reconstructed from the committed
  `test_ubergraph` snapshot (root A → subtypes {A,B,C,D}; B → {B,C,D}). The
  `materialised_templates` metadata is a stable serving descriptor (id / mode /
  params, no run-dependent counts), so its api snapshot entry is deterministic.
- The E2E api snapshots were updated for the renamed standalone tester, the new
  `materialised_templates` key, and the test_ubergraph fixture entry.

---

## Appendix A: validated materialisation sizes

Measured on the 2026-07-08 `ebi_monarch_xspecies` snapshot (94.9 M nodes, 1.09 B
edges). "constrained" = domain-constrained; fan-outs use the base-keyed form.

| template | rows | build | note |
|---|--:|--:|---|
| materialised_queries/hello_world | 1 | 1 s | |
| hello_world | 8 | 18 s | test graph |
| mouse_gene_to_opentargets | 0 | 1 s | `otar:*` edges absent in snapshot |
| disease_to_exposures | 78,587 | 38 s | |
| disease_to_treatments | 254,786 | 18 s | |
| disease_to_processes | 178,261 | 3 s | was 20 M unconstrained (domain fix) |
| disease_to_locations | 498,428 | 4 s | was 1.9 M unconstrained |
| disease_to_phenotypes | 429,958 | 12 min | was 1.17 M unconstrained |
| gwas_by_drugs_indicated_for_disease | 21,387 | 38 s | |
| chebi_to_metabolights | 365,080 | 2.7 min | already label-constrained |
| phenotype_to_diseases | 4,852,669 | 33 s | no domain constraint (correct) |
| gwas_by_pathway | 668,454 | 8 min | |
| gwas_traits_reported_different | 797,294 | 5 min | |
| gwas_by_gene_and_cell_type | 1,254,623 | 94 s | **base-keyed** (was 12 h timeout) |
| gwas_by_cell_type | 1,471,331 | 13 min | **base-keyed** (was 12 h timeout) |
| gwas_by_disease_location | 6,651,462 | 11 min | **base-keyed** (was 12 h timeout) |
| gwas_by_location | 12,869,019 | 20 min | **base-keyed** (was 12 h timeout) |
| gwas_by_gene_and_disease | 3,753,465 | 47 min | |
| gwas_by_gene_and_location | 8,067,406 | 72 min | |
| gene_to_diseases | 270,229 | 4.7 h | 125 M-edge scan dedups to 270 k |
| disease_to_genes | TBD | — | 125 M-edge table (running) |
| gwas_trait_to_mouse_models_via_embeddings | 18,015 | ~50 min† | per-trait subquery fix (was 12 h timeout); †weak dev box |

Takeaway: **every template materialises.** Most in seconds-to-minutes at ≤ ~13 M
rows; the gene↔disease association tables dedup to surprisingly small sizes
(`gene_to_diseases` 270 k) despite 125 M-edge scans (hours to build); and even the
embeddings KNN materialises (18 k) once the trait domain is constrained and the
top-K is done per-trait. **No genuine "can't materialise" exception remains.**

## Appendix B: canonical base-keyed forms (the hard four)

These are the rewritten bodies. In each, the param's closure root is what varies:
bind it to the queried value for **live** serving, or to the `param_opts` domain
root (shown) for **materialise**. Validated as counts on the snapshot (drop the
`_root` enumeration; constrain the base term to its domain). See
the experiment at `/nfs/production/parkinso/spot/jmcl/grebi_query_timings` on codon
(`queries.jsonl` holds the exact bodies; `logs/results.tsv` the results). Reproduce
`RETURN count(*)` → materialise by swapping to the template's `RETURN DISTINCT ...`.

- `gwas_by_cell_type`: key on `cl_term`, `MATCH (cl_term)-[:biolink:broad_match*0..1]->(dr)-[:sourceId]->(:Id {id:'cl:0000000'})`, drop `cl_root`.
- `gwas_by_location`, `gwas_by_disease_location`: key on `location`, constrain to `uberon:0001062`, drop `location_root`.
- `gwas_by_gene_and_cell_type`: `(gene:\`hgnc:Gene\`)` + key on `cl_term` constrained to `cl:0000000`, drop `cl_root`.
