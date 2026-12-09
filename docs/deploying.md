
# Deploying GrEBI

GrEBI is [open source on GitHub](https://github.com/EBISPOT/GrEBI) under the Apache 2.0 license. It is maintained by the [Samples, Phenotypes, and Ontologies (SPOT)](https://www.ebi.ac.uk/spot/) team at [EMBL-EBI](https://www.ebi.ac.uk/).

The GrEBI dataload is implemented as a containerised [Nextflow](https://www.nextflow.io/) pipeline, with data processing in a combination of small Rust programs and Python scripts. The GrEBI stack (API, MCP server, website) is implemented in Java and TypeScript/React, and can run in various containerised configurations (single Docker container, Docker compose, or Kubernetes).


## Loading data into GrEBI

The GrEBI Nextflow pipeline takes about 15 minutes on an M3 MacBook Air to build the `dismech` graph with ~80k nodes and ~3 million edges, or a day on the EBI HPC to build the `ebi_monarch_xspecies` graph with >50 million nodes and >1 billion edges.

## Downloads and Ingests

GrEBI datasources are defined in YAML files in the [`configs/datasource_configs`](https://github.com/EBISPOT/GrEBI/tree/dev/configs/datasource_configs) directory. For example, [`otar_disease_phenotype.yaml`](https://github.com/EBISPOT/GrEBI/blob/dev/configs/datasource_configs/otar/otar_disease_phenotype.yaml) defines a datasource to import disease-phenotype associations from the Open Targets platform:

```yaml
id: OpenTargets
enabled: true
description: "Disease-to-phenotype associations derived from the Open Targets evidence pipeline"
download:
  - dest: otar/disease_phenotype/
    sources:
    - https://ftp.ebi.ac.uk/pub/databases/opentargets/platform/latest/output/disease_phenotype/disease_phenotype.parquet
ingests:
  - globs: ["otar/disease_phenotype/*.parquet"]
    command: '
    cat $GREBI_INGEST_FILENAME |
    grebi_parquet2jsonl |
    grebi_nodes2edges --from-field disease --to-field phenotype --edge-type biolink:has_phenotype |
    grebi_transform_jsonl
        --json-inject-type biolink:Disease
        --json-inject-key-prefix otar:
        '
```

The `download` section defines which files are needed, and where to download them. Each file can have multiple sources and the pipeline will try each source in turn (for example, many of the datasources have both an NFS path used on the EBI HPC and a URL to fall back on when running elsewhere).

The `ingests` section defines preprocessing needed before the file is loaded into GrEBI.

### Catalogue-driven downloads

Use `download_manifests` when an upstream resource publishes a catalogue of
studies or files that changes over time. Instead of maintaining the file list
in YAML, provide a small resource-specific program that turns that catalogue
into ordinary download entries. This is an opt-in GrEBI mechanism; existing
`download` entries still work and can be combined with discovered entries.

The flow is: retrieve catalogue, generate file list, download the listed files,
then ingest the selected local files. The generator discovers what to download;
it does not download the study files or produce graph nodes itself.

#### Configure your datasource

This illustrative configuration assumes you implement an `example.py` catalogue
generator and a separate ingest parser. Replace the example paths and URLs with
your resource's locations:

```yaml
id: ExampleResource
enabled: true
description: "Example catalogue-driven datasource"
download_manifests:
  - dest: example/downloads.json
    sources:
      - /nfs/ftp/public/example/catalogue.json
      - https://example.org/data/catalogue.json
    command: >-
      python3 "$GREBI_DATALOAD_HOME/00_download/example.py"
      --source-root /nfs/ftp/public/example/studies
      --source-root https://example.org/data/studies
      -- "$GREBI_DOWNLOAD_FILENAME"
ingests:
  - globs: ["example/studies/*.tsv"]
    download_manifest: example/downloads.json
    command: >-
      python3 "$GREBI_DATALOAD_HOME/01_ingest/example.py"
      -- "$GREBI_INGEST_FILENAME"
```

The two similarly named settings have different roles:

| Setting | Meaning |
| --- | --- |
| `download_manifests` | A list of catalogue-discovery jobs in the datasource config. |
| `download_manifests[].sources` | Alternative locations of the **upstream catalogue**, tried in order. These are not the study-file locations. |
| `download_manifests[].command` | A command that reads the local catalogue and writes a generated download list to stdout. |
| `download_manifests[].dest` | Where to save that **generated list**, relative to this subgraph's download directory. Destinations must be unique across the subgraph's discovery jobs. |
| `ingests[].download_manifest` | The generated list that restricts the files this ingest may use. It must match the discovery job's `dest`. |

The discovery command runs in a Nextflow task directory with
`GREBI_DOWNLOAD_FILENAME` pointing to the retrieved local catalogue and
`GREBI_DATALOAD_HOME` pointing to the checkout's `dataload` directory. Do not
assume its working directory is the repository root. `--source-root` is an
argument implemented by the example generator, not a special Nextflow setting;
your generator can define its own arguments.

#### Write the catalogue generator

Put your generator in `dataload/00_download/`. The
[Expression Atlas generator](../dataload/00_download/expression_atlas.py) is a
small working example: it validates accession IDs, selects baseline RNA-seq
studies and derives three required filenames per study.

Your program must write one **nonempty JSON array**, not JSON Lines, to stdout.
For example, one entry could be:

```json
[
  {
    "dest": "example/studies/STUDY-1.tsv",
    "sources": [
      "/nfs/ftp/public/example/studies/STUDY-1.tsv",
      "https://example.org/data/studies/STUDY-1.tsv"
    ]
  }
]
```

Each entry needs a `dest` and a nonempty list of string `sources`. Destinations
are relative to the subgraph's download directory, must contain only letters,
digits, underscores, dots, hyphens and slashes, and must not be absolute or
contain a `..` path component. Local source paths may be absolute or relative
to `GREBI_HOME`; remote sources are URLs. Validate upstream IDs before using
them in paths, and emit entries in a stable order.

Write progress messages to stderr so they do not corrupt the JSON. Exit nonzero
on malformed or unexpectedly empty catalogues instead of silently omitting
data. An empty generated array is rejected by the workflow. Include companion
metadata files as well as the files matched by the ingest glob.

Generated entries are merged with static `download` entries by destination;
local sources are tried before URLs. They use the existing parallel download
tasks, fallback handling and retries. Files are required by default. An entry
may set `"optional": true`; a shared destination is optional only if every
contributing entry marks it optional. Do not mark essential companion files
optional just to get past a failed download.

A local source is symlinked into the download directory, not copied. An entry
may set `"copy": true` to have it copied instead, for a file its owner will
replace or delete while the dataload still needs it: the OLS datasources read
the OLS pipeline's own output, which every OLS run rewrites. A shared
destination is copied if any contributing entry asks for it.

#### Select ingest inputs and handle updates

With `ingests[].download_manifest`, a file must both match the ingest's `globs`
and have its exact relative path listed as a `dest` in the generated manifest.
Use individual file destinations for this pattern: listing a directory or
archive-extraction destination does not automatically allow its contents.
All required manifest-listed files are checked for existence and nonzero size,
including companions that do not match the ingest glob. Missing or empty
required files fail the dataload.

This restriction prevents a removed or reclassified study from being ingested
just because its old files still exist in the download cache. Those files are
not deleted. Without `download_manifest`, ingestion retains its usual
glob-only behaviour. Keep expression thresholds and other graph-content
filters in the YAML ingest command rather than in the download list.

Discovery runs on every download invocation, including `-resume`, so new
catalogue entries can be found without editing the config. Individual successful
downloads remain cached: a fresh catalogue does **not** guarantee a fresh copy
of a file whose URL/path is unchanged. Prefer versioned source locations where
available; a deliberate full refresh can disable the download task cache using
`GREBI_NF_EXTRA_ARGS='-cache false'` with `download_local.sh`. Running the dataload
alone does not refresh the catalogue; run the download stage first.

## The GrEBI datamodel

Data to load into GrEBI should be structured as JSON objects, one per line. Each JSON line represents a node, and its properties are the properties on the node.

GrEBI does not have opinions about the schema of your data, and it doesn't have much of a schema itself apart from a few reserved `grebi:` properties for reification. Most of the data loaded in GrEBI comes from sources with their own schema and validation, for example ontologies using OWL2 or KGs using [LinkML](https://linkml.io/). GrEBI is just the querying engine and does not do any validation.

### Identifier normalisation

GrEBI normalises all identifiers using the [Bioregistry](https://bioregistry.io/). This normalisation is applied to **all strings**: all of the keys and values in all JSON objects. So if something looks like an identifier, it gets normalised. For example, BioRegistry defines `SwissProt:`, `UniProt:`, `UniProtKB`, `Uniprot ID`, `uniprot/swiss-prot`, and `UP` as alternative prefixes for UniProt, which it assigns the `uniprot:` prefix. Any string that begins with any of these prefixes will be normalised to `uniprot:`.

### Clique merging

Each JSON object should have one or more identifier defined using one of the properties in `identifier_props`, configurable by graph; `id` is conventionally used, but the `ebi_monarch_xspecies` graph also adds `skos:exactMatch` and `semapv:crossSpeciesExactMatch` in its config file [ebi_monarch_xspecies.json](https://github.com/EBISPOT/GrEBI/blob/dev/configs/subgraph_configs/ebi_monarch_xspecies.json). All JSON objects which have any identifiers in common, after identifier normalisation, will be merged into the same graph node.

A datasource can exist only to supply identifiers. MONDO says that a disease and an HP phenotype are the same clinical concept (anemia, `mondo:0002280`, and Anemia, `hp:0001903`) with a `hasDbXref` whose axiom is annotated `oboInOwl:source "MONDO:otherHierarchy"`, which is neither an equivalence nor a mapping anything else emits. The `MONDO.otherHierarchy` datasource ([mondo_other_hierarchy.yaml](https://github.com/EBISPOT/GrEBI/blob/dev/configs/datasource_configs/mondo_other_hierarchy.yaml)) pulls those xrefs out of `mondo.owl` with owlmake's SPARQL and emits one node per pair with the HP id under `mondo:otherHierarchy`, which the graphs that load it add to their `identifier_props`, so the disease and the phenotype become one node. It keeps only the one-to-one pairs: because merging is transitive, one HP term shared by two diseases would fuse the diseases.

Additional cliques to be merged can be defined in the graph config under `additional_equivalence_groups`. For example, the `ebi_monarch_xspecies` graph defines:

  "additional_equivalence_groups": [
    [
      "grebi:name",
      "ols:label",
      "rdfs:label",
      "monarch:name",
      "impc:name",
      "reactome:displayName",
      "dcterms:title",
      "ncit:Preferred_Name",
      "robokop:name",
      "otar:name"
    ],
    [
      "mondo:0000001",
      "ogms:0000031"
    ],
    ...

To merge (1) all of the different name properties into a single property; and (2) to merge `mondo:0000001 disease` with `ogms:0000031 disease`. There are other identifiers which also mean disease, for example `doid:4 disease`. However we don't need to put `doid:4 disease` into this group because MONDO already defines `mondo:0000001 skos:exactMatch doid:4` in the ontology, and `skos:exactMatch` is configured as an identifier property in `identifier_props`. So `doid:4` becomes an alternative identifier for `mondo:0000001`, and they both end up merged into the same graph node.

### Edges

Edges are created when a property value on one node is an identifier for another node. For example, the following JSON results in both `mondo:0005015` having a property `biolink:has_phenotype hp:0003074`, and a `biolink:has_phenotype` edge being created between `mondo:0005015` and `hp:0003074`.

```json
{ "id": "hp:0003074", "dcterms:title": "Hyperglycemia" }
{ "id": "mondo:0005015", "dcterms:title": "diabetes mellitus", "biolink:has_phenotype": "hp:0003074" }
```

> *Caveat:* Because edges in GrEBI are derived from properties, an edge A->B cannot be created without an associated property in the JSON of node A. This means that you while edges scale easily to millions of _incoming_ edges e.g. gene to associated phenotypes, they do not scale to millions of _outgoing_ edges e.g. phenotype to all the genes, because it would require millions of properties in a JSON line. Because edges in GrEBI can be traversed in either direction this is not a limitation in practice, but incoming edges should be preferred for very large numbers of relationships. Fortunately this tends to be how relationships are modelled already.

### Reification

GrEBI is a property graph where properties can have their own properties, and edges can also have properties. The special `grebi:value` and `grebi:properties` properties are reserved for this purpose. For example, this example JSON results in the `biolink:has_phenotype` property and edge both having the metadata `biolink:xref  https://www.who.int/health-topics/diabetes`. Note that the JSON is shown over multiple lines for readability, but in practice would be a single line.

```json
{
    "id": "mondo:0005015",
    "dcterms:title": "diabetes mellitus",
    "biolink:has_phenotype": {
        "grebi:value": "hp:0003074",
        "grebi:properties": {
            "biolink:xref": "https://www.who.int/health-topics/diabetes"
        }
    }
}
```

## Ingest tools

The GrEBI dataload pipeline includes a set of Rust command-line tools for ingesting, converting, and transforming data into the internal JSONL format. These tools are designed to be composed via Unix pipes.

### `grebi_transform_jsonl`

A high-throughput general purpose JSONL transformer written in Rust. Reads JSONL from stdin, applies a series of transformations, and writes JSONL to stdout.

#### Usage

```
cat input.jsonl | grebi_transform_jsonl [OPTIONS] > output.jsonl
```

#### Options

All options are optional; no options = passthrough.

| Option | Description |
|---|---|
| `--json_select_keys <KEYS>` | Comma-separated list of keys to keep. All other keys are removed. |
| `--json_remove_keys <KEYS>` | Comma-separated list of keys to remove. |
| `--json_rename <FROM:TO>` | Rename a key. Supports nested paths with `.` (e.g. `foo.bar:baz`). Can be specified multiple times. |
| `--json_inject_type <TYPE>` | Inject a `grebi:type` field with the given value. |
| `--json_inject_key_prefix <PREFIX>` | Prefix all property keys (except `id` and keys already containing `:`) with this string. Defaults to empty. |
| `--json_inject_value_prefix <KEY:PREFIX>` | Prefix all values of the given key with the given string. Can be specified multiple times. |
| `--json_require_keys <KEYS>` | Comma-separated keys a record must have; records missing any of them are dropped. |
| `--json_de_nest_field <FIELD.SUBFIELD>` | Extract a nested field from object values. The subfield becomes the `grebi:value` and remaining fields become `grebi:properties`. Can be specified multiple times. |
| `--json_select_by_value <KEY:VALUE>` | Only output records where the given key has the given string value. Can be specified multiple times; all conditions must match. |
| `--json_inject_hashid` | Flag. Add a `grebi:hashId` field containing a SHA-1 hash of the entire JSON object. |
| `--json_inject_field <KEY=VALUE>` | Add a constant field to every record, the value as a one-element array (a datasource's own provenance, say). The key is taken as given, not prefixed. Can be specified multiple times. |

#### Behaviour

1. Each line of input is parsed as a JSON object; a record missing a `--json_require_keys` key is discarded.
2. If `--json_select_by_value` is specified, records not matching all conditions are discarded.
3. If `--json_inject_type` is specified, a `grebi:type` array is added.
4. Keys are filtered by `--json_select_keys` or `--json_remove_keys`.
5. Non-`id` keys without a `:` are prefixed with `--json_inject_key_prefix`.
6. Values are mapped: `--json_inject_value_prefix` prepends strings; `--json_de_nest_field` restructures nested objects.
7. Constant fields from `--json_inject_field` are added.
8. If `--json_inject_hashid` is set, a SHA-1 hash is computed and stored.
9. Key renames from `--json_rename` are applied last.

### `grebi_rdf2jsonl`

Converts RDF data (XML, Turtle, N-Quads) into JSONL suitable for loading into GrEBI. Loads the entire graph into memory, resolves OWL axiom and RDF statement reifications, and writes one JSONL record per subject.

#### Usage

```
cat input.rdf | grebi_rdf2jsonl --rdf_type <TYPE> [OPTIONS] > output.jsonl
```

#### Options

| Option | Required | Description |
|---|---|---|
| `--rdf_type <TYPE>` | **Yes** | Input format. One of `rdf_triples_xml`, `rdf_triples_turtle`, or `rdf_quads_nq`. |
| `--rdf_graph <URI>` | No | Named graph(s) to load when using `rdf_quads_nq`. Can be specified multiple times. If omitted, all graphs are loaded. |
| `--nest_objects_of_predicate <URI>` | No | Predicates whose objects should be inlined (nested) into the subject rather than emitted as top-level subjects. Can be specified multiple times. |
| `--exclude_objects_of_predicate <URI>` | No | Predicates whose objects should be excluded entirely. Can be specified multiple times. |
| `--reif_pointer_predicate <URI>` | No | Predicates that point to a reification metadata object. Can be specified multiple times. |
| `--reif_predicate_predicate <URI>` | No | Predicates from a reification metadata object to the reified predicate. Can be specified multiple times. |
| `--reif_value_predicate <URI>` | No | Predicates from a reification metadata object to the reified value. Can be specified multiple times. |
| `--rdf_types_are_grebi_types` | No | Flag. If set, `rdf:type` values are also emitted as `grebi:type`. Defaults to false. |

#### Behaviour

1. The entire RDF graph is loaded into memory.
2. OWL axiom subjects (`owl:Axiom`) and RDF statement subjects (`rdf:Statement`) are identified.
3. Reification metadata is resolved: pointer → predicate → value triples are collapsed into annotated edges.
4. Objects of `--nest_objects_of_predicate` predicates are inlined and excluded from top-level output.
5. Objects of `--exclude_objects_of_predicate` and `--reif_pointer_predicate` predicates are excluded from top-level output.
6. Each remaining subject is written as a JSONL record with its properties.

### `grebi_tsv2jsonl`

Converts TSV (tab-separated values) data into JSONL. Reads from stdin and writes to stdout. Automatically skips leading comment lines starting with `#`.

#### Usage

```
cat input.tsv | grebi_tsv2jsonl [OPTIONS] > output.jsonl
```

#### Options

All options are optional.

| Option | Description |
|---|---|
| `--tsv_columns <COLUMNS>` | Comma-separated list of column names to use instead of the header row. If provided, the first line of input is treated as data. |
| `--tsv_array_delimiter <DELIM>` | If set, values in each field are split by this delimiter and emitted as JSON arrays. Without this, each field is emitted as a single-element array. |
| `--tsv_ignore_empty_fields` | Flag. Skip fields with empty string values. |

#### Behaviour

1. Lines starting with `#` at the beginning of the file are skipped (e.g. CTD header comments).
2. The first non-comment line is treated as a header row (unless `--tsv_columns` is provided).
3. Each subsequent row is emitted as a JSON object where keys are column names and values are arrays of strings.
4. If `--tsv_array_delimiter` is set, field values are split on that delimiter into multi-element arrays.

### `grebi_parquet2jsonl`

Converts Parquet data into JSONL. Reads the entire Parquet file from stdin into memory and writes line-delimited JSON to stdout using the Arrow JSON writer.

#### Usage

```
cat input.parquet | grebi_parquet2jsonl > output.jsonl
```

#### Options

None. This tool takes no arguments.

### `grebi_ingest_ols`

Ingests ontology data from the OLS (Ontology Lookup Service) JSON export format. Reads a JSON document containing ontologies with their classes, properties, and individuals from stdin and writes GrEBI JSONL to stdout.

#### Usage

```
cat ols_export.json | grebi_ingest_ols --ontologies <IDS> [OPTIONS] > output.jsonl
```

#### Options

| Option | Required | Description |
|---|---|---|
| `--ontologies <IDS>` | **Yes** | Comma-separated list of ontology IDs to include (e.g. `efo,mondo,hp`). Ontologies not in this list are skipped. |
| `--defining_only` | No | Flag. If set, only include entities that are defined by the ontology being processed (skip imported terms). |
| `--skip_obsolete` | No | Flag. If set, skip entities marked as obsolete. |

#### Environment Variables

| Variable | Description |
|---|---|
| `GREBI_DATASOURCE_ID` | If set, used as the `id` for the ontology metadata record instead of the ontology ID from the file. |

#### Behaviour

1. The input JSON is expected to have a top-level `ontologies` array.
2. Each ontology object contains metadata fields and arrays of `classes`, `properties`, and `individuals`.
3. An ontology metadata record is emitted with `grebi:type` set to `["ols:Ontology", "grebi:Datasource"]`.
4. Each class, property, and individual is emitted as a separate JSONL record with OLS-prefixed property names.
5. Ontologies not listed in `--ontologies` are skipped entirely.

### `grebi_ingest_kgx_edges`

Ingests edge data in KGX (Knowledge Graph Exchange) JSONL format. Reads KGX edge records from stdin and converts them into GrEBI edge JSONL on stdout.

Each KGX edge has `subject`, `predicate`, and `object` fields. These are mapped to a GrEBI edge where the subject becomes the `id`, the predicate becomes the edge type key, and the object becomes the `grebi:value`. All other fields are carried as edge metadata in `grebi:properties`.

#### Usage

```
cat kgx_edges.jsonl | grebi_ingest_kgx_edges [OPTIONS] > output.jsonl
```

#### Options

All options are optional.

| Option | Description |
|---|---|
| `--kgx_rename_field <FROM:TO>` | Rename a metadata field. Can be specified multiple times. |
| `--kgx_inject_key_prefix <PREFIX>` | Prefix all metadata keys (that don't already contain `:`) with this string. Defaults to empty. |

#### Behaviour

1. Each input line is parsed as a JSON object with `subject`, `predicate`, and `object` string fields.
2. Lines with missing or non-string subject/predicate/object are skipped with a warning.
3. Remaining fields are included as edge properties, with keys optionally renamed or prefixed.
4. Null values are dropped.

### `grebi_ingest_sssom`

Ingests mapping data in SSSOM (Simple Standard for Sharing Ontological Mappings) TSV format. Reads an SSSOM file from stdin and writes GrEBI edge JSONL to stdout.

SSSOM files have a YAML header embedded in `#`-prefixed comment lines, followed by a TSV body. The YAML header's `curie_map` is used to expand CURIEs into full IRIs during ingestion.

#### Usage

```
cat mappings.sssom.tsv | grebi_ingest_sssom > output.jsonl
```

#### Options

None. This tool takes no arguments.

#### Behaviour

1. Lines starting with `#` are parsed as a YAML header. The `curie_map` section is extracted and used to build a prefix map for expanding CURIEs.
2. The remaining lines are parsed as TSV with headers.
3. The `subject_id`, `predicate_id`, and `object_id` columns are used to construct edges.
4. All CURIEs (in subject, predicate, object, and metadata columns) are expanded using the prefix map from the header.
5. Each row is emitted as a GrEBI edge record where:
   - `id` is the subject
   - The predicate is the edge type key
   - The object is the `grebi:value`
   - All other columns are included in `grebi:properties`

### `grebi_nodes2edges`

Re-shapes JSON objects which represent edges into something GrEBI will recognise as edges. For each input JSONL record, it extracts the `--from_field` and `--to_field` values as the source and destination of the edge, and carries everything else as edge metadata.

If the from or to fields contain arrays, the Cartesian product of all (from × to) combinations is produced.

#### Usage

```
cat input.jsonl | grebi_nodes2edges --from_field <FIELD> --to_field <FIELD> --edge_type <TYPE> > output.jsonl
cat input.jsonl | grebi_nodes2edges --from_field <FIELD> --to_field <FIELD> --edge_type_field <FIELD> [--edge_type_prefix <PREFIX>] > output.jsonl
```

#### Options

The from and to fields are required, and so is one of `--edge_type` and `--edge_type_field`.

| Option | Description |
|---|---|
| `--from_field <FIELD>` | The field to use as the edge source (`id` in the output). |
| `--to_field <FIELD>` | The field to use as the edge target (`grebi:value` in the output). |
| `--edge_type <TYPE>` | The edge type (property name in the output) of every record. |
| `--edge_type_field <FIELD>` | Take each record's edge type from this field instead (its first value, if an array): a long table with a predicate column, such as ai_anno's `column`. The field is not carried as metadata. |
| `--edge_type_prefix <PREFIX>` | Put before the type read from `--edge_type_field`, e.g. `ai_anno:`. Defaults to empty. |

#### Behaviour

1. Each input record is parsed as JSON.
2. The from and to fields are extracted. If either is an array, all combinations are generated.
3. For each (from, to) pair, an output record is written with:
   - `id` set to the from value
   - A key named after the edge type containing `grebi:value` (the to value) and `grebi:properties` (all remaining fields from the input).
4. A record without a from field, a to field or (with `--edge_type_field`) a type is skipped, not an edge; the count is reported on stderr. With `grebi_tsv2jsonl --tsv-ignore-empty-fields` in front, that is how a table's rows with an empty target column (an item mapped to nothing) make no edge.

### `grebi_unwind`

Unwinds an array field into separate JSONL records. For each element of the specified array field, a copy of the entire record is emitted with that field replaced by the single element.

#### Usage

```
cat input.jsonl | grebi_unwind --unwind_field <FIELD> > output.jsonl
```

#### Options

| Option | Required | Description |
|---|---|---|
| `--unwind_field <FIELD>` | **Yes** | The array field to unwind. |

#### Example

Given the input:

```json
{"id": "x", "tags": ["a", "b"]}
```

Running `grebi_unwind --unwind_field tags` produces:

```json
{"id": "x", "tags": "a"}
{"id": "x", "tags": "b"}
```

## Identifiers and CURIEs

GrEBI normalises every identifier to a **CURIE** (Compact URI) using the
[Bioregistry](https://bioregistry.io).

### Format

A CURIE has two parts separated by a colon:

```
prefix:localId
```

For example:

| CURIE | Meaning |
|-------|---------|
| `mondo:0005002` | COPD in the MONDO ontology |
| `hgnc:1100` | BRCA1 in the HGNC gene register |
| `hp:0001234` | A phenotype in the Human Phenotype Ontology |
| `chebi:15365` | Aspirin in ChEBI |

> **Note:** GrEBI uses **lowercase prefixes** (`hgnc`, not `HGNC`).

### Why CURIEs?

Different datasources use different schemes for the same entity:

- UniProt may reference `HGNC:1100`
- MONARCH may reference `NCBIGene:672`
- OLS may reference `ensembl:ENSG00000012048`

The GrEBI pipeline maps all of these to their **canonical CURIE** form and
groups them into a single clique. See the Data Model section for how
cliques work.

### Prefix normalisation

The prefix map is stored in PostgreSQL (the `grebi_prefix_map` table, populated
during the dataload). The backend normalises IRIs/CURIEs to their canonical
CURIE form by spawning the bundled native `grebi_reprefix` helper over stdio
(loading the map from postgres on first use), so there is no separate prefix
service to deploy. It is exposed through the API:

```bash
curl "http://localhost:8090/api/v1/normalise_curies?iris_or_curies=http://purl.uniprot.org/ensembl/ENSG00000012048"
```

```json
{"curies": ["ensembl:ENSG00000012048"]}
```



## Deploying the GrEBI stack

The dataload produces two main database artefacts used to run the GrEBI stack: Neo4j and PostgreSQL. Each database stores different views over the same data (simple JSON objects for nodes and edges), with different purposes:

* Postgres is used by the backend to drive most of the API endpoints used by the website. It stores nodes and edges with minimal metadata, embedding vectors with pgvector, graph metadata, and compressed JSON blobs used to resolve full node and edge objects. It also drives the free text lexical search and holds an autocomplete list derived from all of the names in the graph.
* Neo4j is what the query templates are run against, to materialise their results into PostgreSQL tables: by the dataload, and between dataloads by an update of the queries (see [Updating the queries without a dataload](#updating-the-queries-without-a-dataload)). It stores nodes and edges with minimal metadata. Serving does not need it: the API answers from PostgreSQL alone, and a template that has no table yet says that it has not been built. Running such a template live is an optional feature for local development and the end to end tests: given a `grebi_cypher_service` (`GREBI_CYPHER_HOST`; the all-in-one image starts one, the Helm chart only with `cypher.enabled: true`), the API runs it against Neo4j.

### What a dataload leaves

A dataload publishes, in its `out/` directory:

| | |
|---|---|
| `release.tar.xz` | the base of the build: the Neo4j stores, the PostgreSQL data directory without the query tables, each graph's metadata and the run script. It changes only with a dataload. |
| `queries.tar.xz` | the query templates and the query tables. It unpacks beside the release, as `queries/`, and is the part that changes between dataloads. |
| `{graph}_neo4j.tar.xz` | each graph's Neo4j store on its own |
| `BUILD` | which build each graph is of |
| `linking/`, `query_tables/`, `query_store/` | what an update of the queries needs: the files linking reads, the query tables as they were loaded, and the results of every query that has been run |
| `query_results/` | the tables people download (gzipped CSV and Parquet) |

To run the stack, unpack `release.tar.xz` and `queries.tar.xz` in the same place and start `grebi_dev.sh` from the `release` directory. The stack loads the query tables into its database when it first starts, and the API waits for that. Later starts find the directory as they loaded it and do nothing; unpack a newer `queries.tar.xz` in its place and the next start loads what is new or changed in it and drops what is gone.

`dataload/scripts/ebi_datarelease_to_ftp.sh` publishes `out/` as a dated folder. A file that has not changed since the folder before is a hard link to it, so after an update of the queries only `queries.tar.xz` and the changed download tables take new space. `latest` holds the files of the newest folder, linked in the same way.

#### The identity of a build

The results of a query name nodes by node id, and node ids belong to the graph they were assigned in, so query results must only meet the graph they were run on. Each graph a dataload builds therefore has an identity: an id, a name made from it for people to say (`brave_lovelace`), the Nextflow session that made it and when. It is in the graph's metadata (`build`, also served by the API), in a `BUILD` file in its Neo4j store, in the metadata of every query run on it and in the `BUILD` file of the release.

The id is the hash of the Nextflow task that made the graph's Neo4j store, which is what Nextflow decides by whether to make the store again. A dataload resumed with nothing changed above the store keeps its builds; one that makes a store again, in the same session or a new one, gives that graph a new build, and its queries are run again. The loader refuses query tables of one build for a database of another.

#### The Neo4j store is for reading only

`neo4j-admin import` gives every array, and every string too long for its property record, records of its own in the store, 128 bytes at a time. Every GrEBI property is an array, and most are one short value that many nodes and edges have (a datasource, a type, the id of a source), so most of what the import writes is the same values again and the padding after them. When the store is made (imported, its scores written and its indexes built), `grebi_optimise_neo` (`dataload/06_create_neo_db/grebi_optimise_neo`) writes the array and the string store again with each value once, in records of 64 bytes, and points every property that has a value at its one copy. Neo4j reads the result as it reads any store and every query answers as before; the store is a fraction of the size.

Such a store must not be written to. A property whose value is shared does not own the records the value is in, so removing the property, or setting another value, frees those records for every other node and edge that has the value. The store therefore says in its own `conf/neo4j.conf` that it is read-only (`server.databases.read_only=neo4j`), and a Neo4j started on it refuses writes; the web stack and the runs of the queries start theirs with that conf. `READ_ONLY.txt` in the store says this to whoever downloads it, and how to get a graph that can be changed (copy the data into a new database through Neo4j, not the files). With `--neo4j_optimise false` a dataload leaves the store as the import wrote it.

#### Running the queries on copies of the store

A store that is not written to can be copied, and its copies stay the same. Both the dataload and the update of the queries below take:

| | |
|---|---|
| `--query_tasks N` | a graph's queries are dealt out to N tasks that run at once, each with a Neo4j of its own on its own copy of the store; `--query_tasks all` gives each query a task of its own. On a cluster they are that many jobs, on as many machines or fewer: each Neo4j listens on a port it finds free. Default 1. |
| `--neo4j_work_dir DIR` | where a task puts its copy; without it, in its task directory. A directory under `/dev/shm` (`/dev/shm/grebi`) is a RAM disk: the whole store is then in memory, and the task asks for the size of the store on top of `--neo_query_task_mem`. |
| `--neo4j_work_dir_capacity SIZE` | the largest store that RAM disk holds (`900 GB`). The queries of a graph whose store is larger are run as without `--neo4j_work_dir` and `--query_tasks`: by one task, on a copy in its task directory. Without it every store is taken to fit. |
| `--neo_query_task_mem SIZE` | what a task asks for besides a copy in memory: Neo4j's heap (`--neo_query_mem`), its page cache and the rest. Default `8 GB`. A config that sets `memory` for `run_materialised_queries` itself (the local ones do) has that instead, whatever the store. |
| `--neo_query_pagecache SIZE` | Neo4j's page cache for these runs. Without it Neo4j takes half of the machine's memory less the heap; with the store on a RAM disk, where reading it is already reading memory, it can be small. |

Every copy takes the room of the whole store where it is put, and the tasks run at once: with `--query_tasks all` and no RAM disk, a graph of 30 queries has 30 copies of its store on the work directory's disk. On a RAM disk the room is memory, which the tasks ask for. A RAM disk is by default half of its machine's memory, so a task with a copy on one asks for at least twice the size of the store, and any machine that can give it that has a RAM disk the copy fits on. The size is measured when the store is made, so nothing has to be known about it beforehand: a store that turns out larger than `--neo4j_work_dir_capacity` has its queries run the old way, and the run says so. A task whose copy does not fit where it was told to put it stops before it copies anything.

On the EBI cluster (`codon_nextflow.config`) each query has a task of its own with its copy in `/dev/shm`. A job there has a `/dev/shm` to itself, which goes when the job ends.

A copy is removed when its task ends, and the logs of its Neo4j are left in the task directory (`neo4j_logs`). A copy left in `--neo4j_work_dir` by a task that was killed is removed by the next task that uses the directory. Queries that have run are in the results store whatever becomes of their task, so tasks that fail cost only the queries they had not finished.

### Updating the queries without a dataload

A new or changed query template does not need a dataload. `dataload/nextflow/queries.nf` compares the templates with what the database holds and brings the database up to date:

1. **Plan.** Each materialised query has a hash over what decides its rows and how they are stored and served: the Cypher its template derives to, its columns, its serving directives, the version of the runner and the build. The database records the hash of each table it holds (the `graph_queries` table, one row per query), so the plan is a comparison: a query is new, changed, unchanged or removed. With `--dry_run true` the plan is printed and nothing else happens.
2. **Run** the new and changed queries on the Neo4j store of the build the database is of. One unpacked store is kept for each graph (`--neo_stores`); the first update unpacks it from the build's archive, and an update after the next dataload replaces it. Results go to the results store (`out/query_store`) one query at a time, so a query that fails costs only itself, and a query already there is not run again: Neo4j is started only for what the store lacks. The dataload runs its queries the same way, so a dataload resumed after a failure, or after an update, runs only what is missing.
3. **Link** the results, make the download tables and the PostgreSQL table files: the same steps as in the dataload.
4. **Load.** Each table and its indexes are built under temporary names and then, in one transaction, take the place of the old table, with the query's row of `graph_queries`. The old table serves until that commits. Tables of removed queries are dropped. The node, edge and blob tables are not touched.
5. **Serve.** The templates are copied to where the API reads them (`--templates_dest`). The API reads `graph_queries` every `GREBI_GRAPH_QUERIES_POLL_SECONDS` (default 30; `0` disables) and the templates every few seconds, so the new tables are served without a restart.
6. **Check** each loaded query: its table has the rows the query returned and, with `--api_url`, each example of its template returns rows through the API.
7. **Pack** `queries.tar.xz` again from the new tables and the ones that did not change, so that a stack started on it loads what the database now holds.

Locally, on the build `dataload_local.sh` left in `out/`:

```bash
# a stack (an unpacked release) that has been started once; stop it first
GREBI_SUBGRAPHS=dismech GREBI_STACK=/path/to/release dataload/scripts/update_queries_local.sh --dry_run true
GREBI_SUBGRAPHS=dismech GREBI_STACK=/path/to/release dataload/scripts/update_queries_local.sh
```

With `GREBI_STACK` the update starts the stack's PostgreSQL itself, runs Neo4j on the stack's own store (on copies of it with `--query_tasks` or `--neo4j_work_dir`) and puts the templates where its API reads them. The stack must have loaded its `queries/` (it does when it first starts) and be stopped: its PostgreSQL holds a lock on the data directory while it runs, and the update is refused rather than start a second server there. Without `GREBI_STACK` the database is the server the `PG*` variables point at, which can be serving while it is updated. `--only_queries a,b` keeps an update to the queries named.

On the EBI cluster, `dataload/scripts/update_queries_codon.sh` does the same against the external PostgreSQL of an environment. It takes the connection as `dataload_codon_external_pg.sh` does, and `GREBI_NEO_STORES` (where that environment's unpacked stores are kept), `GREBI_API_URL` and `GREBI_TEMPLATES_DEST`.

The update works in the `out/` directory of the build the database is of: it reads the Neo4j archives (or an unpacked store), `linking/`, `query_tables/` and `query_store/` there, and leaves the new `queries.tar.xz` and download tables there. `out/BUILD` says which build that is, and the plan refuses an `out/` of another build. A dataload takes `out/BUILD` away when it starts and writes it again as its last step, so an update is also refused while a dataload is replacing the files it would read. A database loaded before builds had an identity, the store it was made with and its `out/` can be given one with `dataload/scripts/stamp_build.py`.

What an update does not do: anything that changes the graph. A new datasource, a merge rule or a prefix is still a dataload.

### Kubernetes with managed PostgreSQL

The Helm chart under `webapp/k8chart` expects PostgreSQL to be provided externally. The backend reads its connection settings from a Kubernetes secret containing these environment variables:

* `GREBI_POSTGRES_HOST`
* `GREBI_POSTGRES_PORT`
* `GREBI_POSTGRES_DB`
* `GREBI_POSTGRES_USER`
* `GREBI_POSTGRES_PASSWORD`
* `GREBI_POSTGRES_SSLMODE` (optional, for example `require`)
* `GREBI_POSTGRES_JDBC_PARAMS` (optional extra JDBC query parameters)

By default the chart looks for a secret named `<release-name>-postgres`. You can create it ahead of time:

```bash
kubectl create secret generic grebi-postgres \
  --from-literal=GREBI_POSTGRES_HOST='<host>' \
  --from-literal=GREBI_POSTGRES_PORT=5432 \
  --from-literal=GREBI_POSTGRES_DB='<database>' \
  --from-literal=GREBI_POSTGRES_USER='<user>' \
  --from-literal=GREBI_POSTGRES_PASSWORD='<password>' \
  --from-literal=GREBI_POSTGRES_SSLMODE=require
```

Then either name your Helm release `grebi`, or set `postgres.secret.name` to the secret name you want the chart to reference. The chart does not create this secret for you.

### Query templates

The backend reads query templates from the directory in `GREBI_QUERY_TEMPLATES_PATH` (default `query_templates`; the Helm chart points it at `/data_import/query_templates` on the release volume). They are read from disk, not baked into the image, so they can be edited in place: the backend re-scans the directory every `GREBI_QUERY_TEMPLATES_POLL_SECONDS` (default 5; `0` disables) and reloads when any file changes. No restart is needed.

A template is served from its materialised table, which the dataload or an [update of the queries](#updating-the-queries-without-a-dataload) builds. Editing a template in place changes what people read of it (its title, description, examples) at once; a change to what it returns reaches the site when its table has been built again.

Templates are loaded one file at a time. A file that does not parse — malformed YAML, a key this version of the backend does not know, a duplicate template id — is skipped with an error in the log, and the rest keep serving. If a whole reload fails (for example the directory is briefly unreadable), the previously loaded templates stay in place.

### The graph view

How the graph view on a node's page groups edge types, and which ones it shows at first, is set in [`configs/ui_configs/graph_view.yaml`](https://github.com/EBISPOT/GrEBI/blob/dev/configs/ui_configs/graph_view.yaml). Unlike the query templates, it is read when the frontend is built (the frontend image copies it in and `build.mjs` bundles it), so a change reaches the site with the next frontend build.

- `categories` is an ordered list of edge type categories, each with an `id`, a `label` and the `edge_types` it takes. Edge types are matched by their full name, with `*` for any run of characters and case ignored; an edge type belongs to the first category that matches it, and one that none match goes in "Other" (or in a category of your own with the id `other`). A category marked `hidden: true` has its edge types hidden until they are ticked in the filters beside the graph.
- `hidden_edge_types` lists more edge types to hide at first, whatever their category.
- `pinned_edge_types` lists edge types that always keep a stem of their own.
- `max_stems` is the number of stems above which a node's stems are gathered: each category becomes one bubble, which opens when clicked, and an open category draws at most this many of its stems, largest first, with the rest behind a "+N more" bubble.

The UI's tests check that the file parses and that it puts a sample of real edge types in the categories meant for them (`graphViewConfig.test.ts`); a key the UI does not know, a duplicate id or a pattern that is not a string fails them. A link to a view records only the changes a user made to these defaults, so changing the defaults changes what old links show too.
