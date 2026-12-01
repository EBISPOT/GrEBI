# test_ai_anno

A manifest (`latest.txt`) of six small annotation tables in ai_anno's
published layout (`<project>/<release>/<table>_annotations.tsv`, plain rather
than gzipped so they are diffable), run through the production `AI_anno`
datasource: the catalogue generator turns the manifest into the download
list, and the generic tabular-edge pipeline (`grebi_tsv2jsonl`,
`grebi_transform_jsonl`, `grebi_nodes2edges`) reads each table. The rows are
rows of ai_anno's 2026-Nov-27 release, byte for byte, repeats included. The
manifest also lists the release's `ontology_terms.tsv`, which is not an
annotations table and is not downloaded.

`reference_terms.jsonl` holds stand-ins for the records, with the identifiers
their own ingests give them (the MetaboLights study's
`metabolights:MTBLS3565`), and for the terms the mappings name, so the
expected output shows the annotations landing as edges. The stand-in GWAS
Catalog studies have the mapped traits and PubMed ids of the real ones, and
the stand-in terms a `biolink:broad_match` to the roots above them
(`exo:0000002`, `efo:0000001`, `mondo:0000001`), which is what the exposure
query templates run on this subgraph need.

The tables' ids are Bioregistry CURIEs (`biostudies:E-AFMX-5`,
`pride.project:PRD000492`, `metabolights:MTBLS3565`, `pubmed:29121268`) and
the GWAS Catalog's bare accession (`GCST003923`), as ai_anno writes them; the
publication table's rows carry `record_type` `biolink:Publication`.

Expected: each mapped item is an `ai_anno:<annotation_type>` edge
(`ai_anno:disease`, `ai_anno:exposure`, `ai_anno:route`, `ai_anno:organism`,
`ai_anno:cohort`) from the record to the term, carrying the row's other cells
(`ai_anno:annotated_text`, `ai_anno:term_label`, `ai_anno:term_justification`,
`ai_anno:extraction_model`) and the project as edge properties, and not the
term's parents and ancestors:

- BioStudies E-AFMX-5 to two MONDO diseases.
- PRIDE PRD000492 to its organism and an ECTO exposure, PRD000109 to its
  organism.
- MetaboLights MTBLS3565 to its organism, an exposure route and one ECTO
  exposure three times over, once for each phrase mapped to it.
- GWAS Catalog GCST000679 to a COHO cohort, and GCST003923, GCST005081 and
  GCST000470 to the exposures of their own records.
- The publications pubmed:27839851 and pubmed:29121268 (which GCST003923 and
  GCST005081 cite through gwas:pubmedid), typed `biolink:Publication`, to
  the exposures of their abstracts.

The unmapped items (E-ATMX-11's disease, PRD000109's exposure, one of
MTBLS3565's exposures, GCST000679's second cohort) leave no trace, and no
table makes a node a stand-in does not already have, apart from the two
publications.

The exposure query templates (`query_templates/exposures/`) list this
subgraph, so the integration test runs their examples here: GCST005081 is a
bipolar disorder study annotated with lithium from both its record and its
publication, GCST000470 an antidepressant response study, and GCST003923,
PRD000492 and MTBLS3565 studies of exposures under `ecto:0000231`.
