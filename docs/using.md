
# Using GrEBI

There are four main ways to use GrEBI. First, you can visually [navigate the graph](#navigating-the-graph) and [perform queries](#running-queries) using the GrEBI user interface. Secondly, GrEBI provides a [REST API](#using-the-grebi-api) for use from scripts (we have tested Python and R, but any language with a HTTP client will work). Thirdly, GrEBI can be used as an [MCP server](#using-the-grebi-mcp-server) to enable LLM agents e.g. Claude, OpenAI to perform queries on your behalf. Finally, we provide [materialised tables](#materialised-tables) of a selection of large and expensive graph queries as CSV exports on the EBI FTP, so that the results can be interpreted using simple tabular tools. GrEBI's pages can also be embedded in your own website as [widgets](#embedding-widgets).

## Navigating the graph

GrEBI is designed for graphs which have very large numbers of edges (> 1 billion). In order to accomplish this without crashing your computer, GrEBI provides a controlled interactive interface in which you can _path through_ the graph without pulling in all of the nodes and edges at once. Starting at a given node (for example, a disease, drug, or phenotype you are interested in), GrEBI allows you to follow edges - in either direction - and leave a trail of virtual breadcrumbs each time you traverse to the next node, creating a path. 

Around a node, each type of edge is drawn as one stem, to a bubble giving the number of edges of that type with the edge type written beside it (incoming edges on the left, outgoing on the right). A node with many types of edge has them gathered into categories, such as Hierarchy, Associations and Exposure: click a category's bubble to show its edge types, and click it again to gather them back. Edge types that are mostly bookkeeping (identifiers, ontology metadata) and precomputed similarity matches are hidden at first; the filters beside the graph list every edge type by category and can show them. The view starts fitted to the node and its stems; scroll to zoom in, which a node with many stems needs before all their labels are shown.

<todo>Add example pathing through the graph</code>

## Running queries

Each graph has its own query templates: the questions its datasources can answer, listed on the graph's queries page and by the API at `/api/v1/graphs/{graph}/query_templates`. A template takes a few parameters and returns a table; for example, the genes associated with a disease in the Disorder Mechanisms Knowledge Base:

<query-template id="disease_to_genes" graph="dismech" disease_id="mondo:0005002" />

The results of a query can also be read as a matrix. Beside the **Table** tab of the results is a **Matrix** tab, which pivots them over two of their columns: a row for each value of one, a column for each value of the other, and in each cell the number of results that have both, or of the distinct values of a third column among them, such as the studies behind a set of associations. Cells are coloured by how many they hold; a cell opens the results it stands for, and the matrix narrows with the same filters as the table. Where there are more rows or columns than are shown, those with the greatest totals come first. The API serves the same matrix at `/api/v1/graphs/{graph}/query/{templateId}/matrix`, where `rows` and `columns` name the two result columns, `cells` what a cell holds (`count`, `distinct:<column>` or `sum:<column>`) and the template's parameters are given as for the query, and as a CSV table at `…/matrix.csv`; the [API reference](#api-reference) has the details. A matrix can be embedded in another website with [`<grebi-matrix>`](#embedding-widgets).

## Using the GrEBI API

The [API reference](#api-reference) lists every endpoint with its parameters, from the OpenAPI description the API serves at `/api/v1/openapi.json`. The examples below show the common calls in context.

### Endpoints

#### List available graphs

<api-example method="GET" url="/api/v1/graphs" />

#### List query templates for a graph

<api-example method="GET" url="/api/v1/graphs/dismech/query_templates" />

#### Execute a query template

<query-template id="disease_to_genes" graph="dismech" disease_id="mondo:0005002" />

#### Search nodes

<api-example method="GET" url="/api/v1/graphs/dismech/search" q="BRCA1" size="5" />

The text matches names by containment, best similarity first. Add `exactMatch=true` to match the whole name instead, ignoring case, for example to resolve a list of symbols one by one. The `grebi:type` and `grebi:datasources` parameters narrow the results, and `biolink:broad_match=<CURIE>` keeps only the node the CURIE names and its `biolink:broad_match` descendants, so `biolink:broad_match=mondo:0000001` searches diseases alone. The MCP `search_nodes` tool takes the same options, but answers with the lightweight references unless `resolve=true`, and cuts the full nodes down as the [MCP server](#mcp-server) page describes. The same search at `/search.csv` streams every result (up to 100,000) as a CSV file, and a node's `/incoming_edges.csv` and `/outgoing_edges.csv` do the same for its edges, with the edge's other properties as JSON in the last column.

Graphs with embedding models also have `/semantic_search?q=…&model=…`, which ranks nodes by the similarity of their embeddings to the text. With `page` and `size` it returns a page like the node search, with the type and datasource counts of the nearest candidates as facets and the same filters applied inside the ranking; with `n` alone it returns a plain list of the nearest `n`.

#### Look up many identifiers at once

A list of identifiers (CURIEs, IRIs or database accessions) is resolved in one request by posting it to `/lookup`. The body is a JSON object with an `ids` array, a bare JSON array, or plain text with one identifier per line, up to 1,000 identifiers:

```
curl -X POST "https://www.ebi.ac.uk/spot/grebi/api/v1/graphs/dismech/lookup" \
  -H "Content-Type: application/json" \
  -d '{"ids": ["hgnc:1100", "MONDO:0005083", "http://purl.obolibrary.org/obo/CHEBI_15365", "nope:1"]}'
```

Each identifier is matched, as given and with its prefix in any case, against every identifier a node has (its source ids, node id and CURIE); IRIs are compacted to the graph's CURIEs first, so all three forms above find their node. The answer keeps the order given: `results` has one entry per identifier with the `nodes` it names, `notFound` lists the identifiers that name nothing, and `truncated` is true if the lookup hit its row limit of ten nodes per identifier. Add `matchNames=true` to match node names too, ignoring case, which is slower; `resolve=true` returns the full nodes instead of the lightweight hits, and `lang` picks their language as on the node endpoint. The MCP `lookup_nodes` tool takes the same options, and the [identifier lookup page](/graphs/dismech/lookup) does the same in the browser with a CSV download of the answer.

#### Get a specific node

<api-example method="GET" url="/api/v1/graphs/dismech/nodes/hgnc:1100" />

A node whose labels exist in several languages lists them in `grebi:languages`. Its values are in English unless they carry a language: a translation is a reified value such as `{"grebi:value": "Gène A", "grebi:properties": {"grebi:lang": ["fr"]}}`. Ask for one language with `?lang=fr` on this endpoint, on the node search or on the semantic search: that language's values come first on every property, English follows as the fallback, and other languages are left out. The MCP `get_node` and `search_nodes` tools take the same `lang` argument.

A hub node is very large: bisphenol A in `ebi_monarch_xspecies` has some 175,000 relationships and is 145 MB of JSON. Add `?maxValues=100` (any number from 1 to 500) to get it abridged, which is far quicker: every property keeps its first values up to that number, `grebi:truncated` maps each property that was cut to the number of values it has in all, `_refs` keeps the nodes that the kept values mention and that name the properties, and the embedding vectors are left out. The node's relationships are available in full, a page at a time, from its `incoming_edges` and `outgoing_edges`. `maxValues` does the same to the full nodes that the node listing, the search, the semantic search and the lookup return when they resolve their hits. The node pages and the search results of the GrEBI website load nodes this way.

### Response format

All paginated endpoints return:

```json
{
  "content": [ ... ],
  "totalElements": 42,
  "totalPages": 5,
  "number": 0,
  "numberOfElements": 10
}
```

| Field | Type | Description |
|-------|------|-------------|
| `content` | array | The result rows for the current page |
| `totalElements` | integer | How many results match in all: a count, except that an unfiltered node listing, or one expected to match over 100,000 nodes, reports the database's estimate |
| `totalPages` | integer | Number of pages at the current page size |
| `number` | integer | Zero-based current page number |
| `numberOfElements` | integer | Number of rows in this page |

### Error handling

Errors return standard HTTP status codes with a JSON body:

```json
{
  "status": 404,
  "error": "Not Found",
  "message": "Graph 'foo' not found"
}
```

## Using the GrEBI MCP server

GrEBI is also a Model Context Protocol server, at `/api/v1/mcp`, so LLM agents can run the same query templates and explore the graphs through tools. It has its own page: [MCP server](#mcp-server).
