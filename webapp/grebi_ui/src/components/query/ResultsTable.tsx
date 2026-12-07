import { useState, useEffect, useRef } from "react";
import { apiUrl } from "../../app/instance";
import { externalLinkForId } from "../../db_links/dbLinks";
import { Link } from "react-router-dom";
import { getPaginated } from "../../app/api";
import GraphNodeRef from "../../model/GraphNodeRef";
import DataTable, { Column } from "../datatable/DataTable";
import LoadingOverlay from "../LoadingOverlay";
import { Download, Info } from "@mui/icons-material";
import OutputBadge from "../query/OutputBadge";
import EdgeMetadataDialog from "./EdgeMetadataDialog";
import ErrorMessage from "../ErrorMessage";
import FacetPanel, { Facets, Selections, appendNarrowing, toggleSelection } from "./FacetPanel";

interface ResultsTableProps {
  graph: string;
  queryId: string;
  params: Record<string, any>|undefined;
  resultColumns: { column_id: string; column_type: string }[];
  // When true (a materialised template) show the free-text filter box; facets are
  // rendered whenever the backend returns them (materialised full templates only).
  materialised?: boolean;
  // The narrowing the table starts with, and goes back to for a new query:
  // the rows behind a cell of the matrix are the query's rows narrowed to it.
  initialSelections?: Selections;
  initialFreeText?: string;
}

const NO_SELECTIONS: Selections = {};

export default function ResultsTable({ graph, queryId, params, resultColumns, materialised, initialSelections, initialFreeText }: ResultsTableProps) {
  const [data, setData] = useState<any[]>([]);
  const [dataCount, setDataCount] = useState<number>(0);
  const [loading, setLoading] = useState(false);
  const [page, setPage] = useState(0);
  const [rowsPerPage, setRowsPerPage] = useState(10);
  const [sortColumn, setSortColumn] = useState<string>('');
  const [sortDir, setSortDir] = useState<'asc' | 'desc'>('asc');
  const [freeText, setFreeText] = useState<string>(initialFreeText || '');   // applied value
  // what the table was given to start with, kept as it was on the first render
  const [startingSelections] = useState<Selections>(initialSelections || NO_SELECTIONS);
  const [selections, setSelections] = useState<Selections>(startingSelections);
  const [facets, setFacets] = useState<Facets>({});
  const [edgeMetadata, setEdgeMetadata] = useState<{edgeId: string | null} | null>(null);
  const [error, setError] = useState<any>(null);
  // Serial of the latest request, so a slow earlier response cannot overwrite
  // a newer one (facets can be ticked faster than a large closure answers).
  const requestSeq = useRef(0);

  // The template parameters plus the narrowing the user has applied; shared by
  // the page fetch and the CSV export so the file matches the table.
  function narrowedParams(): URLSearchParams {
    const p = new URLSearchParams();
    Object.entries(params || {}).forEach(([key, value]) => {
      if (value !== undefined && value !== null) {
        p.set(key, value);
      }
    });
    appendNarrowing(p, freeText, selections);
    return p;
  }

  async function fetchData() {
    const seq = ++requestSeq.current;
    setLoading(true);
    try {
      const reqParams = narrowedParams();
      reqParams.set('page', page.toString());
      reqParams.set('size', rowsPerPage.toString());
      if (sortColumn) {
        reqParams.set('sortBy', sortColumn);
        reqParams.set('sortDir', sortDir);
      }
      reqParams.set('resolve', 'false');
      const response = await getPaginated<any>(
        `api/v1/graphs/${graph}/query/${queryId}`,
        reqParams
      );
      if (seq !== requestSeq.current) {
        return;
      }
      setError(null);
      setData(response.elements);
      setDataCount(response.totalElements);
      setFacets((response.facetFieldsToCounts as any) || {});
    } catch (e) {
      if (seq === requestSeq.current) {
        setError(e);
        setData([]);
        setDataCount(0);
      }
    } finally {
      if (seq === requestSeq.current) {
        setLoading(false);
      }
    }
  }

  useEffect(() => {
    if (params !== undefined) {
      fetchData();
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [params, page, rowsPerPage, sortColumn, sortDir, freeText, selections]);

  // A new query (or new inputs) starts from the table as it was given: unnarrowed, as a rule.
  useEffect(() => {
    setSelections(prev => {
      const unnarrowed = Object.keys(prev).length === 0 && Object.keys(startingSelections).length === 0;
      return unnarrowed ? prev : startingSelections;
    });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [params, queryId]);

  // What was typed in the filter box, after its pause or on Enter.
  function applyFreeText(value: string) {
    const v = value.trim();
    if (v === freeText) {
      return;
    }
    setPage(0);
    setFreeText(v);
  }

  function toggle(col: string, value: string) {
    setSelections(prev => toggleSelection(prev, col, value));
    setPage(0);
  }

  function clearNarrowing() {
    setFreeText('');
    setSelections({});
    setPage(0);
  }

  const columns: Column[] = resultColumns.map(col => ({
    id: col.column_id,
    name: col.column_type === 'EdgeId' ? '' : <OutputBadge>{col.column_id}</OutputBadge>,
    sortable: col.column_type !== 'EdgeId',
    selector: (row: any) => {
      const val = row[col.column_id];
      if (col.column_type === 'GraphNodeId') {
        if (!val) {
          return '-';
        }
        const node = new GraphNodeRef(val);
        return (
          <Link
            to={`/graphs/${graph}/nodes/${node.getEncodedNodeId()}`}
          >
            {node.getName()}
          </Link>
        );
      } else if (col.column_type === 'EdgeId') {
        return (
          <div className="flex justify-center">
            <button
              className="text-link-default hover:text-link-dark"
              title="View edge properties"
              onClick={(e) => {
                e.stopPropagation();
                setEdgeMetadata({edgeId: val || null});
              }}
            >
              <Info fontSize="medium" />
            </button>
          </div>
        );
      } else if (col.column_type === 'PubmedId') {
        // a bare PubMed id (the templates strip the pubmed: prefix)
        if (val === undefined || val === null || val === '') {
          return '-';
        }
        const pmid = String(val).replace(/^pubmed:/i, '');
        // Europe PMC, like every other PubMed id on the site
        const europepmc = externalLinkForId(`pubmed:${pmid}`);
        return (
          <a
            className="link-default"
            href={europepmc ? europepmc.url : `https://europepmc.org/abstract/MED/${pmid}`}
            target="_blank"
            rel="noopener noreferrer"
            onClick={(e) => e.stopPropagation()}
          >
            {pmid}
          </a>
        );
      } else {
        if (val === undefined || val === null || val === '') {
          return '-';
        }
        return String(val);
      }
    }
  }));

  return (
<>
  <EdgeMetadataDialog
    open={edgeMetadata !== null}
    onClose={() => setEdgeMetadata(null)}
    graph={graph}
    edgeId={edgeMetadata?.edgeId || null}
  />

  <div className="mt-4 flex flex-col lg:flex-row gap-6 items-start">

    <FacetPanel
      columns={resultColumns.map(c => c.column_id)}
      facets={facets}
      selections={selections}
      freeText={freeText}
      showFreeText={!!materialised}
      onFreeText={applyFreeText}
      onToggle={toggle}
      onClear={clearNarrowing}
    />

    <div className="relative flex-1 min-w-0 w-full min-h-[10rem]">

      {loading && <LoadingOverlay scoped message="Loading results..." />}

      {error && <ErrorMessage what="The results" error={error} />}

      <a href={apiUrl() + `api/v1/graphs/${graph}/query/${queryId}.csv?` + narrowedParams().toString()}>
      <button
        className="
          absolute top-2 right-4 z-10
          px-3 py-1
          border border-gray-300
          text-sm font-medium
          rounded
          hover:bg-gray-50
        "
      >
        <Download />
        &nbsp;
        All Results as CSV
      </button>
      </a>

      {!loading && !error && dataCount === 0 && (
        <div className="px-4 py-2 text-sm text-neutral-default">No results found</div>
      )}
      <DataTable
        columns={columns}
        defaultSelector={(row, key) => row[key]}
        data={data}
        dataCount={dataCount}
        placeholder={loading ? 'Loading...' : 'No results found'}
        page={page}
        rowsPerPage={rowsPerPage}
        onPageChange={setPage}
        onRowsPerPageChange={setRowsPerPage}
        sortColumn={sortColumn}
        setSortColumn={setSortColumn}
        sortDir={sortDir}
        setSortDir={setSortDir}
        addColumnsFromData={false}
      />
    </div>
  </div>
</>
  );
}
