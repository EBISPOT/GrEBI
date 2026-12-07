import { useEffect, useMemo, useRef, useState } from "react";
import { Link } from "react-router-dom";
import { Dialog, DialogContent, DialogTitle, IconButton } from "@mui/material";
import { Close, Download, SwapHoriz } from "@mui/icons-material";
import { get } from "../../app/api";
import { apiUrl } from "../../app/instance";
import encodeNodeId from "../../encodeNodeId";
import { ResultColumn } from "../../model/QueryTemplate";
import ErrorMessage from "../ErrorMessage";
import LoadingOverlay from "../LoadingOverlay";
import { Selections, appendNarrowing } from "./FacetPanel";
import OutputBadge from "./OutputBadge";
import ResultsTable from "./ResultsTable";
import {
  DEFAULT_MAX_COLUMNS,
  DEFAULT_MAX_ROWS,
  MAX_COLUMNS,
  MAX_ROWS,
  Matrix,
  MatrixHeader,
  binColors,
  binOf,
  binsFor,
  cellsNoun,
  compactValue,
  describeCell,
  formatValue,
} from "./matrix";

interface MatrixViewProps {
  graph: string;
  queryId: string;
  // the template's parameters; nothing is fetched while they are undefined
  params: Record<string, any> | undefined;
  // the result columns spanning the axes, and what a cell holds (as the API's `cells`)
  rows: string;
  columns: string;
  cells?: string;
  // how many headers of each axis to ask for at first
  maxRows?: number;
  maxColumns?: number;
  // fixed thresholds for the colour bins, each the least value of a bin; tertiles without
  bins?: number[];
  resultColumns: ResultColumn[];
  // a materialised template: the rows behind a cell get the free-text box
  materialised?: boolean;
  // the narrowing of the rows the matrix is made from
  freeText?: string;
  selections?: Selections;
  // each matrix as it arrives: its facet breakdowns are for the panel that narrows it
  onLoaded?: (matrix: Matrix) => void;
  // given, the transpose button asks for the axes to be swapped; else the view swaps them itself
  onTranspose?: () => void;
}

const NO_SELECTIONS: Selections = {};

// up to this many columns are headed across; more are headed upwards, to keep the cells narrow
const MAX_HEADED_ACROSS = 8;

/**
 * The matrix of a query template as a heatmap table: a row and a column per
 * value of two result columns, each cell the count behind it, coloured by the
 * bin its value falls in. Row and column labels of a node column lead to the
 * node; a cell opens the rows of the query it stands for.
 */
export default function MatrixView({
  graph,
  queryId,
  params,
  rows,
  columns,
  cells = "count",
  maxRows = DEFAULT_MAX_ROWS,
  maxColumns = DEFAULT_MAX_COLUMNS,
  bins,
  resultColumns,
  materialised,
  freeText = "",
  selections = NO_SELECTIONS,
  onLoaded,
  onTranspose,
}: MatrixViewProps) {
  // What the user changed of the view, for the axes it was changed on: other
  // axes start over, untransposed and with the limits given.
  const axes = `${rows}\n${columns}\n${cells}`;
  const [changed, setChanged] = useState({ axes, transposed: false, maxRows, maxColumns });
  const view = changed.axes === axes ? changed : { axes, transposed: false, maxRows, maxColumns };

  const [matrix, setMatrix] = useState<Matrix | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<any>(null);
  const [opened, setOpened] = useState<{ row: MatrixHeader; column: MatrixHeader; value: number } | null>(null);
  // Serial of the latest request, so a slow earlier response cannot overwrite a newer one.
  const requestSeq = useRef(0);

  const rowsColumn = view.transposed ? columns : rows;
  const columnsColumn = view.transposed ? rows : columns;

  // The template parameters, the narrowing and the matrix asked for; shared by
  // the fetch and the CSV export so the file matches the table.
  function requestParams(): URLSearchParams {
    const p = new URLSearchParams();
    Object.entries(params || {}).forEach(([key, value]) => {
      if (value !== undefined && value !== null) {
        p.set(key, value);
      }
    });
    appendNarrowing(p, freeText, selections);
    p.set("rows", rowsColumn);
    p.set("columns", columnsColumn);
    p.set("cells", cells);
    p.set("maxRows", String(view.maxRows));
    p.set("maxColumns", String(view.maxColumns));
    return p;
  }

  useEffect(() => {
    if (params === undefined) {
      return;
    }
    const seq = ++requestSeq.current;
    setLoading(true);
    get<Matrix>(`api/v1/graphs/${graph}/query/${queryId}/matrix`, requestParams())
      .then((response) => {
        if (seq !== requestSeq.current) {
          return;
        }
        setError(null);
        setMatrix(response);
        onLoaded?.(response);
      })
      .catch((e) => {
        if (seq === requestSeq.current) {
          setError(e);
          setMatrix(null);
        }
      })
      .finally(() => {
        if (seq === requestSeq.current) {
          setLoading(false);
        }
      });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [graph, queryId, params, rowsColumn, columnsColumn, cells, view.maxRows, view.maxColumns, freeText, selections]);

  // The cells by position, and the bins and fills they are coloured by.
  const drawn = useMemo(() => {
    if (!matrix) {
      return null;
    }
    const values = new Map<number, number>();
    for (const cell of matrix.cells) {
      values.set(cell.row * matrix.columns.length + cell.column, cell.value);
    }
    // a count is never below 1, so its first bin starts there whatever the cells hold
    const scale = binsFor(matrix.cells.map((c) => c.value), bins, cells.startsWith("sum:") ? undefined : 1);
    return { values, scale, colors: binColors(scale.length) };
  }, [matrix, bins, cells]);

  const isNode = (column: string) => resultColumns.some((c) => c.column_id === column && c.column_type === "GraphNodeId");

  function label(header: MatrixHeader, column: string) {
    return isNode(column) ? (
      <Link className="link-default" to={`/graphs/${graph}/nodes/${encodeNodeId(header.key)}`}>
        {header.name}
      </Link>
    ) : (
      header.name
    );
  }

  function transpose() {
    if (onTranspose) {
      onTranspose();
    } else {
      setChanged({ ...view, transposed: !view.transposed });
    }
  }

  // "Top 50 of 173 rows", with a way to see more while the API allows more.
  function topOf(what: "rows" | "columns", shown: number, omitted: number, limit: number, most: number) {
    if (omitted <= 0) {
      return null;
    }
    const key = what === "rows" ? "maxRows" : "maxColumns";
    return (
      <span>
        Top {shown.toLocaleString("en")} of {(shown + omitted).toLocaleString("en")} {what}
        {limit < most && (
          <>
            {" — "}
            <button
              type="button"
              className="text-link-default hover:text-link-dark underline"
              onClick={() => setChanged({ ...view, [key]: Math.min(most, limit * 2) })}
            >
              show more {what}
            </button>
          </>
        )}
      </span>
    );
  }

  // A live run cannot be narrowed, so its cells have no rows to open.
  const canOpen = !!matrix && matrix.truncated === undefined;
  const headedAcross = !!matrix && matrix.columns.length <= MAX_HEADED_ACROSS;

  return (
    <div className="relative w-full min-h-[10rem]">
      {loading && <LoadingOverlay scoped message="Loading matrix..." />}

      {error && <ErrorMessage what="The matrix" error={error} />}

      {matrix && matrix.rows.length === 0 && !loading && <div className="px-4 py-2 text-sm text-neutral-default">No results found</div>}

      {matrix && drawn && matrix.rows.length > 0 && (
        <>
          <div className="flex flex-wrap items-center gap-x-4 gap-y-2 mb-3 text-sm">
            {drawn.scale.length > 0 && (
              <div className="flex flex-wrap items-center gap-x-3 gap-y-1" role="group" aria-label="Legend">
                <span className="text-neutral-dark">{cellsNoun(cells)}:</span>
                {drawn.scale.map((bin, i) => (
                  <span key={i} className="inline-flex items-center gap-1 tabular-nums">
                    <span className="inline-block w-4 h-4 rounded-sm" style={{ backgroundColor: drawn.colors[Math.min(i, drawn.colors.length - 1)].fill }} />
                    {bin.label}
                  </span>
                ))}
              </div>
            )}
            <span className="flex-1" />
            <button type="button" className="px-3 py-1 border border-gray-300 text-sm font-medium rounded hover:bg-gray-50" onClick={transpose}>
              <SwapHoriz />
              &nbsp;Transpose
            </button>
            <a href={apiUrl() + `api/v1/graphs/${graph}/query/${queryId}/matrix.csv?` + requestParams().toString()}>
              <button type="button" className="px-3 py-1 border border-gray-300 text-sm font-medium rounded hover:bg-gray-50">
                <Download />
                &nbsp;Matrix as CSV
              </button>
            </a>
          </div>

          <div className="overflow-auto max-h-[75vh] border border-gray-200 rounded">
            {/* the fills are kept apart by the padding of their cells, not by spacing between
                cells, which would let the table show through the headers that stay in place */}
            <table className="border-separate text-sm" style={{ borderSpacing: 0 }} aria-label={`${rowsColumn} by ${columnsColumn}`}>
              <thead>
                <tr>
                  <th className="sticky top-0 left-0 z-30 bg-white p-2 align-bottom text-left font-normal">
                    <div className="flex flex-col gap-1 text-xs text-neutral-default whitespace-nowrap">
                      <span className="self-end">
                        <OutputBadge size="xs">{columnsColumn}</OutputBadge> →
                      </span>
                      <span>
                        <OutputBadge size="xs">{rowsColumn}</OutputBadge> ↓
                      </span>
                    </div>
                  </th>
                  {matrix.columns.map((column) => (
                    <th key={column.key} scope="col" className="sticky top-0 z-20 bg-white p-1 align-bottom font-normal text-xs" title={column.name}>
                      {headedAcross ? (
                        <div className="mx-auto min-w-[5rem] max-w-[9rem] break-words">{label(column, columnsColumn)}</div>
                      ) : (
                        <div
                          className="mx-auto max-h-56 overflow-hidden text-ellipsis whitespace-nowrap"
                          style={{ writingMode: "vertical-rl", transform: "rotate(180deg)" }}
                        >
                          {label(column, columnsColumn)}
                        </div>
                      )}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {matrix.rows.map((row, r) => (
                  <tr key={row.key}>
                    <th scope="row" className="sticky left-0 z-10 bg-white px-2 py-1 text-left font-normal" title={row.name}>
                      <div className="max-w-[18rem] truncate">{label(row, rowsColumn)}</div>
                    </th>
                    {matrix.columns.map((column, c) => {
                      const value = drawn.values.get(r * matrix.columns.length + c);
                      if (value === undefined) {
                        // empty, and as tall as a cell, so that a row without cells here is a row all the same
                        return (
                          <td key={column.key} className="p-px">
                            <div className="h-8 min-w-[2.25rem]" />
                          </td>
                        );
                      }
                      const color = drawn.colors[Math.min(binOf(drawn.scale, value), drawn.colors.length - 1)];
                      const says = describeCell(cells, value, row.name, column.name);
                      const look = {
                        className: "block w-full min-w-[2.25rem] h-8 px-1 rounded-sm text-xs font-semibold tabular-nums leading-8 text-center",
                        style: { backgroundColor: color.fill, color: color.ink },
                        title: says,
                      };
                      return (
                        <td key={column.key} className="p-px">
                          {canOpen ? (
                            <button
                              type="button"
                              {...look}
                              className={look.className + " cursor-pointer outline-none hover:ring-2 hover:ring-neutral-black focus-visible:ring-2 focus-visible:ring-neutral-black"}
                              aria-label={says}
                              onClick={() => setOpened({ row, column, value })}
                            >
                              {compactValue(value)}
                            </button>
                          ) : (
                            <div {...look}>{compactValue(value)}</div>
                          )}
                        </td>
                      );
                    })}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          <div className="mt-2 flex flex-wrap gap-x-6 gap-y-1 text-sm text-neutral-dark">
            {topOf("rows", matrix.rows.length, matrix.omitted.rows, view.maxRows, MAX_ROWS)}
            {topOf("columns", matrix.columns.length, matrix.omitted.columns, view.maxColumns, MAX_COLUMNS)}
            {matrix.truncated && <span>The query has more rows than a live run reads; this matrix is made from the first of them.</span>}
          </div>
        </>
      )}

      {opened && (
        <Dialog open onClose={() => setOpened(null)} maxWidth="lg" fullWidth>
          <DialogTitle className="flex justify-between items-center">
            <span>
              {opened.row.name} × {opened.column.name}
              <span className="text-sm font-normal text-neutral-default ml-3">
                {cells.startsWith("sum:") ? `${cellsNoun(cells)} ${formatValue(opened.value)}` : `${formatValue(opened.value)} ${cellsNoun(cells, opened.value)}`}
              </span>
            </span>
            <IconButton onClick={() => setOpened(null)} size="small" aria-label="Close">
              <Close />
            </IconButton>
          </DialogTitle>
          <DialogContent dividers>
            <ResultsTable
              graph={graph}
              queryId={queryId}
              params={params}
              resultColumns={resultColumns}
              materialised={materialised}
              initialSelections={{ ...selections, [rowsColumn]: [opened.row.name], [columnsColumn]: [opened.column.name] }}
              initialFreeText={freeText}
            />
          </DialogContent>
        </Dialog>
      )}
    </div>
  );
}
