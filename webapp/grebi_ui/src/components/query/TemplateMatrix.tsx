import { useMemo, useState } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { useEmbedded } from "../../app/embedded";
import { QueryTemplate } from "../../model/QueryTemplate";
import FacetPanel, { Selections, toggleSelection } from "./FacetPanel";
import MatrixView from "./MatrixView";
import {
  DEFAULT_MAX_COLUMNS,
  DEFAULT_MAX_ROWS,
  MAX_COLUMNS,
  MAX_ROWS,
  Matrix,
  axisColumns,
  cellsOptionLabel,
  cellsOptions,
  matrixFor,
  splitValues,
} from "./matrix";

// what the page's query string says of the matrix itself; anything else is a
// parameter of the template or narrows its rows
const OPTIONS = new Set(["rows", "columns", "cells", "bins", "maxrows", "maxcolumns", "q", "inputs"]);

/** A whole number of the query string within the API's limits, or the default. */
function limit(value: string | null, byDefault: number, most: number): number {
  const n = value === null ? NaN : parseInt(value, 10);
  return Number.isFinite(n) ? Math.max(1, Math.min(most, n)) : byDefault;
}

/**
 * The matrix of a query template with its controls and its narrowing: on the
 * matrix page and in <grebi-matrix> the template's parameters come from the
 * query string; beside the results table of the query page (`given`) they are
 * the inputs that page submitted, and the way back to the table is its tab.
 */
export default function TemplateMatrix({ graph, template, given }: {
  graph: string;
  template: QueryTemplate;
  // the parameter values of the page the matrix is a tab of
  given?: Record<string, string>;
}) {
  const [searchParams, setSearchParams] = useSearchParams();
  const embedded = useEmbedded();
  const asked = searchParams.toString();

  // an element's attributes arrive in lower case, so the options are read that way
  const option = (name: string) => {
    for (const [key, value] of Array.from(searchParams.entries())) {
      if (key.toLowerCase() === name) return value;
    }
    return null;
  };

  const templateParams = template.params || [];
  // A query answered from its table holds the rows of every value, so a
  // parameter left out narrows nothing; a live query needs them all.
  const parametersOptional = !!template.materialised;
  const missing = given || parametersOptional ? [] : templateParams.filter((p) => (searchParams.get(p.param_id) ?? p.param_default ?? "") === "").map((p) => p.param_id);
  // memoised on the query string: a new object each render would refetch the matrix forever
  const paramValues = useMemo(() => {
    if (given) {
      return given;
    }
    const values: Record<string, string> = {};
    for (const p of templateParams) {
      const value = searchParams.get(p.param_id) ?? p.param_default ?? "";
      if (value === "") {
        if (parametersOptional) {
          continue;
        }
        return undefined;
      }
      values[p.param_id] = value;
    }
    return values;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [template, asked, given]);

  const binsAsked = option("bins");
  const bins = useMemo(() => {
    const thresholds = splitValues(binsAsked || "").map(Number).filter(Number.isFinite);
    return thresholds.length > 0 ? thresholds : undefined;
  }, [binsAsked]);

  // The narrowing starts from the query string and is the visitor's from then on.
  const [selections, setSelections] = useState<Selections>(() => {
    const taken = new Set([...templateParams.map((p) => p.param_id), ...Array.from(OPTIONS)]);
    const out: Selections = {};
    for (const column of template.result_columns || []) {
      if (taken.has(column.column_id)) {
        continue;
      }
      const values = searchParams.getAll(column.column_id).flatMap(splitValues);
      if (values.length > 0) {
        out[column.column_id] = Array.from(new Set(values));
      }
    }
    return out;
  });
  const [freeText, setFreeText] = useState<string>(() => (searchParams.get("q") || "").trim());
  // the matrix last shown: its breakdowns are the panel's counts
  const [shown, setShown] = useState<Matrix | null>(null);

  const matrix = matrixFor(template, { rows: option("rows"), columns: option("columns"), cells: option("cells") });
  const queryPage = `/graphs/${graph}/queries/${template.id}` + (paramValues ? `?${new URLSearchParams(paramValues)}` : "");

  if (!matrix) {
    return <p className="my-4 text-neutral-dark">This query has no two columns to make a matrix of.</p>;
  }

  // Another matrix of the same rows: the choice goes in the address, so that it can be linked to.
  function show(next: { rows?: string; columns?: string; cells?: string }) {
    const p = new URLSearchParams(searchParams);
    p.set("rows", next.rows ?? matrix!.rows);
    p.set("columns", next.columns ?? matrix!.columns);
    p.set("cells", next.cells ?? matrix!.cells);
    setSearchParams(p, { replace: true });
  }

  // The inputs appear on the site, and in a widget on request, as the query page's do.
  const showInputs = !embedded || !!given || option("inputs") === "true";
  const axes = axisColumns(template.result_columns).map((c) => c.column_id);
  const select = "border border-gray-300 rounded px-2 py-1 bg-white";

  return (
    <div>
      {showInputs && (
        <div className="flex flex-wrap items-center gap-x-6 gap-y-2 mb-4 text-sm">
          <label className="inline-flex items-center gap-2">
            Rows
            {/* choosing the other axis's column swaps the two */}
            <select className={select} value={matrix.rows} onChange={(e) => show({ rows: e.target.value, columns: e.target.value === matrix.columns ? matrix.rows : matrix.columns })}>
              {axes.map((id) => <option key={id} value={id}>{id}</option>)}
            </select>
          </label>
          <label className="inline-flex items-center gap-2">
            Columns
            <select className={select} value={matrix.columns} onChange={(e) => show({ columns: e.target.value, rows: e.target.value === matrix.rows ? matrix.columns : matrix.rows })}>
              {axes.map((id) => <option key={id} value={id}>{id}</option>)}
            </select>
          </label>
          <label className="inline-flex items-center gap-2">
            Cells
            <select className={select} value={matrix.cells} onChange={(e) => show({ cells: e.target.value })}>
              {cellsOptions(template.result_columns).map((cells) => <option key={cells} value={cells}>{cellsOptionLabel(cells)}</option>)}
            </select>
          </label>
          {/* as a tab of the query page, the table is the tab beside it */}
          {!given && <span className="flex-1" />}
          {!given && <Link className="link-default" to={queryPage}>Results table</Link>}
        </div>
      )}

      {missing.length > 0 ? (
        <div role="alert" className="my-4 rounded-md border border-yellow-300 bg-yellow-50 px-4 py-3 text-yellow-900">
          The matrix needs a value for {missing.join(", ")}. <Link className="link-default" to={queryPage}>Choose the query's inputs</Link>
        </div>
      ) : (
        <div className="mt-4 flex flex-col lg:flex-row gap-6 items-start">
          <FacetPanel
            columns={(template.result_columns || []).map((c) => c.column_id)}
            facets={shown?.facetFieldToCounts || {}}
            selections={selections}
            freeText={freeText}
            // a matrix made from a live run (it says whether it was truncated) cannot be narrowed
            showFreeText={!!template.materialised && shown?.truncated === undefined}
            onFreeText={(text) => setFreeText(text.trim())}
            onToggle={(column, value) => setSelections((prev) => toggleSelection(prev, column, value))}
            onClear={() => {
              setFreeText("");
              setSelections({});
            }}
          />
          <div className="flex-1 min-w-0 w-full">
            <MatrixView
              graph={graph}
              queryId={template.id}
              params={paramValues}
              rows={matrix.rows}
              columns={matrix.columns}
              cells={matrix.cells}
              maxRows={limit(option("maxrows"), DEFAULT_MAX_ROWS, MAX_ROWS)}
              maxColumns={limit(option("maxcolumns"), DEFAULT_MAX_COLUMNS, MAX_COLUMNS)}
              bins={bins}
              resultColumns={template.result_columns || []}
              materialised={!!template.materialised}
              freeText={freeText}
              selections={selections}
              onLoaded={setShown}
              onTranspose={() => show({ rows: matrix.columns, columns: matrix.rows })}
            />
          </div>
        </div>
      )}
    </div>
  );
}
