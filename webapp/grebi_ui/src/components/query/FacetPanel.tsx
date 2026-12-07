import { useEffect, useState } from "react";
import OutputBadge from "./OutputBadge";

// Facet selections: result column -> the values ticked. Values ticked in one
// column are alternatives; columns combine. Sent as repeated `<column>=<value>`
// query params, which the API honours on the materialised path.
export type Selections = Record<string, string[]>;

export type Facets = Record<string, Record<string, number>>;

const FILTER_DEBOUNCE_MS = 350;

/** The selections with one value of a column ticked or unticked. */
export function toggleSelection(selections: Selections, column: string, value: string): Selections {
  const current = selections[column] || [];
  const next = current.includes(value) ? current.filter((v) => v !== value) : [...current, value];
  const out = { ...selections };
  if (next.length > 0) {
    out[column] = next;
  } else {
    delete out[column];
  }
  return out;
}

/** The narrowing as the API takes it: `q` and a repeated parameter per column. */
export function appendNarrowing(params: URLSearchParams, freeText: string, selections: Selections) {
  if (freeText) {
    params.set("q", freeText);
  }
  Object.entries(selections).forEach(([column, values]) => {
    values.forEach((v) => params.append(column, v));
  });
}

interface FacetPanelProps {
  // the result columns in their order, which is the order of the facets
  columns: string[];
  // the breakdowns the API returned: per column, the count of each value
  facets: Facets;
  selections: Selections;
  // the free text that is applied
  freeText: string;
  // the free-text box; a materialised template has one
  showFreeText?: boolean;
  title?: string;
  // what was typed, after a short pause or on Enter
  onFreeText: (text: string) => void;
  onToggle: (column: string, value: string) => void;
  onClear: () => void;
}

/**
 * The sidebar that narrows the rows of a query: a free-text box and, for each
 * column the API gave a breakdown of, its values as tick-boxes with their
 * counts. The results table and the matrix both narrow with it. It renders
 * nothing when there is neither a box nor a breakdown to show.
 */
export default function FacetPanel({
  columns,
  facets,
  selections,
  freeText,
  showFreeText,
  title = "Filter results",
  onFreeText,
  onToggle,
  onClear,
}: FacetPanelProps) {
  const [input, setInput] = useState(freeText);

  // Filter as you type, after a short pause; Enter applies straight away.
  useEffect(() => {
    const t = setTimeout(() => onFreeText(input), FILTER_DEBOUNCE_MS);
    return () => clearTimeout(t);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [input]);

  // Facet columns in result-column order: those with a breakdown, plus any
  // whose ticked values must stay visible even when the breakdown is empty.
  const facetColumns = Array.from(new Set([...columns, ...Object.keys(facets || {}), ...Object.keys(selections)])).filter(
    (col) => (facets[col] && Object.keys(facets[col]).length > 0) || (selections[col] || []).length > 0
  );

  // A column's values with counts; ticked values outside the top-N breakdown
  // are listed without a count so they can be unticked.
  function facetValues(col: string): [string, number | undefined][] {
    const counts = facets[col] || {};
    const rows: [string, number | undefined][] = Object.entries(counts);
    for (const v of selections[col] || []) {
      if (!(v in counts)) {
        rows.push([v, undefined]);
      }
    }
    return rows;
  }

  if (!showFreeText && facetColumns.length === 0) {
    return null;
  }

  const hasNarrowing = !!freeText || Object.keys(selections).length > 0;

  return (
    <aside className="w-full lg:w-72 shrink-0 border border-gray-200 rounded p-3 text-sm">
      <div className="flex items-center justify-between mb-2">
        <span className="font-bold">{title}</span>
        {hasNarrowing && (
          <button
            className="text-xs text-link-default hover:text-link-dark"
            onClick={() => {
              setInput("");
              onClear();
            }}
          >
            Clear all
          </button>
        )}
      </div>
      {showFreeText && (
        <input
          type="text"
          value={input}
          onChange={(e) => setInput(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter") onFreeText(input);
          }}
          placeholder="Filter results…"
          className="border border-gray-300 rounded px-2 py-1 text-sm w-full mb-3"
        />
      )}
      {facetColumns.map((col) => (
        <div key={col} className="mb-3">
          <div className="mb-1">
            <OutputBadge size="xs">{col}</OutputBadge>
          </div>
          <div className="max-h-56 overflow-y-auto pr-1">
            {facetValues(col).map(([value, cnt]) => {
              const ticked = (selections[col] || []).includes(value);
              return (
                <label key={value} className="flex items-center gap-2 py-0.5 rounded cursor-pointer hover:bg-neutral-50" title={value}>
                  <input type="checkbox" className="shrink-0" checked={ticked} onChange={() => onToggle(col, value)} />
                  <span className={`truncate flex-1 ${ticked ? "font-bold" : ""}`}>{value}</span>
                  {cnt !== undefined && <span className="text-neutral-500 tabular-nums">{cnt}</span>}
                </label>
              );
            })}
          </div>
        </div>
      ))}
    </aside>
  );
}
