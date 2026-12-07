import { MatrixHint, QueryTemplate, ResultColumn } from "../../model/QueryTemplate";

/**
 * The matrix of a query template, as the API's /query/{id}/matrix returns it,
 * and what the matrix view works out from a template and a matrix without
 * drawing anything: which columns can be its axes, the bins its cells are
 * coloured by, and the words for what a cell holds.
 */

export interface MatrixHeader {
  // the node id of a node column's value, otherwise the value itself
  key: string;
  name: string;
  total: number;
}

export interface MatrixCell {
  row: number;
  column: number;
  value: number;
}

export interface Matrix {
  rows: MatrixHeader[];
  columns: MatrixHeader[];
  cells: MatrixCell[];
  omitted: { rows: number; columns: number };
  cells_kind: string;
  facetFieldToCounts?: Record<string, Record<string, number>>;
  // present only when the matrix was made from a live run of the query
  truncated?: boolean;
}

// The API's defaults and caps for the headers of each axis.
export const DEFAULT_MAX_ROWS = 50;
export const MAX_ROWS = 200;
export const DEFAULT_MAX_COLUMNS = 30;
export const MAX_COLUMNS = 100;

const isNode = (c: ResultColumn) => c.column_type === "GraphNodeId";
const isString = (c: ResultColumn) => (c.column_type || "").toLowerCase() === "string";
const isList = (c: ResultColumn) => c.column_type === "DatasourceList";
const isNumber = (c: ResultColumn) => ["int", "integer", "float"].includes(c.column_type);

/** The result columns whose values can span an axis of the matrix. */
export function axisColumns(columns: ResultColumn[]): ResultColumn[] {
  return (columns || []).filter((c) => isNode(c) || isString(c) || isList(c));
}

/** What a cell can hold for these columns, as the API's `cells` takes it. */
export function cellsOptions(columns: ResultColumn[]): string[] {
  return [
    "count",
    ...(columns || []).filter((c) => isNode(c) || isString(c)).map((c) => `distinct:${c.column_id}`),
    ...(columns || []).filter(isNumber).map((c) => `sum:${c.column_id}`),
  ];
}

/**
 * The matrix a template opens with: the axes its `matrix:` hint names, else
 * its first two node or string columns (a list column only when there are not
 * two of those), counting rows. Null when it has no two columns to pivot over.
 */
export function defaultMatrix(template: QueryTemplate): Required<MatrixHint> | null {
  const axes = axisColumns(template.result_columns);
  const ids = axes.map((c) => c.column_id);
  const hint = template.matrix;
  if (hint && hint.rows && hint.columns && hint.rows !== hint.columns && ids.includes(hint.rows) && ids.includes(hint.columns)) {
    return { rows: hint.rows, columns: hint.columns, cells: hint.cells || "count" };
  }
  const preferred = [...axes.filter((c) => !isList(c)), ...axes.filter(isList)];
  if (preferred.length < 2) {
    return null;
  }
  return { rows: preferred[0].column_id, columns: preferred[1].column_id, cells: "count" };
}

/**
 * The matrix to show for a template, given what was asked for (a page's query
 * string, a widget's attributes): an axis that was not asked for is the
 * template's default for it, or else the first other column that can be one.
 * Whatever was asked is kept as it is, for the API to refuse with its reason.
 * Null when the template has no two columns to pivot over.
 */
export function matrixFor(
  template: QueryTemplate,
  asked: { rows?: string | null; columns?: string | null; cells?: string | null }
): Required<MatrixHint> | null {
  const byDefault = defaultMatrix(template);
  if (!byDefault) {
    return null;
  }
  const ids = axisColumns(template.result_columns).map((c) => c.column_id);
  let rows = asked.rows || undefined;
  let columns = asked.columns || undefined;
  if (!rows) {
    rows = [byDefault.rows, byDefault.columns, ...ids].find((id) => id !== columns);
  }
  if (!columns) {
    columns = [byDefault.columns, byDefault.rows, ...ids].find((id) => id !== rows);
  }
  return { rows: rows!, columns: columns!, cells: asked.cells || byDefault.cells };
}

/** What a cell holds, in the words of a menu: "number of rows", "distinct study", "sum of score". */
export function cellsOptionLabel(cells: string): string {
  const [fn, column] = cells.split(":");
  if (fn === "distinct") return `distinct ${column}`;
  if (fn === "sum") return `sum of ${column}`;
  return "number of rows";
}

/**
 * The values of an attribute that holds several, separated by commas, since
 * an element's attribute cannot repeat as a query parameter can. A comma that
 * belongs to a value is written `\,`.
 */
export function splitValues(value: string): string[] {
  const out: string[] = [];
  let current = "";
  for (let i = 0; i < value.length; i++) {
    if (value[i] === "\\" && value[i + 1] === ",") {
      current += ",";
      i++;
    } else if (value[i] === ",") {
      out.push(current);
      current = "";
    } else {
      current += value[i];
    }
  }
  out.push(current);
  return out.map((v) => v.trim()).filter((v) => v !== "");
}

/** A bin of cell values: from `from`, up to the next bin's `from`. */
export interface Bin {
  from: number;
  label: string;
}

const plain = (n: number) => (Number.isInteger(n) ? String(n) : String(Math.round(n * 100) / 100));

/**
 * The bins the cells are coloured by. Given thresholds, a bin starts at each
 * of them and one more holds everything below the first. Without, tertiles
 * over the distinct values of the cells: a third of the values in each bin, or
 * a bin per value when there are no more than three.
 *
 * `lowest` is what the first bin is labelled from: 1 for counts, which have
 * no smaller value. Whole numbers are labelled as ranges, "1–2", "3", "4+".
 */
export function binsFor(values: number[], thresholds?: number[], lowest?: number): Bin[] {
  const distinct = Array.from(new Set(values)).sort((a, b) => a - b);
  if (distinct.length === 0) {
    return [];
  }
  let starts: number[];
  if (thresholds && thresholds.length > 0) {
    const sorted = Array.from(new Set(thresholds)).sort((a, b) => a - b);
    const first = Math.min(lowest ?? distinct[0], distinct[0]);
    starts = first < sorted[0] ? [first, ...sorted] : sorted;
  } else if (distinct.length <= 3) {
    starts = [...distinct];
  } else {
    starts = [distinct[0], distinct[Math.ceil(distinct.length / 3)], distinct[Math.ceil((2 * distinct.length) / 3)]];
  }
  if (lowest !== undefined && lowest < starts[0]) {
    starts[0] = lowest;
  }
  // no more bins than there are fills to tell them apart: the top one takes the rest
  starts = starts.slice(0, MAX_BINS);
  const whole = distinct.every(Number.isInteger) && starts.every(Number.isInteger);
  return starts.map((from, i) => {
    const next = starts[i + 1];
    let label: string;
    if (next === undefined) {
      label = starts.length === 1 && distinct.length === 1 ? plain(distinct[0]) : whole ? `${from}+` : `≥ ${plain(from)}`;
    } else if (whole) {
      label = next - 1 === from ? String(from) : `${from}–${next - 1}`;
    } else {
      label = i === 0 ? `< ${plain(next)}` : `${plain(from)} – < ${plain(next)}`;
    }
    return { from, label };
  });
}

/** The bin a value falls in: the last one that starts at or below it. */
export function binOf(bins: Bin[], value: number): number {
  let at = 0;
  for (let i = 1; i < bins.length; i++) {
    if (value >= bins[i].from) {
      at = i;
    }
  }
  return at;
}

function plural(noun: string): string {
  if (/[^aeiou]y$/.test(noun)) return noun.slice(0, -1) + "ies";
  if (/(s|x|ch|sh)$/.test(noun)) return noun + "es";
  return noun + "s";
}

/** What the cells count, in words: "rows", "studies" for distinct:study, "total score" for sum:score. */
export function cellsNoun(cells: string, n: number = 2): string {
  const [fn, column] = cells.split(":");
  const words = (column || "").replace(/_/g, " ");
  if (fn === "distinct" && words) {
    return n === 1 ? words : plural(words);
  }
  if (fn === "sum" && words) {
    return `total ${words}`;
  }
  return n === 1 ? "row" : "rows";
}

/** A cell's value for reading: whole numbers as they are, the rest to two decimals. */
export function formatValue(value: number): string {
  return Number.isInteger(value) ? value.toLocaleString("en") : (Math.round(value * 100) / 100).toLocaleString("en");
}

/** A cell's value at the size of a cell: thousands shortened from 10,000 up. */
export function compactValue(value: number): string {
  if (Math.abs(value) >= 10000) {
    return new Intl.NumberFormat("en", { notation: "compact", maximumFractionDigits: 1 }).format(value);
  }
  return Number.isInteger(value) ? String(value) : String(Math.round(value * 100) / 100);
}

/** What a cell says of itself: "4 studies: smoking × COPD". */
export function describeCell(cells: string, value: number, rowName: string, columnName: string): string {
  const what = cells.startsWith("sum:") ? `${cellsNoun(cells)} ${formatValue(value)}` : `${formatValue(value)} ${cellsNoun(cells, value)}`;
  return `${what}: ${rowName} × ${columnName}`;
}

/**
 * The fills of one to five bins and the ink that reads on each: one hue,
 * light to dark, the lightest still plainly a fill beside an empty cell. The
 * ink of each step is the one with the higher contrast on it, never below
 * 4.5:1.
 */
const STEPS: Record<number, { fill: string; ink: string }> = {
  250: { fill: "#86b6ef", ink: "#111827" },
  350: { fill: "#5598e7", ink: "#111827" },
  400: { fill: "#3987e5", ink: "#111827" },
  500: { fill: "#256abf", ink: "#ffffff" },
  550: { fill: "#1c5cab", ink: "#ffffff" },
  600: { fill: "#184f95", ink: "#ffffff" },
  700: { fill: "#0d366b", ink: "#ffffff" },
};
const RAMPS: number[][] = [[250], [250, 550], [250, 500, 700], [250, 400, 550, 700], [250, 350, 500, 600, 700]];

/** The most bins that can be told apart. */
export const MAX_BINS = 5;

export function binColors(bins: number): { fill: string; ink: string }[] {
  if (bins < 1) {
    return [];
  }
  return RAMPS[Math.min(bins, MAX_BINS) - 1].map((step) => STEPS[step]);
}
