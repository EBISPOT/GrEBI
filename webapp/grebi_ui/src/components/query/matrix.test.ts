import { describe, it, expect } from 'vitest'
import {
  axisColumns,
  binColors,
  binOf,
  binsFor,
  cellsNoun,
  cellsOptionLabel,
  cellsOptions,
  compactValue,
  defaultMatrix,
  describeCell,
  formatValue,
  matrixFor,
  splitValues,
} from './matrix'

const columns = [
  { column_id: 'trait', column_type: 'GraphNodeId' },
  { column_id: 'exposure', column_type: 'GraphNodeId' },
  { column_id: 'study', column_type: 'GraphNodeId' },
  { column_id: 'resource', column_type: 'string' },
  { column_id: 'from_datasources', column_type: 'DatasourceList' },
  { column_id: 'score', column_type: 'float' },
  { column_id: 'n', column_type: 'int' },
  { column_id: 'pubmed_id', column_type: 'PubmedId' },
  { column_id: 'edge_id', column_type: 'EdgeId' },
]

const template = (result_columns: any[], matrix?: any): any => ({ id: 'q', params: [], result_columns, matrix })

describe('the columns of a matrix', () => {
  it('an axis is a node, string or datasource-list column', () => {
    expect(axisColumns(columns).map((c) => c.column_id)).toEqual(['trait', 'exposure', 'study', 'resource', 'from_datasources'])
    expect(axisColumns(undefined as any)).toEqual([])
  })

  it('a cell counts rows, the distinct values of a node or string column, or sums a number', () => {
    expect(cellsOptions(columns)).toEqual(['count', 'distinct:trait', 'distinct:exposure', 'distinct:study', 'distinct:resource', 'sum:score', 'sum:n'])
    expect(cellsOptions(columns).map(cellsOptionLabel).slice(0, 2)).toEqual(['number of rows', 'distinct trait'])
    expect(cellsOptionLabel('sum:score')).toBe('sum of score')
  })

  it('opens with the first two node or string columns, counting rows', () => {
    expect(defaultMatrix(template(columns))).toEqual({ rows: 'trait', columns: 'exposure', cells: 'count' })
    // a list column only when there are not two others
    expect(defaultMatrix(template([columns[4], columns[0], columns[5]]))).toEqual({ rows: 'trait', columns: 'from_datasources', cells: 'count' })
    expect(defaultMatrix(template([columns[0], columns[5], columns[8]]))).toBeNull()
  })

  it('opens with the axes the template names', () => {
    expect(defaultMatrix(template(columns, { rows: 'exposure', columns: 'resource', cells: 'distinct:study' }))).toEqual({
      rows: 'exposure',
      columns: 'resource',
      cells: 'distinct:study',
    })
    expect(defaultMatrix(template(columns, { rows: 'exposure', columns: 'resource' }))!.cells).toBe('count')
    // a hint that names no axis is passed over
    expect(defaultMatrix(template(columns, { rows: 'exposure', columns: 'score' }))).toEqual({ rows: 'trait', columns: 'exposure', cells: 'count' })
    expect(defaultMatrix(template(columns, { rows: 'exposure', columns: 'exposure' }))!.rows).toBe('trait')
  })

  it('takes what was asked for and fills in the rest', () => {
    const hinted = template(columns, { rows: 'exposure', columns: 'resource', cells: 'distinct:study' })
    expect(matrixFor(hinted, {})).toEqual({ rows: 'exposure', columns: 'resource', cells: 'distinct:study' })
    expect(matrixFor(hinted, { rows: 'trait', columns: 'study', cells: 'count' })).toEqual({ rows: 'trait', columns: 'study', cells: 'count' })
    // one axis asked for: the other is the default that is left
    expect(matrixFor(hinted, { rows: 'resource' })).toEqual({ rows: 'resource', columns: 'exposure', cells: 'distinct:study' })
    expect(matrixFor(hinted, { columns: 'exposure' })).toEqual({ rows: 'resource', columns: 'exposure', cells: 'distinct:study' })
    expect(matrixFor(template(columns), { columns: 'trait' })).toEqual({ rows: 'exposure', columns: 'trait', cells: 'count' })
    // what the API will refuse is kept for it to refuse
    expect(matrixFor(hinted, { rows: 'score', columns: 'nope' })).toEqual({ rows: 'score', columns: 'nope', cells: 'distinct:study' })
    expect(matrixFor(template([columns[0]]), { rows: 'trait', columns: 'x' })).toBeNull()
  })
})

describe('splitValues', () => {
  it('splits on commas, trims, and keeps an escaped comma', () => {
    expect(splitValues('smoking, metformin,lithium')).toEqual(['smoking', 'metformin', 'lithium'])
    expect(splitValues('GWAS Catalog')).toEqual(['GWAS Catalog'])
    expect(splitValues('exposure to 2\\,4-D,smoking')).toEqual(['exposure to 2,4-D', 'smoking'])
    expect(splitValues('a,,b,')).toEqual(['a', 'b'])
    expect(splitValues('')).toEqual([])
    expect(splitValues('C:\\path')).toEqual(['C:\\path'])
  })
})

describe('the bins the cells are coloured by', () => {
  const labels = (values: number[], thresholds?: number[], lowest?: number) => binsFor(values, thresholds, lowest).map((b) => b.label)

  it('are tertiles of the distinct values when no thresholds are given', () => {
    expect(labels([1, 1, 2, 3, 4, 7, 12], undefined, 1)).toEqual(['1–2', '3–6', '7+'])
    expect(labels([1, 2, 3, 4], undefined, 1)).toEqual(['1–2', '3', '4+'])
    // the first bin of a count starts at 1 whatever the least cell is
    expect(labels([2, 3, 5, 9], undefined, 1)).toEqual(['1–4', '5–8', '9+'])
    expect(binsFor([2, 3, 5, 9], undefined, 1).map((b) => b.from)).toEqual([1, 5, 9])
  })

  it('are one per value when there are no more than three', () => {
    expect(labels([1, 2, 5, 5], undefined, 1)).toEqual(['1', '2–4', '5+'])
    expect(labels([3, 3], undefined, 1)).toEqual(['3'])
    expect(labels([1, 2], undefined, 1)).toEqual(['1', '2+'])
    expect(labels([])).toEqual([])
  })

  it('start at the thresholds given, with one more below the first', () => {
    expect(labels([1, 2, 3, 4, 7], [3, 4], 1)).toEqual(['1–2', '3', '4+'])
    // the legend does not depend on which values the cells happen to hold
    expect(labels([3, 5], [3, 4], 1)).toEqual(['1–2', '3', '4+'])
    expect(labels([6, 7], [10, 5])).toEqual(['5–9', '10+'])
    // no more bins than there are fills to tell apart
    expect(labels([1, 50], [2, 3, 4, 5, 6, 7], 1)).toEqual(['1', '2', '3', '4', '5+'])
  })

  it('are labelled by their bounds when the values are not whole', () => {
    expect(labels([0.5, 1.5, 2.5, 4])).toEqual(['< 2.5', '2.5 – < 4', '≥ 4'])
    expect(labels([2.5, 7], [5])).toEqual(['< 5', '≥ 5'])
    expect(labels([0.123456])).toEqual(['0.12'])
  })

  it('a value falls in the last bin that starts at or below it', () => {
    const bins = binsFor([1, 2, 3, 4, 7], [3, 4], 1)
    expect([1, 2, 3, 4, 9].map((v) => binOf(bins, v))).toEqual([0, 0, 1, 2, 2])
    expect(binOf(binsFor([0.5, 1.5, 2.5, 4]), 2.49)).toBe(0)
  })

  it('have a fill each, light to dark, and an ink that reads on it', () => {
    expect(binColors(0)).toEqual([])
    for (let n = 1; n <= 5; n++) {
      const colors = binColors(n)
      expect(colors).toHaveLength(n)
      expect(new Set(colors.map((c) => c.fill)).size).toBe(n)
      expect(colors[0]).toEqual({ fill: '#86b6ef', ink: '#111827' })
    }
    expect(binColors(3).map((c) => c.ink)).toEqual(['#111827', '#ffffff', '#ffffff'])
    expect(binColors(9)).toHaveLength(5)
  })
})

describe('the words for a cell', () => {
  it('names what the cells count', () => {
    expect(cellsNoun('count')).toBe('rows')
    expect(cellsNoun('count', 1)).toBe('row')
    expect(cellsNoun('distinct:study')).toBe('studies')
    expect(cellsNoun('distinct:study', 1)).toBe('study')
    expect(cellsNoun('distinct:study_accession')).toBe('study accessions')
    expect(cellsNoun('distinct:process')).toBe('processes')
    expect(cellsNoun('distinct:gene')).toBe('genes')
    expect(cellsNoun('sum:score')).toBe('total score')
  })

  it('says what a cell holds', () => {
    expect(describeCell('distinct:study', 4, 'smoking', 'COPD')).toBe('4 studies: smoking × COPD')
    expect(describeCell('distinct:study', 1, 'smoking', 'COPD')).toBe('1 study: smoking × COPD')
    expect(describeCell('count', 1234, 'a', 'b')).toBe('1,234 rows: a × b')
    expect(describeCell('sum:score', 2.456, 'a', 'b')).toBe('total score 2.46: a × b')
  })

  it('writes a value in full, and short at the size of a cell', () => {
    expect(formatValue(12345)).toBe('12,345')
    expect(formatValue(0.126)).toBe('0.13')
    expect(compactValue(9999)).toBe('9999')
    expect(compactValue(12345)).toBe('12.3K')
    expect(compactValue(2.456)).toBe('2.46')
  })
})
