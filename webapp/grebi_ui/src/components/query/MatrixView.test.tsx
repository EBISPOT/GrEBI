import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, within, fireEvent, waitFor, act } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import MatrixView from './MatrixView'
import { ApiError, Page } from '../../app/api'
import encodeNodeId from '../../encodeNodeId'

const api = vi.hoisted(() => ({ get: vi.fn(), getPaginated: vi.fn() }))

vi.mock('../../app/api', async (importOriginal) => {
  const mod: any = await importOriginal()
  return { ...mod, get: api.get, getPaginated: api.getPaginated }
})

const columns = [
  { column_id: 'trait', column_type: 'GraphNodeId' },
  { column_id: 'exposure', column_type: 'GraphNodeId' },
  { column_id: 'study', column_type: 'GraphNodeId' },
  { column_id: 'resource', column_type: 'string' },
]

// exposures by traits, each cell the studies of both
const matrix = {
  rows: [
    { key: 'ecto:1', name: 'smoking', total: 7 },
    { key: 'ecto:2', name: 'lithium', total: 3 },
  ],
  columns: [
    { key: 'mondo:1', name: 'COPD', total: 5 },
    { key: 'mondo:2', name: 'asthma', total: 4 },
    { key: 'mondo:3', name: 'bipolar disorder', total: 2 },
  ],
  cells: [
    { row: 0, column: 0, value: 4 },
    { row: 0, column: 1, value: 3 },
    { row: 1, column: 1, value: 1 },
    { row: 1, column: 2, value: 2 },
  ],
  omitted: { rows: 0, columns: 0 },
  cells_kind: 'distinct:study',
  facetFieldToCounts: { exposure: { smoking: 181 } },
}

const params = { trait_id: 'mondo:0000001', exposure_id: 'exo:0000002' }

type Props = Parameters<typeof MatrixView>[0]

function view(props: Partial<Props> = {}) {
  return (
    <MemoryRouter>
      <MatrixView graph="g" queryId="q" params={params} rows="exposure" columns="trait" cells="distinct:study" resultColumns={columns} materialised {...props} />
    </MemoryRouter>
  )
}

const requests = (): [string, URLSearchParams][] => api.get.mock.calls as any
const lastRequest = () => requests().at(-1)![1]
const cell = (title: string) => screen.getByTitle(title)
const legend = () => within(screen.getByRole('group', { name: 'Legend' }))

beforeEach(() => {
  api.get.mockReset()
  api.getPaginated.mockReset()
  api.get.mockImplementation(async () => matrix)
  api.getPaginated.mockImplementation(async () => new Page(0, 0, 0, 0, [], new Map()))
})

describe('MatrixView', () => {
  it('asks for the matrix of the query with its parameters and draws a row and a column per header', async () => {
    const onLoaded = vi.fn()
    render(view({ onLoaded }))
    await screen.findByRole('link', { name: 'smoking' })

    expect(requests()).toHaveLength(1)
    expect(requests()[0][0]).toBe('api/v1/graphs/g/query/q/matrix')
    expect(lastRequest().toString()).toBe(
      'trait_id=mondo%3A0000001&exposure_id=exo%3A0000002&rows=exposure&columns=trait&cells=distinct%3Astudy&maxRows=50&maxColumns=30'
    )

    // the labels of a node column lead to the node
    expect(screen.getByRole('link', { name: 'smoking' })).toHaveAttribute('href', `/graphs/g/nodes/${encodeNodeId('ecto:1')}`)
    expect(screen.getByRole('link', { name: 'bipolar disorder' })).toHaveAttribute('href', `/graphs/g/nodes/${encodeNodeId('mondo:3')}`)
    expect(screen.getAllByRole('rowheader').map((h) => h.textContent)).toEqual(['smoking', 'lithium'])
    expect(screen.getAllByRole('columnheader').slice(1).map((h) => h.textContent)).toEqual(['COPD', 'asthma', 'bipolar disorder'])

    // a cell says what it holds; a cell without a value is empty
    expect(cell('4 studies: smoking × COPD')).toHaveTextContent('4')
    expect(cell('1 study: lithium × asthma')).toHaveTextContent('1')
    expect(screen.queryByTitle(/lithium × COPD/)).toBeNull()
    expect(screen.getAllByRole('button', { name: /×/ })).toHaveLength(4)

    // the matrix, with the breakdowns that came with it, goes to whoever narrows it
    expect(onLoaded).toHaveBeenCalledWith(matrix)
    expect(screen.getByRole('link', { name: /Matrix as CSV/ })).toHaveAttribute(
      'href',
      'http://localhost:3000/api/v1/graphs/g/query/q/matrix.csv?' + lastRequest().toString()
    )
  })

  it('colours the cells by tertiles of their values, one hue light to dark, with a legend', async () => {
    render(view())
    await screen.findByRole('link', { name: 'smoking' })
    // the values are 1, 2, 3 and 4
    expect(legend().getByText('studies:')).toBeInTheDocument()
    for (const label of ['1–2', '3', '4+']) {
      expect(legend().getByText(label)).toBeInTheDocument()
    }
    expect(cell('1 study: lithium × asthma')).toHaveStyle({ backgroundColor: '#86b6ef', color: '#111827' })
    expect(cell('2 studies: lithium × bipolar disorder')).toHaveStyle({ backgroundColor: '#86b6ef' })
    expect(cell('3 studies: smoking × asthma')).toHaveStyle({ backgroundColor: '#256abf', color: '#ffffff' })
    expect(cell('4 studies: smoking × COPD')).toHaveStyle({ backgroundColor: '#0d366b', color: '#ffffff' })
  })

  it('takes fixed thresholds for the bins', async () => {
    render(view({ bins: [2] }))
    await screen.findByRole('link', { name: 'smoking' })
    expect(legend().getByText('1')).toBeInTheDocument()
    expect(legend().getByText('2+')).toBeInTheDocument()
    expect(cell('1 study: lithium × asthma')).toHaveStyle({ backgroundColor: '#86b6ef' })
    expect(cell('2 studies: lithium × bipolar disorder')).toHaveStyle({ backgroundColor: '#1c5cab' })
    expect(cell('4 studies: smoking × COPD')).toHaveStyle({ backgroundColor: '#1c5cab' })
  })

  it('labels the values of a string column in plain text', async () => {
    api.get.mockImplementation(async () => ({
      ...matrix,
      columns: [{ key: 'GWAS Catalog', name: 'GWAS Catalog', total: 5 }],
      cells: [{ row: 0, column: 0, value: 5 }],
      cells_kind: 'count',
    }))
    render(view({ columns: 'resource', cells: 'count' }))
    await screen.findByRole('link', { name: 'smoking' })
    expect(screen.getByRole('columnheader', { name: 'GWAS Catalog' })).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'GWAS Catalog' })).toBeNull()
    expect(cell('5 rows: smoking × GWAS Catalog')).toBeInTheDocument()
    expect(legend().getByText('rows:')).toBeInTheDocument()
  })

  it('transposes: the same matrix asked for with its axes swapped', async () => {
    render(view())
    await screen.findByRole('link', { name: 'smoking' })
    fireEvent.click(screen.getByRole('button', { name: /Transpose/ }))
    await waitFor(() => expect(requests()).toHaveLength(2))
    expect(lastRequest().get('rows')).toBe('trait')
    expect(lastRequest().get('columns')).toBe('exposure')
    fireEvent.click(screen.getByRole('button', { name: /Transpose/ }))
    await waitFor(() => expect(requests()).toHaveLength(3))
    expect(lastRequest().get('rows')).toBe('exposure')
  })

  it('leaves transposing to its owner when there is one', async () => {
    const onTranspose = vi.fn()
    render(view({ onTranspose }))
    await screen.findByRole('link', { name: 'smoking' })
    fireEvent.click(screen.getByRole('button', { name: /Transpose/ }))
    expect(onTranspose).toHaveBeenCalledTimes(1)
    expect(requests()).toHaveLength(1)
  })

  it('says how many headers were left out and asks for more of them on request', async () => {
    api.get.mockImplementation(async () => ({ ...matrix, omitted: { rows: 123, columns: 70 } }))
    render(view({ maxColumns: 80 }))
    await screen.findByRole('link', { name: 'smoking' })
    expect(screen.getByText(/Top 2 of 125 rows/)).toBeInTheDocument()
    expect(screen.getByText(/Top 3 of 73 columns/)).toBeInTheDocument()

    fireEvent.click(screen.getByRole('button', { name: 'show more rows' }))
    await waitFor(() => expect(requests()).toHaveLength(2))
    expect(lastRequest().get('maxRows')).toBe('100')
    expect(lastRequest().get('maxColumns')).toBe('80')

    // never more than the API serves
    fireEvent.click(screen.getByRole('button', { name: 'show more columns' }))
    await waitFor(() => expect(requests()).toHaveLength(3))
    expect(lastRequest().get('maxColumns')).toBe('100')
    await waitFor(() => expect(screen.queryByRole('button', { name: 'show more columns' })).toBeNull())
    expect(screen.getByText(/Top 3 of 73 columns/)).toBeInTheDocument()
  })

  it('narrows the matrix by the free text and the selections it is given', async () => {
    const { rerender } = render(view())
    await screen.findByRole('link', { name: 'smoking' })
    rerender(view({ freeText: 'gwas', selections: { resource: ['PRIDE', 'GWAS Catalog'] } }))
    await waitFor(() => expect(requests()).toHaveLength(2))
    expect(lastRequest().get('q')).toBe('gwas')
    expect(lastRequest().getAll('resource')).toEqual(['PRIDE', 'GWAS Catalog'])
  })

  it('opens the rows behind a cell: the results of the query narrowed to its row and column', async () => {
    render(view({ freeText: 'gwas', selections: { exposure: ['smoking', 'lithium'], resource: ['PRIDE'] } }))
    await screen.findByRole('link', { name: 'smoking' })
    expect(api.getPaginated).not.toHaveBeenCalled()

    fireEvent.click(cell('4 studies: smoking × COPD'))
    const dialog = await screen.findByRole('dialog')
    expect(within(dialog).getByText('smoking × COPD')).toBeInTheDocument()
    expect(within(dialog).getByText('4 studies')).toBeInTheDocument()
    await waitFor(() => expect(api.getPaginated).toHaveBeenCalled())
    const [path, asked] = api.getPaginated.mock.calls[0] as [string, URLSearchParams]
    expect(path).toBe('api/v1/graphs/g/query/q')
    expect(asked.get('trait_id')).toBe('mondo:0000001')
    // the row's value replaces what was ticked in its column; the other narrowing stays
    expect(asked.getAll('exposure')).toEqual(['smoking'])
    expect(asked.getAll('trait')).toEqual(['COPD'])
    expect(asked.getAll('resource')).toEqual(['PRIDE'])
    expect(asked.get('q')).toBe('gwas')

    fireEvent.click(within(dialog).getByRole('button', { name: 'Close' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
  })

  it('has no rows to open for a matrix made from a live run, and says when the run was cut short', async () => {
    api.get.mockImplementation(async () => ({ ...matrix, facetFieldToCounts: {}, truncated: true }))
    render(view())
    await screen.findByRole('link', { name: 'smoking' })
    expect(cell('4 studies: smoking × COPD')).toHaveTextContent('4')
    expect(screen.queryByRole('button', { name: /×/ })).toBeNull()
    fireEvent.click(cell('4 studies: smoking × COPD'))
    expect(screen.queryByRole('dialog')).toBeNull()
    expect(screen.getByText(/The query has more rows than a live run reads/)).toBeInTheDocument()
  })

  it('heads many columns upwards and few across', async () => {
    const many = Array.from({ length: 9 }, (_, i) => ({ key: `mondo:${i}`, name: `trait ${i}`, total: 1 }))
    api.get.mockImplementation(async () => ({ ...matrix, columns: many, cells: [{ row: 0, column: 8, value: 1 }] }))
    const { unmount } = render(view())
    const upwards = (await screen.findByRole('link', { name: 'trait 8' })).parentElement!
    expect(upwards.style.writingMode).toBe('vertical-rl')
    unmount()

    api.get.mockImplementation(async () => matrix)
    render(view())
    const across = (await screen.findByRole('link', { name: 'COPD' })).parentElement!
    expect(across.style.writingMode).toBe('')
  })

  it('waits for the parameters, and says when there is nothing or when the matrix cannot be loaded', async () => {
    const { rerender } = render(view({ params: undefined }))
    expect(api.get).not.toHaveBeenCalled()

    api.get.mockImplementation(async () => ({ rows: [], columns: [], cells: [], omitted: { rows: 0, columns: 0 }, cells_kind: 'count' }))
    rerender(view())
    expect(await screen.findByText('No results found')).toBeInTheDocument()
    expect(screen.queryByRole('table')).toBeNull()
    expect(screen.queryByRole('group', { name: 'Legend' })).toBeNull()

    api.get.mockImplementation(async () => {
      throw new ApiError(400, 'u', 'rows: the query has no result column nope')
    })
    rerender(view({ rows: 'nope' }))
    const alert = await screen.findByRole('alert')
    expect(alert).toHaveTextContent('The matrix could not be loaded')
    expect(alert).toHaveTextContent('rows: the query has no result column nope (HTTP 400)')
    expect(screen.queryByText('Loading matrix...')).toBeNull()
  })

  it('ignores a slow earlier answer that arrives after a newer one', async () => {
    let answerFirst!: (m: any) => void
    api.get.mockImplementationOnce(() => new Promise((resolve) => (answerFirst = resolve)))
    api.get.mockImplementation(async () => ({ ...matrix, rows: [{ key: 'ecto:9', name: 'newest', total: 1 }], cells: [] }))
    const { rerender } = render(view())
    expect(screen.getByText('Loading matrix...')).toBeInTheDocument()
    rerender(view({ freeText: 'x' }))
    expect(await screen.findByRole('link', { name: 'newest' })).toBeInTheDocument()
    await act(async () => {
      answerFirst(matrix)
    })
    expect(screen.getByRole('link', { name: 'newest' })).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'smoking' })).toBeNull()
  })
})
