import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, fireEvent, waitFor, within } from '@testing-library/react'
import { MemoryRouter, Routes, Route, useLocation } from 'react-router-dom'
import EbiQueryMatrixPage from './EbiQueryMatrixPage'
import { EmbeddedContext } from '../../../app/embedded'

vi.mock('../../../app/api', async (importOriginal) => {
  const mod: any = await importOriginal()
  return { ...mod, get: vi.fn(), getPaginated: vi.fn(), post: vi.fn() }
})
import { get, getPaginated, ApiError, Page } from '../../../app/api'
const mockedGet = vi.mocked(get)
const mockedGetPaginated = vi.mocked(getPaginated)

// the studies of an exposure, as the Exposures Portal's template has them
const template = {
  id: 'studies_by_exposure',
  title: 'Studies of an environmental exposure',
  question: 'Which [studies]{study} involve {exposure_id}?',
  description: '',
  graphs: ['g1'],
  topics: [],
  cypher_match_fragment: '',
  cypher_return_fragment: '',
  cypher_count_fragment: '',
  params: [{ param_id: 'exposure_id', param_name: 'Exposure', param_type: 'SourceId' }],
  result_columns: [
    { column_id: 'exposure', column_type: 'GraphNodeId', facet: true },
    { column_id: 'study', column_type: 'GraphNodeId' },
    { column_id: 'resource', column_type: 'string', facet: true },
    { column_id: 'annotated_text', column_type: 'string' },
    { column_id: 'edge_id', column_type: 'EdgeId' },
  ],
  examples: [],
  materialised: true,
}
let served: any = template

const matrix = {
  rows: [{ key: 'ecto:1', name: 'smoking', total: 181 }],
  columns: [
    { key: 'GWAS Catalog', name: 'GWAS Catalog', total: 170 },
    { key: 'PRIDE', name: 'PRIDE', total: 11 },
  ],
  cells: [
    { row: 0, column: 0, value: 170 },
    { row: 0, column: 1, value: 11 },
  ],
  omitted: { rows: 0, columns: 0 },
  cells_kind: 'distinct:study',
  facetFieldToCounts: { exposure: { smoking: 181, metformin: 19 }, resource: { 'GWAS Catalog': 1167, PRIDE: 12 } },
}

function LocationDisplay() {
  const loc = useLocation()
  return <div data-testid="location">{loc.pathname + loc.search}</div>
}

function renderPage(search = '', embedded = false) {
  return render(
    <MemoryRouter initialEntries={[`/graphs/g1/queries/studies_by_exposure/matrix${search}`]}>
      <EmbeddedContext.Provider value={embedded}>
        <Routes>
          <Route path="/graphs/:graph/queries/:queryid/matrix" element={<><EbiQueryMatrixPage /><LocationDisplay /></>} />
        </Routes>
      </EmbeddedContext.Provider>
    </MemoryRouter>
  )
}

const matrixCalls = () => mockedGet.mock.calls.filter((c) => String(c[0]).endsWith('/matrix'))
// the sidebar that narrows the matrix; its values carry the same titles as the matrix's headers
const panel = () => within(screen.getByText('Filter results').closest('aside')!)
const ticked = (value: string) => within(panel().getByTitle(value)).getByRole('checkbox')
const lastAsked = () => matrixCalls().at(-1)![1] as URLSearchParams

beforeEach(() => {
  served = template
  mockedGet.mockReset()
  mockedGetPaginated.mockReset()
  mockedGet.mockImplementation(async (path: string) => {
    if (path === 'api/v1/graphs/g1/query_templates/studies_by_exposure') return served
    if (path === 'api/v1/graphs/g1/query/studies_by_exposure/matrix') return matrix
    if (path === 'api/v1/graphs') return ['g1']
    if (path === 'api/v1/stats') return {}
    throw new Error('unexpected GET ' + path)
  })
  mockedGetPaginated.mockResolvedValue(new Page<any>(0, 0, 0, 0, [], new Map()))
})

describe('EbiQueryMatrixPage', () => {
  it('shows the template with its matrix: by default its first two node or string columns, counting rows', async () => {
    renderPage('?exposure_id=exo:0000002')
    expect(await screen.findByRole('heading', { name: 'Studies of an environmental exposure' })).toBeInTheDocument()
    expect(screen.getByText(/involve/, { selector: 'p' })).toBeInTheDocument()
    await screen.findByRole('link', { name: 'smoking' })

    expect(matrixCalls()).toHaveLength(1)
    expect(lastAsked().toString()).toBe('exposure_id=exo%3A0000002&rows=exposure&columns=study&cells=count&maxRows=50&maxColumns=30')

    const crumbs = within(screen.getByLabelText('breadcrumb'))
    expect(crumbs.getAllByRole('link').map((a) => a.getAttribute('href'))).toEqual([
      '/', '/graphs', '/graphs/g1/queries', '/graphs/g1/queries/studies_by_exposure', '/graphs/g1/queries/studies_by_exposure/matrix',
    ])
    expect(screen.getByRole('link', { name: 'Results table' })).toHaveAttribute('href', '/graphs/g1/queries/studies_by_exposure?exposure_id=exo%3A0000002')
  })

  it('takes the axes, the cells and the limits from the query string', async () => {
    renderPage('?exposure_id=exo:0000002&rows=exposure&columns=resource&cells=distinct:study&maxrows=20&maxColumns=5&bins=3,4')
    await screen.findByRole('link', { name: 'smoking' })
    expect(lastAsked().toString()).toBe('exposure_id=exo%3A0000002&rows=exposure&columns=resource&cells=distinct%3Astudy&maxRows=20&maxColumns=5')
    // the thresholds given are the legend's
    const legend = within(screen.getByRole('group', { name: 'Legend' }))
    expect(['1–2', '3', '4+'].map((label) => legend.getByText(label).textContent)).toEqual(['1–2', '3', '4+'])
    expect(screen.getByLabelText('Rows')).toHaveValue('exposure')
    expect(screen.getByLabelText('Columns')).toHaveValue('resource')
    expect(screen.getByLabelText('Cells')).toHaveValue('distinct:study')
  })

  it('opens with the axes the template names', async () => {
    served = { ...template, matrix: { rows: 'resource', columns: 'exposure', cells: 'distinct:study' } }
    renderPage('?exposure_id=exo:0000002')
    await waitFor(() => expect(matrixCalls()).toHaveLength(1))
    expect(lastAsked().get('rows')).toBe('resource')
    expect(lastAsked().get('columns')).toBe('exposure')
    expect(lastAsked().get('cells')).toBe('distinct:study')
  })

  it('narrows by the result columns of the query string, several values to a column separated by commas, and by q', async () => {
    renderPage('?exposure_id=exo:0000002&rows=exposure&columns=resource&exposure=smoking,exposure to 2\\,4-D&resource=PRIDE&resource=GWAS Catalog&q=cohort')
    await screen.findByRole('link', { name: 'smoking' })
    expect(lastAsked().getAll('exposure')).toEqual(['smoking', 'exposure to 2,4-D'])
    expect(lastAsked().getAll('resource')).toEqual(['PRIDE', 'GWAS Catalog'])
    expect(lastAsked().get('q')).toBe('cohort')
    // the parameter is the template's, not a narrowing
    expect(lastAsked().getAll('exposure_id')).toEqual(['exo:0000002'])

    // the panel shows the narrowing with the counts that came with the matrix
    expect(ticked('smoking')).toBeChecked()
    expect(within(panel().getByTitle('smoking')).getByText('181')).toBeInTheDocument()
    expect(ticked('metformin')).not.toBeChecked()
    expect(ticked('exposure to 2,4-D')).toBeChecked()
    expect(screen.getByPlaceholderText('Filter results…')).toHaveValue('cohort')
  })

  it('ticking a value narrows the matrix, and clearing widens it again', async () => {
    renderPage('?exposure_id=exo:0000002&rows=exposure&columns=resource')
    await screen.findByRole('link', { name: 'smoking' })
    expect(lastAsked().has('exposure')).toBe(false)

    fireEvent.click(ticked('metformin'))
    await waitFor(() => expect(matrixCalls()).toHaveLength(2))
    expect(lastAsked().getAll('exposure')).toEqual(['metformin'])

    fireEvent.click(screen.getByRole('button', { name: 'Clear all' }))
    await waitFor(() => expect(matrixCalls()).toHaveLength(3))
    expect(lastAsked().has('exposure')).toBe(false)
  })

  it('offers no free text for a matrix that was made from a live run, which cannot be narrowed', async () => {
    mockedGet.mockImplementation(async (path: string) => {
      if (path === 'api/v1/graphs/g1/query_templates/studies_by_exposure') return served
      if (path === 'api/v1/graphs/g1/query/studies_by_exposure/matrix') return { ...matrix, facetFieldToCounts: {}, truncated: false }
      if (path === 'api/v1/graphs') return ['g1']
      if (path === 'api/v1/stats') return {}
      throw new Error('unexpected GET ' + path)
    })
    renderPage('?exposure_id=exo:0000002&rows=exposure&columns=resource')
    await screen.findByRole('link', { name: 'smoking' })
    await waitFor(() => expect(screen.queryByPlaceholderText('Filter results…')).toBeNull())
    expect(screen.queryByText('Filter results')).toBeNull()
  })

  it('choosing other axes or cells puts them in the address and asks again', async () => {
    renderPage('?exposure_id=exo:0000002&rows=exposure&columns=resource')
    await screen.findByRole('link', { name: 'smoking' })
    expect(Array.from((screen.getByLabelText('Rows') as HTMLSelectElement).options).map((o) => o.value)).toEqual(['exposure', 'study', 'resource', 'annotated_text'])
    expect(Array.from((screen.getByLabelText('Cells') as HTMLSelectElement).options).map((o) => o.textContent)).toEqual([
      'number of rows', 'distinct exposure', 'distinct study', 'distinct resource', 'distinct annotated_text',
    ])

    fireEvent.change(screen.getByLabelText('Cells'), { target: { value: 'distinct:study' } })
    await waitFor(() => expect(lastAsked().get('cells')).toBe('distinct:study'))
    expect(screen.getByTestId('location')).toHaveTextContent('rows=exposure&columns=resource&cells=distinct%3Astudy')

    // the column of the other axis: the two swap
    fireEvent.change(screen.getByLabelText('Rows'), { target: { value: 'resource' } })
    await waitFor(() => expect(lastAsked().get('rows')).toBe('resource'))
    expect(lastAsked().get('columns')).toBe('exposure')

    fireEvent.click(screen.getByRole('button', { name: /Transpose/ }))
    await waitFor(() => expect(lastAsked().get('rows')).toBe('exposure'))
    expect(screen.getByTestId('location')).toHaveTextContent('rows=exposure&columns=resource&cells=distinct%3Astudy')
  })

  it('pivots the whole table of a template answered from one when the query string gives no parameter', async () => {
    renderPage('?rows=exposure&columns=resource')
    await screen.findByRole('link', { name: 'smoking' })
    expect(lastAsked().has('exposure_id')).toBe(false)
    expect(screen.queryByRole('alert')).toBeNull()
  })

  it('asks for the parameters the query string lacks instead of a matrix, when the query runs live', async () => {
    served = { ...template, materialised: false }
    renderPage('?rows=exposure&columns=resource')
    const alert = await screen.findByRole('alert')
    expect(alert).toHaveTextContent('The matrix needs a value for exposure_id.')
    expect(within(alert).getByRole('link', { name: "Choose the query's inputs" })).toHaveAttribute('href', '/graphs/g1/queries/studies_by_exposure')
    expect(matrixCalls()).toHaveLength(0)
  })

  it('uses the default of a parameter the query string does not give', async () => {
    served = { ...template, params: [{ ...template.params[0], param_default: 'exo:0000002' }] }
    renderPage('?rows=exposure&columns=resource')
    await screen.findByRole('link', { name: 'smoking' })
    expect(lastAsked().get('exposure_id')).toBe('exo:0000002')
  })

  it('says so when the query has no two columns to pivot over', async () => {
    served = { ...template, result_columns: [template.result_columns[0], template.result_columns[4]] }
    renderPage('?exposure_id=exo:0000002')
    expect(await screen.findByText('This query has no two columns to make a matrix of.')).toBeInTheDocument()
    expect(matrixCalls()).toHaveLength(0)
  })

  it('says when there is no such query template', async () => {
    mockedGet.mockImplementation(async (path: string) => {
      if (path === 'api/v1/graphs/g1/query_templates/studies_by_exposure') throw new ApiError(404, path, 'No such template')
      if (path === 'api/v1/graphs') return ['g1']
      if (path === 'api/v1/stats') return {}
      throw new Error('unexpected GET ' + path)
    })
    renderPage('?exposure_id=exo:0000002')
    const alert = await screen.findByRole('alert')
    expect(alert).toHaveTextContent('The query template not found')
    expect(document.querySelector('.spinner-default')).toBeNull()
  })
})

describe('EbiQueryMatrixPage in a widget', () => {
  it('shows the matrix and what narrows it, without breadcrumbs or the choice of axes', async () => {
    // as <grebi-matrix> passes its attributes: in lower case, one value each
    renderPage('?rows=exposure&columns=resource&cells=distinct:study&exposure_id=exo:0000002&maxrows=10&resource=PRIDE,GWAS Catalog', true)
    expect(await screen.findByRole('heading', { name: 'Studies of an environmental exposure' })).toBeInTheDocument()
    await screen.findByRole('link', { name: 'smoking' })
    expect(lastAsked().toString()).toBe(
      'exposure_id=exo%3A0000002&resource=PRIDE&resource=GWAS+Catalog&rows=exposure&columns=resource&cells=distinct%3Astudy&maxRows=10&maxColumns=30'
    )
    expect(screen.queryByLabelText('breadcrumb')).toBeNull()
    expect(screen.queryByLabelText('Rows')).toBeNull()
    expect(screen.queryByRole('link', { name: 'Results table' })).toBeNull()
    expect(screen.getByText('Filter results')).toBeInTheDocument()
    expect(ticked('PRIDE')).toBeChecked()
    expect(ticked('GWAS Catalog')).toBeChecked()
  })

  it('shows the choice of axes on request', async () => {
    renderPage('?rows=exposure&columns=resource&exposure_id=exo:0000002&inputs=true', true)
    await screen.findByRole('link', { name: 'smoking' })
    expect(screen.getByLabelText('Rows')).toHaveValue('exposure')
    expect(lastAsked().has('inputs')).toBe(false)
  })
})
