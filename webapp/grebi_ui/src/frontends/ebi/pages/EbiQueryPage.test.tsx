import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, fireEvent, waitFor, within, act } from '@testing-library/react'
import { MemoryRouter, Routes, Route, useLocation } from 'react-router-dom'
import EbiQueryPage from './EbiQueryPage'
import { EmbeddedContext } from '../../../app/embedded'

vi.mock('../../../app/api', async (importOriginal) => {
  const mod: any = await importOriginal()
  return { ...mod, get: vi.fn(), getPaginated: vi.fn(), post: vi.fn() }
})
import { get, getPaginated, Page } from '../../../app/api'
const mockedGet = vi.mocked(get)
const mockedGetPaginated = vi.mocked(getPaginated)

// a string parameter keeps the inputs simple (no node autocomplete)
const template = {
  id: 'q1',
  title: 'Diseases associated with a gene',
  question: 'Which [diseases]{disease} are associated with gene {gene_symbol}?',
  description: '',
  graphs: ['g1'],
  topics: [],
  cypher_match_fragment: 'MATCH (g:Gene {symbol: $gene_symbol})-[:associated_with]->(d:Disease)',
  cypher_return_fragment: 'RETURN d AS disease',
  cypher_count_fragment: '',
  params: [{ param_id: 'gene_symbol', param_name: 'Gene symbol', param_type: 'string' }],
  result_columns: [{ column_id: 'disease', column_type: 'GraphNodeId' }],
  examples: [
    { title: 'BRCA1', params: { gene_symbol: 'BRCA1' } },
    { title: 'TP53', params: { gene_symbol: 'TP53' } },
  ],
}
let served: any = template

function LocationDisplay() {
  const loc = useLocation()
  return <div data-testid="location">{loc.pathname + loc.search}</div>
}

// the page with its location, at both of its addresses, as the app's routes have it
function QueryPageAndLocation() {
  return <><EbiQueryPage /><LocationDisplay /></>
}

function renderPage(search = '', embedded = false, tab = '') {
  return render(
    <MemoryRouter initialEntries={[`/graphs/g1/queries/q1${tab}${search}`]}>
      <EmbeddedContext.Provider value={embedded}>
        <Routes>
          <Route path="/graphs/:graph/queries/:queryid" element={<QueryPageAndLocation />} />
          <Route path="/graphs/:graph/queries/:queryid/matrix" element={<QueryPageAndLocation />} />
        </Routes>
      </EmbeddedContext.Provider>
    </MemoryRouter>
  )
}

const twoColumns = { ...template, result_columns: [...template.result_columns, { column_id: 'from_datasources', column_type: 'DatasourceList' }] }
const matrix = {
  rows: [{ key: 'mondo:1', name: 'breast cancer', total: 3 }],
  columns: [{ key: 'OpenTargets', name: 'OpenTargets', total: 3 }],
  cells: [{ row: 0, column: 0, value: 3 }],
  omitted: { rows: 0, columns: 0 },
  cells_kind: 'count',
  facetFieldToCounts: {},
}
const tableCalls = () => mockedGetPaginated.mock.calls.filter((c) => String(c[0]).endsWith('/query/q1'))
const matrixCalls = () => mockedGet.mock.calls.filter((c) => String(c[0]).endsWith('/query/q1/matrix'))

beforeEach(() => {
  served = template
  mockedGet.mockReset()
  mockedGetPaginated.mockReset()
  mockedGet.mockImplementation(async (path: string) => {
    if (path === 'api/v1/graphs/g1/query_templates/q1') return served
    if (path === 'api/v1/graphs/g1/query/q1/matrix') return matrix
    if (path === 'api/v1/graphs') return ['g1']
    if (path === 'api/v1/stats') return {}
    throw new Error('unexpected GET ' + path)
  })
  mockedGetPaginated.mockResolvedValue(new Page<any>(0, 0, 0, 0, [], new Map()))
})

describe('EbiQueryPage', () => {
  it('loads the template and renders its title and question with input/output badges', async () => {
    const { container } = renderPage()
    expect(container.querySelector('.spinner-default')).not.toBeNull()

    expect(await screen.findByRole('heading', { name: 'Diseases associated with a gene' })).toBeInTheDocument()
    expect(mockedGet).toHaveBeenCalledWith('api/v1/graphs/g1/query_templates/q1')
    // the examples repeat the wording in spans; the question itself is the paragraph
    const question = screen.getByText(/are associated with gene/, { selector: 'p' })
    expect(question.querySelector('strong')).toHaveTextContent('diseases')
    expect(within(question).getByText('disease')).toBeInTheDocument()
    expect(within(question).getByText('gene_symbol')).toBeInTheDocument()

    const crumbs = within(screen.getByLabelText('breadcrumb'))
    expect(crumbs.getAllByRole('link').map((a) => a.getAttribute('href'))).toEqual(['/', '/graphs', '/graphs/g1/queries', '/graphs/g1/queries/q1'])
    expect(crumbs.getByRole('link', { name: 'q1' }).querySelector('code')).not.toBeNull()
  })

  it('lists the examples and running one puts its parameters in the URL and fetches results', async () => {
    renderPage()
    const examples = (await screen.findByText('Examples')).parentElement!
    expect(examples.textContent).toContain('Which diseases are associated with gene BRCA1?')
    expect(examples.textContent).toContain('Which diseases are associated with gene TP53?')
    expect(mockedGetPaginated).not.toHaveBeenCalled()

    fireEvent.click(within(examples).getByText('TP53'))
    expect(screen.getByTestId('location')).toHaveTextContent('/graphs/g1/queries/q1?gene_symbol=TP53')
    await waitFor(() => expect(mockedGetPaginated).toHaveBeenCalled())
    // other fetches on the page may come first; what matters is that the query ran
    expect(mockedGetPaginated.mock.calls.map((c) => c[0])).toContain('api/v1/graphs/g1/query/q1')
    expect(screen.getByRole('heading', { name: 'Results' })).toBeInTheDocument()
  })

  it('runs straight away when the parameters are already in the URL', async () => {
    renderPage('?gene_symbol=BRCA1')
    // the heading can render before the query's fetch is recorded, so wait for the call itself;
    // other fetches on the page may come first, what matters is that the query ran
    await waitFor(() => expect(mockedGetPaginated.mock.calls.map((c) => c[0])).toContain('api/v1/graphs/g1/query/q1'))
    expect(await screen.findByRole('heading', { name: 'Results' })).toBeInTheDocument()
    expect(screen.getByDisplayValue('BRCA1')).toBeInTheDocument()
  })

  it('shows the results as a Table tab and a Matrix tab when the template has two columns to pivot over', async () => {
    served = twoColumns
    renderPage('?gene_symbol=BRCA1')
    expect(await screen.findByRole('heading', { name: 'Results' })).toBeInTheDocument()
    expect(screen.getByRole('tab', { name: 'Table' })).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByRole('tab', { name: 'Matrix' })).toHaveAttribute('aria-selected', 'false')
    expect(screen.queryByRole('link', { name: 'Matrix' })).toBeNull()
    // the matrix is not asked for until its tab is opened
    expect(matrixCalls()).toHaveLength(0)
  })

  it('opens the matrix in its tab, at an address of its own, and keeps the table for the way back', async () => {
    served = twoColumns
    renderPage('?gene_symbol=BRCA1')
    await waitFor(() => expect(tableCalls()).toHaveLength(1))

    fireEvent.click(screen.getByRole('tab', { name: 'Matrix' }))
    expect(screen.getByTestId('location')).toHaveTextContent('/graphs/g1/queries/q1/matrix?gene_symbol=BRCA1')
    expect(await screen.findByRole('link', { name: 'breast cancer' })).toBeInTheDocument()
    expect(screen.getByRole('tab', { name: 'Matrix' })).toHaveAttribute('aria-selected', 'true')
    expect((matrixCalls()[0][1] as URLSearchParams).get('gene_symbol')).toBe('BRCA1')
    // the inputs stay above both tabs, and the table is there but out of sight
    expect(screen.getByDisplayValue('BRCA1')).toBeInTheDocument()
    expect(document.getElementById('results-table')).not.toBeVisible()
    expect(document.getElementById('results-matrix')).toBeVisible()

    fireEvent.click(screen.getByRole('tab', { name: 'Table' }))
    expect(screen.getByTestId('location')).toHaveTextContent('/graphs/g1/queries/q1?gene_symbol=BRCA1')
    expect(document.getElementById('results-table')).toBeVisible()
    expect(document.getElementById('results-matrix')).not.toBeVisible()
    // neither view was asked for again: each is as it was left
    await act(async () => {})
    expect(tableCalls()).toHaveLength(1)
    expect(matrixCalls()).toHaveLength(1)
  })

  it('opens on the Matrix tab at the matrix address', async () => {
    served = twoColumns
    renderPage('?gene_symbol=BRCA1', false, '/matrix')
    expect(await screen.findByRole('link', { name: 'breast cancer' })).toBeInTheDocument()
    expect(screen.getByRole('tab', { name: 'Matrix' })).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByDisplayValue('BRCA1')).toBeInTheDocument()
  })

  it('carries the inputs as they are now to the other tab, not as the address had them', async () => {
    served = twoColumns
    renderPage('?gene_symbol=BRCA1')
    await waitFor(() => expect(tableCalls()).toHaveLength(1))
    fireEvent.change(screen.getByDisplayValue('BRCA1'), { target: { value: 'TP53' } })
    await waitFor(() => expect(tableCalls()).toHaveLength(2))

    fireEvent.click(screen.getByRole('tab', { name: 'Matrix' }))
    expect(screen.getByTestId('location')).toHaveTextContent('/graphs/g1/queries/q1/matrix?gene_symbol=TP53')
    await waitFor(() => expect(matrixCalls()).toHaveLength(1))
    expect((matrixCalls()[0][1] as URLSearchParams).get('gene_symbol')).toBe('TP53')
    expect(screen.getByDisplayValue('TP53')).toBeInTheDocument()
  })

  it('in a widget the results are the table, with a link to their matrix', async () => {
    served = twoColumns
    renderPage('?gene_symbol=BRCA1', true)
    expect(await screen.findByRole('heading', { name: 'Results' })).toBeInTheDocument()
    expect(screen.queryByRole('tab')).toBeNull()
    expect(screen.getByRole('link', { name: 'Matrix' })).toHaveAttribute('href', '/graphs/g1/queries/q1/matrix?gene_symbol=BRCA1')
  })

  it('has no tabs for a template with a single column to pivot over', async () => {
    renderPage('?gene_symbol=BRCA1')
    expect(await screen.findByRole('heading', { name: 'Results' })).toBeInTheDocument()
    expect(screen.queryByRole('tab')).toBeNull()
    expect(screen.queryByRole('link', { name: 'Matrix' })).toBeNull()
  })

  it('has no examples sidebar for templates without examples', async () => {
    served = { ...template, examples: [] }
    renderPage()
    await screen.findByRole('heading', { name: 'Diseases associated with a gene' })
    expect(screen.queryByText('Examples')).toBeNull()
  })

  it('shows the generated code and the Cypher query in tabs', async () => {
    renderPage()
    await screen.findByRole('heading', { name: 'Diseases associated with a gene' })
    for (const tab of ['cURL', 'Python', 'R', 'Cypher Query']) {
      expect(screen.getByRole('button', { name: tab })).toBeInTheDocument()
    }
    fireEvent.click(screen.getByRole('button', { name: 'Cypher Query' }))
    expect(document.querySelector('pre.bg-slate-900')!.textContent).toContain('MATCH (g:Gene {symbol: $gene_symbol})')
  })
})

describe('EbiQueryPage in a widget', () => {
  const queryCalls = () => mockedGetPaginated.mock.calls.filter((c) => String(c[0]).includes('/query/'))

  it('shows the results alone when every parameter is given, without breadcrumbs or code', async () => {
    renderPage('?gene_symbol=BRCA1', true)
    expect(await screen.findByRole('heading', { name: 'Diseases associated with a gene' })).toBeInTheDocument()
    await waitFor(() => expect(queryCalls()).toHaveLength(1))
    expect((queryCalls()[0][1] as URLSearchParams).get('gene_symbol')).toBe('BRCA1')
    expect(screen.getByRole('heading', { name: 'Results' })).toBeInTheDocument()
    expect(screen.queryByRole('heading', { name: 'Inputs' })).toBeNull()
    expect(screen.queryByText('Examples')).toBeNull()
    expect(screen.queryByRole('button', { name: 'cURL' })).toBeNull()
    expect(screen.queryByLabelText('breadcrumb')).toBeNull()
  })

  it('shows the inputs and the examples when a parameter is missing', async () => {
    renderPage('', true)
    expect(await screen.findByRole('heading', { name: 'Inputs' })).toBeInTheDocument()
    expect(screen.getByText('Examples')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'cURL' })).toBeNull()
    expect(queryCalls()).toHaveLength(0)
  })

  it('shows the inputs on request even with every parameter given', async () => {
    renderPage('?gene_symbol=BRCA1&inputs=true', true)
    expect(await screen.findByRole('heading', { name: 'Inputs' })).toBeInTheDocument()
    expect(screen.getByDisplayValue('BRCA1')).toBeInTheDocument()
    await waitFor(() => expect(queryCalls()).toHaveLength(1))
  })
})

describe('EbiQueryPage errors', () => {
  it('says when there is no such query template', async () => {
    const { ApiError } = await import('../../../app/api')
    mockedGet.mockImplementation(async (path: string) => {
      if (path === 'api/v1/graphs/g1/query_templates/q1') throw new ApiError(404, path, 'No such template')
      if (path === 'api/v1/graphs') return ['g1']
      if (path === 'api/v1/stats') return {}
      throw new Error('unexpected GET ' + path)
    })
    renderPage()
    const alert = await screen.findByRole('alert')
    expect(alert).toHaveTextContent('The query template not found')
    expect(alert).toHaveTextContent('No such template')
    expect(document.querySelector('.spinner-default')).toBeNull()
  })
})
