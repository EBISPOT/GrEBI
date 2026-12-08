import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'
import { render, screen, fireEvent, waitFor, act, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import QueryInterface from './QueryInterface'
import { Page } from '../../app/api'

const api = vi.hoisted(() => ({ getPaginated: vi.fn() }))

vi.mock('../../app/api', async (importOriginal) => {
  const mod: any = await importOriginal()
  return { ...mod, getPaginated: api.getPaginated }
})

const psoriasis = {
  'grebi:nodeId': 'n-psoriasis',
  'grebi:curie': 'mondo:0005083',
  'grebi:name': ['psoriasis'],
  'grebi:type': ['biolink:Disease'],
  'grebi:sourceIds': ['mondo:0005083'],
}
const resultRows = [{ study: { 'grebi:nodeId': 'GCST1', 'grebi:name': ['Study one'] } }]

const base: any = {
  id: 'gwas_studies_by_disease',
  title: 'GWAS studies by disease',
  question: 'What GWAS [studies]{study} report {disease_id}?',
  description: '',
  graphs: ['g'],
  topics: [],
  cypher_match_fragment: 'MATCH (study:Study)',
  cypher_return_fragment: 'RETURN study',
  cypher_count_fragment: '',
  params: [{ param_id: 'disease_id', param_name: 'Disease', param_type: 'SourceId', values_with_type: 'biolink:Disease' }],
  result_columns: [{ column_id: 'study', column_type: 'GraphNodeId' }],
  examples: [{ title: 'psoriasis', params: { disease_id: 'mondo:0005083' } }],
}
const textTemplate = {
  ...base,
  id: 'genes_on_chromosome',
  params: [
    { param_id: 'chrom', param_name: 'Chromosome', param_type: 'string' },
    { param_id: 'min_score', param_name: 'Minimum score', param_type: 'float', param_default: '0.5' },
  ],
}
const noParams = { ...base, id: 'all_studies', params: [] }

const queryCalls = () => api.getPaginated.mock.calls.filter((c) => String(c[0]).includes('/query/'))
const nodeCalls = () => api.getPaginated.mock.calls.filter((c) => String(c[0]).endsWith('/nodes'))

function renderInterface(template: any, search = '', sidebar?: React.ReactNode) {
  return render(
    <MemoryRouter initialEntries={[`/graphs/g/queries/${template.id}${search}`]}>
      <QueryInterface graph="g" queryTemplate={template} sidebar={sidebar} />
    </MemoryRouter>
  )
}

let log: ReturnType<typeof vi.spyOn>
beforeEach(() => {
  // "Submitting values:" is logged on every submit
  log = vi.spyOn(console, 'log').mockImplementation(() => {})
  api.getPaginated.mockReset()
  api.getPaginated.mockImplementation(async (path: string) =>
    path.endsWith('/nodes')
      ? new Page(0, 1, 1, 1, [psoriasis], new Map())
      : new Page(0, resultRows.length, 1, resultRows.length, resultRows, {} as any)
  )
})
afterEach(() => log.mockRestore())

describe('QueryInterface', () => {
  it('shows the code tabs and an input row per parameter, and waits before querying', () => {
    const { container } = renderInterface(base)
    for (const tab of ['cURL', 'Python', 'R', 'Cypher Query']) {
      expect(screen.getByRole('button', { name: tab })).toBeInTheDocument()
    }
    expect(container.querySelector('pre')!.textContent).toContain('/api/v1/graphs/g/query/gwas_studies_by_disease.csv')
    expect(screen.getByText('Inputs')).toBeInTheDocument()
    expect(screen.getByText('disease_id')).toBeInTheDocument()
    expect(screen.getByPlaceholderText('Type to search…')).toBeInTheDocument()
    expect(screen.queryByText('Results')).toBeNull()
    expect(api.getPaginated).not.toHaveBeenCalled()
  })

  it('resolves a SourceId from the query string, shows the node and runs the query with its curie', async () => {
    renderInterface(base, '?disease_id=mondo:0005083')
    await waitFor(() => expect(nodeCalls()).toHaveLength(1))
    expect(nodeCalls()[0]).toEqual(['api/v1/graphs/g/nodes', { 'grebi:sourceIds': 'mondo:0005083', resolve: 'false' }])

    expect(await screen.findByDisplayValue('psoriasis')).toBeInTheDocument()
    // the node shows a render before the query is submitted, so the heading is waited for
    expect(await screen.findByText('Results')).toBeInTheDocument()
    await waitFor(() => expect(queryCalls()).toHaveLength(1))
    const [path, params] = queryCalls()[0]
    expect(path).toBe('api/v1/graphs/g/query/gwas_studies_by_disease')
    expect(params.get('disease_id')).toBe('mondo:0005083')
    expect(await screen.findByRole('link', { name: 'Study one' })).toBeInTheDocument()
  })

  it('takes text parameters from the query string, falling back to declared defaults', async () => {
    renderInterface(textTemplate, '?chrom=7')
    await waitFor(() => expect(queryCalls()).toHaveLength(1))
    const params = queryCalls()[0][1]
    expect(params.get('chrom')).toBe('7')
    expect(params.get('min_score')).toBe('0.5')
    expect(screen.getByDisplayValue('7')).toBeInTheDocument()
    expect(screen.getByDisplayValue('0.5')).toBeInTheDocument()
    expect(nodeCalls()).toHaveLength(0)
  })

  it('re-runs the query when an input is edited', async () => {
    renderInterface(textTemplate, '?chrom=7')
    await waitFor(() => expect(queryCalls()).toHaveLength(1))
    fireEvent.change(screen.getByDisplayValue('7'), { target: { value: '8' } })
    await waitFor(() => expect(queryCalls()).toHaveLength(2))
    expect(queryCalls()[1][1].get('chrom')).toBe('8')
    expect(queryCalls()[1][1].get('min_score')).toBe('0.5')
  })

  it('a template answered from its table runs with its inputs empty, and narrows as they are filled in', async () => {
    renderInterface({ ...textTemplate, materialised: true, params: [textTemplate.params[0]] })
    expect(screen.getByText('Inputs')).toBeInTheDocument()
    expect(await screen.findByText('Results')).toBeInTheDocument()
    await waitFor(() => expect(queryCalls()).toHaveLength(1))
    expect(queryCalls()[0][1].has('chrom')).toBe(false)

    const input = () => within(screen.getByText('chrom').closest('tr')!).getByRole('textbox')
    fireEvent.change(input(), { target: { value: '7' } })
    await waitFor(() => expect(queryCalls().at(-1)![1].get('chrom')).toBe('7'))

    // emptied again, the input is left out again: an empty value would match nothing
    fireEvent.change(input(), { target: { value: '' } })
    await waitFor(() => expect(queryCalls().at(-1)![1].has('chrom')).toBe(false))
  })

  it('a template answered from its table takes the inputs it is given and leaves the rest open', async () => {
    renderInterface({ ...base, materialised: true,
      params: [...base.params, { param_id: 'cell_id', param_name: 'Cell type', param_type: 'SourceId' }] }, '?disease_id=mondo:0005083')
    await waitFor(() => expect(queryCalls().length).toBeGreaterThan(0))
    await waitFor(() => expect(queryCalls().at(-1)![1].get('disease_id')).toBe('mondo:0005083'))
    expect(queryCalls().at(-1)![1].has('cell_id')).toBe(false)
  })

  it('a template without parameters runs straight away', async () => {
    renderInterface(noParams)
    expect(screen.queryByText('Inputs')).toBeNull()
    expect(await screen.findByRole('link', { name: 'Study one' })).toBeInTheDocument()
    // exactly one query on mount: the submit waits for the query string to have been read
    await act(async () => {})
    expect(queryCalls()).toHaveLength(1)
    for (const [, params] of queryCalls()) {
      expect(params.toString()).toBe('page=0&size=10&resolve=false')
    }
  })

  it('leaves out the code tabs when asked, keeping the inputs and the results', async () => {
    render(
      <MemoryRouter initialEntries={['/graphs/g/queries/genes_on_chromosome?chrom=7']}>
        <QueryInterface graph="g" queryTemplate={textTemplate} showSource={false} />
      </MemoryRouter>
    )
    for (const tab of ['cURL', 'Python', 'R', 'Cypher Query']) {
      expect(screen.queryByRole('button', { name: tab })).toBeNull()
    }
    expect(screen.getByText('Inputs')).toBeInTheDocument()
    expect(await screen.findByRole('link', { name: 'Study one' })).toBeInTheDocument()
  })

  it('leaves out the inputs when asked, still running the query from the query string', async () => {
    render(
      <MemoryRouter initialEntries={['/graphs/g/queries/genes_on_chromosome?chrom=7']}>
        <QueryInterface graph="g" queryTemplate={textTemplate} showSource={false} showInputs={false} sidebar={<div>Side content</div>} />
      </MemoryRouter>
    )
    expect(screen.queryByText('Inputs')).toBeNull()
    expect(screen.queryByDisplayValue('7')).toBeNull()
    // the sidebar alone takes the full width
    expect(screen.getByText('Side content').parentElement).toHaveClass('w-full')
    expect(await screen.findByRole('link', { name: 'Study one' })).toBeInTheDocument()
    expect(queryCalls()[0][1].get('chrom')).toBe('7')
  })

  it('links to the matrix of the results, with the parameters, when the template has two columns to pivot over', async () => {
    const twoColumns = { ...textTemplate, result_columns: [...base.result_columns, { column_id: 'from_datasources', column_type: 'DatasourceList' }, { column_id: 'score', column_type: 'float' }] }
    const { unmount } = renderInterface(twoColumns, '?chrom=7')
    await waitFor(() => expect(queryCalls()).toHaveLength(1))
    expect(screen.getByRole('link', { name: 'Matrix' })).toHaveAttribute('href', '/graphs/g/queries/genes_on_chromosome/matrix?chrom=7&min_score=0.5')
    unmount()

    // one column that can be an axis is not a matrix
    renderInterface(textTemplate, '?chrom=7')
    await waitFor(() => expect(queryCalls()).toHaveLength(2))
    expect(screen.getByText('Results')).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'Matrix' })).toBeNull()
  })

  it('renders the sidebar and gives only materialised templates the free-text filter', async () => {
    const { unmount } = renderInterface({ ...noParams, materialised: true }, '', <div>Side content</div>)
    expect(screen.getByText('Side content')).toBeInTheDocument()
    expect(await screen.findByPlaceholderText('Filter results…')).toBeInTheDocument()
    unmount()

    renderInterface({ ...noParams, materialised: false })
    await screen.findByRole('link', { name: 'Study one' })
    expect(screen.queryByPlaceholderText('Filter results…')).toBeNull()
  })
})
