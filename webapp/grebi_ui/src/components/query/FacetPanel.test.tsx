import { describe, it, expect, vi } from 'vitest'
import { render, screen, within, fireEvent, act, cleanup } from '@testing-library/react'
import FacetPanel, { appendNarrowing, toggleSelection } from './FacetPanel'

type Props = Parameters<typeof FacetPanel>[0]

function renderPanel(overrides: Partial<Props> = {}) {
  const props: Props = {
    columns: ['exposure', 'study', 'resource'],
    facets: { resource: { 'GWAS Catalog': 1167, PRIDE: 12 }, exposure: { smoking: 181, metformin: 19 } },
    selections: {},
    freeText: '',
    onFreeText: vi.fn(),
    onToggle: vi.fn(),
    onClear: vi.fn(),
    ...overrides,
  }
  return { props, ...render(<FacetPanel {...props} />) }
}

describe('FacetPanel', () => {
  it('lists the values of each column that has a breakdown, in the order of the columns, with their counts', () => {
    renderPanel()
    expect(screen.getByText('Filter results')).toBeInTheDocument()
    const options = screen.getAllByRole('checkbox').map((box) => box.closest('label')!.getAttribute('title'))
    expect(options).toEqual(['smoking', 'metformin', 'GWAS Catalog', 'PRIDE'])
    expect(within(screen.getByTitle('smoking')).getByText('181')).toBeInTheDocument()
    // no free-text box unless asked for, and nothing to clear
    expect(screen.queryByPlaceholderText('Filter results…')).toBeNull()
    expect(screen.queryByRole('button', { name: 'Clear all' })).toBeNull()
  })

  it('ticks what is selected, keeps a selected value that has no count, and reports a toggle', () => {
    const { props } = renderPanel({ selections: { exposure: ['smoking', 'lithium'], study: ['S1'] }, title: 'Narrow' })
    expect(screen.getByText('Narrow')).toBeInTheDocument()
    expect(within(screen.getByTitle('smoking')).getByRole('checkbox')).toBeChecked()
    expect(within(screen.getByTitle('metformin')).getByRole('checkbox')).not.toBeChecked()
    // selected, but outside the breakdown: listed without a count so that it can be unticked
    expect(screen.getByTitle('lithium')).toHaveTextContent(/^lithium$/)
    expect(within(screen.getByTitle('S1')).getByRole('checkbox')).toBeChecked()

    fireEvent.click(within(screen.getByTitle('metformin')).getByRole('checkbox'))
    expect(props.onToggle).toHaveBeenCalledWith('exposure', 'metformin')

    fireEvent.click(screen.getByRole('button', { name: 'Clear all' }))
    expect(props.onClear).toHaveBeenCalledTimes(1)
  })

  it('reports the free text after a pause, at once on Enter, and empties the box when cleared', () => {
    vi.useFakeTimers()
    try {
      const { props } = renderPanel({ showFreeText: true, freeText: 'smok' })
      const input = screen.getByPlaceholderText('Filter results…') as HTMLInputElement
      expect(input.value).toBe('smok')

      fireEvent.change(input, { target: { value: 'smoking' } })
      act(() => {
        vi.advanceTimersByTime(349)
      })
      expect(props.onFreeText).not.toHaveBeenCalledWith('smoking')
      act(() => {
        vi.advanceTimersByTime(1)
      })
      expect(props.onFreeText).toHaveBeenLastCalledWith('smoking')

      fireEvent.change(input, { target: { value: 'lithium' } })
      fireEvent.keyDown(input, { key: 'Enter' })
      expect(props.onFreeText).toHaveBeenLastCalledWith('lithium')

      fireEvent.click(screen.getByRole('button', { name: 'Clear all' }))
      expect(props.onClear).toHaveBeenCalled()
      expect(input.value).toBe('')
    } finally {
      cleanup()
      vi.clearAllTimers()
      vi.useRealTimers()
    }
  })

  it('renders nothing without a free-text box or a breakdown', () => {
    const { container } = renderPanel({ facets: {} })
    expect(container).toBeEmptyDOMElement()
    cleanup()
    // the box alone is a panel
    renderPanel({ facets: {}, showFreeText: true })
    expect(screen.getByPlaceholderText('Filter results…')).toBeInTheDocument()
  })
})

describe('selections', () => {
  it('toggle a value of a column, dropping a column left empty', () => {
    const one = toggleSelection({}, 'exposure', 'smoking')
    expect(one).toEqual({ exposure: ['smoking'] })
    const two = toggleSelection(one, 'exposure', 'lithium')
    expect(two).toEqual({ exposure: ['smoking', 'lithium'] })
    expect(toggleSelection(two, 'exposure', 'smoking')).toEqual({ exposure: ['lithium'] })
    expect(toggleSelection(one, 'exposure', 'smoking')).toEqual({})
    // the selections given are left as they were
    expect(one).toEqual({ exposure: ['smoking'] })
  })

  it('go to the API as q and a repeated parameter per column', () => {
    const params = new URLSearchParams({ exposure_id: 'exo:1' })
    appendNarrowing(params, 'gluc', { exposure: ['smoking', 'lithium'], resource: ['PRIDE'] })
    expect(params.toString()).toBe('exposure_id=exo%3A1&q=gluc&exposure=smoking&exposure=lithium&resource=PRIDE')
    const none = new URLSearchParams()
    appendNarrowing(none, '', {})
    expect(none.toString()).toBe('')
  })
})
