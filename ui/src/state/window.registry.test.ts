import { describe, expect, it } from 'vitest'
import { describeCall, isWindowFunction, transformProblems } from './registry'
import type { Transform } from './pipeline'

// The nine OVER-clause functions are their own family; the picker, the
// editor and the validator all key off this membership.
describe('window function recognition', () => {
  it('recognises the nine', () => {
    for (const name of [
      'row_number', 'rank', 'dense_rank', 'percent_rank', 'cume_dist',
      'ntile', 'lag', 'lead', 'nth_value',
    ]) {
      expect(isWindowFunction(name)).toBe(true)
    }
    expect(isWindowFunction('upper')).toBe(false)
    expect(isWindowFunction('rank_suffix')).toBe(false)
  })
})

// Either half of the feature alone is refused — exactly what the engine's
// capability check does at run time.
describe('window clause validation', () => {
  it('demands an OVER clause on a window function', () => {
    const problems = transformProblems({ fn: 'row_number' } as Transform)
    expect(problems.map((p) => p.code)).toContain('WINDOW_REQUIRED')
  })

  it('refuses an OVER clause on a scalar function', () => {
    const problems = transformProblems({
      fn: 'upper',
      window: { orderBy: [{ column: 'x' }] },
    })
    expect(problems.map((p) => p.code)).toContain('WINDOW_ON_NON_WINDOW')
  })

  it('demands at least one order by column', () => {
    const problems = transformProblems({
      fn: 'rank',
      window: { partitionBy: ['cust_id'] },
    })
    expect(problems.map((p) => p.code)).toContain('WINDOW_ORDER_REQUIRED')
  })

  it('accepts a complete window declaration', () => {
    const problems = transformProblems({
      fn: 'lag',
      args: [],
      window: { partitionBy: ['cust_id'], orderBy: [{ column: 'updated_at', desc: true }] },
    })
    expect(problems).toEqual([])
  })
})

// The column table shows one line per transform; two transforms that differ
// only by their OVER clause must not read identically there.
describe('describeCall renders the OVER clause', () => {
  it('includes partition and order', () => {
    const text = describeCall({
      fn: 'rank',
      window: { partitionBy: ['cust_id'], orderBy: [{ column: 'updated_at', desc: true }] },
    })
    expect(text).toBe(
      'rank() over (partition by cust_id order by updated_at desc)',
    )
  })

  it('leaves scalar calls alone', () => {
    expect(describeCall({ fn: 'upper' })).toBe('upper()')
  })

  it('renders an orderless window honestly rather than hiding it', () => {
    const text = describeCall({ fn: 'rank', window: {} })
    expect(text).toBe('rank() over ()')
  })
})
