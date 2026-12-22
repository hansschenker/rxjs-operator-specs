'use strict'
const assert = require('node:assert/strict')
const { of, defer, EMPTY, NEVER, throwError, Subject, concat } = require('rxjs')
const op = require('rxjs/operators')

const even = x => x % 2 === 0
const boom = new Error('boom')
const fault = throwError(() => boom)
const reject = () => { throw boom }

// Keep undefined, null and object references intact. The final signal is recorded
// separately so that values resembling signals cannot be misinterpreted.
function observe(source, read = x => x) {
  const values = [], terminal = []
  const sub = source.subscribe({
    next: x => values.push(read(x)),
    complete: () => terminal.push('C'),
    error: e => terminal.push(e === boom ? 'boom' : e.name)
  })
  return {values, terminal, sub}
}
function expect(source, values, terminal = 'C', read) {
  const got = observe(source, read)
  try {
    assert.deepEqual(got.values, values)
    assert.deepEqual(got.terminal, [terminal])
    assert.equal(got.sub.closed, true)
  } finally {
    got.sub.unsubscribe()
  }
}
const trial = (xs, operator, values, terminal, read) =>
  expect(of(...xs).pipe(operator), values, terminal, read)

module.exports = check => {
  check('map', 'indices restart for each subscription', () => {
    const run = of(4, 4).pipe(op.map((x, i) => x + i))
    expect(run, [4, 5])
    expect(run, [4, 5])
  })
  check('map', 'projection exception ends upstream immediately', () => {
    const input = new Subject(), seen = observe(input.pipe(op.map(reject)))
    input.next(1)
    assert.deepEqual(seen.terminal, ['boom'])
    assert.equal(input.observed, false)
  })
  check('mapTo', 'preserve the captured reference', () => {
    const ref = {}
    const got = observe(of(2, 3).pipe(op.mapTo(ref)))
    assert.deepEqual(got.terminal, ['C'])
    assert.equal(got.values.length, 2)
    for (const x of got.values) assert.equal(x, ref)
  })
  check('pluck', 'null intermediate vs null leaf', () => {
    trial([{a:{b:7}}, {}, {a:null}, {a:{b:null}}], op.pluck('a','b'), [7, undefined, undefined, null])
    assert.throws(() => op.pluck(), /list of properties cannot be empty/)
  })
  check('pairwise', 'undefined is a valid previous value', () => {
    trial([undefined, 2, 3], op.pairwise(), [[undefined,2], [2,3]])
    trial([0], op.pairwise(), [])
  })
  check('materialize', 'both terminals become data followed by completion', () => {
    const tag = n => n.kind === 'N' ? [n.kind, n.value] : n.kind === 'E' ? [n.kind, n.error] : [n.kind]
    expect(concat(of(3), fault).pipe(op.materialize()), [['N',3], ['E',boom]], 'C', tag)
    trial([], op.materialize(), [['C']], 'C', tag)
  })
  check('dematerialize', 'a terminal tag closes before later tags', () => {
    const next = {kind:'N', value:3}
    trial([next, {kind:'E', error:boom}, next], op.dematerialize(), [3], 'boom')
    trial([{kind:'C'}, next], op.dematerialize(), [])
    trial([{}], op.dematerialize(), [], 'TypeError')
    trial([{kind:'unknown'}, next], op.dematerialize(), [])
  })
  check('filter', 'rejections count toward the index', () => {
    trial(['a','b','c'], op.filter((_, i) => even(i)), ['a','c'])
  })
  check('partition', 'two independent subscriptions with local indices', () => {
    let runs = 0
    const [yes, no] = defer(() => { runs++; return of(0,1,2) })
      .pipe(op.partition((_,i) => even(i)))
    assert.equal(runs,0)
    expect(yes, [0,2])
    expect(no, [1])
    assert.equal(runs,2)
  })
  check('ignoreElements', 'drop all values but keep error and completion', () => {
    expect(concat(of(1), fault).pipe(op.ignoreElements()), [], 'boom')
    trial([1], op.ignoreElements(), [])
  })
  check('distinct', 'reset clears all keys, control completion does not clear', () => {
    const input = new Subject(), control = new Subject()
    const got = observe(input.pipe(op.distinct(undefined, control)))
    input.next(NaN); input.next(NaN); input.next(3); input.next(NaN)
    control.next(0); input.next(NaN); control.complete(); input.next(NaN); input.complete()
    assert.deepEqual(got.values, [NaN, 3, NaN])
    assert.deepEqual(got.terminal, ['C'])
  })
  check('distinctUntilChanged', 'compare with last accepted key, using strict equality by default', () => {
    trial([1,2,3], op.distinctUntilChanged((p,x) => Math.abs(p-x)<2), [1,3])
    trial([NaN,NaN], op.distinctUntilChanged(), [NaN,NaN])
  })
  check('distinctUntilKeyChanged', 'read previous key from retained object', () => {
    const input = new Subject(), a = {k:1}
    const got = observe(input.pipe(op.distinctUntilKeyChanged('k')), x => x.k)
    input.next(a); a.k=2; input.next({k:2}); input.next({k:3}); input.complete()
    assert.deepEqual(got.values, [1,3])
    assert.deepEqual(got.terminal, ['C'])
  })
  check('defaultIfEmpty', 'only genuinely empty completion triggers the fallback', () => {
    trial([], op.defaultIfEmpty(9), [9])
    trial([undefined], op.defaultIfEmpty(9), [undefined])
    expect(fault.pipe(op.defaultIfEmpty(9)), [], 'boom')
  })
  check('throwIfEmpty', 'factory runs only on empty completion', () => {
    let calls = 0
    const rule = op.throwIfEmpty(() => { calls++; return boom })
    trial([undefined], rule, [undefined])
    expect(fault.pipe(rule), [], 'boom')
    assert.equal(calls,0)
    trial([], rule, [], 'boom')
    assert.equal(calls,1)
    trial([], op.throwIfEmpty(), [], 'EmptyError')
  })
  check('elementAt', 'missing index, explicit undefined fallback and negative index', () => {
    trial(['a','b','c'], op.elementAt(1), ['b'])
    trial(['a'], op.elementAt(1), [], 'ArgumentOutOfRangeError')
    trial(['a'], op.elementAt(1,undefined), [undefined])
    assert.throws(() => op.elementAt(-1), {name:'ArgumentOutOfRangeError'})
  })
  check('first', 'stop at match, distinguish omitted default', () => {
    expect(concat(of(1,2),fault).pipe(op.first(even)), [2])
    trial([1], op.first(even), [], 'EmptyError')
    trial([1], op.first(even,undefined), [undefined])
  })
  check('last', 'wait for completion and discard on error', () => {
    trial([2,4,5], op.last(even), [4])
    expect(concat(of(2),fault).pipe(op.last(even)), [], 'boom')
    trial([1], op.last(even), [], 'EmptyError')
    trial([1], op.last(even,undefined), [undefined])
  })
  check('single', 'uniqueness and three distinct failure modes', () => {
    trial([1,2,3], op.single(even), [2])
    trial([], op.single(even), [], 'EmptyError')
    trial([3], op.single(even), [], 'NotFoundError')
    expect(concat(of(2,4), fault).pipe(op.single(even)), [], 'SequenceError')
  })
  check('find', 'match can preempt error and no match emits undefined', () => {
    expect(concat(of(1,6), fault).pipe(op.find(even)), [6])
    trial([3], op.find(even), [undefined])
  })
  check('findIndex', 'index or minus one', () => {
    trial([3,4,2], op.findIndex(even), [1])
    trial([], op.findIndex(even), [-1])
  })
  check('every', 'early counterexample and vacuous truth', () => {
    expect(concat(of(2,3),fault).pipe(op.every(even)), [false])
    trial([], op.every(even), [true])
  })
  check('isEmpty', 'one undefined suffices to decide false', () => {
    expect(concat(of(undefined),fault).pipe(op.isEmpty()), [false])
    trial([], op.isEmpty(), [true])
  })
  check('skip', 'integer, fractional and nonpositive threshold', () => {
    for (const n of [2,1.5]) trial([1,2,3], op.skip(n), [3])
    trial([1,2,3], op.skip(-1), [1,2,3])
  })
  check('skipLast', 'only emit when a successor displaces the oldest element', () => {
    expect(concat(of(1,2,3),fault).pipe(op.skipLast(1)), [1,2], 'boom')
    trial([1,2], op.skipLast(2), [])
    trial([1], op.skipLast(1.5), [], 'RangeError')
  })
  check('skipUntil', 'first control value opens the gate and detaches the control source', () => {
    const input = new Subject(), control = new Subject()
    const got = observe(input.pipe(op.skipUntil(control)))
    input.next('a'); control.next(0)
    assert.equal(control.observed, false)
    input.next('b'); input.complete()
    assert.deepEqual(got.values, ['b'])
    assert.deepEqual(got.terminal, ['C'])
    trial([2], op.skipUntil(EMPTY), [])
  })
  check('skipUntil', 'synchronous notifier error still permits a source subscribe attempt', () => {
    let runs = 0
    expect(defer(() => {runs++; return of(3)}).pipe(op.skipUntil(fault)), [], 'boom')
    assert.equal(runs, 1)
  })
  check('skipWhile', 'no predicate calls after first failure', () => {
    let calls = 0
    trial([1,3,1], op.skipWhile(x => {calls++; return x<3}), [3,1])
    assert.equal(calls,2)
  })
  check('take', 'bound preempts a later error and zero bypasses subscription', () => {
    expect(concat(of(1,2),fault).pipe(op.take(2)), [1,2])
    expect(defer(reject).pipe(op.take(0)), [])
    expect(concat(of(1,2),fault).pipe(op.take(1.5)), [1], 'boom')
  })
  check('takeLast', 'only complete flushes and zero bypasses subscription', () => {
    trial([1,2,3], op.takeLast(2), [2,3])
    expect(concat(of(1,2,3),fault).pipe(op.takeLast(2)), [], 'boom')
    expect(defer(reject).pipe(op.takeLast(0)), [])
  })
  check('takeUntil', 'synchronous notifier emission or error prevents activation', () => {
    let runs = 0
    const input = defer(() => {runs++; return of(3)})
    expect(input.pipe(op.takeUntil(of(false))), [])
    expect(input.pipe(op.takeUntil(fault)), [], 'boom')
    assert.equal(runs,0)
    expect(input.pipe(op.takeUntil(EMPTY)), [3])
    assert.equal(runs,1)
  })
  check('takeWhile', 'inclusive suffix contains only the first failing value', () => {
    trial([1,3,2], op.takeWhile(x => x<3, true), [1,3])
    trial([1,3,2], op.takeWhile(x => x<3), [1])
  })
  check('scan', 'seed presence changes first call and does not trigger emission', () => {
    const f = (a,x,i) => [a,x,i]
    trial([2,3], op.scan(f), [2,[2,3,1]])
    trial([2], op.scan(f, undefined), [[undefined,2,0]])
    trial([], op.scan(f, 0), [])
  })
  check('reduce', 'unseeded and explicitly seeded empty inputs', () => {
    const f = (a,x,i) => [a,x,i]
    trial([2,3], op.reduce(f), [[2,3,1]])
    trial([], op.reduce(f), [])
    trial([], op.reduce(f,undefined), [undefined])
  })
  check('count', 'selected arrivals and empty input', () => {
    trial([2,3,4], op.count(even), [2])
    trial([], op.count(), [0])
  })
  for (const [name, value] of [['min',1],['max',4]]) {
    check(name, 'empty input and equal-rank tie choose the later object', () => {
      trial([], op[name](), [])
      trial([4,1,3], op[name](), [value])
      trial([{key:1,id:1},{key:1,id:2}], op[name]((a,b) => a.key-b.key), [{key:1,id:2}])
    })
  }
  check('toArray', 'fresh array per subscription and no flush on error', () => {
    const run = EMPTY.pipe(op.toArray())
    const a = observe(run), b = observe(run)
    assert.deepEqual(a.values,[[]])
    assert.notEqual(a.values[0], b.values[0])
    trial([1,2], op.toArray(), [[1,2]])
    expect(concat(of(1),fault).pipe(op.toArray()), [], 'boom')
  })
  check('tap', 'cancellation hooks differ from natural termination', () => {
    const calls = []
    const hooks = Object.fromEntries(['subscribe','next','complete','error','unsubscribe','finalize']
      .map(name => [name, () => calls.push(name)]))
    const run = concat(of(1), NEVER).pipe(op.tap(hooks))
    const got = observe(run)
    got.sub.unsubscribe()
    assert.deepEqual(got.values,[1])
    assert.deepEqual(got.terminal,[])
    assert.deepEqual(calls,['subscribe','next','unsubscribe','finalize'])
    calls.length = 0
    trial([1], op.tap(hooks), [1])
    assert.deepEqual(calls,['subscribe','next','complete','finalize'])
    calls.length = 0
    expect(fault.pipe(op.tap(hooks)), [], 'boom')
    assert.deepEqual(calls,['subscribe','error','finalize'])
  })
  check('tap', 'hook throw before and after installation', () => {
    const calls = [], teardown = {unsubscribe: () => calls.push('U'), finalize: () => calls.push('F')}
    trial([1], op.tap({...teardown,subscribe:reject}), [], 'boom')
    assert.deepEqual(calls,[])
    trial([1], op.tap({...teardown,next:reject}), [], 'boom')
    assert.deepEqual(calls,['U','F'])
  })
  check('finalize', 'exactly once on complete, error and repeated cancellation', () => {
    let closed = 0
    const f = op.finalize(() => closed++)
    expect(EMPTY.pipe(f), [])
    assert.equal(closed,1)
    expect(fault.pipe(f), [], 'boom')
    assert.equal(closed,2)
    const got = observe(NEVER.pipe(f))
    assert.equal(closed,2)
    got.sub.unsubscribe()
    got.sub.unsubscribe()
    assert.equal(closed,3)
    assert.deepEqual(got.terminal,[])
  })
}
