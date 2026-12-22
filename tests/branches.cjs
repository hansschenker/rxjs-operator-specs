'use strict'
const assert = require('node:assert/strict')
const {
  Subject, EMPTY, NEVER, of, defer, throwError, VirtualTimeScheduler
} = require('rxjs')
const op = require('rxjs/operators')

// The expected arrays below are independent oracles. Every observer records
// termination explicitly so an empty open stream differs from an empty result.
function watch(stream) {
  const events = []
  const subscription = stream.subscribe({
    next: value => events.push(value),
    error: error => events.push(['E', error]),
    complete: () => events.push('C')
  })
  return { events, subscription }
}
function verify(stream, expected) {
  const { events, subscription } = watch(stream)
  try { assert.deepStrictEqual(events, expected) }
  finally { subscription.unsubscribe() }
}
module.exports = (check) => {
  // All four admission policies see the same ordered input events.
  // A, B and D are live, without replay. The source finishes before D emits.
  for (const [name, projected, trace] of [
    ['mergeMap', [['A', 0], ['B', 1], ['D', 2]], ['a1', 'b1', 'a2', 'b2', 'd', 'C']],
    ['flatMap', [['A', 0], ['B', 1], ['D', 2]], ['a1', 'b1', 'a2', 'b2', 'd', 'C']],
    ['concatMap', [['A', 0], ['B', 1], ['D', 2]], ['a1', 'a2', 'b2', 'd', 'C']],
    ['switchMap', [['A', 0], ['B', 1], ['D', 2]], ['a1', 'b1', 'b2', 'd', 'C']],
    ['exhaustMap', [['A', 0], ['D', 1]], ['a1', 'a2', 'd', 'C']]
  ]) {
    check(name, 'competing Branches, projection indices and completion barrier', () => {
      const source = new Subject()
      const inputs = { A: new Subject(), B: new Subject(), D: new Subject() }
      const calls = []
      const { events } = watch(source.pipe(op[name]((x, i) => {
        calls.push([x, i])
        return inputs[x]
      })))
      source.next('A')
      inputs.A.next('a1')
      source.next('B')
      if (name === 'concatMap' || name === 'exhaustMap') assert.equal(calls.length, 1)
      inputs.B.next('b1')
      inputs.A.next('a2')
      inputs.A.complete()
      inputs.B.next('b2')
      inputs.B.complete()
      source.next('D')
      source.complete()
      assert.equal(inputs.D.observed, true)
      inputs.D.next('d')
      inputs.D.complete()
      assert.deepStrictEqual(calls, projected)
      assert.deepStrictEqual(events, trace)
    })
    check(name, 'downstream cancellation releases source and all active Branches silently', () => {
      const source = new Subject(), a = new Subject(), b = new Subject()
      const { events, subscription } = watch(source.pipe(op[name](x => x)))
      source.next(a)
      source.next(b)
      subscription.unsubscribe()
      assert.deepStrictEqual([source.observed, a.observed, b.observed], [false, false, false])
      assert.deepStrictEqual(events, [])
    })
    check(name, 'legacy selector sees independent local indices for each Branch', () => {
      verify(of(3, 4).pipe(op[name](x => of(x, x + 1), (...args) => args)), [
        [3, 3, 0, 0], [3, 4, 0, 1], [4, 4, 1, 0], [4, 5, 1, 1], 'C'
      ])
    })
  }
  check('mergeMap', 'bounded admission releases the oldest value on Branch completion', () => {
    const a = new Subject(), b = new Subject(), c = new Subject()
    const { events } = watch(of(a,b,c).pipe(op.mergeMap(x => x, 2)))
    assert.equal(c.observed, false)
    b.complete()
    assert.equal(c.observed, true)
    c.next(3)
    a.error('stop')
    assert.equal(c.observed, false)
    assert.deepStrictEqual(events, [3, ['E', 'stop']])
  })
  check('mergeMap', 'zero concurrency leaves a nonempty queue open indefinitely', () => {
    verify(of(1).pipe(op.mergeMap(x => of(x), 0)), [])
    verify(EMPTY.pipe(op.mergeMap(x => of(x), 0)), ['C'])
  })
  check('switchMap', 'old Branch closes before projection of the replacement', () => {
    const log = []
    const { subscription } = watch(of(1, 2).pipe(op.switchMap(x => {
      log.push(['project', x])
      return NEVER.pipe(op.finalize(() => log.push(['close', x])))
    })))
    subscription.unsubscribe()
    assert.deepStrictEqual(log, [['project',1], ['close',1], ['project',2], ['close',2]])
  })
  check('concatMap', 'a queued projection can fail during the previous Branch teardown', () => {
    const a = new Subject()
    const { events } = watch(of(1, 2).pipe(op.concatMap(x => {
      if (x === 2) throw 'second'
      return a
    })))
    assert.deepStrictEqual(events, [])
    a.complete()
    assert.deepStrictEqual(events, [['E', 'second']])
  })
  for (const [name, trace] of [
    ['mergeAll', ['a','b','a2','b2','C']], ['concatAll', ['a','a2','b2','C']],
    ['switchAll', ['a','b','b2','C']], ['exhaustAll', ['a','a2','C']],
    ['exhaust', ['a','a2','C']]
  ]) {
    check(name, 'a live second Branch competes before the first completes', () => {
      const a = new Subject(), b = new Subject(), outer = new Subject()
      const { events } = watch(outer.pipe(op[name]()))
      outer.next(a)
      a.next('a')
      outer.next(b)
      outer.complete()
      b.next('b')
      a.next('a2')
      a.complete()
      b.next('b2')
      b.complete()
      assert.deepStrictEqual(events, trace)
    })
  }
  for (const [name, trace, openings] of [
    ['mergeMapTo', [[1,'x'],[2,'x'],'C'],2],
    ['concatMapTo', [[1,'x'],'C'],1],
    ['switchMapTo', [[2,'x'],'C'],2]
  ]) {
    check(name, 'connect repeatedly to the same completed or live input', () => {
      const p = new Subject()
      let count = 0
      const input = defer(() => { count++; return p })
      const { events } = watch(of(1,2).pipe(op[name](input, (x,y) => [x,y])))
      assert.equal(count, openings)
      p.next('x')
      p.complete()
      assert.equal(count, 2)
      assert.deepStrictEqual(events, trace)
    })
  }
  check('mergeScan', 'overlap reads shared state at admission and writes by arrival', () => {
    const a = new Subject(), b = new Subject(), log = []
    const { events } = watch(of(a,b,null).pipe(op.mergeScan((s,x,i) => {
      log.push([s,i])
      return x || of(s + 1)
    }, 0, 2)))
    b.next(2)
    a.next(1)
    a.complete()
    b.complete()
    assert.deepStrictEqual(log, [[0,0],[0,1],[1,2]])
    assert.deepStrictEqual(events, [2,1,2,'C'])
  })
  check('switchScan', 'a replacement reads the most recent committed state', () => {
    const source = new Subject(), a = new Subject(), b = new Subject(), log = []
    const { events } = watch(source.pipe(op.switchScan((s,x,i) => {
      log.push([s,i])
      return x
    }, 0)))
    source.next(a)
    a.next(4)
    source.next(b)
    a.next(9)
    b.next(5)
    source.complete()
    b.complete()
    assert.deepStrictEqual(log, [[0,0],[4,1]])
    assert.deepStrictEqual(events, [4,5,'C'])
  })
  check('expand', 'recurse synchronously or queue for a single active slot', () => {
    const children = n => n < 3 ? of(n*2,n*2+1) : EMPTY
    verify(of(1).pipe(op.expand(children)), [1,2,4,5,3,'C'])
    verify(of(1).pipe(op.expand(children, 1)), [1,2,3,4,5,'C'])
    verify(of(1).pipe(op.expand(children, 0)), [1,2,4,5,3,'C'])
  })
  check('expand', 'queued scheduled admission can be cancelled by completion', () => {
    const clock = new VirtualTimeScheduler()
    const { events } = watch(of(1).pipe(op.expand(x => x < 3 ? of(x + 1) : EMPTY, 1, clock)))
    clock.flush()
    assert.deepStrictEqual(events, [1,'C'])
  })
  for (const name of ['combineLatest','combineLatestWith']) {
    check(name, 'keep the last value after completion and wait for all inputs', () => {
      verify(of(1,2).pipe(op[name](of('a','b'))), [[2,'a'],[2,'b'],'C'])
      verify(EMPTY.pipe(op[name](NEVER)), [])
      verify(of(1).pipe(op[name]()), [[1],'C'])
    })
    check(name, 'an array in the sole argument position expands into other inputs', () => {
      verify(of(1).pipe(op[name]([of(2),of(3)])), [[1,2,3],'C'])
    })
  }
  for (const name of ['combineAll','combineLatestAll','zipAll']) {
    check(name, 'collect all Branches before opening and project ordered pairs', () => {
      const a = new Subject(), b = new Subject(), outer = new Subject()
      const { events } = watch(outer.pipe(op[name]((x,y) => x + y)))
      outer.next(a)
      outer.next(b)
      a.next(10)
      assert.deepStrictEqual([a.observed,b.observed], [false,false])
      outer.complete()
      assert.deepStrictEqual([a.observed,b.observed], [true,true])
      a.next(1)
      a.next(2)
      b.next(3)
      b.next(4)
      a.complete()
      b.complete()
      assert.deepStrictEqual(events, name === 'zipAll' ? [4,6,'C'] : [5,6,'C'])
      verify(EMPTY.pipe(op[name]()), ['C'])
    })
    check(name, 'an outer failure discards unopened inputs', () => {
      const outer = new Subject()
      let opened = false
      const { events } = watch(outer.pipe(op[name]()))
      outer.next(defer(() => { opened = true; return NEVER }))
      outer.error('stop')
      assert.equal(opened, false)
      assert.deepStrictEqual(events, [['E','stop']])
    })
  }
  for (const name of ['zip','zipWith']) {
    check(name, 'drain buffered heads and stop as soon as a tuple becomes impossible', () => {
      const b = new Subject()
      const { events } = watch(of(1,2).pipe(op[name](b)))
      b.next('x')
      b.next('y')
      assert.deepStrictEqual(events, [[1,'x'],[2,'y'],'C'])
      assert.equal(b.observed, false)
      verify(EMPTY.pipe(op[name](NEVER)), ['C'])
    })
    check(name, 'treat a single array as a single iterable input', () => {
      const a = of(10), b = of(20)
      verify(of(1,2).pipe(op[name]([a,b])), [[1,a],[2,b],'C'])
    })
  }
  check('withLatestFrom', 'source alone triggers once all other values exist', () => {
    const source = new Subject(), other = new Subject()
    const { events } = watch(source.pipe(op.withLatestFrom(other, (x,y) => x + y)))
    source.next(1)
    other.next(2)
    other.next(3)
    source.next(4)
    other.complete()
    source.next(5)
    source.complete()
    assert.deepStrictEqual(events, [7,8,'C'])
    verify(of(1).pipe(op.withLatestFrom()), ['C'])
    verify(of(1).pipe(op.withLatestFrom(EMPTY)), ['C'])
    verify(of(1).pipe(op.withLatestFrom(of(2))), [[1,2],'C'])
  })
  for (const name of ['race','raceWith']) {
    check(name, 'synchronous completion can preempt later input subscriptions', () => {
      let opened = false
      verify(EMPTY.pipe(op[name](defer(() => { opened = true; return of(1) }))), ['C'])
      assert.equal(opened, false)
      verify(NEVER.pipe(op[name](throwError(() => 'early'))), [['E','early']])
    })
    check(name, 'first value closes the other candidate immediately', () => {
      const a = new Subject(), b = new Subject()
      const { events } = watch(a.pipe(op[name](b)))
      b.next(2)
      assert.equal(a.observed, false)
      a.next(9)
      b.next(3)
      b.complete()
      assert.deepStrictEqual(events, [2,3,'C'])
    })
  }
  check('sequenceEqual', 'unequal final queues are sensitive to completion order in 7.8.2', () => {
    for (const firstEnds of [true,false]) {
      const a = new Subject(), b = new Subject()
      const { events } = watch(a.pipe(op.sequenceEqual(b)))
      a.next(1)
      if (firstEnds) { a.complete(); b.complete() }
      else { b.complete(); a.complete() }
      assert.deepStrictEqual(events, [!firstEnds, 'C'])
    }
  })
  check('sequenceEqual', 'pass the arriving element as the first comparator argument', () => {
    const seen = []
    verify(of(1).pipe(op.sequenceEqual(of(2), (x,y) => {
      seen.push([x,y])
      return x < y
    })), [false,'C'])
    assert.deepStrictEqual(seen, [[2,1]])
    verify(of(1,2).pipe(op.sequenceEqual(of(1,2))), [true,'C'])
  })
  for (const name of ['concat','concatWith','merge','mergeWith']) {
    check(name, 'activation order with two live inputs and early delivery from the second', () => {
      const serial = name.startsWith('concat')
      const a = new Subject(), b = new Subject()
      const { events } = watch(a.pipe(op[name](b)))
      assert.equal(b.observed, !serial)
      b.next(1)
      a.next(2)
      a.complete()
      b.next(3)
      b.complete()
      assert.deepStrictEqual(events, serial ? [2,3,'C'] : [1,2,3,'C'])
    })
  }
  check('merge', 'the legacy concurrency bound includes the original source', () => {
    const a = new Subject(), b = new Subject()
    const { events } = watch(a.pipe(op.merge(b,1)))
    assert.equal(b.observed, false)
    a.complete()
    b.next(2)
    b.complete()
    assert.deepStrictEqual(events, [2,'C'])
  })
  check('startWith', 'a prefix can satisfy the subscriber before source activation', () => {
    let opened = false
    const source = defer(() => { opened = true; return of(3) })
    verify(source.pipe(op.startWith(1,2), op.take(1)), [1,'C'])
    assert.equal(opened, false)
    verify(source.pipe(op.startWith(1,2)), [1,2,3,'C'])
  })
  check('endWith', 'only normal completion releases the suffix', () => {
    verify(of(1).pipe(op.endWith(2,3)), [1,2,3,'C'])
    verify(throwError(() => 'x').pipe(op.endWith(2,3)), [['E','x']])
  })
  for (const name of ['concat','merge','startWith','endWith']) {
    check(name, 'legacy scheduler defers the appropriate phase', () => {
      const clock = new VirtualTimeScheduler()
      const source = of(1)
      const input = name.endsWith('With') ? 2 : of(2)
      const { events } = watch(source.pipe(op[name](input, clock)))
      assert.deepStrictEqual(events, name === 'endWith' ? [1] : [])
      clock.flush()
      assert.deepStrictEqual(events, name === 'startWith' ? [2,1,'C'] : [1,2,'C'])
    })
  }
}
