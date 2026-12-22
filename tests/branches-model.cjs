'use strict'
// All comparisons use finite, ordered event words. No real clock or network.
// The oracles below are independent of RxJS. The admission oracle computes
// subscription intervals from event positions in the full word. The join
// oracle derives results from prefixes. A comparison includes the complete
// trace and an attachment snapshot after every input, including after U.
const assert = require('node:assert/strict')
const { Subject, of, from } = require('rxjs')
const op = require('rxjs/operators')

function* interleave(...lanes) {
  if (lanes.every(l => !l.length)) { yield []; return }
  for (const [i,lane] of lanes.entries()) {
    if (lane.length === 0) continue
    const rest = lanes.slice()
    rest[i] = lane.slice(1)
    for (const tail of interleave(...rest)) yield [lane[0], ...tail]
  }
}
function run(word, keys, create, encode = x => x) {
  const inputs = Object.fromEntries(keys.map(k => [k,new Subject()]))
  const out = []
  let t = -1
  const sub = create(inputs).subscribe({
    next: x => out.push([t,'N',x]),
    complete: () => out.push([t,'C']),
    error: x => out.push([t,'E',x])
  })
  try {
    for (const e of word) {
      t++
      const [k,v] = e
      if (k === 'U') sub.unsubscribe()
      else if (v === 'C') inputs[k].complete()
      else if (v === 'E') inputs[k].error(k)
      else inputs[k].next(encode(v, inputs))
      out.push([t,'open',!sub.closed,...keys.map(k => inputs[k].observed)])
    }
    return out
  } finally {
    sub.unsubscribe()
  }
}
const timeOf = (word,e) => word.includes(e) ? word.indexOf(e) : Infinity
const finish = (word,k) => Math.min(timeOf(word,k+'C'), timeOf(word,k+'E'))
const failed = (word,k) => word.includes(k+'E')

// Exactly two successive outer N events. Each Branch is a live Subject,
// so a late connection observes its terminal event but no earlier values.
// A and B are logical invocations. In a To variant both read Subject P.
function intervals(word,policy,fixed,scan) {
  const a = fixed ? 'P' : 'A', b = fixed ? 'P' : 'B'
  const tA = word.indexOf('OA'), tB = word.indexOf('OB')
  const aEnd = Math.max(tA,finish(word,a))
  const bStart = policy === 'queue' ? Math.max(tB,aEnd) : tB
  const admitB = policy !== 'ignore' || tB > aEnd
  const aStop = policy === 'latest' ? Math.min(tB,aEnd) : aEnd
  const bStop = admitB ? Math.max(bStart,finish(word,b)) : -1
  const sourceEnd = finish(word,'O')
  const complete = Math.max(aStop,bStop,sourceEnd)
  const errors = [
    [failed(word,'O') ? sourceEnd : Infinity,'O'],
    [failed(word,a) && aStop === aEnd ? aEnd : Infinity,a],
    [admitB && failed(word,b) ? bStop : Infinity,b]
  ].sort((x,y) => x[0]-y[0])
  const [error, culprit] = errors[0]
  const cancel = timeOf(word,'U')
  const stop = Math.min(complete,error,cancel)
  // Each distinct input has exactly one raw value, 1 for A and 2 for B.
  // The second accumulator reads 1 only if committed before its admission.
  const commit = word.indexOf('A1')
  const bSeed = scan && tA < commit && commit < bStart && commit < aStop ? 1 : 0
  const out = []
  for (const [t,[k,v]] of word.entries()) {
    const live = t < stop
    const activeA = live && t >= tA && t < aStop
    const activeB = live && admitB && t >= bStart && t < bStop
    if (k === a && activeA) out.push([t,'N',fixed ? ['A',v] : Number(v)])
    if (k === b && activeB) out.push([t,'N',fixed ? ['B',v] : Number(v)+bSeed])
    if (t === stop && t !== cancel)
      out.push(t === error ? [t,'E',culprit] : [t,'C'])
    out.push([t,'open',live,live && t < sourceEnd,...(fixed ? [activeA||activeB] : [activeA,activeB])])
  }
  return out
}

function* admissionWords(fixed) {
  const lanes = fixed ? [['P1','P2','PC']] : [['A1','AC'],['B2','BC']]
  // 210 legal shuffles for two independent Branches, 20 with shared P.
  // Per shuffle, explore success, each single failure and U after 4 events.
  for (const w of interleave(['OA','OB','OC'],...lanes)) {
    yield w
    for (const [i,e] of w.entries()) {
      if (e[1] === 'C') yield w.map((x,j) => i===j ? x[0]+'E' : x)
    }
    yield [...w.slice(0,4),'U',...w.slice(4)]
  }
}

// Values are strings. Prefix counts determine ordinal alignment. The
// sequenceEqual completion clause deliberately characterizes 7.8.2, even
// when the side completing last has unmatched values in its own queue.
function paired(word,kind) {
  const out = [], prefix = {A:[],B:[]}
  const done = {A:false,B:false}
  let active = true, winner
  const serial = kind === 'concat'
  const racing = kind === 'race'
  for (const [t,[k,v]] of word.entries()) {
    const emit = x => out.push([t,'N',x])
    const end = () => { out.push([t,'C']); active=false }
    const fail = side => { out.push([t,'E',side]); active=false }
    const answer = x => { emit(x); end() }
    const other = k === 'A' ? 'B' : 'A'
    if (k === 'U') active = false
    const eligible = active && !(serial && k === 'B' && !done.A) && (!winner || k===winner)
    if (eligible) {
      if (racing) winner = k
      if (v === 'E') fail(k)
      else if (v === 'C') {
        done[k]=true
        if (racing || (kind === 'driven' && k === 'A')) end()
        else if (kind === 'zip' && prefix[k].length <= prefix[other].length) end()
        else if (kind === 'equal' && done[other]) answer(prefix[other].length <= prefix[k].length)
        else if (serial && k === 'A' && finish(word,'B') < t) {
          if (failed(word,'B')) fail('B')
          else end()
        } else if (done.A && done.B) end()
      } else {
        prefix[k].push(v)
        const pos = prefix[k].length-1
        const {A,B} = prefix
        if (kind === 'merge' || serial || racing) emit(v)
        else if (kind === 'latest' || kind === 'driven') {
          if ((kind === 'latest' || k === 'A') && A.length && B.length)
            emit([A.at(-1),B.at(-1)])
        } else if (kind === 'zip' && pos < prefix[other].length) {
          emit([A[pos],B[pos]])
          if (done[other] && prefix[other].length === pos+1) end()
        } else if (kind === 'equal') {
          if (pos < prefix[other].length ? v !== prefix[other][pos] : done[other]) answer(false)
        }
      }
    }
    out.push([t,'open',active,active && !done.A && winner!=='B',
      active && !done.B && winner!=='A' && (!serial || done.A)])
  }
  return out
}
function* pairedWords() {
  // All interleavings for lengths 0..2 on both sides. A is a prefix
  // of 12 and B is a prefix of 13. Try either failure or mid-word U.
  for (let a=0;a<=2;a++) for (let b=0;b<=2;b++) {
    for (const w of interleave([...['A1','A2'].slice(0,a),'AC'],[...['B1','B3'].slice(0,b),'BC'])) {
      yield w
      for (const k of ['A','B']) yield w.map(e => e===k+'C' ? k+'E' : e)
      const i = Math.floor(w.length/2)
      yield [...w.slice(0,i),'U',...w.slice(i)]
    }
  }
}

module.exports = () => {
  const counts = {}
  function compare(name,word,expected,actual) {
    assert.deepStrictEqual(actual,expected,JSON.stringify({name,word}))
    counts[name]=(counts[name]||0)+1
  }
  const policies = {
    overlap:['mergeMap','flatMap','mergeAll','mergeScan','mergeMapTo'],
    queue:['concatMap','concatAll','concatMapTo','mergeMap','mergeAll','mergeScan'],
    latest:['switchMap','switchAll','switchScan','switchMapTo'],
    ignore:['exhaustMap','exhaustAll','exhaust']
  }
  for (const [policy,names] of Object.entries(policies)) for (const name of names) {
    const fixed = name.endsWith('To'), scan = name.endsWith('Scan')
    const cap = policy==='queue' ? 1 : Infinity
    const keys = fixed ? ['O','P'] : ['O','A','B']
    const create = ({O,P}) => {
      if (fixed) return O.pipe(op[name](P, (x,v) => [x,v]))
      if (scan) {
        const f = (s,input) => input.pipe(op.map(v => s + Number(v)))
        return O.pipe(name==='mergeScan' ? op.mergeScan(f,0,cap) : op.switchScan(f,0))
      }
      if (name.endsWith('All') || name==='exhaust')
        return O.pipe(name==='mergeAll' ? op.mergeAll(cap) : op[name](), op.map(Number))
      const identity = x => x
      return O.pipe(name==='mergeMap' ? op.mergeMap(identity,cap) : op[name](identity), op.map(Number))
    }
    for (const w of admissionWords(fixed)) compare(name,[policy,...w],
      intervals(w,policy,fixed,scan),run(w,keys,create,(x,inputs)=>fixed ? x : (inputs[x] || x)))
  }
  const joins = {
    concat:['concat','concatWith'], merge:['merge','mergeWith'], race:['race','raceWith'],
    zip:['zip','zipWith','zipAll'], latest:['combineLatest','combineLatestWith','combineLatestAll','combineAll'],
    driven:['withLatestFrom'], equal:['sequenceEqual']
  }
  for (const [kind,names] of Object.entries(joins)) for (const name of names) {
    const create = ({A,B}) => name.endsWith('All') ? of(A,B).pipe(op[name]()) : A.pipe(op[name](B))
    for (const w of pairedWords()) compare(name,w,paired(w,kind),run(w,['A','B'],create))
  }
  // Source lengths 0..3, each terminal kind and cancellation.
  for (const name of ['startWith','endWith']) for (let n=0;n<=3;n++) for (const terminal of ['C','E','U']) {
    const w = [...['A1','A2','A3'].slice(0,n),'A'+terminal]
    if (terminal==='U') w[n]='U'
    const prefix = name==='startWith'
    const out = prefix ? [[-1,'N','x'],[-1,'N','y']] : []
    for (let t=0;t<n;t++) out.push([t,'N',w[t][1]],[t,'open',true,true])
    if (terminal==='C') {
      if (!prefix) out.push([n,'N','x'],[n,'N','y'])
      out.push([n,'C'])
    }
    if (terminal==='E') out.push([n,'E','A'])
    out.push([n,'open',false,false])
    compare(name,w,out,run(w,['A'],({A})=>A.pipe(op[name]('x','y'))))
  }
  // Complete binary trees with 1..31 nodes. Compare depth-first versus
  // breadth-first ordering under synchronous Branches and two capacities.
  for (const k of [1, Infinity]) for (let size=1;size<=31;size++) {
    const pre = x => x>size ? [] : [x,...pre(2*x),...pre(2*x+1)]
    const expected = k===1 ? Array.from({length:size},(_,i)=>i+1) : pre(1)
    const actual = []
    of(1).pipe(op.expand(x=>from([2*x,2*x+1].filter(y=>y<=size)),k)).subscribe({
      next:x=>actual.push(x), error:e=>actual.push(e), complete:()=>actual.push('C')
    })
    compare('expand',[String(k),size],[...expected,'C'],actual)
  }
  return counts
}
