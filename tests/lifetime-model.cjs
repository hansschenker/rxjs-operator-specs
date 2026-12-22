'use strict'
// These reference functions derive output words from finite lists, client
// intervals and termination positions. Only the drivers depend on RxJS.
const assert = require('node:assert/strict')
const r = require('rxjs')
const op = require('rxjs/operators')
const {Subject, of, EMPTY, NEVER, throwError, from, concat, defer} = r

const values = xs => xs.map(x=>['N',x])
const C = ['C'], E = ['E','bad']
function observe(source) {
  const log=[]
  const sub=source.subscribe({
    next:x=>log.push(['N',x]),complete:()=>log.push(C),error:e=>log.push(['E',e])
  })
  return {log,sub}
}
// An attempt is a prefix followed by C, E, or an unending wait that we cancel.
function wrap(xs,kind) {
  return concat(from(xs),kind==='C'?EMPTY:kind==='E'?throwError(()=>'bad'):NEVER)
}
function* words(n=4,xs=[]){
  yield xs
  if(n) for(const x of [0,1]) yield* words(n-1,[...xs,x])
}

function recoveryExpected(name,xs,k,budget){
  const first=values(xs)
  const terminal=k==='C'?[C]:k==='E'?[E]:[]
  const ordinary=[...first,...terminal]
  const replacement=[...first,['N',9],C]
  const copies=n=>Array.from({length:n},()=>first).flat()
  if(name==='onErrorResumeNext') return k==='U'?first:replacement
  if(name==='catchError') return k==='E'?replacement:ordinary
  if(name==='retry') return k==='E'?[...copies(1+budget),E]:ordinary
  if(name==='repeat') return budget===0?[C]:k==='C'?[...copies(budget),C]:ordinary
  // N explicit external control pulses, then control completion.
  if(name==='repeatWhen') return k==='C'?[...copies(1+budget),C]:ordinary
  if(name==='retryWhen') return k==='E'?[...copies(1+budget),C]:ordinary
  throw Error(name)
}
function recoveryActual(name,xs,k,budget) {
  const gate=new Subject()
  const make={
    onErrorResumeNext:()=>op.onErrorResumeNext(of(9)),
    catchError:()=>op.catchError(()=>of(9)),
    repeat:()=>op.repeat(budget),retry:()=>op.retry(budget),
    repeatWhen:()=>op.repeatWhen(()=>gate),retryWhen:()=>op.retryWhen(()=>gate)
  }
  const {log,sub}=observe(wrap(xs,k).pipe(make[name]()))
  if(gate.observed) {
    for(let i=0;i<budget;i++) gate.next(i)
    gate.complete()
  }
  if(k!=='U') assert.ok(sub.closed)
  sub.unsubscribe()
  assert.ok(!gate.observed)
  return log
}

const manual = new Set(['multicast','publish','publishLast','publishBehavior','publishReplay'])
// A first client spans the whole run. A second joins after j values.
// A third subscriber probes retained state after termination. For share and
// shareReplay, a reset creates a new cold subscription to the same stopped
// Subject. The subject itself has no cached value. U detaches both instead.
function expectedListeners(name,xs,j,k) {
  const terminal = k==='C'?[C]:k==='E'?[E]:[]
  const replay=name==='shareReplay'||name==='publishReplay'
  const last=name==='publishLast'
  const current=name==='publishBehavior'
  const span=start=>{
    if(last) return [...(k==='C'?values(xs.slice(-1)):[]),...terminal]
    const before=current ? [start?xs[start-1]:-1] : replay ? xs.slice(0,start).slice(-2) : []
    return [...values([...before,...xs.slice(start)]),...terminal]
  }
  const tail=last && k==='C'? xs.slice(-1) :
    name==='publishReplay'||(name==='shareReplay' && k==='C')?xs.slice(-2):[]
  return [span(0),span(j),k==='U'?[]:[...values(tail),...terminal]]
}
function actualListeners(name,xs,j,k) {
  const feed=new Subject()
  const make={
    multicast:()=>op.multicast(new Subject()),
    publish:()=>op.publish(),publishLast:()=>op.publishLast(),
    publishBehavior:()=>op.publishBehavior(-1),publishReplay:()=>op.publishReplay(2),
    share:()=>op.share(),shareReplay:()=>op.shareReplay({bufferSize:2,refCount:true})
  }
  const result = name==='refCount'?feed.pipe(op.publish(),op.refCount()):feed.pipe(make[name]())
  const a=observe(result)
  assert.equal(feed.observed,!manual.has(name))
  const connection=manual.has(name)?result.connect():null
  xs.slice(0,j).forEach(x=>feed.next(x))
  const b=observe(result)
  xs.slice(j).forEach(x=>feed.next(x))
  if(k==='C')feed.complete()
  if(k==='E')feed.error('bad')
  a.sub.unsubscribe();b.sub.unsubscribe()
  connection?.unsubscribe()
  assert.equal(feed.observed,false)
  const late=k==='U'?[]:observe(result).log
  return [a.log,b.log,late]
}

module.exports=()=>{
  const counts={}
  function compare(name,scenario,expected,actual){
    assert.deepEqual(actual,expected,JSON.stringify({name,scenario}))
    counts[name]=(counts[name]||0)+1
  }
  for(const xs of words()) for(const k of ['C','E','U']) {
    for(const name of ['catchError','onErrorResumeNext','retry','retryWhen','repeat','repeatWhen']){
      const budgets=['catchError','onErrorResumeNext'].includes(name)?[0]:[0,1,2]
      for(const b of budgets)compare(name,[xs,k,b],recoveryExpected(name,xs,k,b),recoveryActual(name,xs,k,b))
    }
    for(const name of [...manual,'share','shareReplay','refCount']) for(let j=0;j<=xs.length;j++){
      compare(name,[xs,j,k],expectedListeners(name,xs,j,k),actualListeners(name,xs,j,k))
    }
    const terminal=k==='C'?[C]:k==='E'?[E]:[]
    let runs=0
    const a=observe(defer(()=>{runs++;return wrap(xs,k)}).pipe(op.connect(s=>r.merge(s,s.pipe(op.map(x=>10+x))))))
    a.sub.unsubscribe()
    compare('connect',[xs,k],[1,[...values(xs.flatMap(x=>[x,10+x])),...terminal]],[runs,a.log])

    // A group is observed immediately. End each run with C, E, or U on
    // the outer and all group clients. Compare keys, per-key words and outer status.
    const keys=[...new Set(xs)]
    const expected=keys.map(key=>[key,[...values(xs.filter(x=>x===key)),...terminal]])
    const groups=[],outer=[]
    const result=wrap(xs,k).pipe(op.groupBy(x=>x)).subscribe({
      next:g=>groups.push([g.key,observe(g)]),complete:()=>outer.push(C),error:e=>outer.push(['E',e])
    })
    result.unsubscribe()
    for(const [,g] of groups)g.sub.unsubscribe()
    compare('groupBy',[xs,k],[expected,terminal],[groups.map(([key,g])=>[key,g.log]),outer])
  }
  return counts
}
