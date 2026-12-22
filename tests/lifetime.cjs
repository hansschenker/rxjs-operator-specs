'use strict'
const assert = require('node:assert/strict')
const r = require('rxjs')
const p = require('rxjs/operators')
const { of, EMPTY, Subject, Observable, defer, NEVER, throwError } = r

function watch(source, log = []) {
  const sub = source.subscribe({
    next: x => log.push(['N',x]),
    error: e => log.push(['E',e]),
    complete: () => log.push(['C'])
  })
  return {sub,log}
}
const ended = (...xs) => [...xs.map(x=>['N',x]),['C']]
const eq = assert.deepStrictEqual
function tracked() {
  let starts = 0, ends = 0
  const feed = new Subject()
  const source = defer(() => {
    starts++
    return feed.pipe(p.finalize(() => ends++))
  })
  return {feed,source,counts:()=>[starts,ends]}
}

module.exports = check => {
  check('catchError','synchronous source teardown precedes replacement activation',()=>{
    const order = []
    const first = new Observable(s=>{s.error(1); return ()=>order.push('close')})
    const output = first.pipe(p.catchError(e=>{
      order.push('select')
      return defer(()=>{order.push('open');return of(e+1)})
    }))
    eq(watch(output).log,ended(2))
    eq(order,['select','close','open'])
  })
  check('catchError','an ordinary replacement error escapes the handler',()=>{
    let count=0
    const a=watch(throwError(()=>1).pipe(p.catchError(()=>{count++;return throwError(()=>2)})))
    eq(a.log,[['E',2]])
    eq(count,1)
  })
  check('retry','the count bounds additional runs, preserving earlier values',()=>{
    let n=0
    const source=defer(()=>r.concat(of(++n),throwError(()=>n)))
    eq(watch(source.pipe(p.retry(2))).log,[['N',1],['N',2],['N',3],['E',3]])
  })
  check('retry','reset after a value renews the budget',()=>{
    let n=0
    const source=defer(()=>++n===3? of(n):r.concat(of(n),throwError(()=>n)))
    eq(watch(source.pipe(p.retry({count:1,resetOnSuccess:true}))).log,ended(1,2,3))
  })
  check('retry','empty delay ends successfully and silent delay is cancellable',()=>{
    const bad=throwError(()=>1)
    eq(watch(bad.pipe(p.retry({delay:()=>EMPTY}))).log,ended())
    const gate=new Subject()
    const a=watch(bad.pipe(p.retry({delay:()=>gate})))
    eq(gate.observed,true)
    a.sub.unsubscribe()
    eq(gate.observed,false)
    eq(a.log,[])
  })
  check('retryWhen','controller completion immediately closes a running retry',()=>{
    const gate=new Subject(), later=new Subject()
    let n=0
    const a=watch(defer(()=>++n===1?throwError(()=>1):later).pipe(p.retryWhen(()=>gate)))
    gate.next(0)
    later.next('ok')
    gate.complete()
    eq(a.log,ended('ok'))
    eq(later.observed,false)
  })
  check('retryWhen','independent control pulses can produce overlapping runs',()=>{
    const gate=new Subject(), later=new Subject()
    let n=0
    const a=watch(defer(()=>++n===1?throwError(()=>1):later).pipe(p.retryWhen(()=>gate)))
    gate.next(0); gate.next(1); later.next(2); a.sub.unsubscribe()
    eq(a.log,[['N',2],['N',2]])
    eq(later.observed,false)
  })
  check('repeat','the count includes the initial run and zero avoids it',()=>{
    let n=0
    const source=defer(()=>of(++n))
    eq(watch(source.pipe(p.repeat(0))).log,ended())
    eq(watch(source.pipe(p.repeat(2))).log,ended(1,2))
    eq(watch(source.pipe(p.repeat({delay:()=>EMPTY}))).log,ended(3))
  })
  check('repeatWhen','wait for an active repeat after its controller completes',()=>{
    const gate=new Subject(), later=new Subject()
    let n=0
    const a=watch(defer(()=>++n===1?EMPTY:later).pipe(p.repeatWhen(()=>gate)))
    gate.next(0); gate.complete()
    eq(later.observed,true)
    later.next(1); later.complete()
    eq(a.log,ended(1))
  })
  check('onErrorResumeNext','pipeable alias continues through errors and empty inputs',()=>{
    eq(p.onErrorResumeNext,r.onErrorResumeNextWith)
    eq(watch(throwError(()=>1).pipe(p.onErrorResumeNext([EMPTY,of(3)]))).log,ended(3))
  })
  check('onErrorResumeNext','closing can still invoke a queued factory without delivery',()=>{
    let attempts=0
    const a=watch(NEVER.pipe(p.onErrorResumeNext(defer(()=>{attempts++;return of(2)}))))
    a.sub.unsubscribe()
    eq(attempts,1);eq(a.log,[])
  })
  check('groupBy','duration expires one generation and the next value reopens its key',()=>{
    const gates=[], groups=[]
    const result=of(1,3,5).pipe(p.groupBy(x=>x%2,{duration:g=>g.pipe(p.skip(1),p.take(1))}))
    result.subscribe({next:g=>{gates.push(g.key);groups.push(watch(g))}})
    eq(gates,[1,1])
    // The duration observes a live group. Values 1 and 3 reach the first group.
    eq(groups.map(x=>x.log),[ended(1,3),ended(5)])
  })
  check('groupBy','a subscribed group can outlive outer cancellation',()=>{
    const {source,feed,counts}=tracked()
    let group
    const outer=source.pipe(p.groupBy(x=>x%2)).subscribe(g=>{group=watch(g)})
    feed.next(1); outer.unsubscribe(); feed.next(3)
    eq(counts(),[1,0]); eq(group.log,[['N',1],['N',3]])
    group.sub.unsubscribe();eq(counts(),[1,1])
  })
  check('groupBy','a failed duration errors one group only',()=>{
    const {source,feed}=tracked()
    const d=new Subject(),groups=[]
    const s=source.pipe(p.groupBy(x=>x,{duration:g=>g.key===1?d:NEVER})).subscribe(g=>groups.push(watch(g)))
    feed.next(1);feed.next(2);d.error('x');eq(s.closed,false);feed.next(2);feed.complete()
    eq(groups.map(x=>x.log),[[['N',1],['E','x']],ended(2,2)])
  })
  check('connect','two selector branches attached before one synchronous run',()=>{
    let n=0
    const a=defer(()=>of(++n)).pipe(p.connect(s=>r.merge(s,s.pipe(p.map(x=>x*10)))))
    eq(watch(a).log,ended(1,10));eq(watch(a).log,ended(2,20))
  })
  check('connect','an already finished selector still allows source setup',()=>{
    const {source,counts}=tracked()
    eq(watch(source.pipe(p.connect(()=>EMPTY))).log,ended())
    eq(counts(),[1,1])
  })
  check('multicast','factory mode provides a new subject after terminal',()=>{
    let n=0
    const a=defer(()=>of(++n)).pipe(p.multicast(()=>new Subject()))
    const x=watch(a);eq(n,0);a.connect();const y=watch(a);a.connect()
    eq(x.log,ended(1));eq(y.log,ended(2))
  })
  check('refCount','legacy connection lasts from first join to final leave',()=>{
    const {source,counts}=tracked()
    const a=source.pipe(p.publish(),p.refCount())
    const x=watch(a), y=watch(a);eq(counts(),[1,0])
    x.sub.unsubscribe();eq(counts(),[1,0])
    y.sub.unsubscribe();eq(counts(),[1,1])
  })
  check('share','default shares one live run, disconnects at zero and resets',()=>{
    const {source,feed,counts}=tracked()
    const a=source.pipe(p.share())
    const x=watch(a);feed.next(1);const y=watch(a);feed.next(2)
    x.sub.unsubscribe();y.sub.unsubscribe();eq(counts(),[1,1])
    eq(x.log,[['N',1],['N',2]]);eq(y.log,[['N',2]])
    watch(a).sub.unsubscribe();eq(counts(),[2,2])
  })
  check('share','a new live subscriber cancels a pending reset at zero',()=>{
    const {source,counts}=tracked()
    const gate=new Subject()
    const a=source.pipe(p.share({resetOnRefCountZero:()=>gate}))
    watch(a).sub.unsubscribe();eq(gate.observed,true)
    const x=watch(a);eq(gate.observed,false)
    gate.next(1);eq(counts(),[1,0])
    x.sub.unsubscribe();gate.next(2);eq(counts(),[1,1])
  })
  check('share','a terminal reset still waits when a late listener joins',()=>{
    let n=0
    const gate=new Subject()
    const a=defer(()=>of(++n)).pipe(p.share({resetOnComplete:()=>gate}))
    eq(watch(a).log,ended(1));eq(watch(a).log,ended())
    gate.next(0);eq(watch(a).log,ended(2));gate.complete()
  })
  check('shareReplay','completed values expire at the boundary without reconnecting',()=>{
    let n=0,t=0
    const clock={now:()=>t}
    const a=defer(()=>of(++n)).pipe(p.shareReplay({bufferSize:1,windowTime:5,scheduler:clock,refCount:true}))
    eq(watch(a).log,ended(1));t=4;eq(watch(a).log,ended(1))
    t=5;eq(watch(a).log,ended());eq(n,1)
  })
  check('shareReplay','zero-client policy is independent of replay size',()=>{
    for(const refCount of [true,false]){
      const {source,feed,counts}=tracked()
      const a=source.pipe(p.shareReplay({bufferSize:1,refCount}))
      const x=watch(a);feed.next(1);x.sub.unsubscribe()
      eq(counts(),[1,Number(refCount)])
      const y=watch(a);feed.complete()
      eq(y.log,refCount?ended():ended(1))
    }
  })
  check('shareReplay','an error releases the failed cache for a later client',()=>{
    let n=0
    const a=defer(()=>++n===1?throwError(()=>1):of(2)).pipe(p.shareReplay(1))
    eq(watch(a).log,[['E',1]]);eq(watch(a).log,ended(2))
  })
  check('publish','manual publication retains only the terminal for late listeners',()=>{
    const a=of(1,2).pipe(p.publish())
    const x=watch(a);eq(x.log,[]);a.connect()
    eq(x.log,ended(1,2));eq(watch(a).log,ended())
  })
  check('publishBehavior','seed precedes connect and late clients get only completion',()=>{
    const a=of(2).pipe(p.publishBehavior(0))
    const x=watch(a);eq(x.log,[['N',0]]);a.connect()
    eq(x.log,ended(0,2));eq(watch(a).log,ended())
  })
  check('publishLast','successful completion releases the last value even to late listeners',()=>{
    const a=of(1,2).pipe(p.publishLast())
    const x=watch(a);a.connect();eq(x.log,ended(2));eq(watch(a).log,ended(2))
  })
  check('publishReplay','a fixed replay subject retains a value and the error',()=>{
    const a=r.concat(of(1,2),throwError(()=>3)).pipe(p.publishReplay(1))
    a.connect();eq(watch(a).log,[['N',2],['E',3]])
  })
}
