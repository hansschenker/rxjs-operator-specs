'use strict'
const assert = require('node:assert/strict')
const r = require('rxjs')
const op = require('rxjs/operators')

// Finite trace domain. Enumerate every subset of these seven source times,
// with one distinct value per occupied time. Start at frame 0 and either
// complete, error or unsubscribe at 29. Durations are 10 and 20. Arrival
// times and stop time have distinct nonzero residues mod 10, so these tests
// never need a tie-breaking assumption for simultaneous controls and inputs.
// C may let a final release occur after 29. E and U preempt pending work.
// The latest scheduled terminal is 29 + 20 = 49. Run through frame 60.
// For throttle and throttleTime enumerate all four leading/trailing settings.
const slots = [1,3,7,12,16,24,28]
const stop = 29
const last = xs => xs[xs.length-1]

// Pure reference functions. Each consumes a finite timed value sequence.
// They compute partitions, gaps and delivery times directly, without using a
// scheduler, an Observable, or code from the operator under test.
function finish(values, stopKind) {
  if (stopKind === 'C') {
    const end = values.length ? Math.max(stop,last(values)[0]) : stop
    return [...values,[end,'C']]
  }
  const delivered=values.filter(([t])=>t<stop)
  return stopKind==='E' ? [...delivered,[stop,'E']] : delivered
}
function debounce(xs,d,k) {
  const selected=xs.filter(([t],i)=>i===xs.length-1 || xs[i+1][0]>t+d)
  const out=selected.map(([t,x])=>[k==='C' ? Math.min(t+d,stop) : t+d,x])
  return finish(out,k)
}
function audit(xs,d,k) {
  const out=[]
  for(let i=0;i<xs.length;) {
    const boundary=xs[i][0]+d
    while(i<xs.length && xs[i][0]<boundary) i++
    out.push([boundary,xs[i-1][1]])
  }
  return finish(out,k)
}
function sample(xs,d,k) {
  const out=[]
  for(let t=d;t<stop;t+=d) {
    const group=xs.filter(([a])=>t-d<a && a<t)
    if(group.length) out.push([t,last(group)[1]])
  }
  return finish(out,k)
}
function throttle(xs,d,k,{leading,trailing}) {
  const out=[]
  let i=0
  while(i<xs.length) {
    let boundary=xs[i][0]+d
    if(leading) out.push(xs[i++])
    // A selected trailing value itself starts another interval. An interval
    // without an eligible trailing value returns control to the next arrival.
    for(;;) {
      const begin=i
      while(i<xs.length && xs[i][0]<boundary) i++
      if(!trailing || begin===i) break
      out.push([boundary,xs[i-1][1]])
      boundary+=d
    }
  }
  return finish(out,k)
}
function delay(xs,d,k) { return finish(xs.map(([t,x])=>[t+d,x]),k) }
function deadline(xs,d,k,fallback) {
  const times=[0,...xs.map(([t])=>t),stop]
  const gap=times.findIndex((t,i)=>i>0 && t-times[i-1]>d)
  if(gap===-1) return finish(xs,k)
  const t=times[gap-1]+d
  const terminal=fallback ? [[t,'fallback'],[t,'C']] : [[t,'TimeoutError']]
  return [...xs.slice(0,gap-1),...terminal]
}
// Fixed period boundaries, overlapping timed segments (width 1.5d, stride d),
// toggle-controlled gaps (width 0.5d, first opening d), or count-based
// overlap (size 2 or 3, stride 1). Neither 0.5d nor 1.5d introduces a tie
// with a source notification in the chosen domain.
function segments(xs,d,kind) {
  const groups=[]
  if(kind==='count') {
    const size=1+d/10
    for(let i=0;i<=xs.length;i++){
      const start=i===0 ? 0 : xs[i-1][0]
      const members=xs.slice(i,i+size)
      const end=members.length===size ? last(members)[0] : stop
      groups.push({start,end,members})
    }
  } else {
    const width=kind==='toggle' ? d/2 : kind==='time' ? 1.5*d : d
    for(let start=kind==='toggle' ? d : 0;start<stop;start+=d) {
      const end=Math.min(start+width,stop)
      groups.push({start,end,members:xs.filter(([a])=>start<a && a<end)})
    }
  }
  return groups
}
function batches(xs,d,k,kind) {
  const arrays=segments(xs,d,kind)
    .filter(g=>kind!=='count' || g.members.length>0)
    .filter(g=>g.end<stop || k==='C')
    .map(g=>[g.end,g.members.map(([,x])=>x)])
  return finish(arrays,k)
}
function windows(xs,d,k,kind) {
  const live=segments(xs,d,kind).map(({start,end,members})=>{
    const tail=end<stop ? [[end,'C']] : k==='U' ? [] : [[stop,k]]
    return [start,[...members,...tail]]
  })
  return finish(live,k)
}
function observe(xs,d,k) {
  const out=xs.map(([t,x])=>[t+d,x])
  return k==='U' ? out.filter(([t])=>t<stop) : [...out,[stop+d,k]]
}
// For clock-reading operators vary the reading scale with d.
function scaledClock(v,d) { return {now:()=>v.now()*d,schedule:v.schedule.bind(v)} }
function intervals(xs,d,k) {
  return finish(xs.map(([t,x],i)=>[t,[x,d*(t-(i===0?0:xs[i-1][0]))]]),k)
}
// Compare both timer wrappers and selector-controlled versions against the
// independent time formulas. Match full traces including errors and terminals.
const variants=[
  ['timeInterval',(d,v)=>op.timeInterval(scaledClock(v,d)),intervals],
  ['timestamp',(d,v)=>op.timestamp(scaledClock(v,d)),(xs,d,k)=>finish(xs.map(([t,x])=>[t,{value:x,timestamp:t*d}]),k)],
  ['subscribeOn',(d,v)=>op.subscribeOn(v,d),(xs,d,k)=>finish(xs.filter(([t])=>t>d),k)],
  ['observeOn',(d,v)=>op.observeOn(v,d),observe],
  ['debounceTime',(d,v)=>op.debounceTime(d,v),debounce],
  ['debounce',(d,v)=>op.debounce(()=>r.timer(d,v)),debounce],
  ['auditTime',(d,v)=>op.auditTime(d,v),audit],
  ['audit',(d,v)=>op.audit(()=>r.timer(d,v)),audit],
  ['sampleTime',(d,v)=>op.sampleTime(d,v),sample],
  ['sample',(d,v)=>op.sample(r.interval(d,v)),sample],
  ['delay',(d,v)=>op.delay(d,v),delay],
  ['delayWhen',(d,v)=>op.delayWhen(()=>r.timer(d,v)),delay],
  ['timeout',(d,v)=>op.timeout(d,v),deadline],
  ['timeoutWith',(d,v)=>op.timeoutWith(d,r.of('fallback'),v),(xs,d,k)=>deadline(xs,d,k,true)]
]
for(const leading of [true,false]) for(const trailing of [true,false]) {
  const config={leading,trailing}
  const model=(xs,d,k)=>throttle(xs,d,k,config)
  variants.push(['throttleTime',(d,v)=>op.throttleTime(d,v,config),model,config])
  variants.push(['throttle',(d,v)=>op.throttle(()=>r.timer(d,v),config),model,config])
}
for(const [suffix,kind,args] of [
  ['', 'period', (d,v)=>[r.interval(d,v)]],
  ['When', 'period', (d,v)=>[()=>r.timer(d,v)]],
  ['Time', 'time', (d,v)=>[1.5*d,d,v]],
  ['Count', 'count', d=>[1+d/10,1]],
  ['Toggle', 'toggle', (d,v)=>[r.interval(d,v),()=>r.timer(d/2,v)]]
]) {
  for(const [family,formula] of [['buffer',batches],['window',windows]]) {
    const name=family+suffix
    variants.push([name,(d,v)=>op[name](...args(d,v)),(xs,d,k)=>formula(xs,d,k,kind)])
  }
}
function actual(name,make,xs,d,k) {
  const v=new r.VirtualTimeScheduler(undefined,60)
  const input=new r.Subject(), out=[], children=[]
  const sub=input.pipe(make(d,v)).subscribe({
    next:x=>{
      if (name.startsWith('window')) {
        // Compare each live window by its publication time and complete
        // inner trace. Outer cancellation is silent for these listeners.
        const log=[]
        out.push([v.now(),log])
        children.push(x.subscribe({
          next:y=>log.push([v.now(),y]),
          error:e=>log.push([v.now(),e.name || e]),
          complete:()=>log.push([v.now(),'C'])
        }))
      } else out.push([v.now(),name==='timeInterval' ? [x.value,x.interval] : x])
    },
    complete:()=>out.push([v.now(),'C']),
    error:e=>out.push([v.now(),e.name || e])
  })
  for(const [t,x] of xs) v.schedule(()=>input.next(x),t)
  v.schedule(()=>{
    if(k==='C') input.complete()
    else if(k==='E') input.error('E')
    else sub.unsubscribe()
  },stop)
  v.flush()
  assert.equal(sub.closed,true)
  assert.equal(input.observed,false)
  assert.equal(v.actions.length,0)
  for(const child of children) child.unsubscribe()
  return out
}
module.exports = () => {
  const counts={}
  for(let mask=0;mask<2**slots.length;mask++) {
    const xs=slots.flatMap((t,i)=>mask & (1<<i) ? [[t,i]] : [])
    for(const d of [10,20]) for(const k of ['C','E','U']) {
      for(const [name,make,model,config] of variants) {
        const expected=model(xs,d,k)
        const observed=actual(name,make,xs,d,k)
        assert.deepEqual(observed,expected,JSON.stringify({name,config,xs,d,k,expected,observed}))
        counts[name]=(counts[name]||0)+1
      }
    }
  }
  return counts
}
