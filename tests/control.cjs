'use strict'
const assert = require('node:assert/strict')
const { of, NEVER, EMPTY, Subject, Observable, VirtualTimeScheduler, timer, queueScheduler } = require('rxjs')
const op = require('rxjs/operators')

// All deadlines are virtual. A test fails if an unresolved timer remains at frame 40.
const runner = () => {
  const v = new VirtualTimeScheduler(undefined, 40)
  const at = (t, fn) => v.schedule(fn,t)
  const log = []
  function watch(source, read=x=>x) {
    return source.subscribe({
      next: x=>log.push([v.now(),read(x)]),
      complete: ()=>log.push([v.now(),'C']),
      error: e=>log.push([v.now(),'E',e.name || e])
    })
  }
  function finish(expected) {
    v.flush()
    assert.deepEqual(log,expected)
    assert.equal(v.actions.length,0)
  }
  return { v, at, watch, finish, record: x=>log.push([v.now(),x]) }
}
function timed(make, input, expected, read) {
  const {v,at,watch,finish}=runner()
  const source=new Subject()
  const sub=watch(source.pipe(make(v)),read)
  for(const [t,x] of input) at(t,()=>{
    if(x==='C') source.complete()
    else if(x==='U') sub.unsubscribe()
    else if(x==='E') source.error('e')
    else source.next(x)
  })
  finish(expected)
  assert.equal(source.observed,false)
}

// Subscribe to every live window at publication. Preserve the exact order of
// outer and inner notifications and their frame, even across overlapping windows.
function windows(make, drive, expected) {
  const {v,at,watch,finish,record}=runner()
  const source=new Subject(), gate=new Subject(), close=new Subject()
  const children=[]
  const sub=watch(source.pipe(make(v,gate,close)),w=>{
    const id=children.length
    children.push(w.subscribe({
      next: x=>record(id+' '+x),
      complete: ()=>record(id+' C'),
      error: e=>record(id+' E '+e)
    }))
    return '+'+id
  })
  drive(source,gate,close,at,sub)
  finish(expected)
  assert.equal(source.observed,false)
  assert.equal(gate.observed,false)
  assert.equal(close.observed,false)
  for(const child of children) child.unsubscribe()
}
module.exports = (check) => {
  const burst=[[1,'a'],[2,'b'],[3,'C']]
  check('audit','waits for the duration after source completion',()=>
    timed(v=>op.audit(()=>timer(4,v)),burst,[[5,'b'],[5,'C']]))
  check('audit','empty durations silently discard the candidate',()=>
    timed(()=>op.audit(()=>EMPTY),burst,[[3,'C']]))
  check('auditTime','later arrivals leave the first deadline intact',()=>
    timed(v=>op.auditTime(4,v),burst,[[5,'b'],[5,'C']]))
  check('auditTime','manual cancellation cancels even a post-completion timer',()=>
    timed(v=>op.auditTime(4,v),[...burst,[4,'U']],[]))
  check('debounce','an empty duration leaves a candidate until source completion',()=>
    timed(()=>op.debounce(()=>EMPTY),burst,[[3,'b'],[3,'C']]))
  check('debounce','replacing a duration tears down the old control',()=>{
    const a=new Subject(), b=new Subject(), s=new Subject(), out=[]
    s.pipe(op.debounce(x=>x==='a'?a:b)).subscribe(x=>out.push(x))
    s.next('a')
    assert.equal(a.observed,true)
    s.next('b')
    assert.equal(a.observed,false)
    b.next(0)
    assert.equal(b.observed,false)
    s.complete()
    assert.deepEqual(out,['b'])
  })
  check('debounceTime','waits from the latest arrival then flushes on completion',()=>
    timed(v=>op.debounceTime(4,v),[[1,'a'],[2,'b'],[7,'c'],[8,'C']],[[6,'b'],[8,'c'],[8,'C']]))
  check('debounceTime','a synchronous zero-delay scheduler can fire before handle assignment',()=>
    timed(()=>op.debounceTime(0,queueScheduler),burst,[[3,'b'],[3,'C']]))
  check('delay','holds completion until all scheduled values arrive',()=>
    timed(v=>op.delay(4,v),burst,[[5,'a'],[6,'b'],[6,'C']]))
  check('delay','error preempts all pending values',()=>
    timed(v=>op.delay(4,v),[[1,'a'],[2,'E']],[[2,'E','e']]))
  check('delay','a Date sets a common deadline',()=>
    timed(v=>op.delay(new Date(8),v),burst,[[8,'a'],[8,'b'],[8,'C']]))
  check('delayWhen','durations can reorder and suppress individual values',()=>
    timed(v=>op.delayWhen((x,i)=>i===2?EMPTY:timer(i===0?6:1,v)),[[1,'a'],[2,'b'],[4,'c'],[5,'C']],[[3,'b'],[7,'a'],[7,'C']]))
  check('delayWhen','subscription gate completion admits the source',()=>
    timed(v=>op.delayWhen(()=>of(0),timer(2,v).pipe(op.ignoreElements())),[[1,'a'],[3,'b'],[4,'C']],[[3,'b'],[4,'C']]))
  check('observeOn','schedules errors and next values independently',()=>
    timed(v=>op.observeOn(v,4),[[1,'a'],[2,'E']],[[5,'a'],[6,'E','e']]))
  check('observeOn','cancellation removes scheduled notifications',()=>
    timed(v=>op.observeOn(v,4),[...burst,[4,'U']],[]))
  check('sample','a completed control leaves source completion in charge',()=>
    timed(v=>op.sample(timer(3,v)),[[1,'a'],[2,'b'],[4,'c'],[5,'C']],[[3,'b'],[5,'C']]))
  check('sampleTime','no repeated or final sample without a fresh tick and value',()=>
    timed(v=>op.sampleTime(3,v),[[1,'a'],[2,'b'],[7,'c'],[8,'C']],[[3,'b'],[8,'C']]))
  check('subscribeOn','early live values are missed and later ones are forwarded immediately',()=>
    timed(v=>op.subscribeOn(v,3),[[1,'a'],[4,'b'],[5,'C']],[[4,'b'],[5,'C']]))
  check('subscribeOn','early cancellation prevents source activation',()=>{
    const {v,at,watch,finish}=runner()
    let count=0
    const sub=watch(new Observable(()=>{count++}).pipe(op.subscribeOn(v,3)))
    at(2,()=>sub.unsubscribe())
    finish([])
    assert.equal(count,0)
  })
  check('throttle','trailing delivery reopens a gate even without a new source value',()=>
    timed(v=>op.throttle(()=>timer(4,v),{trailing:true}),[[1,'a'],[2,'b'],[6,'c'],[7,'C']],[[1,'a'],[5,'b'],[9,'c'],[9,'C']]))
  check('throttle','a duration that only completes cannot release a trailing value',()=>
    timed(()=>op.throttle(()=>EMPTY,{leading:false,trailing:true}),burst,[[3,'C']]))
  check('throttle','a synchronous nonterminating duration can leave a gate active',()=>
    timed(()=>op.throttle(()=>new Observable(s=>s.next(0))),burst,[[1,'a'],[3,'C']]))
  check('throttleTime','defaults to leading only and does not wait on completion',()=>
    timed(v=>op.throttleTime(4,v),burst,[[1,'a'],[3,'C']]))
  check('throttleTime','trailing only waits for the outstanding deadline',()=>
    timed(v=>op.throttleTime(4,v,{leading:false,trailing:true}),burst,[[5,'b'],[5,'C']]))
  check('timeInterval','measures from subscription then from the previous arrival',()=>
    timed(v=>op.timeInterval(v),[[2,'a'],[5,'b'],[6,'C']],[[2,['a',2]],[5,['b',3]],[6,'C']],x=>[x.value,x.interval]))
  check('timestamp','samples the supplied clock at each arrival',()=>
    timed(v=>op.timestamp(v),[[2,'a'],[5,'b'],[6,'C']],[[2,{value:'a',timestamp:2}],[5,{value:'b',timestamp:5}],[6,'C']]))
  check('timeout','timeout teardown clears lastValue before the factory reads it',()=>{
    let info
    timed(v=>op.timeout({first:5,each:3,scheduler:v,meta:'m',with:i=>{info=i; return of('fallback')}}),[[2,'a'],[6,'b']],[[2,'a'],[5,'fallback'],[5,'C']])
    assert.deepEqual(info,{seen:1,lastValue:null,meta:'m'})
  })
  check('timeout','default timeout is an error',()=>
    timed(v=>op.timeout(3,v),[],[[3,'E','TimeoutError']]))
  check('timeoutWith','a numeric timeout switches to an unmonitored fallback',()=>
    timed(v=>op.timeoutWith(3,timer(5,v),v),[[1,'a'],[6,'b']],[[1,'a'],[9,0],[9,'C']]))
  check('timeoutWith','a Date only limits the first arrival',()=>
    timed(v=>op.timeoutWith(new Date(3),of('fallback'),v),[[1,'a'],[7,'b'],[8,'C']],[[1,'a'],[7,'b'],[8,'C']]))
  check('buffer','an empty boundary batch and a final residual batch',()=>
    timed(v=>op.buffer(timer(1,v)),[[2,'a'],[3,'C']],[[1,[]],[3,['a']],[3,'C']]))
  check('buffer','source activation precedes the notifier',()=>{
    const out=[]
    of('a').pipe(op.buffer(of(0))).subscribe(x=>out.push(x))
    assert.deepEqual(out,[['a']])
  })
  check('bufferCount','overlap and final partial arrays in opening order',()=>
    timed(()=>op.bufferCount(2,1),[[1,'a'],[2,'b'],[3,'c'],[4,'C']],[[2,['a','b']],[3,['b','c']],[4,['c']],[4,'C']]))
  check('bufferTime','capacity restarts the clock in contiguous mode',()=>
    timed(v=>op.bufferTime(4,null,2,v),[[1,'a'],[2,'b'],[7,'C']],[[2,['a','b']],[6,[]],[7,[]],[7,'C']]))
  check('bufferTime','periodic openings can overlap',()=>
    timed(v=>op.bufferTime(4,2,v),[[3,'a'],[5,'C']],[[4,['a']],[5,['a']],[5,[]],[5,'C']]))
  check('bufferToggle','a closing completion leaves its batch open',()=>
    timed(v=>op.bufferToggle(of(1,2),n=>n===1?timer(2,v):EMPTY),[[1,'a'],[3,'b'],[4,'C']],[[2,['a']],[4,['a','b']],[4,'C']]))
  check('bufferToggle','synchronous repeated close signals can duplicate the same batch',()=>
    timed(()=>op.bufferToggle(of(1),()=>of(1,2)),[[1,'a'],[2,'C']],[[0,[]],[0,[]],[2,'C']]))
  check('bufferWhen','an empty successor control leaves the current batch pending',()=>{
    let k=0
    timed(v=>op.bufferWhen(()=>++k===1?timer(2,v):EMPTY),[[1,'a'],[3,'b'],[4,'C']],[[2,['a']],[4,['b']],[4,'C']])
    assert.equal(k,2)
  })
  check('window','a closing signal completes one live stream before publication of the next',()=>
    windows((v,g)=>op.window(g),(s,g)=>{s.next('a');g.next(1);g.complete();s.next('b');s.complete()},
      [[0,'+0'],[0,'0 a'],[0,'0 C'],[0,'+1'],[0,'1 b'],[0,'1 C'],[0,'C']]))
  check('window','boundary error reaches inner and outer in that order',()=>
    windows((v,g)=>op.window(g),(s,g)=>g.error('e'),[[0,'+0'],[0,'0 E e'],[0,'E','e']]))
  check('windowCount','a full final window can trigger an empty successor',()=>
    windows(()=>op.windowCount(2),s=>{s.next('a');s.next('b');s.complete()},
      [[0,'+0'],[0,'0 a'],[0,'0 b'],[0,'0 C'],[0,'+1'],[0,'1 C'],[0,'C']]))
  check('windowTime','capacity restarts the deadline in contiguous mode',()=>
    windows(v=>op.windowTime(4,null,2,v),(s,g,c,at)=>{at(1,()=>s.next('a'));at(2,()=>s.next('b'));at(7,()=>s.complete())},
      [[0,'+0'],[1,'0 a'],[2,'0 b'],[2,'0 C'],[2,'+1'],[6,'1 C'],[6,'+2'],[7,'2 C'],[7,'C']]))
  check('windowTime','outer cancellation closes the timer without an inner completion',()=>
    windows(v=>op.windowTime(4,v),(s,g,c,at,sub)=>{at(1,()=>s.next('a'));at(2,()=>sub.unsubscribe())},
      [[0,'+0'],[1,'0 a']]))
  check('windowToggle','empty closing streams retain a live window',()=>
    windows((v,g,c)=>op.windowToggle(g,x=>x===1?c:EMPTY),(s,g,c)=>{s.next('z');g.next(1);g.next(2);s.next('a');c.next(0);s.next('b');s.complete()},
      [[0,'+0'],[0,'+1'],[0,'0 a'],[0,'1 a'],[0,'0 C'],[0,'1 b'],[0,'1 C'],[0,'C']]))
  check('windowToggle','an openings error terminates only the outer stream',()=>
    windows((v,g)=>op.windowToggle(g,()=>NEVER),(s,g)=>{g.next(1);s.next('a');g.error('e')},
      [[0,'+0'],[0,'0 a'],[0,'E','e']]))
  check('windowToggle','a closer error reaches every active window',()=>
    windows((v,g,c)=>op.windowToggle(g,()=>c),(s,g,c)=>{g.next(1);g.next(2);c.error('e')},
      [[0,'+0'],[0,'+1'],[0,'0 E e'],[0,'1 E e'],[0,'E','e']]))
  check('windowWhen','closing completion alone rotates the live stream',()=>{
    let k=0
    windows(()=>op.windowWhen(()=>++k===1?EMPTY:NEVER),s=>{s.next('a');s.complete()},
      [[0,'+0'],[0,'0 C'],[0,'+1'],[0,'1 a'],[0,'1 C'],[0,'C']])
    assert.equal(k,2)
  })
}
