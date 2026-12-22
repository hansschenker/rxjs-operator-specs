'use strict'
const assert = require('node:assert/strict')
const { EventEmitter } = require('node:events')
const r = require('rxjs')

// Values, terminal notifications, and the live subscription are asserted separately.
function watch(source) {
  const values = [], terminals = []
  const sub = source.subscribe({
    next: x => values.push(x),
    error: e => terminals.push(['E', e]),
    complete: () => terminals.push('C')
  })
  return { values, terminals, sub }
}
function verify(run, values, terminals=['C']) {
  assert.deepEqual(run.values, values)
  assert.deepEqual(run.terminals, terminals)
  assert.equal(run.sub.closed, terminals.length > 0)
}
function done(source, values) { verify(watch(source), values) }
module.exports = (check) => {
  check('C:of','an array argument remains a single value and no arguments complete empty',()=>{
    done(r.of([1,2],3),[[1,2],3])
    done(r.of(),[])
  })
  check('C:range','one-argument, start/count, and nonpositive count cases',()=>{
    done(r.range(3),[0,1,2])
    done(r.range(-1,3),[-1,0,1])
    done(r.range(4,0),[])
    done(r.range(4,-1),[])
  })
  check('C:EMPTY','synchronous completion with no values',()=>done(r.EMPTY,[]))
  check('C:NEVER','stays active until silent cancellation',()=>{
    const a=watch(r.NEVER)
    verify(a,[],[])
    a.sub.unsubscribe()
    assert.equal(a.sub.closed,true)
    assert.deepEqual(a.terminals,[])
  })
  check('C:throwError','factory is evaluated independently per activation',()=>{
    let n=0
    const source=r.throwError(()=>++n)
    assert.equal(n,0)
    verify(watch(source),[],[['E',1]])
    verify(watch(source),[],[['E',2]])
  })
  check('C:pairs','enumerable own entries are captured at construction',()=>{
    const obj=Object.assign(Object.create({inherited:9}),{a:1,b:2})
    const source=r.pairs(obj)
    obj.b=99
    done(source,[['a',1],['b',2]])
  })
  check('C:empty','scheduled completion can be cancelled before execution',()=>{
    assert.equal(r.empty(),r.EMPTY)
    const v=new r.VirtualTimeScheduler()
    const cancelled=watch(r.empty(v)), other=watch(r.empty(v))
    verify(other,[],[])
    cancelled.sub.unsubscribe()
    v.flush()
    assert.deepEqual(cancelled.terminals,[])
    verify(other,[])
  })
  check('C:never','the legacy factory returns the silent singleton',()=>{
    assert.equal(r.never(),r.NEVER)
    const a=watch(r.never())
    verify(a,[],[])
    a.sub.unsubscribe()
  })
  check('C:from','prioritizes array-like inputs over iterables and closes iterators on early stop',()=>{
    const mixed={0:'a',length:1,*[Symbol.iterator](){yield 'b'}}
    done(r.from(mixed),['a'])
    let cleanups=0
    function* sequence(){try{yield 1;yield 2}finally{cleanups++}}
    done(r.from(sequence()).pipe(r.take(1)),[1])
    assert.equal(cleanups,1)
    assert.throws(()=>r.from(null),TypeError)
  })
  check('C:from','asynchronous input completion and cancellation suppressing late value delivery',async()=>{
    const p=Promise.resolve(4)
    const a=watch(r.from(p)), b=watch(r.from(p))
    verify(a,[],[])
    b.sub.unsubscribe()
    await p
    verify(a,[4])
    assert.deepEqual([b.values,b.terminals],[[],[]])
  })
  check('C:scheduled','deferred iterator setup and return on early termination',()=>{
    const v=new r.VirtualTimeScheduler()
    const events=[]
    const input={ [Symbol.iterator]() {
      events.push('open')
      return { next(){events.push('read');return {done:false,value:'a'}},
               return(){events.push('close');return {done:true}} }
    }}
    const a=watch(r.scheduled(input,v).pipe(r.take(1)))
    verify(a,[],[])
    assert.deepEqual(events,[])
    v.flush()
    verify(a,['a'])
    assert.deepEqual(events,['open','read','close'])
  })
  check('C:scheduled','cancelling before activation avoids connecting to an observable',()=>{
    const v=new r.VirtualTimeScheduler()
    let runs=0
    const a=watch(r.scheduled(r.defer(()=>r.of(++runs)),v))
    a.sub.unsubscribe()
    v.flush()
    assert.equal(runs,0)
    assert.deepEqual([a.values,a.terminals],[[],[]])
  })
  check('C:defer','per-subscription input selection and factory errors',()=>{
    let n=0
    const source=r.defer(()=>{ if(++n===2) throw 'e'; return [n] })
    assert.equal(n,0)
    done(source,[1])
    verify(watch(source),[],[['E','e']])
    done(source,[3])
  })
  check('C:iif','only the selected input is connected at each activation',()=>{
    let yes=true
    const opens=[]
    const branch=label=>r.defer(()=>{opens.push(label);return r.of(label)})
    const source=r.iif(()=>yes,branch('a'),branch('b'))
    assert.deepEqual(opens,[])
    done(source,['a'])
    yes=false
    done(source,['b'])
    assert.deepEqual(opens,['a','b'])
  })
  check('C:bindCallback','one invocation per result shared across subscriptions, including late arrivals',()=>{
    const calls=[]
    const bind=r.bindCallback((x,cb)=>calls.push([x,cb]))
    const first=bind('a')
    assert.equal(calls.length,0)
    const a=watch(first), b=watch(first)
    assert.equal(calls.length,1)
    a.sub.unsubscribe()
    calls[0][1](1,2)
    calls[0][1](3,4)
    verify(b,[[1,2]])
    assert.deepEqual([a.values,a.terminals],[[],[]])
    done(first,[[1,2]])
    const c=watch(bind('a'))
    assert.equal(calls.length,2)
    calls[1][1](7)
    verify(c,[7])
  })
  check('C:bindCallback','the last synchronous result is retained until the function returns',()=>{
    let runs=0
    const source=r.bindCallback(cb=>{runs++;cb(1);cb(2)})()
    done(source,[2])
    done(source,[2])
    assert.equal(runs,1)
  })
  check('C:bindCallback','a synchronous throw reaches the first subscriber and can leave later subscribers waiting',()=>{
    let runs=0
    const source=r.bindCallback(()=>{runs++;throw 'e'})()
    verify(watch(source),[],[['E','e']])
    const b=watch(source)
    verify(b,[],[])
    assert.equal(runs,1)
    b.sub.unsubscribe()
  })
  check('C:bindNodeCallback','null or undefined denotes success and false is a non-null error',()=>{
    const bind=r.bindNodeCallback((err,cb)=>cb(err,1,2))
    done(bind(null),[[1,2]])
    done(bind(undefined),[[1,2]])
    const failed=bind(false)
    verify(watch(failed),[],[['E',false]])
    verify(watch(failed),[],[['E',false]])
  })
  check('C:fromEvent','one listener per subscriber with scalar, tuple and zero-argument delivery',()=>{
    const emitter=new EventEmitter()
    const source=r.fromEvent(emitter,'data')
    const a=watch(source), b=watch(source)
    assert.equal(emitter.listenerCount('data'),2)
    emitter.emit('data',1)
    emitter.emit('data',2,3)
    a.sub.unsubscribe()
    emitter.emit('data')
    assert.deepEqual(a.values,[1,[2,3]])
    verify(b,[1,[2,3],undefined],[])
    b.sub.unsubscribe()
    assert.equal(emitter.listenerCount('data'),0)
  })
  check('C:fromEventPattern','removal receives the registration token and original handler',()=>{
    let handler
    const removed=[]
    const token={}
    const source=r.fromEventPattern(h=>{handler=h;return token},(h,t)=>removed.push([h,t]))
    const a=watch(source)
    handler()
    handler(1)
    handler(2,3)
    verify(a,[[],1,[2,3]],[])
    a.sub.unsubscribe()
    assert.equal(removed.length,1)
    assert.equal(removed[0][0],handler)
    assert.equal(removed[0][1],token)
  })
  check('C:timer','Date deadline, negative delay clamp and recurring ticks',()=>{
    const v=new r.VirtualTimeScheduler(undefined,20)
    v.frame=2
    const run=source=>watch(source.pipe(r.map(n=>[v.now(),n])))
    const a=run(r.timer(new Date(7),v))
    const b=run(r.timer(-2,v))
    const c=run(r.timer(3,4,v).pipe(r.take(3)))
    v.flush()
    verify(a,[[7,0]])
    verify(b,[[2,0]])
    verify(c,[[5,0],[9,1],[13,2]])
    assert.equal(v.actions.length,0)
  })
  check('C:interval','the first tick waits one period and cancellation stops all later work',()=>{
    const v=new r.VirtualTimeScheduler(undefined,20)
    const a=watch(r.interval(3,v).pipe(r.map(n=>[v.now(),n])))
    v.schedule(()=>a.sub.unsubscribe(),8)
    v.flush()
    assert.deepEqual(a.values,[[3,0],[6,1]])
    assert.deepEqual(a.terminals,[])
    assert.equal(v.actions.length,0)
  })
  check('C:combineLatest','a completed populated input contributes its last value to every later tuple',()=>{
    done(r.combineLatest([r.of(1,2),r.of('a','b')]),[[2,'a'],[2,'b']])
    done(r.combineLatest({p:r.of(1,2),q:r.of('a','b')}),[{p:2,q:'a'},{p:2,q:'b'}])
    done(r.combineLatest([]),[])
  })
  check('C:combineLatest','an empty input prevents tuples but does not itself end an active join',()=>{
    const s=new r.Subject()
    const a=watch(r.combineLatest([r.EMPTY,s]))
    s.next(1)
    verify(a,[],[])
    s.complete()
    verify(a,[])
  })
  check('C:zip','FIFO tuple matching drains a completed input before closing the other',()=>{
    const s=new r.Subject()
    const a=watch(r.zip(r.of('a','b'),s))
    s.next(1)
    verify(a,[['a',1]],[])
    s.next(2)
    verify(a,[['a',1],['b',2]])
    assert.equal(s.observed,false)
    done(r.zip([]),[])
  })
  check('C:forkJoin','last value per input exactly once and empty arity',()=>{
    done(r.forkJoin({a:r.of(1,2),b:r.of(3,4)}),[{a:2,b:4}])
    done(r.forkJoin([]),[])
  })
  check('C:forkJoin','empty completion closes active inputs, later setup can still run with a closed subscriber',()=>{
    const events=[]
    const held=new r.Observable(()=>{events.push('held');return ()=>events.push('released')})
    const late=new r.Observable(s=>{events.push(['late',s.closed]);return ()=>events.push('late teardown')})
    done(r.forkJoin([held,r.EMPTY,late]),[])
    assert.deepEqual(events,['held','released',['late',true],'late teardown'])
  })
  check('C:concat','admission waits for successful completion and errors skip remaining inputs',()=>{
    const s=new r.Subject()
    let opens=0
    const b=r.defer(()=>{opens++;return r.of('b')})
    const a=watch(r.concat(s,b))
    s.next('a')
    assert.equal(opens,0)
    s.complete()
    verify(a,['a','b'])
    verify(watch(r.concat(r.throwError(()=>'e'),b)),[],[['E','e']])
    assert.equal(opens,1)
  })
  check('C:merge','bounded overlap queues the next input until capacity becomes available',()=>{
    const x=new r.Subject(), y=new r.Subject(), z=new r.Subject()
    const a=watch(r.merge(x,y,z,2))
    assert.deepEqual([x.observed,y.observed,z.observed],[true,true,false])
    z.next('miss')
    y.next('y')
    x.complete()
    assert.equal(z.observed,true)
    z.next('z')
    z.complete()
    verify(a,['y','z'],[])
    y.complete()
    verify(a,['y','z'])
  })
  check('C:race','the first value disconnects competitors before delivery',()=>{
    const x=new r.Subject(), y=new r.Subject()
    const a=watch(r.race(x,y).pipe(r.map(v=>[v,x.observed])))
    y.next(1)
    x.next(2)
    y.next(3)
    y.complete()
    verify(a,[[1,false],[3,false]])
  })
  check('C:race','a synchronous empty winner prevents later activation and zero contestants stay silent',()=>{
    let opens=0
    done(r.race(r.EMPTY,r.defer(()=>r.of(++opens))),[])
    assert.equal(opens,0)
    const a=watch(r.race([]))
    verify(a,[],[])
    a.sub.unsubscribe()
  })
  check('C:generate','condition precedes projection and iteration stops on cancellation',()=>{
    const log=[]
    const source=r.generate({
      initialState:0,
      condition:x=>{log.push('test'+x);return x<2},
      iterate:x=>{log.push('step'+x);return x+1},
      resultSelector:x=>{log.push('map'+x);return 10+x}
    })
    done(source.pipe(r.take(1)),[10])
    assert.deepEqual(log,['test0','map0'])
    log.length=0
    done(source,[10,11])
    assert.deepEqual(log,['test0','map0','step0','test1','map1','step1','test2'])
  })
  check('C:partition','two outputs subscribe independently and have separate indices',()=>{
    let opens=0
    const trace=[]
    const [yes,no]=r.partition(r.defer(()=>{opens++;return [4,5,6]}),(x,i)=>{trace.push(i);return i%2===0})
    done(yes,[4,6])
    done(no,[5])
    assert.equal(opens,2)
    assert.deepEqual(trace,[0,1,2,0,1,2])
  })
  check('C:onErrorResumeNext','advances after error, completion or invalid input conversion',()=>{
    done(r.onErrorResumeNext(r.of('a'),r.throwError(()=>'e'),null,r.of('b')),['a','b'])
  })
  check('C:onErrorResumeNext','cancellation can invoke future setup and teardown with closed subscribers',()=>{
    const s=new r.Subject(), log=[]
    const later=label=>new r.Observable(sub=>{
      log.push([label,sub.closed])
      sub.next(label)
      return ()=>log.push('close '+label)
    })
    const a=watch(r.onErrorResumeNext(s,later('b'),later('c')))
    s.next('a')
    assert.deepEqual(log,[])
    a.sub.unsubscribe()
    assert.deepEqual(log,[['b',true],'close b',['c',true],'close c'])
    assert.deepEqual([a.values,a.terminals],[['a'],[]])
    assert.equal(s.observed,false)
  })
  check('C:using','tears down source before resource on cancellation exactly once',()=>{
    const log=[]
    const resource={unsubscribe:()=>log.push('resource')}
    const source=r.using(()=>resource,r0=>{
      assert.equal(r0,resource)
      return new r.Observable(s=>{s.next(1);return ()=>log.push('source')})
    })
    const a=watch(source)
    verify(a,[1],[])
    a.sub.unsubscribe()
    a.sub.unsubscribe()
    assert.deepEqual(log,['source','resource'])
  })
  check('C:using','a throwing observable factory exits before resource teardown is registered',()=>{
    let disposals=0
    const source=r.using(()=>({unsubscribe:()=>disposals++}),()=>{throw 'e'})
    verify(watch(source),[],[['E','e']])
    assert.equal(disposals,0)
  })
  check('C:connectable','manual connection sharing and a new subject on default disconnect',()=>{
    const s=new r.Subject()
    const source=r.connectable(s)
    const a=watch(source)
    assert.equal(s.observed,false)
    const link=source.connect()
    assert.equal(source.connect(),link)
    s.next(1)
    const b=watch(source)
    s.next(2)
    link.unsubscribe()
    assert.equal(s.observed,false)
    const c=watch(source)
    const second=source.connect()
    assert.notEqual(second,link)
    s.next(3)
    s.complete()
    verify(a,[1,2],[])
    verify(b,[2],[])
    verify(c,[3])
    a.sub.unsubscribe()
    b.sub.unsubscribe()
  })
  check('C:connectable','disabling reset preserves previous listeners across manual reconnects',()=>{
    const s=new r.Subject()
    const source=r.connectable(s,{connector:()=>new r.Subject(),resetOnDisconnect:false})
    const a=watch(source)
    const link=source.connect()
    s.next(1)
    link.unsubscribe()
    s.next(2)
    source.connect()
    s.next(3)
    s.complete()
    verify(a,[1,3])
  })
}
