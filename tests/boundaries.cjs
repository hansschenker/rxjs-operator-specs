'use strict'
const assert=require('node:assert/strict')
const r=require('rxjs'), p=require('rxjs/operators')
module.exports=check=>{
  for(const name of ['timeout','timeoutWith']){
    check(name,'inline zero deadline can activate a fallback after synchronous empty completion',()=>{
      const log=[]
      const fallback=r.defer(()=>{log.push('factory');return r.of(42)})
      const policy=name==='timeout'
        ?p.timeout({first:0,scheduler:r.queueScheduler,with:()=>fallback})
        :p.timeoutWith(0,fallback,r.queueScheduler)
      r.EMPTY.pipe(policy).subscribe({next:x=>log.push(x),complete:()=>log.push('C')})
      assert.deepEqual(log,['C','factory'])
    })
  }
  check('windowToggle','a synchronous closer can emit and then error before registration returns',()=>{
    const log=[]
    r.NEVER.pipe(p.windowToggle(r.of(1),()=>r.concat(r.of(0),r.throwError(()=>'bad'))))
      .subscribe({next:w=>w.subscribe({complete:()=>log.push('inner C')}),error:e=>log.push(e)})
    assert.deepEqual(log,['inner C','bad'])
  })
  check('expand','a deferred projection exception can escape through the scheduler',()=>{
    const v=new r.VirtualTimeScheduler(), s=new r.Subject(), log=[]
    const a=s.pipe(p.expand(x=>{if(x===2)throw Error('projection');return r.of(2)},1,v))
      .subscribe({next:x=>log.push(x),error:()=>log.push('E')})
    s.next(1)
    assert.throws(()=>v.flush(),/projection/)
    assert.deepEqual(log,[1,2]); assert.equal(a.closed,false)
    a.unsubscribe()
  })
  for(const name of ['throttle','expand']){
    check(name,'downstream take(1) can close before the inline user function runs',()=>{
      const order=[]
      r.of(1).pipe(p[name](()=>{order.push('call');return r.EMPTY}),p.take(1)).subscribe({
        next:x=>order.push(x),complete:()=>order.push('C')
      })
      assert.deepEqual(order,[1,'C','call'])
    })
  }
  check('switchScan','replace before projection and carry forward the last accepted result',()=>{
    const a=new r.Subject(), b=new r.Subject(), source=new r.Subject(), log=[]
    source.pipe(p.switchScan((s,x,i)=>{
      log.push(['project',s,i,a.observed])
      return x
    },0)).subscribe({next:x=>log.push(x),complete:()=>log.push('C')})
    source.next(a); a.next(4); source.next(b); a.next(9); source.complete(); b.next(5); b.complete()
    assert.deepEqual(log,[['project',0,0,false],4,['project',4,1,false],5,'C'])
  })
}
