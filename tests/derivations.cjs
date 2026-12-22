'use strict'
const r=require('rxjs')
const p=require('rxjs/operators')
const assert=require('node:assert/strict')

const observer = (v,log) => ({
  next:x=>log.push([v.now(),x]),
  complete:()=>log.push([v.now(),'C']),
  error:e=>log.push([v.now(),'E',e])
})

module.exports=check=>{
  const cases={
    mergeMap: [[[0,'+A'],[2,'+B'],[3,'-B'],[4,'-A']],[[3,'b'],[4,'a'],[4,'C']]],
    concatMap:[[[0,'+A'],[4,'-A'],[4,'+B'],[5,'-B']],[[4,'a'],[5,'b'],[5,'C']]],
    switchMap:[[[0,'+A'],[2,'-A'],[2,'+B'],[3,'-B']],[[3,'b'],[3,'C']]],
    exhaustMap:[[[0,'+A'],[4,'-A']],[[4,'a'],[4,'C']]]
  }
  for(const [name,[connections,values]] of Object.entries(cases)){
    check(name,'search example tracks both connection intervals and delivered answers',()=>{
      const v=new r.VirtualTimeScheduler(), source=new r.Subject()
      const work=[],log=[]
      const request=x=>r.defer(()=>{
        work.push([v.now(),'+'+x])
        return r.timer(x==='A'?4:1,v).pipe(p.map(()=>x.toLowerCase()),p.finalize(()=>work.push([v.now(),'-'+x])))
      })
      source.pipe(p[name](request)).subscribe(observer(v,log))
      v.schedule(()=>source.next('A'),0)
      v.schedule(()=>source.next('B'),2)
      v.schedule(()=>source.complete(),2.5)
      v.flush()
      assert.deepEqual(work,connections)
      assert.deepEqual(log,values)
    })
  }
  // debounceTime's original task at 6 re-arms for 8. Register the input at
  // time 8 before this re-arm, or at time 7 after that re-arm has occurred.
  for(const [name,late,values] of [
    ['debounceTime',false,[[9,'c'],[9,'C']]],
    ['debounceTime',true,[[8,'b'],[9,'c'],[9,'C']]],
    ['auditTime',false,[[6,'b'],[13,'c'],[13,'C']]],
    ['sampleTime',false,[[5,'b'],[9,'C']]]
  ]){
    check(name,'three-clock example with '+(late?'late':'early')+' registration of the event at 8',()=>{
      const v=new r.VirtualTimeScheduler(undefined,30)
      const source=new r.Subject(),log=[]
      source.pipe(p[name](5,v)).subscribe(observer(v,log))
      v.schedule(()=>source.next('a'),1)
      v.schedule(()=>source.next('b'),3)
      const third=()=>source.next('c')
      if(late)v.schedule(()=>v.schedule(third,1),7)
      else v.schedule(third,8)
      v.schedule(()=>source.complete(),9)
      v.flush()
      assert.deepEqual(log,values)
      assert.equal(v.actions.length,0)
    })
  }
}
