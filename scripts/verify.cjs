'use strict'
const fs = require('node:fs')
const path = require('node:path')
const assert = require('node:assert/strict')
const rx = require('rxjs')
const op = require('rxjs/operators')
const root = path.resolve(__dirname, '..')
process.chdir(root)

const version = '7.8.2'
const revision = 'e5351d02e225e275ac0e497c7b66eaa5f0c88791'
const formal = '9034dadb805bf0a6e45801e05f2d83cf7290eca3'
const sourceRoot = path.dirname(require.resolve('rxjs/package.json'))
const read = file => fs.readFileSync(file,'utf8')
const fileNames = fs.readdirSync('specs').filter(x=>x.endsWith('.json')).sort()
const families = fileNames.map(file=>JSON.parse(read('specs/'+file)))
const entries = families.flatMap(f=>f.entries)
const byId = new Map(entries.map(e=>[e.id,e]))
const group = kind => entries.filter(e=>e.id.startsWith(kind+':'))
const normalize = name => name.includes(':') ? name :
  name === 'onErrorResumeNext' ? 'P:onErrorResumeNextWith' : 'P:'+name
const total = xs => xs.reduce((a,b)=>a+b,0)
const rules = total(entries.map(e=>e.rules.length))
const generated = new Map()
const record = (file,text) => generated.set(file,text.trimEnd()+'\n')
const quote = x => '`'+x+'`'
const safe = x => x.replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;')
  .replaceAll('|','&#124;').replaceAll('*','&#42;').replaceAll('[','&#91;').replaceAll(']','&#93;')
const slug = e=>e.id.replace(':','-').toLowerCase()
const familyOf = e=>families.find(f=>f.entries.includes(e))
const link = e=>'families/'+familyOf(e).id+'.md#'+slug(e)
const stats = Object.fromEntries(entries.map(e=>[e.id,{checks:[],comparisons:0}]))

function validate(){
  assert.equal(require('rxjs/package.json').version,version)
  assert.equal(families.length,34)
  assert.equal(entries.length,146)
  assert.equal(byId.size,146)
  assert.deepEqual(group('P').map(e=>e.export).sort(), Object.keys(op).sort())
  // Use the release's actual static creation section, plus its two constants
  // and the frame source exported above that section.
  const index=read(path.join(sourceRoot,'src/index.ts'))
  const creation=index.split('/* Static observable creation exports */')[1].split('/* Constants */')[0]
  const statics=Array.from(creation.matchAll(/export \{ (\w+) \}/g),m=>m[1])
  assert.deepEqual(group('C').map(e=>e.export).sort(),[...statics,'NEVER','EMPTY','animationFrames'].sort())
  assert.deepEqual(group('X').map(e=>e.export).sort(),['ajax','fromFetch','webSocket'])
  assert.equal(op.onErrorResumeNext, rx.onErrorResumeNextWith)
  for(const [a,b] of [['flatMap','mergeMap'],['combineAll','combineLatestAll'],['exhaust','exhaustAll']]) assert.equal(op[a],op[b])
  assert.deepEqual(Object.keys(op).filter(k=>op[k]!==rx[k]).sort(),
    ['combineLatest','concat','merge','onErrorResumeNext','partition','race','zip'])
  for(const [i,f] of families.entries()){
    assert.equal(f.id,'F'+String(i+1).padStart(2,'0'))
    assert.equal(fileNames[i],f.id+'.json')
    assert.ok(f.title && f.law && f.lifetime && f.entries.length)
    for(const e of f.entries){
      const kind=e.id[0]
      assert.equal(e.id,kind==='P'?normalize(e.export):kind+':'+e.export)
      assert.equal(e.entrypoint,kind==='P'?'rxjs/operators':kind==='C'?'rxjs':'rxjs/'+({fromFetch:'fetch',ajax:'ajax',webSocket:'webSocket'}[e.export]))
      assert.ok(require(e.entrypoint)[e.export],e.id)
      for(const k of ['params','intent','state','edge','trace'])assert.ok(typeof e[k]==='string' && e[k].trim(),e.id+' '+k)
      assert.ok(e.rules.length && e.sources.length)
      for(const row of e.rules)assert.ok(row.length===2 && row.every(s=>typeof s==='string'&&s.trim()),e.id)
      for(const file of e.sources)assert.ok(fs.existsSync(path.join(sourceRoot,file)),file)
      const modulePath=e.entrypoint==='rxjs'?'src/index.ts':'src/'+e.entrypoint.split('/')[1]+'/index.ts'
      const statement=read(path.join(sourceRoot,modulePath)).split('\n')
        .find(s=>s.startsWith('export { ') && s.split(' } from')[0].slice(9).split(', ').some(x=>x.split(' as ').at(-1)===e.export))
      assert.ok(statement && statement.includes(e.sources[0].slice(4,-3)+"'"),e.id+' '+statement)
    }
  }
}
async function verify(){
  const checks=[]
  for(const suite of ['selection','branches','control','lifetime','sources','transport','boundaries','derivations']){
    const file='tests/'+suite+'.cjs'
    require(path.join(root,file))((name,label,run)=>{
      const id=normalize(name)
      assert.ok(byId.has(id),id)
      checks.push({id,label,run,file})
    })
  }
  for(const {id,label,run,file} of checks){
    try { await run() }
    catch(error){throw new Error(id+' — '+label,{cause:error})}
    stats[id].checks.push({label,file})
  }
  const modelCounts=[]
  for(const suite of ['selection','branches','control','lifetime']){
    const file='tests/'+suite+'-model.cjs'
    const counts=require(path.join(root,file))()
    for(const [name,n] of Object.entries(counts)){
      const id=normalize(name)
      assert.ok(Number.isInteger(n) && n>0 && byId.has(id) && !stats[id].model,id)
      Object.assign(stats[id],{model:file,comparisons:n})
    }
    modelCounts.push({file,names:Object.keys(counts).length,runs:total(Object.values(counts))})
  }
  for(const e of entries){
    assert.ok(stats[e.id].checks.length,e.id+' has no focused test')
    if(e.id.startsWith('P:'))assert.ok(stats[e.id].comparisons,e.id+' has no comparison')
  }
  const comparisons=total(modelCounts.map(m=>m.runs))
  const counts={families:families.length,pipeable:group('P').length,creation:group('C').length,
    transport:group('X').length,identities:entries.length,localRows:rules,focusedChecks:checks.length,
    comparedNames:modelCounts.reduce((n,m)=>n+m.names,0),comparisons}
  console.log(JSON.stringify(counts))
  record('docs/evidence.json',JSON.stringify({version,revision,counts,modelCounts,results:stats},null,2))
  return {counts,modelCounts}
}

function renderFamily(f,i){
  const nav=['[Index](../CATALOGUE.md)','[Execution contract](../docs/CONTRACT.md)','[Structured rules](../specs/'+f.id+'.json)']
  if(i)nav.push('[← '+families[i-1].id+']('+families[i-1].id+'.md)')
  if(i<families.length-1)nav.push('['+families[i+1].id+' →]('+families[i+1].id+'.md)')
  const lines=['# '+f.id+' · '+f.title,'',nav.join(' · '),'','**Behavior.** '+safe(f.law),'','**Time and ownership.** '+safe(f.lifetime),'',
    f.entries.map(e=>'['+e.id+'](#'+slug(e)+')').join(' · '),'',
    'Each row extends the [shared rules](../docs/CONTRACT.md#default-rules). Read the actions from left to right. A missing source terminal rule inherits completion or error propagation. Cancellation closes owned work silently unless ownership is explicitly retained.']
  for(const e of f.entries){
    const data=stats[e.id]
    const sources=e.sources.map(s=>'['+s.split('/').at(-1)+'](https://github.com/ReactiveX/rxjs/blob/'+revision+'/'+s+')')
    if(e.id.startsWith('P:'))sources.push('[Formal Way inspection](https://github.com/hansschenker/rxjs-formal-way/blob/'+formal+'/operators/'+e.export+'-index.md)')
    const signature=e.params==='constant'?e.export:e.export+'('+(e.params==='none'?'':e.params)+')'
    lines.push('', '## '+e.id.replace(':','-'),'',safe(e.intent),'',
      quote(e.entrypoint)+' · '+quote(signature),'','**Initial state.** '+safe(e.state),'',
      '| Event and guard | State changes and ordered actions |','|---|---|',
      ...e.rules.map(([guard,step])=>'| '+safe(guard)+' | '+safe(step)+' |'),'',
      '**Boundary.** '+safe(e.edge),'','**Trace.** '+safe(e.trace),'',
      '**Verification**','',...data.checks.map(c=>'- ['+safe(c.label)+'](../'+c.file+')'))
    if(data.model)lines.push('- ['+data.comparisons+' bounded trace comparisons](../'+data.model+')')
    lines.push('',sources.join(' · '))
  }
  record('families/'+f.id+'.md',lines.join('\n'))
}
function renderIndex({counts:c,modelCounts}){
  const lines=['# Operator catalogue · RxJS 7.8.2','',
    '[Overview](README.md) · [Contract](docs/CONTRACT.md) · [Derivation](docs/DERIVATION.md) · [Verification](docs/VERIFICATION.md)','',
    'Use the family table to compare rules or jump by name to the [pipeable exports](#pipeable-exports), [creation and connection entries](#creation-and-connection-entries) or [transport APIs](#transport-apis).','',
    '| Study family | Specifications |','|---|---|']
  for(const f of families)lines.push('| ['+f.id+' · '+f.title+'](families/'+f.id+'.md) | '+
    f.entries.map(e=>'['+e.id+']('+link(e)+')').join(' · ')+' |')
  for(const [kind,title] of [['P','Pipeable exports'],['C','Creation and connection entries'],['X','Transport APIs']]){
    lines.push('','## '+title,'','| Export | Family | Behavioral intent | Checks | Comparisons |','|---|---|---|---:|---:|')
    for(const e of group(kind).sort((a,b)=>a.export.toLowerCase()<b.export.toLowerCase()?-1:1)){
      const d=stats[e.id]
      lines.push('| ['+e.export+']('+link(e)+') | '+familyOf(e).id+' | '+safe(e.intent)+' | '+d.checks.length+' | '+(d.comparisons||'—')+' |')
    }
  }
  record('CATALOGUE.md',lines.join('\n'))
  record('docs/RESULTS.md',[
    '# Verification results · RxJS '+version,'',
    '[Method and limits](VERIFICATION.md) · [Per-identity evidence](evidence.json) · [Catalogue](../CATALOGUE.md)','',
    'The suite passed '+c.focusedChecks+' focused checks across '+c.identities+' identities and '+c.comparisons+' bounded comparisons across '+c.comparedNames+' pipeable export names. Each comparison uses an independent expected trace with a specific configuration.','',
    '| Executable model and driver | Names | Comparisons |','|---|---:|---:|',
    ...modelCounts.map(m=>'| ['+m.file+'](../'+m.file+') | '+m.names+' | '+m.runs+' |'),'',
    'The source inventory contains '+c.pipeable+' operator exports, '+c.creation+' creation and connection entries and '+c.transport+' transport APIs. There are '+c.localRows+' local rule rows in '+c.families+' study families. A row may represent a helper, several guarded cases or a reduction. Counts of rows measure document structure only.'
  ].join('\n'))
}
function links(){
  for(const name of ['README.md','docs/CONTRACT.md','docs/DERIVATION.md','docs/VERIFICATION.md',...generated.keys()]){
    if(!name.endsWith('.md')) continue
    for(const [,dest] of read(name).matchAll(/\]\(([^)]+)\)/g)){
      if(dest.startsWith('https://'))continue
      const [relative,anchor]=dest.split('#')
      const target=relative?path.join(path.dirname(name),relative):name
      assert.ok(fs.existsSync(target),name+' → '+dest)
      if(anchor)assert.ok(read(target).split('\n').some(l=>l.startsWith('#') && l.replace(/^#+ /,'').replaceAll(' ','-').toLowerCase()===anchor),name+' → '+dest)
    }
  }
}
async function main(){
  validate()
  const results=await verify()
  families.forEach(renderFamily)
  renderIndex(results)
  for(const [file,content] of generated){
    if(process.argv.includes('--write'))fs.writeFileSync(file,content)
    else assert.ok(read(file).replaceAll('\r\n','\n')===content,'Stale generated file '+file+' — run npm run generate')
  }
  links()
  console.log('Pinned exports, source paths, checks, model comparisons, generated views and local links passed.')
}
main().catch(error=>{console.error(error);process.exitCode=1})
