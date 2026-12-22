'use strict'
// Exhaustive finite words. The oracle evaluates mathematical properties of
// the input prefix, with no RxJS calls. Each generated word is a fresh run.
// Observations include event index, payload, terminal kind/error name and
// source/control attachment after every action.
const assert = require('node:assert/strict')
const { Subject } = require('rxjs')
const op = require('rxjs/operators')

function* words(alphabet, limit, prefix = []) {
  for (const terminal of ['C','E','U']) yield [...prefix, terminal]
  if (prefix.length < limit) {
    for (const x of alphabet) yield* words(alphabet, limit, [...prefix,x])
  }
}

const boom = Object.assign(new Error('test'), {name:'InputError'})
const numeric = x => typeof x === 'number'
const nonzero = x => x !== 0
const sum = xs => xs.reduce((a,x) => a+x, 0)
const asTag = x => x < 0 ? {kind:'E',error:boom} : x === 0 ? {kind:'C'} : {kind:'N',value:x}
const decode = tag => tag.kind === 'N' ? ['N',tag.value] :
  tag.kind === 'E' ? ['E',tag.error.name] : ['C']

// The array before an early terminal is the only prefix eligible for output.
// For a completed word the aggregate oracle sees the entire accepted input.
function predict(configuration, word) {
  const {name, option, controlled} = configuration
  const log = [], xs = []
  let active = true, control = !!controlled, gate = false, start = 0
  for (const [t,event] of word.entries()) {
    const emit = x => log.push([t,'N',x])
    const stop = () => { active = false; control = false }
    const end = () => { log.push([t,'C']); stop() }
    const fail = e => { log.push([t,'E',e]); stop() }
    const answer = x => { emit(x); end() }
    if (active && numeric(event)) {
      const x = event, i = xs.length, previous = xs[i-1]
      xs.push(x)
      switch (name) {
        case 'map': emit(x+i); break
        case 'mapTo': emit(7); break
        case 'pluck': emit(x === 0 ? undefined : x); break
        case 'pairwise': if (i) emit([previous,x]); break
        case 'materialize': emit(['N',x]); break
        case 'dematerialize':
          if (x < 0) fail('InputError')
          else if (!x) end()
          else emit(x)
          break
        case 'filter': if (x !== 0) emit(x); break
        case 'partition': if ((x !== 0) === option) emit(x); break
        case 'distinct': if (xs.indexOf(x,start) === i) emit(x); break
        case 'distinctUntilChanged':
        case 'distinctUntilKeyChanged': if (x !== previous) emit(x); break
        case 'defaultIfEmpty':
        case 'throwIfEmpty':
        case 'tap':
        case 'finalize': emit(x); break
        case 'elementAt': if (i === option) answer(x); break
        case 'first':
        case 'find': if (x !== 0) answer(x); break
        case 'findIndex': if (x !== 0) answer(i); break
        case 'single': if (xs.filter(nonzero).length > 1) fail('SequenceError'); break
        case 'every': if (x === 0) answer(false); break
        case 'isEmpty': answer(false); break
        case 'skip': if (i >= option) emit(x); break
        case 'skipLast': if (i >= option) emit(xs[i-option]); break
        case 'skipUntil': if (gate) emit(x); break
        case 'takeUntil': emit(x); break
        case 'skipWhile': if (xs.includes(0)) emit(x); break
        case 'take': if (i+1 === option) answer(x); else emit(x); break
        case 'takeWhile':
          if (x !== 0) emit(x)
          else if (option) answer(x)
          else end()
          break
        case 'scan': emit((option || 0)+sum(xs)); break
        // Other operators produce no value on arrival.
      }
    } else if (active && event === 'C') {
      const matches = xs.filter(nonzero)
      switch (name) {
        case 'materialize': emit(['C']); break
        case 'defaultIfEmpty': if (!xs.length) emit(7); break
        case 'throwIfEmpty': if (!xs.length) fail('EmptyError'); break
        case 'elementAt': fail('ArgumentOutOfRangeError'); break
        case 'first': fail('EmptyError'); break
        case 'last': if (matches.length) emit(matches.at(-1)); else fail('EmptyError'); break
        case 'find': emit(undefined); break
        case 'findIndex': emit(-1); break
        case 'single':
          if (matches.length === 1) emit(matches[0])
          else fail(xs.length ? 'NotFoundError' : 'EmptyError')
          break
        case 'every':
        case 'isEmpty': emit(true); break
        case 'takeLast': xs.slice(-option).forEach(emit); break
        case 'reduce': if (xs.length || option !== undefined) emit((option || 0)+sum(xs)); break
        case 'count': emit(matches.length); break
        case 'max': if (xs.length) emit(Math.max(...xs)); break
        case 'min': if (xs.length) emit(Math.min(...xs)); break
        case 'toArray': emit(xs.slice()); break
      }
      if (active) end()
    } else if (active && event === 'E') {
      if (name === 'materialize') answer(['E','InputError'])
      else fail('InputError')
    } else if (active && event === 'U') {
      stop()
    } else if (control) {
      if (event === 'H.E') fail('InputError')
      if (event === 'H.C') control = false
      if (event === 'H.N') {
        if (name === 'skipUntil') { gate=true; control=false }
        if (name === 'takeUntil') end()
        if (name === 'distinct') start=xs.length
      }
    }
    if ((name === 'tap' || name === 'finalize') && !active) log.push([t,'cleanup'])
    log.push([t,'active',active,control])
  }
  return log
}

const identity = x => x
function run({create, encode=identity, read=identity}, word) {
  const source = new Subject(), control = new Subject(), log = []
  let t = -1
  const output = create(source,control,() => log.push([t,'cleanup']))
  const subscription = output.subscribe({
    next: x => log.push([t,'N',read(x)]),
    error: e => log.push([t,'E',e.name]),
    complete: () => log.push([t,'C'])
  })
  try {
    for (const event of word) {
      t++
      if (numeric(event)) source.next(encode(event))
      else if (event === 'C') source.complete()
      else if (event === 'E') source.error(boom)
      else if (event === 'U') subscription.unsubscribe()
      else if (event === 'H.N') control.next(false)
      else if (event === 'H.C') control.complete()
      else if (event === 'H.E') control.error(boom)
      log.push([t,'active',source.observed,control.observed])
      assert.equal(subscription.closed,!source.observed)
    }
    return log
  } finally {
    subscription.unsubscribe()
  }
}

module.exports = () => {
  const counts = {}
  const exercise = (name, create, extra = {}) => {
    const cfg = {name,create,...extra}
    const alphabet = cfg.controlled ? [-1,0,1,'H.N','H.C','H.E'] : [-1,0,1]
    for (const word of words(alphabet,4)) {
      const expected = predict(cfg,word)
      const observed = run(cfg,word)
      assert.deepEqual(observed,expected,JSON.stringify({name,option:cfg.option,word}))
      counts[name] = (counts[name] || 0)+1
    }
  }
  const unary = (name, args=[], extra={}) =>
    exercise(name, source => source.pipe(op[name](...args)),extra)
  for (const name of ['pairwise','ignoreElements','throwIfEmpty','isEmpty','max','min','toArray','distinctUntilChanged']) unary(name)
  unary('map',[(x,i)=>x+i])
  unary('mapTo',[7])
  unary('pluck',['k'],{encode:x=>x === 0 ? {} : {k:x}})
  unary('materialize',[],{read:decode})
  unary('dematerialize',[],{encode:asTag})
  unary('distinctUntilKeyChanged',['k'],{encode:x=>({k:x}),read:x=>x.k})
  unary('defaultIfEmpty',[7])
  for (const name of ['filter','find','findIndex','first','last','single','every','skipWhile','count']) unary(name,[nonzero])
  for (const option of [true,false]) {
    exercise('partition',source=>source.pipe(op.partition(nonzero))[option ? 0 : 1],{option})
    unary('takeWhile',[nonzero,option],{option})
  }
  for (const name of ['take','skip','takeLast','skipLast','elementAt']) {
    for (const option of [1,2,4]) unary(name,[option],{option})
  }
  const plus = (a,b) => a+b
  for (const name of ['scan','reduce']) {
    unary(name,[plus])
    unary(name,[plus,7],{option:7})
  }
  for (const name of ['skipUntil','takeUntil','distinct']) {
    exercise(name,(source,h)=>source.pipe(name==='distinct' ? op.distinct(undefined,h) : op[name](h)),{controlled:true})
  }
  exercise('tap',(source,_,cleanup)=>source.pipe(op.tap({finalize:cleanup})))
  exercise('finalize',(source,_,cleanup)=>source.pipe(op.finalize(cleanup)))
  return counts
}
