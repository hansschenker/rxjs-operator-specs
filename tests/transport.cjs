'use strict'
const assert = require('node:assert/strict')
const { animationFrames, Subject, of } = require('rxjs')
const { fromFetch } = require('rxjs/fetch')
const { ajax } = require('rxjs/ajax')
const { webSocket } = require('rxjs/webSocket')

// These checks run serially. Every boundary below is local and deterministic.
async function withGlobals(replacements, run) {
  const old = new Map()
  try {
    for (const [key,value] of Object.entries(replacements)) {
      old.set(key, Object.getOwnPropertyDescriptor(globalThis,key))
      Object.defineProperty(globalThis,key,{configurable:true,writable:true,value})
    }
    await run()
  } finally {
    for (const [key,descriptor] of old) {
      if (descriptor) Object.defineProperty(globalThis,key,descriptor)
      else delete globalThis[key]
    }
  }
}
function record(stream) {
  const events = []
  const subscription = stream.subscribe({
    next: x => events.push(['N',x]),
    error: e => events.push(['E',e]),
    complete: () => events.push(['C'])
  })
  return { events, subscription }
}
function xhrFake() {
  const events = {}
  return {
    readyState: 0, aborted: false, response: null, status: 0,
    open() { this.readyState = 1 },
    setRequestHeader() {},
    send() { this.sent = true },
    getAllResponseHeaders() { return '' },
    addEventListener(type, f) { events[type] = f },
    fire(type) { events[type]({type}) },
    finish(status, data) {
      this.status = status
      this.response = data
      this.readyState = 4
      this.fire('load')
    },
    abort() { this.aborted = true; this.fire('abort') }
  }
}
function socketFake() {
  const sockets = []
  function WebSocketCtor() {
    sockets.push(this)
    this.readyState = 0
    this.sent = []
    this.send = value => this.sent.push(value)
    this.close = () => { this.readyState = 2 }
    this.establish = () => { this.readyState = 1; this.onopen({}) }
    this.finish = wasClean => { this.readyState = 3; this.onclose({wasClean}) }
  }
  return { sockets, channel: webSocket({url:'wss://example.invalid/test', WebSocketCtor}) }
}
module.exports = check => {
  check('C:animationFrames','each subscription owns its clock origin and pending frame',async () => {
    let time = 10, id = 0
    const pending = new Map()
    const fire = (key, frameTime) => {
      const frame = pending.get(key)
      pending.delete(key)
      frame(frameTime)
    }
    await withGlobals({
      requestAnimationFrame: callback => { pending.set(++id, callback); return id },
      cancelAnimationFrame: key => pending.delete(key)
    }, () => {
      const frames = animationFrames({now: () => time})
      assert.equal(pending.size,0)
      const a = record(frames)
      time = 15
      const b = record(frames)
      time = 26
      fire(1,100)
      fire(2,100)
      assert.deepStrictEqual(a.events,[['N',{timestamp:26,elapsed:16}]])
      assert.deepStrictEqual(b.events,[['N',{timestamp:26,elapsed:11}]])
      assert.equal(pending.size,2)
      a.subscription.unsubscribe()
      assert.deepStrictEqual([...pending.keys()],[4])
      b.subscription.unsubscribe()
      assert.equal(pending.size,0)
    })
  })
  check('X:fromFetch','each subscription owns an abort signal until the response is delivered',async () => {
    const requests = []
    await withGlobals({
      fetch: (_,init) => new Promise(resolve => requests.push({signal:init.signal, resolve}))
    },async () => {
      const source = fromFetch('https://example.invalid')
      assert.equal(requests.length,0)
      const a = record(source), b = record(source)
      assert.equal(requests.length,2)
      a.subscription.unsubscribe()
      assert.equal(requests[0].signal.aborted,true)
      assert.equal(requests[1].signal.aborted,false)
      requests[0].resolve({status:200})
      requests[1].resolve({status:404})
      await Promise.resolve()
      assert.deepStrictEqual(a.events,[])
      assert.deepStrictEqual(b.events,[['N',{status:404}],['C']])
      assert.equal(requests[1].signal.aborted,false)
    })
  })
  check('X:fromFetch','an unfinished selector keeps the request abortable after headers',async () => {
    const signals = []
    await withGlobals({
      fetch: (_,init) => { signals.push(init.signal); return Promise.resolve({}) }
    },async () => {
      const body = new Subject()
      const a = record(fromFetch('https://example.invalid',{selector: () => body}))
      const b = record(fromFetch('https://example.invalid',{selector: () => of(3,4)}))
      await Promise.resolve()
      body.next(2)
      a.subscription.unsubscribe()
      assert.equal(body.observed,false)
      assert.deepStrictEqual(a.events,[['N',2]])
      assert.deepStrictEqual(b.events,[['N',3],['N',4],['C']])
      assert.deepStrictEqual(signals.map(x=>x.aborted),[true,false])
    })
  })
  check('X:fromFetch','request rejection fails the observer',async () => {
    await withGlobals({fetch: () => Promise.reject('offline')},async () => {
      const a = record(fromFetch('https://example.invalid'))
      await Promise.resolve()
      await Promise.resolve()
      assert.deepStrictEqual(a.events,[['E','offline']])
    })
  })
  check('X:ajax','normal load, optional download progress and silent subscriber cancellation',() => {
    const requests = []
    const source = ajax({url:'/test',includeDownloadProgress:true,createXHR: () => {
      const xhr = xhrFake()
      requests.push(xhr)
      return xhr
    }})
    assert.equal(requests.length,0)
    const a = record(source), b = record(source)
    assert.deepStrictEqual(requests.map(x=>x.sent),[true,true])
    a.subscription.unsubscribe()
    requests[1].fire('progress')
    requests[1].finish(200,{answer:42})
    assert.deepStrictEqual(requests.map(x=>x.aborted),[true,false])
    assert.deepStrictEqual(a.events,[])
    assert.deepStrictEqual(b.events.map(([kind,x])=>x?.type ?? kind),['download_progress','download_load','C'])
    assert.deepStrictEqual(b.events[1][1].response,{answer:42})
  })
  check('X:ajax','HTTP failure and timeout yield distinct error types',() => {
    for (const type of ['http','timeout']) {
      const xhr = xhrFake()
      const {events} = record(ajax({url:'/test',createXHR: () => xhr}))
      if (type === 'http') xhr.finish(400,'invalid')
      else xhr.fire('timeout')
      assert.equal(events.length,1)
      assert.equal(events[0][0],'E')
      assert.equal(events[0][1].name, type === 'http' ? 'AjaxError' : 'AjaxTimeoutError')
    }
  })
  check('X:webSocket','queue outbound values, multicast inbound values and close on final unsubscribe',() => {
    const {channel,sockets} = socketFake()
    channel.next({request:1})
    assert.equal(sockets.length,0)
    const a = record(channel), b = record(channel)
    assert.equal(sockets.length,1)
    const socket = sockets[0]
    assert.deepStrictEqual(socket.sent,[])
    socket.establish()
    channel.next(2)
    assert.deepStrictEqual(socket.sent,['{"request":1}','2'])
    socket.onmessage({data:'3'})
    a.subscription.unsubscribe()
    assert.equal(socket.readyState,1)
    socket.onmessage({data:'4'})
    b.subscription.unsubscribe()
    assert.equal(socket.readyState,2)
    assert.deepStrictEqual(a.events,[['N',3]])
    assert.deepStrictEqual(b.events,[['N',3],['N',4]])
    const c = record(channel)
    assert.equal(sockets.length,2)
    c.subscription.unsubscribe()
    assert.equal(sockets[1].readyState,2)
  })
  check('X:webSocket','clean socket closure completes and an unclean closure fails',() => {
    const {channel,sockets} = socketFake()
    const a = record(channel)
    sockets[0].establish()
    sockets[0].finish(true)
    assert.deepStrictEqual(a.events,[['C']])
    const b = record(channel)
    sockets[1].establish()
    sockets[1].finish(false)
    assert.deepStrictEqual(b.events,[['E',{wasClean:false}]])
  })
}
