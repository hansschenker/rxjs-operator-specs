# Operator catalogue · RxJS 7.8.2

[Overview](README.md) · [Contract](docs/CONTRACT.md) · [Derivation](docs/DERIVATION.md) · [Verification](docs/VERIFICATION.md)

Use the family table to compare rules or jump by name to the [pipeable exports](#pipeable-exports), [creation and connection entries](#creation-and-connection-entries) or [transport APIs](#transport-apis).

| Study family | Specifications |
|---|---|
| [F01 · Taking and dropping prefixes](families/F01.md) | [P:takeWhile](families/F01.md#p-takewhile) · [P:skipWhile](families/F01.md#p-skipwhile) · [P:take](families/F01.md#p-take) · [P:skip](families/F01.md#p-skip) |
| [F02 · Mapping and per-value selection](families/F02.md) | [P:map](families/F02.md#p-map) · [P:filter](families/F02.md#p-filter) · [P:ignoreElements](families/F02.md#p-ignoreelements) · [P:mapTo](families/F02.md#p-mapto) · [P:pluck](families/F02.md#p-pluck) |
| [F03 · Distinctness and adjacent-value memory](families/F03.md) | [P:distinctUntilChanged](families/F03.md#p-distinctuntilchanged) · [P:distinctUntilKeyChanged](families/F03.md#p-distinctuntilkeychanged) · [P:distinct](families/F03.md#p-distinct) · [P:pairwise](families/F03.md#p-pairwise) |
| [F04 · Search and cardinality constraints](families/F04.md) | [P:first](families/F04.md#p-first) · [P:last](families/F04.md#p-last) · [P:elementAt](families/F04.md#p-elementat) · [P:find](families/F04.md#p-find) · [P:findIndex](families/F04.md#p-findindex) · [P:single](families/F04.md#p-single) |
| [F05 · Folding and aggregation](families/F05.md) | [P:scan](families/F05.md#p-scan) · [P:reduce](families/F05.md#p-reduce) · [P:count](families/F05.md#p-count) · [P:min](families/F05.md#p-min) · [P:max](families/F05.md#p-max) · [P:toArray](families/F05.md#p-toarray) |
| [F06 · Boolean queries and empty-input policies](families/F06.md) | [P:every](families/F06.md#p-every) · [P:isEmpty](families/F06.md#p-isempty) · [P:defaultIfEmpty](families/F06.md#p-defaultifempty) · [P:throwIfEmpty](families/F06.md#p-throwifempty) |
| [F07 · Sequence boundaries and retained tails](families/F07.md) | [P:takeLast](families/F07.md#p-takelast) · [P:skipLast](families/F07.md#p-skiplast) · [P:startWith](families/F07.md#p-startwith) · [P:endWith](families/F07.md#p-endwith) |
| [F08 · Finite and terminal source creation](families/F08.md) | [C:of](families/F08.md#c-of) · [C:range](families/F08.md#c-range) · [C:EMPTY](families/F08.md#c-empty) · [C:NEVER](families/F08.md#c-never) · [C:throwError](families/F08.md#c-throwerror) · [C:pairs](families/F08.md#c-pairs) · [C:empty](families/F08.md#c-empty) · [C:never](families/F08.md#c-never) |
| [F09 · Input adaptation and scheduled conversion](families/F09.md) | [C:from](families/F09.md#c-from) · [C:scheduled](families/F09.md#c-scheduled) |
| [F10 · Deferred selection and callback adaptation](families/F10.md) | [C:defer](families/F10.md#c-defer) · [C:iif](families/F10.md#c-iif) · [C:bindCallback](families/F10.md#c-bindcallback) · [C:bindNodeCallback](families/F10.md#c-bindnodecallback) |
| [F11 · External-event source adaptation](families/F11.md) | [C:fromEvent](families/F11.md#c-fromevent) · [C:fromEventPattern](families/F11.md#c-fromeventpattern) |
| [F12 · Clock sources, scheduling and temporal metadata](families/F12.md) | [C:timer](families/F12.md#c-timer) · [C:interval](families/F12.md#c-interval) · [C:animationFrames](families/F12.md#c-animationframes) · [P:observeOn](families/F12.md#p-observeon) · [P:subscribeOn](families/F12.md#p-subscribeon) · [P:timestamp](families/F12.md#p-timestamp) · [P:timeInterval](families/F12.md#p-timeinterval) |
| [F13 · Notifier-controlled participation](families/F13.md) | [P:takeUntil](families/F13.md#p-takeuntil) · [P:skipUntil](families/F13.md#p-skipuntil) |
| [F14 · Silence and lockout selection](families/F14.md) | [P:debounce](families/F14.md#p-debounce) · [P:debounceTime](families/F14.md#p-debouncetime) · [P:throttle](families/F14.md#p-throttle) · [P:throttleTime](families/F14.md#p-throttletime) |
| [F15 · Window-end selection and sampling](families/F15.md) | [P:audit](families/F15.md#p-audit) · [P:auditTime](families/F15.md#p-audittime) · [P:sample](families/F15.md#p-sample) · [P:sampleTime](families/F15.md#p-sampletime) |
| [F16 · Delivery delays and deadlines](families/F16.md) | [P:delay](families/F16.md#p-delay) · [P:delayWhen](families/F16.md#p-delaywhen) · [P:timeout](families/F16.md#p-timeout) · [P:timeoutWith](families/F16.md#p-timeoutwith) |
| [F17 · Buffered batches](families/F17.md) | [P:bufferCount](families/F17.md#p-buffercount) · [P:buffer](families/F17.md#p-buffer) · [P:bufferTime](families/F17.md#p-buffertime) · [P:bufferToggle](families/F17.md#p-buffertoggle) · [P:bufferWhen](families/F17.md#p-bufferwhen) |
| [F18 · Streaming windows](families/F18.md) | [P:windowCount](families/F18.md#p-windowcount) · [P:window](families/F18.md#p-window) · [P:windowTime](families/F18.md#p-windowtime) · [P:windowToggle](families/F18.md#p-windowtoggle) · [P:windowWhen](families/F18.md#p-windowwhen) |
| [F19 · Multi-source value joins](families/F19.md) | [C:combineLatest](families/F19.md#c-combinelatest) · [P:combineLatestWith](families/F19.md#p-combinelatestwith) · [P:combineLatest](families/F19.md#p-combinelatest) · [C:zip](families/F19.md#c-zip) · [P:zipWith](families/F19.md#p-zipwith) · [P:zip](families/F19.md#p-zip) · [C:forkJoin](families/F19.md#c-forkjoin) · [P:withLatestFrom](families/F19.md#p-withlatestfrom) · [P:sequenceEqual](families/F19.md#p-sequenceequal) |
| [F20 · Stream assembly and competition](families/F20.md) | [C:concat](families/F20.md#c-concat) · [P:concatWith](families/F20.md#p-concatwith) · [P:concat](families/F20.md#p-concat) · [C:merge](families/F20.md#c-merge) · [P:mergeWith](families/F20.md#p-mergewith) · [P:merge](families/F20.md#p-merge) · [C:race](families/F20.md#c-race) · [P:raceWith](families/F20.md#p-racewith) · [P:race](families/F20.md#p-race) |
| [F21 · Inner-stream admission policies](families/F21.md) | [P:mergeAll](families/F21.md#p-mergeall) · [P:concatAll](families/F21.md#p-concatall) · [P:switchAll](families/F21.md#p-switchall) · [P:exhaustAll](families/F21.md#p-exhaustall) · [P:exhaust](families/F21.md#p-exhaust) |
| [F22 · Projected inner-stream admission](families/F22.md) | [P:mergeMap](families/F22.md#p-mergemap) · [P:concatMap](families/F22.md#p-concatmap) · [P:switchMap](families/F22.md#p-switchmap) · [P:exhaustMap](families/F22.md#p-exhaustmap) · [P:flatMap](families/F22.md#p-flatmap) · [P:mergeMapTo](families/F22.md#p-mergemapto) · [P:concatMapTo](families/F22.md#p-concatmapto) · [P:switchMapTo](families/F22.md#p-switchmapto) |
| [F23 · Higher-order value joins](families/F23.md) | [P:combineLatestAll](families/F23.md#p-combinelatestall) · [P:zipAll](families/F23.md#p-zipall) · [P:combineAll](families/F23.md#p-combineall) |
| [F24 · Generation, recursion and higher-order accumulation](families/F24.md) | [C:generate](families/F24.md#c-generate) · [P:expand](families/F24.md#p-expand) · [P:mergeScan](families/F24.md#p-mergescan) · [P:switchScan](families/F24.md#p-switchscan) |
| [F25 · Keyed groups and predicate splitting](families/F25.md) | [P:groupBy](families/F25.md#p-groupby) · [C:partition](families/F25.md#c-partition) · [P:partition](families/F25.md#p-partition) |
| [F26 · Error recovery and error-driven resubscription](families/F26.md) | [P:catchError](families/F26.md#p-catcherror) · [P:retry](families/F26.md#p-retry) · [P:retryWhen](families/F26.md#p-retrywhen) · [C:onErrorResumeNext](families/F26.md#c-onerrorresumenext) · [P:onErrorResumeNextWith](families/F26.md#p-onerrorresumenextwith) |
| [F27 · Completion-driven resubscription](families/F27.md) | [P:repeat](families/F27.md#p-repeat) · [P:repeatWhen](families/F27.md#p-repeatwhen) |
| [F28 · Notifications as stream values](families/F28.md) | [P:materialize](families/F28.md#p-materialize) · [P:dematerialize](families/F28.md#p-dematerialize) |
| [F29 · Lifecycle observation and resource scoping](families/F29.md) | [P:finalize](families/F29.md#p-finalize) · [P:tap](families/F29.md#p-tap) · [C:using](families/F29.md#c-using) |
| [F30 · Connection ownership and multicast primitives](families/F30.md) | [P:connect](families/F30.md#p-connect) · [C:connectable](families/F30.md#c-connectable) · [P:multicast](families/F30.md#p-multicast) · [P:refCount](families/F30.md#p-refcount) |
| [F31 · Sharing and reset policies](families/F31.md) | [P:share](families/F31.md#p-share) |
| [F32 · Replay and publication policies](families/F32.md) | [P:shareReplay](families/F32.md#p-sharereplay) · [P:publish](families/F32.md#p-publish) · [P:publishBehavior](families/F32.md#p-publishbehavior) · [P:publishLast](families/F32.md#p-publishlast) · [P:publishReplay](families/F32.md#p-publishreplay) |
| [F33 · HTTP transport sources](families/F33.md) | [X:fromFetch](families/F33.md#x-fromfetch) · [X:ajax](families/F33.md#x-ajax) |
| [F34 · WebSocket channels](families/F34.md) | [X:webSocket](families/F34.md#x-websocket) |

## Pipeable exports

| Export | Family | Behavioral intent | Checks | Comparisons |
|---|---|---|---:|---:|
| [audit](families/F15.md#p-audit) | F15 | Use the first arrival to open a duration. Deliver the latest arrival on its first signal. | 2 | 768 |
| [auditTime](families/F15.md#p-audittime) | F15 | Deliver the last value of a fixed interval anchored to its first arrival. | 3 | 768 |
| [buffer](families/F17.md#p-buffer) | F17 | Collect values into one array until the next boundary signal. | 2 | 768 |
| [bufferCount](families/F17.md#p-buffercount) | F17 | Start a batch every k source arrivals. Release each once it holds n values. | 1 | 768 |
| [bufferTime](families/F17.md#p-buffertime) | F17 | Collect batches bounded by elapsed time or capacity, optionally with periodic starts. | 2 | 768 |
| [bufferToggle](families/F17.md#p-buffertoggle) | F17 | Let each opening start an independent batch with its own closing signal. | 2 | 768 |
| [bufferWhen](families/F17.md#p-bufferwhen) | F17 | Collect contiguous batches and generate a fresh closing input for each one. | 1 | 768 |
| [catchError](families/F26.md#p-catcherror) | F26 | Choose a replacement when the source fails. | 2 | 93 |
| [combineAll](families/F23.md#p-combineall) | F23 | Collect the Branches first, then combine their latest values. | 2 | 248 |
| [combineLatest](families/F19.md#p-combinelatest) | F19 | After all inputs have spoken, emit their latest values whenever any input changes. | 2 | 248 |
| [combineLatestAll](families/F23.md#p-combinelatestall) | F23 | Wait for the list of Branches to be complete, then combine the latest values of that fixed list. | 2 | 248 |
| [combineLatestWith](families/F19.md#p-combinelatestwith) | F19 | Recompute a snapshot on every input after each has supplied its first value. | 2 | 248 |
| [concat](families/F20.md#p-concat) | F20 | Wait for each input to complete before connecting the next one. | 2 | 248 |
| [concatAll](families/F21.md#p-concatall) | F21 | Connect to incoming ObservableInputs one at a time in arrival order. | 1 | 1050 |
| [concatMap](families/F22.md#p-concatmap) | F22 | Queue competing work. Assign the next Branch only after the current one completes. | 5 | 1050 |
| [concatMapTo](families/F22.md#p-concatmapto) | F22 | Connect to the same input again each time the previous turn finishes and work is waiting. | 1 | 80 |
| [concatWith](families/F20.md#p-concatwith) | F20 | Wait for each input to complete before connecting the next one. | 1 | 248 |
| [connect](families/F30.md#p-connect) | F30 | Attach the selected consumers before starting one source execution for this result subscription. | 2 | 93 |
| [count](families/F05.md#p-count) | F05 | Report how many arrivals satisfy the optional condition. | 1 | 363 |
| [debounce](families/F14.md#p-debounce) | F14 | Replace the pending value and its release signal on every arrival. | 2 | 768 |
| [debounceTime](families/F14.md#p-debouncetime) | F14 | Forward the latest value after a quiet interval or on successful completion. | 4 | 768 |
| [defaultIfEmpty](families/F06.md#p-defaultifempty) | F06 | Supply one fallback only when the source completes without a value. | 1 | 363 |
| [delay](families/F16.md#p-delay) | F16 | Give each value a timer. Let an error overtake delayed values. | 3 | 768 |
| [delayWhen](families/F16.md#p-delaywhen) | F16 | Allow overlapping releases, one per value. An optional gate controls source activation. | 2 | 768 |
| [dematerialize](families/F28.md#p-dematerialize) | F28 | Interpret a notification carried as a value. | 1 | 363 |
| [distinct](families/F03.md#p-distinct) | F03 | Emit the first occurrence of each key since the last reset. | 1 | 4665 |
| [distinctUntilChanged](families/F03.md#p-distinctuntilchanged) | F03 | Emit when the new key differs from the last accepted key. | 1 | 363 |
| [distinctUntilKeyChanged](families/F03.md#p-distinctuntilkeychanged) | F03 | Compare one property on the last accepted object and the new object. | 1 | 363 |
| [elementAt](families/F04.md#p-elementat) | F04 | Stop at one zero-based position. | 1 | 1089 |
| [endWith](families/F07.md#p-endwith) | F07 | Append a finite sequence of literal values only after normal source completion. | 2 | 12 |
| [every](families/F06.md#p-every) | F06 | Check whether all values satisfy a condition. | 1 | 363 |
| [exhaust](families/F21.md#p-exhaust) | F21 | Accept only the first competing Branch during each busy interval. | 1 | 1050 |
| [exhaustAll](families/F21.md#p-exhaustall) | F21 | Connect to an incoming ObservableInput only while idle. | 1 | 1050 |
| [exhaustMap](families/F22.md#p-exhaustmap) | F22 | Ignore competing source values while the current Branch runs. | 4 | 1050 |
| [expand](families/F24.md#p-expand) | F24 | Emit each admitted value and recursively offer its projected results to the same admission rule. | 4 | 62 |
| [filter](families/F02.md#p-filter) | F02 | Pass only the arrivals that satisfy a condition. | 1 | 363 |
| [finalize](families/F29.md#p-finalize) | F29 | Run cleanup once when the connection closes, however it closes. | 1 | 363 |
| [find](families/F04.md#p-find) | F04 | Stop at a match and supply undefined if none is found. | 1 | 363 |
| [findIndex](families/F04.md#p-findindex) | F04 | Stop at a match and report its zero-based position. | 1 | 363 |
| [first](families/F04.md#p-first) | F04 | Stop as soon as the first match arrives. | 1 | 363 |
| [flatMap](families/F22.md#p-flatmap) | F22 | Use the same overlapping policy as mergeMap. | 3 | 1050 |
| [groupBy](families/F25.md#p-groupby) | F25 | Publish a live stream for each key, then route values into that stream. | 3 | 93 |
| [ignoreElements](families/F02.md#p-ignoreelements) | F02 | Wait for the outcome and discard every value. | 1 | 363 |
| [isEmpty](families/F06.md#p-isempty) | F06 | Decide whether the source completes with zero values. | 1 | 363 |
| [last](families/F04.md#p-last) | F04 | Return the final match once no further match is possible. | 1 | 363 |
| [map](families/F02.md#p-map) | F02 | Transform each value as it arrives. | 2 | 363 |
| [mapTo](families/F02.md#p-mapto) | F02 | Replace every arrival with the same value. | 1 | 363 |
| [materialize](families/F28.md#p-materialize) | F28 | Turn each notification into a value that describes it. | 1 | 363 |
| [max](families/F05.md#p-max) | F05 | Retain the greatest candidate and emit it on completion. | 1 | 363 |
| [merge](families/F20.md#p-merge) | F20 | Forward values in delivery order from the inputs that are currently connected. | 3 | 248 |
| [mergeAll](families/F21.md#p-mergeall) | F21 | Allow incoming ObservableInputs to overlap up to k active subscriptions. | 1 | 2100 |
| [mergeMap](families/F22.md#p-mergemap) | F22 | Allow overlap up to k active Branches. Queue excess source values in arrival order. | 6 | 2100 |
| [mergeMapTo](families/F22.md#p-mergemapto) | F22 | Open the same input P once per admitted source value, allowing overlap. | 1 | 80 |
| [mergeScan](families/F24.md#p-mergescan) | F24 | Remember each Branch result as the state used for subsequent admissions. | 1 | 2100 |
| [mergeWith](families/F20.md#p-mergewith) | F20 | Forward values in delivery order from the inputs that are currently connected. | 1 | 248 |
| [min](families/F05.md#p-min) | F05 | Retain the least candidate and emit it on completion. | 1 | 363 |
| [multicast](families/F30.md#p-multicast) | F30 | Expose a manually connectable source, or share it inside a selector. | 1 | 387 |
| [observeOn](families/F12.md#p-observeon) | F12 | Schedule delivery of each notification, including both terminal kinds. | 2 | 768 |
| [onErrorResumeNext](families/F26.md#p-onerrorresumenextwith) | F26 | Continue with the next input after either kind of terminal signal. | 2 | 93 |
| [pairwise](families/F03.md#p-pairwise) | F03 | Compare neighbors by emitting each adjacent pair. | 1 | 363 |
| [partition](families/F25.md#p-partition) | F25 | Expose one output for matches and another for nonmatches. | 1 | 726 |
| [pluck](families/F02.md#p-pluck) | F02 | Read one nested property path per arrival. | 1 | 363 |
| [publish](families/F32.md#p-publish) | F32 | Publish live values to listeners on one connection. | 1 | 387 |
| [publishBehavior](families/F32.md#p-publishbehavior) | F32 | Give each live listener the current value immediately. | 1 | 387 |
| [publishLast](families/F32.md#p-publishlast) | F32 | Publish only the final value of a successfully completed run. | 1 | 387 |
| [publishReplay](families/F32.md#p-publishreplay) | F32 | Reuse a replay buffer across connections. | 1 | 387 |
| [race](families/F20.md#p-race) | F20 | Let the first notification decide which input controls the output. | 2 | 248 |
| [raceWith](families/F20.md#p-racewith) | F20 | Let the first notification decide which input controls the output. | 2 | 248 |
| [reduce](families/F05.md#p-reduce) | F05 | Compute one final state when the source completes. | 1 | 726 |
| [refCount](families/F30.md#p-refcount) | F30 | Connect a legacy ConnectableObservable on demand and release its connection when its last client leaves. | 1 | 387 |
| [repeat](families/F27.md#p-repeat) | F27 | Start again after successful completion until the requested total is reached. | 1 | 279 |
| [repeatWhen](families/F27.md#p-repeatwhen) | F27 | Feed completions into a controller that can reopen the source. | 1 | 279 |
| [retry](families/F26.md#p-retry) | F26 | After failure, make a fresh attempt within an error budget. | 3 | 279 |
| [retryWhen](families/F26.md#p-retrywhen) | F26 | Let a single control stream decide when to retry failed attempts. | 2 | 279 |
| [sample](families/F15.md#p-sample) | F15 | On each control signal deliver at most one fresh source value. | 1 | 768 |
| [sampleTime](families/F15.md#p-sampletime) | F15 | Deliver the latest fresh arrival at periodic ticks. | 2 | 768 |
| [scan](families/F05.md#p-scan) | F05 | Emit the updated state on each arrival. | 1 | 726 |
| [sequenceEqual](families/F19.md#p-sequenceequal) | F19 | Compare values by position, accounting for different arrival times. | 2 | 248 |
| [share](families/F31.md#p-share) | F31 | Share one connection among current listeners and decide when to forget it. | 3 | 387 |
| [shareReplay](families/F32.md#p-sharereplay) | F32 | Share a run and replay recent values to late listeners. | 3 | 387 |
| [single](families/F04.md#p-single) | F04 | Require exactly one match across the whole source. | 1 | 363 |
| [skip](families/F01.md#p-skip) | F01 | Discard the first count arrivals. | 1 | 1089 |
| [skipLast](families/F07.md#p-skiplast) | F07 | Delay values until enough successors exclude them from the final suffix. | 1 | 1089 |
| [skipUntil](families/F13.md#p-skipuntil) | F13 | Admit values after a separate source sends its first signal. | 2 | 4665 |
| [skipWhile](families/F01.md#p-skipwhile) | F01 | Discard one prefix while the predicate holds. | 1 | 363 |
| [startWith](families/F07.md#p-startwith) | F07 | Prepend a finite sequence of literal values before connecting to the source. | 2 | 12 |
| [subscribeOn](families/F12.md#p-subscribeon) | F12 | Schedule the act of connecting to the source. | 2 | 768 |
| [switchAll](families/F21.md#p-switchall) | F21 | Keep the newest incoming ObservableInput connected. | 1 | 1050 |
| [switchMap](families/F22.md#p-switchmap) | F22 | Keep only the latest Branch. Cancel its predecessor before evaluating the new projection. | 5 | 1050 |
| [switchMapTo](families/F22.md#p-switchmapto) | F22 | Restart a subscription to P on every source value. | 1 | 80 |
| [switchScan](families/F24.md#p-switchscan) | F24 | Replace ongoing work and feed its last delivered state to the next projection. | 2 | 1050 |
| [take](families/F01.md#p-take) | F01 | Forward at most a fixed number of arrivals and finish as soon as the bound is reached. | 1 | 1089 |
| [takeLast](families/F07.md#p-takelast) | F07 | Retain and emit the last values in arrival order on completion. | 1 | 1089 |
| [takeUntil](families/F13.md#p-takeuntil) | F13 | Stop when a separate source sends its first signal. | 1 | 4665 |
| [takeWhile](families/F01.md#p-takewhile) | F01 | Take a prefix, optionally including the first value that violates the condition. | 1 | 726 |
| [tap](families/F29.md#p-tap) | F29 | Run side effects at specific points in the subscription and notification protocol. | 2 | 363 |
| [throttle](families/F14.md#p-throttle) | F14 | Control leading and trailing delivery with a duration selected from an input or released value. | 4 | 3072 |
| [throttleTime](families/F14.md#p-throttletime) | F14 | Choose leading, trailing or both edges of a timed lockout interval. | 2 | 3072 |
| [throwIfEmpty](families/F06.md#p-throwifempty) | F06 | Require at least one value by successful completion. | 1 | 363 |
| [timeInterval](families/F12.md#p-timeinterval) | F12 | Measure elapsed time since activation or the previous value. | 1 | 768 |
| [timeout](families/F16.md#p-timeout) | F16 | Enforce a deadline for the first arrival, each later gap, or both. On expiry fail or switch once. | 3 | 768 |
| [timeoutWith](families/F16.md#p-timeoutwith) | F16 | On expiry replace the source with the supplied fallback input. | 3 | 768 |
| [timestamp](families/F12.md#p-timestamp) | F12 | Attach the clock reading observed at each arrival. | 1 | 768 |
| [toArray](families/F05.md#p-toarray) | F05 | Collect all values into one array in arrival order. | 1 | 363 |
| [window](families/F18.md#p-window) | F18 | Publish a live, non-replaying stream immediately and replace it at each boundary. | 2 | 768 |
| [windowCount](families/F18.md#p-windowcount) | F18 | Publish a live window every k arrivals, completing each after n values. | 1 | 768 |
| [windowTime](families/F18.md#p-windowtime) | F18 | Publish live windows with a deadline and an optional capacity bound. | 2 | 768 |
| [windowToggle](families/F18.md#p-windowtoggle) | F18 | Publish a distinct live window per opening, each with its own closing control. | 4 | 768 |
| [windowWhen](families/F18.md#p-windowwhen) | F18 | Publish contiguous live windows. A signal or completion from the current closer starts the next window. | 1 | 768 |
| [withLatestFrom](families/F19.md#p-withlatestfrom) | F19 | Use source values as the sole trigger. Read the most recent value of each other input at that moment. | 1 | 248 |
| [zip](families/F19.md#p-zip) | F19 | Match inputs by position and release a tuple whenever every queue can contribute. | 2 | 248 |
| [zipAll](families/F23.md#p-zipall) | F23 | Collect the complete Branch list and then align Branch emissions by ordinal position. | 2 | 248 |
| [zipWith](families/F19.md#p-zipwith) | F19 | Pair the first value of each input, then the second of each, and so on. | 2 | 248 |

## Creation and connection entries

| Export | Family | Behavioral intent | Checks | Comparisons |
|---|---|---|---:|---:|
| [animationFrames](families/F12.md#c-animationframes) | F12 | Track animation frame timestamps and elapsed time per subscription. | 1 | — |
| [bindCallback](families/F10.md#c-bindcallback) | F10 | Adapt one callback invocation and share its result among listeners to that invocation. | 3 | — |
| [bindNodeCallback](families/F10.md#c-bindnodecallback) | F10 | Interpret the leading callback argument as a possible error. | 1 | — |
| [combineLatest](families/F19.md#c-combinelatest) | F19 | Combine the latest values whenever any participating source changes. | 2 | — |
| [concat](families/F20.md#c-concat) | F20 | Read each source to normal completion before opening the next. | 1 | — |
| [connectable](families/F30.md#c-connectable) | F30 | Let clients attach to a subject before an explicit connection starts the source. | 2 | — |
| [defer](families/F10.md#c-defer) | F10 | Choose or build a source afresh for every subscription. | 1 | — |
| [EMPTY](families/F08.md#c-empty) | F08 | Finish immediately without sending data. | 1 | — |
| [empty](families/F08.md#c-empty) | F08 | Finish without a value, optionally on a scheduler. | 1 | — |
| [forkJoin](families/F19.md#c-forkjoin) | F19 | Wait for all final values and emit exactly one complete collection if possible. | 2 | — |
| [from](families/F09.md#c-from) | F09 | Adapt an input according to its protocol. | 2 | — |
| [fromEvent](families/F11.md#c-fromevent) | F11 | Attach a listener per subscription to a live event producer. | 1 | — |
| [fromEventPattern](families/F11.md#c-fromeventpattern) | F11 | Adapt a custom registration and release protocol. | 1 | — |
| [generate](families/F24.md#c-generate) | F24 | Unfold local state into successive values. | 1 | — |
| [iif](families/F10.md#c-iif) | F10 | Select one input at connection time. | 1 | — |
| [interval](families/F12.md#c-interval) | F12 | Produce increasing tick numbers at regular scheduler intervals. | 1 | — |
| [merge](families/F20.md#c-merge) | F20 | Forward all values in observed arrival order with bounded or unbounded overlap. | 1 | — |
| [NEVER](families/F08.md#c-never) | F08 | Remain subscribed without sending a notification. | 1 | — |
| [never](families/F08.md#c-never) | F08 | Use the legacy factory for a forever silent source. | 1 | — |
| [of](families/F08.md#c-of) | F08 | Emit each argument as one package in order. | 1 | — |
| [onErrorResumeNext](families/F26.md#c-onerrorresumenext) | F26 | Concatenate inputs, continuing even when one fails. | 2 | — |
| [pairs](families/F08.md#c-pairs) | F08 | Visit own enumerable string-keyed entries. | 1 | — |
| [partition](families/F25.md#c-partition) | F25 | Return two independently subscribable views selected by a predicate and its negation. | 1 | — |
| [race](families/F20.md#c-race) | F20 | Let the first observed notification decide the outcome. | 2 | — |
| [range](families/F08.md#c-range) | F08 | Enumerate consecutive numbers. | 1 | — |
| [scheduled](families/F09.md#c-scheduled) | F09 | Let S control how an input is activated or stepped. | 2 | — |
| [throwError](families/F08.md#c-throwerror) | F08 | Fail at activation or on a scheduled turn. | 1 | — |
| [timer](families/F12.md#c-timer) | F12 | Produce one tick or a sequence of ticks starting at a chosen due time. | 1 | — |
| [using](families/F29.md#c-using) | F29 | Tie an acquired resource to the lifetime of a single subscription. | 2 | — |
| [zip](families/F19.md#c-zip) | F19 | Pair the j-th values of all inputs, regardless of arrival time. | 1 | — |

## Transport APIs

| Export | Family | Behavioral intent | Checks | Comparisons |
|---|---|---|---:|---:|
| [ajax](families/F33.md#x-ajax) | F33 | Run an XMLHttpRequest with optional progress notifications. | 2 | — |
| [fromFetch](families/F33.md#x-fromfetch) | F33 | Own a fetch request through response arrival or through the selected result. | 3 | — |
| [webSocket](families/F34.md#x-websocket) | F34 | Share a bidirectional socket, queue outgoing messages before open and distribute received values. | 2 | — |
