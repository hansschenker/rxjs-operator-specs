# Deriving behavior from the release

[Catalogue](../CATALOGUE.md) · [Formal contract](CONTRACT.md) · [Evidence](VERIFICATION.md)

## Start from an observable difference

Suppose a search for **A** is still active when **B** arrives. The screen can show both answers, wait for A before starting B, keep only the latest search, or ignore B while A is running. The observable difference starts **before either response arrives**. The connection trace already tells us which work was admitted.

Assume an on-demand A emits a single answer four time units after connection, then completes. B takes one unit. The source sends A at 0, B at 2 and completes at 2.5. Both inputs are valid, unshared and independently cancellable.

| Policy | On B at 2 | Connections | Result |
|---|---|---|---|
| [Allow overlap](../families/F22.md#p-mergemap) | Admit B | A from 0 to 4, B from 2 to 3 | b at 3, a at 4, complete at 4 |
| [Queue](../families/F22.md#p-concatmap) | Remember B without projecting it yet | A from 0 to 4, B from 4 to 5 | a at 4, b at 5, complete at 5 |
| [Only latest](../families/F22.md#p-switchmap) | Close A before projecting B | A from 0 to 2, B from 2 to 3 | b at 3, complete at 3 |
| [Ignore while busy](../families/F22.md#p-exhaustmap) | Drop B without calling its projection | A from 0 to 4 | a at 4, complete at 4 |

The input clocks and response durations are identical. The policies change admission, which changes when waiting work can start. Now replace B with a live non-replaying source whose only value occurs at 3. A queued subscription starting at 4 misses that value. A policy that preserves *descriptions* cannot promise to preserve their unobserved histories.

## How a source file becomes a rule

1. **Resolve the export.** Follow the 7.8.2 entry point through aliases, helpers and operator composition. Identify what is captured at construction and what is allocated for each subscriber.
2. **Identify distinct histories.** Ask which two input prefixes can lead to different future observations. Name sufficient memory to distinguish them. Include ownership of handles when output alone cannot distinguish the histories.
3. **Enumerate triggers.** Separate source and Branch values, control values, successful completion, failure, cancellation, scheduled work and manual lifecycle events.
4. **Derive guarded reactions.** Extract tests and ordered effects from the implementation. Preserve the position of calls that can synchronously produce notifications. Use the shared rules to account for ordinary propagation.
5. **Predict a trace and its boundary.** Choose competing arrivals, a missing value, an empty input, early termination, a late subscriber or a silent control to distinguish nearby rules.
6. **Compare.** Derive expected traces independently for bounded profiles. Run the actual release, observe the selected outputs and subscription facts, and investigate disagreement. Retain implementation-specific counterexamples even when an intuitive description would simplify them away.

## Worked derivation 1 · A finite prefix

For [take](../families/F01.md#p-take) with $n>0$ an integer, histories with different numbers of accepted inputs have different distances from completion. Their actual values are irrelevant to this decision.

The initial state is `live(0)`. Open states are `live(i)` for $0\leq i<n$. Terminal states distinguish successful completion, failure and cancellation. Use the common lifecycle actions from the contract.

| Current state | Input | Next state | Ordered actions |
|---|---|---|---|
| live(i), i + 1 < n | N(x) | live(i + 1) | emit(x) |
| live(i), i + 1 = n | N(x) | completed | emit(x), end, release source |
| live(i) | C | completed | end, release source |
| live(i) | E(e) | failed | fail(e), release source |
| live(i) | U | cancelled | release source |
| closed | any late input | unchanged | none |

For $n\leq0$ activation completes without opening the source. The table describes uninterrupted reactions. If the final emission itself causes cancellation, no subsequent completion can be delivered to that client.

**Model proof.** Initially zero values have passed. Each nonterminal next increments the count exactly once. The transition accepting value n closes the destination, and closed states cannot deliver again. Therefore no trace from this machine contains more than n values. On uninterrupted successful input of length m the count is $\min(m,n)$. This is a proof about the displayed machine. The implementation correspondence has separate [runtime evidence](../tests/selection-model.cjs).

## Worked derivation 2 · Why completion needs state

In [switchMap](../families/F22.md#p-switchmap) a source completion forbids later source admissions while leaving the current Branch eligible to deliver. The same Branch completion therefore has two meanings. With an open source it returns to idle. With a completed source it closes the result. A single busy bit cannot distinguish those cases.

Let $D$ record whether the source has completed. Let $b$ be the current Branch identity or $\bot$, and $i$ the next projection index. Start with $(0,\bot,0)$. For the ordinary projection overload with a total projection, a new open-source input has the following reaction, where $b'$ is fresh.

$$
\delta((0,b,i),N(x)) =
\big((0,b',i+1), \operatorname{cancelIfPresent}(b)
\cdot \operatorname{project}(x,i)
\cdot \operatorname{open}(b')\big).
$$

The point of the action word is its order. The new handle is installed before a synchronous Branch can deliver. Use the execution contract to split the word at an external call or a thrown projection. Only `b.N(y)` with an identity equal to the current b can produce `emit(y)`.

| State | Source next | Source complete | Current Branch complete |
|---|---|---|---|
| Open, idle | Open the projected Branch | Complete result | No current Branch |
| Open, busy | Replace current Branch | Wait for current Branch | Become idle |
| Source done, busy | No further source input | Already recorded | Complete result |
| Result closed | No delivery | No delivery | No delivery |

An active input error fails the result. Downstream cancellation closes both handles silently. Under ordinary serial delivery, replacement removes the previous handle before the new one can deliver, so induction on the event order gives the one-current-Branch invariant. This does not imply that an external producer physically stopped.

For [switchScan](../families/F24.md#p-switchscan) add memory $s$ initialized to the seed. Project with $(s,x,i)$ and commit $s\leftarrow y$ **before** emitting each accepted Branch value. A replaced Branch that produced no value cannot update the next accumulator input.

## One candidate and three clocks

At time 0 subscribe to a source sending `a@1, b@3, c@8, C@9`. All durations are 5. A sample clock ticks at 5 and 10.

| Machine | What starts or changes the control | Before source completion | Reaction at 9 | Entire result |
|---|---|---|---|---|
| [debounceTime](../families/F14.md#p-debouncetime) | Every input moves the eligibility deadline | b becomes eligible at 8, tied with c | Release the pending candidate and end | b@8, c@9, C@9 if timer runs first. Otherwise c@9, C@9 |
| [auditTime](../families/F15.md#p-audittime) | First input while idle opens an interval | a opens until 6. b replaces a. c opens until 13 | Wait for the current release | b@6, c@13, C@13 |
| [sampleTime](../families/F15.md#p-sampletime) | A separate periodic clock supplies ticks | Tick 5 consumes b. c becomes pending | Discard c and end | b@5, C@9 |

For debounce, these two traces share timestamps. They differ in the ordering of the two events at 8. A specification using only pairs of time and value must also preserve the order of equal-time events and the identity of the signal source. The [targeted experiment](../tests/derivations.cjs) forces both orders.

## Completion as evidence

| Decision | A prefix is sufficient when… | What successful completion establishes |
|---|---|---|
| [first](../families/F04.md#p-first) | A match has appeared | No match remains possible. Choose a supplied fallback or fail. |
| [single](../families/F04.md#p-single) | Two matches disprove uniqueness | One match is unique, or the missing-match rule applies. |
| [every](../families/F06.md#p-every) | A counterexample appears | All observed values passed, including the empty case. |
| [reduce](../families/F05.md#p-reduce) | An intermediate accumulator is available internally | Its state is final. An unseeded empty run produces no value. |
| [combineLatestAll](../families/F23.md#p-combinelatestall) | Branch descriptions can be collected | The participant list is fixed and the join may now start. |
| [mergeMap](../families/F22.md#p-mergemap) | An admitted Branch delivers | No further source input is coming. Active and queued work may remain. |

A source can complete, a Branch can complete, or the result can complete. The three events describe different connections. Replacing `C` by `U` in a test is therefore a useful way to expose false assumptions about flushing and cleanup.

## Implementation details with distinguishing traces

| Observation in 7.8.2 | Consequence |
|---|---|
| [sequenceEqual](../families/F19.md#p-sequenceequal) checks only the *other* queue on the second completion | `A.N(1), B.C, A.C` reports true. `A.N(1), A.C, B.C` reports false. Both have the same two value lists. |
| [combineLatest](../families/F19.md#c-combinelatest) waits for all completions even if a first value is impossible | With EMPTY and NEVER it stays silent and open. [forkJoin](../families/F19.md#c-forkjoin) on those inputs completes empty. |
| [timeout](../families/F16.md#p-timeout) closes the original subscription before constructing the fallback info | Its finalizer clears `lastValue`. A positive `seen` count can coexist with `lastValue === null`. |
| [onErrorResumeNext](../families/F26.md#p-onerrorresumenextwith) advances from finalization | Cancelling the current input can invoke later factories with an already closed subscriber. No later delivery follows. |
| [shareReplay](../families/F32.md#p-sharereplay) keeps successful completion even when history expires | A late subscriber after expiry may receive only completion. Expiry alone does not request another execution. |
| [groupBy](../families/F25.md#p-groupby) counts subscribed groups independently | Unsubscribing from the group list can leave a group receiving values. The last group listener can then release the source. |

The first row is a counterexample to using mathematical sequence equality as a complete specification of this release. The tests preserve the measured behavior so an upgrade can reveal whether it changes.
