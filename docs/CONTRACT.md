# Execution contract

[Overview](../README.md) · [All specifications](../CATALOGUE.md) · [Worked derivations](DERIVATION.md)

**A subscription is the unit of observation.** A value trace tells us what was delivered. A connection trace tells us which producers could deliver, which were cut off, and who still owns the remaining work. The specifications use both.

## The six components

For an operator with fixed configuration $\theta$, use a Mealy-style transition system with potentially unbounded memory and a finite sequence of actions per elementary step.

$$
\mathcal M_\theta=(S,s_0,Z,A,T_\theta,G_\theta)
$$

$$
\delta_\theta:S\times Z\longrightarrow S\times A^*,
\qquad
\delta_\theta(s,z)=(T_\theta(s,z),G_\theta(s,z)).
$$

| Component | How to read each entry |
|---|---|
| $S$ | Product of execution status, owned subscriptions and tasks, and the entry's named memory. A family can add shared state. |
| $s_0$ | Before activation, no owned work. The initial-state clause supplies the field values. Construction-time captures already exist. |
| $Z$ | Lifecycle events, tagged notifications, clock events and local steps mentioned in the rules. Only events possible for the selected configuration are needed. |
| $A$ | Output notifications, upstream connection and cancellation, scheduling, user-function calls and disposal. A destination or resource identity distinguishes otherwise identical actions. |
| $T_\theta$ | Apply the guarded assignment and status changes in the selected row. Unwritten fields retain their values. |
| $G_\theta$ | Read the observable and control actions in that same row in execution order. The empty word $\epsilon$ means no action. |

The two projections share one evaluation. A predicate, projector or accumulator is called once per indicated call site. Outcomes of external calls, input signals, scheduling order and clock readings belong to the environment. For a fixed input ordering and fixed outcomes, the ordinary serial rules specify a deterministic reaction. With an unspecified environment the specification denotes the set of allowed traces.

The JSON records in [specs](../specs) encode a **guarded transition table in structured text**. Each `rules` element is a pair of event/guard and ordered update/action expressions. Interpreting those expressions requires the conventions here. The executable reference functions in [tests](../tests) are separately written and cover bounded profiles. No parser evaluates arbitrary prose.

## Domains and observable actions

| Notation | Definition |
|---|---|
| `N(x)`, `C`, `E(e)` | A next value, normal completion or error from the main input. A prefix identifies a control, Branch, participant or other port. |
| `Start`, `U` | A downstream subscription request and that client's unsubscribe. A manual `connect()` is a separate event for connectable results. |
| `x@t` | Value x observed at clock reading t. Bare values in traces abbreviate next. The trace order breaks ties. |
| `∅` for a slot | An absent value. An actual `undefined`, `null`, `false` or empty array occupies a slot. Formally use `None` or `Some(x)`. |
| `←`, `i`, `n` | Assignment, a zero-based index, and a count. Unless specified otherwise counters range over nonnegative integers, finite limits are valid safe integers and capacity may also be infinite where supported. |
| `Q`, `B`, `G` | Context-dependent local names. Queues are finite ordered lists with first-in, first-out removal. Sets of active Branches identify subscriptions, even for identical inputs. Group maps use JavaScript key equality. |
| `emit(x)`, `end`, `fail(e)` | Deliver next, complete or error to the indicated open destination. An error name stands for an instance of that error kind. |
| `open(Y)`, `close(h)` | Subscribe to Y and associate a fresh handle, or unsubscribe the indicated handle once. A Branch is one such inner subscription. Input adaptation uses the [from rules](../families/F09.md#c-from) unless otherwise specified. |
| `schedule`, `cancel` | Request an action on the named scheduler or withdraw its still-pending handle. A scheduler may execute an action inline. |
| `mapOneOrManyArgs` | When a selector is used, spread an array through the selector. Pass a scalar as one argument. |
| `admit`, `finish`, `release`, `restart`, `step` | Local subroutines or continuation events. A failed guard with no other applicable case has no effect. |

A range, array or queue drain is shorthand for repeated elementary steps. Each step checks the destination before delivery. For unbounded synchronous production the trace can have arbitrarily long finite prefixes. The model does not require an infinite action word in one transition.

## Default rules

For each **ordinary single-output subscription**, take the following rows, then override them with the local rules. Family reductions such as `mergeAll(k)` inherit the full referenced behavior with parameters substituted. A more specific guard takes precedence. For a pair of outputs, a window, a group or a shared execution, apply the delivery contract separately to each subscriber.

| Event and guard | Transition and action |
|---|---|
| Construct description | Capture arguments and perform any documented normalization. No subscription is implicit. Ordinary JavaScript argument evaluation and existing live work can precede this step. |
| Start | Set status to open and initialize local memory. For an ordinary pipeable transformation open the source immediately. Factories, delegated descriptions, manual connections and multi-input setup follow their own start rules. |
| Source `N(x)` | Use the local next rule. A transparent wrapper with no transformation mirrors x. Filtering and gating rows that decline a value cause no delivery. |
| Source `C` | End the result unless the local rule consumes completion, flushes memory, waits, or changes phase. |
| Active input `E(e)` | Fail the result unless a local rule handles or redirects that error. |
| Secondary input `C` | Retire that handle. Its additional effect, if any, is specified locally. |
| Synchronous user function throws inside a protected operator reaction | Abort the remaining normal action and fail the affected destination. Construction, teardown, host callbacks and separately scheduled work can have distinct exception paths. |
| `end` or `fail(e)` | Mark the destination stopped, notify it once and execute the owned teardown path. A completed source can be closed while its result remains open. |
| `U` while open | Make the client unavailable for delivery, close owned work and run teardown without issuing a terminal notification. A shared owner may retain work. |
| Old handle, cancelled task or closed destination | No further downstream delivery from it. Already executing setup or teardown code can still have observable effects. |

**Notification language.** Every observed finite prefix has the form $N^*$, $N^*C$ or $N^*E$. An infinite execution can deliver infinitely many values or remain silent forever. A finite prefix without a terminal does not identify whether the subscription is open or cancelled. The connection trace resolves that difference.

## Execution order and time

1. Determine the relevant input handle, current memory and guard. Use the source order of explicitly sequenced actions. Earlier assignments in the same row are visible to later steps.
2. Subscription, a scheduler call or delivery into another operator can synchronously invoke more work before the initiating call returns. Suspend the remaining steps, run the nested work, then resume. In a small-step implementation the state includes these pending continuations. A returning subscription handle can refer to work that has already completed.
3. Reserve a Branch before allowing its synchronous notifications where the local rule requires that order. Installing a returned handle *after* a call differs from reserving it in advance. This accounts for synchronous control cases in [F14](../families/F14.md), [F16](../families/F16.md) and [F17](../families/F17.md).
4. Closing a parent releases its registered children. Attaching teardown to an already closed parent runs that teardown immediately. Closing an observer cannot undo previously executed code, values already emitted or activity belonging to another owner.
5. Use an execution ordinal to order events, with a clock reading as a separate coordinate. Equal timestamps carry no universal source-first or timer-first rule. A host clock may move backward. A scheduler supplies execution times and ordering, and a policy determines when to request work or react to signals.

**Sharing.** Unless a rule describes a shared owner, the operator's memory is per subscription. This says nothing about whether its upstream producer is already live. For shared machines use state $(r,\{s_j\}_{j\in J})$ with connection state $r$, current clients $J$ and per-client state $s_j$. Removing $j$ closes its output. Releasing $r$ additionally requires the specified disconnect or reset condition. Replaying buffered values is a delivery decision distinct from keeping a connection alive.

## Invariants and progress claims

| Obligation | Condition |
|---|---|
| Terminal uniqueness | For every client, at most one delivered terminal and no subsequent delivery. |
| Cancellation | After `U`, the cancelled client receives no later next, error or completion. Physical interruption of a resource requires an effective teardown operation. |
| Capacity | For ordinary bounded merge with positive integer k and serial non-reentrant reactions, the active count never exceeds k. Waiting inputs have no active Branch. |
| Freshness | Only the selected current Branch may deliver in a switch policy. A result delivered before replacement remains valid history. |
| Membership | A non-replaying live window can deliver only to clients attached during the event. A replay connector can also deliver retained entries. |
| Conditional progress | A queued input eventually starts if it has finitely many predecessors, every blocking Branch finishes successfully, dispatch continues, capacity is positive, and no error or cancellation intervenes. |
| Completion | An outer completion can leave a result open indefinitely. Concluding eventual completion requires all remaining obligations to resolve. |

These invariants are statements of the model. Finite comparisons provide evidence about the named release within the tested bounds. The [verification method](VERIFICATION.md) identifies the gap between those two claims.

## Scope

Use serial JavaScript delivery with well-formed input protocols, normal scheduler operation, valid parameter combinations and nonthrowing observer and cleanup code. Synchronous sources, synchronous completion on subscribe, ordinary chaining and immediate downstream cancellation are included. Arbitrary feedback into the same source from a user function, recursive subscriber mutation, every invalid JavaScript argument, pathological host ordering, stack exhaustion and every legacy overload are outside the general model. Individual boundary notes give additional observed behaviors. Scheduler and connector defaults are attached to the relevant rules. No implicit fairness or clock resolution is assumed.

The notation follows [ROB-SN](https://github.com/hansschenker/rob-sn) and the [six-component Mealy model](https://github.com/hansschenker/rxjs-operator-mealy-tuples/blob/800c7ff44b9946d803ec44dbef093cb2bfa3c51e/README.md). For operational grounding see the pinned [Observable](https://github.com/ReactiveX/rxjs/blob/e5351d02e225e275ac0e497c7b66eaa5f0c88791/src/internal/Observable.ts), [Subscriber](https://github.com/ReactiveX/rxjs/blob/e5351d02e225e275ac0e497c7b66eaa5f0c88791/src/internal/Subscriber.ts) and [Subscription](https://github.com/ReactiveX/rxjs/blob/e5351d02e225e275ac0e497c7b66eaa5f0c88791/src/internal/Subscription.ts).
