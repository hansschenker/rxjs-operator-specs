# RxJS 7.8.2 · Operator behavioral specifications

**What must an operator remember, and what must it do when the next event arrives?**

This catalogue answers that question for every runtime export of `rxjs/operators`. It also covers source creation, connection management and transport APIs in the same notation. Each entry gives the intent, configuration, initial memory, guarded transitions, ordered actions, a boundary case, a concrete trace and links to source and tests.

**[Browse all specifications](CATALOGUE.md)** · [Formal contract](docs/CONTRACT.md) · [Worked examples](docs/DERIVATION.md) · [Verification results](docs/RESULTS.md)

## One event can have four meanings

A search for A is running. B arrives. The result depends on how the operator treats **competing work**.

| Operator | What happens immediately | What must be remembered |
|---|---|---|
| [mergeMap](families/F22.md#p-mergemap) | Open B if there is capacity. Otherwise enqueue it. | Active Branches and waiting inputs |
| [concatMap](families/F22.md#p-concatmap) | Queue B. Project it after A finishes. | One active Branch and a FIFO |
| [switchMap](families/F22.md#p-switchmap) | Close A before projecting and opening B. | Current Branch identity |
| [exhaustMap](families/F22.md#p-exhaustmap) | Ignore B without projecting it. | Whether the existing Branch is still active |

In all four cases, the source can complete while a Branch is active. The result must distinguish **no more inputs** from **no remaining work**. [Run through the same two searches under all four policies](docs/DERIVATION.md).

## Scope and evidence

| Identities | Count | Coverage |
|---|---:|---|
| [P · Operator entry point](CATALOGUE.md#pipeable-exports) | 113 | All runtime export names, including legacy names, aliases and the pair-producing partition |
| [C · Creation and connection](CATALOGUE.md#creation-and-connection-entries) | 30 | Static creation exports, animationFrames and two source constants |
| [X · Transports](CATALOGUE.md#transport-apis) | 3 | fromFetch, ajax and webSocket |
| **Total** | **146** | **34 study families** |

The [recorded run](docs/RESULTS.md) passed **241 focused checks** across the 146 identities and **80,738 bounded model comparisons** across all 113 operator names. The [verification method](docs/VERIFICATION.md) lists the bounds. These are scoped behavioral specifications of a particular release. No universal equivalence proof or official RxJS standard is claimed.

Seven names occur with different meanings at the root and in `rxjs/operators`. They are `combineLatest`, `concat`, `merge`, `onErrorResumeNext`, `partition`, `race` and `zip`. The family plan identifies the pipeable `onErrorResumeNext` as `P:onErrorResumeNextWith`, its root alias. The creation function is `C:onErrorResumeNext`. Exact aliases such as `flatMap` and `mergeMap` retain both names so an export audit cannot lose either one.

## How to read a specification

The [ROB-SN](https://github.com/hansschenker/rob-sn) reaction and the [Mealy six-tuple](docs/CONTRACT.md) describe the same step.

$$
\delta_\theta(s,z)=(s',\alpha),\qquad \alpha\in A^*
$$

Here $s$ is what the current execution remembers, $z$ is the tagged event, and $\theta$ fixes the configuration. The operator computes the next state $s'$ and an **ordered sequence of actions** $\alpha$. Closing an old connection before opening a new one is observable even when neither emits a value.

- [State and completion](families/F05.md) explains why `scan` can emit now and `reduce` waits.
- [Time](docs/DERIVATION.md#one-candidate-and-three-clocks) compares a quiet interval, a source-anchored interval and a periodic tick.
- [Lifetime](families/F13.md) distinguishes notifier completion, a notifier value and cancellation.
- [Sharing](families/F31.md) and [replay](families/F32.md) separate listener membership, connection ownership and retained history.
- [Implementation observations](docs/DERIVATION.md#implementation-details-with-distinguishing-traces) show why a change in completion order can change `sequenceEqual` in 7.8.2.

## Source and organization

The baseline is [ReactiveX/rxjs at 7.8.2](https://github.com/ReactiveX/rxjs/commit/e5351d02e225e275ac0e497c7b66eaa5f0c88791). The [operator exports](https://github.com/ReactiveX/rxjs/blob/e5351d02e225e275ac0e497c7b66eaa5f0c88791/src/operators/index.ts) and [root exports](https://github.com/ReactiveX/rxjs/blob/e5351d02e225e275ac0e497c7b66eaa5f0c88791/src/index.ts) establish the counting boundary. Types, Subject and Scheduler classes, conversion to promises, standalone utility functions and testing helpers are outside that boundary.

Family IDs follow the [Mealy implementation plan](https://github.com/hansschenker/rxjs-operator-mealy-tuples/blob/800c7ff44b9946d803ec44dbef093cb2bfa3c51e/docs/FAMILY-IMPLEMENTATION-PLAN.md). Each P entry links to the corresponding [Formal Way](https://github.com/hansschenker/rxjs-formal-way/tree/9034dadb805bf0a6e45801e05f2d83cf7290eca3) inspection page for further study. This catalogue has its own scope, tests and results.

The [structured JSON tables](specs) generate the [family pages](families) and index. The [executable models and checks](tests) supply separate evidence. To reproduce with Node.js 20 or later, run the following from the repository root.

```bash
npm ci --ignore-scripts
npm test
```
