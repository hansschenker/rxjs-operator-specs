# Verification method

[Results](RESULTS.md) · [Per-entry evidence](evidence.json) · [Catalogue](../CATALOGUE.md) · [Execution contract](CONTRACT.md)

## What was checked

The pinned [release](https://github.com/ReactiveX/rxjs/commit/e5351d02e225e275ac0e497c7b66eaa5f0c88791) is the implementation under test. The [driver](../scripts/verify.cjs) resolves the installed package and checks the exact version, the public runtime exports, the corresponding source export statements and the existence of the cited local TypeScript files. It rejects missing, duplicate and extra identities, malformed rule pairs and missing named checks. It also regenerates the documentation in memory and compares it with the checked-in files.

The suite separates three levels of evidence.

1. **Inventory.** Every runtime name in `rxjs/operators` has an entry, including legacy names and aliases. The static creation section in the root index plus `animationFrames`, `EMPTY` and `NEVER` accounts for 30 additional entries. The transport list names three exported entry functions. Counts are identities by role and import path.
2. **Focused checks.** Each entry has at least one direct assertion against 7.8.2. A named check can cover multiple scenarios. The transport checks use local doubles for fetch, XMLHttpRequest, WebSocket and animation frames, with no real network or browser dependency.
3. **Bounded comparisons.** Each operator export also has a separately coded expected behavior for one or more specific configurations. The driver generates an input history, derives expected observations, runs the actual operator, and compares observations. Each configuration/history pair counts once, regardless of the number of asserted events. Different attempts can induce the same delivered trace. Repeated alias coverage is intentional.

## Domains of the executable models

| Model | Histories and parameters | Observed facts |
|---|---|---|
| [Selection, folding and inspection](../tests/selection-model.cjs) | All words of length 0–4 over −1, 0, 1 followed by C, E or U. For distinct, takeUntil and skipUntil add control next, completion and error. Selected counts 1, 2, 4, both inclusive settings, seeded and unseeded folds. | Values, event ordinals, terminal kinds or error names, source and control attachment and selected cleanup hooks. |
| [Coordination and Branches](../tests/branches-model.cjs) | Order-preserving shuffles of two outer arrivals, outer completion and two live Branch histories, with failures and cancellation variants. Paired sources have lengths 0–2. Additional cases cover fixed inputs, prefix and suffix lengths 0–3, and binary traversals of 1–31 nodes. | Predicted connection intervals, delivery order, completion, error and attachment flags in the event-driven cases. The traversal cases check output order and completion. |
| [Clocks, batches and windows](../tests/control-model.cjs) | All 128 subsets of frames 1, 3, 7, 12, 16, 24 and 28, followed by C, E or U at 29. Scales 10 and 20, four leading/trailing settings for each throttle variant. Controls use the concrete signals specified in the file. | Timed output, terminal event, nested window traces, source detachment and absence of remaining virtual actions. Equal source/control times are handled separately in [focused checks](../tests/derivations.cjs). |
| [Recovery and sharing](../tests/lifetime-model.cjs) | Binary words of length 0–4, C/E/U, budgets or explicit controller pulses 0–2, and a second client joining at every split. Successful or failed runs also test late membership. | Attempt output, terminal kind, selected connection counts, group membership, replay and observed source attachment. |

An input token sent to a stopped test Subject is an attempted event with no delivery. This is useful for detecting leaked listeners. Scheduler traces use virtual time. A failing assertion includes a counterexample or named scenario. No sampling or wall-clock race is required.

## What remains outside these claims

- Comparisons are bounded by the words, parameters and observations above. An independent implementation of a profile can share a misunderstanding with the written rule. Passing the comparison does not prove equivalence for every prefix, every configuration or every implementation detail.
- The [JSON](../specs) expresses guarded rules as text. Generating Markdown preserves those rules. It does not mechanically translate them into the executable models. A change in a rule requires review of the corresponding expected behavior.
- The extra 30 creation and connection entries and 3 transport entries have focused assertions. They are outside the generated operator comparison count.
- The tests do not cover arbitrary observer reentrancy, malformed application code, all scheduler tie orders, all TypeScript overloads, real network behavior, host-specific teardown exceptions or unbounded executions. Unchecked code paths can exist in every family.
- Prior evidence from [RxJS Formal Way](https://github.com/hansschenker/rxjs-formal-way/blob/9034dadb805bf0a6e45801e05f2d83cf7290eca3/planning/operator-generation.json) is linked for comparison. Its previous test runs are excluded from this repository's counts.

## Reproduce

Use Node.js 20 or later and npm. The release and dependency integrity values are recorded in [package-lock.json](../package-lock.json).

```bash
npm ci --ignore-scripts
npm test
```

Edit the relevant file under `specs/` to change a rule. Update its tests as needed. Run `npm run generate` to rerun all checks and refresh the family pages, catalogue and results. Run `npm test` again for the read-only consistency check. The executable checks use plain Node.js and RxJS. The generated JSON report stores counts and test labels, with no volatile timestamps.
