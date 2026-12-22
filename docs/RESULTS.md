# Verification results · RxJS 7.8.2

[Method and limits](VERIFICATION.md) · [Per-identity evidence](evidence.json) · [Catalogue](../CATALOGUE.md)

The suite passed 241 focused checks across 146 identities and 80738 bounded comparisons across 113 pipeable export names. Each comparison uses an independent expected trace with a specific configuration.

| Executable model and driver | Names | Comparisons |
|---|---:|---:|
| [tests/selection-model.cjs](../tests/selection-model.cjs) | 38 | 31782 |
| [tests/branches-model.cjs](../tests/branches-model.cjs) | 33 | 19796 |
| [tests/control-model.cjs](../tests/control-model.cjs) | 26 | 24576 |
| [tests/lifetime-model.cjs](../tests/lifetime-model.cjs) | 16 | 4584 |

The source inventory contains 113 operator exports, 30 creation and connection entries and 3 transport APIs. There are 669 local rule rows in 34 study families. A row may represent a helper, several guarded cases or a reduction. Counts of rows measure document structure only.
