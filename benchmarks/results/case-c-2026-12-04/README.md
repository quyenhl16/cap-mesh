# Case C integration evidence — 2026-12-04

Six unmodified Kubernetes results: three small-buffer controls and three paced
receiver trials. Each sends 10,000 synthetic UDP sequences; all measurements are
complete. Fault verdicts intentionally fail the zero-loss SLO.

Each `*.result.json` contains the full receiver and subscriber sequence bitsets,
frozen socket/namespace samples, four-cell evidence and run settings. Matching
`*.manifest.json` files record the Jobs actually submitted. The summary is an
index; use full results for analysis. See the [validation report](../../../docs/cfp-2027-case-c-validation.md)
for source/binary identity, methodology, results and limitations.

```bash
python3 benchmarks/scripts/replay-results.py benchmarks/results/case-c-2026-12-04
cd benchmarks/results/case-c-2026-12-04 && sha256sum -c SHA256SUMS
```

The replay checks all four counts and example IDs from the original bitsets.
Preserve JSON integers exactly: bitset words can exceed 2^53, so do not roundtrip
through a parser that converts them to floating-point numbers. Python integers
and Go's typed uint64 decoder preserve them.
