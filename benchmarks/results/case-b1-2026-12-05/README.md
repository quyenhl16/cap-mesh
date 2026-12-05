# B1 Kubernetes evidence — accepted 2026-12-05

Eight original results from the supplied smoke and paired-trials archives.
The main comparison uses three control/fault pairs; the smoke pair stays separate.
All measurements are complete. Fault SLO verdicts intentionally FAIL.

The [validation report](../../../docs/cfp-2027-case-b1-validation.md) records the
configuration, observations, provenance checks and remaining limitations. The
[runbook](../../../docs/cfp-2027-case-b1-runbook.md) describes reproducing the experiment.

```bash
python3 benchmarks/scripts/replay-results.py benchmarks/results/case-b1-2026-12-05/paired-trials
python3 benchmarks/scripts/replay-results.py benchmarks/results/case-b1-2026-12-05/smoke
cd benchmarks/results/case-b1-2026-12-05 && sha256sum -c SHA256SUMS
```

The two directories preserve complete JSON/bitsets, manifests, launcher/result
logs, before/after Prometheus snapshots, metric samples and pod/deployment
snapshots. Files were copied verbatim, without reserializing large JSON integers.
The top-level environment and race log are supplied evidence. artifact-hashes.txt
records original server paths and hashes; source archive and executable were not
included in the local bundle. Original tarballs remain in .cache/cfp-case-b1-evidence.

Raw counters are process-scoped. Sampling and session inventories support, but
cannot prove uninterrupted exclusive use of the server. The capture backend was
configured as dumpcap; this dataset does not compare dumpcap with AF_PACKET.
