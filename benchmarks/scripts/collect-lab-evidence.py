"""Freeze provenance, collect 3-tier before/after evidence, or redact/audit JSON trees. No cluster mutations."""
import argparse
import json
import pathlib
from lab_evidence import Collector, DEFAULT_TRIANGLE_FLOOR_SECONDS, RedactionMap, freeze_provenance


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action")

    provenance = actions.add_parser("provenance")
    provenance.add_argument("--output", required=True)
    provenance.add_argument("--source-label", required=True)
    for role in ("source", "server", "agent", "benchmark"):
        provenance.add_argument("--" + role, required=True)

    before = actions.add_parser("before")
    before.add_argument("--output", required=True)
    before.add_argument("--namespace", default="capmesh")
    before.add_argument("--capture-node", required=True)
    before.add_argument("--runner-node", required=True)
    before.add_argument("--expected-engine", required=True, choices=["afpacket", "dumpcap"])
    before.add_argument("--provenance", required=True)
    before.add_argument("--interface", action="append", default=[], help="physical interface; repeat, queried on all involved nodes")
    before.add_argument("--context")
    before.add_argument("--capture-off", action="store_true")
    before.add_argument("--node-ssh-target", help="optional read-only SSH target for capture node ksoftirqd/* stats")
    before.add_argument("--redact-map", help="optional 1-to-1 redaction map applied before SHA256SUMS")
    before.add_argument("--triangle-floor", type=float, default=DEFAULT_TRIANGLE_FLOOR_SECONDS)
    before.add_argument("--no-tiers", action="store_true", help="disable Tier 2/3 cgroup and node softirq collection")

    after = actions.add_parser("after")
    after.add_argument("--output", required=True)
    after.add_argument("--result", required=True)
    after.add_argument("--mid-run-rings", help="optional path to mid_run_rings.json captured during the run")

    redact = actions.add_parser("redact-json")
    redact.add_argument("--redact-map", required=True)
    redact.add_argument("--input", required=True)
    redact.add_argument("--output", required=True)

    audit = actions.add_parser("audit")
    audit.add_argument("--redact-map", required=True)
    audit.add_argument("--path", required=True)

    options = parser.parse_args()
    if options.action == "provenance":
        freeze_provenance(options.output, {r: getattr(options, r) for r in ("source", "server", "agent", "benchmark")}, options.source_label)
        print(str(pathlib.Path(options.output) / "provenance.json"))
        return 0
    if options.action == "before":
        collector = Collector(
            options.namespace, options.capture_node, options.runner_node, options.expected_engine,
            options.provenance, options.interface, options.context,
            collect_tiers=not options.no_tiers,
            node_ssh_target=options.node_ssh_target,
            redact_map=options.redact_map,
            triangle_floor=options.triangle_floor,
        )
        known = collector.before(options.output, options.capture_off)
        print("BEFORE_COLLECTED" if known else "BEFORE_INCOMPLETE: inspect before/snapshot.json")
        return 0 if known else 2
    if options.action == "after":
        collector, _ = Collector.reopen(options.output)
        mid_run = json.loads(pathlib.Path(options.mid_run_rings).read_text(encoding="utf-8")) if options.mid_run_rings else None
        report = collector.after(options.output, [options.result], mid_run_rings=mid_run)
        print(report["status"] + ": " + str(pathlib.Path(options.output) / "report.md"))
        return 0 if report["status"] == "VERIFIED" else 2
    if options.action == "redact-json":
        redactor = RedactionMap.from_file(options.redact_map)
        src, dst = pathlib.Path(options.input), pathlib.Path(options.output)
        if src.is_dir():
            raise ValueError("use a file path for redact-json")
        redactor.redact_file(src, dst)
        hits = redactor.audit_bytes(dst.read_bytes(), dst.name)
        print(json.dumps({"output": str(dst), "auditHits": len(hits), "hits": hits}, sort_keys=True))
        return 0 if not hits else 2
    if options.action == "audit":
        redactor = RedactionMap.from_file(options.redact_map)
        target = pathlib.Path(options.path)
        hits = redactor.audit_tree(target) if target.is_dir() else redactor.audit_bytes(target.read_bytes(), target.name)
        print(json.dumps({"path": str(target), "hits": len(hits), "details": hits[:50]}, sort_keys=True))
        return 0 if not hits else 1
    parser.error("choose provenance, before, after, redact-json, or audit")


if __name__ == "__main__":
    raise SystemExit(main())
