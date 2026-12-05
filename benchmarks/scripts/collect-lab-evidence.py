"""Freeze provenance or collect before/after metadata and process metrics. No cluster mutations."""
import argparse
import pathlib
from lab_evidence import Collector, freeze_provenance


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
    after = actions.add_parser("after")
    after.add_argument("--output", required=True)
    after.add_argument("--result", required=True)
    options = parser.parse_args()
    if options.action == "provenance":
        freeze_provenance(options.output, {r:getattr(options,r) for r in ("source", "server", "agent", "benchmark")}, options.source_label)
        print(str(pathlib.Path(options.output) / "provenance.json"))
        return 0
    if options.action == "before":
        collector = Collector(options.namespace, options.capture_node, options.runner_node, options.expected_engine,
                              options.provenance, options.interface, options.context)
        known = collector.before(options.output, options.capture_off)
        print("BEFORE_COLLECTED" if known else "BEFORE_INCOMPLETE: inspect before/snapshot.json")
        return 0 if known else 2
    if options.action == "after":
        collector, _ = Collector.reopen(options.output)
        report = collector.after(options.output, [options.result])
        print(report["status"] + ": " + str(pathlib.Path(options.output) / "report.md"))
        return 0 if report["status"] == "VERIFIED" else 2
    parser.error("choose provenance, before or after")


if __name__ == "__main__":
    raise SystemExit(main())
