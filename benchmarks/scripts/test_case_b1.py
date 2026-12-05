"""Offline tests for B1 report classification; no kubectl is invoked."""
import copy
import contextlib
import io
import importlib.util
import pathlib
import sys
import shutil
import uuid
import unittest
from unittest import mock

spec = importlib.util.spec_from_file_location("case_b1", pathlib.Path(__file__).with_name("run-case-b1.py"))
b1 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(b1)


@contextlib.contextmanager
def work_directory():
    # Default mkdir permissions also work under the Windows restricted token.
    repo = pathlib.Path(__file__).resolve().parents[2]
    directory = repo / ".cache" / ("b1-script-test-" + uuid.uuid4().hex)
    directory.mkdir(parents=True)
    try:
        yield str(directory)
    finally:
        resolved = directory.resolve()
        if resolved.parent != (repo / ".cache").resolve() or repo not in resolved.parents:
            raise RuntimeError("refusing to remove a test directory outside the workspace")
        shutil.rmtree(str(resolved))


def fixture(fault=False, missing=0):
    subscribers = []
    for index in range(2):
        lost = missing if index == 1 else 0
        subscribers.append({"index": index, "received":10-lost, "status": "eof", "delayedReads": 2 if fault and index == 1 else 0,
            "evidence": {"validity": "complete", "both": {"count": 10 - lost}, "receiverOnly": {"count": lost},
                         "subscriberOnly": {"count": 0}, "neither": {"count": 0}}})
    return {"runId":"fixture-run", "validity": "complete", "stopStatus": "ok", "verdict": "FAIL" if missing else "PASS",
        "config": {"independentSubscribers": True, "requireIsolatedServer": True, "slowSubscriber": 1,
                   "subscriberReadDelay": 1000000000 if fault else 0},
        "metrics": {"packetsSent": 10, "generatorSaturated": False, "receiverDelivery": {"received": 10}},
        "receiverSnapshot": {"telemetry": {"readDelay": 0, "socketDrops": {"status": "known", "value": 0},
                                            "after": {"receiveQueueBytes": 0}}},
        "subscriberPacingReleasedAt": "2026-12-04T12:00:00Z" if fault else "", "subscribers": subscribers}


class ClassificationTest(unittest.TestCase):
    def test_control_reproduced_and_buffered(self):
        self.assertEqual(b1.evaluate(fixture(), False, 10), "CONTROL_PASS")
        self.assertEqual(b1.evaluate(fixture(True, 4), True, 10), "REPRODUCED")
        self.assertEqual(b1.evaluate(fixture(True), True, 10), "NOT_REPRODUCED")

    def test_invalid_evidence_is_not_success(self):
        base = fixture(True, 4)
        mutations = [lambda r: r.update(validity="partial"),
                     lambda r: r["metrics"].update(generatorSaturated=True),
                     lambda r: r["metrics"]["receiverDelivery"].update(received=9),
                     lambda r: r["receiverSnapshot"]["telemetry"]["socketDrops"].update(status="unknown"),
                     lambda r: r["receiverSnapshot"]["telemetry"]["after"].update(receiveQueueBytes=1024),
                     lambda r: r["subscribers"][0]["evidence"]["both"].update(count=9),
                     lambda r: r["subscribers"][1].update(status="timeout"),
                     lambda r: r.update(subscriberPacingReleasedAt=""),
                     lambda r: r["config"].update(independentSubscribers=False)]
        for mutate in mutations:
            result = copy.deepcopy(base)
            mutate(result)
            with self.assertRaises(ValueError):
                b1.evaluate(result, True, 10)

    def test_missing_or_nonfinite_metrics_are_not_zero(self):
        text = "capmesh_server_subscriber_drops_total 17\ncapmesh_server_subscribers 2\nprocess_start_time_seconds 123\n"
        self.assertEqual(b1.scalar_metrics(text)["capmesh_server_subscriber_drops_total"], 17)
        for bad in ["", text.replace("17", "NaN"), text + "capmesh_server_subscribers 3\n"]:
            with self.assertRaises(ValueError):
                b1.scalar_metrics(bad)

    def test_paired_orchestration_keeps_failed_fault_job(self):
        import json
        digest = "a" * 64
        server = {"metadata": {"name":"server", "uid":"server-uid"}, "spec":{"nodeName":"server-node"},
                  "status":{"phase":"Running", "podIP":"10.0.0.1", "containerStatuses":[{"ready":True}]}}
        receiver = copy.deepcopy(server)
        receiver["metadata"] = {"name":"receiver", "uid":"receiver-uid"}
        receiver["spec"]["nodeName"] = "receiver-node"
        deployment = {"spec":{"template":{"spec":{"containers":[{"image":"benchmark:test"}]}}}}
        state = {"manifest":None, "finished":True, "drops":0, "fault":False, "jobs":[]}

        def kubectl(args, **kwargs):
            if "--raw" in args:
                if not state["finished"] and state["fault"]:
                    state["drops"] = 4
                return "capmesh_server_subscriber_drops_total {}\ncapmesh_server_subscribers {}\nprocess_start_time_seconds 123\n".format(
                    state["drops"], 0 if state["finished"] else 2)
            action = args[3]
            if action == "create":
                manifest = json.loads(kwargs["input"])
                state.update(manifest=manifest, finished=False, fault="-fault-" in manifest["metadata"]["name"])
                state["jobs"].append(manifest)
                return "job created\n"
            if action == "logs":
                prefix = "launcher: source=downloaded sha256=" + digest + "\n"
                if args[4].startswith("job/"):
                    return prefix + "CAPMESH_RESULT_JSON " + json.dumps(fixture(state["fault"], 4 if state["fault"] else 0))
                return prefix
            if action == "get":
                kind = args[4]
                if kind == "deployment":
                    return json.dumps(deployment)
                if kind == "pods":
                    if "-l" in args and "capmesh-server" in args[args.index("-l") + 1]:
                        return json.dumps({"items":[server]})
                    return json.dumps({"items":[receiver]})
                if kind == "pod":
                    return json.dumps(server if args[5] == "server" else receiver)
                if kind == "job":
                    state["finished"] = True
                    return json.dumps({"status":{"failed" if state["fault"] else "succeeded":1}})
            raise AssertionError("unexpected kubectl command " + repr(args))

        with work_directory() as directory:
            argv = ["run-case-b1.py", "--output", directory, "--binary-url", "http://lab/benchmark",
                    "--binary-sha256", digest, "--source-label", "fixture", "--runner-node", "runner-node",
                    "--trials", "1", "--packet-rate", "1", "--duration-seconds", "10"]
            with mock.patch.object(sys, "argv", argv), mock.patch.object(b1.subprocess, "check_output", side_effect=kubectl), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(b1.main(), 0)
            summary = json.loads((pathlib.Path(directory) / "validation-summary.json").read_text())
            self.assertEqual(summary["status"], "B1_REPRODUCED")
            self.assertEqual(len(list(pathlib.Path(directory).glob("*.result.json"))), 2)
            self.assertEqual(len(state["jobs"]), 2)
            self.assertIn("--server=10.0.0.1:18443", state["jobs"][1]["spec"]["template"]["spec"]["containers"][0]["args"])


if __name__ == "__main__":
    unittest.main()
