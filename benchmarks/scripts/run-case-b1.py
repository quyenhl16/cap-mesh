"""Run paired B1 Jobs and preserve evidence. Python 3.6+, kubectl, existing lab.

No deployment is patched. A run that does not reproduce B1 is kept and exits 2.
Metrics are process-scoped; reserve this server for the entire experiment.
"""
import argparse
import copy
import datetime
import json
import math
import pathlib
import re
import subprocess
import time
import urllib.request


def timestamp():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def scalar_metrics(text):
    values = {}
    names = ("capmesh_server_subscriber_drops_total", "capmesh_server_subscribers", "process_start_time_seconds")
    for line in text.splitlines():
        fields = line.split()
        if len(fields) >= 2 and fields[0] in names:
            number = float(fields[1])
            if not math.isfinite(number) or number < 0 or fields[0] in values:
                raise ValueError("invalid process metric: " + fields[0])
            values[fields[0]] = number
    if set(values) != set(names):
        raise ValueError("required server metrics missing")
    return values


def evaluate(result, fault, expected):
    """Return a case classification, independently of the CLI's SLO verdict."""
    if result.get("validity") != "complete" or result.get("stopStatus") != "ok":
        raise ValueError("incomplete observation or unsuccessful stop")
    config = result["config"]
    if (not config.get("independentSubscribers") or not config.get("requireIsolatedServer")
            or config.get("slowSubscriber") != 1
            or bool(config.get("subscriberReadDelay", 0)) != fault):
        raise ValueError("unexpected connection/isolation/pacing configuration")
    metrics = result["metrics"]
    if metrics["packetsSent"] != expected or metrics["generatorSaturated"]:
        raise ValueError("generator did not sustain configured traffic")
    if metrics["receiverDelivery"]["received"] != expected:
        raise ValueError("receiver has delivery loss; this is not isolated B1")
    telemetry = result["receiverSnapshot"]["telemetry"]
    if (telemetry["readDelay"] or telemetry["socketDrops"]["status"] != "known"
            or telemetry["socketDrops"]["value"] or telemetry["after"]["receiveQueueBytes"]):
        raise ValueError("receiver pacing/drops/backlog confound B1")
    subscribers = result["subscribers"]
    if [s["index"] for s in subscribers] != [0, 1]:
        raise ValueError("expected fast index 0 and slow index 1")
    for subscriber in subscribers:
        if subscriber["status"] != "eof" or subscriber.get("earlyEof") or subscriber["evidence"]["validity"] != "complete":
            raise ValueError("stream did not drain to normal EOF")
        table = subscriber["evidence"]
        if table["subscriberOnly"]["count"] or table["neither"]["count"]:
            raise ValueError("unexpected subscriber-only/neither cell")
        if table["both"]["count"] + table["receiverOnly"]["count"] != expected:
            raise ValueError("four-cell counts disagree with receiver")
    if subscribers[0]["evidence"]["both"]["count"] != expected or subscribers[0].get("delayedReads", 0):
        raise ValueError("fast subscriber lost data or was paced")
    missing = subscribers[1]["evidence"]["receiverOnly"]["count"]
    if fault:
        if not subscribers[1].get("delayedReads") or not result.get("subscriberPacingReleasedAt"):
            raise ValueError("fault pacing/release was not observed")
        if missing and result["verdict"] != "FAIL":
            raise ValueError("receiver-only loss did not fail zero-loss SLO")
        return "REPRODUCED" if missing else "NOT_REPRODUCED"
    if missing or result["verdict"] != "PASS":
        raise ValueError("control has loss or failed its SLO")
    return "CONTROL_PASS"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True)
    parser.add_argument("--binary-url", required=True)
    parser.add_argument("--binary-sha256", required=True)
    parser.add_argument("--source-label", required=True)
    parser.add_argument("--namespace", default="capmesh")
    parser.add_argument("--prefix", default="capmesh-b1")
    parser.add_argument("--runner-node", required=True)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--packet-rate", type=int, default=1000)
    parser.add_argument("--duration-seconds", type=int, default=30)
    parser.add_argument("--drain-seconds", type=int, default=10)
    parser.add_argument("--stream-wait-seconds", type=int, default=30)
    parser.add_argument("--slow-delay-ms", type=int, default=1000)
    parser.add_argument("--metrics-url", help="optional port-forward URL for the same server pod; otherwise use pods/proxy")
    parser.add_argument("--provenance", help="stage-4 provenance.json; enables full per-Job agent/server evidence")
    parser.add_argument("--expected-engine", choices=["afpacket", "dumpcap"])
    parser.add_argument("--interface", action="append", default=[])
    options = parser.parse_args()
    if bool(options.provenance) != bool(options.expected_engine):
        parser.error("--provenance and --expected-engine must be used together")
    if (min(options.trials, options.packet_rate, options.duration_seconds, options.drain_seconds, options.stream_wait_seconds) < 1
            or not 1 <= options.slow_delay_ms <= 60000 or options.packet_rate * options.duration_seconds > 10000000
            or not re.fullmatch(r"[0-9a-fA-F]{64}", options.binary_sha256)):
        parser.error("invalid duration/rate/delay/trials/SHA256 or more than 10M packets")
    root = pathlib.Path(options.output)
    root.mkdir(parents=True, exist_ok=True)
    if any(root.iterdir()):
        parser.error("output directory must be empty; preserve earlier attempts")
    ns = ["kubectl", "-n", options.namespace]

    def command(args, data=None):
        return subprocess.check_output(args, input=data, universal_newlines=True, stderr=subprocess.STDOUT, timeout=30)

    def save(name, value):
        (root / name).write_text(json.dumps(value, indent=2) + "\n")

    def get(kind, name):
        return json.loads(command(ns + ["get", kind, name, "-o", "json"]))

    def ready_pod(selector):
        pods = json.loads(command(ns + ["get", "pods", "-l", selector, "-o", "json"]))["items"]
        active = [p for p in pods if not p["metadata"].get("deletionTimestamp")]
        if (len(active) != 1 or active[0].get("status", {}).get("phase") != "Running"
                or not active[0]["status"].get("containerStatuses")
                or not all(c.get("ready") for c in active[0]["status"]["containerStatuses"])):
            raise ValueError("require exactly one ready pod, no rollout: " + selector)
        return active[0]

    server = ready_pod("app.kubernetes.io/name=capmesh-server")
    receiver = ready_pod("app.kubernetes.io/name=capmesh-benchmark,app.kubernetes.io/component=receiver")
    deployment = get("deployment", "capmesh-benchmark-receiver")
    if options.runner_node == receiver["spec"]["nodeName"]:
        parser.error("runner node must differ from receiver node")
    for name, pod in [("server", server), ("receiver", receiver)]:
        save(name + "-before.json", pod)
    save("server-deployment.json", get("deployment", "capmesh-server"))
    save("receiver-deployment.json", deployment)
    receiver_logs = command(ns + ["logs", receiver["metadata"]["name"]])
    (root / "receiver-launcher.log").write_text(receiver_logs)
    if "source=downloaded" not in receiver_logs or options.binary_sha256.lower() not in receiver_logs:
        raise ValueError("receiver must run the same verified downloaded binary as the runners")
    address = server["status"]["podIP"]
    if ":" in address:
        address = "[" + address + "]"
    deadline_seconds = options.duration_seconds + options.drain_seconds + options.stream_wait_seconds + 120
    summary = {"binarySha256": options.binary_sha256.lower(), "source": options.source_label,
               "serverPodUID": server["metadata"]["uid"], "metricsScope": "server-process",
               "metricWindow": "before Job creation through after subscriber EOF; includes settle/drain",
               "startedAt": timestamp(), "trials": []}

    def save_summary():
        save("validation-summary.json", summary)
        lines = ["# B1 experiment", "", "Status: " + summary.get("status", "RUNNING"),
                 "", "Server drop delta scope: server process.", "",
                 "| Job | Run | Case | Receiver | Fast | Slow | Receiver only (slow) | Server drop delta |",
                 "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |"]
        for entry in summary["trials"]:
            lines.append("| " + " | ".join(str(entry.get(key, "-")) for key in
                ["job", "runId", "caseStatus", "receiverReceived", "fastReceived", "slowReceived", "slowReceiverOnly", "serverDropDelta"]) + " |")
        if summary.get("error"):
            lines += ["", "Error: " + summary["error"]]
        (root / "summary.md").write_text("\n".join(lines) + "\n")

    save_summary()

    def collect_metrics(name=None):
        started = timestamp()
        if options.metrics_url:
            with urllib.request.urlopen(options.metrics_url, timeout=5) as response:
                text = response.read(4 * 1024 * 1024 + 1).decode("utf-8")
            if len(text) > 4 * 1024 * 1024:
                raise ValueError("metrics response too large")
        else:
            path = "/api/v1/namespaces/{}/pods/{}:19090/proxy/metrics".format(options.namespace, server["metadata"]["name"])
            text = command(["kubectl", "get", "--raw", path])
        if name:
            (root / name).write_text(text)
        return {"startedAt": started, "finishedAt": timestamp(), "values": scalar_metrics(text)}

    def sample_metrics(name=None):
        try:
            return collect_metrics(name)
        except Exception as error:
            return {"finishedAt": timestamp(), "error": str(error)}

    def run_trial(fault, trial):
        name = options.prefix + ("-fault-" if fault else "-control-") + str(trial)
        entry = {"job": name, "caseStatus": "PENDING"}
        summary["trials"].append(entry)
        save_summary()
        collector = None
        if options.provenance:
            from lab_evidence import Collector
            collector = Collector(options.namespace, receiver["spec"]["nodeName"], options.runner_node,
                                  options.expected_engine, options.provenance, options.interface)
            evidence = root / "evidence" / name
            if not collector.before(evidence):
                raise ValueError("stage-4 evidence preflight incomplete; inspect " + str(evidence))
        before = collect_metrics(name + ".before.prom")
        if before["values"]["capmesh_server_subscribers"]:
            raise ValueError("preflight: server already has subscribers (including recorder)")
        samples = [before]
        args = ["run", "--receiver=capmesh-benchmark-receiver:9000", "--receiver-control=http://capmesh-benchmark-receiver:9001",
                "--server=" + address + ":18443", "--tls-ca=/var/run/capmesh/tls/ca.crt", "--tls-server-name=capmesh-server",
                "--token-file=/var/run/capmesh/auth/token", "--target-namespace=" + options.namespace,
                "--target-kind=deployment", "--target-name=capmesh-benchmark-receiver", "--packet-size=512",
                "--packet-rate=" + str(options.packet_rate), "--duration=" + str(options.duration_seconds) + "s",
                "--warmup=0s", "--settle=2s", "--drain=" + str(options.drain_seconds) + "s",
                "--stream-wait=" + str(options.stream_wait_seconds) + "s", "--subscribers=2", "--slow-subscriber=1",
                "--subscriber-read-delay=" + str(options.slow_delay_ms if fault else 0) + "ms",
                "--independent-subscribers", "--require-isolated-server", "--reorder-window=300ms",
                "--max-loss-percent=0", "--max-p99-latency=500ms", "--version-label=b1-validation",
                "--git-commit=" + options.source_label, "--output=/results/result.json",
                "--summary-output=/dev/termination-log", "--json-log"]
        template = deployment["spec"]["template"]["spec"]
        spec = {"restartPolicy": "Never", "nodeSelector": {"kubernetes.io/hostname": options.runner_node},
                "securityContext": {"runAsNonRoot": True, "fsGroup": 65532},
                "containers": [{"name": "runner", "image": template["containers"][0]["image"],
                    "imagePullPolicy": "IfNotPresent", "args": args,
                    "env": [{"name": "CAPMESH_BINARY_URL", "value": options.binary_url},
                            {"name": "CAPMESH_BENCHMARK_NODE_NAME", "valueFrom": {"fieldRef": {"fieldPath": "spec.nodeName"}}}],
                    "resources": {"requests": {"cpu": "1", "memory": "256Mi"}, "limits": {"memory": "1Gi"}},
                    "securityContext": {"runAsNonRoot": True, "readOnlyRootFilesystem": True,
                                        "allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}},
                    "volumeMounts": [{"name": "runtime-bin", "mountPath": "/run/capmesh"}, {"name": "results", "mountPath": "/results"},
                                     {"name": "tls", "mountPath": "/var/run/capmesh/tls", "readOnly": True},
                                     {"name": "auth", "mountPath": "/var/run/capmesh/auth", "readOnly": True}]}],
                "volumes": [{"name": "runtime-bin", "emptyDir": {}}, {"name": "results", "emptyDir": {}},
                            {"name": "tls", "secret": {"secretName": "capmesh-tls", "items": [{"key": "ca.crt", "path": "ca.crt"}]}},
                            {"name": "auth", "secret": {"secretName": "capmesh-auth", "items": [{"key": "token", "path": "token"}]}}]}
        for key in ["imagePullSecrets", "serviceAccountName"]:
            if key in template:
                spec[key] = copy.deepcopy(template[key])
        manifest = {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": name, "namespace": options.namespace},
                    "spec": {"backoffLimit": 0, "ttlSecondsAfterFinished": 86400, "activeDeadlineSeconds": deadline_seconds,
                             "template": {"metadata": {"labels": {"app.kubernetes.io/name": "capmesh-benchmark", "app.kubernetes.io/component": "runner"}}, "spec": spec}}}
        save(name + ".manifest.json", manifest)
        print(command(ns + ["create", "-f", "-"], json.dumps(manifest)).strip(), flush=True)
        deadline = time.monotonic() + deadline_seconds + 30
        while True:
            samples.append(sample_metrics())
            save(name + ".metrics.json", samples)
            job = get("job", name)
            if job.get("status", {}).get("succeeded") or job.get("status", {}).get("failed"):
                break
            if time.monotonic() > deadline:
                raise ValueError("Job deadline exceeded: " + name)
            time.sleep(1)
        samples.append(sample_metrics(name + ".after.prom"))
        save(name + ".metrics.json", samples)
        save(name + ".pods.json", json.loads(command(ns + ["get", "pods", "-l", "job-name=" + name, "-o", "json"])))
        logs = command(ns + ["logs", "job/" + name])
        (root / (name + ".log")).write_text(logs)
        lines = [line[len("CAPMESH_RESULT_JSON "):] for line in logs.splitlines() if line.startswith("CAPMESH_RESULT_JSON ")]
        if len(lines) != 1:
            raise ValueError("expected one full result in Job log: " + name)
        result = json.loads(lines[0])
        save(name + ".result.json", result)
        if collector is not None:
            evidence_report = collector.after(evidence, [root / (name + ".result.json")])
            entry["evidenceStatus"] = evidence_report["status"]
            if evidence_report["status"] != "VERIFIED":
                raise ValueError("stage-4 evidence incomplete: " + str(evidence / "report.md"))
        if "source=downloaded" not in logs or options.binary_sha256.lower() not in logs:
            raise ValueError("runner binary identity mismatch")
        if any("error" in s for s in samples):
            raise ValueError("server metrics unavailable during the window; inspect saved samples")
        values = [s["values"] for s in samples]
        if (any(v["process_start_time_seconds"] != values[0]["process_start_time_seconds"] for v in values)
                or any(v["capmesh_server_subscribers"] > 2 for v in values)
                or not any(v["capmesh_server_subscribers"] == 2 for v in values)
                or values[-1]["capmesh_server_subscribers"] != 0):
            raise ValueError("process identity changed or subscriber inventory contaminated/unknown")
        drops = [v["capmesh_server_subscriber_drops_total"] for v in values]
        if any(b < a for a, b in zip(drops, drops[1:])):
            raise ValueError("server drop counter reset")
        drop_delta = drops[-1] - drops[0]
        status = evaluate(result, fault, options.packet_rate * options.duration_seconds)
        if not fault and drop_delta:
            raise ValueError("control has server subscriber drops")
        if status == "REPRODUCED" and drop_delta <= 0:
            raise ValueError("slow subscriber missing without supporting server drop counter")
        for kind, original in [("server", server), ("receiver", receiver)]:
            current = get("pod", original["metadata"]["name"])
            save(name + "." + kind + "-after.json", current)
            if (current["metadata"]["uid"] != original["metadata"]["uid"] or current["status"]["containerStatuses"] != original["status"]["containerStatuses"]):
                raise ValueError(kind + " container restarted or changed")
        entry.update({"job": name, "runId": result["runId"], "caseStatus": status,
            "verdict": result["verdict"], "validity": result["validity"], "serverDropDelta": drop_delta,
            "receiverReceived": result["metrics"]["receiverDelivery"]["received"],
            "fastReceived": result["subscribers"][0]["received"], "slowReceived": result["subscribers"][1]["received"],
            "slowReceiverOnly": result["subscribers"][1]["evidence"]["receiverOnly"]["count"]})
        save_summary()
        print(name + ": " + status + " (SLO=" + result["verdict"] + ")", flush=True)

    try:
        for trial in range(1, options.trials + 1):
            run_trial(False, trial)
            run_trial(True, trial)
    except Exception as error:
        summary["status"] = "INVALID"
        summary["error"] = str(error)
        if summary["trials"]:
            entry = summary["trials"][-1]
            entry["caseStatus"] = "INVALID"
            # Keep diagnostics even when metrics, startup or Job waiting fails.
            diagnostics = []
            for kind, original in [("server", server), ("receiver", receiver)]:
                try:
                    save(entry["job"] + "." + kind + "-failure.json", get("pod", original["metadata"]["name"]))
                except Exception as detail:
                    diagnostics.append(str(detail))
            try:
                text = command(ns + ["logs", "job/" + entry["job"]])
                (root / (entry["job"] + ".failure.log")).write_text(text)
                for line in text.splitlines():
                    if line.startswith("CAPMESH_RESULT_JSON "):
                        save(entry["job"] + ".result.json", json.loads(line[len("CAPMESH_RESULT_JSON "):]))
            except Exception as detail:
                diagnostics.append(str(detail))
            entry["diagnosticErrors"] = diagnostics
        save_summary()
        raise
    reproduced = all(t["caseStatus"] != "NOT_REPRODUCED" for t in summary["trials"])
    summary["status"] = "B1_REPRODUCED" if reproduced else "NOT_REPRODUCED"
    summary["finishedAt"] = timestamp()
    save_summary()
    print(summary["status"], flush=True)
    return 0 if reproduced else 2


if __name__ == "__main__":
    raise SystemExit(main())
