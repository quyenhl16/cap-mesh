import copy
import json
import pathlib
import subprocess
import time

import argparse
parser = argparse.ArgumentParser(description="Run paired case-C trials on an existing CapMesh lab.")
parser.add_argument("--output", required=True)
parser.add_argument("--binary-url", required=True)
parser.add_argument("--binary-sha256", required=True)
parser.add_argument("--source-label", required=True)
parser.add_argument("--namespace", default="capmesh")
parser.add_argument("--prefix", default="capmesh-case-c")
parser.add_argument("--trials", type=int, default=3)
parser.add_argument("--runner-node", help="pin every runner to the same node, different from receiver")
parser.add_argument("--receiver-node", help="pin the receiver throughout all control/fault trials")
parser.add_argument("--provenance", help="stage-4 provenance.json; enables full per-Job agent/server evidence")
parser.add_argument("--expected-engine", choices=["afpacket", "dumpcap"])
parser.add_argument("--interface", action="append", default=[])
options = parser.parse_args()
if bool(options.provenance) != bool(options.expected_engine) or (options.provenance and not options.runner_node):
    parser.error("stage-4 evidence requires --provenance, --expected-engine and --runner-node")
if options.trials < 1 or len(options.binary_sha256) != 64:
    parser.error("positive trials and a SHA256 digest are required")
root = pathlib.Path(options.output)
root.mkdir(parents=True, exist_ok=True)
if any(root.iterdir()):
    parser.error("output directory must be empty; preserve earlier attempts")
url = options.binary_url
ns = ["kubectl", "-n", options.namespace]

def command(args, data=None):
    return subprocess.check_output(args, input=data, universal_newlines=True, stderr=subprocess.STDOUT)

def get(kind, name):
    return json.loads(command(ns + ["get", kind, name, "-o", "json"]))

def save(name, value):
    (root / name).write_text(json.dumps(value, indent=2) + "\n")

def patch(kind, name, value):
    print(command(ns + ["patch", kind, name, "--type=strategic", "-p", json.dumps(value)]).strip(), flush=True)

deployment = get("deployment", "capmesh-benchmark-receiver")
service = get("service", "capmesh-benchmark-receiver")
if not (root / "receiver-before.json").exists():
    save("receiver-before.json", deployment)
if not (root / "service-before.json").exists():
    save("service-before.json", service)
image = deployment["spec"]["template"]["spec"]["containers"][0]["image"]
pod_spec = deployment["spec"]["template"]["spec"]
digest = options.binary_sha256
def configure_receiver(delay, label):
    if options.receiver_node:
        patch("deployment", "capmesh-benchmark-receiver", {"spec": {"template": {"spec": {
            "nodeSelector": {"kubernetes.io/hostname": options.receiver_node}}}}})
    patch("deployment", "capmesh-benchmark-receiver", {"spec": {"template": {"spec": {
        "containers": [{"name": "receiver", "env": [{"name": "CAPMESH_BINARY_URL", "value": url}],
            "args": ["receiver", "--listen=:9000", "--control-listen=:9001",
                     "--read-buffer=32768", "--read-delay=" + delay]}]}}}})
    print(command(ns + ["rollout", "status", "deployment/capmesh-benchmark-receiver", "--timeout=180s"]), flush=True)
    receivers = json.loads(command(ns + ["get", "pods", "-l", "app.kubernetes.io/component=receiver", "-o", "json"]))
    active = [pod for pod in receivers["items"] if not pod["metadata"].get("deletionTimestamp")
        and pod.get("status", {}).get("phase") == "Running"
        and pod.get("status", {}).get("containerStatuses")
        and all(item.get("ready") for item in pod["status"]["containerStatuses"])]
    if len(active) != 1:
        raise RuntimeError("expected exactly one active ready receiver")
    save(label + "-receiver.json", active[0])
    logs = command(ns + ["logs", active[0]["metadata"]["name"], "--tail=30"])
    (root / (label + "-receiver-launcher.log")).write_text(logs)
    if "source=downloaded" not in logs or digest not in logs:
        raise RuntimeError("receiver binary hash mismatch: " + logs)
    return active[0]["spec"]["nodeName"]

results = []
def run_trial(fault, trial, receiver_node):
    capture, subscribers = True, 1
    name = options.prefix + ("-fault-" if fault else "-control-") + str(trial)
    collector = None
    if options.provenance:
        from lab_evidence import Collector
        collector = Collector(options.namespace, receiver_node, options.runner_node, options.expected_engine,
                              options.provenance, options.interface)
        evidence = root / "evidence" / name
        if not collector.before(evidence):
            raise RuntimeError("stage-4 evidence preflight incomplete: " + str(evidence))
    args = ["run", "--receiver=capmesh-benchmark-receiver:9000",
        "--receiver-control=http://capmesh-benchmark-receiver:9001", "--packet-size=512", "--packet-rate=1000", "--duration=10s",
        "--warmup=0s", "--settle=2s", "--drain=2s", "--max-loss-percent=0", "--max-p99-latency=500ms",
        "--version-label=case-c-validation", "--git-commit=" + options.source_label,
        "--output=/results/result.json", "--summary-output=/dev/termination-log", "--json-log"]
    if capture:
        args += ["--server=capmesh-server:18443", "--tls-ca=/var/run/capmesh/tls/ca.crt",
            "--tls-server-name=capmesh-server", "--token-file=/var/run/capmesh/auth/token",
            "--target-namespace=" + options.namespace, "--target-kind=deployment", "--target-name=capmesh-benchmark-receiver",
            "--subscribers=" + str(subscribers), "--reorder-window=300ms"]
    else:
        args += ["--capture-disabled", "--server=unreachable.invalid:1"]
    spec = {"restartPolicy": "Never", "securityContext": {"runAsNonRoot": True, "fsGroup": 65532},
        "containers": [{"name": "runner", "image": image, "imagePullPolicy": "IfNotPresent", "args": args,
            "env": [{"name": "CAPMESH_BINARY_URL", "value": url},
                {"name": "CAPMESH_BENCHMARK_NODE_NAME", "valueFrom": {"fieldRef": {"fieldPath": "spec.nodeName"}}}],
            "securityContext": {"runAsNonRoot": True, "readOnlyRootFilesystem": True, "allowPrivilegeEscalation": False,
                "capabilities": {"drop": ["ALL"]}},
            "resources": {"requests": {"cpu": "1", "memory": "256Mi"}, "limits": {"memory": "1Gi"}},
            "volumeMounts": [{"name": "runtime-bin", "mountPath": "/run/capmesh"},
                {"name": "results", "mountPath": "/results"},
                {"name": "tls", "mountPath": "/var/run/capmesh/tls", "readOnly": True},
                {"name": "auth", "mountPath": "/var/run/capmesh/auth", "readOnly": True}]}],
        "volumes": [{"name": "runtime-bin", "emptyDir": {}}, {"name": "results", "emptyDir": {}},
            {"name": "tls", "secret": {"secretName": "capmesh-tls", "items": [{"key": "ca.crt", "path": "ca.crt"}]}},
            {"name": "auth", "secret": {"secretName": "capmesh-auth", "items": [{"key": "token", "path": "token"}]}}]}
    for key in ["imagePullSecrets", "serviceAccountName"]:
        if key in pod_spec:
            spec[key] = copy.deepcopy(pod_spec[key])
    spec["affinity"] = {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {
        "nodeSelectorTerms": [{"matchExpressions": [{"key": "kubernetes.io/hostname", "operator": "NotIn",
            "values": [receiver_node]}]}]}}}
    if options.runner_node:
        spec["nodeSelector"] = {"kubernetes.io/hostname": options.runner_node}
    manifest = {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": name, "namespace": options.namespace},
        "spec": {"backoffLimit": 0, "ttlSecondsAfterFinished": 86400, "activeDeadlineSeconds": 180,
            "template": {"metadata": {"labels": {"app.kubernetes.io/name": "capmesh-benchmark", "app.kubernetes.io/component": "runner"}}, "spec": spec}}}
    save(name + ".manifest.json", manifest)
    print(command(ns + ["create", "-f", "-"], json.dumps(manifest)).strip(), flush=True)
    deadline = time.monotonic() + 210
    while time.monotonic() < deadline:
        job = get("job", name)
        if job.get("status", {}).get("succeeded") or job.get("status", {}).get("failed"):
            break
        time.sleep(3)
    else:
        raise RuntimeError("Job timed out: " + name)
    pods = json.loads(command(ns + ["get", "pods", "-l", "job-name=" + name, "-o", "json"]))
    save(name + ".pods.json", pods)
    logs = command(ns + ["logs", "job/" + name])
    (root / (name + ".log")).write_text(logs)
    lines = [line[len("CAPMESH_RESULT_JSON "):] for line in logs.splitlines() if line.startswith("CAPMESH_RESULT_JSON ")]
    if len(lines) != 1:
        raise RuntimeError("full JSON missing in " + name + ": " + logs[-2000:])
    result = json.loads(lines[0])
    save(name + ".result.json", result)
    if collector is not None:
        report = collector.after(evidence, [root / (name + ".result.json")])
        if report["status"] != "VERIFIED":
            raise RuntimeError("stage-4 evidence incomplete: " + str(evidence / "report.md"))
    print(name + ": validity=" + result["validity"] + " verdict=" + result["verdict"] + " sent=" + str(result["metrics"]["packetsSent"]), flush=True)
    if "source=downloaded" not in logs or digest not in logs:
        raise RuntimeError("runner binary hash mismatch: " + name)
    if result["schemaVersion"] != 2 or result["validity"] != "complete":
        raise RuntimeError("incomplete measurement: " + name)
    metrics = result["metrics"]
    received = metrics["receiverDelivery"]["received"]
    if metrics["packetsSent"] != 10000 or metrics["generatorSaturated"]:
        raise RuntimeError("generator failed: " + name)
    if len(result["subscribers"]) != 1:
        raise RuntimeError("subscriber count mismatch")
    table = result["subscribers"][0]["evidence"]
    telemetry = result["receiverSnapshot"]["telemetry"]
    drop = telemetry["socketDrops"]
    ns_drop = telemetry["udpRcvbufErrors"]
    if (drop["status"] != "known" or ns_drop["status"] != "known"
            or telemetry["after"]["receiveQueueBytes"] != 0):
        raise RuntimeError("counter window unknown or receiver queue not drained: " + name)
    if telemetry["requestedReadBuffer"] != 32768 or telemetry["readDelay"] != (2000000 if fault else 0):
        raise RuntimeError("receiver settings mismatch")
    if table["both"]["count"] != received or table["receiverOnly"]["count"] or table["neither"]["count"]:
        raise RuntimeError("subscriber failed to observe every sent sequence: " + name)
    missing = 10000 - received
    if table["subscriberOnly"]["count"] != missing:
        raise RuntimeError("2x2 mismatch")
    if fault:
        if result["verdict"] != "FAIL" or missing <= 0 or drop["value"] != missing:
            raise RuntimeError("case C not reproduced or socket drops differ from missing sequences")
    elif result["verdict"] != "PASS" or missing or drop["value"]:
        raise RuntimeError("control has delivery loss")
    results.append({"job": name, "runId": result["runId"], "fault": fault, "subscribers": subscribers,
        "socketDrops": drop["value"], "udpRcvbufErrors": ns_drop["value"],
        "readBufferBytes": telemetry["after"]["readBufferBytes"], "readDelayNs": telemetry["readDelay"],
        "sent": result["metrics"]["packetsSent"], "received": result["metrics"]["receiverDelivery"]["received"],
        "p99Ns": result["metrics"]["latencyP99"] if capture else None,
        "validity": result["validity"], "verdict": result["verdict"]})
    save("validation-summary.json", {"binarySha256": digest, "image": image, "trials": results})

try:
    for trial in range(1, options.trials + 1):
        for fault in [False, True]:
            label = ("fault-" if fault else "control-") + str(trial)
            node = configure_receiver("2ms" if fault else "0s", label)
            run_trial(fault, trial, node)
    print("CASE_C_KUBERNETES_VALIDATION_PASS", flush=True)
finally:
    # Restore the original receive settings, retaining the verified newer binary.
    original_args = deployment["spec"]["template"]["spec"]["containers"][0].get("args", [])
    patch("deployment", "capmesh-benchmark-receiver", {"spec": {"template": {"spec": {
        "containers": [{"name": "receiver", "args": original_args}]}}}})
    if options.receiver_node:
        patch("deployment", "capmesh-benchmark-receiver", {"spec": {"template": {"spec": {
            "nodeSelector": {"kubernetes.io/hostname": pod_spec.get("nodeSelector", {}).get("kubernetes.io/hostname")}}}}})
    print(command(ns + ["rollout", "status", "deployment/capmesh-benchmark-receiver", "--timeout=180s"]), flush=True)
