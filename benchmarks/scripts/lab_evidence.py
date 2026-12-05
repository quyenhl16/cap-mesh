"""Read-only Kubernetes evidence collector, Python 3.6+, standard library only."""
import datetime
import hashlib
import json
import pathlib
import re
import shutil
import subprocess
from decimal import Decimal


ENV_KEYS = """CAPMESH_CAPTURE_ENGINE CAPMESH_CAPTURE_RING_SIZE CAPMESH_CAPTURE_BLOCK_SIZE
CAPMESH_CAPTURE_RING_BUDGET CAPMESH_CAPTURE_BLOCK_TIMEOUT CAPMESH_CAPTURE_POLL_TIMEOUT
CAPMESH_AGENT_BATCH_MAX_PACKETS CAPMESH_AGENT_BATCH_MAX_BYTES CAPMESH_AGENT_BATCH_MAX_DELAY
CAPMESH_SUBSCRIBER_QUEUE_SIZE CAPMESH_SERVER_REBATCH_MAX_PACKETS CAPMESH_SERVER_REBATCH_MAX_BYTES
CAPMESH_SERVER_REBATCH_MAX_DELAY CAPMESH_METRICS_SAMPLE_EVERY CAPMESH_RECORD_DIR
CAPMESH_RECORD_QUEUE_SIZE CAPMESH_RECORD_SEGMENT_SIZE CAPMESH_RECORD_MAX_SESSION_SIZE
CAPMESH_RECORD_MAX_NORMAL_TOTAL_SIZE CAPMESH_WORKLOAD_RECONCILE_INTERVAL
CAPMESH_AGENT_METRICS_LISTEN CAPMESH_SERVER_METRICS_LISTEN CAPMESH_BENCHMARK_READ_BUFFER
CAPMESH_CAPTURE_LOG_INTERVAL CAPMESH_INTERFACES_FROM_KUBERNETES CAPMESH_INTERFACES
CAPMESH_INTERFACE_A CAPMESH_INTERFACE_B CAPMESH_INTERFACE_C""".split()
ARG_KEYS = """capture-engine capture-ring-size capture-block-size capture-ring-budget
capture-block-timeout capture-poll-timeout batch-max-packets batch-max-bytes batch-max-delay
subscriber-queue-size rebatch-max-packets rebatch-max-bytes rebatch-max-delay metrics-sample-every
record-dir record-queue-size record-segment-size record-max-session-size record-max-normal-total-size
workload-reconcile-interval metrics-listen read-buffer read-delay listen control-listen
interfaces-from-kubernetes interface interface-a interface-b interface-c capture-log-interval""".split()
COUNTERS = {
    "server": ["capmesh_server_packets_received_total", "capmesh_server_subscriber_drops_total",
               "capmesh_server_sequence_gap_packets_total", "capmesh_server_late_packets_total"],
    "agent": ["capmesh_agent_packets_captured_total", "capmesh_agent_packets_dropped_total",
              "capmesh_agent_packets_sent_total", "capmesh_agent_capture_errors_total",
              "capmesh_agent_outbound_queue_overflows_total", "capmesh_agent_outbound_dropped_packets_total",
              "capmesh_agent_stream_reconnects_total", "capmesh_agent_afpacket_socket_packets_total",
              "capmesh_agent_afpacket_socket_drops_total", "capmesh_agent_afpacket_queue_freezes_total"]}
ENGINE = "capmesh_agent_capture_engine_selections_total"
FALLBACK = "capmesh_agent_capture_engine_fallbacks_total"


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def save(path, value):
    path = pathlib.Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def digest(path):
    h = hashlib.sha256()
    with pathlib.Path(path).open("rb") as file:
        for block in iter(lambda: file.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def freeze_provenance(output, files, label):
    output = pathlib.Path(output)
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        raise ValueError("provenance output must be empty")
    manifest = {"schemaVersion": 1, "createdAt": now(), "sourceLabel": label, "artifacts": {}}
    for role in ["source", "server", "agent", "benchmark"]:
        source = pathlib.Path(files[role]).resolve()
        target = output / ("source.tar.gz" if role == "source" else "capmesh-" + role)
        shutil.copyfile(str(source), str(target))
        manifest["artifacts"][role] = {"path": target.name, "sha256": digest(target), "bytes": target.stat().st_size}
    save(output / "provenance.json", manifest)
    return manifest


def load_provenance(path):
    path = pathlib.Path(path).resolve()
    manifest = json.loads(path.read_text(encoding="utf-8"))
    if manifest.get("schemaVersion") != 1:
        raise ValueError("unsupported provenance schema")
    for role in ["source", "server", "agent", "benchmark"]:
        entry = manifest["artifacts"][role]
        target = (path.parent / entry["path"]).resolve()
        if target.parent != path.parent or digest(target) != entry["sha256"]:
            raise ValueError("provenance artifact changed or invalid path: " + role)
    return manifest


def parse_metrics(text):
    """Keep original sample values; normalize label order without losing integers."""
    samples = {}
    pattern = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{.*\})?\s+(\S+)(?:\s+\S+)?$')
    label_pattern = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        match = pattern.fullmatch(line.strip())
        if not match:
            raise ValueError("malformed Prometheus sample")
        name, raw_labels, value = match.groups()
        if not (name.startswith("capmesh_") or name in ("process_start_time_seconds", "process_cpu_seconds_total", "process_resident_memory_bytes")):
            continue
        labels = {}
        if raw_labels:
            remaining = raw_labels[1:-1]
            while remaining:
                label = label_pattern.match(remaining)
                if not label or label[1] in labels:
                    raise ValueError("malformed/duplicate metric labels")
                labels[label[1]] = json.loads('"' + label[2] + '"')
                remaining = remaining[label.end():]
                if remaining:
                    if not remaining.startswith(","):
                        raise ValueError("malformed metric label separator")
                    remaining = remaining[1:]
        number = Decimal(value)
        if not number.is_finite() or number < 0:
            raise ValueError("nonfinite/negative selected metric")
        key = name + (json.dumps(labels, sort_keys=True, separators=(",", ":")) if labels else "")
        if key in samples:
            raise ValueError("duplicate metric sample")
        samples[key] = {"name": name, "labels": labels, "value": value}
    return samples


def metric_delta(before, after, identity_ok):
    if not identity_ok:
        return {"status": "unknown", "reason": "pod/container/process identity changed or unavailable"}
    if before is None or after is None:
        return {"status": "unknown", "reason": "sample missing; no zero assumed"}
    a, b = Decimal(before["value"]), Decimal(after["value"])
    if b < a:
        return {"status": "unknown", "reason": "counter decreased/reset"}
    value = b - a
    return {"status": "known", "value": int(value) if value == int(value) else float(value)}


def safe_args(args):
    result, index = [], 0
    while index < len(args):
        word = args[index]
        name = word.lstrip("-").split("=", 1)[0]
        if word.startswith("-") and name in ARG_KEYS:
            result.append(word)
            if "=" not in word and index + 1 < len(args) and not args[index + 1].startswith("-"):
                index += 1
                result.append(args[index])
        index += 1
    return result


def runtime_probes():
    # NUL records prevent a newline inside an unselected token from becoming an
    # apparent allowlisted entry. Only selected records leave the container.
    env_cases = "|".join(key + "=*" for key in ENV_KEYS)
    arg_cases = "|".join(ARG_KEYS)
    env = "xargs -0 -x sh -c 'for entry do case \"$entry\" in " + env_cases + ") printf \"%s\\000\" \"$entry\";; esac; done' collector </proc/1/environ"
    args = "xargs -0 -x sh -c 'take=0; for entry do if [ \"$take\" = 1 ]; then take=0; case \"$entry\" in -*) ;; *) printf \"%s\\000\" \"$entry\"; continue;; esac; fi; case \"$entry\" in -*) key=${entry#-}; key=${key#-}; key=${key%%=*}; case \"$key\" in " + arg_cases + ") printf \"%s\\000\" \"$entry\"; case \"$entry\" in *=*) ;; *) take=1;; esac;; esac;; esac; done' collector </proc/1/cmdline"
    return env, args


def safe_pod(pod):
    spec, meta, status = pod["spec"], pod["metadata"], pod.get("status", {})
    containers = []
    for item in spec.get("containers", []):
        containers.append({"name": item["name"], "image": item["image"], "args": safe_args(item.get("args", [])),
            "resources": item.get("resources", {}), "securityContext": item.get("securityContext", {}),
            "env": [e for e in item.get("env", []) if e["name"] in ENV_KEYS],
            "configMapRefs": [e["configMapRef"] for e in item.get("envFrom", []) if "configMapRef" in e]})
    return {"name": meta["name"], "uid": meta["uid"], "node": spec.get("nodeName"),
            "hostNetwork": spec.get("hostNetwork", False), "podIP": status.get("podIP"),
            "containers": containers, "containerStatuses": status.get("containerStatuses", []),
            "deleting": bool(meta.get("deletionTimestamp")), "phase": status.get("phase")}


def identity(pod, container):
    status = next((c for c in pod["containerStatuses"] if c["name"] == container), {})
    return {"uid": pod["uid"], "node": pod["node"], "containerID": status.get("containerID"),
            "imageID": status.get("imageID"), "restarts": status.get("restartCount"), "ready": status.get("ready"),
            "deleting": pod.get("deleting", False), "phase": pod.get("phase")}


def write_hashes(root):
    root = pathlib.Path(root)
    paths = sorted(p for p in root.rglob("*") if p.is_file() and p.name != "SHA256SUMS")
    (root / "SHA256SUMS").write_text("".join(digest(p) + "  " + p.relative_to(root).as_posix() + "\n" for p in paths), encoding="utf-8")


class Collector:
    def __init__(self, namespace, capture_node, runner_node, engine, provenance, interfaces=(), context=None):
        if engine not in ("afpacket", "dumpcap"):
            raise ValueError("a strict afpacket or dumpcap engine is required")
        self.options = dict(namespace=namespace, captureNode=capture_node, runnerNode=runner_node,
                            engine=engine, provenance=str(pathlib.Path(provenance).resolve()), interfaces=list(interfaces), context=context)

    def command(self, args):
        prefix = ["kubectl"] + (["--context", self.options["context"]] if self.options["context"] else [])
        return subprocess.check_output(prefix + args, universal_newlines=True, stderr=subprocess.STDOUT, timeout=30)

    def get(self, resource, name=None, namespace=None):
        args = (["-n", namespace] if namespace else []) + ["get", resource]
        if name:
            args += [name]
        return json.loads(self.command(args + ["-o", "json"]))

    def discover(self):
        pods = self.get("pods", namespace=self.options["namespace"])["items"]
        def choose(label, node=None):
            active = [p for p in pods if p["metadata"].get("labels", {}).get("app.kubernetes.io/name") == label
                      and not p["metadata"].get("deletionTimestamp") and (node is None or p["spec"].get("nodeName") == node)]
            if label == "capmesh-benchmark":
                active = [p for p in active if p["metadata"].get("labels", {}).get("app.kubernetes.io/component") == "receiver"]
            if len(active) != 1 or active[0].get("status", {}).get("phase") != "Running" or not active[0]["status"].get("containerStatuses") or not all(c.get("ready") for c in active[0]["status"]["containerStatuses"]):
                raise ValueError("require one ready pod, no rollout: " + label + " node=" + str(node))
            return safe_pod(active[0])
        targets = {"server": choose("capmesh-server"), "receiver": choose("capmesh-benchmark"),
                   "agent": choose("capmesh-agent", self.options["captureNode"])}
        if targets["receiver"]["node"] != self.options["captureNode"] or self.options["runnerNode"] == self.options["captureNode"]:
            raise ValueError("receiver/capture placement mismatch or runner on capture node")
        hosts = {node: choose("capmesh-agent", node) for node in
                 sorted(set([self.options["captureNode"], self.options["runnerNode"], targets["server"]["node"]]))}
        return targets, hosts

    def exec(self, pod, container, args):
        return self.command(["-n", self.options["namespace"], "exec", pod["name"], "-c", container, "--"] + args)

    def snapshot(self, directory, targets, hosts):
        directory = pathlib.Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        data = {"startedAt": now(), "targets": {}, "hosts": {}, "metadataIssues": []}
        provenance = load_provenance(self.options["provenance"])
        save(directory / "provenance.json", provenance)
        # Filter inside the container: token arguments/environment never leave it.
        env_probe, arg_probe = runtime_probes()
        for role, old in targets.items():
            item = {"startedAt": now(), "status": "known"}
            data["targets"][role] = item
            try:
                pod = safe_pod(self.get("pod", old["name"], self.options["namespace"]))
                container = "receiver" if role == "receiver" else role
                item.update(pod=pod, identity=identity(pod, container))
                if not item["identity"]["imageID"]:
                    data["metadataIssues"].append(role + ": runtime image ID missing")
                executable = self.exec(pod, container, ["sha256sum", "/proc/1/exe"]).split()[0]
                if not re.fullmatch(r"[0-9a-f]{64}", executable):
                    raise ValueError("invalid executable hash")
                expected = provenance["artifacts"]["benchmark" if role == "receiver" else role]["sha256"]
                item["binarySha256"] = executable
                item["binaryMatchesProvenance"] = executable == expected
                if executable != expected:
                    raise ValueError("running executable differs from frozen provenance")
                env = [v for v in self.exec(pod, container, ["sh", "-c", env_probe]).split("\0") if v]
                args = [v for v in self.exec(pod, container, ["sh", "-c", arg_probe]).split("\0") if v]
                item["runtimeConfig"] = {"env": dict(s.split("=", 1) for s in env if "=" in s), "args": args,
                    "scope": "allowlisted explicit runtime values; absent values use binary defaults"}
                if role == "receiver":
                    try:
                        link, mtu = self.exec(pod, container, ["cat", "/sys/class/net/eth0/iflink", "/sys/class/net/eth0/mtu"]).splitlines()
                        item["podNetwork"] = {"interface": "eth0", "iflink": int(link), "mtu": int(mtu)}
                    except Exception as error:
                        item["podNetwork"] = {"status": "unknown", "error": str(error)[:1000]}
                        data["metadataIssues"].append("receiver eth0 peer/MTU unknown; inspect CNI interface mapping")
                if role in ("server", "agent"):
                    port = 19090 if role == "server" else 19091
                    item["metricsStartedAt"] = now()
                    path = "/api/v1/namespaces/{}/pods/{}:{}/proxy/metrics".format(self.options["namespace"], pod["name"], port)
                    raw = self.command(["get", "--raw", path])
                    (directory / (role + ".prom")).write_text(raw, encoding="utf-8")
                    item["metricsFinishedAt"] = now()
                    item["metricsEndpoint"] = path
                    item["samples"] = parse_metrics(raw)
            except Exception as error:
                item.update(status="unknown", error=str(error)[:1000])
            item["finishedAt"] = now()
            save(directory / (role + ".json"), item)
        for node, pod in hosts.items():
            entry = {}
            data["hosts"][node] = entry
            try:
                info = self.get("node", node)
                entry["nodeInfo"] = info["status"].get("nodeInfo", {})
                entry["capacity"] = info["status"].get("capacity", {})
                entry["allocatable"] = info["status"].get("allocatable", {})
                if not pod["hostNetwork"]:
                    raise ValueError("agent does not use host network; cannot label its links as host links")
                entry["links"] = json.loads(self.exec(pod, "agent", ["ip", "-j", "-d", "link", "show"]))
                entry["offload"] = {}
                for interface in self.options["interfaces"]:
                    try:
                        entry["offload"][interface] = {"status": "known", "text": self.exec(pod, "agent", ["ethtool", "-k", interface])}
                    except Exception as error:
                        entry["offload"][interface] = {"status": "unknown", "error": str(error)[:1000]}
                        data["metadataIssues"].append(node + "/" + interface + ": offload unknown; supply host report")
                if not self.options["interfaces"]:
                    data["metadataIssues"].append(node + ": no physical interfaces requested for offload collection")
            except Exception as error:
                entry.update(status="unknown", error=str(error)[:1000])
                data["metadataIssues"].append(node + ": node/network metadata unknown")
        peer = data["targets"].get("receiver", {}).get("podNetwork", {}).get("iflink")
        host_links = data["hosts"].get(self.options["captureNode"], {}).get("links", [])
        data["capturePoint"] = next((v for v in host_links if v.get("ifindex") == peer), None)
        if data["capturePoint"] is None:
            data["metadataIssues"].append("receiver eth0 peer not resolved to a host link; confirm capture interface manually")
        try:
            daemonsets = self.get("daemonsets", namespace="kube-system")["items"]
            data["networkDaemonsets"] = [{"name": d["metadata"]["name"],
                "images": [c["image"] for c in d["spec"]["template"]["spec"]["containers"]]} for d in daemonsets]
            data["metadataIssues"].append("CNI images inventoried; confirm CNI version/config and physical interface mapping manually")
        except Exception as error:
            data["networkDaemonsets"] = {"status": "unknown", "error": str(error)[:1000]}
            data["metadataIssues"].append("CNI inventory unavailable")
        data["finishedAt"] = now()
        save(directory / "snapshot.json", data)
        return data

    def before(self, output, capture_off=False):
        output = pathlib.Path(output)
        output.mkdir(parents=True, exist_ok=True)
        if any(output.iterdir()):
            raise ValueError("evidence output must be empty")
        targets, hosts = self.discover()
        save(output / "state.json", {"schemaVersion": 1, "options": self.options, "targets": targets,
            "hosts": hosts, "captureOff": capture_off,
            "context": self.options["context"] or self.command(["config", "current-context"]).strip()})
        snap = self.snapshot(output / "before", targets, hosts)
        write_hashes(output)
        agent = snap["targets"]["agent"]
        expected = ENGINE + json.dumps({"engine": self.options["engine"]}, sort_keys=True, separators=(",", ":"))
        subscribers = snap["targets"]["server"].get("samples", {}).get("capmesh_server_subscribers")
        rings = agent.get("samples", {}).get("capmesh_agent_afpacket_active_rings")
        return (all(t["status"] == "known" for t in snap["targets"].values())
                and effective_engine(agent.get("runtimeConfig", {})) == self.options["engine"]
                and expected in agent.get("samples", {})
                and subscribers is not None and Decimal(subscribers["value"]) == 0
                and (rings is None or Decimal(rings["value"]) == 0))

    @classmethod
    def reopen(cls, output):
        state = json.loads((pathlib.Path(output) / "state.json").read_text(encoding="utf-8"))
        o = state["options"]
        return cls(o["namespace"], o["captureNode"], o["runnerNode"], o["engine"], o["provenance"], o["interfaces"], o["context"]), state

    def after(self, output, results=()):
        output = pathlib.Path(output)
        if (output / "after").exists():
            raise ValueError("after snapshot already exists; preserve earlier evidence")
        collector, state = self.reopen(output)
        if (collector.options["context"] or collector.command(["config", "current-context"]).strip()) != state["context"]:
            raise ValueError("kubectl context changed")
        before = json.loads((output / "before" / "snapshot.json").read_text(encoding="utf-8"))
        after = collector.snapshot(output / "after", state["targets"], state["hosts"])
        report = compare_snapshots(before, after, state["options"]["engine"], state["captureOff"])
        frozen_label = json.loads((output / "before" / "provenance.json").read_text(encoding="utf-8"))["sourceLabel"]
        report["results"] = []
        if len(results) != 1:
            report["issues"].append("exactly one benchmark result must bind this counter window to a run")
        for path in results:
            path = pathlib.Path(path).resolve()
            result = json.loads(path.read_text(encoding="utf-8"))
            report["results"].append({"path": str(path), "sha256": digest(path), "runId": result["runId"],
                "sessionId": result.get("sessionId"), "validity": result.get("validity"), "verdict": result.get("verdict")})
            if (result.get("validity") != "complete" or result.get("gitCommit") != frozen_label
                    or result.get("environment", {}).get("runnerNode") != self.options["runnerNode"]
                    or bool(result.get("config", {}).get("captureDisabled")) != state["captureOff"]
                    or (not state["captureOff"] and result.get("environment", {}).get("captureNodes") != [self.options["captureNode"]])):
                report["issues"].append("run validity/source label/capture mode/placement does not match this evidence window")
        if report["issues"]:
            report["status"] = "INCOMPLETE"
        save(output / "report.json", report)
        lines = ["# Run evidence", "", "Verification: " + report["status"],
                 "", "Window: before/after snapshots; includes startup/warmup/drain/stop; samples are not atomic.",
                 "", "| Scope | Counter | Delta |", "| --- | --- | ---: |"]
        for role, counters in report["deltas"].items():
            for key, delta in counters.items():
                lines.append("| {} | {} | {} |".format(role, key, delta.get("value", "unknown: " + delta.get("reason", ""))))
        lines += ["", "Engine: " + json.dumps(report["engine"], sort_keys=True), "", "## Issues", ""]
        lines += ["- " + s for s in report["issues"] + report["metadataIssues"]] or ["None"]
        (output / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
        write_hashes(output)
        return report


def effective_engine(config):
    engine = config.get("env", {}).get("CAPMESH_CAPTURE_ENGINE", "auto")
    args, index = config.get("args", []), 0
    while index < len(args):
        word = args[index].lstrip("-")
        if word.startswith("capture-engine="):
            engine = word.split("=", 1)[1]
        elif word == "capture-engine" and index + 1 < len(args):
            index += 1
            engine = args[index]
        index += 1
    return engine


def compare_snapshots(before, after, expected_engine, capture_off):
    report = {"status": "VERIFIED", "issues": [], "metadataIssues": list(dict.fromkeys(before.get("metadataIssues", []) + after.get("metadataIssues", []))),
              "deltas": {}, "engine": {}, "scope": "server-process / capture-node agent-process"}
    for role in ("server", "agent", "receiver"):
        a, b = before["targets"].get(role, {}), after["targets"].get(role, {})
        stable = (a.get("status") == b.get("status") == "known" and a.get("identity") == b.get("identity")
                  and bool(a.get("identity", {}).get("containerID")) and a["identity"].get("ready")
                  and a.get("binarySha256") == b.get("binarySha256") and a.get("runtimeConfig") == b.get("runtimeConfig"))
        if role == "receiver":
            if not stable:
                report["issues"].append(role + ": identity/binary/config unavailable or changed")
            continue
        sa, sb = a.get("samples", {}), b.get("samples", {})
        pa, pb = sa.get("process_start_time_seconds"), sb.get("process_start_time_seconds")
        stable = stable and pa is not None and pb is not None and Decimal(pa["value"]) == Decimal(pb["value"])
        if not stable:
            report["issues"].append(role + ": pod/container/process/binary/config changed or unknown")
        selected = set(COUNTERS[role] + ["process_cpu_seconds_total"])
        if role == "agent":
            selected.update(k for k,v in dict(sa, **sb).items() if v["name"] in (ENGINE, FALLBACK))
        deltas = {key: metric_delta(sa.get(key), sb.get(key), stable) for key in sorted(selected)}
        report["deltas"][role] = deltas
        for key in COUNTERS[role]:
            if deltas[key]["status"] != "known":
                report["issues"].append(role + ": " + key + " unknown")
        if role == "agent":
            config = effective_engine(b.get("runtimeConfig", {}))
            key = ENGINE + json.dumps({"engine": expected_engine}, sort_keys=True, separators=(",", ":"))
            choice = deltas.get(key, {"status": "unknown", "reason": "series missing; run an excluded smoke capture first"})
            ok = config == expected_engine and choice["status"] == "known" and (choice["value"] == 0 if capture_off else choice["value"] > 0)
            unexpected = []
            for metric, sample in dict(sa, **sb).items():
                if sample["name"] == FALLBACK or (sample["name"] == ENGINE and sample["labels"].get("engine") != expected_engine):
                    delta = deltas[metric]
                    if delta["status"] != "known" or delta.get("value") != 0:
                        unexpected.append(metric)
            report["engine"] = {"expected": expected_engine, "configured": config, "captureOff": capture_off,
                                "selectionDelta": choice, "unexpectedOrUnknown": unexpected,
                                "fallbackScope": "observed series only; absent families do not mean measured zero"}
            if not ok or unexpected:
                report["issues"].append("strict engine selection not verified; inspect config, deltas and excluded smoke")
    if report["issues"]:
        report["status"] = "INCOMPLETE"
    return report
