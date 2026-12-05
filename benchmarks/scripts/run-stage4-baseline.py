"""Paired capture-off/on Jobs with per-run metadata/metrics. Python 3.6+."""
import argparse
import copy
import json
import pathlib
import time
from lab_evidence import Collector, DEFAULT_TRIANGLE_FLOOR_SECONDS, MidRunRingSampler, load_provenance, save


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True)
    parser.add_argument("--provenance", required=True)
    parser.add_argument("--binary-url", required=True)
    parser.add_argument("--expected-engine", required=True, choices=["afpacket", "dumpcap"])
    parser.add_argument("--namespace", default="capmesh")
    parser.add_argument("--capture-node", required=True)
    parser.add_argument("--runner-node", required=True)
    parser.add_argument("--prefix", default="capmesh-stage4-baseline")
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--duration-seconds", type=int, default=30)
    parser.add_argument("--packet-rate", type=int, default=1000)
    parser.add_argument("--interface", action="append", default=[])
    parser.add_argument("--node-ssh-target", help="optional read-only SSH target for capture node ksoftirqd/* stats")
    parser.add_argument("--redact-map", help="optional 1-to-1 redaction map applied before SHA256SUMS")
    parser.add_argument("--triangle-floor", type=float, default=DEFAULT_TRIANGLE_FLOOR_SECONDS)
    options = parser.parse_args()
    if min(options.trials, options.duration_seconds, options.packet_rate) < 1 or options.packet_rate * options.duration_seconds > 10000000:
        parser.error("positive trials/duration/rate, at most 10M packets")
    root = pathlib.Path(options.output)
    root.mkdir(parents=True, exist_ok=True)
    if any(root.iterdir()):
        parser.error("output must be empty; use a new prefix for new Jobs")
    frozen = load_provenance(options.provenance)
    collector = Collector(options.namespace, options.capture_node, options.runner_node, options.expected_engine,
                          options.provenance, options.interface,
                          node_ssh_target=options.node_ssh_target,
                          redact_map=options.redact_map,
                          triangle_floor=options.triangle_floor)
    ns = ["-n", options.namespace]
    template = collector.get("deployment", "capmesh-benchmark-receiver", options.namespace)["spec"]["template"]["spec"]
    rows = []
    for trial in range(1, options.trials + 1):
        for capture_off in [True, False]:
            name = options.prefix + ("-off-" if capture_off else "-on-") + str(trial)
            evidence = root / name
            row = {"job": name, "captureOff": capture_off, "status": "PENDING"}
            rows.append(row)
            save(root / "summary.json", rows)
            if not collector.before(evidence, capture_off):
                row["status"] = "PREFLIGHT_INCOMPLETE"
                save(root / "summary.json", rows)
                raise ValueError("inspect before/snapshot.json and run an excluded smoke if selection series is missing")
            state = json.loads((evidence / "state.json").read_text())
            address = state["targets"]["server"]["podIP"]
            if ":" in address:
                address = "[" + address + "]"
            args = ["run", "--receiver=capmesh-benchmark-receiver:9000", "--receiver-control=http://capmesh-benchmark-receiver:9001",
                    "--packet-size=512", "--packet-rate="+str(options.packet_rate), "--duration="+str(options.duration_seconds)+"s",
                    "--warmup=0s", "--settle=2s", "--drain=10s", "--stream-wait=30s", "--max-loss-percent=0",
                    "--max-p99-latency=500ms", "--version-label=stage4", "--git-commit="+frozen["sourceLabel"],
                    "--subscribers=2", "--independent-subscribers", "--reorder-window=300ms",
                    "--output=/results/result.json", "--summary-output=/dev/termination-log", "--json-log"]
            if capture_off:
                args += ["--capture-disabled", "--server=unreachable.invalid:1"]
            else:
                args += ["--server="+address+":18443", "--tls-ca=/var/run/capmesh/tls/ca.crt", "--tls-server-name=capmesh-server",
                         "--token-file=/var/run/capmesh/auth/token", "--target-namespace="+options.namespace,
                         "--target-kind=deployment", "--target-name=capmesh-benchmark-receiver", "--require-isolated-server"]
            spec = {"restartPolicy": "Never", "nodeSelector": {"kubernetes.io/hostname": options.runner_node},
                "securityContext": {"runAsNonRoot": True, "fsGroup": 65532},
                "containers": [{"name": "runner", "image": template["containers"][0]["image"], "imagePullPolicy":"IfNotPresent", "args":args,
                    "env":[{"name":"CAPMESH_BINARY_URL","value":options.binary_url},
                           {"name":"CAPMESH_BENCHMARK_NODE_NAME","valueFrom":{"fieldRef":{"fieldPath":"spec.nodeName"}}}],
                    "resources":{"requests":{"cpu":"1","memory":"256Mi"},"limits":{"memory":"1Gi"}},
                    "securityContext":{"runAsNonRoot":True,"readOnlyRootFilesystem":True,"allowPrivilegeEscalation":False,"capabilities":{"drop":["ALL"]}},
                    "volumeMounts":[{"name":"runtime-bin","mountPath":"/run/capmesh"},{"name":"results","mountPath":"/results"},
                                    {"name":"tls","mountPath":"/var/run/capmesh/tls","readOnly":True},{"name":"auth","mountPath":"/var/run/capmesh/auth","readOnly":True}]}],
                "volumes":[{"name":"runtime-bin","emptyDir":{}},{"name":"results","emptyDir":{}},
                    {"name":"tls","secret":{"secretName":"capmesh-tls","items":[{"key":"ca.crt","path":"ca.crt"}]}},
                    {"name":"auth","secret":{"secretName":"capmesh-auth","items":[{"key":"token","path":"token"}]}}]}
            for key in ("imagePullSecrets", "serviceAccountName"):
                if key in template:
                    spec[key] = copy.deepcopy(template[key])
            manifest = {"apiVersion":"batch/v1","kind":"Job","metadata":{"name":name,"namespace":options.namespace},
                "spec":{"backoffLimit":0,"ttlSecondsAfterFinished":86400,"activeDeadlineSeconds":options.duration_seconds+180,
                    "template":{"metadata":{"labels":{"app.kubernetes.io/name":"capmesh-benchmark","app.kubernetes.io/component":"runner"}},"spec":spec}}}
            save(evidence / "job.json", manifest)
            result_files = []
            ring_sampler = None
            mid_run_rings = None
            try:
                # Only this driver creates Jobs. Collector itself is read-only.
                import subprocess
                agent_pod = state.get("targets", {}).get("agent", {}).get("name")
                if not capture_off and options.expected_engine == "afpacket" and agent_pod:
                    ring_sampler = MidRunRingSampler(collector, agent_pod, interval_seconds=1.0)
                    ring_sampler.start()
                subprocess.check_output(["kubectl"]+ns+["create","-f","-"],input=json.dumps(manifest),universal_newlines=True,stderr=subprocess.STDOUT,timeout=30)
                deadline = time.monotonic()+options.duration_seconds+210
                while True:
                    job = collector.get("job", name, options.namespace)
                    if job.get("status",{}).get("succeeded") or job.get("status",{}).get("failed"):
                        break
                    if time.monotonic()>deadline:
                        raise ValueError("Job deadline exceeded")
                    time.sleep(2)
                if ring_sampler is not None:
                    mid_run_rings = ring_sampler.stop_and_summary()
                    ring_sampler = None
                logs = collector.command(ns+["logs","job/"+name])
                (evidence/"runner.log").write_text(logs,encoding="utf-8")
                save(evidence/"runner-pods.json", json.loads(collector.command(ns+["get","pods","-l","job-name="+name,"-o","json"])))
                embedded = [line[len("CAPMESH_RESULT_JSON "):] for line in logs.splitlines() if line.startswith("CAPMESH_RESULT_JSON ")]
                if len(embedded)!=1:
                    raise ValueError("full result missing")
                result = json.loads(embedded[0])
                save(evidence/"result.json",result)
                result_files = [evidence/"result.json"]
                expected = options.duration_seconds*options.packet_rate
                if ("source=downloaded" not in logs or frozen["artifacts"]["benchmark"]["sha256"] not in logs
                        or result["metrics"]["packetsSent"]!=expected or result["metrics"]["generatorSaturated"]
                        or result["validity"]!="complete" or result["verdict"]!="PASS"):
                    raise ValueError("baseline binary/generator/measurement/SLO failed")
                row.update(status="PASS",runId=result["runId"],pps=result["metrics"]["actualPacketsPerSecond"])
            except Exception as error:
                row.update(status="INVALID",error=str(error))
                raise
            finally:
                if ring_sampler is not None:
                    mid_run_rings = ring_sampler.stop_and_summary()
                if mid_run_rings is not None:
                    report=collector.after(evidence,result_files,mid_run_rings=mid_run_rings)
                else:
                    report=collector.after(evidence,result_files)
                row["evidenceStatus"]=report["status"]
                save(root/"summary.json",rows)
            if report["status"]!="VERIFIED":
                raise ValueError("evidence incomplete; inspect "+str(evidence/"report.md"))
            print(name+": PASS; evidence VERIFIED",flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
