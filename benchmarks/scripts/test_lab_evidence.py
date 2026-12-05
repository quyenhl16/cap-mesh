"""Offline collector tests: identity resets, sparse vectors, provenance and kubectl fixtures."""
import contextlib
import copy
import json
import importlib.util
import io
import pathlib
import shutil
import subprocess
import sys
import unittest
import uuid
from unittest import mock
import lab_evidence as lab


@contextlib.contextmanager
def workspace():
    repo = pathlib.Path(__file__).resolve().parents[2]
    path = repo / ".cache" / ("stage4-test-" + uuid.uuid4().hex)
    path.mkdir(parents=True)
    try:
        yield path
    finally:
        resolved = path.resolve()
        if resolved.parent != (repo / ".cache").resolve() or repo not in resolved.parents:
            raise RuntimeError("refusing cleanup outside workspace")
        shutil.rmtree(str(resolved))


def metric_fixture(role, selected=2, cpu=1.0, dumpcap_child_cpu=0.0, dumpcap_active=0, ring_bytes=0, active_rings=0):
    lines = [
        "process_start_time_seconds 123",
        "process_cpu_seconds_total " + str(cpu),
        "go_memstats_mallocs_total 1000",
        "go_gc_duration_seconds_count 5",
        "capmesh_server_subscribers 0",
    ]
    lines += [name + " 0" for name in lab.COUNTERS[role]]
    if role == "agent":
        lines += [
            'capmesh_agent_capture_engine_selections_total{engine="afpacket"} ' + str(selected),
            "capmesh_agent_dumpcap_child_cpu_seconds_total " + str(dumpcap_child_cpu),
            "capmesh_agent_dumpcap_active " + str(dumpcap_active),
            "capmesh_agent_afpacket_ring_bytes " + str(ring_bytes),
            "capmesh_agent_afpacket_active_rings " + str(active_rings),
        ]
    return "\n".join(lines) + "\n"


def cgroup_v1_fixture(usage_ns=1_000_000_000, user_ticks=60, sys_ticks=40, nr_periods=100, nr_throttled=0, throttled_ns=0, rss=14_000_000):
    return "\n".join([
        "CLK_TCK=100",
        "BEGIN_SELF_CGROUP",
        "1:cpu,cpuacct:/kubepods.slice/cri-containerd-abc.scope",
        "END_SELF_CGROUP",
        "CGROUP_VERSION=v1",
        "CPUACCT_USAGE_NS=" + str(usage_ns),
        "BEGIN_CPUACCT_STAT",
        "user " + str(user_ticks),
        "system " + str(sys_ticks),
        "END_CPUACCT_STAT",
        "BEGIN_CPU_STAT",
        "nr_periods " + str(nr_periods),
        "nr_throttled " + str(nr_throttled),
        "throttled_time " + str(throttled_ns),
        "END_CPU_STAT",
        "MEM_USAGE=" + str(rss + 16_000_000),
        "MEM_MAX_USAGE=" + str(rss + 20_000_000),
        "BEGIN_MEM_STAT",
        "cache 16000000",
        "rss " + str(rss),
        "mapped_file 13000000",
        "total_cache 16000000",
        "total_rss " + str(rss),
        "total_mapped_file 13000000",
        "END_MEM_STAT",
    ]) + "\n"


def node_softirq_fixture(softirq_ticks=926166813, system_ticks=5944911323, net_rx=881661802, net_tx=85524370, ksoftirqd_ticks=100, include_ksoftirqd=True):
    lines = [
        "CLK_TCK=100",
        "BEGIN_PROC_STAT",
        "cpu  6972336951 61513312 {} 189380560042 29191760 606769476 {} 0 0 0".format(system_ticks, softirq_ticks),
        "softirq 807750583089 25 3272970759 {} {} 631053695 0 3450196487 1356016557 40646 3504168988".format(net_tx, net_rx),
        "END_PROC_STAT",
        "BEGIN_PROC_SOFTIRQS",
        "                    CPU0       CPU1       CPU2",
        "      NET_RX:     100000     {}      50000".format(net_rx - 150000),
        "END_PROC_SOFTIRQS",
        "BEGIN_KSOFTIRQD",
    ]
    if include_ksoftirqd:
        lines.append("14 14 (ksoftirqd/0) S 2 0 0 0 -1 69238880 0 0 0 0 0 {} 0 0 20 0 1 0 1 0 0".format(ksoftirqd_ticks))
        lines.append("22 22 (ksoftirqd/1) S 2 0 0 0 -1 69238880 0 0 0 0 10 {} 0 0 20 0 1 0 1 0 0".format(ksoftirqd_ticks))
    lines.append("END_KSOFTIRQD")
    return "\n".join(lines) + "\n"


def snapshot(selected=2):
    targets = {}
    for role in ("server", "agent", "receiver"):
        targets[role] = {"status":"known", "identity":{"uid":role,"containerID":role,"ready":True},
                         "binarySha256":"hash", "runtimeConfig":{"env":{"CAPMESH_CAPTURE_ENGINE":"afpacket"},"args":[]}}
        if role != "receiver":
            targets[role]["samples"] = lab.parse_metrics(metric_fixture(role, selected))
    return {"targets":targets,"metadataIssues":[]}


class EvidenceTest(unittest.TestCase):
    def test_parser_labels_missing_reset_and_nonfinite(self):
        metrics = lab.parse_metrics('capmesh_test_total{z="x\\ny",a="1"} 9007199254740993\n')
        self.assertEqual(next(iter(metrics.values()))["value"], "9007199254740993")
        a, b = {"value":"9007199254740993"}, {"value":"9007199254740998"}
        self.assertEqual(lab.metric_delta(a,b,True)["value"],5)
        for left,right,identity in [(None,b,True),(b,a,True),(a,b,False)]:
            self.assertEqual(lab.metric_delta(left,right,identity)["status"],"unknown")
        for text in ['capmesh_bad NaN','capmesh_bad -1','capmesh_bad{a="x",a="y"} 1','capmesh_bad 1\ncapmesh_bad 1']:
            with self.assertRaises(ValueError):
                lab.parse_metrics(text)

    def test_strict_backend_requires_runtime_delta_and_identity(self):
        before, after = snapshot(2), snapshot(3)
        self.assertEqual(lab.compare_snapshots(before,after,"afpacket",False)["status"],"VERIFIED")
        for edit in [lambda a:a["targets"]["agent"]["identity"].update(containerID="restarted"),
                     lambda a:a["targets"]["agent"]["runtimeConfig"]["env"].update(CAPMESH_CAPTURE_ENGINE="auto"),
                     lambda a:a["targets"]["agent"]["samples"]["process_start_time_seconds"].update(value="124"),
                     lambda a:a["targets"]["agent"]["samples"].pop("capmesh_agent_afpacket_socket_drops_total")]:
            bad=copy.deepcopy(after);edit(bad)
            self.assertEqual(lab.compare_snapshots(before,bad,"afpacket",False)["status"],"INCOMPLETE")
        self.assertEqual(lab.compare_snapshots(before,before,"afpacket",True)["status"],"VERIFIED")
        self.assertEqual(lab.compare_snapshots(before,after,"afpacket",True)["status"],"INCOMPLETE")

    def test_new_series_or_fallback_is_not_assumed_zero(self):
        before, after = snapshot(2), snapshot(3)
        key=lab.ENGINE+json.dumps({"engine":"afpacket"},sort_keys=True,separators=(",",":"))
        del before["targets"]["agent"]["samples"][key]
        self.assertEqual(lab.compare_snapshots(before,after,"afpacket",False)["status"],"INCOMPLETE")
        before=snapshot(2)
        after["targets"]["agent"]["samples"].update(lab.parse_metrics(lab.FALLBACK+'{reason="init"} 1\n'))
        self.assertEqual(lab.compare_snapshots(before,after,"afpacket",False)["status"],"INCOMPLETE")

    def test_provenance_detects_tampering(self):
        with workspace() as root:
            files={}
            for role in ("source","server","agent","benchmark"):
                path=root/role;path.write_bytes(role.encode());files[role]=path
            lab.freeze_provenance(root/"frozen",files,"test-source")
            self.assertEqual(lab.load_provenance(root/"frozen/provenance.json")["sourceLabel"],"test-source")
            (root/"frozen/capmesh-agent").write_bytes(b"changed")
            with self.assertRaises(ValueError):lab.load_provenance(root/"frozen/provenance.json")

    def test_explicit_args_override_env_and_tokens_are_omitted(self):
        self.assertEqual(lab.effective_engine({"env":{"CAPMESH_CAPTURE_ENGINE":"auto"},"args":["--capture-engine=afpacket"]}),"afpacket")
        self.assertEqual(lab.safe_args(["--token","private","--capture-engine","afpacket","--admin-token=private"]),["--capture-engine","afpacket"])

    def test_nul_probes_filter_actual_records_not_secret_newlines(self):
        shell = shutil.which("sh")
        if not shell or not shutil.which("xargs"):
            self.skipTest("sh/xargs unavailable for local probe test")
        env, args = lab.runtime_probes()
        with workspace() as root:
            env_file=root/"env.bin"
            env_file.write_bytes(b"CAPMESH_TOKEN=private\nCAPMESH_CAPTURE_ENGINE=secret\0CAPMESH_CAPTURE_ENGINE=afpacket\0CAPMESH_RECORD_DIR=\0")
            program=env.replace("/proc/1/environ",'"'+env_file.as_posix()+'"')
            output=subprocess.check_output([shell,"-c",program]).decode()
            self.assertEqual(output,"CAPMESH_CAPTURE_ENGINE=afpacket\0CAPMESH_RECORD_DIR=\0")
            arg_file=root/"args.bin"
            arg_file.write_bytes(b"program\0--token\0private\0--capture-engine=afpacket\0--batch-max-packets\0"+b"256\0--admin-token=private\0")
            output=subprocess.check_output([shell,"-c",args.replace("/proc/1/cmdline",'"'+arg_file.as_posix()+'"')]).decode()
            self.assertEqual(output,"--capture-engine=afpacket\0--batch-max-packets\0"+"256\0")

    def test_complete_collection_with_mock_kubectl(self):
        with workspace() as root:
            files={}
            for role in ("source","server","agent","benchmark"):
                path=root/role;path.write_bytes(role.encode());files[role]=path
            manifest=lab.freeze_provenance(root/"provenance",files,"fixture")
            pods=[]
            def pod(role,node,name=None):
                component="receiver" if role=="receiver" else role
                labels={"app.kubernetes.io/name":"capmesh-benchmark" if role=="receiver" else "capmesh-"+role}
                if role=="receiver":labels["app.kubernetes.io/component"]="receiver"
                return {"metadata":{"name":name or role,"uid":name or role,"labels":labels},
                    "spec":{"nodeName":node,"hostNetwork":role=="agent","containers":[{"name":component,"image":"image@sha256:abc",
                        "env":[{"name":"CAPMESH_TOKEN","value":"never-save"}]}]},
                    "status":{"phase":"Running","podIP":"10.0.0.1","containerStatuses":[{"name":component,"containerID":node+component,"ready":True,"restartCount":0,"imageID":"sha256:abc"}]}}
            pods=[pod("server","node1"),pod("receiver","node4")]+[pod("agent",node,"agent-"+node) for node in ("node1","node3","node4")]
            stage={"after":False}
            def get(self,resource,name=None,namespace=None):
                if resource=="pods":return {"items":pods}
                if resource=="pod":return next(p for p in pods if p["metadata"]["name"]==name)
                if resource=="node":return {"status":{"nodeInfo":{"kernelVersion":"test"},"capacity":{}}}
                if resource=="daemonsets":return {"items":[]}
                raise AssertionError(resource)
            def command(self,args):
                if args==["config","current-context"]:return "fixture\n"
                if "--raw" in args:
                    cpu = 4.5 if stage["after"] else 1.0
                    return metric_fixture("agent" if ":19091/" in args[-1] else "server",3 if stage["after"] else 2, cpu=cpu)
                raise AssertionError(args)
            def execute(self,pod,container,args):
                if args[0]=="sha256sum":return manifest["artifacts"]["benchmark" if container=="receiver" else container]["sha256"]+"  /proc/1/exe\n"
                if args[0]=="sh":
                    if "/environ" in args[-1]:
                        return "CAPMESH_CAPTURE_ENGINE=afpacket\0" if container=="agent" else ""
                    if "/cmdline" in args[-1]:
                        return ""
                    if "CGROUP_VERSION" in args[-1]:
                        usage = 4_550_000_000 if stage["after"] else 1_000_000_000
                        return cgroup_v1_fixture(usage_ns=usage, user_ticks=270 if stage["after"] else 60, sys_ticks=185 if stage["after"] else 40)
                    if "BEGIN_PROC_STAT" in args[-1]:
                        return node_softirq_fixture(
                            softirq_ticks=926166913 if stage["after"] else 926166813,
                            system_ticks=5944911523 if stage["after"] else 5944911323,
                            net_rx=881761802 if stage["after"] else 881661802,
                            include_ksoftirqd=False,
                        )
                if args[0]=="cat":return "7\n1500\n"
                if args[0]=="ip":return '[{"ifname":"cali-test","ifindex":7,"mtu":1500}]'
                if args[0]=="ethtool":return "Features for ens192:\ngeneric-receive-offload: on\n"
                raise AssertionError(args)
            with mock.patch.object(lab.Collector,"get",get),mock.patch.object(lab.Collector,"command",command),mock.patch.object(lab.Collector,"exec",execute):
                collector=lab.Collector("capmesh","node4","node3","afpacket",root/"provenance/provenance.json",["ens192"])
                evidence=root/"run"
                self.assertTrue(collector.before(evidence))
                stage["after"]=True
                result=root/"result.json"
                lab.save(result,{"runId":"run1","gitCommit":"fixture","validity":"complete","verdict":"FAIL","config":{},"environment":{"runnerNode":"node3","captureNodes":["node4"]}})
                report=collector.after(evidence,[result])
                self.assertEqual(report["status"],"VERIFIED")
                self.assertEqual(report["engine"]["selectionDelta"]["value"],1)
                self.assertEqual(report["cgroup"]["agent"]["status"],"known")
                self.assertEqual(report["triangleCheck"]["status"],"PASS")
                self.assertEqual(report["nodeSoftirq"]["status"],"known")
                self.assertTrue(report["nodeSoftirq"]["isLowerBound"])
                self.assertNotIn("never-save",(evidence/"before/server.json").read_text())
                self.assertTrue((evidence/"SHA256SUMS").exists())
                with self.assertRaises(ValueError):collector.after(evidence,[result])

    def test_baseline_driver_and_failed_job_still_collect_after(self):
        spec=importlib.util.spec_from_file_location("baseline_driver",pathlib.Path(__file__).with_name("run-stage4-baseline.py"))
        driver=importlib.util.module_from_spec(spec);spec.loader.exec_module(driver)
        for failed in (False,True):
            with workspace() as root:
                state={"jobs":[]}
                collector=mock.Mock()
                collector.get.side_effect=lambda kind,*args: {"spec":{"template":{"spec":{"containers":[{"image":"bench:test"}]}}}} if kind=="deployment" else {"status":{"failed" if failed else "succeeded":1}}
                def before(path,off):
                    lab.save(path/"state.json",{"targets":{"server":{"podIP":"10.0.0.1"}}})
                    return True
                collector.before.side_effect=before
                collector.after.return_value={"status":"VERIFIED"}
                def create(args,**kwargs):
                    self.assertIn("create",args)
                    state["jobs"].append(json.loads(kwargs["input"]))
                    return "created"
                def command(args):
                    if "logs" in args:
                        result={"runId":"test-run","validity":"complete","verdict":"FAIL" if failed else "PASS",
                                "metrics":{"packetsSent":10,"generatorSaturated":False,"actualPacketsPerSecond":1}}
                        return "launcher: source=downloaded sha256="+"a"*64+"\nCAPMESH_RESULT_JSON "+json.dumps(result)
                    return '{"items":[]}'
                collector.command.side_effect=command
                frozen={"sourceLabel":"test-source","artifacts":{"benchmark":{"sha256":"a"*64}}}
                argv=["baseline", "--output",str(root/"runs"),"--provenance",str(root/"p.json"),"--binary-url","http://lab/benchmark",
                      "--expected-engine","afpacket","--capture-node","node4","--runner-node","node3","--trials","1","--duration-seconds","10","--packet-rate","1"]
                with mock.patch.object(sys,"argv",argv),mock.patch.object(driver,"Collector",return_value=collector),mock.patch.object(driver,"load_provenance",return_value=frozen),mock.patch.object(subprocess,"check_output",side_effect=create),contextlib.redirect_stdout(io.StringIO()):
                    if failed:
                        with self.assertRaises(ValueError):driver.main()
                    else:
                        self.assertEqual(driver.main(),0)
                self.assertEqual(collector.after.call_count,1 if failed else 2)
                first=state["jobs"][0]["spec"]
                self.assertEqual(first["backoffLimit"],0)
                self.assertIn("--capture-disabled",first["template"]["spec"]["containers"][0]["args"])
                if not failed:
                    self.assertIn("--require-isolated-server",state["jobs"][1]["spec"]["template"]["spec"]["containers"][0]["args"])

    def test_cgroup_v1_v2_parsing_deltas_and_failure_modes(self):
        v1_before = lab.parse_cgroup_probe(cgroup_v1_fixture(usage_ns=1_000_000_000, user_ticks=60, sys_ticks=40, nr_periods=100, nr_throttled=0, throttled_ns=0, rss=14_000_000))
        v1_after = lab.parse_cgroup_probe(cgroup_v1_fixture(usage_ns=5_500_000_000, user_ticks=360, sys_ticks=190, nr_periods=250, nr_throttled=2, throttled_ns=50_000_000, rss=15_500_000))
        delta = lab.cgroup_delta(v1_before, v1_after, True)
        self.assertEqual(delta["status"], "known")
        self.assertEqual(delta["version"], "v1")
        self.assertAlmostEqual(delta["cpuSeconds"], 4.5, places=6)
        self.assertAlmostEqual(delta["userSeconds"], 3.0, places=6)
        self.assertAlmostEqual(delta["systemSeconds"], 1.5, places=6)
        self.assertEqual(delta["nrThrottled"], 2)
        self.assertEqual(delta["memory"]["totalRssDeltaBytes"], 1_500_000)
        # Counter reset and identity failure return unknown
        self.assertEqual(lab.cgroup_delta(v1_after, v1_before, True)["status"], "unknown")
        self.assertEqual(lab.cgroup_delta(v1_before, v1_after, False)["status"], "unknown")
        self.assertEqual(lab.parse_cgroup_probe("CGROUP_VERSION=unknown\n")["status"], "unknown")

        v2_raw_a = "\n".join([
            "CLK_TCK=100", "BEGIN_SELF_CGROUP", "0::/kubepods/pod", "END_SELF_CGROUP",
            "CGROUP_VERSION=v2",
            "BEGIN_CPU_STAT", "usage_usec 2000000", "user_usec 1200000", "system_usec 800000",
            "nr_periods 50", "nr_throttled 0", "throttled_usec 0", "END_CPU_STAT",
            "MEM_CURRENT=40000000", "MEM_PEAK=50000000",
            "BEGIN_MEM_STAT", "anon 18000000", "file 12000000", "kernel 5000000", "slab 2000000", "END_MEM_STAT",
        ])
        v2_raw_b = v2_raw_a.replace("usage_usec 2000000", "usage_usec 6000000").replace("user_usec 1200000", "user_usec 4000000").replace("system_usec 800000", "system_usec 2000000").replace("anon 18000000", "anon 20000000")
        v2_delta = lab.cgroup_delta(lab.parse_cgroup_probe(v2_raw_a), lab.parse_cgroup_probe(v2_raw_b), True)
        self.assertEqual(v2_delta["status"], "known")
        self.assertEqual(v2_delta["version"], "v2")
        self.assertAlmostEqual(v2_delta["cpuSeconds"], 4.0, places=6)
        self.assertEqual(v2_delta["memory"]["primaryMetric"], "anon")
        self.assertEqual(v2_delta["memory"]["totalRssDeltaBytes"], 2_000_000)

    def test_node_softirq_real_node_d_line_ksoftirqd_and_net_delta(self):
        # Uses exact real RHEL 8.10 /proc/stat softirq line verifying NET_RX is index 5 (881661802)
        before = lab.parse_node_softirq_probe(node_softirq_fixture(softirq_ticks=926166813, system_ticks=5944911323, net_rx=881661802, ksoftirqd_ticks=100, include_ksoftirqd=True), source="ssh")
        after = lab.parse_node_softirq_probe(node_softirq_fixture(softirq_ticks=926167013, system_ticks=5944911723, net_rx=881961802, ksoftirqd_ticks=150, include_ksoftirqd=True), source="ssh")
        self.assertEqual(before["softirqCounts"]["NET_RX"], 881661802)
        self.assertEqual(before["softirqCounts"]["TIMER"], 3272970759)
        self.assertEqual(before["ksoftirqdStatus"], "known")
        delta = lab.node_softirq_delta(before, after)
        self.assertEqual(delta["status"], "known")
        self.assertFalse(delta["isLowerBound"])
        self.assertAlmostEqual(delta["softirqCpuSeconds"], 2.0, places=6)
        # 2 threads each increased by 50 ticks = 100 ticks = 1.0s
        self.assertAlmostEqual(delta["ksoftirqdCpuSeconds"], 1.0, places=6)
        self.assertAlmostEqual(delta["softirqPlusKsoftirqdCpuSeconds"], 3.0, places=6)
        self.assertEqual(delta["netRxCount"], 300000)
        self.assertEqual(delta["netRxPerCpuTop"][0]["cpu"], "CPU1")

        # Net capture + transport delta subtracting capture-off baseline
        off_after = lab.parse_node_softirq_probe(node_softirq_fixture(softirq_ticks=926166913, system_ticks=5944911423, net_rx=881761802, ksoftirqd_ticks=110, include_ksoftirqd=True), source="ssh")
        off_delta = lab.node_softirq_delta(before, off_after)
        net = lab.compute_net_capture_transport_delta(delta, off_delta)
        self.assertEqual(net["status"], "known")
        self.assertEqual(net["label"], "capture + transport")
        self.assertAlmostEqual(net["softirqPlusKsoftirqdCpuSeconds"], 1.8, places=6)

        # Without hostPID (ksoftirqd empty), reports isLowerBound=True
        no_k_a = lab.parse_node_softirq_probe(node_softirq_fixture(include_ksoftirqd=False), source="agent_exec")
        no_k_b = lab.parse_node_softirq_probe(node_softirq_fixture(softirq_ticks=926166913, include_ksoftirqd=False), source="agent_exec")
        no_k_delta = lab.node_softirq_delta(no_k_a, no_k_b)
        self.assertTrue(no_k_delta["isLowerBound"])
        self.assertIsNone(no_k_delta["ksoftirqdCpuSeconds"])

    def test_triangle_check_afpacket_dumpcap_and_idle_wait_timeout(self):
        # AF_PACKET pass & fail
        cg_ok = {"status": "known", "cpuSeconds": 5.1}
        go_ok = {"status": "known", "value": 5.0}
        self.assertEqual(lab.evaluate_triangle_check("afpacket", False, go_ok, cg_ok, None)["status"], "PASS")
        cg_bad = {"status": "known", "cpuSeconds": 6.0}
        self.assertEqual(lab.evaluate_triangle_check("afpacket", False, go_ok, cg_bad, None)["status"], "FAIL")

        # dumpcap triangle: cgroup=12.0s, go=7.0s -> nonGo=5.0s vs child=4.85s -> diff=0.15s <= 5%*12=0.6s -> PASS
        tri_pass = lab.evaluate_triangle_check(
            "dumpcap", False,
            {"status": "known", "value": 7.0},
            {"status": "known", "cpuSeconds": 12.0},
            {"status": "known", "value": 4.85},
        )
        self.assertEqual(tri_pass["status"], "PASS")
        self.assertAlmostEqual(tri_pass["absDiffSeconds"], 0.15, places=6)
        self.assertIsNotNone(tri_pass["relErrorPercentOfChild"])

        # dumpcap triangle FAIL when child accounting missed normal exit path (child=0)
        tri_fail = lab.evaluate_triangle_check(
            "dumpcap", False,
            {"status": "known", "value": 7.0},
            {"status": "known", "cpuSeconds": 12.0},
            {"status": "known", "value": 0.0},
        )
        self.assertEqual(tri_fail["status"], "FAIL")

        # wait_for_dumpcap_idle polls until active == 0, and fails on timeout
        with workspace() as root:
            files = {}
            for role in ("source", "server", "agent", "benchmark"):
                p = root / role
                p.write_bytes(role.encode())
                files[role] = p
            lab.freeze_provenance(root / "prov", files, "lbl")
            c = lab.Collector("capmesh", "node4", "node3", "dumpcap", root / "prov/provenance.json", dumpcap_idle_timeout=0.05)
            responses = [metric_fixture("agent", dumpcap_active=1), metric_fixture("agent", dumpcap_active=0)]
            with mock.patch.object(c, "command", side_effect=responses):
                res = c.wait_for_dumpcap_idle("agent-node4", timeout_seconds=1.0, poll_interval=0.01)
                self.assertEqual(res["status"], "known")
                self.assertEqual(res["polls"], 2)
            with mock.patch.object(c, "command", return_value=metric_fixture("agent", dumpcap_active=1)):
                res_to = c.wait_for_dumpcap_idle("agent-node4", timeout_seconds=0.03, poll_interval=0.01)
                self.assertEqual(res_to["status"], "unknown")

    def test_mid_run_ring_sampler(self):
        c = mock.Mock()
        c.options = {"namespace": "capmesh"}
        c.command.side_effect = [
            metric_fixture("agent", ring_bytes=67108864, active_rings=1),
            metric_fixture("agent", ring_bytes=134217728, active_rings=2),
            metric_fixture("agent", ring_bytes=0, active_rings=0),
        ]
        sampler = lab.MidRunRingSampler(c, "agent-node4", interval_seconds=0.2)
        sampler._poll_once()
        sampler._poll_once()
        sampler._poll_once()
        summary = sampler.stop_and_summary()
        self.assertEqual(summary["status"], "known")
        self.assertEqual(summary["maxRingBytes"], 134217728)
        self.assertEqual(summary["maxActiveRings"], 2)
        self.assertIn("__GFP_ACCOUNT", summary["memcgNote"])

    def test_redaction_map_idempotency_and_raw_byte_audit(self):
        example_path = pathlib.Path(__file__).resolve().parents[1] / "redact-map.example.json"
        redactor = lab.RedactionMap.from_file(example_path)
        sample = {
            "runnerNode": "LAB-NODE-03",
            "captureNodes": ["lab-node-04"],
            "podIP": "172.16.212.254",
            "nodeIP": "198.51.100.14",
            "otherNotPrefixMatch": "198.51.100.140",
            "image": "registry.internal.local:5000/org/cap-mesh-agent:3.0.0",
            "binaryUrl": "http://198.51.100.90:20200/capmesh-benchmark",
            "macExplicit": "00:11:22:33:44:04",
            "macCalico": "ee:ee:ee:ee:ee:ee",
            "macOther": "aa:bb:cc:dd:ee:01",
            "seen": [18446744073709551615, 42],
            "hosts": {"lab-node-04": {"ip": "198.51.100.14"}},
        }
        once = redactor.redact_obj(sample)
        twice = redactor.redact_obj(once)
        self.assertEqual(once, twice)
        self.assertEqual(once["runnerNode"], "node-c")
        self.assertEqual(once["captureNodes"], ["node-d"])
        self.assertEqual(once["podIP"], "198.18.212.254")
        self.assertEqual(once["nodeIP"], "192.0.2.14")
        self.assertEqual(once["otherNotPrefixMatch"], "198.51.100.140")
        self.assertEqual(once["image"], "registry.example.invalid/capmesh/cap-mesh-agent:3.0.0")
        self.assertEqual(once["binaryUrl"], "http://artifact-server.invalid/capmesh-benchmark")
        self.assertEqual(once["macExplicit"], "02:00:00:00:04:01")
        self.assertEqual(once["macCalico"], "ee:ee:ee:ee:ee:ee")
        self.assertTrue(once["macOther"].startswith("02:ca:00:"))
        self.assertEqual(once["seen"], [18446744073709551615, 42])
        self.assertIn("node-d", once["hosts"])

        # Audit catches leaked strings, ASCII CIDRs, 4-byte binary IPv4, 6-byte binary MAC
        clean_bytes = json.dumps(once).encode("utf-8")
        # Remove unrelated 198.51.100.140 test token which falls in auditForbidden CIDR 198.51.100.0/24
        once_clean = dict(once)
        once_clean.pop("otherNotPrefixMatch")
        self.assertEqual(redactor.audit_bytes(json.dumps(once_clean).encode("utf-8"), "clean.json"), [])
        self.assertTrue(any(h["kind"] == "ipv4_cidr_ascii" for h in redactor.audit_bytes(clean_bytes, "cidr.json")))
        self.assertTrue(any(h["kind"] == "ipv4_binary" for h in redactor.audit_bytes(bytes([198, 51, 100, 14]), "bin.pcap")))
        self.assertTrue(any(h["kind"] == "mac_binary" for h in redactor.audit_bytes(bytes([0x00, 0x11, 0x22, 0x33, 0x44, 0x04]), "bin.pcap")))
        self.assertTrue(any(h["kind"] == "string" for h in redactor.audit_bytes(b"host=LAB-NODE-01", "log.txt")))

    def test_collector_end_to_end_with_ssh_ksoftirqd_and_redaction_before_hashes(self):
        example_path = pathlib.Path(__file__).resolve().parents[1] / "redact-map.example.json"
        with workspace() as root:
            files = {}
            for role in ("source", "server", "agent", "benchmark"):
                p = root / role
                p.write_bytes(role.encode())
                files[role] = p
            manifest = lab.freeze_provenance(root / "provenance", files, "v0.3.3-test")

            def pod(role, node, ip, name=None):
                component = "receiver" if role == "receiver" else role
                labels = {"app.kubernetes.io/name": "capmesh-benchmark" if role == "receiver" else "capmesh-" + role}
                if role == "receiver":
                    labels["app.kubernetes.io/component"] = "receiver"
                return {
                    "metadata": {"name": name or role, "uid": (name or role) + "-uid", "labels": labels},
                    "spec": {
                        "nodeName": node,
                        "hostNetwork": role == "agent",
                        "containers": [{"name": component, "image": "registry.internal.local:5000/org/capmesh:1", "env": []}],
                    },
                    "status": {
                        "phase": "Running",
                        "podIP": ip,
                        "containerStatuses": [{"name": component, "containerID": node + component, "ready": True, "restartCount": 0, "imageID": "sha256:abc"}],
                    },
                }

            pods = [
                pod("server", "lab-node-01", "172.16.10.1"),
                pod("receiver", "lab-node-04", "172.16.20.4"),
                pod("agent", "lab-node-01", "198.51.100.11", "agent-n1"),
                pod("agent", "lab-node-03", "198.51.100.13", "agent-n3"),
                pod("agent", "lab-node-04", "198.51.100.14", "agent-n4"),
            ]
            stage = {"after": False}

            def get(self, resource, name=None, namespace=None):
                if resource == "pods":
                    return {"items": pods}
                if resource == "pod":
                    return next(p for p in pods if p["metadata"]["name"] == name)
                if resource == "node":
                    return {"status": {"nodeInfo": {"kernelVersion": "4.18"}, "capacity": {}}}
                if resource == "daemonsets":
                    return {"items": []}
                raise AssertionError(resource)

            def command(self, args):
                if args == ["config", "current-context"]:
                    return "lab-ctx\n"
                if "--raw" in args:
                    if ":19091/" in args[-1]:
                        return metric_fixture("agent", selected=3 if stage["after"] else 2, cpu=5.0 if stage["after"] else 1.0,
                                              dumpcap_child_cpu=4.0 if stage["after"] else 0.0, dumpcap_active=0)
                    return metric_fixture("server", cpu=3.0 if stage["after"] else 1.0)
                raise AssertionError(args)

            def execute(self, pod_obj, container, args):
                if args[0] == "sha256sum":
                    return manifest["artifacts"]["benchmark" if container == "receiver" else container]["sha256"] + "  /proc/1/exe\n"
                if args[0] == "sh":
                    if "/environ" in args[-1]:
                        return "CAPMESH_CAPTURE_ENGINE=dumpcap\0" if container == "agent" else ""
                    if "/cmdline" in args[-1]:
                        return ""
                    if "CGROUP_VERSION" in args[-1]:
                        # agent: go delta=4.0s, dumpcap child delta=4.0s, cgroup delta=8.05s -> triangle diff=0.05s PASS
                        usage = 9_050_000_000 if (stage["after"] and container == "agent") else (3_000_000_000 if stage["after"] else 1_000_000_000)
                        return cgroup_v1_fixture(usage_ns=usage, user_ticks=500 if stage["after"] else 60, sys_ticks=405 if stage["after"] else 40)
                if args[0] == "cat":
                    return "7\n1500\n"
                if args[0] == "ip":
                    return '[{"ifname":"cali-test","ifindex":7,"mtu":1500,"address":"00:11:22:33:44:04"}]'
                if args[0] == "ethtool":
                    return "Features for bond2:\n"
                raise AssertionError(args)

            def ssh_cmd(self, target, script):
                self.assertEqual(target, "198.51.100.14") if hasattr(self, "assertEqual") else None
                return node_softirq_fixture(
                    softirq_ticks=926167013 if stage["after"] else 926166813,
                    system_ticks=5944911723 if stage["after"] else 5944911323,
                    net_rx=881961802 if stage["after"] else 881661802,
                    ksoftirqd_ticks=150 if stage["after"] else 100,
                    include_ksoftirqd=True,
                )

            # Use dumpcap selection metric in fixture
            orig_metric_fixture = metric_fixture
            def dumpcap_cmd(self, args):
                out = command(self, args)
                return out.replace('engine="afpacket"', 'engine="dumpcap"')

            with mock.patch.object(lab.Collector, "get", get), \
                 mock.patch.object(lab.Collector, "command", dumpcap_cmd), \
                 mock.patch.object(lab.Collector, "exec", execute), \
                 mock.patch.object(lab.Collector, "ssh_command", ssh_cmd):
                collector = lab.Collector(
                    "capmesh", "lab-node-04", "lab-node-03", "dumpcap",
                    root / "provenance/provenance.json", ["bond2"],
                    node_ssh_target="198.51.100.14",
                    redact_map=example_path,
                )
                evidence = root / "ev"
                self.assertTrue(collector.before(evidence))
                stage["after"] = True
                result_path = evidence / "result.json"
                lab.save(result_path, {
                    "runId": "aabbccdd",
                    "gitCommit": "v0.3.3-test",
                    "validity": "complete",
                    "verdict": "PASS",
                    "config": {"captureDisabled": False},
                    "environment": {"runnerNode": "lab-node-03", "captureNodes": ["lab-node-04"]},
                    "receiverSnapshot": {"podIP": "172.16.20.4", "seen": [1023]},
                })
                report = collector.after(evidence, [result_path])
                self.assertEqual(report["status"], "VERIFIED")
                self.assertEqual(report["triangleCheck"]["status"], "PASS")
                self.assertEqual(report["triangleCheck"]["mode"], "dumpcap_triangle")
                self.assertFalse(report["nodeSoftirq"]["isLowerBound"])
                self.assertAlmostEqual(report["nodeSoftirq"]["softirqPlusKsoftirqdCpuSeconds"], 3.0, places=6)
                self.assertEqual(report["redactionAudit"]["status"], "PASS")
                self.assertEqual(report["redactionAudit"]["hits"], 0)
                # Verify redacted result preserves bitset/runId and matches report SHA-256 and SHA256SUMS
                redacted_result = json.loads(result_path.read_text(encoding="utf-8"))
                self.assertEqual(redacted_result["environment"]["runnerNode"], "node-c")
                self.assertEqual(redacted_result["environment"]["captureNodes"], ["node-d"])
                self.assertEqual(redacted_result["receiverSnapshot"]["podIP"], "198.18.20.4")
                self.assertEqual(redacted_result["receiverSnapshot"]["seen"], [1023])
                self.assertEqual(report["results"][0]["sha256"], lab.digest(result_path))
                # Verify SHA256SUMS matches every file on disk
                for line in (evidence / "SHA256SUMS").read_text(encoding="utf-8").splitlines():
                    expected_hash, rel = line.split("  ", 1)
                    self.assertEqual(lab.digest(evidence / rel), expected_hash)


if __name__=="__main__":unittest.main()
