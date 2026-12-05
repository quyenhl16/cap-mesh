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


def metric_fixture(role, selected=2):
    lines = ["process_start_time_seconds 123", "process_cpu_seconds_total 1", "capmesh_server_subscribers 0"]
    lines += [name + " 0" for name in lab.COUNTERS[role]]
    if role == "agent":
        lines += ['capmesh_agent_capture_engine_selections_total{engine="afpacket"} '+str(selected)]
    return "\n".join(lines)+"\n"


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
                    return metric_fixture("agent" if ":19091/" in args[-1] else "server",3 if stage["after"] else 2)
                raise AssertionError(args)
            def execute(self,pod,container,args):
                if args[0]=="sha256sum":return manifest["artifacts"]["benchmark" if container=="receiver" else container]["sha256"]+"  /proc/1/exe\n"
                if args[0]=="sh":
                    return "CAPMESH_CAPTURE_ENGINE=afpacket\0" if "/environ" in args[-1] and container=="agent" else ""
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


if __name__=="__main__":unittest.main()
