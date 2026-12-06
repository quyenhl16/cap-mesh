"""Unit tests for generate_cfp_charts.py. Python 3.6+ stdlib only."""
import hashlib
import io
import json
import pathlib
import sys
import tarfile
import tempfile
import unittest
import xml.etree.ElementTree as ET

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import generate_cfp_charts as gc


def _make_report(engine, go_cpu, cg_cpu, child_cpu=None, softirq=30.0, ksoftirqd=0.8, status="VERIFIED", tri_status="PASS", audit_hits=0):
    deltas_ag = {"process_cpu_seconds_total": {"status": "known", "value": go_cpu}}
    if child_cpu is not None:
        deltas_ag["capmesh_agent_dumpcap_child_cpu_seconds_total"] = {"status": "known", "value": child_cpu}
        tri = {
            "status": tri_status, "mode": "dumpcap_triangle",
            "absDiffSeconds": abs((cg_cpu - go_cpu) - child_cpu),
            "relErrorPercentOfCgroup": abs((cg_cpu - go_cpu) - child_cpu) / cg_cpu * 100.0,
        }
    else:
        tri = {
            "status": tri_status, "mode": engine,
            "absDiffSeconds": abs(cg_cpu - go_cpu),
            "relErrorPercent": abs(cg_cpu - go_cpu) / max(go_cpu, 0.01) * 100.0,
        }
    rep = {
        "status": status,
        "engine": engine,
        "triangleCheck": tri,
        "redactionAudit": {"hits": audit_hits},
        "deltas": {
            "agent": deltas_ag,
            "server": {
                "process_cpu_seconds_total": {"status": "known", "value": 7.0},
                "capmesh_server_subscriber_drops_total": {"status": "known", "value": 26776 if engine == "b1" else 0},
            },
        },
        "cgroup": {
            "agent": {"status": "known", "cpuSeconds": cg_cpu, "memory": {"totalRssAfterBytes": 45 * 1024 * 1024}},
            "server": {"status": "known", "cpuSeconds": 7.2, "memory": {"totalRssAfterBytes": 80 * 1024 * 1024}},
        },
        "nodeSoftirq": {
            "status": "known", "isLowerBound": False,
            "softirqCpuSeconds": softirq, "ksoftirqdCpuSeconds": ksoftirqd,
            "softirqPlusKsoftirqdCpuSeconds": softirq + ksoftirqd,
            "nodeSystemCpuSeconds": 200.0,
        },
    }
    if engine == "afpacket":
        rep["midRunRings"] = {"maxRingBytes": 67108864}
    return rep


def _make_result(run_id, sent, both, ro, so, drops=0, subs=1, p50=305000000, p99=325000000, fast_both=None):
    sub_list = []
    if subs == 2 and fast_both is not None:
        sub_list.append({"index": 0, "evidence": {"both": {"count": fast_both}, "receiverOnly": {"count": 0}, "subscriberOnly": {"count": 0}, "neither": {"count": 0}}})
        sub_list.append({"index": 1, "evidence": {"both": {"count": both}, "receiverOnly": {"count": ro}, "subscriberOnly": {"count": so}, "neither": {"count": 0}}})
    else:
        for i in range(subs):
            sub_list.append({"index": i, "evidence": {"both": {"count": both}, "receiverOnly": {"count": ro}, "subscriberOnly": {"count": so}, "neither": {"count": 0}}})
    return {
        "runId": run_id,
        "metrics": {"packetsSent": sent, "worstSubscriberLossPercent": 0.0, "latencyP50": p50, "latencyP99": p99},
        "receiverSnapshot": {"telemetry": {"socketDrops": {"value": drops}, "udpRcvbufErrors": {"value": drops}}},
        "subscribers": sub_list,
    }


def _build_synthetic_archive(tmp_dir, tamper_sums=False, bad_report=False):
    files = {}
    files["provenance.json"] = {
        "schemaVersion": 1,
        "sourceLabel": "v0.3.3-test123",
        "artifacts": {k: {"sha256": hashlib.sha256(k.encode()).hexdigest()} for k in ("source", "server", "agent", "benchmark")},
    }
    files["probe-overhead.json"] = {
        "agent": {"maxCpuSeconds": 0.0235, "pairs": 3},
        "server": {"maxCpuSeconds": 0.0230, "pairs": 3},
    }
    # Regression
    files["regression/v033-reg-casec-control/result.json"] = _make_result("aaaa0001", 10000, 10000, 0, 0, drops=0)
    files["regression/v033-reg-casec-control/report.json"] = _make_report("afpacket", 0.5, 0.52)
    files["regression/v033-reg-casec-fault/result.json"] = _make_result("aaaa0002", 10000, 5022, 0, 4978, drops=4978)
    files["regression/v033-reg-casec-fault/report.json"] = _make_report("afpacket", 0.5, 0.52)
    files["regression/v033-reg-caseb1-control/result.json"] = _make_result("aaaa0003", 30000, 30000, 0, 0, subs=2, fast_both=30000)
    files["regression/v033-reg-caseb1-control/report.json"] = _make_report("afpacket", 0.5, 0.52)
    files["regression/v033-reg-caseb1-fault/result.json"] = _make_result("aaaa0004", 30000, 3224, 26776, 0, subs=2, fast_both=30000)
    files["regression/v033-reg-caseb1-fault/report.json"] = _make_report("b1", 0.5, 0.52)

    # Artifacts
    files["artifacts/v033-art-calib/result.json"] = _make_result("bbbb0001", 10000, 10000, 0, 0)
    files["artifacts/v033-art-calib/report.json"] = _make_report("afpacket", 0.5, 0.52)
    files["artifacts/v033-art-casec-fault/result.json"] = _make_result("bbbb0002", 10000, 5024, 0, 4976, drops=4976)
    files["artifacts/v033-art-casec-fault/report.json"] = _make_report("afpacket", 0.5, 0.52)
    files["artifacts/v033-art-caseb1-fault/result.json"] = _make_result("bbbb0003", 30000, 3248, 26752, 0, subs=2, fast_both=30000)
    files["artifacts/v033-art-caseb1-fault/report.json"] = _make_report("b1", 0.5, 0.52)
    files["artifacts/artifacts-summary.json"] = [
        {"job": "v033-art-calib", "subscribers": [{"subscriber": 0, "runId": "bbbb0001", "sent": 10000, "both": 10000, "receiverOnly": 0, "subscriberOnly": 0, "fourWayShaMatch": True, "liveScanMatch": True, "sequenceSetSha256": "11" * 32, "auditHits": 0}]},
        {"job": "v033-art-casec-fault", "subscribers": [{"subscriber": 0, "runId": "bbbb0002", "sent": 10000, "both": 5024, "receiverOnly": 0, "subscriberOnly": 4976, "fourWayShaMatch": True, "liveScanMatch": True, "sequenceSetSha256": "22" * 32, "auditHits": 0}]},
        {"job": "v033-art-caseb1-fault", "subscribers": [
            {"subscriber": 0, "runId": "bbbb0003", "sent": 30000, "both": 30000, "receiverOnly": 0, "subscriberOnly": 0, "fourWayShaMatch": True, "liveScanMatch": True, "sequenceSetSha256": "33" * 32, "auditHits": 0},
            {"subscriber": 1, "runId": "bbbb0003", "sent": 30000, "both": 3248, "receiverOnly": 26752, "subscriberOnly": 0, "fourWayShaMatch": True, "liveScanMatch": True, "sequenceSetSha256": "44" * 32, "auditHits": 0},
        ]},
    ]

    # Tcpdump
    files["tcpdump/tcpdump-summary.json"] = [
        {"job": "v033-td-normal", "captureMethod": "host-cali-veth-tcpdump", "runId": "cccc0001", "sent": 10000, "both": 10000, "receiverOnly": 0, "subscriberOnly": 0, "socketDrops": 0, "udpRcvbufErrors": 0, "tcpdumpStats": {"droppedByKernel": 0}, "fourWayShaMatch": True, "sequenceSetSha256": "55" * 32, "auditHits": 0},
        {"job": "v033-td-casec-1", "captureMethod": "host-cali-veth-tcpdump", "runId": "cccc0002", "sent": 10000, "both": 5024, "receiverOnly": 0, "subscriberOnly": 4976, "socketDrops": 4976, "udpRcvbufErrors": 4976, "tcpdumpStats": {"droppedByKernel": 0}, "fourWayShaMatch": True, "sequenceSetSha256": "66" * 32, "auditHits": 0},
        {"job": "v033-td-casec-2", "captureMethod": "host-cali-veth-tcpdump", "runId": "cccc0003", "sent": 10000, "both": 5025, "receiverOnly": 0, "subscriberOnly": 4975, "socketDrops": 4975, "udpRcvbufErrors": 4975, "tcpdumpStats": {"droppedByKernel": 0}, "fourWayShaMatch": True, "sequenceSetSha256": "77" * 32, "auditHits": 0},
        {"job": "v033-kdebug-normal", "captureMethod": "kubectl-debug-netadmin-custom-root", "runId": "cccc0004", "sent": 5000, "both": 5000, "receiverOnly": 0, "subscriberOnly": 0, "socketDrops": 0, "udpRcvbufErrors": 0, "tcpdumpStats": {"droppedByKernel": 0}, "fourWayShaMatch": True, "sequenceSetSha256": "88" * 32, "auditHits": 0},
    ]

    # Highload (50k, 70k, 100k x 3 blocks)
    hl_rows = []
    net_deltas = []
    for rate, modes in [(50000, ["off", "afpacket", "dumpcap"]), (70000, ["off", "afpacket", "dumpcap"]), (100000, ["off", "afpacket"])]:
        for blk in (1, 2, 3):
            for mode in modes:
                short = {"off": "off", "afpacket": "af", "dumpcap": "dc"}[mode]
                job = "v033-hl-%dk-b%d-%s" % (rate // 1000, blk, short)
                hl_rows.append({"job": job, "rate": rate, "block": blk, "mode": mode})
                sent = rate * 15
                files["highload/%s/result.json" % job] = _make_result("dd%02d%d%s" % (rate // 1000, blk, short[0]), sent, sent, 0, 0, subs=0 if mode == "off" else 2)
                if mode == "off":
                    rep = _make_report("afpacket", 0.02, 0.12, softirq=31.0)
                elif mode == "afpacket":
                    base = {50000: 4.15, 70000: 5.33, 100000: 6.90}[rate]
                    rep = _make_report("afpacket", base, base + 0.11, softirq=32.5, status="INVALID" if (bad_report and rate == 50000 and blk == 1) else "VERIFIED")
                else:
                    go = {50000: 7.82, 70000: 11.17}[rate]
                    ch = {50000: 1.63, 70000: 2.25}[rate]
                    rep = _make_report("dumpcap", go, go + ch + 0.11, child_cpu=ch, softirq=33.0)
                files["highload/%s/report.json" % job] = rep
            for mode in [m for m in modes if m != "off"]:
                net_deltas.append({"rate": rate, "block": blk, "mode": mode, "netSoftirqPlusKsoftirqd": 1.2 if mode == "afpacket" else 1.8})
    files["highload/highload-summary.json"] = {"rows": hl_rows, "netBlockDeltas": net_deltas}

    encoded = {rel: (json.dumps(obj, indent=2, sort_keys=True) + "\n").encode("utf-8") for rel, obj in files.items()}
    sums_lines = []
    for rel in sorted(encoded):
        h = hashlib.sha256(encoded[rel]).hexdigest()
        if tamper_sums and rel == "provenance.json":
            h = "0" * 64
        sums_lines.append("%s  %s" % (h, rel))
    encoded["SHA256SUMS"] = ("\n".join(sums_lines) + "\n").encode("utf-8")

    arc_path = pathlib.Path(tmp_dir) / "test-archive.tar.gz"
    with tarfile.open(str(arc_path), "w:gz") as tf:
        for rel, data in sorted(encoded.items()):
            ti = tarfile.TarInfo(name="capmesh-v0.3.3-ev/" + rel)
            ti.size = len(data)
            tf.addfile(ti, io.BytesIO(data))
    sha = gc.sha256_file(arc_path)
    (pathlib.Path(tmp_dir) / "test-archive.tar.gz.sha256").write_text("%s  test-archive.tar.gz\n" % sha, encoding="utf-8")
    return arc_path, sha


class TestGenerateCFPCharts(unittest.TestCase):
    def test_generate_all_and_validate_svgs_and_math(self):
        with tempfile.TemporaryDirectory() as td:
            arc, sha = _build_synthetic_archive(td)
            out_dir = pathlib.Path(td) / "out"
            manifest = gc.generate_all(arc, out_dir, expected_sha256=sha)
            self.assertEqual(manifest["sourceLabel"], "v0.3.3-test123")
            self.assertEqual(manifest["archiveSha256"], sha)
            self.assertEqual(set(manifest["figures"].keys()), {"fig1-2x2-diagnosis", "fig2-backend-3tier-cpu", "fig3-three-layer-evolution"})

            for name in manifest["figures"]:
                svg_text = (out_dir / (name + ".svg")).read_text(encoding="utf-8")
                root = ET.fromstring(svg_text)
                self.assertTrue(root.tag.endswith("svg"))
                self.assertIn("v0.3.3-test123", svg_text)
                self.assertIn(sha[:12], svg_text)
                self.assertIn(gc.OKABE_ITO["blue"], svg_text)

            f2 = json.loads((out_dir / "fig2-backend-3tier-cpu.data.json").read_text(encoding="utf-8"))
            # 50k: af cgroup=4.26, dc cgroup=9.56 -> ratio ~2.24
            self.assertAlmostEqual(f2["comparisons"]["50k"]["dumpcapOverAfCgroupCpuRatio"], round(9.56 / 4.26, 2), places=2)
            # 70k: af cgroup=5.44, dc cgroup=13.53 -> ratio ~2.49
            self.assertAlmostEqual(f2["comparisons"]["70k"]["dumpcapOverAfCgroupCpuRatio"], round(13.53 / 5.44, 2), places=2)
            self.assertTrue(f2["aggregates"]["100k_afpacket"]["allZeroCaptureLoss"])

    def test_rejects_archive_sha_mismatch(self):
        with tempfile.TemporaryDirectory() as td:
            arc, _ = _build_synthetic_archive(td)
            with self.assertRaises(ValueError):
                gc.load_and_verify_archive(arc, expected_sha256="f" * 64)

    def test_rejects_internal_sha256sums_tamper(self):
        with tempfile.TemporaryDirectory() as td:
            arc, sha = _build_synthetic_archive(td, tamper_sums=True)
            with self.assertRaises(ValueError):
                gc.load_and_verify_archive(arc, expected_sha256=sha)

    def test_rejects_unverified_report(self):
        with tempfile.TemporaryDirectory() as td:
            arc, sha = _build_synthetic_archive(td, bad_report=True)
            with self.assertRaises(ValueError):
                gc.load_and_verify_archive(arc, expected_sha256=sha)


if __name__ == "__main__":
    unittest.main()
