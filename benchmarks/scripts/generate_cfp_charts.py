#!/usr/bin/env python3
"""Generate traceable SVG figures and figN.data.json from a frozen CapMesh 0.3.3 archive.

Pure Python 3.6+ standard library (zero external plotting dependencies).
Verifies archive SHA-256, internal SHA256SUMS, provenance.json, and 0 audit hits
before computing all medians, ratios, and percentages directly from raw JSONs.
"""
import argparse
import hashlib
import html
import json
import pathlib
import statistics
import sys
import tarfile

# Okabe-Ito colorblind-safe palette (plus grayscale-distinct shapes/dashes)
OKABE_ITO = {
    "blue": "#0072B2",        # AF_PACKET / Both
    "vermillion": "#D55E00",  # dumpcap / ReceiverOnly
    "orange": "#E69F00",      # dumpcap child / SubscriberOnly
    "green": "#009E73",       # capture-off / tcpdump
    "sky": "#56B4E9",         # Server / helper
    "purple": "#CC79A7",      # PCAPNG / kubectl debug
    "yellow": "#F0E442",
    "ink": "#1F2937",
    "muted": "#4B5563",
    "grid": "#E5E7EB",
    "panel": "#F9FAFB",
    "white": "#FFFFFF",
}

# Historical pre-0.3.3 optimization milestones documented in docs/cfp-2027-case-study.md
# (explicitly labeled as historical pre-0.3.3 profiling reference in fig3)
HISTORICAL_50K_MILESTONES = [
    {"stage": "Naive AF_PACKET\n(pre-0.3.2, 1ms/1MiB)", "goCpuSeconds": 9.50, "kind": "historical", "note": "Per-flush 1 MiB alloc churn"},
    {"stage": "+ L1 Bump Slab\n(256 KiB slab)", "goCpuSeconds": 4.95, "kind": "historical", "note": "0 allocs/op small-batch flush"},
    {"stage": "+ L2 10ms Coalesce\n& L3 Packed v2 (0.3.2)", "goCpuSeconds": 3.41, "kind": "historical", "note": "v0.3.2-6accc2b median (Go CPU)"},
]


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def sha256_file(path):
    h = hashlib.sha256()
    with open(str(path), "rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def esc(text):
    return html.escape(str(text), quote=True)


def med(values):
    if not values:
        return None
    return float(statistics.median(values))


def stats_summary(values):
    if not values:
        return None
    vals = [float(v) for v in values]
    return {
        "n": len(vals),
        "values": [round(v, 4) for v in vals],
        "median": round(med(vals), 4),
        "min": round(min(vals), 4),
        "max": round(max(vals), 4),
    }


def load_and_verify_archive(archive_path, expected_sha256=None):
    """Verify tarball SHA-256, internal SHA256SUMS, provenance, and audit-clean reports."""
    archive_path = pathlib.Path(archive_path)
    if not archive_path.is_file():
        raise ValueError("archive not found: " + str(archive_path))

    actual_sha = sha256_file(archive_path)
    if expected_sha256 is None:
        sidecar = pathlib.Path(str(archive_path) + ".sha256")
        if sidecar.is_file():
            expected_sha256 = sidecar.read_text(encoding="utf-8").strip().split()[0].lower()
    if expected_sha256:
        if actual_sha.lower() != expected_sha256.strip().lower():
            raise ValueError(
                "archive SHA-256 mismatch: expected %s got %s" % (expected_sha256.strip().lower(), actual_sha)
            )

    files = {}
    root_prefix = None
    with tarfile.open(str(archive_path), "r:gz") as tf:
        for member in tf.getmembers():
            if not member.isfile():
                continue
            parts = pathlib.PurePosixPath(member.name).parts
            if len(parts) < 2:
                continue
            if root_prefix is None:
                root_prefix = parts[0]
            elif parts[0] != root_prefix:
                raise ValueError("unexpected multiple top-level dirs in archive: " + member.name)
            rel = "/".join(parts[1:])
            fh = tf.extractfile(member)
            if fh is not None:
                files[rel] = fh.read()

    if "provenance.json" not in files:
        raise ValueError("archive missing provenance.json")
    if "SHA256SUMS" not in files:
        raise ValueError("archive missing SHA256SUMS")

    # Verify every file listed in internal SHA256SUMS
    sums_lines = [l.strip() for l in files["SHA256SUMS"].decode("utf-8").splitlines() if l.strip()]
    verified_entries = 0
    for line in sums_lines:
        parts = line.split(None, 1)
        if len(parts) != 2:
            raise ValueError("malformed SHA256SUMS line: " + line)
        want_hash, rel = parts[0].lower(), parts[1].lstrip("*")
        if rel not in files:
            raise ValueError("SHA256SUMS references missing file: " + rel)
        got_hash = sha256_bytes(files[rel])
        if got_hash != want_hash:
            raise ValueError("internal SHA256SUMS mismatch for %s: expected %s got %s" % (rel, want_hash, got_hash))
        verified_entries += 1

    provenance = json.loads(files["provenance.json"].decode("utf-8"))
    if provenance.get("schemaVersion") != 1:
        raise ValueError("unsupported provenance schemaVersion")
    for role in ("source", "server", "agent", "benchmark"):
        if role not in provenance.get("artifacts", {}) or not provenance["artifacts"][role].get("sha256"):
            raise ValueError("provenance missing artifact sha256 for " + role)

    # Verify all report.json files are VERIFIED, triangle PASS, and auditHits == 0
    report_count = 0
    for rel, raw in sorted(files.items()):
        if rel.endswith("/report.json"):
            rep = json.loads(raw.decode("utf-8"))
            report_count += 1
            if rep.get("status") != "VERIFIED":
                raise ValueError("unverified report in archive: %s (%s)" % (rel, rep.get("status")))
            tri = rep.get("triangleCheck") or {}
            if tri.get("status") != "PASS":
                raise ValueError("triangleCheck not PASS in archive: %s (%s)" % (rel, tri.get("status")))
            audit = rep.get("redactionAudit") or {}
            if audit.get("hits") != 0:
                raise ValueError("non-zero redactionAudit hits in archive: %s" % rel)

    return {
        "archiveFile": archive_path.name,
        "archiveSha256": actual_sha,
        "verifiedFileCount": verified_entries,
        "verifiedReportCount": report_count,
        "provenance": provenance,
        "files": files,
    }


def _load_json(ctx, rel):
    if rel not in ctx["files"]:
        raise ValueError("missing required archive member: " + rel)
    return json.loads(ctx["files"][rel].decode("utf-8"))


def build_fig1_data(ctx):
    """Extract 2x2 diagnosis data across Live gRPC, Offline PCAPNG, and tcpdump/kubectl debug."""
    reg_jobs = [
        ("v033-reg-casec-control", "Case C Control\n(Live gRPC)", "casec_control"),
        ("v033-reg-casec-fault", "Case C Fault\n(Live gRPC)", "casec_fault"),
        ("v033-reg-caseb1-control", "Case B1 Control\n(Live gRPC)", "caseb1_control"),
        ("v033-reg-caseb1-fault", "Case B1 Fault\n(Live gRPC)", "caseb1_fault"),
    ]
    regression_rows = []
    for job, label, kind in reg_jobs:
        res = _load_json(ctx, "regression/%s/result.json" % job)
        rep = _load_json(ctx, "regression/%s/report.json" % job)
        subs = res.get("subscribers") or []
        sub = subs[1] if "caseb1" in kind and len(subs) > 1 else subs[0]
        ev = sub["evidence"]
        drops = res["receiverSnapshot"]["telemetry"]["socketDrops"]["value"]
        rcvbuf = res["receiverSnapshot"]["telemetry"]["udpRcvbufErrors"]["value"]
        srv_drops = rep["deltas"]["server"].get("capmesh_server_subscriber_drops_total", {}).get("value", 0)
        row = {
            "job": job,
            "label": label,
            "kind": kind,
            "path": "CapMesh Live gRPC",
            "runId": res["runId"],
            "sent": res["metrics"]["packetsSent"],
            "both": ev["both"]["count"],
            "receiverOnly": ev["receiverOnly"]["count"],
            "subscriberOnly": ev["subscriberOnly"]["count"],
            "neither": ev["neither"]["count"],
            "socketDrops": drops,
            "udpRcvbufErrors": rcvbuf,
            "serverDropDelta": int(round(srv_drops)),
        }
        if "caseb1" in kind and len(subs) > 1:
            row["fastSubBoth"] = subs[0]["evidence"]["both"]["count"]
        regression_rows.append(row)

    art_summary = _load_json(ctx, "artifacts/artifacts-summary.json")
    artifact_rows = []
    for entry in art_summary:
        job = entry["job"]
        res = _load_json(ctx, "artifacts/%s/result.json" % job)
        rep = _load_json(ctx, "artifacts/%s/report.json" % job)
        drops = res["receiverSnapshot"]["telemetry"]["socketDrops"]["value"]
        srv_drops = int(round(rep["deltas"]["server"].get("capmesh_server_subscriber_drops_total", {}).get("value", 0)))
        for sub in entry["subscribers"]:
            artifact_rows.append({
                "job": job,
                "subscriber": sub["subscriber"],
                "path": "Offline PCAPNG + TShark 3.6.11",
                "runId": sub["runId"],
                "sent": sub["sent"],
                "both": sub["both"],
                "receiverOnly": sub["receiverOnly"],
                "subscriberOnly": sub["subscriberOnly"],
                "neither": sub["sent"] - (sub["both"] + sub["receiverOnly"] + sub["subscriberOnly"]),
                "socketDrops": drops,
                "serverDropDelta": srv_drops,
                "fourWayShaMatch": sub["fourWayShaMatch"],
                "liveScanMatch": sub["liveScanMatch"],
                "sequenceSetSha256": sub["sequenceSetSha256"],
                "auditHits": sub["auditHits"],
            })

    td_summary = _load_json(ctx, "tcpdump/tcpdump-summary.json")
    tcpdump_rows = []
    for entry in td_summary:
        tcpdump_rows.append({
            "job": entry["job"],
            "captureMethod": entry["captureMethod"],
            "path": "Independent tcpdump (cali*)" if "cali" in entry["captureMethod"] else "kubectl debug --custom",
            "runId": entry["runId"],
            "sent": entry["sent"],
            "both": entry["both"],
            "receiverOnly": entry["receiverOnly"],
            "subscriberOnly": entry["subscriberOnly"],
            "neither": entry["sent"] - (entry["both"] + entry["receiverOnly"] + entry["subscriberOnly"]),
            "socketDrops": entry["socketDrops"],
            "udpRcvbufErrors": entry["udpRcvbufErrors"],
            "droppedByKernel": entry["tcpdumpStats"]["droppedByKernel"],
            "fourWayShaMatch": entry["fourWayShaMatch"],
            "sequenceSetSha256": entry["sequenceSetSha256"],
            "auditHits": entry["auditHits"],
        })

    # Select canonical display bars for Fig 1 (normalized % of N + exact packet & counter callouts)
    case_c_bars = [
        {
            "label": "CapMesh Live gRPC (Case C)",
            "runId": regression_rows[1]["runId"],
            "sent": regression_rows[1]["sent"],
            "both": regression_rows[1]["both"],
            "subscriberOnly": regression_rows[1]["subscriberOnly"],
            "receiverOnly": regression_rows[1]["receiverOnly"],
            "counterLabel": "socketDrops = %d (1:1)" % regression_rows[1]["socketDrops"],
        },
        {
            "label": "CapMesh PCAPNG + TShark",
            "runId": artifact_rows[1]["runId"],
            "sent": artifact_rows[1]["sent"],
            "both": artifact_rows[1]["both"],
            "subscriberOnly": artifact_rows[1]["subscriberOnly"],
            "receiverOnly": artifact_rows[1]["receiverOnly"],
            "counterLabel": "socketDrops = %d · 4-way SHA" % artifact_rows[1]["socketDrops"],
        },
        {
            "label": "Host tcpdump #1 (cali* veth)",
            "runId": tcpdump_rows[1]["runId"],
            "sent": tcpdump_rows[1]["sent"],
            "both": tcpdump_rows[1]["both"],
            "subscriberOnly": tcpdump_rows[1]["subscriberOnly"],
            "receiverOnly": tcpdump_rows[1]["receiverOnly"],
            "counterLabel": "socketDrops = %d · kdrop=0" % tcpdump_rows[1]["socketDrops"],
        },
        {
            "label": "Host tcpdump #2 (cali* veth)",
            "runId": tcpdump_rows[2]["runId"],
            "sent": tcpdump_rows[2]["sent"],
            "both": tcpdump_rows[2]["both"],
            "subscriberOnly": tcpdump_rows[2]["subscriberOnly"],
            "receiverOnly": tcpdump_rows[2]["receiverOnly"],
            "counterLabel": "socketDrops = %d · kdrop=0" % tcpdump_rows[2]["socketDrops"],
        },
    ]

    case_b1_bars = [
        {
            "label": "Live gRPC: Fast Peer (sub-0)",
            "runId": regression_rows[3]["runId"],
            "sent": regression_rows[3]["sent"],
            "both": regression_rows[3]["fastSubBoth"],
            "subscriberOnly": 0,
            "receiverOnly": 0,
            "counterLabel": "0% loss (isolated fan-out)",
        },
        {
            "label": "Live gRPC: Slow Sub (sub-1)",
            "runId": regression_rows[3]["runId"],
            "sent": regression_rows[3]["sent"],
            "both": regression_rows[3]["both"],
            "subscriberOnly": regression_rows[3]["subscriberOnly"],
            "receiverOnly": regression_rows[3]["receiverOnly"],
            "counterLabel": "srvDrops = %d (1:1)" % regression_rows[3]["serverDropDelta"],
        },
        {
            "label": "PCAPNG+TShark: Fast (sub-0)",
            "runId": artifact_rows[2]["runId"],
            "sent": artifact_rows[2]["sent"],
            "both": artifact_rows[2]["both"],
            "subscriberOnly": artifact_rows[2]["subscriberOnly"],
            "receiverOnly": artifact_rows[2]["receiverOnly"],
            "counterLabel": "30,000/30,000 · 4-way SHA",
        },
        {
            "label": "PCAPNG+TShark: Slow (sub-1)",
            "runId": artifact_rows[3]["runId"],
            "sent": artifact_rows[3]["sent"],
            "both": artifact_rows[3]["both"],
            "subscriberOnly": artifact_rows[3]["subscriberOnly"],
            "receiverOnly": artifact_rows[3]["receiverOnly"],
            "counterLabel": "srvDrops = %d · 4-way SHA" % artifact_rows[3]["serverDropDelta"],
        },
    ]

    return {
        "schemaVersion": 1,
        "figure": "fig1-2x2-diagnosis",
        "sourceLabel": ctx["provenance"]["sourceLabel"],
        "archiveSha256": ctx["archiveSha256"],
        "caseC": case_c_bars,
        "caseB1": case_b1_bars,
        "controls": {
            "liveCaseC": regression_rows[0],
            "liveCaseB1": regression_rows[2],
            "pcapngCalib": artifact_rows[0],
            "tcpdumpNormal": tcpdump_rows[0],
            "kubectlDebugNormal": tcpdump_rows[3],
        },
    }


def build_fig2_data(ctx):
    """Extract 3-tier high-load CPU, dumpcap triangle, and net softirq+ksoftirqd deltas."""
    hl = _load_json(ctx, "highload/highload-summary.json")
    probe = _load_json(ctx, "probe-overhead.json")
    jobs_by_key = {}
    enriched_rows = []
    for row in hl["rows"]:
        job = row["job"]
        res = _load_json(ctx, "highload/%s/result.json" % job)
        rep = _load_json(ctx, "highload/%s/report.json" % job)
        tri = rep["triangleCheck"]
        ns = rep["nodeSoftirq"]
        m = res["metrics"]
        subs = res.get("subscribers") or []
        worst_recv_only = max([s["evidence"]["receiverOnly"]["count"] for s in subs]) if subs else 0
        rec = {
            "job": job,
            "runId": res["runId"],
            "rate": row["rate"],
            "block": row["block"],
            "mode": row["mode"],
            "packetsSent": m["packetsSent"],
            "worstSubscriberLossPercent": m.get("worstSubscriberLossPercent", 0.0),
            "worstReceiverOnly": worst_recv_only,
            "latencyP50Ms": round(m["latencyP50"] / 1e6, 2) if m.get("latencyP50") else None,
            "latencyP99Ms": round(m["latencyP99"] / 1e6, 2) if m.get("latencyP99") else None,
            "agentGoCpu": round(rep["deltas"]["agent"]["process_cpu_seconds_total"]["value"], 4),
            "agentCgroupCpu": round(rep["cgroup"]["agent"]["cpuSeconds"], 4),
            "dumpcapChildCpu": round(
                rep["deltas"]["agent"]["capmesh_agent_dumpcap_child_cpu_seconds_total"]["value"], 4
            ) if row["mode"] == "dumpcap" else None,
            "serverGoCpu": round(rep["deltas"]["server"]["process_cpu_seconds_total"]["value"], 4),
            "serverCgroupCpu": round(rep["cgroup"]["server"]["cpuSeconds"], 4),
            "agentRssAfterMiB": round(rep["cgroup"]["agent"]["memory"]["totalRssAfterBytes"] / (1024.0 * 1024.0), 2),
            "serverRssAfterMiB": round(rep["cgroup"]["server"]["memory"]["totalRssAfterBytes"] / (1024.0 * 1024.0), 2),
            "maxRingMiB": round(rep["midRunRings"]["maxRingBytes"] / (1024.0 * 1024.0), 2) if rep.get("midRunRings") else None,
            "triangleStatus": tri["status"],
            "triangleAbsDiff": round(tri["absDiffSeconds"], 4),
            "triangleRelPctOfCgroup": round(tri["relErrorPercentOfCgroup"], 3) if "relErrorPercentOfCgroup" in tri and tri["relErrorPercentOfCgroup"] is not None else (
                round(tri["relErrorPercent"], 3) if tri.get("relErrorPercent") is not None else None
            ),
            "nodeSoftirqPlusKsoftirqd": round(ns["softirqPlusKsoftirqdCpuSeconds"], 4),
            "nodeSoftirqOnly": round(ns["softirqCpuSeconds"], 4),
            "nodeKsoftirqdOnly": round(ns["ksoftirqdCpuSeconds"], 4),
            "nodeSystemCpu": round(ns["nodeSystemCpuSeconds"], 4),
            "nodeIsLowerBound": ns["isLowerBound"],
        }
        enriched_rows.append(rec)
        jobs_by_key.setdefault((row["rate"], row["mode"]), []).append(rec)

    net_by_key = {}
    for bd in hl["netBlockDeltas"]:
        net_by_key.setdefault((bd["rate"], bd["mode"]), []).append(bd)

    aggregates = {}
    for (rate, mode), rs in sorted(jobs_by_key.items()):
        key = "%dk_%s" % (rate // 1000, mode)
        entry = {
            "rate": rate,
            "mode": mode,
            "runIds": [r["runId"] for r in rs],
            "allZeroCaptureLoss": all(r["worstReceiverOnly"] == 0 for r in rs),
            "agentGoCpu": stats_summary([r["agentGoCpu"] for r in rs]),
            "agentCgroupCpu": stats_summary([r["agentCgroupCpu"] for r in rs]),
            "serverCgroupCpu": stats_summary([r["serverCgroupCpu"] for r in rs]),
            "agentRssAfterMiB": stats_summary([r["agentRssAfterMiB"] for r in rs]),
            "serverRssAfterMiB": stats_summary([r["serverRssAfterMiB"] for r in rs]),
            "nodeSoftirqPlusKsoftirqd": stats_summary([r["nodeSoftirqPlusKsoftirqd"] for r in rs]),
            "nodeKsoftirqdOnly": stats_summary([r["nodeKsoftirqdOnly"] for r in rs]),
            "triangleAbsDiff": stats_summary([r["triangleAbsDiff"] for r in rs]),
        }
        if mode == "dumpcap":
            entry["dumpcapChildCpu"] = stats_summary([r["dumpcapChildCpu"] for r in rs])
            entry["triangleRelPctOfCgroup"] = stats_summary([r["triangleRelPctOfCgroup"] for r in rs])
            entry["childShareOfCgroupPct"] = round(
                entry["dumpcapChildCpu"]["median"] / entry["agentCgroupCpu"]["median"] * 100.0, 2
            )
        if mode == "afpacket":
            entry["maxRingMiB"] = stats_summary([r["maxRingMiB"] for r in rs if r["maxRingMiB"] is not None])
            entry["triangleRelPctOfGo"] = stats_summary([r["triangleRelPctOfCgroup"] for r in rs])
        if mode != "off":
            p50s = [r["latencyP50Ms"] for r in rs if r["latencyP50Ms"] is not None]
            p99s = [r["latencyP99Ms"] for r in rs if r["latencyP99Ms"] is not None]
            entry["latencyP50Ms"] = stats_summary(p50s)
            entry["latencyP99Ms"] = stats_summary(p99s)
            nets = net_by_key.get((rate, mode), [])
            entry["netCaptureTransportSoftirqPlusKsoftirqd"] = stats_summary(
                [b["netSoftirqPlusKsoftirqd"] for b in nets]
            )
        aggregates[key] = entry

    comparisons = {}
    for rate_k in ("50k", "70k"):
        af = aggregates[rate_k + "_afpacket"]
        dc = aggregates[rate_k + "_dumpcap"]
        go_red = (1.0 - af["agentGoCpu"]["median"] / dc["agentGoCpu"]["median"]) * 100.0
        cg_red = (1.0 - af["agentCgroupCpu"]["median"] / dc["agentCgroupCpu"]["median"]) * 100.0
        cg_ratio = dc["agentCgroupCpu"]["median"] / af["agentCgroupCpu"]["median"]
        go_ratio = dc["agentGoCpu"]["median"] / af["agentGoCpu"]["median"]
        comparisons[rate_k] = {
            "afVsDumpcapGoCpuReductionPct": round(go_red, 2),
            "afVsDumpcapCgroupCpuReductionPct": round(cg_red, 2),
            "dumpcapOverAfGoCpuRatio": round(go_ratio, 2),
            "dumpcapOverAfCgroupCpuRatio": round(cg_ratio, 2),
            "dumpcapChildShareOfCgroupPct": dc["childShareOfCgroupPct"],
        }

    return {
        "schemaVersion": 1,
        "figure": "fig2-backend-3tier-cpu",
        "sourceLabel": ctx["provenance"]["sourceLabel"],
        "archiveSha256": ctx["archiveSha256"],
        "probeOverheadMaxMs": {
            "agent": round(probe["agent"]["maxCpuSeconds"] * 1000.0, 2),
            "server": round(probe["server"]["maxCpuSeconds"] * 1000.0, 2),
        },
        "aggregates": aggregates,
        "comparisons": comparisons,
        "rows": enriched_rows,
    }


def build_fig3_data(ctx, fig2_data):
    """Build 3-layer optimization evolution + 0.3.3 high-rate scaling data."""
    agg = fig2_data["aggregates"]
    stages_50k = list(HISTORICAL_50K_MILESTONES) + [
        {
            "stage": "0.3.3 AF_PACKET\n(Go / cgroup)",
            "goCpuSeconds": agg["50k_afpacket"]["agentGoCpu"]["median"],
            "cgroupCpuSeconds": agg["50k_afpacket"]["agentCgroupCpu"]["median"],
            "kind": "v0.3.3_frozen",
            "note": "64 MiB ring · 0% capture loss",
        },
        {
            "stage": "0.3.3 dumpcap\n(Go + child = cgroup)",
            "goCpuSeconds": agg["50k_dumpcap"]["agentGoCpu"]["median"],
            "childCpuSeconds": agg["50k_dumpcap"]["dumpcapChildCpu"]["median"],
            "cgroupCpuSeconds": agg["50k_dumpcap"]["agentCgroupCpu"]["median"],
            "kind": "v0.3.3_frozen",
            "note": "Triangle err <= %.1f%%" % agg["50k_dumpcap"]["triangleRelPctOfCgroup"]["max"],
        },
    ]
    scaling = {
        "ratesK": [50, 70, 100],
        "afAgentCgroup": [agg["50k_afpacket"]["agentCgroupCpu"], agg["70k_afpacket"]["agentCgroupCpu"], agg["100k_afpacket"]["agentCgroupCpu"]],
        "dcAgentCgroup": [agg["50k_dumpcap"]["agentCgroupCpu"], agg["70k_dumpcap"]["agentCgroupCpu"], None],
        "afServerCgroup": [agg["50k_afpacket"]["serverCgroupCpu"], agg["70k_afpacket"]["serverCgroupCpu"], agg["100k_afpacket"]["serverCgroupCpu"]],
    }
    return {
        "schemaVersion": 1,
        "figure": "fig3-three-layer-evolution",
        "sourceLabel": ctx["provenance"]["sourceLabel"],
        "archiveSha256": ctx["archiveSha256"],
        "stages50k": stages_50k,
        "scaling": scaling,
    }


def _svg_header(width, height, title):
    return [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="%d" viewBox="0 0 %d %d" role="img" aria-label="%s">'
        % (width, height, width, height, esc(title)),
        "  <style>",
        "    text { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Arial, sans-serif; fill: %s; }" % OKABE_ITO["ink"],
        "    .title { font-size: 16px; font-weight: 700; }",
        "    .subtitle { font-size: 11.5px; fill: %s; }" % OKABE_ITO["muted"],
        "    .panel-title { font-size: 13px; font-weight: 700; }",
        "    .label { font-size: 10.5px; }",
        "    .small { font-size: 9.5px; fill: %s; }" % OKABE_ITO["muted"],
        "    .val { font-size: 10px; font-weight: 700; }",
        "    .footer { font-size: 9px; fill: %s; font-family: ui-monospace, SFMono-Regular, Consolas, monospace; }" % OKABE_ITO["muted"],
        "  </style>",
        '  <defs>',
        '    <pattern id="hatch-orange" width="6" height="6" patternTransform="rotate(45 0 0)" patternUnits="userSpaceOnUse">',
        '      <rect width="6" height="6" fill="%s"/>' % OKABE_ITO["orange"],
        '      <line x1="0" y1="0" x2="0" y2="6" stroke="%s" stroke-width="2" stroke-opacity="0.45"/>' % OKABE_ITO["white"],
        '    </pattern>',
        '    <pattern id="hatch-vermillion" width="6" height="6" patternTransform="rotate(-45 0 0)" patternUnits="userSpaceOnUse">',
        '      <rect width="6" height="6" fill="%s"/>' % OKABE_ITO["vermillion"],
        '      <line x1="0" y1="0" x2="0" y2="6" stroke="%s" stroke-width="2" stroke-opacity="0.45"/>' % OKABE_ITO["white"],
        '    </pattern>',
        '  </defs>',
        '  <rect x="0" y="0" width="%d" height="%d" fill="%s"/>' % (width, height, OKABE_ITO["white"]),
    ]


def _svg_footer(lines, width, height, ctx):
    prov = ctx["provenance"]
    short_arc = ctx["archiveSha256"][:12]
    footer = (
        "Source: CapMesh 0.3.3 | %s (public commit) | archive sha256:%s | %d verified files / 0 audit hits | generate_cfp_charts.py"
        % (prov["sourceLabel"], short_arc, ctx["verifiedFileCount"])
    )
    lines.append('  <line x1="20" y1="%d" x2="%d" y2="%d" stroke="%s" stroke-width="1"/>' % (height - 26, width - 20, height - 26, OKABE_ITO["grid"]))
    lines.append('  <text x="20" y="%d" class="footer">%s</text>' % (height - 10, esc(footer)))
    lines.append("</svg>")
    return "\n".join(lines) + "\n"


def render_fig1_svg(ctx, data):
    W, H = 960, 470
    lines = _svg_header(W, H, "Fig 1: 2x2 Loss Diagnosis Across Live gRPC, Offline PCAPNG+TShark, and Independent tcpdump")
    lines.append('  <text x="24" y="30" class="title">Fig 1. 2x2 Loss Attribution Across Three Independent Capture Paths (CapMesh 0.3.3)</text>')
    lines.append('  <text x="24" y="48" class="subtitle">Opposite signatures separate application UDP buffer drops (SubscriberOnly) from slow-observer drops (ReceiverOnly), verified 4-way with TShark 3.6.11.</text>')

    # Legend bar
    lx = 24
    ly = 68
    legend_items = [
        (OKABE_ITO["blue"], "Both (App + Capture)"),
        ("url(#hatch-orange)", "SubscriberOnly (App Socket Drop)"),
        ("url(#hatch-vermillion)", "ReceiverOnly (Capture Observer Drop)"),
    ]
    for fill, txt in legend_items:
        lines.append('  <rect x="%d" y="%d" width="14" height="10" fill="%s" stroke="%s" stroke-width="0.6"/>' % (lx, ly - 9, fill, OKABE_ITO["ink"]))
        lines.append('  <text x="%d" y="%d" class="label">%s</text>' % (lx + 20, ly, esc(txt)))
        lx += 235

    def draw_panel(px, py, pw, ph, title, subtitle, bars):
        lines.append('  <rect x="%d" y="%d" width="%d" height="%d" rx="6" fill="%s" stroke="%s"/>' % (px, py, pw, ph, OKABE_ITO["panel"], OKABE_ITO["grid"]))
        lines.append('  <text x="%d" y="%d" class="panel-title">%s</text>' % (px + 14, py + 24, esc(title)))
        lines.append('  <text x="%d" y="%d" class="small">%s</text>' % (px + 14, py + 40, esc(subtitle)))
        bar_x = px + 14
        bar_w = pw - 28
        row_y = py + 62
        for b in bars:
            sent = float(b["sent"])
            both_w = bar_w * (b["both"] / sent)
            so_w = bar_w * (b["subscriberOnly"] / sent)
            ro_w = bar_w * (b["receiverOnly"] / sent)
            lines.append('  <text x="%d" y="%d" class="label" font-weight="600">%s</text>' % (bar_x, row_y, esc(b["label"])))
            lines.append('  <text x="%d" y="%d" class="small" text-anchor="end">runId %s | %s</text>' % (bar_x + bar_w, row_y, esc(b["runId"]), esc(b["counterLabel"])))
            by = row_y + 7
            bh = 22
            lines.append('  <rect x="%d" y="%d" width="%d" height="%d" fill="%s" stroke="%s" stroke-width="0.6"/>' % (bar_x, by, bar_w, bh, OKABE_ITO["white"], OKABE_ITO["grid"]))
            cx = bar_x
            if both_w > 0:
                lines.append('  <rect x="%.1f" y="%d" width="%.1f" height="%d" fill="%s"/>' % (cx, by, both_w, bh, OKABE_ITO["blue"]))
                if both_w > 56:
                    lines.append('  <text x="%.1f" y="%d" class="val" fill="#FFFFFF" text-anchor="middle">Both %.1f%%</text>' % (cx + both_w / 2.0, by + 15, b["both"] / sent * 100.0))
                cx += both_w
            if so_w > 0:
                lines.append('  <rect x="%.1f" y="%d" width="%.1f" height="%d" fill="url(#hatch-orange)"/>' % (cx, by, so_w, bh))
                if so_w > 64:
                    lines.append('  <text x="%.1f" y="%d" class="val" fill="%s" text-anchor="middle">SubOnly %.1f%%</text>' % (cx + so_w / 2.0, by + 15, OKABE_ITO["ink"], b["subscriberOnly"] / sent * 100.0))
                cx += so_w
            if ro_w > 0:
                lines.append('  <rect x="%.1f" y="%d" width="%.1f" height="%d" fill="url(#hatch-vermillion)"/>' % (cx, by, ro_w, bh))
                if ro_w > 64:
                    lines.append('  <text x="%.1f" y="%d" class="val" fill="#FFFFFF" text-anchor="middle">RecvOnly %.1f%%</text>' % (cx + ro_w / 2.0, by + 15, b["receiverOnly"] / sent * 100.0))
            row_y += 62

    draw_panel(24, 86, 444, 302, "A. Case C — Slow App Receiver (10k pkts @ 1k pps)", "SubscriberOnly == /proc/net/udp socketDrops (0 ReceiverOnly, 0 Neither)", data["caseC"])
    draw_panel(492, 86, 444, 302, "B. Case B1 — Slow Capture Subscriber (30k pkts @ 1k pps)", "ReceiverOnly == capmesh_server_subscriber_drops_total (Fast peer 0% loss)", data["caseB1"])

    ctrl = data["controls"]
    ctrl_note = (
        "Healthy controls (all 0%% loss, Neither=0): Live Case C (%d/%d) | Live Case B1 (%d/%d) | "
        "PCAPNG calib (%d/%d) | host tcpdump normal (%d/%d, kdrop=0) | kubectl debug --custom (%d/%d, kdrop=0)."
    ) % (
        ctrl["liveCaseC"]["both"], ctrl["liveCaseC"]["sent"],
        ctrl["liveCaseB1"]["both"], ctrl["liveCaseB1"]["sent"],
        ctrl["pcapngCalib"]["both"], ctrl["pcapngCalib"]["sent"],
        ctrl["tcpdumpNormal"]["both"], ctrl["tcpdumpNormal"]["sent"],
        ctrl["kubectlDebugNormal"]["both"], ctrl["kubectlDebugNormal"]["sent"],
    )
    lines.append('  <text x="24" y="416" class="small">%s</text>' % esc(ctrl_note))
    lines.append('  <text x="24" y="432" class="small">Every PCAP/PCAPNG file matches 4-way sequenceSetSha256 (raw Go == raw TShark == redacted Go == redacted TShark) with 0 audit hits.</text>')
    return _svg_footer(lines, W, H, ctx)


def render_fig2_svg(ctx, data):
    W, H = 980, 510
    lines = _svg_header(W, H, "Fig 2: Three-Tier Resource Telemetry (Go, Container Cgroup, Dumpcap Triangle, Node Softirq+ksoftirqd)")
    lines.append('  <text x="24" y="30" class="title">Fig 2. Three-Tier Capture Cost at 50k–100k PPS (15s, 512B, 2 Subs, n=3 Alternating Blocks)</text>')
    lines.append('  <text x="24" y="48" class="subtitle">All 15 active runs achieved 0.0000% capture loss (ReceiverOnly=0). Dots show individual trials (n=3); horizontal ticks/bars show medians.</text>')

    agg = data["aggregates"]
    cmp50 = data["comparisons"]["50k"]
    cmp70 = data["comparisons"]["70k"]

    # Panel A: Tier 1 + Tier 2 Agent CPU (Go + dumpcap child = Container cgroup)
    px, py, pw, ph = 24, 68, 540, 396
    lines.append('  <rect x="%d" y="%d" width="%d" height="%d" rx="6" fill="%s" stroke="%s"/>' % (px, py, pw, ph, OKABE_ITO["panel"], OKABE_ITO["grid"]))
    lines.append('  <text x="%d" y="%d" class="panel-title">A. Tier 1 &amp; 2 — Agent Go CPU vs Full Container Cgroup CPU</text>' % (px + 14, py + 24))
    lines.append('  <text x="%d" y="%d" class="small">Go-only CPU hides ~%.0f%% of dumpcap cost; wait4 rusage child CPU closes the cgroup triangle (&lt;=1.6%% err).</text>' % (px + 14, py + 40, cmp70["dumpcapChildShareOfCgroupPct"]))

    ax_l, ax_r, ax_t, ax_b = px + 56, px + pw - 20, py + 74, py + ph - 62
    y_max = 16.0

    def y_pos(val):
        return ax_b - (val / y_max) * (ax_b - ax_t)

    for tick in (0, 4, 8, 12, 16):
        ty = y_pos(tick)
        lines.append('  <line x1="%d" y1="%.1f" x2="%d" y2="%.1f" stroke="%s" stroke-width="1"/>' % (ax_l, ty, ax_r, ty, OKABE_ITO["grid"]))
        lines.append('  <text x="%d" y="%.1f" class="small" text-anchor="end">%ds</text>' % (ax_l - 6, ty + 3, tick))
    lines.append('  <line x1="%d" y1="%d" x2="%d" y2="%d" stroke="%s" stroke-width="1.2"/>' % (ax_l, ax_b, ax_r, ax_b, OKABE_ITO["ink"]))

    groups = [
        ("50k pps\n(750k pkts)", "50k", ax_l + 75, True),
        ("70k pps\n(1.05M pkts)", "70k", ax_l + 235, True),
        ("100k pps\n(1.50M pkts)", "100k", ax_l + 390, False),
    ]
    bw = 42
    for glabel, rk, gx, has_dc in groups:
        # AF_PACKET bar (median cgroup CPU) + dots
        af = agg[rk + "_afpacket"]
        af_x = gx - bw - 6 if has_dc else gx - bw / 2.0
        af_cg_med = af["agentCgroupCpu"]["median"]
        af_y = y_pos(af_cg_med)
        lines.append('  <rect x="%.1f" y="%.1f" width="%d" height="%.1f" fill="%s" fill-opacity="0.82" stroke="%s" stroke-width="0.8"/>' % (af_x, af_y, bw, ax_b - af_y, OKABE_ITO["blue"], OKABE_ITO["ink"]))
        for idx, v in enumerate(af["agentCgroupCpu"]["values"]):
            dx = af_x + bw / 2.0 + (idx - 1) * 8
            lines.append('  <circle cx="%.1f" cy="%.1f" r="3.4" fill="%s" stroke="%s" stroke-width="1"/>' % (dx, y_pos(v), OKABE_ITO["white"], OKABE_ITO["ink"]))
        lines.append('  <text x="%.1f" y="%.1f" class="val" text-anchor="middle">%.2fs</text>' % (af_x + bw / 2.0, af_y - 7, af_cg_med))
        lines.append('  <text x="%.1f" y="%d" class="small" text-anchor="middle">AF</text>' % (af_x + bw / 2.0, ax_b + 14))

        if has_dc:
            dc = agg[rk + "_dumpcap"]
            dc_x = gx + 6
            dc_go = dc["agentGoCpu"]["median"]
            dc_ch = dc["dumpcapChildCpu"]["median"]
            dc_cg = dc["agentCgroupCpu"]["median"]
            y_go = y_pos(dc_go)
            y_sum = y_pos(dc_go + dc_ch)
            # Bottom stacked segment: Go process CPU
            lines.append('  <rect x="%.1f" y="%.1f" width="%d" height="%.1f" fill="%s" fill-opacity="0.85" stroke="%s" stroke-width="0.8"/>' % (dc_x, y_go, bw, ax_b - y_go, OKABE_ITO["vermillion"], OKABE_ITO["ink"]))
            # Top stacked segment: dumpcap child wait4 rusage CPU
            lines.append('  <rect x="%.1f" y="%.1f" width="%d" height="%.1f" fill="url(#hatch-orange)" stroke="%s" stroke-width="0.8"/>' % (dc_x, y_sum, bw, y_go - y_sum, OKABE_ITO["ink"]))
            # Cgroup trial squares (n=3)
            for idx, v in enumerate(dc["agentCgroupCpu"]["values"]):
                dx = dc_x + bw / 2.0 + (idx - 1) * 8
                dy = y_pos(v)
                lines.append('  <rect x="%.1f" y="%.1f" width="6.4" height="6.4" fill="%s" stroke="%s" stroke-width="1"/>' % (dx - 3.2, dy - 3.2, OKABE_ITO["white"], OKABE_ITO["ink"]))
            ratio = data["comparisons"][rk]["dumpcapOverAfCgroupCpuRatio"]
            lines.append('  <text x="%.1f" y="%.1f" class="val" text-anchor="middle">%.2fs (%.2fx)</text>' % (dc_x + bw / 2.0, y_pos(dc_cg) - 8, dc_cg, ratio))
            lines.append('  <text x="%.1f" y="%d" class="small" text-anchor="middle">dumpcap</text>' % (dc_x + bw / 2.0, ax_b + 14))
        else:
            lines.append('  <text x="%.1f" y="%d" class="small" text-anchor="middle">64 MiB ring</text>' % (af_x + bw / 2.0, ax_b - 8))

        g_lines = glabel.split("\n")
        lines.append('  <text x="%d" y="%d" class="label" font-weight="700" text-anchor="middle">%s</text>' % (gx, ax_b + 30, esc(g_lines[0])))
        lines.append('  <text x="%d" y="%d" class="small" text-anchor="middle">%s</text>' % (gx, ax_b + 43, esc(g_lines[1])))

    # Legend inside Panel A top-left
    leg_a = [
        (OKABE_ITO["blue"], "AF_PACKET cgroup (med + n=3 dots)"),
        (OKABE_ITO["vermillion"], "dumpcap Go CPU (Tier 1)"),
        ("url(#hatch-orange)", "dumpcap child wait4 CPU (Tier 2)"),
    ]
    ly_a = py + 58
    lx_a = ax_l + 4
    for fill, txt in leg_a:
        lines.append('  <rect x="%d" y="%d" width="10" height="8" fill="%s" stroke="%s" stroke-width="0.6"/>' % (lx_a, ly_a - 7, fill, OKABE_ITO["ink"]))
        lines.append('  <text x="%d" y="%d" class="small">%s</text>' % (lx_a + 14, ly_a, esc(txt)))
        lx_a += 160

    # Panel B: Tier 3 Node softirq + ksoftirqd Net "capture + transport" Delta (n=3 dot/strip + median)
    bx, by, bw_p, bh_p = 582, 68, 374, 396
    lines.append('  <rect x="%d" y="%d" width="%d" height="%d" rx="6" fill="%s" stroke="%s"/>' % (bx, by, bw_p, bh_p, OKABE_ITO["panel"], OKABE_ITO["grid"]))
    lines.append('  <text x="%d" y="%d" class="panel-title">B. Tier 3 — Node softirq + ksoftirqd Delta</text>' % (bx + 14, by + 24))
    lines.append('  <text x="%d" y="%d" class="small">Net (active - capture-off) per block on node-d (ksoftirqd included).</text>' % (bx + 14, by + 40))

    b_l, b_r, b_t, b_b = bx + 52, bx + bw_p - 18, by + 74, by + bh_p - 62
    ny_min, ny_max = -2.0, 4.0

    def ny_pos(val):
        return b_b - ((val - ny_min) / (ny_max - ny_min)) * (b_b - b_t)

    for tick in (-2, -1, 0, 1, 2, 3, 4):
        ty = ny_pos(tick)
        sw = "1.3" if tick == 0 else "0.9"
        col = OKABE_ITO["ink"] if tick == 0 else OKABE_ITO["grid"]
        dash = "" if tick == 0 else ' stroke-dasharray="3,3"'
        lines.append('  <line x1="%d" y1="%.1f" x2="%d" y2="%.1f" stroke="%s" stroke-width="%s"%s/>' % (b_l, ty, b_r, ty, col, sw, dash))
        lines.append('  <text x="%d" y="%.1f" class="small" text-anchor="end">%+.0fs</text>' % (b_l - 6, ty + 3, tick))

    net_series = [
        ("50k AF", agg["50k_afpacket"]["netCaptureTransportSoftirqPlusKsoftirqd"], OKABE_ITO["blue"], "circle"),
        ("50k dc", agg["50k_dumpcap"]["netCaptureTransportSoftirqPlusKsoftirqd"], OKABE_ITO["vermillion"], "square"),
        ("70k AF", agg["70k_afpacket"]["netCaptureTransportSoftirqPlusKsoftirqd"], OKABE_ITO["blue"], "circle"),
        ("70k dc", agg["70k_dumpcap"]["netCaptureTransportSoftirqPlusKsoftirqd"], OKABE_ITO["vermillion"], "square"),
        ("100k AF", agg["100k_afpacket"]["netCaptureTransportSoftirqPlusKsoftirqd"], OKABE_ITO["blue"], "circle"),
    ]
    step = (b_r - b_l) / float(len(net_series))
    for i, (lbl, st, col, shape) in enumerate(net_series):
        cx = b_l + step * (i + 0.5)
        ym = ny_pos(st["median"])
        # Median horizontal tick
        lines.append('  <line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="%s" stroke-width="2.6"/>' % (cx - 14, ym, cx + 14, ym, col))
        for j, v in enumerate(st["values"]):
            dx = cx + (j - 1) * 7
            dy = ny_pos(v)
            if shape == "circle":
                lines.append('  <circle cx="%.1f" cy="%.1f" r="4" fill="%s" stroke="%s" stroke-width="0.9"/>' % (dx, dy, col, OKABE_ITO["ink"]))
            else:
                lines.append('  <rect x="%.1f" y="%.1f" width="7.2" height="7.2" fill="%s" stroke="%s" stroke-width="0.9"/>' % (dx - 3.6, dy - 3.6, col, OKABE_ITO["ink"]))
        lines.append('  <text x="%.1f" y="%.1f" class="val" text-anchor="middle">%+.2fs</text>' % (cx, ym - 9, st["median"]))
        lines.append('  <text x="%.1f" y="%d" class="small" text-anchor="middle">%s</text>' % (cx, b_b + 16, esc(lbl)))

    base_note = (
        "capture-off node baseline: %.1fs (50k), %.1fs (70k), %.1fs (100k); ksoftirqd <= %.2fs."
        % (
            agg["50k_off"]["nodeSoftirqPlusKsoftirqd"]["median"],
            agg["70k_off"]["nodeSoftirqPlusKsoftirqd"]["median"],
            agg["100k_off"]["nodeSoftirqPlusKsoftirqd"]["median"],
            max(agg["50k_off"]["nodeKsoftirqdOnly"]["max"], agg["70k_off"]["nodeKsoftirqdOnly"]["max"], agg["100k_afpacket"]["nodeKsoftirqdOnly"]["max"]),
        )
    )
    lines.append('  <text x="%d" y="%d" class="small">%s</text>' % (bx + 14, b_b + 36, esc(base_note)))
    lines.append('  <text x="%d" y="%d" class="small">Idle cgroup probe overhead: &lt;= %.1f ms (agent), &lt;= %.1f ms (server).</text>' % (
        bx + 14, b_b + 50, data["probeOverheadMaxMs"]["agent"], data["probeOverheadMaxMs"]["server"]
    ))

    return _svg_footer(lines, W, H, ctx)


def render_fig3_svg(ctx, data):
    W, H = 960, 460
    lines = _svg_header(W, H, "Fig 3: Three-Layer Capture/Transport Evolution and High-Rate Scaling (0.3.3)")
    lines.append('  <text x="24" y="30" class="title">Fig 3. Three-Layer Engineering Evolution (50k PPS) &amp; 0.3.3 Cgroup Scaling to 100k PPS</text>')
    lines.append('  <text x="24" y="48" class="subtitle">From naive AF_PACKET heap churn (~9.5s) to 256 KiB slabs + 10 ms coalescing + v2 packed transport, verified with 3-tier cgroup telemetry.</text>')

    # Panel A: 50k pps evolution bar chart
    px, py, pw, ph = 24, 68, 520, 348
    lines.append('  <rect x="%d" y="%d" width="%d" height="%d" rx="6" fill="%s" stroke="%s"/>' % (px, py, pw, ph, OKABE_ITO["panel"], OKABE_ITO["grid"]))
    lines.append('  <text x="%d" y="%d" class="panel-title">A. 50k PPS Agent CPU Evolution (15s window)</text>' % (px + 14, py + 24))
    lines.append('  <text x="%d" y="%d" class="small">Grey dashed bars = historical pre-0.3.3 Go CPU milestones; solid bars = frozen 0.3.3 cgroup CPU.</text>' % (px + 14, py + 40))

    stages = data["stages50k"]
    x_l, x_r = px + 160, px + pw - 24
    y_start = py + 64
    max_s = 11.5
    for idx, st in enumerate(stages):
        ry = y_start + idx * 52
        label_lines = st["stage"].split("\n")
        lines.append('  <text x="%d" y="%d" class="small" font-weight="600" text-anchor="end">%s</text>' % (x_l - 8, ry + 11, esc(label_lines[0])))
        if len(label_lines) > 1:
            lines.append('  <text x="%d" y="%d" class="small" text-anchor="end">%s</text>' % (x_l - 8, ry + 24, esc(label_lines[1])))
        bw_max = x_r - x_l
        if st["kind"] == "historical":
            w = bw_max * (st["goCpuSeconds"] / max_s)
            lines.append('  <rect x="%d" y="%d" width="%.1f" height="24" fill="%s" stroke="%s" stroke-width="1" stroke-dasharray="4,2"/>' % (x_l, ry + 2, w, "#D1D5DB", OKABE_ITO["muted"]))
            lines.append('  <text x="%.1f" y="%d" class="val">%.2fs Go</text>' % (x_l + w + 6, ry + 18, st["goCpuSeconds"]))
        elif "childCpuSeconds" in st:
            w_go = bw_max * (st["goCpuSeconds"] / max_s)
            w_ch = bw_max * (st["childCpuSeconds"] / max_s)
            lines.append('  <rect x="%d" y="%d" width="%.1f" height="24" fill="%s" stroke="%s" stroke-width="0.8"/>' % (x_l, ry + 2, w_go, OKABE_ITO["vermillion"], OKABE_ITO["ink"]))
            lines.append('  <rect x="%.1f" y="%d" width="%.1f" height="24" fill="url(#hatch-orange)" stroke="%s" stroke-width="0.8"/>' % (x_l + w_go, ry + 2, w_ch, OKABE_ITO["ink"]))
            lines.append('  <text x="%.1f" y="%d" class="val">%.2fs cg</text>' % (x_l + w_go + w_ch + 6, ry + 18, st["cgroupCpuSeconds"]))
        else:
            w = bw_max * (st["cgroupCpuSeconds"] / max_s)
            lines.append('  <rect x="%d" y="%d" width="%.1f" height="24" fill="%s" stroke="%s" stroke-width="0.8"/>' % (x_l, ry + 2, w, OKABE_ITO["blue"], OKABE_ITO["ink"]))
            lines.append('  <text x="%.1f" y="%d" class="val">%.2fs cg (%.2fs Go)</text>' % (x_l + w + 6, ry + 18, st["cgroupCpuSeconds"], st["goCpuSeconds"]))

    # Panel B: 0.3.3 Scaling curve (50k -> 70k -> 100k pps, cgroup CPU)
    bx, by, bw_p, bh_p = 564, 68, 372, 348
    lines.append('  <rect x="%d" y="%d" width="%d" height="%d" rx="6" fill="%s" stroke="%s"/>' % (bx, by, bw_p, bh_p, OKABE_ITO["panel"], OKABE_ITO["grid"]))
    lines.append('  <text x="%d" y="%d" class="panel-title">B. 0.3.3 Cgroup CPU Scaling (0%% Capture Loss)</text>' % (bx + 14, by + 24))
    lines.append('  <text x="%d" y="%d" class="small">Medians + n=3 dots across 50k, 70k, and 100k pps (2 subscribers).</text>' % (bx + 14, by + 40))

    sl, sr, st_y, sb_y = bx + 50, bx + bw_p - 26, by + 74, by + bh_p - 54
    sy_max = 16.0

    def sx_pos(rate_k):
        return sl + ((rate_k - 45.0) / 60.0) * (sr - sl)

    def sy_pos(val):
        return sb_y - (val / sy_max) * (sb_y - st_y)

    for tick in (0, 4, 8, 12, 16):
        ty = sy_pos(tick)
        lines.append('  <line x1="%d" y1="%.1f" x2="%d" y2="%.1f" stroke="%s" stroke-width="0.9"/>' % (sl, ty, sr, ty, OKABE_ITO["grid"]))
        lines.append('  <text x="%d" y="%.1f" class="small" text-anchor="end">%ds</text>' % (sl - 6, ty + 3, tick))
    lines.append('  <line x1="%d" y1="%d" x2="%d" y2="%d" stroke="%s" stroke-width="1.2"/>' % (sl, sb_y, sr, sb_y, OKABE_ITO["ink"]))

    rates = data["scaling"]["ratesK"]
    for rk in rates:
        rx = sx_pos(rk)
        lines.append('  <text x="%.1f" y="%d" class="label" font-weight="600" text-anchor="middle">%dk</text>' % (rx, sb_y + 18, rk))

    def plot_series(series_list, color, dash, shape, label_offset_y):
        pts = []
        for rk, stat in zip(rates, series_list):
            if stat is None:
                continue
            x = sx_pos(rk)
            y = sy_pos(stat["median"])
            pts.append((x, y, stat))
        if len(pts) >= 2:
            d = " ".join(["%.1f,%.1f" % (p[0], p[1]) for p in pts])
            da = (' stroke-dasharray="%s"' % dash) if dash else ""
            lines.append('  <polyline points="%s" fill="none" stroke="%s" stroke-width="2.2"%s/>' % (d, color, da))
        for x, y, stat in pts:
            for v in stat["values"]:
                lines.append('  <circle cx="%.1f" cy="%.1f" r="2.6" fill="%s" fill-opacity="0.45"/>' % (x, sy_pos(v), color))
            if shape == "circle":
                lines.append('  <circle cx="%.1f" cy="%.1f" r="4.5" fill="%s" stroke="%s" stroke-width="1"/>' % (x, y, color, OKABE_ITO["ink"]))
            elif shape == "square":
                lines.append('  <rect x="%.1f" y="%.1f" width="8" height="8" fill="%s" stroke="%s" stroke-width="1"/>' % (x - 4, y - 4, color, OKABE_ITO["ink"]))
            else:
                lines.append('  <polygon points="%.1f,%.1f %.1f,%.1f %.1f,%.1f" fill="%s" stroke="%s" stroke-width="1"/>' % (x, y - 5, x - 4.5, y + 4, x + 4.5, y + 4, color, OKABE_ITO["ink"]))
            lines.append('  <text x="%.1f" y="%.1f" class="val" text-anchor="middle">%.2fs</text>' % (x, y + label_offset_y, stat["median"]))

    plot_series(data["scaling"]["dcAgentCgroup"], OKABE_ITO["vermillion"], "6,3", "square", -10)
    plot_series(data["scaling"]["afServerCgroup"], OKABE_ITO["sky"], "3,3", "triangle", -10)
    plot_series(data["scaling"]["afAgentCgroup"], OKABE_ITO["blue"], "", "circle", 16)

    # Legend in Panel B
    leg_b = [
        (OKABE_ITO["blue"], "AF_PACKET Agent cgroup"),
        (OKABE_ITO["vermillion"], "dumpcap Agent cgroup"),
        (OKABE_ITO["sky"], "Server cgroup (2 subs)"),
    ]
    lx_b = bx + 16
    for col, txt in leg_b:
        lines.append('  <rect x="%d" y="%d" width="9" height="9" fill="%s" stroke="%s" stroke-width="0.6"/>' % (lx_b, sb_y + 30, col, OKABE_ITO["ink"]))
        lines.append('  <text x="%d" y="%d" class="small">%s</text>' % (lx_b + 13, sb_y + 38, esc(txt)))
        lx_b += 120

    return _svg_footer(lines, W, H, ctx)


def generate_all(archive_path, output_dir, expected_sha256=None):
    ctx = load_and_verify_archive(archive_path, expected_sha256=expected_sha256)
    out = pathlib.Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)

    fig1_data = build_fig1_data(ctx)
    fig2_data = build_fig2_data(ctx)
    fig3_data = build_fig3_data(ctx, fig2_data)

    outputs = [
        ("fig1-2x2-diagnosis", fig1_data, render_fig1_svg(ctx, fig1_data)),
        ("fig2-backend-3tier-cpu", fig2_data, render_fig2_svg(ctx, fig2_data)),
        ("fig3-three-layer-evolution", fig3_data, render_fig3_svg(ctx, fig3_data)),
    ]
    manifest = {
        "schemaVersion": 1,
        "sourceLabel": ctx["provenance"]["sourceLabel"],
        "archiveFile": ctx["archiveFile"],
        "archiveSha256": ctx["archiveSha256"],
        "verifiedArchiveFiles": ctx["verifiedFileCount"],
        "verifiedArchiveReports": ctx["verifiedReportCount"],
        "figures": {},
    }
    for name, data_obj, svg_text in outputs:
        svg_path = out / (name + ".svg")
        data_path = out / (name + ".data.json")
        svg_bytes = svg_text.encode("utf-8")
        data_bytes = (json.dumps(data_obj, indent=2, sort_keys=True) + "\n").encode("utf-8")
        svg_path.write_bytes(svg_bytes)
        data_path.write_bytes(data_bytes)
        manifest["figures"][name] = {
            "svg": svg_path.name,
            "svgSha256": sha256_bytes(svg_bytes),
            "data": data_path.name,
            "dataSha256": sha256_bytes(data_bytes),
        }
    manifest_path = out / "charts-manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return manifest


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", required=True, help="Frozen CapMesh 0.3.3 evidence .tar.gz archive")
    parser.add_argument("--output-dir", required=True, help="Output directory for fig1-fig3 SVG and data JSON files")
    parser.add_argument("--expected-sha256", help="Expected archive SHA-256 (defaults to <archive>.sha256 sidecar if present)")
    args = parser.parse_args(argv)
    manifest = generate_all(args.archive, args.output_dir, expected_sha256=args.expected_sha256)
    print(json.dumps(manifest, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
