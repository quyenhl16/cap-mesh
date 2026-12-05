"""Read-only Kubernetes 3-tier evidence collector, Python 3.6+, standard library only."""
import datetime
import hashlib
import ipaddress
import json
import pathlib
import re
import shutil
import socket
import subprocess
import threading
import time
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
DUMPCAP_CHILD_CPU = "capmesh_agent_dumpcap_child_cpu_seconds_total"
DUMPCAP_ACTIVE = "capmesh_agent_dumpcap_active"
AFPACKET_RING_BYTES = "capmesh_agent_afpacket_ring_bytes"
AFPACKET_ACTIVE_RINGS = "capmesh_agent_afpacket_active_rings"
SELECTED_RUNTIME_METRICS = (
    "process_start_time_seconds",
    "process_cpu_seconds_total",
    "process_resident_memory_bytes",
    "go_memstats_mallocs_total",
    "go_gc_duration_seconds_count",
)
PROC_STAT_CPU_FIELDS = ("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal", "guest", "guest_nice")
PROC_STAT_SOFTIRQ_FIELDS = ("total", "HI", "TIMER", "NET_TX", "NET_RX", "BLOCK", "IRQ_POLL", "TASKLET", "SCHED", "HRTIMER", "RCU")
DEFAULT_TRIANGLE_FLOOR_SECONDS = 0.2
MEMCG_AFPACKET_NOTE = (
    "not observed in cgroup v1 memcg on RHEL 8.10 kernel 4.18 (+1.42 MiB vs 64 MiB ring; "
    "consistent with alloc_pg_vec() in net/packet/af_packet.c without __GFP_ACCOUNT)"
)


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


class RedactionMap:
    """Deterministic 1-to-1 redactor and raw-byte auditor shared with redact-pcap."""

    _IPV4_RE = re.compile(r"(?<![0-9.])((?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])(?:\.(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])){3})(?![0-9.])")
    _MAC_RE = re.compile(r"(?<![0-9a-fA-F:-])((?:[0-9a-fA-F]{2}[:-]){5}[0-9a-fA-F]{2})(?![0-9a-fA-F:-])")

    def __init__(self, data):
        if data.get("schemaVersion") != 1:
            raise ValueError("unsupported redact-map schemaVersion")
        self.raw = data
        self.url_strings = []
        self.other_strings = []
        for entry in data.get("strings", []):
            src, dst = entry["from"], entry["to"]
            ci = bool(entry.get("caseInsensitive", False))
            flags = re.IGNORECASE if ci else 0
            compiled = (len(src), re.compile(re.escape(src), flags), dst, src, ci)
            if "://" in src:
                self.url_strings.append(compiled)
            else:
                self.other_strings.append(compiled)
        self.url_strings.sort(key=lambda item: item[0], reverse=True)
        self.other_strings.sort(key=lambda item: item[0], reverse=True)

        self.ipv4 = dict(data.get("ipv4", {}))
        self.ipv4_cidrs = []
        for entry in data.get("ipv4Cidrs", []):
            src_net = ipaddress.IPv4Network(entry["from"], strict=True)
            dst_net = ipaddress.IPv4Network(entry["to"], strict=True)
            if src_net.prefixlen != dst_net.prefixlen:
                raise ValueError("ipv4Cidrs prefix lengths must match for 1-to-1 bijection")
            self.ipv4_cidrs.append((src_net, dst_net))

        self.macs = {k.lower().replace("-", ":"): v.lower().replace("-", ":") for k, v in data.get("macs", {}).items()}
        self.mac_targets = set(self.macs.values())
        self.mac_preserve = set(m.lower().replace("-", ":") for m in data.get("macPreserve", []))
        self.mac_fallback_prefix = data.get("macFallbackPrefix", "02:ca:00").lower().replace("-", ":")
        prefix_parts = self.mac_fallback_prefix.split(":")
        if len(prefix_parts) != 3 or any(len(p) != 2 for p in prefix_parts):
            raise ValueError("macFallbackPrefix must be 3 hex octets like 02:ca:00")

        audit = data.get("auditForbidden", {})
        self.audit_strings = list(audit.get("strings", []))
        for entry in data.get("strings", []):
            if entry["from"] not in self.audit_strings:
                self.audit_strings.append(entry["from"])
        self.audit_ipv4s = set(self.ipv4.keys())
        self.audit_cidrs = [ipaddress.IPv4Network(c, strict=True) for c in audit.get("ipv4Cidrs", [])]
        self.audit_macs = set(self.macs.keys())
        self.audit_mac_prefixes = [p.lower().replace("-", ":") for p in audit.get("macPrefixes", [])]

    @classmethod
    def from_file(cls, path):
        data = json.loads(pathlib.Path(path).read_text(encoding="utf-8"))
        return cls(data)

    def redact_ipv4(self, ip_text):
        if ip_text in self.ipv4:
            return self.ipv4[ip_text]
        try:
            addr = ipaddress.IPv4Address(ip_text)
        except ValueError:
            return ip_text
        for src_net, dst_net in self.ipv4_cidrs:
            if addr in src_net:
                host_mask = int(src_net.hostmask)
                mapped = ipaddress.IPv4Address(int(dst_net.network_address) | (int(addr) & host_mask))
                return str(mapped)
        return ip_text

    def redact_mac(self, mac_text):
        sep = "-" if "-" in mac_text and ":" not in mac_text else ":"
        norm = mac_text.lower().replace("-", ":")
        if norm in self.mac_preserve or norm in self.mac_targets or norm.startswith(self.mac_fallback_prefix + ":"):
            return norm.replace(":", sep)
        if norm in self.macs:
            mapped = self.macs[norm]
        else:
            h = hashlib.sha256(("capmesh-mac:" + norm).encode("utf-8")).digest()
            mapped = "{}:{:02x}:{:02x}:{:02x}".format(self.mac_fallback_prefix, h[0], h[1], h[2])
        return mapped.replace(":", sep)

    def redact_text(self, text):
        if not isinstance(text, str) or not text:
            return text
        out = text
        for _, pat, dst, _, _ in self.url_strings:
            out = pat.sub(lambda _: dst, out)
        out = self._IPV4_RE.sub(lambda m: self.redact_ipv4(m.group(1)), out)
        for _, pat, dst, _, _ in self.other_strings:
            out = pat.sub(lambda _: dst, out)
        out = self._MAC_RE.sub(lambda m: self.redact_mac(m.group(1)), out)
        return out

    def redact_obj(self, obj):
        if isinstance(obj, str):
            return self.redact_text(obj)
        if isinstance(obj, list):
            return [self.redact_obj(item) for item in obj]
        if isinstance(obj, dict):
            return {self.redact_text(k) if isinstance(k, str) else k: self.redact_obj(v) for k, v in obj.items()}
        return obj

    def redact_file(self, src, dst=None):
        src = pathlib.Path(src)
        dst = pathlib.Path(dst) if dst is not None else src
        text = src.read_text(encoding="utf-8")
        if src.suffix.lower() == ".json":
            obj = json.loads(text)
            save(dst, self.redact_obj(obj))
        else:
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_text(self.redact_text(text), encoding="utf-8")

    def redact_tree(self, root):
        root = pathlib.Path(root)
        text_exts = (".json", ".prom", ".md", ".log", ".txt", ".yaml", ".yml")
        for path in sorted(p for p in root.rglob("*") if p.is_file() and p.name != "SHA256SUMS"):
            if path.suffix.lower() in text_exts:
                self.redact_file(path, path)

    def audit_bytes(self, raw_bytes, label="<bytes>"):
        hits = []
        lower_bytes = raw_bytes.lower()
        for token in self.audit_strings:
            needle = token.lower().encode("utf-8")
            if needle and needle in lower_bytes:
                hits.append({"file": label, "kind": "string", "match": token})
        for ip_text in sorted(self.audit_ipv4s):
            if ip_text.encode("ascii") in raw_bytes:
                hits.append({"file": label, "kind": "ipv4_ascii", "match": ip_text})
            raw4 = socket.inet_aton(ip_text)
            if raw4 in raw_bytes:
                hits.append({"file": label, "kind": "ipv4_binary", "match": ip_text})
        # Check ASCII IPv4 tokens against forbidden CIDRs
        try:
            decoded = raw_bytes.decode("latin-1")
        except Exception:
            decoded = ""
        seen_cidr_hits = set()
        for match in self._IPV4_RE.finditer(decoded):
            ip_text = match.group(1)
            if ip_text in seen_cidr_hits:
                continue
            try:
                addr = ipaddress.IPv4Address(ip_text)
            except ValueError:
                continue
            for net in self.audit_cidrs:
                if addr in net:
                    seen_cidr_hits.add(ip_text)
                    hits.append({"file": label, "kind": "ipv4_cidr_ascii", "match": ip_text, "cidr": str(net)})
                    break
        for mac_text in sorted(self.audit_macs):
            raw6 = bytes(int(part, 16) for part in mac_text.split(":"))
            if raw6 in raw_bytes:
                hits.append({"file": label, "kind": "mac_binary", "match": mac_text})
            for variant in (mac_text, mac_text.replace(":", "-")):
                if variant.encode("ascii") in lower_bytes:
                    hits.append({"file": label, "kind": "mac_ascii", "match": mac_text})
        for prefix in self.audit_mac_prefixes:
            for variant in (prefix + ":", prefix.replace(":", "-") + "-"):
                if variant.encode("ascii") in lower_bytes:
                    hits.append({"file": label, "kind": "mac_prefix_ascii", "match": prefix})
            raw3 = bytes(int(part, 16) for part in prefix.split(":"))
            # Check raw 3-byte OUI only for binary capture files to avoid false hits in arbitrary text
            if label.lower().endswith((".pcap", ".pcapng")) and raw3 in raw_bytes:
                hits.append({"file": label, "kind": "mac_prefix_binary", "match": prefix})
        return hits

    def audit_tree(self, root):
        root = pathlib.Path(root)
        all_hits = []
        for path in sorted(p for p in root.rglob("*") if p.is_file()):
            rel = path.relative_to(root).as_posix()
            all_hits.extend(self.audit_bytes(path.read_bytes(), rel))
        return all_hits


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
        if not (name.startswith("capmesh_") or name in SELECTED_RUNTIME_METRICS):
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


def cgroup_probe_script():
    """Single-exec cgroup v1/v2 probe minimizing exec overhead."""
    return (
        'echo "CLK_TCK=$(getconf CLK_TCK 2>/dev/null || echo 100)"; '
        'echo "BEGIN_SELF_CGROUP"; cat /proc/self/cgroup 2>/dev/null || true; echo "END_SELF_CGROUP"; '
        'if [ -f /sys/fs/cgroup/cgroup.controllers ]; then '
        '  echo "CGROUP_VERSION=v2"; '
        '  echo "BEGIN_CPU_STAT"; cat /sys/fs/cgroup/cpu.stat 2>/dev/null || true; echo "END_CPU_STAT"; '
        '  echo "MEM_CURRENT=$(cat /sys/fs/cgroup/memory.current 2>/dev/null || true)"; '
        '  echo "MEM_PEAK=$(cat /sys/fs/cgroup/memory.peak 2>/dev/null || true)"; '
        '  echo "BEGIN_MEM_STAT"; cat /sys/fs/cgroup/memory.stat 2>/dev/null || true; echo "END_MEM_STAT"; '
        'elif [ -f /sys/fs/cgroup/cpuacct/cpuacct.usage ]; then '
        '  echo "CGROUP_VERSION=v1"; '
        '  echo "CPUACCT_USAGE_NS=$(cat /sys/fs/cgroup/cpuacct/cpuacct.usage 2>/dev/null || true)"; '
        '  echo "BEGIN_CPUACCT_STAT"; cat /sys/fs/cgroup/cpuacct/cpuacct.stat 2>/dev/null || true; echo "END_CPUACCT_STAT"; '
        '  echo "BEGIN_CPU_STAT"; cat /sys/fs/cgroup/cpu/cpu.stat 2>/dev/null || true; echo "END_CPU_STAT"; '
        '  echo "MEM_USAGE=$(cat /sys/fs/cgroup/memory/memory.usage_in_bytes 2>/dev/null || true)"; '
        '  echo "MEM_MAX_USAGE=$(cat /sys/fs/cgroup/memory/memory.max_usage_in_bytes 2>/dev/null || true)"; '
        '  echo "BEGIN_MEM_STAT"; cat /sys/fs/cgroup/memory/memory.stat 2>/dev/null || true; echo "END_MEM_STAT"; '
        'else echo "CGROUP_VERSION=unknown"; fi'
    )


def _extract_sections(text):
    scalars = {}
    sections = {}
    current = None
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if line.startswith("BEGIN_"):
            current = line[len("BEGIN_"):]
            sections[current] = []
        elif line.startswith("END_") and current is not None:
            current = None
        elif current is not None:
            if raw_line.strip():
                sections[current].append(raw_line)
        elif "=" in line:
            k, v = line.split("=", 1)
            scalars[k.strip()] = v.strip()
    return scalars, sections


def _parse_kv_ints(lines):
    out = {}
    for line in lines:
        parts = line.split()
        if len(parts) >= 2:
            out[parts[0]] = int(parts[1])
    return out


def parse_cgroup_probe(text):
    """Parse single-exec cgroup v1 or v2 probe output; fail-safe to status=unknown."""
    try:
        scalars, sections = _extract_sections(text)
        version = scalars.get("CGROUP_VERSION", "unknown")
        clk_tck = int(scalars.get("CLK_TCK", "100"))
        if clk_tck <= 0:
            raise ValueError("invalid CLK_TCK")
        self_cgroup = sections.get("SELF_CGROUP", [])
        if version == "v1":
            usage_ns = int(scalars["CPUACCT_USAGE_NS"])
            cpuacct_stat = _parse_kv_ints(sections.get("CPUACCT_STAT", []))
            cpu_stat = _parse_kv_ints(sections.get("CPU_STAT", []))
            mem_usage = int(scalars["MEM_USAGE"])
            mem_max = int(scalars["MEM_MAX_USAGE"])
            mem_stat = _parse_kv_ints(sections.get("MEM_STAT", []))
            if "total_rss" not in mem_stat and "rss" not in mem_stat:
                raise ValueError("missing rss/total_rss in v1 memory.stat")
            return {
                "status": "known",
                "version": "v1",
                "clkTck": clk_tck,
                "selfCgroup": self_cgroup,
                "cpu": {
                    "usageNs": usage_ns,
                    "userTicks": cpuacct_stat.get("user"),
                    "systemTicks": cpuacct_stat.get("system"),
                    "nrPeriods": cpu_stat.get("nr_periods", 0),
                    "nrThrottled": cpu_stat.get("nr_throttled", 0),
                    "throttledNs": cpu_stat.get("throttled_time", 0),
                },
                "memory": {
                    "usageBytes": mem_usage,
                    "containerLifetimePeakBytes": mem_max,
                    "rssBytes": mem_stat.get("rss"),
                    "totalRssBytes": mem_stat.get("total_rss", mem_stat.get("rss")),
                    "cacheBytes": mem_stat.get("cache"),
                    "totalCacheBytes": mem_stat.get("total_cache", mem_stat.get("cache")),
                    "mappedFileBytes": mem_stat.get("total_mapped_file", mem_stat.get("mapped_file")),
                },
            }
        if version == "v2":
            cpu_stat = _parse_kv_ints(sections.get("CPU_STAT", []))
            if "usage_usec" not in cpu_stat:
                raise ValueError("missing usage_usec in v2 cpu.stat")
            mem_current = int(scalars["MEM_CURRENT"])
            mem_peak = int(scalars["MEM_PEAK"]) if scalars.get("MEM_PEAK", "").isdigit() else None
            mem_stat = _parse_kv_ints(sections.get("MEM_STAT", []))
            if "anon" not in mem_stat:
                raise ValueError("missing anon in v2 memory.stat")
            return {
                "status": "known",
                "version": "v2",
                "clkTck": clk_tck,
                "selfCgroup": self_cgroup,
                "cpu": {
                    "usageNs": cpu_stat["usage_usec"] * 1000,
                    "userNs": cpu_stat.get("user_usec", 0) * 1000,
                    "systemNs": cpu_stat.get("system_usec", 0) * 1000,
                    "nrPeriods": cpu_stat.get("nr_periods", 0),
                    "nrThrottled": cpu_stat.get("nr_throttled", 0),
                    "throttledNs": cpu_stat.get("throttled_usec", 0) * 1000,
                },
                "memory": {
                    "usageBytes": mem_current,
                    "containerLifetimePeakBytes": mem_peak,
                    "totalRssBytes": mem_stat["anon"],
                    "totalCacheBytes": mem_stat.get("file"),
                    "kernelBytes": mem_stat.get("kernel"),
                    "slabBytes": mem_stat.get("slab"),
                },
            }
        return {"status": "unknown", "reason": "unsupported or unreadable cgroup version: " + version}
    except Exception as error:
        return {"status": "unknown", "reason": "cgroup probe parse error: " + str(error)[:300]}


def cgroup_delta(before_cg, after_cg, identity_ok):
    if not identity_ok:
        return {"status": "unknown", "reason": "pod/container/process identity changed or unavailable"}
    if not before_cg or not after_cg or before_cg.get("status") != "known" or after_cg.get("status") != "known":
        reason = (before_cg or {}).get("reason") or (after_cg or {}).get("reason") or "cgroup sample missing"
        return {"status": "unknown", "reason": reason}
    if before_cg["version"] != after_cg["version"]:
        return {"status": "unknown", "reason": "cgroup version changed between before and after"}
    bc, ac = before_cg["cpu"], after_cg["cpu"]
    if ac["usageNs"] < bc["usageNs"] or ac["nrPeriods"] < bc["nrPeriods"] or ac["nrThrottled"] < bc["nrThrottled"] or ac["throttledNs"] < bc["throttledNs"]:
        return {"status": "unknown", "reason": "cgroup CPU counter decreased/reset"}
    version = before_cg["version"]
    clk_tck = after_cg["clkTck"]
    if version == "v1" and bc.get("userTicks") is not None and ac.get("userTicks") is not None:
        if ac["userTicks"] < bc["userTicks"] or ac["systemTicks"] < bc["systemTicks"]:
            return {"status": "unknown", "reason": "cgroup v1 cpuacct.stat counter decreased/reset"}
        user_sec = (ac["userTicks"] - bc["userTicks"]) / float(clk_tck)
        sys_sec = (ac["systemTicks"] - bc["systemTicks"]) / float(clk_tck)
    elif version == "v2":
        if ac["userNs"] < bc["userNs"] or ac["systemNs"] < bc["systemNs"]:
            return {"status": "unknown", "reason": "cgroup v2 cpu.stat counter decreased/reset"}
        user_sec = (ac["userNs"] - bc["userNs"]) / 1e9
        sys_sec = (ac["systemNs"] - bc["systemNs"]) / 1e9
    else:
        user_sec, sys_sec = None, None
    bm, am = before_cg["memory"], after_cg["memory"]
    return {
        "status": "known",
        "version": version,
        "cpuSeconds": (ac["usageNs"] - bc["usageNs"]) / 1e9,
        "userSeconds": user_sec,
        "systemSeconds": sys_sec,
        "nrPeriods": ac["nrPeriods"] - bc["nrPeriods"],
        "nrThrottled": ac["nrThrottled"] - bc["nrThrottled"],
        "throttledSeconds": (ac["throttledNs"] - bc["throttledNs"]) / 1e9,
        "memory": {
            "primaryMetric": "total_rss" if version == "v1" else "anon",
            "totalRssBeforeBytes": bm["totalRssBytes"],
            "totalRssAfterBytes": am["totalRssBytes"],
            "totalRssDeltaBytes": am["totalRssBytes"] - bm["totalRssBytes"],
            "totalCacheBeforeBytes": bm.get("totalCacheBytes"),
            "totalCacheAfterBytes": am.get("totalCacheBytes"),
            "usageBeforeBytes": bm["usageBytes"],
            "usageAfterBytes": am["usageBytes"],
            "containerLifetimePeakBytes": am.get("containerLifetimePeakBytes"),
            "containerLifetimePeakLabel": "container lifetime peak (not reset between runs)",
        },
        "scope": "entire container process tree (excludes kernel NET_RX softirq/ksoftirqd and uncharged AF_PACKET ring)",
    }


def node_softirq_probe_script():
    """Single-command node /proc/stat + /proc/softirqs + ksoftirqd/* probe."""
    return (
        'echo "CLK_TCK=$(getconf CLK_TCK 2>/dev/null || echo 100)"; '
        'echo "BEGIN_PROC_STAT"; grep -E "^(cpu |softirq )" /proc/stat 2>/dev/null || true; echo "END_PROC_STAT"; '
        'echo "BEGIN_PROC_SOFTIRQS"; head -n 1 /proc/softirqs 2>/dev/null || true; '
        'grep -E "^[[:space:]]*NET_RX:" /proc/softirqs 2>/dev/null || true; echo "END_PROC_SOFTIRQS"; '
        'echo "BEGIN_KSOFTIRQD"; '
        'for p in /proc/[0-9]*; do '
        '  [ -r "$p/comm" ] || continue; '
        '  c=$(cat "$p/comm" 2>/dev/null) || continue; '
        '  case "$c" in ksoftirqd/*) st=$(cat "$p/stat" 2>/dev/null) || continue; echo "${p#/proc/} $st";; esac; '
        'done; '
        'echo "END_KSOFTIRQD"'
    )


def parse_node_softirq_probe(text, source="ssh"):
    """Parse node-level /proc/stat (named fields), /proc/softirqs NET_RX, and ksoftirqd/* ticks."""
    try:
        scalars, sections = _extract_sections(text)
        clk_tck = int(scalars.get("CLK_TCK", "100"))
        if clk_tck <= 0:
            raise ValueError("invalid CLK_TCK")
        cpu_map = {}
        softirq_map = {}
        for line in sections.get("PROC_STAT", []):
            parts = line.split()
            if not parts:
                continue
            if parts[0] == "cpu":
                vals = [int(x) for x in parts[1:]]
                for idx, name in enumerate(PROC_STAT_CPU_FIELDS):
                    if idx < len(vals):
                        cpu_map[name] = vals[idx]
            elif parts[0] == "softirq":
                vals = [int(x) for x in parts[1:]]
                for idx, name in enumerate(PROC_STAT_SOFTIRQ_FIELDS):
                    if idx < len(vals):
                        softirq_map[name] = vals[idx]
        if "softirq" not in cpu_map or "system" not in cpu_map:
            raise ValueError("missing cpu softirq/system fields in /proc/stat")
        if "NET_RX" not in softirq_map:
            raise ValueError("missing NET_RX field in /proc/stat softirq line")

        per_cpu_net_rx = {}
        softirq_lines = sections.get("PROC_SOFTIRQS", [])
        if len(softirq_lines) >= 2:
            cpus = softirq_lines[0].split()
            net_rx_parts = softirq_lines[1].split()
            if net_rx_parts and net_rx_parts[0].rstrip(":") == "NET_RX":
                for cpu_name, val in zip(cpus, net_rx_parts[1:]):
                    per_cpu_net_rx[cpu_name] = int(val)

        ksoftirqd_threads = {}
        for line in sections.get("KSOFTIRQD", []):
            if ")" not in line:
                continue
            prefix, rest = line.rsplit(")", 1)
            fields = rest.split()
            if len(fields) < 13:
                continue
            # After ')': fields[0]=state(3), ..., fields[11]=utime(14), fields[12]=stime(15)
            comm_start = prefix.find("(")
            comm = prefix[comm_start + 1:] if comm_start != -1 else prefix.split()[0]
            utime, stime = int(fields[11]), int(fields[12])
            ksoftirqd_threads[comm] = utime + stime

        return {
            "status": "known",
            "source": source,
            "clkTck": clk_tck,
            "cpuTicks": cpu_map,
            "softirqCounts": softirq_map,
            "perCpuNetRx": per_cpu_net_rx,
            "ksoftirqdStatus": "known" if ksoftirqd_threads else "unavailable_no_hostpid",
            "ksoftirqdThreadCount": len(ksoftirqd_threads),
            "ksoftirqdTotalTicks": sum(ksoftirqd_threads.values()) if ksoftirqd_threads else None,
        }
    except Exception as error:
        return {"status": "unknown", "source": source, "reason": "node softirq probe parse error: " + str(error)[:300]}


def node_softirq_delta(before_node, after_node):
    if not before_node or not after_node or before_node.get("status") != "known" or after_node.get("status") != "known":
        reason = (before_node or {}).get("reason") or (after_node or {}).get("reason") or "node softirq sample missing"
        return {"status": "unknown", "reason": reason}
    clk_tck = after_node["clkTck"]
    b_soft = before_node["cpuTicks"]["softirq"]
    a_soft = after_node["cpuTicks"]["softirq"]
    b_sys = before_node["cpuTicks"]["system"]
    a_sys = after_node["cpuTicks"]["system"]
    b_rx = before_node["softirqCounts"]["NET_RX"]
    a_rx = after_node["softirqCounts"]["NET_RX"]
    b_tx = before_node["softirqCounts"].get("NET_TX", 0)
    a_tx = after_node["softirqCounts"].get("NET_TX", 0)
    if a_soft < b_soft or a_sys < b_sys or a_rx < b_rx or a_tx < b_tx:
        return {"status": "unknown", "reason": "node /proc/stat counter decreased/reset"}

    softirq_sec = (a_soft - b_soft) / float(clk_tck)
    system_sec = (a_sys - b_sys) / float(clk_tck)
    ksoftirqd_known = (before_node.get("ksoftirqdStatus") == "known" and after_node.get("ksoftirqdStatus") == "known")
    if ksoftirqd_known:
        bk, ak = before_node["ksoftirqdTotalTicks"], after_node["ksoftirqdTotalTicks"]
        if ak < bk:
            return {"status": "unknown", "reason": "ksoftirqd counter decreased/reset"}
        ksoftirqd_sec = (ak - bk) / float(clk_tck)
        combined_sec = softirq_sec + ksoftirqd_sec
        is_lower_bound = False
    else:
        ksoftirqd_sec = None
        combined_sec = softirq_sec
        is_lower_bound = True

    per_cpu_deltas = {}
    for cpu_name, after_val in after_node.get("perCpuNetRx", {}).items():
        if cpu_name in before_node.get("perCpuNetRx", {}):
            diff = after_val - before_node["perCpuNetRx"][cpu_name]
            if diff > 0:
                per_cpu_deltas[cpu_name] = diff
    top_cpus = sorted(per_cpu_deltas.items(), key=lambda kv: kv[1], reverse=True)[:8]

    return {
        "status": "known",
        "source": after_node.get("source"),
        "softirqCpuSeconds": softirq_sec,
        "ksoftirqdStatus": "known" if ksoftirqd_known else "unavailable_no_hostpid",
        "ksoftirqdCpuSeconds": ksoftirqd_sec,
        "softirqPlusKsoftirqdCpuSeconds": combined_sec,
        "isLowerBound": is_lower_bound,
        "nodeSystemCpuSeconds": system_sec,
        "netRxCount": a_rx - b_rx,
        "netTxCount": a_tx - b_tx,
        "netRxPerCpuTop": [{"cpu": c, "delta": d} for c, d in top_cpus],
        "metricLabel": "softirq + ksoftirqd" if ksoftirqd_known else "softirq (lower bound; ksoftirqd unavailable)",
        "netComparisonLabel": "capture + transport (subtract capture-off baseline of the same block/rate)",
    }


def compute_net_capture_transport_delta(active_node_delta, off_node_delta):
    """Subtract capture-off baseline from active run node delta to isolate capture + transport softirq."""
    if not active_node_delta or not off_node_delta or active_node_delta.get("status") != "known" or off_node_delta.get("status") != "known":
        return {"status": "unknown", "reason": "active or capture-off node softirq delta unavailable"}
    return {
        "status": "known",
        "label": "capture + transport",
        "softirqPlusKsoftirqdCpuSeconds": active_node_delta["softirqPlusKsoftirqdCpuSeconds"] - off_node_delta["softirqPlusKsoftirqdCpuSeconds"],
        "softirqCpuSeconds": active_node_delta["softirqCpuSeconds"] - off_node_delta["softirqCpuSeconds"],
        "ksoftirqdCpuSeconds": (
            active_node_delta["ksoftirqdCpuSeconds"] - off_node_delta["ksoftirqdCpuSeconds"]
            if active_node_delta.get("ksoftirqdCpuSeconds") is not None and off_node_delta.get("ksoftirqdCpuSeconds") is not None
            else None
        ),
        "nodeSystemCpuSeconds": active_node_delta["nodeSystemCpuSeconds"] - off_node_delta["nodeSystemCpuSeconds"],
        "netRxCount": active_node_delta["netRxCount"] - off_node_delta["netRxCount"],
        "netTxCount": active_node_delta["netTxCount"] - off_node_delta["netTxCount"],
        "isLowerBound": bool(active_node_delta.get("isLowerBound") or off_node_delta.get("isLowerBound")),
    }


def evaluate_triangle_check(engine, capture_off, go_cpu_delta, cgroup_res, dumpcap_child_delta, floor_seconds=DEFAULT_TRIANGLE_FLOOR_SECONDS):
    """Quantitative sanity check reconciling Go process CPU, container cgroup CPU, and dumpcap child CPU."""
    if not cgroup_res or cgroup_res.get("status") != "known":
        return {"status": "unknown", "reason": "cgroup CPU unavailable"}
    if not go_cpu_delta or go_cpu_delta.get("status") != "known":
        return {"status": "unknown", "reason": "agent Go process CPU unavailable"}
    go_cpu = float(go_cpu_delta["value"])
    cg_cpu = float(cgroup_res["cpuSeconds"])
    if capture_off or engine == "afpacket":
        diff = abs(cg_cpu - go_cpu)
        threshold = max(0.05 * go_cpu, float(floor_seconds))
        rel_pct = (diff / go_cpu * 100.0) if go_cpu > 0 else None
        return {
            "status": "PASS" if diff <= threshold else "FAIL",
            "mode": "capture_off" if capture_off else "afpacket",
            "goCpuSeconds": go_cpu,
            "cgroupCpuSeconds": cg_cpu,
            "absDiffSeconds": diff,
            "relErrorPercent": rel_pct,
            "thresholdSeconds": threshold,
            "floorSeconds": float(floor_seconds),
        }
    if engine == "dumpcap":
        if not dumpcap_child_delta or dumpcap_child_delta.get("status") != "known":
            return {"status": "unknown", "reason": "capmesh_agent_dumpcap_child_cpu_seconds_total unavailable"}
        child_cpu = float(dumpcap_child_delta["value"])
        non_go_cpu = cg_cpu - go_cpu
        diff = abs(non_go_cpu - child_cpu)
        threshold = max(0.05 * cg_cpu, float(floor_seconds))
        rel_pct = (diff / cg_cpu * 100.0) if cg_cpu > 0 else None
        child_rel_pct = (diff / child_cpu * 100.0) if child_cpu > 0 else None
        return {
            "status": "PASS" if diff <= threshold else "FAIL",
            "mode": "dumpcap_triangle",
            "goCpuSeconds": go_cpu,
            "cgroupCpuSeconds": cg_cpu,
            "nonGoContainerCpuSeconds": non_go_cpu,
            "dumpcapChildCpuSeconds": child_cpu,
            "absDiffSeconds": diff,
            "relErrorPercentOfCgroup": rel_pct,
            "relErrorPercentOfChild": child_rel_pct,
            "thresholdSeconds": threshold,
            "floorSeconds": float(floor_seconds),
        }
    return {"status": "unknown", "reason": "unsupported engine: " + str(engine)}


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


class MidRunRingSampler:
    """1 Hz mid-run sampler for AF_PACKET ring gauges (reset to 0 before after-snapshot)."""

    def __init__(self, collector, agent_pod_name, interval_seconds=1.0):
        self.collector = collector
        self.agent_pod_name = agent_pod_name
        self.interval_seconds = max(0.2, float(interval_seconds))
        self._stop = threading.Event()
        self._thread = None
        self.samples = []
        self.errors = []

    def _poll_once(self):
        path = "/api/v1/namespaces/{}/pods/{}:19091/proxy/metrics".format(
            self.collector.options["namespace"], self.agent_pod_name
        )
        raw = self.collector.command(["get", "--raw", path])
        parsed = parse_metrics(raw)
        ring_bytes = parsed.get(AFPACKET_RING_BYTES)
        active_rings = parsed.get(AFPACKET_ACTIVE_RINGS)
        self.samples.append({
            "timestamp": now(),
            "ringBytes": int(Decimal(ring_bytes["value"])) if ring_bytes else None,
            "activeRings": int(Decimal(active_rings["value"])) if active_rings else None,
        })

    def _run(self):
        while not self._stop.is_set():
            try:
                self._poll_once()
            except Exception as error:
                self.errors.append(str(error)[:300])
            self._stop.wait(self.interval_seconds)

    def start(self):
        self._thread = threading.Thread(target=self._run)
        self._thread.daemon = True
        self._thread.start()

    def stop_and_summary(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
        ring_vals = [s["ringBytes"] for s in self.samples if s.get("ringBytes") is not None]
        active_vals = [s["activeRings"] for s in self.samples if s.get("activeRings") is not None]
        return {
            "status": "known" if ring_vals else "unknown",
            "sampleCount": len(self.samples),
            "maxRingBytes": max(ring_vals) if ring_vals else None,
            "maxActiveRings": max(active_vals) if active_vals else None,
            "errors": self.errors[:5],
            "memcgNote": MEMCG_AFPACKET_NOTE,
            "samples": self.samples,
        }


class Collector:
    def __init__(self, namespace, capture_node, runner_node, engine, provenance, interfaces=(), context=None,
                 collect_tiers=True, node_ssh_target=None, redact_map=None,
                 triangle_floor=DEFAULT_TRIANGLE_FLOOR_SECONDS, dumpcap_idle_timeout=10.0):
        if engine not in ("afpacket", "dumpcap"):
            raise ValueError("a strict afpacket or dumpcap engine is required")
        self.options = dict(
            namespace=namespace,
            captureNode=capture_node,
            runnerNode=runner_node,
            engine=engine,
            provenance=str(pathlib.Path(provenance).resolve()),
            interfaces=list(interfaces),
            context=context,
            collectTiers=bool(collect_tiers),
            nodeSshTarget=node_ssh_target,
            redactMap=str(pathlib.Path(redact_map).resolve()) if redact_map else None,
            triangleFloor=float(triangle_floor),
            dumpcapIdleTimeout=float(dumpcap_idle_timeout),
        )

    def command(self, args):
        prefix = ["kubectl"] + (["--context", self.options["context"]] if self.options["context"] else [])
        return subprocess.check_output(prefix + args, universal_newlines=True, stderr=subprocess.STDOUT, timeout=30)

    def ssh_command(self, target, remote_script):
        return subprocess.check_output(
            ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no", target, "sh", "-c", remote_script],
            universal_newlines=True,
            stderr=subprocess.STDOUT,
            timeout=30,
        )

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

    def wait_for_dumpcap_idle(self, agent_pod_name, timeout_seconds=None, poll_interval=0.25):
        timeout = self.options["dumpcapIdleTimeout"] if timeout_seconds is None else float(timeout_seconds)
        deadline = time.monotonic() + timeout
        path = "/api/v1/namespaces/{}/pods/{}:19091/proxy/metrics".format(self.options["namespace"], agent_pod_name)
        polls = 0
        while True:
            polls += 1
            try:
                raw = self.command(["get", "--raw", path])
                parsed = parse_metrics(raw)
                active = parsed.get(DUMPCAP_ACTIVE)
                if active is None or Decimal(active["value"]) == 0:
                    return {"status": "known", "polls": polls, "active": 0 if active is not None else None}
            except Exception as error:
                if time.monotonic() >= deadline:
                    return {"status": "unknown", "polls": polls, "reason": "metrics error waiting for dumpcap idle: " + str(error)[:200]}
            if time.monotonic() >= deadline:
                return {"status": "unknown", "polls": polls, "reason": "timed out waiting for capmesh_agent_dumpcap_active == 0"}
            time.sleep(poll_interval)

    def measure_cgroup_probe_overhead(self, pod, container, pairs=3):
        """Measure idle cgroup probe overhead across N consecutive before/after pairs."""
        script = cgroup_probe_script()
        deltas = []
        for _ in range(pairs):
            a = parse_cgroup_probe(self.exec(pod, container, ["sh", "-c", script]))
            b = parse_cgroup_probe(self.exec(pod, container, ["sh", "-c", script]))
            d = cgroup_delta(a, b, True)
            if d.get("status") == "known":
                deltas.append(d["cpuSeconds"])
        return {
            "pairs": pairs,
            "cpuSecondsDeltas": deltas,
            "maxCpuSeconds": max(deltas) if deltas else None,
        }

    def snapshot(self, directory, targets, hosts):
        directory = pathlib.Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        data = {"startedAt": now(), "targets": {}, "hosts": {}, "metadataIssues": []}
        provenance = load_provenance(self.options["provenance"])
        save(directory / "provenance.json", provenance)
        # Filter inside the container: token arguments/environment never leave it.
        env_probe, arg_probe = runtime_probes()
        cg_probe = cgroup_probe_script()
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
                    if self.options["collectTiers"]:
                        try:
                            cg_raw = self.exec(pod, container, ["sh", "-c", cg_probe])
                            item["cgroup"] = parse_cgroup_probe(cg_raw)
                        except Exception as error:
                            item["cgroup"] = {"status": "unknown", "reason": str(error)[:300]}
            except Exception as error:
                item.update(status="unknown", error=str(error)[:1000])
            item["finishedAt"] = now()
            save(directory / (role + ".json"), item)
        if self.options["collectTiers"]:
            node_script = node_softirq_probe_script()
            ssh_target = self.options.get("nodeSshTarget")
            if ssh_target:
                try:
                    node_raw = self.ssh_command(ssh_target, node_script)
                    data["captureNodeSoftirq"] = parse_node_softirq_probe(node_raw, source="ssh")
                except Exception as error:
                    data["captureNodeSoftirq"] = {"status": "unknown", "source": "ssh", "reason": str(error)[:300]}
            else:
                agent_pod = targets.get("agent")
                try:
                    node_raw = self.exec(agent_pod, "agent", ["sh", "-c", node_script])
                    data["captureNodeSoftirq"] = parse_node_softirq_probe(node_raw, source="agent_exec")
                except Exception as error:
                    data["captureNodeSoftirq"] = {"status": "unknown", "source": "agent_exec", "reason": str(error)[:300]}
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
        rings = agent.get("samples", {}).get(AFPACKET_ACTIVE_RINGS)
        dumpcap_active = agent.get("samples", {}).get(DUMPCAP_ACTIVE)
        cgroup_ok = True
        if self.options["collectTiers"]:
            cgroup_ok = (snap["targets"]["agent"].get("cgroup", {}).get("status") == "known"
                         and snap["targets"]["server"].get("cgroup", {}).get("status") == "known")
        return (all(t["status"] == "known" for t in snap["targets"].values())
                and cgroup_ok
                and effective_engine(agent.get("runtimeConfig", {})) == self.options["engine"]
                and expected in agent.get("samples", {})
                and subscribers is not None and Decimal(subscribers["value"]) == 0
                and (rings is None or Decimal(rings["value"]) == 0)
                and (dumpcap_active is None or Decimal(dumpcap_active["value"]) == 0))

    @classmethod
    def reopen(cls, output):
        state = json.loads((pathlib.Path(output) / "state.json").read_text(encoding="utf-8"))
        o = state["options"]
        return cls(
            o["namespace"], o["captureNode"], o["runnerNode"], o["engine"], o["provenance"],
            o.get("interfaces", ()), o.get("context"),
            collect_tiers=o.get("collectTiers", True),
            node_ssh_target=o.get("nodeSshTarget"),
            redact_map=o.get("redactMap"),
            triangle_floor=o.get("triangleFloor", DEFAULT_TRIANGLE_FLOOR_SECONDS),
            dumpcap_idle_timeout=o.get("dumpcapIdleTimeout", 10.0),
        ), state

    def after(self, output, results=(), mid_run_rings=None):
        output = pathlib.Path(output)
        if (output / "after").exists():
            raise ValueError("after snapshot already exists; preserve earlier evidence")
        collector, state = self.reopen(output)
        if (collector.options["context"] or collector.command(["config", "current-context"]).strip()) != state["context"]:
            raise ValueError("kubectl context changed")
        before = json.loads((output / "before" / "snapshot.json").read_text(encoding="utf-8"))
        dumpcap_wait = None
        if collector.options["collectTiers"] and state["targets"].get("agent"):
            dumpcap_wait = collector.wait_for_dumpcap_idle(state["targets"]["agent"]["name"])
        after = collector.snapshot(output / "after", state["targets"], state["hosts"])
        if mid_run_rings is not None:
            save(output / "mid_run_rings.json", mid_run_rings)
        report = compare_snapshots(
            before, after, state["options"]["engine"], state["captureOff"],
            triangle_floor=collector.options["triangleFloor"],
            dumpcap_wait=dumpcap_wait,
            mid_run_rings=mid_run_rings,
        )
        frozen_label = json.loads((output / "before" / "provenance.json").read_text(encoding="utf-8"))["sourceLabel"]
        redactor = RedactionMap.from_file(collector.options["redactMap"]) if collector.options.get("redactMap") else None
        report["results"] = []
        if len(results) != 1:
            report["issues"].append("exactly one benchmark result must bind this counter window to a run")
        for path in results:
            path = pathlib.Path(path).resolve()
            result = json.loads(path.read_text(encoding="utf-8"))
            if (result.get("validity") != "complete" or result.get("gitCommit") != frozen_label
                    or result.get("environment", {}).get("runnerNode") != collector.options["runnerNode"]
                    or bool(result.get("config", {}).get("captureDisabled")) != state["captureOff"]
                    or (not state["captureOff"] and result.get("environment", {}).get("captureNodes") != [collector.options["captureNode"]])):
                report["issues"].append("run validity/source label/capture mode/placement does not match this evidence window")
            bound_path = path
            if redactor is not None:
                # Redact result JSON consistently BEFORE computing its SHA-256 into report["results"].
                redactor.redact_file(path, path)
            report["results"].append({"path": bound_path.name if redactor else str(bound_path), "sha256": digest(bound_path), "runId": result["runId"],
                "sessionId": result.get("sessionId"), "validity": result.get("validity"), "verdict": result.get("verdict"),
                "artifactRun": bool(result.get("artifactRun", False))})
        if report["issues"]:
            report["status"] = "INCOMPLETE"
        save(output / "report.json", report)
        lines = ["# Run evidence", "", "Verification: " + report["status"],
                 "", "Window: before/after snapshots; includes startup/warmup/drain/stop; samples are not atomic.",
                 "", "| Scope | Counter | Delta |", "| --- | --- | ---: |"]
        for role, counters in report["deltas"].items():
            for key, delta in counters.items():
                lines.append("| {} | {} | {} |".format(role, key, delta.get("value", "unknown: " + delta.get("reason", ""))))
        if report.get("cgroup"):
            lines += ["", "## Tier 2 — Container cgroup", ""]
            for role, cg in report["cgroup"].items():
                if cg.get("status") == "known":
                    lines.append("- **{} ({})**: CPU={:.4f}s (user={}, sys={}), throttled={}/{}, total_rss={}->{}, lifetime_peak={}".format(
                        role, cg["version"], cg["cpuSeconds"], cg.get("userSeconds"), cg.get("systemSeconds"),
                        cg["nrThrottled"], cg["nrPeriods"],
                        cg["memory"]["totalRssBeforeBytes"], cg["memory"]["totalRssAfterBytes"],
                        cg["memory"]["containerLifetimePeakBytes"]))
                else:
                    lines.append("- **{}**: unknown ({})".format(role, cg.get("reason", "")))
        if report.get("triangleCheck"):
            lines += ["", "Triangle check: " + json.dumps(report["triangleCheck"], sort_keys=True)]
        if report.get("nodeSoftirq"):
            lines += ["", "## Tier 3 — Node softirq + ksoftirqd", "", json.dumps(report["nodeSoftirq"], sort_keys=True)]
        if report.get("midRunRings"):
            lines += ["", "Mid-run AF_PACKET rings: " + json.dumps({k: v for k, v in report["midRunRings"].items() if k != "samples"}, sort_keys=True)]
        lines += ["", "Engine: " + json.dumps(report["engine"], sort_keys=True), "", "## Issues", ""]
        lines += ["- " + s for s in report["issues"] + report["metadataIssues"]] or ["None"]
        (output / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

        if redactor is not None:
            # Strip local host paths from state.json options before redacting and hashing.
            state_path = output / "state.json"
            st = json.loads(state_path.read_text(encoding="utf-8"))
            st.get("options", {}).pop("redactMap", None)
            st.get("options", {}).pop("nodeSshTarget", None)
            st.get("options", {}).pop("provenance", None)
            save(state_path, st)
            redactor.redact_tree(output)
            audit_hits = redactor.audit_tree(output)
            if audit_hits:
                report = json.loads((output / "report.json").read_text(encoding="utf-8"))
                report["issues"].append("redaction audit failed: {} forbidden pattern(s) remained".format(len(audit_hits)))
                report["redactionAuditHits"] = audit_hits[:20]
                report["status"] = "INCOMPLETE"
                save(output / "report.json", report)
            else:
                report = json.loads((output / "report.json").read_text(encoding="utf-8"))
                report["redactionAudit"] = {"status": "PASS", "hits": 0}
                save(output / "report.json", report)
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


def compare_snapshots(before, after, expected_engine, capture_off,
                      triangle_floor=DEFAULT_TRIANGLE_FLOOR_SECONDS,
                      dumpcap_wait=None, mid_run_rings=None):
    report = {"status": "VERIFIED", "issues": [], "metadataIssues": list(dict.fromkeys(before.get("metadataIssues", []) + after.get("metadataIssues", []))),
              "deltas": {}, "engine": {}, "scope": "3-tier: process / container cgroup / capture-node softirq+ksoftirqd"}
    if dumpcap_wait is not None:
        report["dumpcapIdleWait"] = dumpcap_wait
        if dumpcap_wait.get("status") != "known":
            report["issues"].append("agent: " + dumpcap_wait.get("reason", "dumpcap idle wait failed"))
    if mid_run_rings is not None:
        report["midRunRings"] = {k: v for k, v in mid_run_rings.items() if k != "samples"}

    cgroup_results = {}
    has_cgroup = False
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
        for extra in ("go_memstats_mallocs_total", "go_gc_duration_seconds_count"):
            if extra in sa or extra in sb:
                selected.add(extra)
        if role == "agent":
            selected.update(k for k, v in dict(sa, **sb).items() if v["name"] in (ENGINE, FALLBACK))
            if DUMPCAP_CHILD_CPU in sa or DUMPCAP_CHILD_CPU in sb:
                selected.add(DUMPCAP_CHILD_CPU)
        deltas = {key: metric_delta(sa.get(key), sb.get(key), stable) for key in sorted(selected)}
        report["deltas"][role] = deltas
        for key in COUNTERS[role]:
            if deltas[key]["status"] != "known":
                report["issues"].append(role + ": " + key + " unknown")
        if "cgroup" in a or "cgroup" in b:
            has_cgroup = True
            cg_res = cgroup_delta(a.get("cgroup"), b.get("cgroup"), stable)
            cgroup_results[role] = cg_res
            if cg_res["status"] != "known":
                report["issues"].append(role + ": cgroup unknown (" + cg_res.get("reason", "") + ")")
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

    if has_cgroup:
        report["cgroup"] = cgroup_results
        agent_cg = cgroup_results.get("agent")
        if dumpcap_wait is not None and dumpcap_wait.get("status") != "known":
            report["triangleCheck"] = {"status": "unknown", "reason": "dumpcap idle wait timed out"}
        elif agent_cg is not None:
            tri = evaluate_triangle_check(
                expected_engine,
                capture_off,
                report["deltas"].get("agent", {}).get("process_cpu_seconds_total"),
                agent_cg,
                report["deltas"].get("agent", {}).get(DUMPCAP_CHILD_CPU),
                floor_seconds=triangle_floor,
            )
            report["triangleCheck"] = tri
            if tri["status"] == "FAIL":
                report["issues"].append("agent CPU triangle check failed: " + json.dumps(tri, sort_keys=True))
            elif tri["status"] == "unknown" and expected_engine == "dumpcap" and not capture_off:
                report["issues"].append("agent dumpcap triangle check unknown: " + tri.get("reason", ""))

    if "captureNodeSoftirq" in before or "captureNodeSoftirq" in after:
        node_res = node_softirq_delta(before.get("captureNodeSoftirq"), after.get("captureNodeSoftirq"))
        report["nodeSoftirq"] = node_res
        if node_res["status"] != "known":
            report["issues"].append("capture node softirq unknown: " + node_res.get("reason", ""))

    if report["issues"]:
        report["status"] = "INCOMPLETE"
    return report
