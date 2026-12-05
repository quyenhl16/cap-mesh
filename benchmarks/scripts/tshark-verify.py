"""Independent Wireshark/TShark verifier for CapMesh CMB1 captures. Python 3.6+ stdlib only."""
import argparse
import hashlib
import json
import pathlib
import struct
import subprocess
import sys

CMB1_HEX_PREFIX = "434d4231"
CMB1_MIN_HEX_LEN = 40  # 20 bytes


def sequence_set_sha256(sequences):
    """Canonical SHA-256 matching Go benchmark.SequenceSetSHA256."""
    h = hashlib.sha256()
    for seq in sorted(sequences):
        h.update((str(seq) + "\n").encode("ascii"))
    return h.hexdigest()


def parse_tshark_lines(lines, run_id, sent=0, interface_filter=""):
    warmup_id = run_id ^ 0xffffffff
    seen = set()
    duplicates = 0
    warmup = 0
    unknown_run = 0
    out_of_range = 0
    matched_lines = 0
    filtered_out = 0

    for raw_line in lines:
        line = raw_line.rstrip("\r\n")
        if not line:
            continue
        if interface_filter:
            parts = line.split("\t", 1)
            if len(parts) != 2:
                continue
            iface_name, payload_field = parts[0], parts[1]
            if iface_name != interface_filter and interface_filter not in iface_name:
                filtered_out += 1
                continue
        else:
            payload_field = line.split("\t")[-1]

        # VXLAN/IPIP packets return comma-separated outer,inner udp.payload values.
        chosen = None
        for token in payload_field.split(","):
            cleaned = token.strip().replace(":", "").lower()
            if len(cleaned) >= CMB1_MIN_HEX_LEN and cleaned.startswith(CMB1_HEX_PREFIX):
                chosen = cleaned
                break
        if chosen is None:
            continue
        matched_lines += 1
        header_bytes = bytes.fromhex(chosen[:CMB1_MIN_HEX_LEN])
        _, pkt_run_id, seq, _ = struct.unpack(">4sIIQ", header_bytes)
        if pkt_run_id != run_id:
            if pkt_run_id == warmup_id:
                warmup += 1
            else:
                unknown_run += 1
            continue
        if sent > 0 and seq >= sent:
            out_of_range += 1
            continue
        if seq in seen:
            duplicates += 1
        else:
            seen.add(seq)

    return {
        "schemaVersion": 1,
        "runId": "{:08x}".format(run_id),
        "sent": sent,
        "interfaceFilter": interface_filter,
        "matchedLines": matched_lines,
        "filteredOut": filtered_out,
        "received": len(seen),
        "duplicates": duplicates,
        "warmup": warmup,
        "unknownRun": unknown_run,
        "outOfRange": out_of_range,
        "sequenceSetSha256": sequence_set_sha256(seen),
    }


def run_tshark(file_path, run_id, sent=0, interface_filter="", tshark_bin="tshark"):
    cmd = [
        tshark_bin,
        "-r", str(file_path),
        "-Y", "udp.payload[0:4] == 43:4d:42:31",
        "-T", "fields",
    ]
    if interface_filter:
        cmd += ["-e", "frame.interface_name"]
    cmd += ["-e", "udp.payload"]
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
    if proc.returncode != 0:
        raise RuntimeError("tshark failed (rc={}): {}".format(proc.returncode, proc.stderr.strip()))
    result = parse_tshark_lines(proc.stdout.splitlines(), run_id, sent=sent, interface_filter=interface_filter)
    result["file"] = str(file_path)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", required=True, help="PCAP or PCAPNG capture file")
    parser.add_argument("--run-id", help="expected 8-char hex runId (defaults to --verify-json runId)")
    parser.add_argument("--sent", type=int, default=0, help="expected packet count (defaults to --verify-json sent)")
    parser.add_argument("--interface", default="", help="optional PCAPNG frame.interface_name filter")
    parser.add_argument("--verify-json", help="optional verify-pcap output JSON for 100% cross-check")
    parser.add_argument("--tshark", default="tshark", help="tshark executable path")
    parser.add_argument("--output", help="optional JSON output file")
    options = parser.parse_args(argv)

    verify_doc = None
    if options.verify_json:
        verify_doc = json.loads(pathlib.Path(options.verify_json).read_text(encoding="utf-8"))

    run_id_hex = options.run_id or (verify_doc.get("runId") if verify_doc else None)
    if not run_id_hex:
        parser.error("--run-id or --verify-json is required")
    run_id = int(run_id_hex.replace("0x", ""), 16)
    sent = options.sent if options.sent > 0 else (int(verify_doc.get("sent", 0)) if verify_doc else 0)
    iface = options.interface or (verify_doc.get("interfaceFilter", "") if verify_doc else "")

    result = run_tshark(options.file, run_id, sent=sent, interface_filter=iface, tshark_bin=options.tshark)
    exit_code = 0
    if verify_doc is not None:
        sha_match = result["sequenceSetSha256"] == verify_doc.get("sequenceSetSha256")
        recv_match = result["received"] == verify_doc.get("received")
        result["crossCheck"] = {
            "verifyJson": str(options.verify_json),
            "match": bool(sha_match and recv_match),
            "sequenceSetSha256Match": sha_match,
            "receivedMatch": recv_match,
            "verifyReceived": verify_doc.get("received"),
            "verifySequenceSetSha256": verify_doc.get("sequenceSetSha256"),
        }
        if not result["crossCheck"]["match"]:
            exit_code = 1

    encoded = json.dumps(result, indent=2, sort_keys=True) + "\n"
    if options.output:
        pathlib.Path(options.output).write_text(encoded, encoding="utf-8")
    else:
        sys.stdout.write(encoded)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
