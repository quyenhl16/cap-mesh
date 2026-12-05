"""Unit tests for tshark-verify.py (Python 3.6+ stdlib only)."""
import importlib.util
import pathlib
import shutil
import struct
import tempfile
import unittest

_SPEC = importlib.util.spec_from_file_location("tshark_verify", pathlib.Path(__file__).with_name("tshark-verify.py"))
tshark_verify = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(tshark_verify)


def make_cmb1_hex(run_id, seq, ts_ns=1700000000000000000):
    hdr = struct.pack(">4sIIQ", b"CMB1", run_id, seq, ts_ns) + b"\x00" * 16
    return hdr.hex()


def make_eth_ipv4_udp(src_ip, dst_ip, sport, dport, payload):
    udp = struct.pack("!HHHH", sport, dport, 8 + len(payload), 0) + payload
    ip = struct.pack("!BBHHHBBH4s4s", 0x45, 0, 20 + len(udp), 1, 0, 64, 17, 0, src_ip, dst_ip)
    eth = b"\x02\x00\x00\x00\x00\x02\x02\x00\x00\x00\x00\x01" + struct.pack("!H", 0x0800)
    return eth + ip + udp


class TSharkVerifyTest(unittest.TestCase):
    def test_parse_multilayer_vxlan_and_interface_filter(self):
        run_id = 0x11223344
        outer_vxlan = "0800000000006400deadbeef"
        lines = [
            "node-d/capmesh/receiver/cali1\t" + make_cmb1_hex(run_id, 0),
            "node-d/capmesh/receiver/cali1\t" + outer_vxlan + "," + make_cmb1_hex(run_id, 2),
            "node-d/capmesh/receiver/cali1\t" + make_cmb1_hex(run_id, 2),  # duplicate
            "node-d/capmesh/receiver/cali1\t" + make_cmb1_hex(run_id ^ 0xffffffff, 1),  # warmup
            "node-d/capmesh/receiver/cali1\t" + make_cmb1_hex(0x99999999, 5),  # unknown run
            "node-d/capmesh/receiver/cali1\t" + make_cmb1_hex(run_id, 10),  # out of range for sent=5
            "node-d/bond2.1005\t" + make_cmb1_hex(run_id, 3),  # filtered out
        ]
        res = tshark_verify.parse_tshark_lines(lines, run_id, sent=5, interface_filter="cali1")
        self.assertEqual(res["received"], 2)
        self.assertEqual(res["duplicates"], 1)
        self.assertEqual(res["warmup"], 1)
        self.assertEqual(res["unknownRun"], 1)
        self.assertEqual(res["outOfRange"], 1)
        self.assertEqual(res["filteredOut"], 1)
        self.assertEqual(res["sequenceSetSha256"], tshark_verify.sequence_set_sha256([0, 2]))

    def test_live_tshark_plain_vxlan_and_ipip_if_available(self):
        if not shutil.which("tshark"):
            self.skipTest("tshark not installed on this host")
        run_id = 0xdeadbeef
        p0 = struct.pack(">4sIIQ", b"CMB1", run_id, 0, 1700000000) + b"\x00" * 16
        p1 = struct.pack(">4sIIQ", b"CMB1", run_id, 1, 1700000001) + b"\x00" * 16
        p2 = struct.pack(">4sIIQ", b"CMB1", run_id, 2, 1700000002) + b"\x00" * 16

        plain = make_eth_ipv4_udp(b"\xc6\x12\x00\x01", b"\xc6\x12\x00\x02", 12345, 9000, p0)
        inner_vxlan = make_eth_ipv4_udp(b"\xc6\x12\x00\x01", b"\xc6\x12\x00\x02", 12345, 9000, p1)
        vxlan_pkt = make_eth_ipv4_udp(b"\xc0\x00\x02\x0d", b"\xc0\x00\x02\x0e", 55555, 4789, struct.pack("!II", 0x08000000, 100 << 8) + inner_vxlan)
        inner_ip_udp = make_eth_ipv4_udp(b"\xc6\x12\x00\x01", b"\xc6\x12\x00\x02", 12345, 9000, p2)[14:]
        outer_ipip = struct.pack("!BBHHHBBH4s4s", 0x45, 0, 20 + len(inner_ip_udp), 3, 0, 64, 4, 0, b"\xc0\x00\x02\x0d", b"\xc0\x00\x02\x0e")
        ipip_pkt = b"\x02\x00\x00\x00\x00\x02\x02\x00\x00\x00\x00\x01" + struct.pack("!H", 0x0800) + outer_ipip + inner_ip_udp

        with tempfile.NamedTemporaryFile(suffix=".pcap", delete=False) as f:
            pcap_path = pathlib.Path(f.name)
            f.write(struct.pack("<IHHiIII", 0xa1b2c3d4, 2, 4, 0, 0, 65535, 1))
            for pkt in (plain, vxlan_pkt, ipip_pkt):
                f.write(struct.pack("<IIII", 1700000000, 0, len(pkt), len(pkt)))
                f.write(pkt)
        try:
            res = tshark_verify.run_tshark(pcap_path, run_id, sent=3)
            self.assertEqual(res["received"], 3)
            self.assertEqual(res["sequenceSetSha256"], tshark_verify.sequence_set_sha256([0, 1, 2]))
        finally:
            pcap_path.unlink()


if __name__ == "__main__":
    unittest.main()
