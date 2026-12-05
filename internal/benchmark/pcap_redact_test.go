package benchmark

import (
	"bytes"
	"encoding/binary"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gopacket/gopacket"
	"github.com/gopacket/gopacket/layers"
	"github.com/gopacket/gopacket/pcapgo"
	"github.com/quyenhl16/cap-mesh/internal/adapter/pcapng"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
)

func testRedactionMap(t *testing.T) *RedactionMap {
	t.Helper()
	examplePath := filepath.Join("..", "..", "benchmarks", "redact-map.example.json")
	rm, err := LoadRedactionMap(examplePath)
	if err != nil {
		t.Fatalf("load example redact map: %v", err)
	}
	return rm
}

func TestRedactPCAPRFC1624ChecksumsAndSequenceParity(t *testing.T) {
	dir := t.TempDir()
	rm := testRedactionMap(t)
	const runID uint32 = 0xaabbccdd

	srcMAC := [6]byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x03}
	dstMAC := [6]byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x04}

	// Packet 0: valid IPv4 + valid UDP checksum (Pod CIDR 172.16.x -> 198.18.x)
	ip0 := buildIPv4UDP("172.16.20.3", "172.16.20.4", 40000, 9000, buildCMB1Payload(runID, 0, 16), true)
	pkt0 := buildEthFrame(dstMAC, srcMAC, 0x0800, ip0)

	// Packet 1: offload-invalid UDP checksum (corrupt by +0x0505 before redaction) -> must preserve error delta!
	ip1 := buildIPv4UDP("198.51.100.13", "198.51.100.14", 40001, 9000, buildCMB1Payload(runID, 1, 16), true)
	origGoodUDP := binary.BigEndian.Uint16(ip1[26:28])
	origBadUDP := origGoodUDP ^ 0x0505
	binary.BigEndian.PutUint16(ip1[26:28], origBadUDP)
	pkt1 := buildEthFrame(dstMAC, srcMAC, 0x0800, ip1)

	// Packet 2: VXLAN with outer UDP checksum == 0 (must stay 0!) + inner Pod CIDR IPv4/UDP
	innerEth := buildEthFrame(dstMAC, srcMAC, 0x0800, buildIPv4UDP("172.16.20.3", "172.16.20.4", 40002, 9000, buildCMB1Payload(runID, 2, 16), true))
	pkt2 := buildVXLANFrame(dstMAC, srcMAC, "198.51.100.13", "198.51.100.14", innerEth, false)

	// Packet 3: IPIP (outer node IP -> inner Pod IP)
	pkt3 := buildEthFrame(dstMAC, srcMAC, 0x0800, buildIPIPPacket("198.51.100.13", "198.51.100.14", buildIPv4UDP("172.16.20.3", "172.16.20.4", 40003, 9000, buildCMB1Payload(runID, 3, 16), true)))

	rawPath := filepath.Join(dir, "raw.pcap")
	redactedPath := filepath.Join(dir, "redacted.pcap")
	writeCustomPCAP(t, rawPath, pcapMagicUsecLE, binary.LittleEndian, layers.LinkTypeEthernet, [][]byte{pkt0, pkt1, pkt2, pkt3}, nil)

	// Raw file MUST fail audit before redaction!
	rawAudit, err := AuditPathWithMap(rm, rawPath)
	if err != nil || len(rawAudit.Hits) == 0 {
		t.Fatalf("expected raw audit hits > 0, got err=%v hits=%d", err, len(rawAudit.Hits))
	}

	report, err := RedactPCAPWithMap(rawPath, redactedPath, rm, false)
	if err != nil {
		t.Fatalf("RedactPCAPWithMap failed: %v", err)
	}
	if report.PacketsRead != 4 || report.PacketsWritten != 4 {
		t.Fatalf("unexpected redact report: %+v", report)
	}

	// Redacted file MUST pass raw-byte + header audit with 0 hits!
	cleanAudit, err := AuditPathWithMap(rm, redactedPath)
	if err != nil || len(cleanAudit.Hits) != 0 {
		t.Fatalf("expected 0 audit hits after redact, got err=%v hits=%+v", err, cleanAudit.Hits)
	}

	// SequenceSetSHA256 & 4-cell evidence MUST match 100% between raw and redacted!
	snapPath := writeTestSnapshot(t, dir, runID, 4, []uint32{0, 1, 2, 3})
	rawVerify, err := VerifyPCAP(VerifyPCAPConfig{File: rawPath, ReceiverPath: snapPath})
	if err != nil {
		t.Fatal(err)
	}
	redVerify, err := VerifyPCAP(VerifyPCAPConfig{File: redactedPath, ReceiverPath: snapPath})
	if err != nil {
		t.Fatal(err)
	}
	if rawVerify.SequenceSetSHA256 != redVerify.SequenceSetSHA256 || rawVerify.Received != redVerify.Received {
		t.Fatalf("sequence mismatch raw vs redacted: %s vs %s", rawVerify.SequenceSetSHA256, redVerify.SequenceSetSHA256)
	}

	// Inspect rewritten packets to verify RFC 1624 checksums:
	f, _ := os.Open(redactedPath)
	defer f.Close()
	pr, err := newStrictPCAPReader(f)
	if err != nil {
		t.Fatal(err)
	}
	// Packet 0: IPv4 and UDP checksums valid!
	rp0, _, _, err := pr.readPacket()
	if err != nil {
		t.Fatal(err)
	}
	if ipChecksum(rp0[14:34]) != 0 {
		t.Fatalf("packet 0 IPv4 checksum invalid after RFC 1624 update: 0x%04x", ipChecksum(rp0[14:34]))
	}
	var s0, d0 [4]byte
	copy(s0[:], rp0[26:30])
	copy(d0[:], rp0[30:34])
	if got := binary.BigEndian.Uint16(rp0[40:42]); got == 0 || udpChecksumIPv4(s0, d0, rp0[34:]) != 0xffff {
		t.Fatalf("packet 0 UDP checksum invalid after RFC 1624 update: got=0x%04x verify=0x%04x", got, udpChecksumIPv4(s0, d0, rp0[34:]))
	}

	// Packet 1: offload-invalid UDP checksum MUST remain invalid (not repaired to valid)!
	rp1, _, _, err := pr.readPacket()
	if err != nil {
		t.Fatal(err)
	}
	var s1, d1 [4]byte
	copy(s1[:], rp1[26:30])
	copy(d1[:], rp1[30:34])
	if udpChecksumIPv4(s1, d1, rp1[34:]) == 0xffff {
		t.Fatal("packet 1 offload-invalid UDP checksum was silently repaired instead of RFC 1624 incremental update")
	}

	// Packet 2: VXLAN outer UDP checksum == 0 MUST stay 0!
	rp2, _, _, err := pr.readPacket()
	if err != nil {
		t.Fatal(err)
	}
	if outerCsum := binary.BigEndian.Uint16(rp2[40:42]); outerCsum != 0 {
		t.Fatalf("packet 2 VXLAN outer UDP checksum should remain 0, got 0x%04x", outerCsum)
	}
	// Verify inner IPv4 was rewritten from 172.16.20.4 -> 198.18.20.4
	innerDst := net.IP(rp2[14+20+8+8+14+16 : 14+20+8+8+14+20]).String()
	if innerDst != "198.18.20.4" {
		t.Fatalf("expected VXLAN inner dst 198.18.20.4, got %s", innerDst)
	}
}

func TestRedactPCAPFailClosedAndDropUnknown(t *testing.T) {
	dir := t.TempDir()
	rm := testRedactionMap(t)
	srcMAC := [6]byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x03}
	dstMAC := [6]byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x04}

	good := buildEthFrame(dstMAC, srcMAC, 0x0800, buildIPv4UDP("172.16.20.3", "172.16.20.4", 40000, 9000, buildCMB1Payload(0x12345678, 0, 16), true))
	arp := buildEthFrame([6]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, srcMAC, 0x0806, make([]byte, 28))
	// ICMP error packet (proto 1)
	icmp := make([]byte, 28)
	icmp[0] = 0x45
	binary.BigEndian.PutUint16(icmp[2:4], 28)
	icmp[9] = 1
	copy(icmp[12:16], net.ParseIP("198.51.100.14").To4())
	copy(icmp[16:20], net.ParseIP("198.51.100.13").To4())
	icmpFrame := buildEthFrame(dstMAC, srcMAC, 0x0800, icmp)

	inPath := filepath.Join(dir, "mixed.pcap")
	writeCustomPCAP(t, inPath, pcapMagicUsecLE, binary.LittleEndian, layers.LinkTypeEthernet, [][]byte{good, arp, icmpFrame}, nil)

	// Default fail-closed MUST return error!
	if _, err := RedactPCAPWithMap(inPath, filepath.Join(dir, "fail.pcap"), rm, false); err == nil {
		t.Fatal("expected fail-closed error on ARP/ICMP packets")
	}

	// With --drop-unknown, drops ARP & ICMP with counters and produces clean file!
	outPath := filepath.Join(dir, "clean.pcap")
	rep, err := RedactPCAPWithMap(inPath, outPath, rm, true)
	if err != nil {
		t.Fatalf("drop-unknown failed: %v", err)
	}
	if rep.PacketsRead != 3 || rep.PacketsWritten != 1 || len(rep.DroppedUnknownPackets) != 2 {
		t.Fatalf("unexpected drop-unknown report: %+v", rep)
	}
	audit, err := AuditPathWithMap(rm, outPath)
	if err != nil || len(audit.Hits) != 0 {
		t.Fatalf("expected 0 audit hits, got err=%v hits=%+v", err, audit.Hits)
	}
}

func TestRedactPCAPNGIfNameAndUnsafeBlocksOptions(t *testing.T) {
	dir := t.TempDir()
	rm := testRedactionMap(t)
	srcMAC := [6]byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x03}
	dstMAC := [6]byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x04}
	good := buildEthFrame(dstMAC, srcMAC, 0x0800, buildIPv4UDP("172.16.20.3", "172.16.20.4", 40000, 9000, buildCMB1Payload(0x11223344, 0, 16), true))

	// 1. Clean-SHB PCAPNG (if_name contains lab-node-04/capmesh/receiver-abc/cali123) -> default fail-closed SUCCEEDS and rewrites if_name!
	var cleanBuf bytes.Buffer
	ngClean, err := pcapgo.NewNgWriterInterface(&cleanBuf, pcapgo.NgInterface{
		Name:                "lab-node-04/capmesh/receiver-abc/cali123",
		LinkType:            layers.LinkTypeEthernet,
		SnapLength:          65535,
		TimestampResolution: 9,
	}, pcapgo.NgWriterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_ = ngClean.WritePacket(gopacket.CaptureInfo{Timestamp: time.Unix(1700000000, 0), CaptureLength: len(good), Length: len(good), InterfaceIndex: 0}, good)
	_ = ngClean.Flush()
	cleanCapPath := filepath.Join(dir, "clean-shb.pcapng")
	_ = os.WriteFile(cleanCapPath, cleanBuf.Bytes(), 0o644)

	outCap := filepath.Join(dir, "clean-shb.redacted.pcapng")
	rep, err := RedactPCAPWithMap(cleanCapPath, outCap, rm, false)
	if err != nil {
		t.Fatalf("redact clean-shb pcapng failed: %v", err)
	}
	if rep.RewrittenInterfaces["lab-node-04/capmesh/receiver-abc/cali123"] != "node-d/capmesh/receiver-abc/cali123" {
		t.Fatalf("unexpected rewritten interfaces: %+v", rep.RewrittenInterfaces)
	}
	audit, err := AuditPathWithMap(rm, outCap)
	if err != nil || len(audit.Hits) != 0 {
		t.Fatalf("expected 0 audit hits on redacted pcapng, got err=%v hits=%+v", err, audit.Hits)
	}

	// 2. CapMesh pcapng.Writer (includes gopacket SHB shb_hardware/shb_os/shb_userappl) + NRB block:
	//    default fail-closed MUST reject SHB options & NRB; --drop-unknown MUST strip them cleanly with counters!
	var buf bytes.Buffer
	w := pcapng.NewWriter(&buf, 1, time.Second)
	_ = w.WritePacket(domain.PacketBatch{
		NodeName:      "lab-node-04",
		InterfaceName: "cali123",
		Source:        domain.CaptureSource{TargetType: "workload", Namespace: "capmesh", PodName: "receiver-abc"},
	}, domain.Packet{
		Timestamp: time.Unix(1700000000, 0), CapturedLength: uint32(len(good)), OriginalLength: uint32(len(good)), LinkType: uint32(layers.LinkTypeEthernet), Data: good,
	})
	_ = w.Flush()
	var dirty bytes.Buffer
	dirty.Write(buf.Bytes())
	// NRB block: type=4, totalLen=16, body=4 zero bytes (end record), trailingLen=16
	var nrb [16]byte
	binary.LittleEndian.PutUint32(nrb[0:4], 4)
	binary.LittleEndian.PutUint32(nrb[4:8], 16)
	binary.LittleEndian.PutUint32(nrb[12:16], 16)
	dirty.Write(nrb[:])
	dirtyPath := filepath.Join(dir, "with-shb-opts-and-nrb.pcapng")
	_ = os.WriteFile(dirtyPath, dirty.Bytes(), 0o644)

	if _, err := RedactPCAPWithMap(dirtyPath, filepath.Join(dir, "fail-nrb.pcapng"), rm, false); err == nil {
		t.Fatal("expected fail-closed error on SHB options / NRB block")
	}
	strippedPath := filepath.Join(dir, "stripped-nrb.pcapng")
	repDrop, err := RedactPCAPWithMap(dirtyPath, strippedPath, rm, true)
	if err != nil {
		t.Fatalf("drop-unknown on SHB options + NRB failed: %v", err)
	}
	if repDrop.StrippedBlocks["name_resolution_block"] != 1 || repDrop.StrippedOptions["shb_userappl"] != 1 || repDrop.StrippedOptions["shb_hardware"] != 1 || repDrop.StrippedOptions["shb_os"] != 1 {
		t.Fatalf("expected stripped NRB + SHB options, got blocks=%+v opts=%+v", repDrop.StrippedBlocks, repDrop.StrippedOptions)
	}
	if repDrop.RewrittenInterfaces["lab-node-04/capmesh/receiver-abc/cali123"] != "node-d/capmesh/receiver-abc/cali123" {
		t.Fatalf("unexpected rewritten interfaces after drop-unknown: %+v", repDrop.RewrittenInterfaces)
	}
	audit2, err := AuditPathWithMap(rm, strippedPath)
	if err != nil || len(audit2.Hits) != 0 {
		t.Fatalf("expected 0 audit hits on stripped pcapng, got err=%v hits=%+v", err, audit2.Hits)
	}
}
