package benchmark

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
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

func buildCMB1Payload(runID, seq uint32, pad int) []byte {
	buf := make([]byte, HeaderSize+pad)
	encodeHeader(buf, runID, seq, time.Unix(1_700_000_000, int64(seq)*1000))
	return buf
}

func ipChecksum(b []byte) uint16 {
	var sum uint32
	for i := 0; i+1 < len(b); i += 2 {
		sum += uint32(binary.BigEndian.Uint16(b[i : i+2]))
	}
	if len(b)%2 == 1 {
		sum += uint32(b[len(b)-1]) << 8
	}
	for (sum >> 16) != 0 {
		sum = (sum & 0xffff) + (sum >> 16)
	}
	return ^uint16(sum)
}

func udpChecksumIPv4(src, dst [4]byte, udp []byte) uint16 {
	var pseudo [12]byte
	copy(pseudo[0:4], src[:])
	copy(pseudo[4:8], dst[:])
	pseudo[9] = 17
	binary.BigEndian.PutUint16(pseudo[10:12], uint16(len(udp)))
	var sum uint32
	for i := 0; i < 12; i += 2 {
		sum += uint32(binary.BigEndian.Uint16(pseudo[i : i+2]))
	}
	for i := 0; i+1 < len(udp); i += 2 {
		sum += uint32(binary.BigEndian.Uint16(udp[i : i+2]))
	}
	if len(udp)%2 == 1 {
		sum += uint32(udp[len(udp)-1]) << 8
	}
	for (sum >> 16) != 0 {
		sum = (sum & 0xffff) + (sum >> 16)
	}
	cs := ^uint16(sum)
	if cs == 0 {
		return 0xffff
	}
	return cs
}

func buildIPv4UDP(srcIP, dstIP string, sport, dport uint16, payload []byte, computeUDPCsum bool) []byte {
	src := net.ParseIP(srcIP).To4()
	dst := net.ParseIP(dstIP).To4()
	var s4, d4 [4]byte
	copy(s4[:], src)
	copy(d4[:], dst)

	udp := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint16(udp[0:2], sport)
	binary.BigEndian.PutUint16(udp[2:4], dport)
	binary.BigEndian.PutUint16(udp[4:6], uint16(len(udp)))
	copy(udp[8:], payload)
	if computeUDPCsum {
		binary.BigEndian.PutUint16(udp[6:8], udpChecksumIPv4(s4, d4, udp))
	}

	ip := make([]byte, 20+len(udp))
	ip[0] = 0x45
	binary.BigEndian.PutUint16(ip[2:4], uint16(len(ip)))
	ip[8] = 64
	ip[9] = 17
	copy(ip[12:16], src)
	copy(ip[16:20], dst)
	binary.BigEndian.PutUint16(ip[10:12], ipChecksum(ip[:20]))
	copy(ip[20:], udp)
	return ip
}

func buildEthFrame(dstMAC, srcMAC [6]byte, etherType uint16, payload []byte) []byte {
	frame := make([]byte, 14+len(payload))
	copy(frame[0:6], dstMAC[:])
	copy(frame[6:12], srcMAC[:])
	binary.BigEndian.PutUint16(frame[12:14], etherType)
	copy(frame[14:], payload)
	return frame
}

func buildVLANFrame(dstMAC, srcMAC [6]byte, outerTpid, innerEtherType uint16, vid uint16, payload []byte) []byte {
	vlan := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint16(vlan[0:2], vid)
	binary.BigEndian.PutUint16(vlan[2:4], innerEtherType)
	copy(vlan[4:], payload)
	return buildEthFrame(dstMAC, srcMAC, outerTpid, vlan)
}

func buildIPIPPacket(outerSrc, outerDst string, innerIPv4 []byte) []byte {
	ip := make([]byte, 20+len(innerIPv4))
	ip[0] = 0x45
	binary.BigEndian.PutUint16(ip[2:4], uint16(len(ip)))
	ip[8] = 64
	ip[9] = 4 // IPIP
	copy(ip[12:16], net.ParseIP(outerSrc).To4())
	copy(ip[16:20], net.ParseIP(outerDst).To4())
	binary.BigEndian.PutUint16(ip[10:12], ipChecksum(ip[:20]))
	copy(ip[20:], innerIPv4)
	return ip
}

func buildVXLANFrame(outerDstMAC, outerSrcMAC [6]byte, outerSrcIP, outerDstIP string, innerEth []byte, outerUDPCsum bool) []byte {
	vxlan := make([]byte, 8+len(innerEth))
	vxlan[0] = 0x08 // VNI flag
	vxlan[6] = 0x64
	copy(vxlan[8:], innerEth)
	outerIP := buildIPv4UDP(outerSrcIP, outerDstIP, 54321, 4789, vxlan, outerUDPCsum)
	return buildEthFrame(outerDstMAC, outerSrcMAC, 0x0800, outerIP)
}

func buildIPv6UDP(payload []byte) []byte {
	udp := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint16(udp[0:2], 12345)
	binary.BigEndian.PutUint16(udp[2:4], 9000)
	binary.BigEndian.PutUint16(udp[4:6], uint16(len(udp)))
	copy(udp[8:], payload)
	// Include 8-byte Hop-by-Hop extension header (next=17, len=0 -> 8 bytes)
	ext := []byte{17, 0, 0, 0, 0, 0, 0, 0}
	ip6 := make([]byte, 40+len(ext)+len(udp))
	ip6[0] = 0x60
	binary.BigEndian.PutUint16(ip6[4:6], uint16(len(ext)+len(udp)))
	ip6[6] = 0 // Hop-by-Hop
	ip6[7] = 64
	copy(ip6[40:], ext)
	copy(ip6[48:], udp)
	return ip6
}

func writeCustomPCAP(t *testing.T, path string, magic uint32, order binary.ByteOrder, linkType layers.LinkType, pkts [][]byte, origLens []int) {
	t.Helper()
	var buf bytes.Buffer
	var gh [24]byte
	binary.LittleEndian.PutUint32(gh[0:4], magic)
	order.PutUint16(gh[4:6], 2)
	order.PutUint16(gh[6:8], 4)
	order.PutUint32(gh[16:20], 65535)
	order.PutUint32(gh[20:24], uint32(linkType))
	buf.Write(gh[:])
	for i, pkt := range pkts {
		var ph [16]byte
		order.PutUint32(ph[0:4], 1700000000+uint32(i))
		order.PutUint32(ph[4:8], 1000)
		order.PutUint32(ph[8:12], uint32(len(pkt)))
		orig := len(pkt)
		if i < len(origLens) && origLens[i] > 0 {
			orig = origLens[i]
		}
		order.PutUint32(ph[12:16], uint32(orig))
		buf.Write(ph[:])
		buf.Write(pkt)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

func writeTestSnapshot(t *testing.T, dir string, runID uint32, expected uint64, receivedSeqs []uint32) string {
	t.Helper()
	seen := make([]uint64, (expected+63)/64)
	for _, s := range receivedSeqs {
		seen[s/64] |= uint64(1) << (s % 64)
	}
	snap := ReceiverSnapshot{
		SchemaVersion: 1,
		InstanceID:    "inst-1",
		Registration:  Registration{RunID: runID, WarmupID: runID ^ 0xffffffff, Expected: expected},
		Frozen:        true,
		Seen:          seen,
		Received:      uint64(len(receivedSeqs)),
	}
	path := filepath.Join(dir, "snapshot.json")
	data, _ := json.MarshalIndent(snap, "", "  ")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestVerifyPCAPFixturesAToL(t *testing.T) {
	dir := t.TempDir()
	const runID uint32 = 0x11223344
	dstMAC := [6]byte{0x02, 0x00, 0x00, 0x00, 0x04, 0x01}
	srcMAC := [6]byte{0x02, 0x00, 0x00, 0x00, 0x03, 0x01}

	snapPath := writeTestSnapshot(t, dir, runID, 4, []uint32{0, 1, 2}) // seq 3 missing at receiver -> SubscriberOnly!

	// (a)-(b) Classic PCAP variants: LE usec, LE nsec, BE usec, BE nsec
	for _, tc := range []struct {
		name  string
		magic uint32
		order binary.ByteOrder
	}{
		{"pcap_le_usec", pcapMagicUsecLE, binary.LittleEndian},
		{"pcap_le_nsec", pcapMagicNsecLE, binary.LittleEndian},
		{"pcap_be_usec", pcapMagicUsecBE, binary.BigEndian},
		{"pcap_be_nsec", pcapMagicNsecBE, binary.BigEndian},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var pkts [][]byte
			for seq := uint32(0); seq < 4; seq++ {
				ip := buildIPv4UDP("198.18.1.1", "198.18.1.2", 40000, 9000, buildCMB1Payload(runID, seq, 16), true)
				pkts = append(pkts, buildEthFrame(dstMAC, srcMAC, 0x0800, ip))
			}
			p := filepath.Join(dir, tc.name+".pcap")
			writeCustomPCAP(t, p, tc.magic, tc.order, layers.LinkTypeEthernet, pkts, nil)
			res, err := VerifyPCAP(VerifyPCAPConfig{File: p, ReceiverPath: snapPath})
			if err != nil {
				t.Fatalf("VerifyPCAP failed: %v", err)
			}
			if res.Validity != "complete" || res.Received != 4 || res.Evidence.Both.Count != 3 || res.Evidence.SubscriberOnly.Count != 1 {
				t.Fatalf("unexpected result: %+v", res)
			}
		})
	}

	// (c)-(g) Encapsulations: VLAN, QinQ, IPIP, VXLAN, LinuxSLL, LinuxSLL2, Raw IPv4/IPv6
	t.Run("vlan_ipip_vxlan_encaps", func(t *testing.T) {
		p0 := buildVLANFrame(dstMAC, srcMAC, 0x8100, 0x0800, 1005, buildIPv4UDP("198.18.1.1", "198.18.1.2", 40000, 9000, buildCMB1Payload(runID, 0, 16), true))
		innerVLAN := buildVLANFrame(dstMAC, srcMAC, 0x8100, 0x0800, 100, buildIPv4UDP("198.18.1.1", "198.18.1.2", 40000, 9000, buildCMB1Payload(runID, 1, 16), true))
		// QinQ: wrap outer 0x88a8 tag around inner 0x8100 tag
		p1 := buildVLANFrame(dstMAC, srcMAC, 0x88a8, 0x8100, 200, innerVLAN[14:])
		p2 := buildEthFrame(dstMAC, srcMAC, 0x0800, buildIPIPPacket("192.0.2.13", "192.0.2.14", buildIPv4UDP("198.18.1.1", "198.18.1.2", 40000, 9000, buildCMB1Payload(runID, 2, 16), true)))
		innerEth := buildEthFrame(dstMAC, srcMAC, 0x0800, buildIPv4UDP("198.18.1.1", "198.18.1.2", 40000, 9000, buildCMB1Payload(runID, 3, 16), true))
		p3 := buildVXLANFrame(dstMAC, srcMAC, "192.0.2.13", "192.0.2.14", innerEth, false)

		p := filepath.Join(dir, "encaps.pcap")
		writeCustomPCAP(t, p, pcapMagicUsecLE, binary.LittleEndian, layers.LinkTypeEthernet, [][]byte{p0, p1, p2, p3}, nil)
		res, err := VerifyPCAP(VerifyPCAPConfig{File: p, ReceiverPath: snapPath})
		if err != nil {
			t.Fatalf("VerifyPCAP encaps failed: %v", err)
		}
		if res.Received != 4 || res.ScanOnly != 0 || res.StrictOnly != 0 {
			t.Fatalf("unexpected encaps result: %+v", res)
		}
	})

	t.Run("linux_sll_sll2_and_raw_ipv6", func(t *testing.T) {
		// LinuxSLL (16 bytes header, proto at 14:16)
		ip0 := buildIPv4UDP("198.18.1.1", "198.18.1.2", 40000, 9000, buildCMB1Payload(runID, 0, 16), true)
		sll := make([]byte, 16+len(ip0))
		binary.BigEndian.PutUint16(sll[4:6], 6)
		copy(sll[6:12], srcMAC[:])
		binary.BigEndian.PutUint16(sll[14:16], 0x0800)
		copy(sll[16:], ip0)
		pSLL := filepath.Join(dir, "sll.pcap")
		writeCustomPCAP(t, pSLL, pcapMagicUsecLE, binary.LittleEndian, layers.LinkTypeLinuxSLL, [][]byte{sll}, nil)
		res, err := VerifyPCAP(VerifyPCAPConfig{File: pSLL, ReceiverPath: snapPath})
		if err != nil || res.Received != 1 {
			t.Fatalf("sll failed: err=%v res=%+v", err, res)
		}

		// LinuxSLL2 (20 bytes header, proto at 0:2)
		sll2 := make([]byte, 20+len(ip0))
		binary.BigEndian.PutUint16(sll2[0:2], 0x0800)
		sll2[11] = 6
		copy(sll2[12:18], srcMAC[:])
		copy(sll2[20:], ip0)
		pSLL2 := filepath.Join(dir, "sll2.pcap")
		writeCustomPCAP(t, pSLL2, pcapMagicUsecLE, binary.LittleEndian, layers.LinkTypeLinuxSLL2, [][]byte{sll2}, nil)
		res2, err := VerifyPCAP(VerifyPCAPConfig{File: pSLL2, ReceiverPath: snapPath})
		if err != nil || res2.Received != 1 {
			t.Fatalf("sll2 failed: err=%v res=%+v", err, res2)
		}

		// Raw IPv6 with extension header
		ip6 := buildIPv6UDP(buildCMB1Payload(runID, 1, 16))
		pRaw6 := filepath.Join(dir, "raw6.pcap")
		writeCustomPCAP(t, pRaw6, pcapMagicUsecLE, binary.LittleEndian, layers.LinkTypeRaw, [][]byte{ip6}, nil)
		res6, err := VerifyPCAP(VerifyPCAPConfig{File: pRaw6, ReceiverPath: snapPath})
		if err != nil || res6.Received != 1 {
			t.Fatalf("raw ipv6 failed: err=%v res=%+v", err, res6)
		}
	})

	// (h)-(i) Multi-interface + Multi-SHB PCAPNG + custom if_tsresol
	t.Run("pcapng_multi_iface_multi_shb_tsresol", func(t *testing.T) {
		var section1, section2 bytes.Buffer
		w1, err := pcapgo.NewNgWriterInterface(&section1, pcapgo.NgInterface{Name: "node-d/capmesh/receiver/cali123", LinkType: layers.LinkTypeEthernet, SnapLength: 65535, TimestampResolution: 9}, pcapgo.DefaultNgWriterOptions)
		if err != nil {
			t.Fatal(err)
		}
		if2, err := w1.AddInterface(pcapgo.NgInterface{Name: "node-d/bond2.1005", LinkType: layers.LinkTypeEthernet, SnapLength: 65535, TimestampResolution: pcapgo.NgResolution(0x80 | 20)})
		if err != nil {
			t.Fatal(err)
		}
		pkt0 := buildEthFrame(dstMAC, srcMAC, 0x0800, buildIPv4UDP("198.18.1.1", "198.18.1.2", 40000, 9000, buildCMB1Payload(runID, 0, 16), true))
		pkt1 := buildEthFrame(dstMAC, srcMAC, 0x0800, buildIPv4UDP("198.18.1.1", "198.18.1.2", 40000, 9000, buildCMB1Payload(runID, 1, 16), true))
		_ = w1.WritePacket(gopacket.CaptureInfo{Timestamp: time.Unix(1700000000, 123456789), CaptureLength: len(pkt0), Length: len(pkt0), InterfaceIndex: 0}, pkt0)
		_ = w1.WritePacket(gopacket.CaptureInfo{Timestamp: time.Unix(1700000001, 0), CaptureLength: len(pkt1), Length: len(pkt1), InterfaceIndex: if2}, pkt1)
		_ = w1.Flush()

		// Second section (mergecap style)
		w2, err := pcapgo.NewNgWriterInterface(&section2, pcapgo.NgInterface{Name: "node-d/capmesh/receiver/cali123", LinkType: layers.LinkTypeEthernet, SnapLength: 65535, TimestampResolution: 9}, pcapgo.DefaultNgWriterOptions)
		if err != nil {
			t.Fatal(err)
		}
		pkt2 := buildEthFrame(dstMAC, srcMAC, 0x0800, buildIPv4UDP("198.18.1.1", "198.18.1.2", 40000, 9000, buildCMB1Payload(runID, 2, 16), true))
		_ = w2.WritePacket(gopacket.CaptureInfo{Timestamp: time.Unix(1700000002, 0), CaptureLength: len(pkt2), Length: len(pkt2), InterfaceIndex: 0}, pkt2)
		_ = w2.Flush()

		merged := filepath.Join(dir, "merged.pcapng")
		if err := os.WriteFile(merged, append(section1.Bytes(), section2.Bytes()...), 0o644); err != nil {
			t.Fatal(err)
		}
		res, err := VerifyPCAP(VerifyPCAPConfig{File: merged, ReceiverPath: snapPath, InterfaceFilter: "cali123"})
		if err != nil {
			t.Fatalf("multi-shb verify failed: %v", err)
		}
		if res.Sections != 2 || res.Received != 2 || res.FilteredOutPackets != 1 {
			t.Fatalf("unexpected multi-shb result: %+v", res)
		}
	})

	// (j) Fake CMB1 inside non-UDP / mid-payload offset > 0 -> strict rejects (scanOnly > 0), scan accepts
	t.Run("strict_vs_scan_rule_mismatch", func(t *testing.T) {
		good := buildEthFrame(dstMAC, srcMAC, 0x0800, buildIPv4UDP("198.18.1.1", "198.18.1.2", 40000, 9000, buildCMB1Payload(runID, 0, 16), true))
		// Mid-payload CMB1 at offset 8 inside UDP payload (not offset 0)
		shiftedPayload := append([]byte("PREFIX!!"), buildCMB1Payload(runID, 1, 8)...)
		shifted := buildEthFrame(dstMAC, srcMAC, 0x0800, buildIPv4UDP("198.18.1.1", "198.18.1.2", 40000, 9000, shiftedPayload, true))
		p := filepath.Join(dir, "shifted.pcap")
		writeCustomPCAP(t, p, pcapMagicUsecLE, binary.LittleEndian, layers.LinkTypeEthernet, [][]byte{good, shifted}, nil)

		strictRes, err := VerifyPCAP(VerifyPCAPConfig{File: p, ReceiverPath: snapPath, MatchMode: MatchStrict})
		if err != nil {
			t.Fatal(err)
		}
		if strictRes.Received != 1 || strictRes.ScanOnly != 1 || strictRes.StrictOnly != 0 || strictRes.Malformed != 1 {
			t.Fatalf("unexpected strict result: %+v", strictRes)
		}

		scanRes, err := VerifyPCAP(VerifyPCAPConfig{File: p, ReceiverPath: snapPath, MatchMode: MatchScan})
		if err != nil {
			t.Fatal(err)
		}
		if scanRes.Received != 2 || scanRes.ScanOnly != 1 {
			t.Fatalf("unexpected scan result: %+v", scanRes)
		}
	})

	// (k) Truncated capture files (PCAP mid-payload, PCAP 0-byte payload after header, PCAPNG truncated) & snaplen truncation
	t.Run("truncated_files_and_snaplen", func(t *testing.T) {
		good := buildEthFrame(dstMAC, srcMAC, 0x0800, buildIPv4UDP("198.18.1.1", "198.18.1.2", 40000, 9000, buildCMB1Payload(runID, 0, 16), true))
		// Snaplen-truncated UDP packet
		pSnap := filepath.Join(dir, "snaplen.pcap")
		writeCustomPCAP(t, pSnap, pcapMagicUsecLE, binary.LittleEndian, layers.LinkTypeEthernet, [][]byte{good[:46]}, []int{len(good)})
		resSnap, err := VerifyPCAP(VerifyPCAPConfig{File: pSnap, ReceiverPath: snapPath})
		if err != nil || resSnap.Validity != "complete" || resSnap.Received != 0 || resSnap.Malformed != 1 {
			t.Fatalf("expected malformed snaplen packet, got err=%v res=%+v", err, resSnap)
		}

		// File truncated mid-payload
		pFull := filepath.Join(dir, "full.pcap")
		writeCustomPCAP(t, pFull, pcapMagicUsecLE, binary.LittleEndian, layers.LinkTypeEthernet, [][]byte{good}, nil)
		raw, _ := os.ReadFile(pFull)
		pTruncMid := filepath.Join(dir, "trunc-mid.pcap")
		_ = os.WriteFile(pTruncMid, raw[:len(raw)-5], 0o644)
		resMid, err := VerifyPCAP(VerifyPCAPConfig{File: pTruncMid, ReceiverPath: snapPath})
		if err == nil || resMid.Validity != "incomplete" {
			t.Fatalf("expected incomplete for truncated pcap, got err=%v res=%+v", err, resMid)
		}

		// File truncated right after 16-byte packet header (0 payload bytes left!)
		pTruncZero := filepath.Join(dir, "trunc-zero.pcap")
		_ = os.WriteFile(pTruncZero, raw[:24+16], 0o644)
		resZero, err := VerifyPCAP(VerifyPCAPConfig{File: pTruncZero, ReceiverPath: snapPath})
		if err == nil || resZero.Validity != "incomplete" {
			t.Fatalf("expected incomplete for 0-payload truncated pcap, got err=%v res=%+v", err, resZero)
		}

		// Truncated PCAPNG
		var ngBuf bytes.Buffer
		w := pcapng.NewWriter(&ngBuf, 1, time.Second)
		_ = w.WritePacket(domain.PacketBatch{NodeName: "node-d", InterfaceName: "cali1"}, domain.Packet{
			Timestamp: time.Now(), CapturedLength: uint32(len(good)), OriginalLength: uint32(len(good)), LinkType: uint32(layers.LinkTypeEthernet), Data: good,
		})
		_ = w.Flush()
		pNgTrunc := filepath.Join(dir, "trunc.pcapng")
		_ = os.WriteFile(pNgTrunc, ngBuf.Bytes()[:ngBuf.Len()-10], 0o644)
		resNg, err := VerifyPCAP(VerifyPCAPConfig{File: pNgTrunc, ReceiverPath: snapPath})
		if err == nil || resNg.Validity != "incomplete" {
			t.Fatalf("expected incomplete for truncated pcapng, got err=%v res=%+v", err, resNg)
		}
	})

	// (l) Live result cross-check & ArtifactRun exclusion in ValidateComparable
	t.Run("live_cross_check_and_artifact_run_exclusion", func(t *testing.T) {
		var pkts [][]byte
		for seq := uint32(0); seq < 4; seq++ {
			pkts = append(pkts, buildEthFrame(dstMAC, srcMAC, 0x0800, buildIPv4UDP("198.18.1.1", "198.18.1.2", 40000, 9000, buildCMB1Payload(runID, seq, 16), true)))
		}
		p := filepath.Join(dir, "live.pcap")
		writeCustomPCAP(t, p, pcapMagicUsecLE, binary.LittleEndian, layers.LinkTypeEthernet, pkts, nil)

		snapBytes, _ := os.ReadFile(snapPath)
		var snap ReceiverSnapshot
		_ = json.Unmarshal(snapBytes, &snap)
		subSeen := []uint64{0b1111}
		ev := compareSequences(4, snap.Seen, subSeen)
		liveRes := Result{
			SchemaVersion:    ResultSchemaVersion,
			ArtifactRun:      true,
			RunID:            "11223344",
			Validity:         "complete",
			Verdict:          "PASS",
			ReceiverSnapshot: &snap,
			Config:           ResultConfig{Subscribers: 1, PacketSize: 512, PacketRate: 100, Duration: time.Second},
			Metrics:          ResultMetrics{ReceiverDelivery: &DeliveryMetrics{Received: 3, Missing: 1}},
			Subscribers: []SubscriberResult{{
				Index: 0, Status: "eof", Seen: subSeen, Received: 4, Evidence: &ev,
			}},
		}
		livePath := filepath.Join(dir, "live-result.json")
		if err := WriteResult(livePath, liveRes); err != nil {
			t.Fatal(err)
		}
		// Receiver can also be loaded directly from full Result v2 JSON!
		res, err := VerifyPCAP(VerifyPCAPConfig{File: p, ReceiverPath: livePath, LivePath: livePath, SubscriberIndex: 0})
		if err != nil || res.LiveComparison == nil || !res.LiveComparison.Match {
			t.Fatalf("expected live match, got err=%v cmp=%+v", err, res.LiveComparison)
		}
		// Mismatch check
		liveRes.Subscribers[0].Seen = []uint64{0b0111}
		liveRes.Subscribers[0].Received = 3
		mismatchPath := filepath.Join(dir, "live-mismatch.json")
		_ = WriteResult(mismatchPath, liveRes)
		resMis, err := VerifyPCAP(VerifyPCAPConfig{File: p, ReceiverPath: livePath, LivePath: mismatchPath, SubscriberIndex: 0})
		if err != nil || resMis.LiveComparison == nil || resMis.LiveComparison.Match || resMis.LiveComparison.OnlyInPCAP != 1 {
			t.Fatalf("expected live mismatch onlyInPcap=1, got err=%v cmp=%+v", err, resMis.LiveComparison)
		}
		// ValidateComparable rejects ArtifactRun
		normal := liveRes
		normal.ArtifactRun = false
		if err := ValidateComparable(liveRes, normal); err == nil {
			t.Fatal("expected ValidateComparable to reject artifactRun")
		}
	})
}

func TestVerifyPCAPRealTcpdumpGolden(t *testing.T) {
	pcapPath := filepath.Join("testdata", "tcpdump-golden.pcap")
	snapPath := filepath.Join("testdata", "tcpdump-golden.snapshot.json")
	res, err := VerifyPCAP(VerifyPCAPConfig{File: pcapPath, ReceiverPath: snapPath, MatchMode: MatchStrict})
	if err != nil {
		t.Fatalf("verify real tcpdump golden failed: %v", err)
	}
	if res.Validity != "complete" || res.Received != 20 || res.Evidence.Both.Count != 20 || res.Evidence.ReceiverOnly.Count != 0 || res.Evidence.SubscriberOnly.Count != 0 || res.Evidence.Neither.Count != 0 || res.ScanOnly != 0 || res.StrictOnly != 0 {
		t.Fatalf("unexpected real tcpdump golden result: %+v", res)
	}
	const wantSHA = "9cfbaaab688df1c3f9fc1198dcc26b0de5a321a57c60e6ba87c3fc80afbf03bd"
	if res.SequenceSetSHA256 != wantSHA {
		t.Fatalf("sequenceSetSha256 = %s, want %s", res.SequenceSetSHA256, wantSHA)
	}
}
