package benchmark

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gopacket/gopacket/layers"
)

const (
	MatchStrict = "strict"
	MatchScan   = "scan"

	pcapMagicUsecLE = 0xa1b2c3d4
	pcapMagicNsecLE = 0xa1b23c4d
	pcapMagicUsecBE = 0xd4c3b2a1
	pcapMagicNsecBE = 0x4d3cb2a1
	pcapngBlockSHB  = 0x0a0d0d0a

	maxTunnelDepth = 4
)

type VerifyPCAPConfig struct {
	File            string
	ReceiverPath    string
	LivePath        string
	SubscriberIndex int
	Sent            uint64
	RunIDHex        string
	InterfaceFilter string
	MatchMode       string
}

type LiveComparison struct {
	SubscriberIndex int      `json:"subscriberIndex"`
	Match           bool     `json:"match"`
	BitsetMatch     bool     `json:"bitsetMatch"`
	EvidenceMatch   bool     `json:"evidenceMatch"`
	LiveReceived    uint64   `json:"liveReceived"`
	PCAPReceived    uint64   `json:"pcapReceived"`
	OnlyInLive      uint64   `json:"onlyInLive"`
	OnlyInPCAP      uint64   `json:"onlyInPcap"`
	OnlyInLiveEx    []uint32 `json:"onlyInLiveExamples,omitempty"`
	OnlyInPCAPEx    []uint32 `json:"onlyInPcapExamples,omitempty"`
}

type VerifyPCAPResult struct {
	SchemaVersion           int             `json:"schemaVersion"`
	Validity                string          `json:"validity"`
	Error                   string          `json:"error,omitempty"`
	File                    string          `json:"file"`
	Format                  string          `json:"format"`
	MatchMode               string          `json:"matchMode"`
	RunID                   string          `json:"runId"`
	Sent                    uint64          `json:"sent"`
	InterfaceFilter         string          `json:"interfaceFilter,omitempty"`
	Interfaces              []string        `json:"interfaces,omitempty"`
	Sections                int             `json:"sections,omitempty"`
	TotalPackets            uint64          `json:"totalPackets"`
	MatchedInterfacePackets uint64          `json:"matchedInterfacePackets"`
	FilteredOutPackets      uint64          `json:"filteredOutPackets"`
	Received                uint64          `json:"received"`
	Duplicates              uint64          `json:"duplicates"`
	Warmup                  uint64          `json:"warmup"`
	UnknownRun              uint64          `json:"unknownRun"`
	Malformed               uint64          `json:"malformed"`
	OutOfRange              uint64          `json:"outOfRange"`
	ScanOnly                uint64          `json:"scanOnly"`
	StrictOnly              uint64          `json:"strictOnly"`
	SequenceSetSHA256       string          `json:"sequenceSetSha256"`
	Seen                    []uint64        `json:"seen,omitempty"`
	Evidence                *Evidence       `json:"evidence,omitempty"`
	LiveComparison          *LiveComparison `json:"liveComparison,omitempty"`
}

// LoadReceiverSnapshot loads either a standalone ReceiverSnapshot (schemaVersion 1)
// or extracts ReceiverSnapshot from a full benchmark Result (schemaVersion 2).
func LoadReceiverSnapshot(path string) (ReceiverSnapshot, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return ReceiverSnapshot{}, fmt.Errorf("read receiver snapshot: %w", err)
	}
	var probe struct {
		SchemaVersion    int               `json:"schemaVersion"`
		ReceiverSnapshot *ReceiverSnapshot `json:"receiverSnapshot"`
	}
	if err := json.Unmarshal(data, &probe); err != nil {
		return ReceiverSnapshot{}, fmt.Errorf("decode receiver JSON: %w", err)
	}
	var snap ReceiverSnapshot
	switch probe.SchemaVersion {
	case 1:
		if err := json.Unmarshal(data, &snap); err != nil {
			return ReceiverSnapshot{}, fmt.Errorf("decode receiver snapshot: %w", err)
		}
	case ResultSchemaVersion:
		if probe.ReceiverSnapshot == nil {
			return ReceiverSnapshot{}, errors.New("result JSON does not contain receiverSnapshot")
		}
		snap = *probe.ReceiverSnapshot
	default:
		return ReceiverSnapshot{}, fmt.Errorf("unsupported receiver JSON schemaVersion %d", probe.SchemaVersion)
	}
	if err := validateSnapshot(snap, snap.Registration, snap.InstanceID); err != nil {
		return ReceiverSnapshot{}, err
	}
	return snap, nil
}

// SequenceSetSHA256 computes a canonical SHA-256 hex digest over the sorted
// unique sequence numbers in a bitset (newline-delimited decimal integers,
// identical to tshark-verify.py).
func SequenceSetSHA256(seen []uint64, sent uint64) string {
	h := sha256.New()
	var buf [32]byte
	for seq := uint64(0); seq < sent; seq++ {
		if seen[seq/64]&(uint64(1)<<(seq%64)) != 0 {
			b := strconv.AppendUint(buf[:0], seq, 10)
			b = append(b, '\n')
			_, _ = h.Write(b)
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func VerifyPCAP(cfg VerifyPCAPConfig) (VerifyPCAPResult, error) {
	if cfg.MatchMode == "" {
		cfg.MatchMode = MatchStrict
	}
	res := VerifyPCAPResult{
		SchemaVersion:   1,
		Validity:        "incomplete",
		File:            cfg.File,
		MatchMode:       cfg.MatchMode,
		InterfaceFilter: cfg.InterfaceFilter,
	}
	if cfg.MatchMode != MatchStrict && cfg.MatchMode != MatchScan {
		res.Error = fmt.Sprintf("invalid match mode %q (want strict or scan)", cfg.MatchMode)
		return res, errors.New(res.Error)
	}
	if strings.TrimSpace(cfg.File) == "" || strings.TrimSpace(cfg.ReceiverPath) == "" {
		res.Error = "both --file and --receiver are required"
		return res, errors.New(res.Error)
	}
	snap, err := LoadReceiverSnapshot(cfg.ReceiverPath)
	if err != nil {
		res.Error = err.Error()
		return res, err
	}
	sent := cfg.Sent
	if sent == 0 {
		sent = snap.Registration.Expected
	}
	if sent < 1 || sent > snap.Registration.Expected {
		res.Error = fmt.Sprintf("sent %d must be between 1 and receiver expected %d", sent, snap.Registration.Expected)
		return res, errors.New(res.Error)
	}
	runID := snap.Registration.RunID
	if strings.TrimSpace(cfg.RunIDHex) != "" {
		parsed, err := strconv.ParseUint(strings.TrimPrefix(strings.TrimSpace(cfg.RunIDHex), "0x"), 16, 32)
		if err != nil {
			res.Error = fmt.Sprintf("invalid --run-id %q: %v", cfg.RunIDHex, err)
			return res, errors.New(res.Error)
		}
		if uint32(parsed) != runID {
			res.Error = fmt.Sprintf("run-id mismatch: flag=%08x receiver=%08x", uint32(parsed), runID)
			return res, errors.New(res.Error)
		}
	}
	res.RunID = fmt.Sprintf("%08x", runID)
	res.Sent = sent

	file, err := os.Open(cfg.File)
	if err != nil {
		res.Error = fmt.Sprintf("open capture file: %v", err)
		return res, err
	}
	defer file.Close()

	br := bufio.NewReaderSize(file, 256*1024)
	magicBytes, err := br.Peek(4)
	if err != nil {
		res.Error = fmt.Sprintf("read capture magic: %v", err)
		return res, err
	}
	magicLE := binary.LittleEndian.Uint32(magicBytes)

	primary := NewSequenceAnalyzer(runID, sent)
	warmupID := runID ^ 0xffffffff
	ifaceSet := make(map[string]struct{})

	processPacket := func(linkType layers.LinkType, data []byte, capLen, origLen int, ifaceName string) {
		res.TotalPackets++
		if ifaceName != "" {
			ifaceSet[ifaceName] = struct{}{}
		}
		if cfg.InterfaceFilter != "" {
			if ifaceName != cfg.InterfaceFilter && !strings.Contains(ifaceName, cfg.InterfaceFilter) {
				res.FilteredOutPackets++
				return
			}
		}
		res.MatchedInterfacePackets++

		// Evaluate both strict and scan decoders for full transparency.
		strictPayload, strictOK := extractStrictUDPPayload(linkType, data, capLen, origLen)
		var strictRunID, strictSeq uint32
		strictHasCMB1 := false
		if strictOK && len(strictPayload) >= HeaderSize && bytes.Equal(strictPayload[:4], packetMagic) {
			strictRunID = binary.BigEndian.Uint32(strictPayload[4:8])
			strictSeq = binary.BigEndian.Uint32(strictPayload[8:12])
			strictHasCMB1 = true
		}
		strictMatchedTarget := strictHasCMB1 && strictRunID == runID && uint64(strictSeq) < sent

		scanSeq, _, scanMatchedRun := decodeHeader(data, runID)
		scanMatchedTarget := scanMatchedRun && uint64(scanSeq) < sent

		if scanMatchedTarget && !strictMatchedTarget {
			res.ScanOnly++
		}
		if strictMatchedTarget && !scanMatchedTarget {
			res.StrictOnly++
		}

		if cfg.MatchMode == MatchScan {
			primary.Observe(data, time.Time{})
		} else {
			observeStrict(primary, strictHasCMB1, strictRunID, strictSeq, warmupID)
		}
	}

	if magicLE == pcapngBlockSHB {
		res.Format = "pcapng"
		sections, err := readStrictPCAPNG(br, processPacket)
		if err != nil {
			res.Error = fmt.Sprintf("read pcapng: %v", err)
			return res, err
		}
		res.Sections = sections
	} else {
		res.Format = "pcap"
		if cfg.InterfaceFilter != "" {
			res.Error = "--interface filter is only supported for PCAPNG files"
			return res, errors.New(res.Error)
		}
		pr, err := newStrictPCAPReader(br)
		if err != nil {
			res.Error = fmt.Sprintf("open pcap: %v", err)
			return res, err
		}
		for {
			data, capLen, origLen, err := pr.readPacket()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				res.Error = fmt.Sprintf("read pcap packet: %v", err)
				return res, err
			}
			processPacket(pr.linkType, data, capLen, origLen, "")
		}
	}

	for name := range ifaceSet {
		res.Interfaces = append(res.Interfaces, name)
	}
	sort.Strings(res.Interfaces)

	analysis := primary.Result()
	res.Validity = "complete"
	res.Received = analysis.Received
	res.Duplicates = analysis.Duplicates
	res.Warmup = analysis.Warmup
	res.UnknownRun = analysis.UnknownRun
	res.Malformed = analysis.Malformed
	res.OutOfRange = analysis.OutOfRange
	res.Seen = append([]uint64(nil), primary.seen...)
	res.SequenceSetSHA256 = SequenceSetSHA256(primary.seen, sent)
	evidence := compareSequences(sent, snap.Seen, primary.seen)
	res.Evidence = &evidence

	if strings.TrimSpace(cfg.LivePath) != "" {
		live, err := ReadResult(cfg.LivePath)
		if err != nil {
			res.Validity = "incomplete"
			res.Error = fmt.Sprintf("read --live result: %v", err)
			return res, err
		}
		if cfg.SubscriberIndex < 0 || cfg.SubscriberIndex >= len(live.Subscribers) {
			res.Validity = "incomplete"
			res.Error = fmt.Sprintf("subscriber index %d out of range (have %d)", cfg.SubscriberIndex, len(live.Subscribers))
			return res, errors.New(res.Error)
		}
		if live.RunID != res.RunID {
			res.Validity = "incomplete"
			res.Error = fmt.Sprintf("live result runId %s differs from receiver %s", live.RunID, res.RunID)
			return res, errors.New(res.Error)
		}
		sub := live.Subscribers[cfg.SubscriberIndex]
		cmp := compareLiveBitset(sent, sub, primary.seen, evidence)
		res.LiveComparison = &cmp
	}
	return res, nil
}

func observeStrict(a *Analyzer, hasCMB1 bool, pktRunID, seq, warmupID uint32) {
	if !hasCMB1 {
		a.malformed++
		return
	}
	if pktRunID != a.runID {
		if pktRunID == warmupID {
			a.warmup++
		} else {
			a.unknownRun++
		}
		return
	}
	if uint64(seq) >= a.expected {
		a.outOfRange++
		return
	}
	word := seq / 64
	mask := uint64(1) << (seq % 64)
	if a.seen[word]&mask != 0 {
		a.duplicates++
		return
	}
	if a.haveHighest && seq < a.highest {
		a.outOfOrder++
	}
	if !a.haveHighest || seq > a.highest {
		a.highest = seq
		a.haveHighest = true
	}
	a.seen[word] |= mask
	a.received++
}

func compareLiveBitset(sent uint64, sub SubscriberResult, pcapSeen []uint64, pcapEv Evidence) LiveComparison {
	cmp := LiveComparison{
		SubscriberIndex: sub.Index,
		LiveReceived:    sub.Received,
	}
	for seq := uint64(0); seq < sent; seq++ {
		word := seq / 64
		mask := uint64(1) << (seq % 64)
		inLive := int(word) < len(sub.Seen) && sub.Seen[word]&mask != 0
		inPCAP := int(word) < len(pcapSeen) && pcapSeen[word]&mask != 0
		if inPCAP {
			cmp.PCAPReceived++
		}
		if inLive && !inPCAP {
			cmp.OnlyInLive++
			if len(cmp.OnlyInLiveEx) < 5 {
				cmp.OnlyInLiveEx = append(cmp.OnlyInLiveEx, uint32(seq))
			}
		} else if inPCAP && !inLive {
			cmp.OnlyInPCAP++
			if len(cmp.OnlyInPCAPEx) < 5 {
				cmp.OnlyInPCAPEx = append(cmp.OnlyInPCAPEx, uint32(seq))
			}
		}
	}
	cmp.BitsetMatch = cmp.OnlyInLive == 0 && cmp.OnlyInPCAP == 0 && cmp.LiveReceived == cmp.PCAPReceived
	cmp.EvidenceMatch = sub.Evidence != nil &&
		sub.Evidence.Both.Count == pcapEv.Both.Count &&
		sub.Evidence.ReceiverOnly.Count == pcapEv.ReceiverOnly.Count &&
		sub.Evidence.SubscriberOnly.Count == pcapEv.SubscriberOnly.Count &&
		sub.Evidence.Neither.Count == pcapEv.Neither.Count
	cmp.Match = cmp.BitsetMatch && cmp.EvidenceMatch
	return cmp
}

// strictPCAPReader reads classic libpcap v2.4 files in LE/BE and usec/nsec
// formats and treats any truncated header or truncated packet payload as an
// explicit io.ErrUnexpectedEOF error.
type strictPCAPReader struct {
	r         io.Reader
	magic     uint32
	order     binary.ByteOrder
	nanoScale uint32
	snaplen   uint32
	linkType  layers.LinkType
	hdrBuf    [16]byte
}

func newStrictPCAPReader(r io.Reader) (*strictPCAPReader, error) {
	var global [24]byte
	if _, err := io.ReadFull(r, global[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	magicLE := binary.LittleEndian.Uint32(global[0:4])
	pr := &strictPCAPReader{r: r, magic: magicLE}
	switch magicLE {
	case pcapMagicUsecLE:
		pr.order = binary.LittleEndian
		pr.nanoScale = 1000
	case pcapMagicNsecLE:
		pr.order = binary.LittleEndian
		pr.nanoScale = 1
	case pcapMagicUsecBE:
		pr.order = binary.BigEndian
		pr.nanoScale = 1000
	case pcapMagicNsecBE:
		pr.order = binary.BigEndian
		pr.nanoScale = 1
	default:
		return nil, fmt.Errorf("unknown pcap magic 0x%08x", magicLE)
	}
	major := pr.order.Uint16(global[4:6])
	minor := pr.order.Uint16(global[6:8])
	if major != 2 || minor != 4 {
		return nil, fmt.Errorf("unsupported pcap version %d.%d", major, minor)
	}
	pr.snaplen = pr.order.Uint32(global[16:20])
	pr.linkType = layers.LinkType(pr.order.Uint32(global[20:24]))
	return pr, nil
}

func (pr *strictPCAPReader) readPacketWithHeader() (data []byte, tsSec, tsSub, capLen, origLen uint32, err error) {
	if _, err = io.ReadFull(pr.r, pr.hdrBuf[:]); err != nil {
		return nil, 0, 0, 0, 0, err
	}
	tsSec = pr.order.Uint32(pr.hdrBuf[0:4])
	tsSub = pr.order.Uint32(pr.hdrBuf[4:8])
	capLen = pr.order.Uint32(pr.hdrBuf[8:12])
	origLen = pr.order.Uint32(pr.hdrBuf[12:16])
	if capLen > 16<<20 {
		return nil, 0, 0, 0, 0, fmt.Errorf("invalid pcap capture length %d", capLen)
	}
	if capLen > origLen {
		return nil, 0, 0, 0, 0, fmt.Errorf("capture length %d exceeds original length %d", capLen, origLen)
	}
	data = make([]byte, capLen)
	if capLen > 0 {
		if _, err = io.ReadFull(pr.r, data); err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return nil, 0, 0, 0, 0, err
		}
	}
	return data, tsSec, tsSub, capLen, origLen, nil
}

func (pr *strictPCAPReader) readPacket() ([]byte, int, int, error) {
	data, _, _, capLen, origLen, err := pr.readPacketWithHeader()
	return data, int(capLen), int(origLen), err
}

type strictNGIface struct {
	linkType layers.LinkType
	snapLen  uint32
	name     string
	tsResol  byte
}

// readStrictPCAPNG reads PCAPNG files block-by-block, supporting multi-SHB,
// mixed link types, mixed endianness, and custom if_tsresol while strictly
// rejecting any truncated block or mismatched trailing length with an error.
func readStrictPCAPNG(br *bufio.Reader, onPacket func(layers.LinkType, []byte, int, int, string)) (int, error) {
	var order binary.ByteOrder = binary.LittleEndian
	var ifaces []strictNGIface
	sections := 0
	var hdr [8]byte

	for {
		_, err := io.ReadFull(br, hdr[:])
		if errors.Is(err, io.EOF) {
			if sections == 0 {
				return 0, io.ErrUnexpectedEOF
			}
			return sections, nil
		}
		if err != nil {
			return sections, err
		}

		if binary.LittleEndian.Uint32(hdr[0:4]) == pcapngBlockSHB {
			var bom [4]byte
			if _, err := io.ReadFull(br, bom[:]); err != nil {
				if errors.Is(err, io.EOF) {
					err = io.ErrUnexpectedEOF
				}
				return sections, err
			}
			if binary.LittleEndian.Uint32(bom[:]) == 0x1a2b3c4d {
				order = binary.LittleEndian
			} else if binary.BigEndian.Uint32(bom[:]) == 0x1a2b3c4d {
				order = binary.BigEndian
			} else {
				return sections, errors.New("invalid SHB byte-order magic")
			}
			totalLen := order.Uint32(hdr[4:8])
			if totalLen < 28 || totalLen%4 != 0 || totalLen > 64<<20 {
				return sections, fmt.Errorf("invalid SHB length %d", totalLen)
			}
			rest := make([]byte, totalLen-12)
			if _, err := io.ReadFull(br, rest); err != nil {
				if errors.Is(err, io.EOF) {
					err = io.ErrUnexpectedEOF
				}
				return sections, err
			}
			if order.Uint32(rest[len(rest)-4:]) != totalLen {
				return sections, errors.New("SHB trailing length mismatch")
			}
			major := order.Uint16(rest[0:2])
			minor := order.Uint16(rest[2:4])
			if major != 1 || minor != 0 {
				return sections, fmt.Errorf("unsupported PCAPNG version %d.%d", major, minor)
			}
			sections++
			ifaces = ifaces[:0]
			continue
		}

		if sections == 0 {
			return 0, errors.New("PCAPNG block encountered before Section Header Block")
		}
		blockType := order.Uint32(hdr[0:4])
		totalLen := order.Uint32(hdr[4:8])
		if totalLen < 12 || totalLen%4 != 0 || totalLen > 64<<20 {
			return sections, fmt.Errorf("invalid PCAPNG block 0x%x length %d", blockType, totalLen)
		}
		bodyAndTrail := make([]byte, totalLen-8)
		if _, err := io.ReadFull(br, bodyAndTrail); err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return sections, err
		}
		if order.Uint32(bodyAndTrail[len(bodyAndTrail)-4:]) != totalLen {
			return sections, fmt.Errorf("PCAPNG block 0x%x trailing length mismatch", blockType)
		}
		body := bodyAndTrail[:len(bodyAndTrail)-4]

		switch blockType {
		case 1: // IDB
			if len(body) < 8 {
				return sections, io.ErrUnexpectedEOF
			}
			iface := strictNGIface{
				linkType: layers.LinkType(order.Uint16(body[0:2])),
				snapLen:  order.Uint32(body[4:8]),
				tsResol:  6,
			}
			off := 8
			for off+4 <= len(body) {
				code := order.Uint16(body[off : off+2])
				optLen := int(order.Uint16(body[off+2 : off+4]))
				off += 4
				if code == 0 {
					break
				}
				padded := pad4(optLen)
				if off+padded > len(body) {
					return sections, io.ErrUnexpectedEOF
				}
				val := body[off : off+optLen]
				off += padded
				switch code {
				case 2: // if_name
					iface.name = string(val)
				case 9: // if_tsresol
					if len(val) >= 1 {
						iface.tsResol = val[0]
					}
				}
			}
			ifaces = append(ifaces, iface)
		case 6: // EPB
			if len(body) < 20 {
				return sections, io.ErrUnexpectedEOF
			}
			ifaceID := int(order.Uint32(body[0:4]))
			if ifaceID < 0 || ifaceID >= len(ifaces) {
				return sections, fmt.Errorf("EPB references unknown interface %d", ifaceID)
			}
			capLen := int(order.Uint32(body[12:16]))
			origLen := int(order.Uint32(body[16:20]))
			if capLen < 0 || capLen > origLen || 20+capLen > len(body) {
				return sections, io.ErrUnexpectedEOF
			}
			iface := ifaces[ifaceID]
			onPacket(iface.linkType, body[20:20+capLen], capLen, origLen, iface.name)
		case 3: // Simple Packet Block
			if len(body) < 4 || len(ifaces) == 0 {
				return sections, io.ErrUnexpectedEOF
			}
			origLen := int(order.Uint32(body[0:4]))
			capLen := len(body) - 4
			if origLen < capLen {
				capLen = origLen
			}
			iface := ifaces[0]
			onPacket(iface.linkType, body[4:4+capLen], capLen, origLen, iface.name)
		case 2: // Legacy Packet Block
			if len(body) < 20 {
				return sections, io.ErrUnexpectedEOF
			}
			ifaceID := int(order.Uint16(body[0:2]))
			if ifaceID < 0 || ifaceID >= len(ifaces) {
				return sections, fmt.Errorf("packet block references unknown interface %d", ifaceID)
			}
			capLen := int(order.Uint32(body[12:16]))
			origLen := int(order.Uint32(body[16:20]))
			if capLen < 0 || capLen > origLen || 20+capLen > len(body) {
				return sections, io.ErrUnexpectedEOF
			}
			iface := ifaces[ifaceID]
			onPacket(iface.linkType, body[20:20+capLen], capLen, origLen, iface.name)
		}
	}
}

// extractStrictUDPPayload strictly decodes L2 -> L3 -> L4 (including VLAN,
// LinuxSLL/SLL2, Raw IPv4/IPv6, IPIP proto 4, and VXLAN UDP 4789) and returns
// the innermost UDP payload slice. Truncated packets that cut into headers or
// the 20-byte CMB1 header return ok=false.
func extractStrictUDPPayload(linkType layers.LinkType, data []byte, capLen, origLen int) ([]byte, bool) {
	if len(data) < capLen {
		return nil, false
	}
	truncated := capLen < origLen
	return unwrapLinkToUDP(linkType, data, truncated, 0)
}

func unwrapLinkToUDP(linkType layers.LinkType, data []byte, truncated bool, depth int) ([]byte, bool) {
	if depth > maxTunnelDepth {
		return nil, false
	}
	switch linkType {
	case layers.LinkTypeEthernet:
		if len(data) < 14 {
			return nil, false
		}
		etherType := binary.BigEndian.Uint16(data[12:14])
		offset := 14
		for etherType == 0x8100 || etherType == 0x88a8 || etherType == 0x9100 {
			if len(data) < offset+4 {
				return nil, false
			}
			etherType = binary.BigEndian.Uint16(data[offset+2 : offset+4])
			offset += 4
		}
		return unwrapEtherTypeToUDP(etherType, data[offset:], truncated, depth)
	case layers.LinkTypeLinuxSLL:
		if len(data) < 16 {
			return nil, false
		}
		etherType := binary.BigEndian.Uint16(data[14:16])
		offset := 16
		for etherType == 0x8100 || etherType == 0x88a8 || etherType == 0x9100 {
			if len(data) < offset+4 {
				return nil, false
			}
			etherType = binary.BigEndian.Uint16(data[offset+2 : offset+4])
			offset += 4
		}
		return unwrapEtherTypeToUDP(etherType, data[offset:], truncated, depth)
	case layers.LinkTypeLinuxSLL2:
		if len(data) < 20 {
			return nil, false
		}
		etherType := binary.BigEndian.Uint16(data[0:2])
		offset := 20
		for etherType == 0x8100 || etherType == 0x88a8 || etherType == 0x9100 {
			if len(data) < offset+4 {
				return nil, false
			}
			etherType = binary.BigEndian.Uint16(data[offset+2 : offset+4])
			offset += 4
		}
		return unwrapEtherTypeToUDP(etherType, data[offset:], truncated, depth)
	case layers.LinkTypeRaw, layers.LinkTypeIPv4, layers.LinkTypeIPv6:
		if len(data) < 1 {
			return nil, false
		}
		switch data[0] >> 4 {
		case 4:
			return unwrapIPv4ToUDP(data, truncated, depth)
		case 6:
			return unwrapIPv6ToUDP(data, truncated, depth)
		default:
			return nil, false
		}
	default:
		return nil, false
	}
}

func unwrapEtherTypeToUDP(etherType uint16, payload []byte, truncated bool, depth int) ([]byte, bool) {
	switch etherType {
	case 0x0800:
		return unwrapIPv4ToUDP(payload, truncated, depth)
	case 0x86dd:
		return unwrapIPv6ToUDP(payload, truncated, depth)
	default:
		return nil, false
	}
}

func unwrapIPv4ToUDP(data []byte, truncated bool, depth int) ([]byte, bool) {
	if depth > maxTunnelDepth || len(data) < 20 || data[0]>>4 != 4 {
		return nil, false
	}
	ihl := int(data[0]&0x0f) * 4
	totalLen := int(binary.BigEndian.Uint16(data[2:4]))
	if ihl < 20 || ihl > len(data) {
		return nil, false
	}
	if totalLen > 0 && totalLen < ihl {
		return nil, false
	}
	// Reject fragmented IPv4 packets (MF flag or non-zero fragment offset).
	frag := binary.BigEndian.Uint16(data[6:8])
	if frag&0x3fff != 0 {
		return nil, false
	}
	end := len(data)
	if totalLen > 0 && totalLen < end {
		end = totalLen
	}
	if totalLen > len(data) {
		truncated = true
	}
	proto := data[9]
	body := data[ihl:end]
	switch proto {
	case 4: // IPIP (IPv4-in-IPv4)
		return unwrapIPv4ToUDP(body, truncated, depth+1)
	case 41: // IPv6-in-IPv4
		return unwrapIPv6ToUDP(body, truncated, depth+1)
	case 17: // UDP
		return unwrapUDP(body, truncated, depth)
	default:
		return nil, false
	}
}

func unwrapIPv6ToUDP(data []byte, truncated bool, depth int) ([]byte, bool) {
	if depth > maxTunnelDepth || len(data) < 40 || data[0]>>4 != 6 {
		return nil, false
	}
	payloadLen := int(binary.BigEndian.Uint16(data[4:6]))
	nextHdr := data[6]
	body := data[40:]
	if payloadLen < len(body) {
		body = body[:payloadLen]
	} else if payloadLen > len(body) {
		truncated = true
	}
	// Walk standard IPv6 extension headers.
	for hops := 0; hops < 8; hops++ {
		switch nextHdr {
		case 17: // UDP
			return unwrapUDP(body, truncated, depth)
		case 4: // IPv4-in-IPv6
			return unwrapIPv4ToUDP(body, truncated, depth+1)
		case 41: // IPv6-in-IPv6
			return unwrapIPv6ToUDP(body, truncated, depth+1)
		case 0, 43, 60: // Hop-by-Hop, Routing, Destination Options
			if len(body) < 2 {
				return nil, false
			}
			extLen := (int(body[1]) + 1) * 8
			if len(body) < extLen {
				return nil, false
			}
			nextHdr = body[0]
			body = body[extLen:]
		default:
			return nil, false
		}
	}
	return nil, false
}

func unwrapUDP(data []byte, truncated bool, depth int) ([]byte, bool) {
	if len(data) < 8 {
		return nil, false
	}
	dstPort := binary.BigEndian.Uint16(data[2:4])
	udpLen := int(binary.BigEndian.Uint16(data[4:6]))
	if udpLen < 8 {
		return nil, false
	}
	payload := data[8:]
	if udpLen-8 < len(payload) {
		payload = payload[:udpLen-8]
	} else if udpLen-8 > len(payload) {
		// Packet was snaplen-truncated inside UDP payload; only allow if full CMB1 header is intact?
		// Strict mode treats snaplen truncation cutting the UDP payload as malformed.
		if truncated || len(payload) < HeaderSize {
			return nil, false
		}
	}
	// VXLAN (UDP port 4789, 8-byte VXLAN header with I flag 0x08).
	if dstPort == 4789 && len(payload) >= 8 && payload[0]&0x08 != 0 && depth < maxTunnelDepth {
		if inner, ok := unwrapLinkToUDP(layers.LinkTypeEthernet, payload[8:], truncated, depth+1); ok {
			return inner, true
		}
	}
	if truncated && len(payload) < udpLen-8 {
		return nil, false
	}
	return payload, true
}
