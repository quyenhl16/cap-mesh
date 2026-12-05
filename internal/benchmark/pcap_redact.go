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
	"net"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/gopacket/gopacket/layers"
)

type RedactionStringRule struct {
	From            string `json:"from"`
	To              string `json:"to"`
	CaseInsensitive bool   `json:"caseInsensitive"`
}

type RedactionCIDRRule struct {
	From string `json:"from"`
	To   string `json:"to"`
}

type RedactionAuditForbidden struct {
	Strings     []string `json:"strings"`
	IPv4CIDRs   []string `json:"ipv4Cidrs"`
	MACPrefixes []string `json:"macPrefixes"`
}

type RedactionMapFile struct {
	SchemaVersion     int                     `json:"schemaVersion"`
	Description       string                  `json:"description,omitempty"`
	Strings           []RedactionStringRule   `json:"strings"`
	IPv4              map[string]string       `json:"ipv4"`
	IPv4CIDRs         []RedactionCIDRRule     `json:"ipv4Cidrs"`
	MACs              map[string]string       `json:"macs"`
	MACPreserve       []string                `json:"macPreserve"`
	MACFallbackPrefix string                  `json:"macFallbackPrefix"`
	AuditForbidden    RedactionAuditForbidden `json:"auditForbidden"`
}

type compiledStringRule struct {
	re  *regexp.Regexp
	dst string
	src string
}

type compiledCIDRRule struct {
	srcNet  uint32
	dstNet  uint32
	mask    uint32
	hostMsk uint32
	rawFrom string
}

type RedactionMap struct {
	urlStrings      []compiledStringRule
	otherStrings    []compiledStringRule
	ipv4Map         map[[4]byte][4]byte
	ipv4MapASCII    map[string]string
	ipv4CIDRs       []compiledCIDRRule
	macMap          map[[6]byte][6]byte
	macTargets      map[[6]byte]struct{}
	macPreserve     map[[6]byte]struct{}
	macFallbackPfx  [3]byte
	auditStrings    []string
	auditIPv4s      [][4]byte
	auditIPv4ASCII  []string
	auditCIDRs      []compiledCIDRRule
	auditMACs       [][6]byte
	auditMACASCII   []string
	auditMACPfx     [][3]byte
	auditMACPfxText []string
}

var (
	auditIPv4TokenRE = regexp.MustCompile(`(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])(?:\.(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])){3}`)
)

func LoadRedactionMap(path string) (*RedactionMap, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read redact map: %w", err)
	}
	var raw RedactionMapFile
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("decode redact map: %w", err)
	}
	return CompileRedactionMap(raw)
}

func CompileRedactionMap(raw RedactionMapFile) (*RedactionMap, error) {
	if raw.SchemaVersion != 1 {
		return nil, fmt.Errorf("unsupported redact-map schemaVersion %d", raw.SchemaVersion)
	}
	m := &RedactionMap{
		ipv4Map:     make(map[[4]byte][4]byte),
		ipv4MapASCII: make(map[string]string),
		macMap:      make(map[[6]byte][6]byte),
		macTargets:  make(map[[6]byte]struct{}),
		macPreserve: make(map[[6]byte]struct{}),
	}
	// Sort string rules longest-first.
	sortedStrings := append([]RedactionStringRule(nil), raw.Strings...)
	sort.Slice(sortedStrings, func(i, j int) bool { return len(sortedStrings[i].From) > len(sortedStrings[j].From) })
	auditStrSeen := make(map[string]struct{})
	addAuditStr := func(s string) {
		if s == "" {
			return
		}
		low := strings.ToLower(s)
		if _, ok := auditStrSeen[low]; !ok {
			auditStrSeen[low] = struct{}{}
			m.auditStrings = append(m.auditStrings, s)
		}
	}
	for _, s := range raw.AuditForbidden.Strings {
		addAuditStr(s)
	}
	for _, rule := range sortedStrings {
		if rule.From == "" {
			continue
		}
		pat := regexp.QuoteMeta(rule.From)
		if rule.CaseInsensitive {
			pat = "(?i)" + pat
		}
		re, err := regexp.Compile(pat)
		if err != nil {
			return nil, fmt.Errorf("compile string rule %q: %w", rule.From, err)
		}
		c := compiledStringRule{re: re, dst: rule.To, src: rule.From}
		if strings.Contains(rule.From, "://") {
			m.urlStrings = append(m.urlStrings, c)
		} else {
			m.otherStrings = append(m.otherStrings, c)
		}
		addAuditStr(rule.From)
	}

	for srcStr, dstStr := range raw.IPv4 {
		src4, err := parseIPv4Bytes(srcStr)
		if err != nil {
			return nil, fmt.Errorf("invalid ipv4 key %q: %w", srcStr, err)
		}
		dst4, err := parseIPv4Bytes(dstStr)
		if err != nil {
			return nil, fmt.Errorf("invalid ipv4 target %q: %w", dstStr, err)
		}
		m.ipv4Map[src4] = dst4
		m.ipv4MapASCII[srcStr] = dstStr
		m.auditIPv4s = append(m.auditIPv4s, src4)
		m.auditIPv4ASCII = append(m.auditIPv4ASCII, srcStr)
	}
	sort.Strings(m.auditIPv4ASCII)

	for _, rule := range raw.IPv4CIDRs {
		compiled, err := compileCIDRBijection(rule.From, rule.To)
		if err != nil {
			return nil, err
		}
		m.ipv4CIDRs = append(m.ipv4CIDRs, compiled)
	}
	for _, cidr := range raw.AuditForbidden.IPv4CIDRs {
		compiled, err := compileCIDRBijection(cidr, cidr)
		if err != nil {
			return nil, fmt.Errorf("invalid auditForbidden cidr %q: %w", cidr, err)
		}
		m.auditCIDRs = append(m.auditCIDRs, compiled)
	}

	for srcStr, dstStr := range raw.MACs {
		src6, err := parseMAC6(srcStr)
		if err != nil {
			return nil, fmt.Errorf("invalid mac key %q: %w", srcStr, err)
		}
		dst6, err := parseMAC6(dstStr)
		if err != nil {
			return nil, fmt.Errorf("invalid mac target %q: %w", dstStr, err)
		}
		m.macMap[src6] = dst6
		m.macTargets[dst6] = struct{}{}
		m.auditMACs = append(m.auditMACs, src6)
		m.auditMACASCII = append(m.auditMACASCII, formatMAC6(src6))
	}
	sort.Strings(m.auditMACASCII)

	for _, pStr := range raw.MACPreserve {
		mac6, err := parseMAC6(pStr)
		if err != nil {
			return nil, fmt.Errorf("invalid macPreserve %q: %w", pStr, err)
		}
		m.macPreserve[mac6] = struct{}{}
	}
	pfx := raw.MACFallbackPrefix
	if pfx == "" {
		pfx = "02:ca:00"
	}
	pfxBytes, err := parseMACPrefix3(pfx)
	if err != nil {
		return nil, fmt.Errorf("invalid macFallbackPrefix %q: %w", pfx, err)
	}
	m.macFallbackPfx = pfxBytes

	for _, ap := range raw.AuditForbidden.MACPrefixes {
		p3, err := parseMACPrefix3(ap)
		if err != nil {
			return nil, fmt.Errorf("invalid auditForbidden macPrefix %q: %w", ap, err)
		}
		m.auditMACPfx = append(m.auditMACPfx, p3)
		m.auditMACPfxText = append(m.auditMACPfxText, fmt.Sprintf("%02x:%02x:%02x", p3[0], p3[1], p3[2]))
	}
	return m, nil
}

func parseIPv4Bytes(s string) ([4]byte, error) {
	ip := net.ParseIP(strings.TrimSpace(s))
	if ip == nil {
		return [4]byte{}, errors.New("not an IP address")
	}
	v4 := ip.To4()
	if v4 == nil {
		return [4]byte{}, errors.New("not an IPv4 address")
	}
	var out [4]byte
	copy(out[:], v4)
	return out, nil
}

func compileCIDRBijection(fromStr, toStr string) (compiledCIDRRule, error) {
	srcIP, srcNet, err := net.ParseCIDR(fromStr)
	if err != nil {
		return compiledCIDRRule{}, fmt.Errorf("invalid cidr %q: %w", fromStr, err)
	}
	dstIP, dstNet, err := net.ParseCIDR(toStr)
	if err != nil {
		return compiledCIDRRule{}, fmt.Errorf("invalid cidr %q: %w", toStr, err)
	}
	s4, d4 := srcIP.To4(), dstIP.To4()
	if s4 == nil || d4 == nil {
		return compiledCIDRRule{}, fmt.Errorf("cidr must be IPv4: %q -> %q", fromStr, toStr)
	}
	sOnes, sBits := srcNet.Mask.Size()
	dOnes, dBits := dstNet.Mask.Size()
	if sBits != 32 || dBits != 32 || sOnes != dOnes {
		return compiledCIDRRule{}, fmt.Errorf("cidr prefix lengths must match for 1-to-1 bijection: %q -> %q", fromStr, toStr)
	}
	mask := binary.BigEndian.Uint32(srcNet.Mask)
	return compiledCIDRRule{
		srcNet:  binary.BigEndian.Uint32(srcNet.IP.To4()) & mask,
		dstNet:  binary.BigEndian.Uint32(dstNet.IP.To4()) & mask,
		mask:    mask,
		hostMsk: ^mask,
		rawFrom: fromStr,
	}, nil
}

func parseMAC6(s string) ([6]byte, error) {
	norm := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(s), "-", ":"))
	hw, err := net.ParseMAC(norm)
	if err != nil || len(hw) != 6 {
		return [6]byte{}, fmt.Errorf("expected 6-byte MAC, got %q", s)
	}
	var out [6]byte
	copy(out[:], hw)
	return out, nil
}

func parseMACPrefix3(s string) ([3]byte, error) {
	parts := strings.Split(strings.ToLower(strings.ReplaceAll(strings.TrimSpace(s), "-", ":")), ":")
	if len(parts) != 3 {
		return [3]byte{}, fmt.Errorf("expected 3 hex octets, got %q", s)
	}
	var out [3]byte
	for i, part := range parts {
		b, err := hex.DecodeString(part)
		if err != nil || len(b) != 1 {
			return [3]byte{}, fmt.Errorf("invalid hex octet %q", part)
		}
		out[i] = b[0]
	}
	return out, nil
}

func formatMAC6(mac [6]byte) string {
	return fmt.Sprintf("%02x:%02x:%02x:%02x:%02x:%02x", mac[0], mac[1], mac[2], mac[3], mac[4], mac[5])
}

func (m *RedactionMap) RedactIPv4(ip [4]byte) [4]byte {
	if mapped, ok := m.ipv4Map[ip]; ok {
		return mapped
	}
	val := binary.BigEndian.Uint32(ip[:])
	for _, rule := range m.ipv4CIDRs {
		if val&rule.mask == rule.srcNet {
			mappedVal := rule.dstNet | (val & rule.hostMsk)
			var out [4]byte
			binary.BigEndian.PutUint32(out[:], mappedVal)
			return out
		}
	}
	return ip
}

func (m *RedactionMap) RedactMAC(mac [6]byte) [6]byte {
	if _, ok := m.macPreserve[mac]; ok {
		return mac
	}
	if _, ok := m.macTargets[mac]; ok {
		return mac
	}
	if mac[0] == m.macFallbackPfx[0] && mac[1] == m.macFallbackPfx[1] && mac[2] == m.macFallbackPfx[2] {
		return mac
	}
	if mapped, ok := m.macMap[mac]; ok {
		return mapped
	}
	// Deterministic SHA-256 fallback identical to lab_evidence.py RedactionMap.redact_mac.
	sum := sha256.Sum256([]byte("capmesh-mac:" + formatMAC6(mac)))
	return [6]byte{m.macFallbackPfx[0], m.macFallbackPfx[1], m.macFallbackPfx[2], sum[0], sum[1], sum[2]}
}

func (m *RedactionMap) RedactString(text string) string {
	out := text
	for _, rule := range m.urlStrings {
		out = rule.re.ReplaceAllString(out, rule.dst)
	}
	out = auditIPv4TokenRE.ReplaceAllStringFunc(out, func(tok string) string {
		ip4, err := parseIPv4Bytes(tok)
		if err != nil {
			return tok
		}
		mapped := m.RedactIPv4(ip4)
		return fmt.Sprintf("%d.%d.%d.%d", mapped[0], mapped[1], mapped[2], mapped[3])
	})
	for _, rule := range m.otherStrings {
		out = rule.re.ReplaceAllString(out, rule.dst)
	}
	return out
}

func (m *RedactionMap) isForbiddenIPv4(ip [4]byte) (string, bool) {
	if _, ok := m.ipv4Map[ip]; ok {
		return fmt.Sprintf("%d.%d.%d.%d", ip[0], ip[1], ip[2], ip[3]), true
	}
	val := binary.BigEndian.Uint32(ip[:])
	for _, rule := range m.auditCIDRs {
		if val&rule.mask == rule.srcNet {
			return fmt.Sprintf("%d.%d.%d.%d (%s)", ip[0], ip[1], ip[2], ip[3], rule.rawFrom), true
		}
	}
	return "", false
}

func (m *RedactionMap) isForbiddenMAC(mac [6]byte) (string, bool) {
	if _, ok := m.macMap[mac]; ok {
		return formatMAC6(mac), true
	}
	for _, p3 := range m.auditMACPfx {
		if mac[0] == p3[0] && mac[1] == p3[1] && mac[2] == p3[2] {
			return formatMAC6(mac), true
		}
	}
	return "", false
}

// rfc1624Update16 implements RFC 1624 Eq. (3): HC' = ~(~HC + ~m + m')
// so offload-invalid checksums preserve their exact error delta rather than
// being silently repaired.
func rfc1624Update16(hc, oldWord, newWord uint16) uint16 {
	if oldWord == newWord {
		return hc
	}
	sum := uint32(^hc) + uint32(^oldWord) + uint32(newWord)
	for (sum >> 16) != 0 {
		sum = (sum & 0xffff) + (sum >> 16)
	}
	return ^uint16(sum)
}

func rfc1624UpdateBytes(hc uint16, oldBytes, newBytes []byte, baseOffset int) uint16 {
	if len(oldBytes) != len(newBytes) {
		return hc
	}
	i := 0
	// Leading odd byte
	if (baseOffset+i)%2 != 0 && i < len(oldBytes) {
		oldW := uint16(oldBytes[i])
		newW := uint16(newBytes[i])
		hc = rfc1624Update16(hc, oldW, newW)
		i++
	}
	for i+1 < len(oldBytes) {
		oldW := binary.BigEndian.Uint16(oldBytes[i : i+2])
		newW := binary.BigEndian.Uint16(newBytes[i : i+2])
		hc = rfc1624Update16(hc, oldW, newW)
		i += 2
	}
	// Trailing odd byte
	if i < len(oldBytes) {
		oldW := uint16(oldBytes[i]) << 8
		newW := uint16(newBytes[i]) << 8
		hc = rfc1624Update16(hc, oldW, newW)
	}
	return hc
}

type RedactPCAPConfig struct {
	InputPath   string
	OutputPath  string
	MapPath     string
	DropUnknown bool
}

type RedactPCAPReport struct {
	SchemaVersion         int               `json:"schemaVersion"`
	Input                 string            `json:"input"`
	Output                string            `json:"output"`
	Format                string            `json:"format"`
	DropUnknown           bool              `json:"dropUnknown"`
	PacketsRead           uint64            `json:"packetsRead"`
	PacketsWritten        uint64            `json:"packetsWritten"`
	DroppedUnknownPackets map[string]uint64 `json:"droppedUnknownPackets,omitempty"`
	StrippedBlocks        map[string]uint64 `json:"strippedBlocks,omitempty"`
	StrippedOptions       map[string]uint64 `json:"strippedOptions,omitempty"`
	RewrittenInterfaces   map[string]string `json:"rewrittenInterfaces,omitempty"`
}

func RedactPCAP(cfg RedactPCAPConfig) (RedactPCAPReport, error) {
	if cfg.InputPath == "" || cfg.OutputPath == "" || cfg.MapPath == "" {
		return RedactPCAPReport{}, errors.New("--input, --output, and --redact-map are required")
	}
	rm, err := LoadRedactionMap(cfg.MapPath)
	if err != nil {
		return RedactPCAPReport{}, err
	}
	return RedactPCAPWithMap(cfg.InputPath, cfg.OutputPath, rm, cfg.DropUnknown)
}

func RedactPCAPWithMap(inputPath, outputPath string, rm *RedactionMap, dropUnknown bool) (RedactPCAPReport, error) {
	report := RedactPCAPReport{
		SchemaVersion:         1,
		Input:                 inputPath,
		Output:                outputPath,
		DropUnknown:           dropUnknown,
		DroppedUnknownPackets: make(map[string]uint64),
		StrippedBlocks:        make(map[string]uint64),
		StrippedOptions:       make(map[string]uint64),
		RewrittenInterfaces:   make(map[string]string),
	}
	inFile, err := os.Open(inputPath)
	if err != nil {
		return report, fmt.Errorf("open input capture: %w", err)
	}
	defer inFile.Close()

	br := bufio.NewReaderSize(inFile, 256*1024)
	magicBytes, err := br.Peek(4)
	if err != nil {
		return report, fmt.Errorf("peek capture magic: %w", err)
	}
	magicLE := binary.LittleEndian.Uint32(magicBytes)

	if err := os.MkdirAll(filepath.Dir(outputPath), 0o755); err != nil {
		return report, fmt.Errorf("create output directory: %w", err)
	}
	tmpPath := outputPath + ".tmp"
	outFile, err := os.Create(tmpPath)
	if err != nil {
		return report, fmt.Errorf("create output capture: %w", err)
	}
	bw := bufio.NewWriterSize(outFile, 256*1024)

	var redactErr error
	if magicLE == pcapngBlockSHB {
		report.Format = "pcapng"
		redactErr = redactPCAPNGStream(br, bw, rm, dropUnknown, &report)
	} else {
		report.Format = "pcap"
		redactErr = redactClassicPCAPStream(br, bw, rm, dropUnknown, &report)
	}
	if redactErr != nil {
		_ = outFile.Close()
		_ = os.Remove(tmpPath)
		return report, redactErr
	}
	if err := bw.Flush(); err != nil {
		_ = outFile.Close()
		_ = os.Remove(tmpPath)
		return report, fmt.Errorf("flush output capture: %w", err)
	}
	if err := outFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return report, fmt.Errorf("close output capture: %w", err)
	}
	if err := os.Rename(tmpPath, outputPath); err != nil {
		_ = os.Remove(tmpPath)
		return report, fmt.Errorf("rename output capture: %w", err)
	}
	if len(report.DroppedUnknownPackets) == 0 {
		report.DroppedUnknownPackets = nil
	}
	if len(report.StrippedBlocks) == 0 {
		report.StrippedBlocks = nil
	}
	if len(report.StrippedOptions) == 0 {
		report.StrippedOptions = nil
	}
	if len(report.RewrittenInterfaces) == 0 {
		report.RewrittenInterfaces = nil
	}
	return report, nil
}

func redactClassicPCAPStream(br *bufio.Reader, bw *bufio.Writer, rm *RedactionMap, dropUnknown bool, report *RedactPCAPReport) error {
	var global [24]byte
	if _, err := io.ReadFull(br, global[:]); err != nil {
		return fmt.Errorf("read pcap header: %w", err)
	}
	pr, err := newStrictPCAPReader(io.MultiReader(bytes.NewReader(global[:]), br))
	if err != nil {
		return fmt.Errorf("parse pcap header: %w", err)
	}
	if _, err := bw.Write(global[:]); err != nil {
		return err
	}
	var hdr [16]byte
	for {
		data, tsSec, tsSub, capLen, origLen, err := pr.readPacketWithHeader()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read pcap packet: %w", err)
		}
		report.PacketsRead++
		if err := rewritePacketInPlace(pr.linkType, data, rm, 0); err != nil {
			if dropUnknown {
				report.DroppedUnknownPackets[err.Error()]++
				continue
			}
			return fmt.Errorf("packet %d fail-closed: %w", report.PacketsRead, err)
		}
		pr.order.PutUint32(hdr[0:4], tsSec)
		pr.order.PutUint32(hdr[4:8], tsSub)
		pr.order.PutUint32(hdr[8:12], capLen)
		pr.order.PutUint32(hdr[12:16], origLen)
		if _, err := bw.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := bw.Write(data); err != nil {
			return err
		}
		report.PacketsWritten++
	}
	return nil
}

// Fail-closed PCAPNG block-level rewriter supporting multi-SHB, IDB, EPB, ISB.
func redactPCAPNGStream(br *bufio.Reader, bw *bufio.Writer, rm *RedactionMap, dropUnknown bool, report *RedactPCAPReport) error {
	var order binary.ByteOrder = binary.LittleEndian
	var ifaces []layers.LinkType
	var hdr [8]byte

	for {
		_, err := io.ReadFull(br, hdr[:])
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read pcapng block header: %w", err)
		}
		rawTypeLE := binary.LittleEndian.Uint32(hdr[0:4])
		var blockType uint32
		var totalLen uint32
		var body []byte

		if rawTypeLE == pcapngBlockSHB {
			var bom [4]byte
			if _, err := io.ReadFull(br, bom[:]); err != nil {
				return fmt.Errorf("read SHB byte-order magic: %w", err)
			}
			if binary.LittleEndian.Uint32(bom[:]) == 0x1a2b3c4d {
				order = binary.LittleEndian
			} else if binary.BigEndian.Uint32(bom[:]) == 0x1a2b3c4d {
				order = binary.BigEndian
			} else {
				return errors.New("invalid SHB byte-order magic")
			}
			blockType = pcapngBlockSHB
			totalLen = order.Uint32(hdr[4:8])
			if totalLen < 28 || totalLen%4 != 0 {
				return fmt.Errorf("invalid SHB length %d", totalLen)
			}
			body = make([]byte, totalLen-12)
			copy(body[0:4], bom[:])
			if _, err := io.ReadFull(br, body[4:]); err != nil {
				return fmt.Errorf("read SHB body: %w", err)
			}
			var trailing [4]byte
			if _, err := io.ReadFull(br, trailing[:]); err != nil {
				return fmt.Errorf("read SHB trailing length: %w", err)
			}
			if order.Uint32(trailing[:]) != totalLen {
				return errors.New("SHB trailing length mismatch")
			}
			ifaces = ifaces[:0]
			// SHB fixed body is 16 bytes (bom 4 + major 2 + minor 2 + sectionLen 8), followed by options.
			newOpts, err := filterPCAPNGOptions("shb", body[16:], order, rm, dropUnknown, report)
			if err != nil {
				return err
			}
			fixed := make([]byte, 16)
			copy(fixed, body[:16])
			// Section length = -1 (unspecified) because rewritten section length may differ.
			order.PutUint64(fixed[8:16], ^uint64(0))
			if err := writePCAPNGBlock(bw, order, pcapngBlockSHB, append(fixed, newOpts...)); err != nil {
				return err
			}
			continue
		}

		blockType = order.Uint32(hdr[0:4])
		totalLen = order.Uint32(hdr[4:8])
		if totalLen < 12 || totalLen%4 != 0 {
			return fmt.Errorf("invalid pcapng block 0x%x length %d", blockType, totalLen)
		}
		body = make([]byte, totalLen-12)
		if _, err := io.ReadFull(br, body); err != nil {
			return fmt.Errorf("read pcapng block 0x%x body: %w", blockType, err)
		}
		var trailing [4]byte
		if _, err := io.ReadFull(br, trailing[:]); err != nil {
			return fmt.Errorf("read pcapng block 0x%x trailing length: %w", blockType, err)
		}
		if order.Uint32(trailing[:]) != totalLen {
			return fmt.Errorf("pcapng block 0x%x trailing length mismatch", blockType)
		}

		switch blockType {
		case 1: // IDB
			if len(body) < 8 {
				return errors.New("truncated IDB block")
			}
			lt := layers.LinkType(order.Uint16(body[0:2]))
			ifaces = append(ifaces, lt)
			newOpts, err := filterPCAPNGOptions("idb", body[8:], order, rm, dropUnknown, report)
			if err != nil {
				return err
			}
			outBody := make([]byte, 8+len(newOpts))
			copy(outBody[:8], body[:8])
			copy(outBody[8:], newOpts)
			if err := writePCAPNGBlock(bw, order, 1, outBody); err != nil {
				return err
			}
		case 6: // EPB
			if len(body) < 20 {
				return errors.New("truncated EPB block")
			}
			ifaceID := int(order.Uint32(body[0:4]))
			if ifaceID < 0 || ifaceID >= len(ifaces) {
				return fmt.Errorf("EPB references unknown interface %d", ifaceID)
			}
			capLen := int(order.Uint32(body[12:16]))
			paddedCap := pad4(capLen)
			if 20+paddedCap > len(body) {
				return errors.New("truncated EPB packet payload")
			}
			report.PacketsRead++
			pkt := make([]byte, capLen)
			copy(pkt, body[20:20+capLen])
			if err := rewritePacketInPlace(ifaces[ifaceID], pkt, rm, 0); err != nil {
				if dropUnknown {
					report.DroppedUnknownPackets[err.Error()]++
					continue
				}
				return fmt.Errorf("pcapng packet %d fail-closed: %w", report.PacketsRead, err)
			}
			newOpts, err := filterPCAPNGOptions("epb", body[20+paddedCap:], order, rm, dropUnknown, report)
			if err != nil {
				return err
			}
			outBody := make([]byte, 20+paddedCap+len(newOpts))
			copy(outBody[:20], body[:20])
			copy(outBody[20:20+capLen], pkt)
			copy(outBody[20+paddedCap:], newOpts)
			if err := writePCAPNGBlock(bw, order, 6, outBody); err != nil {
				return err
			}
			report.PacketsWritten++
		case 5: // ISB
			if len(body) < 12 {
				return errors.New("truncated ISB block")
			}
			newOpts, err := filterPCAPNGOptions("isb", body[12:], order, rm, dropUnknown, report)
			if err != nil {
				return err
			}
			outBody := make([]byte, 12+len(newOpts))
			copy(outBody[:12], body[:12])
			copy(outBody[12:], newOpts)
			if err := writePCAPNGBlock(bw, order, 5, outBody); err != nil {
				return err
			}
		default:
			name := pcapngBlockName(blockType)
			if dropUnknown {
				report.StrippedBlocks[name]++
				continue
			}
			return fmt.Errorf("fail-closed: unsupported/unsafe pcapng block %s (0x%08x)", name, blockType)
		}
	}
	return nil
}

func pcapngBlockName(t uint32) string {
	switch t {
	case 2:
		return "packet_block_obsolete"
	case 3:
		return "simple_packet_block"
	case 4:
		return "name_resolution_block"
	case 0x0a:
		return "decryption_secrets_block"
	default:
		return fmt.Sprintf("block_0x%08x", t)
	}
}

func pcapngOptionName(blockKind string, code uint16) string {
	if code == 1 {
		return blockKind + "_opt_comment"
	}
	switch blockKind {
	case "shb":
		switch code {
		case 2:
			return "shb_hardware"
		case 3:
			return "shb_os"
		case 4:
			return "shb_userappl"
		}
	case "idb":
		switch code {
		case 2:
			return "if_name"
		case 3:
			return "if_description"
		case 4:
			return "if_IPv4addr"
		case 5:
			return "if_IPv6addr"
		case 6:
			return "if_MACaddr"
		case 7:
			return "if_EUIaddr"
		case 8:
			return "if_speed"
		case 9:
			return "if_tsresol"
		case 10:
			return "if_tzone"
		case 11:
			return "if_filter"
		case 12:
			return "if_os"
		case 13:
			return "if_fcslen"
		case 14:
			return "if_tsoffset"
		}
	case "epb":
		switch code {
		case 2:
			return "epb_flags"
		case 3:
			return "epb_hash"
		case 4:
			return "epb_dropcount"
		}
	}
	return fmt.Sprintf("%s_opt_%d", blockKind, code)
}

func filterPCAPNGOptions(blockKind string, raw []byte, order binary.ByteOrder, rm *RedactionMap, dropUnknown bool, report *RedactPCAPReport) ([]byte, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var kept bytes.Buffer
	haveOpts := false
	offset := 0
	for offset < len(raw) {
		if offset+4 > len(raw) {
			return nil, fmt.Errorf("truncated %s option header", blockKind)
		}
		code := order.Uint16(raw[offset : offset+2])
		optLen := int(order.Uint16(raw[offset+2 : offset+4]))
		offset += 4
		if code == 0 {
			if optLen != 0 {
				return nil, fmt.Errorf("non-zero end-of-options length in %s", blockKind)
			}
			break
		}
		padded := pad4(optLen)
		if offset+padded > len(raw) {
			return nil, fmt.Errorf("truncated %s option %d value", blockKind, code)
		}
		val := raw[offset : offset+optLen]
		offset += padded

		allowed := false
		switch blockKind {
		case "shb":
			allowed = false // shb_hardware, shb_os, shb_userappl, opt_comment all risk leakage
		case "idb":
			switch code {
			case 2: // if_name -> rewrite via RedactionMap!
				origName := string(val)
				newName := rm.RedactString(origName)
				report.RewrittenInterfaces[origName] = newName
				val = []byte(newName)
				allowed = true
			case 9, 13, 14: // if_tsresol, if_fcslen, if_tsoffset (pure numeric metadata)
				allowed = true
			}
		case "epb":
			allowed = code == 2 || code == 4 // epb_flags, epb_dropcount
		case "isb":
			allowed = code >= 2 && code <= 7 // numeric timestamps & counters only
		}

		if !allowed {
			optName := pcapngOptionName(blockKind, code)
			if dropUnknown {
				report.StrippedOptions[optName]++
				continue
			}
			return nil, fmt.Errorf("fail-closed: unsafe pcapng option %s (code=%d)", optName, code)
		}
		var oh [4]byte
		order.PutUint16(oh[0:2], code)
		order.PutUint16(oh[2:4], uint16(len(val)))
		kept.Write(oh[:])
		kept.Write(val)
		if pad := pad4(len(val)) - len(val); pad > 0 {
			kept.Write(make([]byte, pad))
		}
		haveOpts = true
	}
	if haveOpts {
		kept.Write([]byte{0, 0, 0, 0}) // opt_endofopt
	}
	return kept.Bytes(), nil
}

func writePCAPNGBlock(bw *bufio.Writer, order binary.ByteOrder, blockType uint32, body []byte) error {
	totalLen := uint32(12 + len(body))
	var h [8]byte
	order.PutUint32(h[0:4], blockType)
	order.PutUint32(h[4:8], totalLen)
	if _, err := bw.Write(h[:]); err != nil {
		return err
	}
	if _, err := bw.Write(body); err != nil {
		return err
	}
	var t [4]byte
	order.PutUint32(t[:], totalLen)
	_, err := bw.Write(t[:])
	return err
}

func pad4(n int) int {
	if rem := n % 4; rem != 0 {
		return n + (4 - rem)
	}
	return n
}

func rewritePacketInPlace(linkType layers.LinkType, data []byte, rm *RedactionMap, depth int) error {
	if depth > maxTunnelDepth {
		return errors.New("tunnel depth exceeded")
	}
	switch linkType {
	case layers.LinkTypeEthernet:
		if len(data) < 14 {
			return errors.New("truncated ethernet frame")
		}
		rewriteMACSlice(data[0:6], rm)
		rewriteMACSlice(data[6:12], rm)
		etherType := binary.BigEndian.Uint16(data[12:14])
		offset := 14
		for etherType == 0x8100 || etherType == 0x88a8 || etherType == 0x9100 {
			if len(data) < offset+4 {
				return errors.New("truncated vlan tag")
			}
			etherType = binary.BigEndian.Uint16(data[offset+2 : offset+4])
			offset += 4
		}
		return rewriteEtherType(etherType, data[offset:], rm, depth)
	case layers.LinkTypeLinuxSLL:
		if len(data) < 16 {
			return errors.New("truncated linux sll frame")
		}
		addrLen := binary.BigEndian.Uint16(data[4:6])
		if addrLen == 6 {
			rewriteMACSlice(data[6:12], rm)
		} else if addrLen != 0 {
			return fmt.Errorf("unsupported sll addr_len %d", addrLen)
		}
		etherType := binary.BigEndian.Uint16(data[14:16])
		offset := 16
		for etherType == 0x8100 || etherType == 0x88a8 || etherType == 0x9100 {
			if len(data) < offset+4 {
				return errors.New("truncated vlan tag")
			}
			etherType = binary.BigEndian.Uint16(data[offset+2 : offset+4])
			offset += 4
		}
		return rewriteEtherType(etherType, data[offset:], rm, depth)
	case layers.LinkTypeLinuxSLL2:
		if len(data) < 20 {
			return errors.New("truncated linux sll2 frame")
		}
		addrLen := data[11]
		if addrLen == 6 {
			rewriteMACSlice(data[12:18], rm)
		} else if addrLen != 0 {
			return fmt.Errorf("unsupported sll2 addr_len %d", addrLen)
		}
		etherType := binary.BigEndian.Uint16(data[0:2])
		offset := 20
		for etherType == 0x8100 || etherType == 0x88a8 || etherType == 0x9100 {
			if len(data) < offset+4 {
				return errors.New("truncated vlan tag")
			}
			etherType = binary.BigEndian.Uint16(data[offset+2 : offset+4])
			offset += 4
		}
		return rewriteEtherType(etherType, data[offset:], rm, depth)
	case layers.LinkTypeRaw, layers.LinkTypeIPv4:
		if len(data) < 1 {
			return errors.New("empty raw packet")
		}
		if data[0]>>4 != 4 {
			return fmt.Errorf("unsupported raw IP version %d", data[0]>>4)
		}
		return rewriteIPv4(data, rm, depth)
	default:
		return fmt.Errorf("unsupported link type %s (%d)", linkType, linkType)
	}
}

func rewriteMACSlice(b []byte, rm *RedactionMap) {
	var in [6]byte
	copy(in[:], b)
	out := rm.RedactMAC(in)
	copy(b, out[:])
}

func rewriteEtherType(etherType uint16, payload []byte, rm *RedactionMap, depth int) error {
	switch etherType {
	case 0x0800:
		return rewriteIPv4(payload, rm, depth)
	case 0x0806:
		return errors.New("unhandled protocol ARP (0x0806)")
	case 0x86dd:
		return errors.New("unhandled protocol IPv6 (0x86dd)")
	case 0x88cc:
		return errors.New("unhandled protocol LLDP (0x88cc)")
	default:
		return fmt.Errorf("unhandled ethertype 0x%04x", etherType)
	}
}

func rewriteIPv4(data []byte, rm *RedactionMap, depth int) error {
	if depth > maxTunnelDepth {
		return errors.New("tunnel depth exceeded")
	}
	if len(data) < 20 || data[0]>>4 != 4 {
		return errors.New("truncated or non-IPv4 packet")
	}
	ihl := int(data[0]&0x0f) * 4
	if ihl != 20 {
		// IPv4 options (e.g. Record Route / LSRR) can embed router IPs -> fail closed.
		return fmt.Errorf("unhandled IPv4 options (ihl=%d)", ihl)
	}
	frag := binary.BigEndian.Uint16(data[6:8])
	if frag&0x3fff != 0 {
		return errors.New("unhandled fragmented IPv4 packet")
	}
	totalLen := int(binary.BigEndian.Uint16(data[2:4]))
	end := len(data)
	if totalLen > 0 && totalLen < end {
		end = totalLen
	}
	if end < ihl {
		return errors.New("invalid IPv4 total length")
	}

	var oldSrc, oldDst [4]byte
	copy(oldSrc[:], data[12:16])
	copy(oldDst[:], data[16:20])
	newSrc := rm.RedactIPv4(oldSrc)
	newDst := rm.RedactIPv4(oldDst)

	// Incremental RFC 1624 update for IPv4 header checksum.
	ipCSum := binary.BigEndian.Uint16(data[10:12])
	ipCSum = rfc1624UpdateBytes(ipCSum, oldSrc[:], newSrc[:], 0)
	ipCSum = rfc1624UpdateBytes(ipCSum, oldDst[:], newDst[:], 0)
	copy(data[12:16], newSrc[:])
	copy(data[16:20], newDst[:])
	binary.BigEndian.PutUint16(data[10:12], ipCSum)

	proto := data[9]
	body := data[ihl:end]
	switch proto {
	case 4: // IPIP (IPv4-in-IPv4)
		return rewriteIPv4(body, rm, depth+1)
	case 17: // UDP
		if len(body) < 8 {
			return errors.New("truncated UDP header")
		}
		dstPort := binary.BigEndian.Uint16(body[2:4])
		udpLen := int(binary.BigEndian.Uint16(body[4:6]))
		if udpLen < 8 {
			return errors.New("invalid UDP length")
		}
		udpEnd := len(body)
		if udpLen < udpEnd {
			udpEnd = udpLen
		}
		udpPayload := body[8:udpEnd]

		origUDPCSum := binary.BigEndian.Uint16(body[6:8])
		newUDPCSum := origUDPCSum
		if origUDPCSum != 0 {
			// Fold pseudo-header IPv4 address deltas into UDP checksum via RFC 1624.
			newUDPCSum = rfc1624UpdateBytes(newUDPCSum, oldSrc[:], newSrc[:], 0)
			newUDPCSum = rfc1624UpdateBytes(newUDPCSum, oldDst[:], newDst[:], 0)
		}

		if dstPort == 4789 { // VXLAN
			if len(udpPayload) < 8 || udpPayload[0]&0x08 == 0 {
				return errors.New("invalid VXLAN header")
			}
			inner := udpPayload[8:]
			var oldInner []byte
			if origUDPCSum != 0 {
				oldInner = append([]byte(nil), inner...)
			}
			if err := rewritePacketInPlace(layers.LinkTypeEthernet, inner, rm, depth+1); err != nil {
				return fmt.Errorf("vxlan inner: %w", err)
			}
			if origUDPCSum != 0 {
				// Inner Ethernet starts at offset 16 from UDP header (even alignment).
				newUDPCSum = rfc1624UpdateBytes(newUDPCSum, oldInner, inner, 16)
			}
		}

		if origUDPCSum != 0 {
			if newUDPCSum == 0 {
				newUDPCSum = 0xffff
			}
			binary.BigEndian.PutUint16(body[6:8], newUDPCSum)
		}
		return nil
	case 1:
		return errors.New("unhandled protocol ICMP (proto 1)")
	case 6:
		return errors.New("unhandled protocol TCP (proto 6)")
	default:
		return fmt.Errorf("unhandled IPv4 protocol %d", proto)
	}
}

type AuditHit struct {
	File  string `json:"file"`
	Kind  string `json:"kind"`
	Match string `json:"match"`
}

type AuditResult struct {
	SchemaVersion int        `json:"schemaVersion"`
	Path          string     `json:"path"`
	FilesScanned  int        `json:"filesScanned"`
	Hits          []AuditHit `json:"hits"`
}

func AuditPath(mapPath, targetPath string) (AuditResult, error) {
	rm, err := LoadRedactionMap(mapPath)
	if err != nil {
		return AuditResult{}, err
	}
	return AuditPathWithMap(rm, targetPath)
}

func AuditPathWithMap(rm *RedactionMap, targetPath string) (AuditResult, error) {
	res := AuditResult{SchemaVersion: 1, Path: targetPath}
	info, err := os.Stat(targetPath)
	if err != nil {
		return res, err
	}
	var files []string
	if info.IsDir() {
		err = filepath.Walk(targetPath, func(p string, fi os.FileInfo, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if !fi.IsDir() {
				files = append(files, p)
			}
			return nil
		})
		if err != nil {
			return res, err
		}
		sort.Strings(files)
	} else {
		files = []string{targetPath}
	}

	for _, f := range files {
		rel := f
		if info.IsDir() {
			if r, err := filepath.Rel(targetPath, f); err == nil {
				rel = filepath.ToSlash(r)
			}
		}
		raw, err := os.ReadFile(f)
		if err != nil {
			return res, fmt.Errorf("read %s: %w", f, err)
		}
		res.FilesScanned++
		res.Hits = append(res.Hits, auditRawBytes(rm, raw, rel)...)
		low := strings.ToLower(rel)
		if strings.HasSuffix(low, ".pcap") || strings.HasSuffix(low, ".pcapng") {
			res.Hits = append(res.Hits, auditCaptureHeaders(rm, raw, rel)...)
		}
	}
	return res, nil
}

func auditRawBytes(rm *RedactionMap, raw []byte, label string) []AuditHit {
	var hits []AuditHit
	lower := bytes.ToLower(raw)
	for _, s := range rm.auditStrings {
		if len(s) > 0 && bytes.Contains(lower, bytes.ToLower([]byte(s))) {
			hits = append(hits, AuditHit{File: label, Kind: "string", Match: s})
		}
	}
	for _, ip4 := range rm.auditIPv4s {
		if bytes.Contains(raw, ip4[:]) {
			hits = append(hits, AuditHit{File: label, Kind: "ipv4_binary", Match: fmt.Sprintf("%d.%d.%d.%d", ip4[0], ip4[1], ip4[2], ip4[3])})
		}
	}
	for _, ipStr := range rm.auditIPv4ASCII {
		if bytes.Contains(raw, []byte(ipStr)) {
			hits = append(hits, AuditHit{File: label, Kind: "ipv4_ascii", Match: ipStr})
		}
	}
	// Check ASCII IPv4 tokens against forbidden CIDRs.
	seenCIDR := make(map[string]struct{})
	for _, match := range auditIPv4TokenRE.FindAll(raw, -1) {
		tok := string(match)
		if _, dup := seenCIDR[tok]; dup {
			continue
		}
		ip4, err := parseIPv4Bytes(tok)
		if err != nil {
			continue
		}
		val := binary.BigEndian.Uint32(ip4[:])
		for _, rule := range rm.auditCIDRs {
			if val&rule.mask == rule.srcNet {
				seenCIDR[tok] = struct{}{}
				hits = append(hits, AuditHit{File: label, Kind: "ipv4_cidr_ascii", Match: tok + " (" + rule.rawFrom + ")"})
				break
			}
		}
	}
	for _, mac6 := range rm.auditMACs {
		if bytes.Contains(raw, mac6[:]) {
			hits = append(hits, AuditHit{File: label, Kind: "mac_binary", Match: formatMAC6(mac6)})
		}
	}
	for _, macStr := range rm.auditMACASCII {
		dash := strings.ReplaceAll(macStr, ":", "-")
		if bytes.Contains(lower, []byte(macStr)) || bytes.Contains(lower, []byte(dash)) {
			hits = append(hits, AuditHit{File: label, Kind: "mac_ascii", Match: macStr})
		}
	}
	isCapture := strings.HasSuffix(strings.ToLower(label), ".pcap") || strings.HasSuffix(strings.ToLower(label), ".pcapng")
	for i, pfx := range rm.auditMACPfxText {
		dash := strings.ReplaceAll(pfx, ":", "-")
		if bytes.Contains(lower, []byte(pfx+":")) || bytes.Contains(lower, []byte(dash+"-")) {
			hits = append(hits, AuditHit{File: label, Kind: "mac_prefix_ascii", Match: pfx})
		}
		if isCapture && bytes.Contains(raw, rm.auditMACPfx[i][:]) {
			hits = append(hits, AuditHit{File: label, Kind: "mac_prefix_binary", Match: pfx})
		}
	}
	return hits
}

func auditCaptureHeaders(rm *RedactionMap, raw []byte, label string) []AuditHit {
	if len(raw) < 4 {
		return []AuditHit{{File: label, Kind: "capture_parse", Match: "truncated file"}}
	}
	var hits []AuditHit
	seen := make(map[string]struct{})
	addHit := func(kind, match string) {
		key := kind + "|" + match
		if _, ok := seen[key]; !ok {
			seen[key] = struct{}{}
			hits = append(hits, AuditHit{File: label, Kind: kind, Match: match})
		}
	}
	checkPacket := func(lt layers.LinkType, pkt []byte) {
		auditPacketHeaders(lt, pkt, rm, addHit, 0)
	}
	br := bufio.NewReader(bytes.NewReader(raw))
	if binary.LittleEndian.Uint32(raw[:4]) == pcapngBlockSHB {
		var order binary.ByteOrder = binary.LittleEndian
		var ifaces []layers.LinkType
		var hdr [8]byte
		for {
			_, err := io.ReadFull(br, hdr[:])
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				addHit("capture_parse", err.Error())
				break
			}
			if binary.LittleEndian.Uint32(hdr[0:4]) == pcapngBlockSHB {
				var bom [4]byte
				if _, err := io.ReadFull(br, bom[:]); err != nil {
					addHit("capture_parse", err.Error())
					break
				}
				if binary.LittleEndian.Uint32(bom[:]) == 0x1a2b3c4d {
					order = binary.LittleEndian
				} else {
					order = binary.BigEndian
				}
				totalLen := order.Uint32(hdr[4:8])
				if totalLen < 28 || totalLen%4 != 0 {
					addHit("capture_parse", "invalid SHB length")
					break
				}
				rest := make([]byte, totalLen-12)
				if _, err := io.ReadFull(br, rest); err != nil {
					addHit("capture_parse", err.Error())
					break
				}
				ifaces = ifaces[:0]
				if len(rest) > 16 {
					auditPCAPNGOptions("shb", rest[12:len(rest)-4], order, addHit)
				}
				continue
			}
			bType := order.Uint32(hdr[0:4])
			totalLen := order.Uint32(hdr[4:8])
			if totalLen < 12 || totalLen%4 != 0 {
				addHit("capture_parse", "invalid pcapng block length")
				break
			}
			body := make([]byte, totalLen-8)
			if _, err := io.ReadFull(br, body); err != nil {
				addHit("capture_parse", err.Error())
				break
			}
			payload := body[:len(body)-4]
			switch bType {
			case 1: // IDB
				if len(payload) >= 8 {
					ifaces = append(ifaces, layers.LinkType(order.Uint16(payload[0:2])))
					auditPCAPNGOptions("idb", payload[8:], order, addHit)
				}
			case 6: // EPB
				if len(payload) >= 20 {
					idx := int(order.Uint32(payload[0:4]))
					capLen := int(order.Uint32(payload[12:16]))
					if idx >= 0 && idx < len(ifaces) && 20+pad4(capLen) <= len(payload) {
						checkPacket(ifaces[idx], payload[20:20+capLen])
						auditPCAPNGOptions("epb", payload[20+pad4(capLen):], order, addHit)
					}
				}
			case 5: // ISB
				if len(payload) >= 12 {
					auditPCAPNGOptions("isb", payload[12:], order, addHit)
				}
			default:
				addHit("pcapng_forbidden_block", pcapngBlockName(bType))
			}
		}
		return hits
	}
	pr, err := newStrictPCAPReader(br)
	if err != nil {
		addHit("capture_parse", err.Error())
		return hits
	}
	for {
		pkt, _, _, err := pr.readPacket()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			addHit("capture_parse", err.Error())
			break
		}
		checkPacket(pr.linkType, pkt)
	}
	return hits
}

func auditPCAPNGOptions(blockKind string, raw []byte, order binary.ByteOrder, addHit func(string, string)) {
	offset := 0
	for offset+4 <= len(raw) {
		code := order.Uint16(raw[offset : offset+2])
		optLen := int(order.Uint16(raw[offset+2 : offset+4]))
		offset += 4
		if code == 0 {
			break
		}
		padded := pad4(optLen)
		if offset+padded > len(raw) {
			break
		}
		offset += padded
		allowed := (blockKind == "idb" && (code == 2 || code == 9 || code == 13 || code == 14)) ||
			(blockKind == "epb" && (code == 2 || code == 4)) ||
			(blockKind == "isb" && code >= 2 && code <= 7)
		if !allowed {
			addHit("pcapng_forbidden_option", pcapngOptionName(blockKind, code))
		}
	}
}

func auditPacketHeaders(lt layers.LinkType, data []byte, rm *RedactionMap, addHit func(string, string), depth int) {
	if depth > maxTunnelDepth {
		return
	}
	checkMAC := func(b []byte) {
		var mac [6]byte
		copy(mac[:], b)
		if m, bad := rm.isForbiddenMAC(mac); bad {
			addHit("header_mac", m)
		}
	}
	var etherType uint16
	var l3 []byte
	switch lt {
	case layers.LinkTypeEthernet:
		if len(data) < 14 {
			return
		}
		checkMAC(data[0:6])
		checkMAC(data[6:12])
		etherType = binary.BigEndian.Uint16(data[12:14])
		off := 14
		for etherType == 0x8100 || etherType == 0x88a8 || etherType == 0x9100 {
			if len(data) < off+4 {
				return
			}
			etherType = binary.BigEndian.Uint16(data[off+2 : off+4])
			off += 4
		}
		l3 = data[off:]
	case layers.LinkTypeLinuxSLL:
		if len(data) < 16 {
			return
		}
		if binary.BigEndian.Uint16(data[4:6]) == 6 {
			checkMAC(data[6:12])
		}
		etherType = binary.BigEndian.Uint16(data[14:16])
		l3 = data[16:]
	case layers.LinkTypeLinuxSLL2:
		if len(data) < 20 {
			return
		}
		if data[11] == 6 {
			checkMAC(data[12:18])
		}
		etherType = binary.BigEndian.Uint16(data[0:2])
		l3 = data[20:]
	case layers.LinkTypeRaw, layers.LinkTypeIPv4:
		etherType = 0x0800
		l3 = data
	default:
		return
	}
	if etherType != 0x0800 || len(l3) < 20 || l3[0]>>4 != 4 {
		return
	}
	var src, dst [4]byte
	copy(src[:], l3[12:16])
	copy(dst[:], l3[16:20])
	if m, bad := rm.isForbiddenIPv4(src); bad {
		addHit("header_ipv4", m)
	}
	if m, bad := rm.isForbiddenIPv4(dst); bad {
		addHit("header_ipv4", m)
	}
	ihl := int(l3[0]&0x0f) * 4
	if ihl < 20 || ihl > len(l3) {
		return
	}
	body := l3[ihl:]
	switch l3[9] {
	case 4:
		auditPacketHeaders(layers.LinkTypeRaw, body, rm, addHit, depth+1)
	case 17:
		if len(body) >= 16 && binary.BigEndian.Uint16(body[2:4]) == 4789 && body[8]&0x08 != 0 {
			auditPacketHeaders(layers.LinkTypeEthernet, body[16:], rm, addHit, depth+1)
		}
	}
}
