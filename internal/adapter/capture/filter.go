package capture

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/net/bpf"
)

type FilterCompiler interface {
	Compile(context.Context, string, string, uint32) ([]bpf.RawInstruction, error)
}

type DumpcapFilterCompiler struct {
	Binary string
	mu     sync.Mutex
	cache  map[string][]bpf.RawInstruction
}

const maxFilterCacheEntries = 256

func NewDumpcapFilterCompiler(binary string) *DumpcapFilterCompiler {
	return &DumpcapFilterCompiler{Binary: binary, cache: make(map[string][]bpf.RawInstruction)}
}

func (c *DumpcapFilterCompiler) Compile(ctx context.Context, interfaceName, filter string, snaplen uint32) ([]bpf.RawInstruction, error) {
	if snaplen < 1 || snaplen > 65535 {
		return nil, errors.New("filter snaplen must be between 1 and 65535")
	}
	filter = strings.TrimSpace(filter)
	if filter == "" {
		// BPF_RET | BPF_K. Attaching even for an empty expression makes the
		// kernel apply snaplen before copying a packet into the mmap ring.
		return []bpf.RawInstruction{{Op: 0x06, K: snaplen}}, nil
	}
	key := interfaceName + "\x00" + strconv.FormatUint(uint64(snaplen), 10) + "\x00" + filter
	c.mu.Lock()
	if cached, ok := c.cache[key]; ok {
		result := append([]bpf.RawInstruction(nil), cached...)
		c.mu.Unlock()
		return result, nil
	}
	c.mu.Unlock()

	command := exec.CommandContext(ctx, c.Binary, "-i", interfaceName, "-s", strconv.FormatUint(uint64(snaplen), 10), "-f", filter, "-d")
	output, err := command.Output()
	if err != nil {
		var exitError *exec.ExitError
		if errors.As(err, &exitError) && len(exitError.Stderr) > 0 {
			return nil, fmt.Errorf("compile capture filter: %w: %s", err, strings.TrimSpace(string(exitError.Stderr)))
		}
		return nil, fmt.Errorf("compile capture filter: %w", err)
	}
	instructions, err := parseBPF(string(output))
	if err != nil {
		return nil, fmt.Errorf("parse dumpcap filter bytecode: %w", err)
	}
	c.mu.Lock()
	if len(c.cache) >= maxFilterCacheEntries {
		c.cache = make(map[string][]bpf.RawInstruction)
	}
	c.cache[key] = append([]bpf.RawInstruction(nil), instructions...)
	c.mu.Unlock()
	return instructions, nil
}

func parseBPF(output string) ([]bpf.RawInstruction, error) {
	trimmed := strings.TrimSpace(output)
	if trimmed == "" {
		return nil, errors.New("missing instruction count or bytecode")
	}
	if strings.HasPrefix(trimmed, "(") {
		return parseAssemblyBPF(trimmed)
	}
	return parseDecimalBPF(trimmed)
}

func parseDecimalBPF(output string) ([]bpf.RawInstruction, error) {
	lines := strings.Split(strings.TrimSpace(output), "\n")
	if len(lines) < 2 {
		return nil, errors.New("missing instruction count or bytecode")
	}
	count, err := strconv.ParseUint(strings.TrimSpace(lines[0]), 10, 16)
	if err != nil || count == 0 {
		return nil, fmt.Errorf("invalid instruction count %q", strings.TrimSpace(lines[0]))
	}
	if len(lines)-1 != int(count) {
		return nil, fmt.Errorf("instruction count is %d but output contains %d instructions", count, len(lines)-1)
	}
	instructions := make([]bpf.RawInstruction, 0, count)
	for index, line := range lines[1:] {
		fields := strings.Fields(line)
		if len(fields) != 4 {
			return nil, fmt.Errorf("instruction %d has %d fields, want 4", index, len(fields))
		}
		code, codeErr := strconv.ParseUint(fields[0], 10, 16)
		jt, jtErr := strconv.ParseUint(fields[1], 10, 8)
		jf, jfErr := strconv.ParseUint(fields[2], 10, 8)
		k, kErr := strconv.ParseUint(fields[3], 10, 32)
		if codeErr != nil || jtErr != nil || jfErr != nil || kErr != nil {
			return nil, fmt.Errorf("instruction %d contains an invalid integer", index)
		}
		instructions = append(instructions, bpf.RawInstruction{Op: uint16(code), Jt: uint8(jt), Jf: uint8(jf), K: uint32(k)})
	}
	return instructions, nil
}

const linuxSKFADOff uint32 = 0xfffff000

var linuxAuxOffsets = map[string]uint32{
	"proto":      linuxSKFADOff + 0,
	"type":       linuxSKFADOff + 4,
	"ifidx":      linuxSKFADOff + 8,
	"nla":        linuxSKFADOff + 12,
	"nlan":       linuxSKFADOff + 16,
	"mark":       linuxSKFADOff + 20,
	"queue":      linuxSKFADOff + 24,
	"hatype":     linuxSKFADOff + 28,
	"rxhash":     linuxSKFADOff + 32,
	"cpu":        linuxSKFADOff + 36,
	"alu_xor_x":  linuxSKFADOff + 40,
	"vlant":      linuxSKFADOff + 44,
	"vlanp":      linuxSKFADOff + 48,
	"pay_offset": linuxSKFADOff + 52,
	"random":     linuxSKFADOff + 56,
	"vlan_tpid":  linuxSKFADOff + 60,
}

var aluOpcodes = map[string]uint16{
	"add": 0x04,
	"sub": 0x14,
	"mul": 0x24,
	"div": 0x34,
	"or":  0x44,
	"and": 0x54,
	"lsh": 0x64,
	"rsh": 0x74,
	"mod": 0x94,
	"xor": 0xa4,
}

var condJumpOpcodes = map[string]uint16{
	"jeq":  0x15,
	"jgt":  0x25,
	"jge":  0x35,
	"jset": 0x45,
}

// parseAssemblyBPF assembles libpcap bpf_dump(&fcode, 0) output produced by
// `dumpcap -d` into classic BPF RawInstructions.
func parseAssemblyBPF(output string) ([]bpf.RawInstruction, error) {
	rawLines := strings.Split(strings.TrimSpace(output), "\n")
	lines := make([]string, 0, len(rawLines))
	for _, line := range rawLines {
		if line = strings.TrimSpace(line); line != "" {
			lines = append(lines, line)
		}
	}
	if len(lines) == 0 {
		return nil, errors.New("missing BPF assembly instructions")
	}
	total := len(lines)
	instructions := make([]bpf.RawInstruction, 0, total)
	for index, line := range lines {
		if !strings.HasPrefix(line, "(") {
			return nil, fmt.Errorf("instruction %d missing index prefix: %q", index, line)
		}
		closeIdx := strings.IndexByte(line, ')')
		if closeIdx < 2 {
			return nil, fmt.Errorf("instruction %d has malformed index prefix: %q", index, line)
		}
		parsedIndex, err := strconv.Atoi(strings.TrimSpace(line[1:closeIdx]))
		if err != nil || parsedIndex != index {
			return nil, fmt.Errorf("instruction index mismatch at %d: %q", index, line)
		}
		rest := strings.TrimSpace(line[closeIdx+1:])
		if rest == "" {
			return nil, fmt.Errorf("instruction %d is empty", index)
		}
		mnemonic := rest
		operand := ""
		if sep := strings.IndexAny(rest, " \t"); sep >= 0 {
			mnemonic = rest[:sep]
			operand = strings.TrimSpace(rest[sep+1:])
		}
		inst, err := assembleBPFInstruction(index, total, mnemonic, operand)
		if err != nil {
			return nil, fmt.Errorf("instruction %d (%s): %w", index, line, err)
		}
		instructions = append(instructions, inst)
	}
	return instructions, nil
}

func assembleBPFInstruction(index, total int, mnemonic, operand string) (bpf.RawInstruction, error) {
	switch mnemonic {
	case "ld":
		return assembleLoad(0x00, operand)
	case "ldh":
		return assembleSizedLoad(0x08, operand)
	case "ldb":
		return assembleSizedLoad(0x10, operand)
	case "ldx":
		return assembleLoadX(operand)
	case "ldxb":
		offset, err := parseMSH(operand)
		if err != nil {
			return bpf.RawInstruction{}, err
		}
		return bpf.RawInstruction{Op: 0xb1, K: offset}, nil
	case "st":
		slot, err := parseMemSlot(operand)
		if err != nil {
			return bpf.RawInstruction{}, err
		}
		return bpf.RawInstruction{Op: 0x02, K: slot}, nil
	case "stx":
		slot, err := parseMemSlot(operand)
		if err != nil {
			return bpf.RawInstruction{}, err
		}
		return bpf.RawInstruction{Op: 0x03, K: slot}, nil
	case "neg":
		if operand != "" {
			return bpf.RawInstruction{}, fmt.Errorf("unexpected operand %q", operand)
		}
		return bpf.RawInstruction{Op: 0x84}, nil
	case "tax":
		if operand != "" {
			return bpf.RawInstruction{}, fmt.Errorf("unexpected operand %q", operand)
		}
		return bpf.RawInstruction{Op: 0x07}, nil
	case "txa":
		if operand != "" {
			return bpf.RawInstruction{}, fmt.Errorf("unexpected operand %q", operand)
		}
		return bpf.RawInstruction{Op: 0x87}, nil
	case "ret":
		return assembleRet(operand)
	case "ja", "jmp":
		target, err := parseTargetIndex(operand, index, total)
		if err != nil {
			return bpf.RawInstruction{}, err
		}
		return bpf.RawInstruction{Op: 0x05, K: uint32(target - (index + 1))}, nil
	}
	if op, ok := aluOpcodes[mnemonic]; ok {
		if operand == "x" {
			return bpf.RawInstruction{Op: op | 0x08}, nil
		}
		imm, err := parseImmediate(operand)
		if err != nil {
			return bpf.RawInstruction{}, err
		}
		return bpf.RawInstruction{Op: op, K: imm}, nil
	}
	if op, ok := condJumpOpcodes[mnemonic]; ok {
		return assembleCondJump(op, index, total, operand)
	}
	return bpf.RawInstruction{}, fmt.Errorf("unsupported BPF mnemonic %q", mnemonic)
}

func assembleLoad(sizeBits uint16, operand string) (bpf.RawInstruction, error) {
	if operand == "#pktlen" || operand == "#len" {
		return bpf.RawInstruction{Op: 0x80 | sizeBits}, nil
	}
	if strings.HasPrefix(operand, "#") {
		imm, err := parseImmediate(operand)
		if err != nil {
			return bpf.RawInstruction{}, err
		}
		return bpf.RawInstruction{Op: 0x00 | sizeBits, K: imm}, nil
	}
	if strings.HasPrefix(operand, "M[") {
		slot, err := parseMemSlot(operand)
		if err != nil {
			return bpf.RawInstruction{}, err
		}
		return bpf.RawInstruction{Op: 0x60 | sizeBits, K: slot}, nil
	}
	return assembleSizedLoad(sizeBits, operand)
}

func assembleSizedLoad(sizeBits uint16, operand string) (bpf.RawInstruction, error) {
	if !strings.HasPrefix(operand, "[") || !strings.HasSuffix(operand, "]") {
		return bpf.RawInstruction{}, fmt.Errorf("invalid load operand %q", operand)
	}
	inner := strings.TrimSpace(operand[1 : len(operand)-1])
	if aux, ok := linuxAuxOffsets[inner]; ok {
		return bpf.RawInstruction{Op: 0x20 | sizeBits, K: aux}, nil
	}
	if strings.HasPrefix(inner, "x") {
		rest := strings.TrimSpace(inner[1:])
		if !strings.HasPrefix(rest, "+") {
			return bpf.RawInstruction{}, fmt.Errorf("invalid indirect load operand %q", operand)
		}
		offset, err := parseUint32(strings.TrimSpace(rest[1:]))
		if err != nil {
			return bpf.RawInstruction{}, err
		}
		return bpf.RawInstruction{Op: 0x40 | sizeBits, K: offset}, nil
	}
	offset, err := parseUint32(inner)
	if err != nil {
		return bpf.RawInstruction{}, err
	}
	return bpf.RawInstruction{Op: 0x20 | sizeBits, K: offset}, nil
}

func assembleLoadX(operand string) (bpf.RawInstruction, error) {
	if operand == "#pktlen" || operand == "#len" {
		return bpf.RawInstruction{Op: 0x81}, nil
	}
	if strings.HasPrefix(operand, "#") {
		imm, err := parseImmediate(operand)
		if err != nil {
			return bpf.RawInstruction{}, err
		}
		return bpf.RawInstruction{Op: 0x01, K: imm}, nil
	}
	if strings.HasPrefix(operand, "M[") {
		slot, err := parseMemSlot(operand)
		if err != nil {
			return bpf.RawInstruction{}, err
		}
		return bpf.RawInstruction{Op: 0x61, K: slot}, nil
	}
	return bpf.RawInstruction{}, fmt.Errorf("invalid ldx operand %q", operand)
}

func assembleRet(operand string) (bpf.RawInstruction, error) {
	switch operand {
	case "a":
		return bpf.RawInstruction{Op: 0x16}, nil
	case "x":
		return bpf.RawInstruction{Op: 0x0e}, nil
	default:
		imm, err := parseImmediate(operand)
		if err != nil {
			return bpf.RawInstruction{}, err
		}
		return bpf.RawInstruction{Op: 0x06, K: imm}, nil
	}
}

func assembleCondJump(baseOp uint16, index, total int, operand string) (bpf.RawInstruction, error) {
	fields := strings.Fields(operand)
	if len(fields) != 5 || fields[1] != "jt" || fields[3] != "jf" {
		return bpf.RawInstruction{}, fmt.Errorf("invalid jump operand %q", operand)
	}
	jtTarget, err := parseTargetIndex(fields[2], index, total)
	if err != nil {
		return bpf.RawInstruction{}, fmt.Errorf("jt: %w", err)
	}
	jfTarget, err := parseTargetIndex(fields[4], index, total)
	if err != nil {
		return bpf.RawInstruction{}, fmt.Errorf("jf: %w", err)
	}
	jt := jtTarget - (index + 1)
	jf := jfTarget - (index + 1)
	if jt > 255 || jf > 255 {
		return bpf.RawInstruction{}, fmt.Errorf("jump offset exceeds uint8 (jt=%d jf=%d)", jt, jf)
	}
	if fields[0] == "x" {
		return bpf.RawInstruction{Op: baseOp | 0x08, Jt: uint8(jt), Jf: uint8(jf)}, nil
	}
	imm, err := parseImmediate(fields[0])
	if err != nil {
		return bpf.RawInstruction{}, err
	}
	return bpf.RawInstruction{Op: baseOp, Jt: uint8(jt), Jf: uint8(jf), K: imm}, nil
}

func parseMSH(operand string) (uint32, error) {
	const prefix = "4*(["
	const suffix = "]&0xf)"
	if !strings.HasPrefix(operand, prefix) || !strings.HasSuffix(operand, suffix) {
		return 0, fmt.Errorf("invalid ldxb operand %q", operand)
	}
	return parseUint32(operand[len(prefix) : len(operand)-len(suffix)])
}

func parseMemSlot(operand string) (uint32, error) {
	if !strings.HasPrefix(operand, "M[") || !strings.HasSuffix(operand, "]") {
		return 0, fmt.Errorf("invalid scratch memory operand %q", operand)
	}
	slot, err := parseUint32(operand[2 : len(operand)-1])
	if err != nil || slot >= 16 {
		return 0, fmt.Errorf("invalid scratch memory slot %q", operand)
	}
	return slot, nil
}

func parseImmediate(operand string) (uint32, error) {
	if !strings.HasPrefix(operand, "#") {
		return 0, fmt.Errorf("expected immediate operand, got %q", operand)
	}
	return parseUint32(operand[1:])
}

func parseUint32(text string) (uint32, error) {
	value, err := strconv.ParseUint(strings.TrimSpace(text), 0, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid uint32 %q", text)
	}
	return uint32(value), nil
}

func parseTargetIndex(text string, current, total int) (int, error) {
	target, err := strconv.Atoi(strings.TrimSpace(text))
	if err != nil || target <= current || target >= total {
		return 0, fmt.Errorf("jump target %q out of range (%d..%d)", text, current+1, total-1)
	}
	return target, nil
}
