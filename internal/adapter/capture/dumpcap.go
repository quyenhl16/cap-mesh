package capture

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gopacket/gopacket"
	"github.com/gopacket/gopacket/layers"
	"github.com/gopacket/gopacket/pcapgo"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

// DumpcapMetrics receives lifecycle and child CPU accounting callbacks for
// dumpcap subprocesses.
type DumpcapMetrics interface {
	DumpcapStarted()
	DumpcapExited(cpuSeconds float64)
}

type Dumpcap struct {
	Binary  string
	Logger  *slog.Logger
	Metrics DumpcapMetrics
}

func (d Dumpcap) Capture(ctx context.Context, request ports.CaptureRequest) (<-chan domain.CapturedBatch, <-chan error, error) {
	if request.MaxPackets < 1 || request.MaxBytes < 1 || request.MaxDelay <= 0 {
		return nil, nil, errors.New("capture batch limits must be positive")
	}
	args := []string{"-i", request.InterfaceName}
	if request.Filter != "" {
		args = append(args, "-f", request.Filter)
	}
	// Do not force the output format here. Older dumpcap releases use -P for
	// pcap while newer releases prefer -F pcap. Reading either native format
	// keeps the agent compatible with both generations.
	args = append(args, "-s", strconv.FormatUint(uint64(request.Snaplen), 10), "-w", "-")
	cmd := exec.CommandContext(ctx, d.Binary, args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, nil, fmt.Errorf("dumpcap stdout: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, nil, fmt.Errorf("dumpcap stderr: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, nil, fmt.Errorf("start dumpcap: %w", err)
	}
	startedAt := time.Now()
	pid := 0
	if cmd.Process != nil {
		pid = cmd.Process.Pid
	}
	if d.Metrics != nil {
		d.Metrics.DumpcapStarted()
	}
	packets := make(chan domain.Packet, 256)
	batches := make(chan domain.CapturedBatch, 16)
	errors := make(chan error, 1)
	readDone := make(chan error, 1)
	readerExited := make(chan struct{})
	var softStopped atomic.Bool
	if request.StopReading != nil {
		go func() {
			select {
			case <-request.StopReading:
				softStopped.Store(true)
				signalDumpcapGraceful(cmd.Process)
			case <-readerExited:
			case <-ctx.Done():
			}
		}()
	}
	dumpcapLog := &logWriter{logger: d.Logger}
	stderrDone := make(chan struct{})
	go func() {
		defer close(stderrDone)
		_, _ = io.Copy(dumpcapLog, stderr)
	}()
	var waitOnce sync.Once
	var waitResult error
	waitAndAccount := func() error {
		waitOnce.Do(func() {
			<-stderrDone
			waitResult = cmd.Wait()
			var cpuSeconds float64
			if ps := cmd.ProcessState; ps != nil {
				if user := ps.UserTime(); user > 0 {
					cpuSeconds += user.Seconds()
				}
				if sys := ps.SystemTime(); sys > 0 {
					cpuSeconds += sys.Seconds()
				}
			}
			if d.Logger != nil {
				d.Logger.Info("dumpcap exited",
					"pid", pid,
					"duration_ms", time.Since(startedAt).Milliseconds(),
					"cpu_seconds", cpuSeconds,
					"error", waitResult)
			}
			if d.Metrics != nil {
				d.Metrics.DumpcapExited(cpuSeconds)
			}
		})
		return waitResult
	}
	go func() {
		defer close(readerExited)
		defer close(packets)
		defer func() { _ = waitAndAccount() }()
		reader, err := newPacketReader(stdout)
		if err != nil {
			if softStopped.Load() {
				_ = waitAndAccount()
				readDone <- nil
				return
			}
			_ = cmd.Process.Kill()
			_ = waitAndAccount()
			readDone <- withDumpcapOutput(fmt.Errorf("read capture header: %w", err), dumpcapLog.String())
			return
		}
		var sequence atomic.Uint64
		linkType := uint32(reader.LinkType())
		for {
			data, ci, err := reader.ReadPacketData()
			if err != nil {
				if err != io.EOF && ctx.Err() == nil && !softStopped.Load() {
					readDone <- fmt.Errorf("read pcap packet: %w", err)
					_ = cmd.Process.Kill()
					_ = waitAndAccount()
					return
				}
				break
			}
			packet := domain.Packet{Timestamp: ci.Timestamp, CapturedLength: uint32(ci.CaptureLength), OriginalLength: uint32(ci.Length), LinkType: linkType, SequenceNumber: sequence.Add(1), Data: append([]byte(nil), data...)}
			select {
			case packets <- packet:
			case <-ctx.Done():
				_ = waitAndAccount()
				readDone <- ctx.Err()
				return
			}
		}
		waitErr := waitAndAccount()
		if waitErr != nil && ctx.Err() == nil && !softStopped.Load() {
			readDone <- withDumpcapOutput(fmt.Errorf("dumpcap exited: %w", waitErr), dumpcapLog.String())
			return
		}
		readDone <- nil
	}()
	go batchCapturedPacketsWithStop(ctx, request, packets, readDone, &softStopped, batches, errors)
	return batches, errors, nil
}

func batchCapturedPackets(ctx context.Context, request ports.CaptureRequest, packets <-chan domain.Packet, readDone <-chan error, batches chan<- domain.CapturedBatch, captureErrors chan<- error) {
	batchCapturedPacketsWithStop(ctx, request, packets, readDone, nil, batches, captureErrors)
}

func batchCapturedPacketsWithStop(ctx context.Context, request ports.CaptureRequest, packets <-chan domain.Packet, readDone <-chan error, softStopped *atomic.Bool, batches chan<- domain.CapturedBatch, captureErrors chan<- error) {
	defer close(batches)
	defer close(captureErrors)
	timer := time.NewTimer(request.MaxDelay)
	if !timer.Stop() {
		<-timer.C
	}
	var batch domain.CapturedBatch
	flush := func(reason string) bool {
		if len(batch.Packets) == 0 {
			return true
		}
		batch.FlushReason = reason
		batch.BuildDuration = time.Since(batch.StartedAt)
		select {
		case batches <- batch:
			batch = domain.CapturedBatch{}
			return true
		case <-ctx.Done():
			return false
		}
	}
	for {
		var timerC <-chan time.Time
		if len(batch.Packets) > 0 {
			timerC = timer.C
		}
		select {
		case packet, ok := <-packets:
			if !ok {
				reason := "capture_end"
				if softStopped != nil && softStopped.Load() {
					reason = "stop"
				}
				_ = flush(reason)
				if err := <-readDone; err != nil && !errors.Is(err, context.Canceled) {
					captureErrors <- err
				}
				return
			}
			packetBytes := int(packet.CapturedLength)
			if len(batch.Packets) > 0 && batch.CapturedBytes+packetBytes > request.MaxBytes {
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				if !flush("bytes") {
					return
				}
			}
			if len(batch.Packets) == 0 {
				batch.StartedAt = time.Now()
				timer.Reset(request.MaxDelay)
			}
			batch.Packets = append(batch.Packets, packet)
			batch.CapturedBytes += packetBytes
			if len(batch.Packets) >= request.MaxPackets || batch.CapturedBytes >= request.MaxBytes {
				reason := "packets"
				if batch.CapturedBytes >= request.MaxBytes {
					reason = "bytes"
				}
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				if !flush(reason) {
					return
				}
			}
		case <-timerC:
			if !flush("timeout") {
				return
			}
		case <-ctx.Done():
			return
		}
	}
}

type packetReader interface {
	ReadPacketData() ([]byte, gopacket.CaptureInfo, error)
	LinkType() layers.LinkType
}

var pcapngMagic = []byte{0x0a, 0x0d, 0x0d, 0x0a}

func newPacketReader(input io.Reader) (packetReader, error) {
	buffered := bufio.NewReader(input)
	magic, err := buffered.Peek(len(pcapngMagic))
	if err != nil {
		return nil, err
	}
	if bytes.Equal(magic, pcapngMagic) {
		return pcapgo.NewNgReader(buffered, pcapgo.DefaultNgReaderOptions)
	}
	return pcapgo.NewReader(buffered)
}

func withDumpcapOutput(err error, output string) error {
	if output = strings.TrimSpace(output); output != "" {
		return fmt.Errorf("%w: dumpcap output: %s", err, output)
	}
	return err
}

const maxDumpcapLogBytes = 16 * 1024

type logWriter struct {
	logger *slog.Logger
	mu     sync.Mutex
	output strings.Builder
}

func (w *logWriter) Write(value []byte) (int, error) {
	written := len(value)
	if w.logger != nil {
		w.logger.Debug("dumpcap", "output", string(value))
	}
	w.mu.Lock()
	if remaining := maxDumpcapLogBytes - w.output.Len(); remaining > 0 {
		if len(value) > remaining {
			value = value[:remaining]
		}
		_, _ = w.output.Write(value)
	}
	w.mu.Unlock()
	return written, nil
}

func (w *logWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.output.String()
}
