package benchmark

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const maxRunPackets = 10_000_000

type Registration struct {
	RunID    uint32 `json:"runId"`
	WarmupID uint32 `json:"warmupId"`
	Expected uint64 `json:"expected"`
}

type ReceiverSnapshot struct {
	SchemaVersion int    `json:"schemaVersion"`
	InstanceID    string `json:"instanceId"`
	Registration
	Frozen        bool                `json:"frozen"`
	FrozenAt      time.Time           `json:"frozenAt,omitempty"`
	Seen          []uint64            `json:"seen"`
	Received      uint64              `json:"received"`
	Duplicates    uint64              `json:"duplicates"`
	OutOfRange    uint64              `json:"outOfRange"`
	WarmupPackets uint64              `json:"warmupPackets"`
	Diagnostics   ReceiverDiagnostics `json:"diagnostics"`
	Telemetry     *ReceiverTelemetry  `json:"telemetry,omitempty"`
}

// These diagnostics cover this receiver instance, including unrelated traffic.
type ReceiverDiagnostics struct {
	Scope       string `json:"scope"`
	Malformed   uint64 `json:"malformed"`
	UnknownRun  uint64 `json:"unknownRun"`
	AfterFreeze uint64 `json:"afterFreeze"`
}

type receiverRun struct {
	registration Registration
	analyzer     *Analyzer
	expires      time.Time
	snapshot     *ReceiverSnapshot
	telemetry    *ReceiverTelemetry
}

type receiverStore struct {
	mu                       sync.Mutex
	instance                 string
	runs                     map[uint32]*receiverRun
	budget, used             uint64
	maxRuns                  int
	ttl                      time.Duration
	malformed, unknown, late uint64
	sample                   func() SocketCounters
	settings                 ReceiverTelemetry
}

func newReceiverStore(budget uint64, maxRuns int, ttl time.Duration) (*receiverStore, error) {
	if budget < 16 || maxRuns < 1 || ttl <= 0 {
		return nil, fmt.Errorf("receiver budget, max runs and TTL must be positive")
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, err
	}
	return &receiverStore{instance: hex.EncodeToString(id[:]), runs: make(map[uint32]*receiverRun), budget: budget, maxRuns: maxRuns, ttl: ttl}, nil
}

// Call with mu held. Budget includes live sets and immutable snapshots.
func (s *receiverStore) expire(now time.Time) {
	for id, run := range s.runs {
		if !now.Before(run.expires) {
			s.used -= ((run.registration.Expected + 63) / 64) * 16
			delete(s.runs, id)
		}
	}
}

func (s *receiverStore) register(r Registration) (ReceiverSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire(time.Now())
	if r.Expected < 1 || r.Expected > maxRunPackets || r.WarmupID != r.RunID^0xffffffff {
		return ReceiverSnapshot{}, fmt.Errorf("expected must be 1..%d and warmupId must equal runId XOR 0xffffffff", maxRunPackets)
	}
	if previous := s.runs[r.RunID]; previous != nil {
		if previous.registration != r {
			return ReceiverSnapshot{}, fmt.Errorf("run already registered with different parameters")
		}
		return s.acknowledgment(r, previous.snapshot != nil), nil
	}
	for _, active := range s.runs {
		if active.registration.WarmupID == r.RunID || active.registration.RunID == r.WarmupID {
			return ReceiverSnapshot{}, fmt.Errorf("run ID conflicts with an existing warm-up ID")
		}
	}
	bytes := ((r.Expected + 63) / 64) * 16
	if len(s.runs) >= s.maxRuns || bytes > s.budget-s.used {
		return ReceiverSnapshot{}, fmt.Errorf("receiver run or memory budget exhausted")
	}
	s.runs[r.RunID] = &receiverRun{registration: r, analyzer: NewSequenceAnalyzer(r.RunID, r.Expected), expires: time.Now().Add(s.ttl)}
	s.used += bytes
	return s.acknowledgment(r, false), nil
}

func (s *receiverStore) acknowledgment(r Registration, frozen bool) ReceiverSnapshot {
	ack := ReceiverSnapshot{SchemaVersion: 1, InstanceID: s.instance, Registration: r, Frozen: frozen}
	if s.sample != nil {
		settings := s.settings
		ack.Telemetry = &settings
	}
	return ack
}

func (s *receiverStore) start(id uint32, instance string) (ReceiverSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire(time.Now())
	if instance != s.instance {
		return ReceiverSnapshot{}, fmt.Errorf("receiver instance changed")
	}
	run := s.runs[id]
	if run == nil || run.snapshot != nil {
		return ReceiverSnapshot{}, fmt.Errorf("run missing, expired or frozen")
	}
	if s.sample == nil {
		return ReceiverSnapshot{}, fmt.Errorf("socket telemetry unavailable")
	}
	if run.telemetry == nil {
		telemetry := s.settings
		before := s.sample()
		telemetry.Before = &before
		run.telemetry = &telemetry
	}
	ack := s.acknowledgment(run.registration, false)
	// The returned copy stays immutable when freeze later adds the after sample.
	telemetry := *run.telemetry
	ack.Telemetry = &telemetry
	return ack, nil
}

func (s *receiverStore) observe(packet []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(packet) < HeaderSize || string(packet[:4]) != string(packetMagic) {
		s.malformed++
		return
	}
	id, _, _, valid := decodeAnyHeader(packet)
	if !valid {
		s.malformed++
		return
	}
	run := s.runs[id]
	if run == nil {
		run = s.runs[id^0xffffffff]
	}
	if run == nil {
		s.unknown++
		return
	}
	if run.snapshot != nil {
		s.late++
		return
	}
	run.analyzer.Observe(packet, time.Time{})
}

func (s *receiverStore) freeze(id uint32, instance string) (ReceiverSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire(time.Now())
	if instance != s.instance {
		return ReceiverSnapshot{}, fmt.Errorf("receiver instance changed")
	}
	run := s.runs[id]
	if run == nil {
		return ReceiverSnapshot{}, fmt.Errorf("run missing or expired")
	}
	if run.snapshot == nil {
		a := run.analyzer
		run.snapshot = &ReceiverSnapshot{SchemaVersion: 1, InstanceID: s.instance, Registration: run.registration, Frozen: true,
			FrozenAt: time.Now(), Seen: append([]uint64(nil), a.seen...), Received: a.received, Duplicates: a.duplicates, OutOfRange: a.outOfRange, WarmupPackets: a.warmup}
		run.snapshot.Diagnostics = ReceiverDiagnostics{Scope: "receiver-instance-cumulative", Malformed: s.malformed, UnknownRun: s.unknown, AfterFreeze: s.late}
		if s.sample != nil {
			telemetry := s.settings
			if run.telemetry != nil {
				telemetry = *run.telemetry
			}
			after := s.sample()
			telemetry.After = &after
			telemetry.calculateDeltas()
			run.snapshot.Telemetry = &telemetry
		}
	}
	return *run.snapshot, nil
}

func (s *receiverStore) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /runs", func(w http.ResponseWriter, r *http.Request) {
		var registration Registration
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&registration); err != nil {
			http.Error(w, "invalid registration", 400)
			return
		}
		if err := decoder.Decode(new(any)); err != io.EOF {
			http.Error(w, "expected a single registration", 400)
			return
		}
		value, err := s.register(registration)
		if err != nil {
			http.Error(w, err.Error(), 409)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(value)
	})
	mux.HandleFunc("POST /runs/{id}/snapshot", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseUint(r.PathValue("id"), 10, 32)
		if err != nil {
			http.Error(w, "invalid run ID", 400)
			return
		}
		value, err := s.freeze(uint32(id), r.URL.Query().Get("instance"))
		if err != nil {
			http.Error(w, err.Error(), 409)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(value)
	})
	mux.HandleFunc("POST /runs/{id}/start", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseUint(r.PathValue("id"), 10, 32)
		if err != nil {
			http.Error(w, "invalid run ID", 400)
			return
		}
		value, err := s.start(uint32(id), r.URL.Query().Get("instance"))
		if err != nil {
			http.Error(w, err.Error(), 409)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(value)
	})
	return mux
}

func receiverRequest(ctx context.Context, base, path string, input, output any) error {
	var body io.Reader
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = strings.NewReader(string(data))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(base, "/")+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	client := http.Client{Timeout: 5 * time.Second}
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		message, _ := io.ReadAll(io.LimitReader(response.Body, 1024))
		return fmt.Errorf("receiver HTTP %d: %s", response.StatusCode, strings.TrimSpace(string(message)))
	}
	return json.NewDecoder(io.LimitReader(response.Body, 8<<20)).Decode(output)
}
