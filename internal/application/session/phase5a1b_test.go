package session

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/adapter/memory"
	metricadapter "github.com/quyenhl16/cap-mesh/internal/adapter/metrics"
	appstream "github.com/quyenhl16/cap-mesh/internal/application/stream"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

type admissionFakeRecorder struct {
	capacityErr     error
	startErr        error
	started         bool
	checkedCap      bool
	desiredStateErr error
	desiredStates   map[string]string
}

func (r *admissionFakeRecorder) RecoverableSessions() ([]domain.Session, error) {
	return nil, nil
}

func (r *admissionFakeRecorder) SetSessionDesiredState(id, state string) error {
	if r.desiredStateErr != nil {
		return r.desiredStateErr
	}
	if r.desiredStates == nil {
		r.desiredStates = make(map[string]string)
	}
	r.desiredStates[id] = state
	return nil
}

func (r *admissionFakeRecorder) Start(domain.Session) error {
	r.started = true
	return r.startErr
}

func (r *admissionFakeRecorder) ListSessionRecordings(context.Context) (domain.SessionRecordingCatalog, error) {
	return domain.SessionRecordingCatalog{}, nil
}

func (r *admissionFakeRecorder) CleanSessionRecordings(context.Context, bool) (domain.RecordingCleanupResult, error) {
	return domain.RecordingCleanupResult{}, nil
}

func (r *admissionFakeRecorder) CheckNormalRecordingCapacity(context.Context) error {
	r.checkedCap = true
	return r.capacityErr
}

type admissionFakeAgents struct {
	nodes    []string
	commands []ports.AgentCommand
}

func (a *admissionFakeAgents) ConnectedNodes() []string { return a.nodes }
func (a *admissionFakeAgents) Send(_ context.Context, _ string, cmd ports.AgentCommand) error {
	a.commands = append(a.commands, cmd)
	return nil
}

func TestPhase5A_CreateSessionRecordingAdmissionContracts(t *testing.T) {
	newSvc := func(rec ports.CaptureRecorder) (*Service, *admissionFakeAgents) {
		agents := &admissionFakeAgents{nodes: []string{"node-1"}}
		packets := appstream.NewService(metricadapter.Noop{})
		return NewService(memory.NewSessionRepository(), agents, packets, rec, 16), agents
	}
	baseInput := func() CreateInput {
		return CreateInput{
			Nodes:            []string{"node-1"},
			LogicalInterface: "A",
			Snaplen:          256,
			TTL:              time.Minute,
		}
	}

	t.Run("degrades_to_live_only_on_admission_error", func(t *testing.T) {
		rec := &admissionFakeRecorder{startErr: &ports.RecordingAdmissionError{Reason: "memory_budget", Detail: "full"}}
		svc, agents := newSvc(rec)
		sess, err := svc.Create(context.Background(), baseInput())
		if err != nil {
			t.Fatalf("expected live-only degraded session, got error: %v", err)
		}
		if sess.RecordingStatus != domain.RecordingStatusDisabledCapacity || sess.RecordingWarning == "" {
			t.Fatalf("unexpected recording status/warning: %q / %q", sess.RecordingStatus, sess.RecordingWarning)
		}
		if len(agents.commands) != 1 {
			t.Fatalf("expected agent StartCapture to run for live capture, got %d cmds", len(agents.commands))
		}
	})

	t.Run("fails_closed_when_require_recording_true", func(t *testing.T) {
		rec := &admissionFakeRecorder{startErr: &ports.RecordingAdmissionError{Reason: "free_bytes", Detail: "low"}}
		svc, agents := newSvc(rec)
		in := baseInput()
		in.RequireRecording = true
		_, err := svc.Create(context.Background(), in)
		var admErr *ports.RecordingAdmissionError
		if !errors.As(err, &admErr) || admErr.Reason != "free_bytes" {
			t.Fatalf("err = %v, want RecordingAdmissionError(free_bytes)", err)
		}
		if len(agents.commands) != 0 {
			t.Fatalf("expected zero agent commands on fail-closed, got %d", len(agents.commands))
		}
	})

	t.Run("disable_recording_skips_quota_and_recorder", func(t *testing.T) {
		rec := &admissionFakeRecorder{
			capacityErr: &ports.RecordingCapacityExceededError{},
			startErr:    errors.New("should not start"),
		}
		svc, agents := newSvc(rec)
		in := baseInput()
		in.DisableRecording = true
		sess, err := svc.Create(context.Background(), in)
		if err != nil {
			t.Fatalf("disable_recording failed: %v", err)
		}
		if rec.checkedCap || rec.started {
			t.Fatalf("expected quota check and recorder start skipped: checked=%v started=%v", rec.checkedCap, rec.started)
		}
		if sess.RecordingStatus != domain.RecordingStatusDisabledByRequest {
			t.Fatalf("RecordingStatus = %q, want DISABLED_BY_REQUEST", sess.RecordingStatus)
		}
		if len(agents.commands) != 1 {
			t.Fatalf("expected 1 agent command, got %d", len(agents.commands))
		}
	})

	t.Run("rejects_mutually_exclusive_flags_and_continuous_disable", func(t *testing.T) {
		svc, _ := newSvc(&admissionFakeRecorder{})
		in := baseInput()
		in.DisableRecording = true
		in.RequireRecording = true
		if _, err := svc.Create(context.Background(), in); err == nil {
			t.Fatal("expected error for mutually exclusive flags")
		}
		in2 := baseInput()
		in2.Continuous = true
		in2.DisableRecording = true
		if _, err := svc.Create(context.Background(), in2); err == nil {
			t.Fatal("expected error for continuous + disable_recording")
		}
	})

	t.Run("continuous_fails_closed_on_admission_error", func(t *testing.T) {
		rec := &admissionFakeRecorder{startErr: &ports.RecordingAdmissionError{Reason: "memory_budget", Detail: "full"}}
		svc, agents := newSvc(rec)
		in := baseInput()
		in.Continuous = true
		in.TTL = 0
		if _, err := svc.Create(context.Background(), in); err == nil {
			t.Fatal("continuous capture must not silently degrade to live-only")
		}
		if len(agents.commands) != 0 {
			t.Fatalf("expected 0 agent commands, got %d", len(agents.commands))
		}
	})

	t.Run("enabled_sets_recording_status_enabled", func(t *testing.T) {
		rec := &admissionFakeRecorder{}
		svc, _ := newSvc(rec)
		sess, err := svc.Create(context.Background(), baseInput())
		if err != nil {
			t.Fatal(err)
		}
		if sess.RecordingStatus != domain.RecordingStatusEnabled {
			t.Fatalf("RecordingStatus = %q, want ENABLED", sess.RecordingStatus)
		}
	})
}

func TestPhase5A_StopLiveOnlySessionsWithoutRecoveryMetadata(t *testing.T) {
	newSvc := func(rec ports.CaptureRecorder) *Service {
		agents := &admissionFakeAgents{nodes: []string{"node-1"}}
		packets := appstream.NewService(metricadapter.Noop{})
		return NewService(memory.NewSessionRepository(), agents, packets, rec, 16)
	}
	baseInput := func() CreateInput {
		return CreateInput{
			Nodes:            []string{"node-1"},
			LogicalInterface: "A",
			Snaplen:          256,
			TTL:              time.Minute,
		}
	}

	t.Run("stop_succeeds_for_disabled_by_request", func(t *testing.T) {
		rec := &admissionFakeRecorder{desiredStateErr: ports.ErrNotFound}
		svc := newSvc(rec)
		in := baseInput()
		in.DisableRecording = true
		sess, err := svc.Create(context.Background(), in)
		if err != nil {
			t.Fatalf("Create failed: %v", err)
		}
		stopped, err := svc.Stop(context.Background(), sess.ID)
		if err != nil {
			t.Fatalf("Stop failed for DISABLED_BY_REQUEST session: %v", err)
		}
		if stopped.Status != domain.SessionStopped {
			t.Fatalf("Status = %q, want STOPPED", stopped.Status)
		}
	})

	t.Run("stop_succeeds_for_disabled_capacity", func(t *testing.T) {
		rec := &admissionFakeRecorder{
			startErr:        &ports.RecordingAdmissionError{Reason: "memory_budget", Detail: "full"},
			desiredStateErr: ports.ErrNotFound,
		}
		svc := newSvc(rec)
		sess, err := svc.Create(context.Background(), baseInput())
		if err != nil {
			t.Fatalf("Create failed: %v", err)
		}
		stopped, err := svc.Stop(context.Background(), sess.ID)
		if err != nil {
			t.Fatalf("Stop failed for DISABLED_CAPACITY session: %v", err)
		}
		if stopped.Status != domain.SessionStopped {
			t.Fatalf("Status = %q, want STOPPED", stopped.Status)
		}
	})

	t.Run("stop_propagates_recovery_error_for_enabled_session", func(t *testing.T) {
		wantErr := errors.New("disk io error")
		rec := &admissionFakeRecorder{desiredStateErr: wantErr}
		svc := newSvc(rec)
		sess, err := svc.Create(context.Background(), baseInput())
		if err != nil {
			t.Fatalf("Create failed: %v", err)
		}
		if _, err := svc.Stop(context.Background(), sess.ID); !errors.Is(err, wantErr) {
			t.Fatalf("Stop err = %v, want %v", err, wantErr)
		}
	})
}
