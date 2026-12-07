package session

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/adapter/memory"
	metricadapter "github.com/quyenhl16/cap-mesh/internal/adapter/metrics"
	appstream "github.com/quyenhl16/cap-mesh/internal/application/stream"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

type recoveryFakeAgents struct {
	mu         sync.Mutex
	nodes      []string
	interfaces map[string]map[string]string
	commands   []ports.AgentCommand
	sendDelay  time.Duration
}

func (a *recoveryFakeAgents) ConnectedNodes() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.nodes...)
}

func (a *recoveryFakeAgents) NodeHasInterface(node, logical string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if m := a.interfaces[node]; m != nil {
		return m[logical] != ""
	}
	return false
}

func (a *recoveryFakeAgents) Send(_ context.Context, _ string, cmd ports.AgentCommand) error {
	if a.sendDelay > 0 {
		time.Sleep(a.sendDelay)
	}
	a.mu.Lock()
	a.commands = append(a.commands, cmd)
	a.mu.Unlock()
	return nil
}

func (a *recoveryFakeAgents) commandCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.commands)
}

type recordingStatusSpy struct {
	mu            sync.Mutex
	startedStatus []string
	desiredStates map[string]string
}

func (r *recordingStatusSpy) Start(s domain.Session) error {
	r.mu.Lock()
	r.startedStatus = append(r.startedStatus, s.RecordingStatus)
	r.mu.Unlock()
	return nil
}

func (r *recordingStatusSpy) RecoverableSessions() ([]domain.Session, error) { return nil, nil }

func (r *recordingStatusSpy) SetSessionDesiredState(id, state string) error {
	r.mu.Lock()
	if r.desiredStates == nil {
		r.desiredStates = make(map[string]string)
	}
	r.desiredStates[id] = state
	r.mu.Unlock()
	return nil
}

type flakyWorkloadResolver struct {
	failsRemaining atomic.Int32
	source         domain.CaptureSource
}

func (f *flakyWorkloadResolver) Resolve(_ context.Context, _ domain.WorkloadTarget, _ string) ([]domain.CaptureSource, error) {
	if f.failsRemaining.Add(-1) >= 0 {
		return nil, errors.New("transient k8s api error")
	}
	return []domain.CaptureSource{f.source}, nil
}

func TestRecoveryContinuousInterfaceFiltersNodesAndSurvivesSourceFailure(t *testing.T) {
	agents := &recoveryFakeAgents{
		nodes: []string{"node-no-iface"},
		interfaces: map[string]map[string]string{
			"node-no-iface": {},
			"node-good":     {"n1n2": "bond2.110"},
		},
	}
	rec := &recordingStatusSpy{}
	svc := NewService(memory.NewSessionRepository(), agents, appstream.NewService(metricadapter.Noop{}), rec, 16)

	persisted := domain.Session{
		ID:            "cont-iface",
		Mode:          domain.SessionModeContinuous,
		Status:        domain.SessionRunning,
		Snaplen:       256,
		CreatedAt:     time.Now().UTC(),
		ReorderWindow: 10 * time.Millisecond,
		Targets: []domain.CaptureTarget{{
			ID:        "if-1",
			Interface: &domain.InterfaceTarget{LogicalInterface: "n1n2"},
		}},
	}
	restored, err := svc.Restore(context.Background(), persisted)
	if err != nil {
		t.Fatalf("Restore failed: %v", err)
	}
	if restored.RecordingStatus != domain.RecordingStatusEnabled {
		t.Fatalf("restored RecordingStatus = %q, want ENABLED", restored.RecordingStatus)
	}
	// Node without n1n2 connects first: must NOT receive StartCapture.
	svc.AgentConnected(context.Background(), "node-no-iface")
	if got := agents.commandCount(); got != 0 {
		t.Fatalf("sent %d commands to node without n1n2, want 0", got)
	}

	// Now connect node-good -> gets exactly 1 StartCapture.
	agents.mu.Lock()
	agents.nodes = append(agents.nodes, "node-good")
	agents.mu.Unlock()
	svc.AgentConnected(context.Background(), "node-good")
	if got := agents.commandCount(); got != 1 {
		t.Fatalf("commands = %d, want 1", got)
	}
	cmd := agents.commands[0]
	if cmd.Source.NodeName != "node-good" {
		t.Fatalf("started on %q, want node-good", cmd.Source.NodeName)
	}

	// Simulate FAILED status dropping runtimeSourceCount to 0 on a CONTINUOUS session:
	// session must stay RUNNING and NOT persist desired_state=STOPPED.
	svc.CaptureStatus(context.Background(), ports.CaptureStatusEvent{
		Node:              "node-good",
		SessionID:         persisted.ID,
		SourceID:          cmd.SourceID,
		State:             "FAILED",
		Error:             "transient link down",
		CaptureGeneration: cmd.CaptureGeneration,
	})
	afterFail, err := svc.Get(context.Background(), persisted.ID)
	if err != nil {
		t.Fatal(err)
	}
	if afterFail.Status != domain.SessionRunning {
		t.Fatalf("continuous session status = %q after transient source failure, want RUNNING", afterFail.Status)
	}
	if rec.desiredStates[persisted.ID] == "STOPPED" {
		t.Fatal("continuous session desired state must not flip to STOPPED on source failure")
	}

	// Reconnect resumes cleanly and clears the waiting message.
	svc.AgentConnected(context.Background(), "node-good")
	if got := agents.commandCount(); got != 2 {
		t.Fatalf("commands after reconnect = %d, want 2", got)
	}
	resumed, err := svc.Get(context.Background(), persisted.ID)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Message != "" {
		t.Fatalf("resumed message = %q, want empty", resumed.Message)
	}
}

func TestRecoveryReconcileSerializedAcrossConcurrentAgentConnects(t *testing.T) {
	agents := &recoveryFakeAgents{
		nodes: []string{"node-1", "node-2"},
		interfaces: map[string]map[string]string{
			"node-1": {"n1n2": "eth0"},
			"node-2": {"n1n2": "eth0"},
		},
		sendDelay: 15 * time.Millisecond,
	}
	svc := NewService(memory.NewSessionRepository(), agents, appstream.NewService(metricadapter.Noop{}), &recordingStatusSpy{}, 16)
	persisted := domain.Session{
		ID:            "cont-race",
		Mode:          domain.SessionModeContinuous,
		Status:        domain.SessionRunning,
		Snaplen:       256,
		CreatedAt:     time.Now().UTC(),
		ReorderWindow: 10 * time.Millisecond,
		Targets: []domain.CaptureTarget{{
			ID:        "if-1",
			Interface: &domain.InterfaceTarget{LogicalInterface: "n1n2"},
		}},
	}
	// Restore before nodes connect.
	agents.mu.Lock()
	saved := agents.nodes
	agents.nodes = nil
	agents.mu.Unlock()
	if _, err := svc.Restore(context.Background(), persisted); err != nil {
		t.Fatal(err)
	}
	agents.mu.Lock()
	agents.nodes = saved
	agents.mu.Unlock()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			svc.AgentConnected(context.Background(), saved[idx%len(saved)])
		}(i)
	}
	wg.Wait()
	if got := agents.commandCount(); got != 2 {
		t.Fatalf("expected exactly 2 StartCapture commands across 8 concurrent connects, got %d", got)
	}
}

func TestRecoveryWorkloadFollowFalseRetriesAfterTransientResolveError(t *testing.T) {
	agents := &recoveryFakeAgents{nodes: []string{"node-1"}}
	resolver := &flakyWorkloadResolver{
		source: domain.CaptureSource{
			ID:         "pod:w1:uid-1",
			TargetID:   "w1",
			TargetType: "workload",
			NodeName:   "node-1",
			Namespace:  "default",
			PodName:    "app-0",
			PodUID:     "uid-1",
			PodIP:      "10.0.0.5",
		},
	}
	resolver.failsRemaining.Store(2)

	svc := NewService(memory.NewSessionRepository(), agents, appstream.NewService(metricadapter.Noop{}), &recordingStatusSpy{}, 16)
	svc.SetWorkloadResolver(resolver, 20*time.Millisecond)

	persisted := domain.Session{
		ID:            "cont-wl-nofollow",
		Mode:          domain.SessionModeContinuous,
		Status:        domain.SessionRunning,
		Snaplen:       256,
		CreatedAt:     time.Now().UTC(),
		ReorderWindow: 10 * time.Millisecond,
		Targets: []domain.CaptureTarget{{
			ID:       "w1",
			Workload: &domain.WorkloadTarget{Namespace: "default", Kind: "deployment", Name: "app", Direction: "both", Follow: false, MaxPods: 10},
		}},
	}
	if _, err := svc.Restore(context.Background(), persisted); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = svc.Stop(context.Background(), persisted.ID) }()

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if agents.commandCount() == 1 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("follow=false workload did not retry recovery after transient resolve errors (commands=%d)", agents.commandCount())
}

func TestCreatePassesRecordingStatusEnabledToRecorder(t *testing.T) {
	agents := &recoveryFakeAgents{
		nodes:      []string{"node-1"},
		interfaces: map[string]map[string]string{"node-1": {"A": "eth0"}},
	}
	rec := &recordingStatusSpy{}
	svc := NewService(memory.NewSessionRepository(), agents, appstream.NewService(metricadapter.Noop{}), rec, 16)
	sess, err := svc.Create(context.Background(), CreateInput{
		Nodes:            []string{"node-1"},
		LogicalInterface: "A",
		Snaplen:          256,
		TTL:              time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if sess.RecordingStatus != domain.RecordingStatusEnabled {
		t.Fatalf("RecordingStatus = %q, want ENABLED", sess.RecordingStatus)
	}
	if len(rec.startedStatus) != 1 || rec.startedStatus[0] != domain.RecordingStatusEnabled {
		t.Fatalf("recorder.Start received RecordingStatus = %#v, want [ENABLED]", rec.startedStatus)
	}
}
