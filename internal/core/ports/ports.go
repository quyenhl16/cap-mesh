package ports

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/core/domain"
)

var (
	ErrNotFound      = errors.New("not found")
	ErrAlreadyExists = errors.New("already exists")
	ErrUnavailable   = errors.New("unavailable")
	ErrQueueFull     = errors.New("queue full")
)

type RecordingCapacityExceededError struct {
	Capacity domain.RecordingCapacity
}

func (e *RecordingCapacityExceededError) Error() string {
	return "normal recording storage limit reached"
}

type SessionRepository interface {
	Create(context.Context, domain.Session) error
	Get(context.Context, string) (domain.Session, error)
	Update(context.Context, domain.Session) error
	List(context.Context) ([]domain.Session, error)
}

type AgentCommand struct {
	Kind             string
	SessionID        string
	SourceID         string
	LogicalInterface string
	Filter           string
	Snaplen          uint32
	Source           domain.CaptureSource
}

type AgentCommander interface {
	ConnectedNodes() []string
	Send(context.Context, string, AgentCommand) error
}

type PacketPublisher interface {
	OpenSession(string, time.Duration, int) error
	Publish(domain.PacketBatch)
	Subscribe(context.Context, string) (<-chan domain.PacketBatch, error)
	SubscribeLossAware(context.Context, string, int) (PacketSubscription, error)
	CloseSession(string)
}

type PacketSubscription struct {
	Batches <-chan domain.PacketBatch
	Dropped <-chan struct{}
}

type CaptureRecorder interface {
	Start(domain.Session) error
}

// CaptureRecoveryStore persists the desired state separately from the runtime
// recording status. A server shutdown may interrupt a recorder, but it must not
// turn a user-requested RUNNING session into a stopped session.
type CaptureRecoveryStore interface {
	RecoverableSessions() ([]domain.Session, error)
	SetSessionDesiredState(string, string) error
}

type SessionRecordingCatalog interface {
	ListSessionRecordings(context.Context) (domain.SessionRecordingCatalog, error)
	CleanSessionRecordings(context.Context, bool) (domain.RecordingCleanupResult, error)
	CheckNormalRecordingCapacity(context.Context) error
}

type RecordingUsageProvider interface {
	Usage(string) (domain.RecordingUsage, bool)
}

type WorkloadResolver interface {
	Resolve(context.Context, domain.WorkloadTarget, string) ([]domain.CaptureSource, error)
}

type WorkloadLogSource interface {
	ResolvePods(context.Context, domain.WorkloadLogTarget) ([]domain.WorkloadPod, error)
	StreamLogs(context.Context, domain.PodLogRequest) (io.ReadCloser, error)
}

type WorkloadLogRecorder interface {
	Write(domain.LogRecord) error
	Close(string, string) error
	Usage() domain.LogRecordingUsage
}

type WorkloadLogRecorderFactory interface {
	Start(domain.LogCaptureRun) (WorkloadLogRecorder, error)
}

type WorkloadLogRecoveryStore interface {
	RecoverableRuns() ([]domain.LogCaptureRun, error)
	SetRunDesiredState(string, string) error
}

type PodInterfaceResolver interface {
	Resolve(context.Context, string) (string, error)
}

type Metrics interface {
	PacketsReceived(int)
	PacketsEmitted(int)
	BatchReceived(int, int)
	SequenceGap(uint64)
	LatePacket()
	SubscriberDrop(int)
	AddReorderBuffer(int)
	ObserveReorderWait(uint64, time.Duration)
	SubscriberAdded()
	SubscriberRemoved()
	ObserveFanout(time.Duration, int)
	ObserveSubscriberQueue(float64)
	ObserveRebatch(int, int, time.Duration, string)
}

type AgentPipelineMetrics interface {
	ObserveBatch(int, int, time.Duration, string)
}

type CaptureRequest struct {
	InterfaceName string
	Filter        string
	Snaplen       uint32
	MaxPackets    int
	MaxBytes      int
	MaxDelay      time.Duration
}

type CaptureEngine interface {
	Capture(context.Context, CaptureRequest) (<-chan domain.CapturedBatch, <-chan error, error)
}

// CaptureEngineMetrics receives low-cardinality capture backend telemetry.
// Packet payloads and session identifiers deliberately do not cross this port.
type CaptureEngineMetrics interface {
	CaptureEngineSelected(string)
	CaptureEngineFallback(string)
	AFPacketRingOpened(int)
	AFPacketRingClosed(int)
	ObserveAFPacketStats(uint64, uint64, uint64, uint64)
}

type AgentReporter interface {
	SendBatch(context.Context, domain.PacketBatch) error
	SendStatus(context.Context, string, string, string, string) error
}

// SourceErrorObserver is optionally implemented by an AgentReporter to isolate
// per-source encoding and limit errors without closing the node connection.
type SourceErrorObserver interface {
	WatchSourceErrors(sessionID, sourceID string) (uint64, <-chan error, func())
	ValidateSourceLimits(maxPackets, maxBytes int, source domain.CaptureSource) error
}

type CaptureProgress struct {
	SessionID       string
	SourceID        string
	NodeName        string
	InterfaceName   string
	PacketsTotal    uint64
	BytesTotal      uint64
	PacketsInterval uint64
	BytesInterval   uint64
	StartedAt       time.Time
	ObservedAt      time.Time
	Interval        time.Duration
	Final           bool
}

type CaptureProgressReporter interface {
	ReportCaptureProgress(CaptureProgress)
}
