package ports

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/core/domain"
)

var (
	ErrNotFound               = errors.New("not found")
	ErrAlreadyExists          = errors.New("already exists")
	ErrUnavailable            = errors.New("unavailable")
	ErrQueueFull              = errors.New("queue full")
	ErrBatchDropped           = errors.New("batch dropped")
	ErrControlStatusQueueFull = errors.New("control status queue full")
	ErrAgentCaptureLimit      = errors.New("agent_capture_limit")
	ErrDataUnavailable        = errors.New("data_unavailable")
)

type RecordingCapacityExceededError struct {
	Capacity domain.RecordingCapacity
}

func (e *RecordingCapacityExceededError) Error() string {
	return "normal recording storage limit reached"
}

// RecordingAdmissionError reports that server-side recording could not be
// admitted due to memory budget, max active recorders, or runtime filesystem /
// spool capacity guard (Phase 5A P5-01). Callers can degrade normal sessions to
// live-only unless RequireRecording was explicitly requested.
type RecordingAdmissionError struct {
	Reason string
	Detail string
}

func (e *RecordingAdmissionError) Error() string {
	if e.Detail != "" {
		return "recording admission rejected (" + e.Reason + "): " + e.Detail
	}
	return "recording admission rejected (" + e.Reason + ")"
}

type SessionRepository interface {
	Create(context.Context, domain.Session) error
	Get(context.Context, string) (domain.Session, error)
	Update(context.Context, domain.Session) error
	List(context.Context) ([]domain.Session, error)
}

type DataAttachGrant struct {
	Ticket          string
	AudienceBootID  string
	AttachmentID    string
	DataGeneration  uint64
	ExpiresUnixNano int64
	DataEndpoint    string
}

type AgentCommand struct {
	Kind              string
	SessionID         string
	SourceID          string
	LogicalInterface  string
	Filter            string
	Snaplen           uint32
	Source            domain.CaptureSource
	CommandID         string
	CaptureGeneration uint64
	DataGrant         *DataAttachGrant
}

// SourceBarrierEvent reports arrival of a trailing SourceBarrier on ConnectData (Phase 4B).
type SourceBarrierEvent struct {
	Node              string
	SessionID         string
	SourceID          string
	CommandID         string
	CaptureGeneration uint64
	DataGeneration    uint64
	DroppedPackets    uint64
}

// StoppedSourceRef identifies one (source_id, capture_generation) actually stopped
// when handling a session-level StopCapture (source_id == "").
type StoppedSourceRef struct {
	SourceID          string
	CaptureGeneration uint64
}

// CaptureStatusEvent carries full Phase 4 lifecycle and drain status emitted by an agent.
type CaptureStatusEvent struct {
	Node               string
	SessionID          string
	SourceID           string
	State              string
	Error              string
	CommandID          string
	CaptureGeneration  uint64
	DataDrained        bool
	DroppedPackets     uint64
	DataBarrierAborted bool
	StoppedSources     []StoppedSourceRef
}

type AgentCommander interface {
	ConnectedNodes() []string
	Send(context.Context, string, AgentCommand) error
}

// AgentMetadataProvider is optionally implemented by AgentCommander to expose
// negotiated features, stream modes, schedulable nodes, and agent-wide capture limits.
type AgentMetadataProvider interface {
	NodeHasFeature(node, feature string) bool
	NodeStreamMode(node string) string
	CaptureReadyNodes() []string
	NodeMaxActiveCaptures(node string) uint32
	SetNodeActiveCaptures(node string, active uint32)
}

// AgentInterfaceProvider is optionally implemented by AgentCommander to query
// whether a connected agent advertised a given logical interface alias.
type AgentInterfaceProvider interface {
	NodeHasInterface(node, logicalInterface string) bool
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
	// ReleaseBytes optionally decrements the subscriber's byte-bounded queue
	// counter when the consumer pops a batch (Phase 5A P5-04).
	ReleaseBytes func(int64)
	// QueuedBytes optionally reports current retained backing bytes queued for
	// this subscriber.
	QueuedBytes func() int64
}

// ByteBoundedPacketPublisher is optionally implemented by PacketPublisher to
// cap loss-aware subscriber queues by both entry count and retained backing
// bytes without breaking existing PacketPublisher mocks.
type ByteBoundedPacketPublisher interface {
	SubscribeLossAwareBytes(ctx context.Context, sessionID string, queueSize int, maxBytes int64) (PacketSubscription, error)
}

type CaptureRecorder interface {
	Start(domain.Session) error
}

// RecordingIntegrityMarker is optionally implemented by CaptureRecorder to mark
// incomplete recordings (PARTIAL) and drain verification metadata BEFORE
// PacketPublisher.CloseSession finalizes the recording.
type RecordingIntegrityMarker interface {
	MarkIncomplete(sessionID string, reason string)
	SetDrainVerified(sessionID string, verified bool, note string)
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
	// StopReading, when non-nil and closed, requests a graceful engine flush of
	// buffered packets up to stopTs before closing the batches channel while ctx
	// remains active for the bounded flush window.
	StopReading <-chan struct{}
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

// AgentLifecycleReporter is optionally implemented by AgentReporter (and delegated
// by metrics wrappers) to support Phase 4A dual-semaphore drain markers,
// generation-scoped cumulative drop accounting, and coalesced status reporting.
type AgentLifecycleReporter interface {
	AcquireMarkerSlot() bool
	ReleaseMarkerSlot()
	WatchSourceGeneration(sessionID, sourceID string, captureGen uint64) (uint64, <-chan error, func())
	SendStatusEvent(ctx context.Context, event CaptureStatusEvent) error
	EnqueueDrainMarker(event CaptureStatusEvent) bool
	SourceDroppedPackets(sessionID, sourceID string, captureGen uint64) uint64
	ClearSourceState(sessionID, sourceID string, captureGen uint64)
	StreamMode() string
	IsDataDown() bool
	IsControlOnlyDegraded() bool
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
