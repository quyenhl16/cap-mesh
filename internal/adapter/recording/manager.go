package recording

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/adapter/pcapng"
	"github.com/quyenhl16/cap-mesh/internal/adapter/storageio"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

const (
	defaultFlushMaxPackets = 4096
)

var errMaxSegmentsReached = errors.New("max_segments_reached")

type Config struct {
	Directory       string
	SegmentSize     int64
	MaxSessionSize  int64
	MaxNormalTotal  int64
	QueueSize       int
	WriteBufferSize int
	FlushMaxPackets int
	FlushInterval   time.Duration
	SyncInterval    time.Duration
	// DropPageCache invokes posix_fadvise(FADV_DONTNEED) on Linux right after
	// fsync succeeds during segment finalize (candidate for cgroup v1 in 5A-2).
	DropPageCache bool
	// Admission and metadata bounds (0 disables the respective cap).
	MaxActiveSessions int
	MaxMemoryBytes    int64
	QueueMaxBytes     int64
	MaxSegments       int
	// Best-effort filesystem and root spool capacity guard (0 disables).
	MinFreeBytes       int64
	MinFreeInodes      uint64
	MaxSpoolSize       int64
	GuardInterval      time.Duration
	AccountingInterval time.Duration
	// LockRoot acquires an exclusive spool lock (<Directory>/.capmesh-spool.lock)
	// for the lifetime of the Manager (released in Shutdown). When the server
	// acquires a shared process lock across recording and logrecording, leave
	// LockRoot false on individual adapters.
	LockRoot bool
	// FileOps optionally injects filesystem durability hooks for fault testing.
	FileOps *storageio.FileOps
	// Now optionally overrides wall/monotonic clock for deterministic tests.
	Now func() time.Time
}

type Manager struct {
	config        Config
	ops           *storageio.FileOps
	spoolLock     *storageio.SpoolLock
	guard         *spoolGuard
	guardCancel   context.CancelFunc
	guardWG       sync.WaitGroup
	packets       ports.PacketPublisher
	logger        *slog.Logger
	metrics       *Metrics
	mu            sync.Mutex
	storageMu     sync.Mutex
	active        map[string]*sessionRecorder
	admittedBytes int64
	completed     map[string]domain.RecordingUsage
	recovery      map[string]string
	onComplete    func(string, string, string)
	closing       bool
	wg            sync.WaitGroup
}

const (
	desiredRunning             = "RUNNING"
	desiredStopped             = "STOPPED"
	recoveryFile               = "capture-recovery.json"
	segmentStateFinalizedLocal = "FINALIZED_LOCAL"
	quarantineDirName          = "quarantine"
	deleteIntentFile           = ".delete-intent.json"
	cleanupIntentFile          = ".cleanup-intent.json"
)

type recoveryMetadata struct {
	SchemaVersion int            `json:"schema_version"`
	DesiredState  string         `json:"desired_state"`
	Generation    uint64         `json:"generation"`
	Session       domain.Session `json:"session"`
}

type metadata struct {
	SchemaVersion    int                    `json:"schema_version"`
	SessionID        string                 `json:"session_id"`
	Status           string                 `json:"status"`
	Nodes            []string               `json:"nodes"`
	InterfaceAlias   string                 `json:"interface_alias"`
	Targets          []domain.CaptureTarget `json:"targets,omitempty"`
	Filter           string                 `json:"filter,omitempty"`
	Snaplen          uint32                 `json:"snaplen"`
	StartedAt        time.Time              `json:"started_at"`
	FinishedAt       *time.Time             `json:"finished_at,omitempty"`
	SegmentSizeLimit int64                  `json:"segment_size_limit"`
	SessionSizeLimit int64                  `json:"session_size_limit"`
	TotalFileSize    int64                  `json:"total_file_size"`
	PacketCount      uint64                 `json:"packet_count"`
	CapturedBytes    uint64                 `json:"captured_bytes"`
	Truncated        bool                   `json:"truncated"`
	DrainVerified    bool                   `json:"drain_verified"`
	DrainNote        string                 `json:"drain_note,omitempty"`
	Error            string                 `json:"error,omitempty"`
	Rolling          bool                   `json:"rolling,omitempty"`
	RunID            string                 `json:"run_id,omitempty"`
	Segments         []segmentMetadata      `json:"segments"`
	Quarantined      []quarantinedFile      `json:"quarantined,omitempty"`
	QuarantinedBytes int64                  `json:"quarantined_bytes,omitempty"`
}

type segmentMetadata struct {
	Sequence      int       `json:"sequence"`
	File          string    `json:"file"`
	Size          int64     `json:"size"`
	PacketCount   uint64    `json:"packet_count"`
	CapturedBytes uint64    `json:"captured_bytes"`
	StartedAt     time.Time `json:"started_at"`
	FinishedAt    time.Time `json:"finished_at"`
	State         string    `json:"state,omitempty"`
	Reconciled    bool      `json:"reconciled,omitempty"`
}

type quarantinedFile struct {
	File          string    `json:"file"`
	OriginalName  string    `json:"original_name"`
	Size          int64     `json:"size"`
	Reason        string    `json:"reason"`
	QuarantinedAt time.Time `json:"quarantined_at"`
}

type deleteIntent struct {
	SchemaVersion int       `json:"schema_version"`
	Target        string    `json:"target"`
	SessionID     string    `json:"session_id,omitempty"`
	Size          int64     `json:"size,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
}

type sessionRecorder struct {
	config           Config
	ops              *storageio.FileOps
	guard            *spoolGuard
	sessionDir       string
	subscription     ports.PacketSubscription
	context          context.Context
	cancel           context.CancelFunc
	logger           *slog.Logger
	metrics          *Metrics
	metadata         metadata
	sequence         int
	file             *os.File
	writer           *pcapng.Writer
	segmentStart     time.Time
	segmentPkts      uint64
	segmentBytes     uint64
	syncedOffset     int64
	unsyncedReported int64
	firstUnsyncedAt  time.Time
	rolling          bool
	runID            string
	retainedSize     atomic.Int64
	activeBytes      atomic.Int64
	segmentCount     atomic.Int64
	finalStatus      string
	finalError       string
	queueDepth       int
	queueBytes       int64
	integrityMu      sync.Mutex
	incomplete       bool
	incompleteReason string
	drainVerified    bool
	drainNote        string
}

var _ ports.RecordingIntegrityMarker = (*Manager)(nil)

var safeSessionID = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

func NewManager(config Config, packets ports.PacketPublisher, logger *slog.Logger, metrics *Metrics) (*Manager, error) {
	if config.Directory == "" {
		return nil, errors.New("record directory is required")
	}
	if config.SegmentSize < 0 || config.MaxSessionSize < 0 || config.MaxNormalTotal < 0 {
		return nil, errors.New("recording size limits must not be negative")
	}
	if config.QueueSize < 1 {
		return nil, errors.New("record queue size must be positive")
	}
	if config.WriteBufferSize < 0 || config.FlushMaxPackets < 0 {
		return nil, errors.New("record write buffer size and flush packet count must not be negative")
	}
	if config.WriteBufferSize == 0 {
		config.WriteBufferSize = pcapng.DefaultWriteBufferSize
	}
	if config.FlushMaxPackets == 0 {
		config.FlushMaxPackets = defaultFlushMaxPackets
	}
	if config.MaxActiveSessions < 0 || config.MaxMemoryBytes < 0 || config.QueueMaxBytes < 0 || config.MaxSegments < 0 {
		return nil, errors.New("recording admission limits must not be negative")
	}
	if config.MinFreeBytes < 0 || config.MaxSpoolSize < 0 {
		return nil, errors.New("recording capacity guard limits must not be negative")
	}
	if config.GuardInterval < 0 || config.AccountingInterval < 0 {
		return nil, errors.New("recording guard intervals must not be negative")
	}
	if perSession := sessionMemoryReserve(config); config.MaxMemoryBytes > 0 && perSession > config.MaxMemoryBytes {
		return nil, fmt.Errorf("record max memory (%d) is smaller than one session reserve (%d = buffer %d + queue %d)", config.MaxMemoryBytes, perSession, config.WriteBufferSize, config.QueueMaxBytes)
	}
	if config.FlushInterval <= 0 || config.SyncInterval <= 0 {
		return nil, errors.New("record flush and sync intervals must be positive")
	}
	root, err := filepath.Abs(config.Directory)
	if err != nil {
		return nil, fmt.Errorf("resolve record directory: %w", err)
	}
	if err := os.MkdirAll(root, 0o750); err != nil {
		return nil, fmt.Errorf("create record directory: %w", err)
	}
	if logger == nil {
		logger = slog.Default()
	}
	config.Directory = root
	var lock *storageio.SpoolLock
	if config.LockRoot {
		lock, err = storageio.AcquireSpoolLock(root)
		if err != nil {
			return nil, err
		}
	}
	if metrics != nil {
		metrics.queueCapacity.Set(float64(config.QueueSize))
	}
	guard := newSpoolGuard(root, config, config.FileOps, metrics, logger)
	mgr := &Manager{config: config, ops: config.FileOps, spoolLock: lock, guard: guard, packets: packets, logger: logger, metrics: metrics, active: make(map[string]*sessionRecorder), completed: make(map[string]domain.RecordingUsage), recovery: make(map[string]string)}
	if guard.enabled() {
		if guard.fsEnabled() {
			guard.refreshFS()
		}
		if guard.accountingEnabled() {
			guard.refreshAccounting(context.Background())
		}
		gCtx, gCancel := context.WithCancel(context.Background())
		mgr.guardCancel = gCancel
		mgr.guardWG.Add(1)
		go func() {
			defer mgr.guardWG.Done()
			guard.run(gCtx)
		}()
	}
	return mgr, nil
}

func sessionMemoryReserve(cfg Config) int64 {
	return int64(cfg.WriteBufferSize) + cfg.QueueMaxBytes
}

// CheckCapacityGuard evaluates the cached statfs and spool accounting guard
// without blocking on syscalls or directory walks. Shared across recorders.
func (m *Manager) CheckCapacityGuard() error {
	if m == nil || m.guard == nil {
		return nil
	}
	return m.guard.checkAdmissionError()
}

// ReconcileStartup completes any durable delete intents left on disk after an
// abrupt process crash. Safe to invoke idempotently at server startup.
func (m *Manager) ReconcileStartup(ctx context.Context) error {
	m.storageMu.Lock()
	defer m.storageMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	var errs error
	if err := m.reconcileCleanupIntent(); err != nil {
		errs = errors.Join(errs, err)
	}
	contDir := filepath.Join(m.config.Directory, "continuous")
	if info, statErr := os.Stat(contDir); statErr == nil && info.IsDir() {
		if err := reconcileSegmentDeleteIntent(contDir, m.ops, m.logger); err != nil {
			errs = errors.Join(errs, err)
		}
	}
	return errs
}

// RecoverableSessions returns sessions whose persisted desired state is still
// RUNNING. Runtime recorder status (for example PARTIAL after SIGTERM) is not
// used because it describes files, not the user's intent.
func (m *Manager) RecoverableSessions() ([]domain.Session, error) {
	byID := make(map[string]recoveryMetadata)
	var scanErr error
	err := filepath.WalkDir(m.config.Directory, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			scanErr = errors.Join(scanErr, err)
			return nil
		}
		if entry.IsDir() || (entry.Name() != recoveryFile && entry.Name() != recoveryFile+".part") {
			return nil
		}
		canonicalPath := strings.TrimSuffix(path, ".part")
		state, err := readRecovery(canonicalPath)
		if err != nil {
			scanErr = errors.Join(scanErr, fmt.Errorf("read %s: %w", canonicalPath, err))
			return nil
		}
		if state.DesiredState != desiredRunning || state.Session.ID == "" {
			return nil
		}
		if current, ok := byID[state.Session.ID]; !ok || state.Generation > current.Generation {
			byID[state.Session.ID] = state
			m.mu.Lock()
			m.recovery[state.Session.ID] = canonicalPath
			m.mu.Unlock()
		}
		return nil
	})
	if err != nil {
		scanErr = errors.Join(scanErr, err)
	}
	sessions := make([]domain.Session, 0, len(byID))
	for _, state := range byID {
		sessions = append(sessions, state.Session.Clone())
	}
	sort.Slice(sessions, func(i, j int) bool { return sessions[i].CreatedAt.Before(sessions[j].CreatedAt) })
	return sessions, scanErr
}

func (m *Manager) SetSessionDesiredState(sessionID, desired string) error {
	if desired != desiredRunning && desired != desiredStopped {
		return fmt.Errorf("invalid desired state %q", desired)
	}
	m.mu.Lock()
	path := m.recovery[sessionID]
	m.mu.Unlock()
	if path == "" {
		return ports.ErrNotFound
	}
	state, err := readRecovery(path)
	if err != nil {
		return err
	}
	state.DesiredState = desired
	state.Generation++
	return writeRecoveryWithOps(m.ops, path, state)
}

func (m *Manager) OnComplete(handler func(string, string, string)) {
	m.mu.Lock()
	m.onComplete = handler
	m.mu.Unlock()
}

// MarkIncomplete marks an active session recording as PARTIAL/truncated before
// PacketPublisher.CloseSession triggers recorder finalization (Rv3-20).
func (m *Manager) MarkIncomplete(sessionID, reason string) {
	m.mu.Lock()
	recorder := m.active[sessionID]
	m.mu.Unlock()
	if recorder == nil {
		return
	}
	recorder.integrityMu.Lock()
	recorder.incomplete = true
	if reason != "" {
		if recorder.incompleteReason == "" {
			recorder.incompleteReason = reason
		} else if !strings.Contains(recorder.incompleteReason, reason) {
			recorder.incompleteReason += "; " + reason
		}
	}
	recorder.integrityMu.Unlock()
}

// SetDrainVerified records whether every source in the session completed the
// Phase 4 stop-drain barrier cleanly without relying on legacy grace (Rv3-29).
func (m *Manager) SetDrainVerified(sessionID string, verified bool, note string) {
	m.mu.Lock()
	recorder := m.active[sessionID]
	m.mu.Unlock()
	if recorder == nil {
		return
	}
	recorder.integrityMu.Lock()
	recorder.drainVerified = verified
	recorder.drainNote = note
	recorder.integrityMu.Unlock()
}

func (m *Manager) Usage(sessionID string) (domain.RecordingUsage, bool) {
	m.mu.Lock()
	recorder, active := m.active[sessionID]
	usage, completed := m.completed[sessionID]
	m.mu.Unlock()
	if active && recorder != nil {
		return recorder.usage(), true
	}
	return usage, completed
}

func (m *Manager) Start(session domain.Session) error {
	if !safeSessionID.MatchString(session.ID) {
		return fmt.Errorf("unsafe session ID %q", session.ID)
	}
	reserve := sessionMemoryReserve(m.config)
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return errors.New("recording manager is shutting down")
	}
	if _, exists := m.active[session.ID]; exists {
		m.mu.Unlock()
		return ports.ErrAlreadyExists
	}
	if m.config.MaxActiveSessions > 0 && len(m.active) >= m.config.MaxActiveSessions {
		m.mu.Unlock()
		m.metrics.observeAdmissionRejected("max_active")
		return &ports.RecordingAdmissionError{Reason: "max_active", Detail: fmt.Sprintf("active=%d reached max=%d", len(m.active), m.config.MaxActiveSessions)}
	}
	if m.config.MaxMemoryBytes > 0 && m.admittedBytes+reserve > m.config.MaxMemoryBytes {
		admitted := m.admittedBytes
		m.mu.Unlock()
		m.metrics.observeAdmissionRejected("memory_budget")
		return &ports.RecordingAdmissionError{Reason: "memory_budget", Detail: fmt.Sprintf("admitted=%d + reserve=%d exceeds max=%d", admitted, reserve, m.config.MaxMemoryBytes)}
	}
	if reason, detail, ok := m.guard.check(); !ok {
		m.mu.Unlock()
		m.metrics.observeAdmissionRejected(reason)
		return &ports.RecordingAdmissionError{Reason: reason, Detail: detail}
	}
	// Reserve the ID and memory budget while filesystem and subscription setup runs.
	m.active[session.ID] = nil
	m.admittedBytes += reserve
	admittedNow := m.admittedBytes
	m.mu.Unlock()
	if m.metrics != nil {
		m.metrics.memoryAdmittedBytes.Set(float64(admittedNow))
	}

	fail := func(err error) error {
		m.mu.Lock()
		delete(m.active, session.ID)
		m.admittedBytes -= reserve
		if m.admittedBytes < 0 {
			m.admittedBytes = 0
		}
		remaining := m.admittedBytes
		m.mu.Unlock()
		if m.metrics != nil {
			m.metrics.memoryAdmittedBytes.Set(float64(remaining))
		}
		return err
	}
	rolling := session.Mode == domain.SessionModeContinuous
	var sessionDir string
	if rolling {
		if m.config.SegmentSize <= 0 || m.config.MaxSessionSize <= 0 {
			return fail(errors.New("continuous recording requires positive segment and maximum sizes"))
		}
		if m.config.SegmentSize > m.config.MaxSessionSize {
			return fail(errors.New("continuous recording segment size must not exceed maximum size"))
		}
		sessionDir = filepath.Join(m.config.Directory, "continuous")
		if err := os.MkdirAll(sessionDir, 0o750); err != nil {
			return fail(fmt.Errorf("create continuous recording directory: %w", err))
		}
	} else {
		dateDir := filepath.Join(m.config.Directory, session.CreatedAt.UTC().Format("2006-01-02"))
		if err := os.MkdirAll(dateDir, 0o750); err != nil {
			return fail(fmt.Errorf("create recording date directory: %w", err))
		}
		sessionDir = filepath.Join(dateDir, session.ID)
		if err := os.MkdirAll(sessionDir, 0o750); err != nil {
			return fail(fmt.Errorf("create recording session directory: %w", err))
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	var subscription ports.PacketSubscription
	var err error
	if bp, ok := m.packets.(ports.ByteBoundedPacketPublisher); ok && m.config.QueueMaxBytes > 0 {
		subscription, err = bp.SubscribeLossAwareBytes(ctx, session.ID, m.config.QueueSize, m.config.QueueMaxBytes)
	} else {
		subscription, err = m.packets.SubscribeLossAware(ctx, session.ID, m.config.QueueSize)
	}
	if err != nil {
		cancel()
		return fail(fmt.Errorf("subscribe recorder: %w", err))
	}
	recorder := &sessionRecorder{
		config:       m.config,
		ops:          m.ops,
		guard:        m.guard,
		sessionDir:   sessionDir,
		subscription: subscription,
		context:      ctx,
		cancel:       cancel,
		logger:       m.logger,
		metrics:      m.metrics,
		rolling:      rolling,
		runID:        session.CreatedAt.UTC().Format("20060102T150405.000000000Z") + "-" + session.ID,
		metadata: metadata{
			SchemaVersion:    1,
			SessionID:        session.ID,
			Status:           "RECORDING",
			Nodes:            append([]string(nil), session.Nodes...),
			InterfaceAlias:   session.LogicalInterface,
			Targets:          session.Targets,
			Filter:           session.Filter,
			Snaplen:          session.Snaplen,
			StartedAt:        session.CreatedAt.UTC(),
			SegmentSizeLimit: m.config.SegmentSize,
			SessionSizeLimit: m.config.MaxSessionSize,
			Segments:         make([]segmentMetadata, 0),
			Rolling:          rolling,
		},
	}
	recorder.metadata.RunID = recorder.runID
	if err := recorder.loadExistingSegments(); err != nil {
		cancel()
		return fail(err)
	}
	if rolling {
		if err := recorder.pruneOldest(m.config.SegmentSize); err != nil {
			cancel()
			return fail(err)
		}
	}
	if err := recorder.writeMetadata(false); err != nil {
		cancel()
		return fail(err)
	}
	if err := recorder.openSegment(); err != nil {
		cancel()
		var breach *guardBreachError
		if errors.As(err, &breach) {
			m.metrics.observeAdmissionRejected(breach.reason)
			return fail(&ports.RecordingAdmissionError{Reason: breach.reason, Detail: breach.detail})
		}
		if errors.Is(err, errMaxSegmentsReached) {
			m.metrics.observeStopped("max_segments")
		}
		return fail(err)
	}
	recoveryPath := filepath.Join(sessionDir, recoveryFile)
	state := recoveryMetadata{SchemaVersion: 1, DesiredState: desiredRunning, Generation: 1, Session: session.Clone()}
	if previous, readErr := readRecovery(recoveryPath); readErr == nil {
		state.Generation = previous.Generation + 1
	}
	state.Session.Status = domain.SessionRunning
	if err := writeRecoveryWithOps(m.ops, recoveryPath, state); err != nil {
		cancel()
		_ = recorder.finishSegment(true)
		return fail(fmt.Errorf("persist capture recovery state: %w", err))
	}

	m.mu.Lock()
	m.active[session.ID] = recorder
	m.recovery[session.ID] = recoveryPath
	if rolling {
		// The application exposes only the singleton's current or most recent run.
		// Discard older usage snapshots so repeated restarts cannot grow this map.
		clear(m.completed)
	} else {
		delete(m.completed, session.ID)
	}
	m.wg.Add(1)
	m.mu.Unlock()
	if m.metrics != nil {
		m.metrics.active.Inc()
	}
	go func() {
		defer m.wg.Done()
		recorder.run()
		usage := recorder.usage()
		m.mu.Lock()
		delete(m.active, session.ID)
		m.admittedBytes -= reserve
		if m.admittedBytes < 0 {
			m.admittedBytes = 0
		}
		remaining := m.admittedBytes
		if recorder.rolling {
			m.completed[session.ID] = usage
		}
		handler := m.onComplete
		closing := m.closing
		m.mu.Unlock()
		if m.metrics != nil {
			m.metrics.memoryAdmittedBytes.Set(float64(remaining))
		}
		if handler != nil && !closing {
			handler(session.ID, recorder.finalStatus, recorder.finalError)
		}
	}()
	m.logger.Info("capture recording started", "session_id", session.ID, "directory", sessionDir)
	return nil
}

func (m *Manager) Shutdown(ctx context.Context) error {
	m.mu.Lock()
	m.closing = true
	guardCancel := m.guardCancel
	m.guardCancel = nil
	for _, recorder := range m.active {
		if recorder != nil {
			recorder.cancel()
		}
	}
	m.mu.Unlock()
	if guardCancel != nil {
		guardCancel()
	}
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		m.guardWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return m.releaseLock()
	case <-ctx.Done():
		return errors.Join(ctx.Err(), m.releaseLock())
	}
}

func (m *Manager) releaseLock() error {
	m.mu.Lock()
	lock := m.spoolLock
	m.spoolLock = nil
	m.mu.Unlock()
	if lock == nil {
		return nil
	}
	return lock.Close()
}

func (r *sessionRecorder) run() {
	defer r.cancel()
	defer func() {
		if r.metrics != nil {
			if r.queueDepth != 0 {
				r.metrics.queueDepth.Sub(float64(r.queueDepth))
			}
			if r.queueBytes != 0 {
				r.metrics.queueRetainedBytes.Sub(float64(r.queueBytes))
			}
			r.clearUnsynced()
		}
	}()
	flushTicker := time.NewTicker(r.config.FlushInterval)
	syncTicker := time.NewTicker(r.config.SyncInterval)
	defer flushTicker.Stop()
	defer syncTicker.Stop()
	dropped := false
	dropCounted := false
	markDropped := func() {
		dropped = true
		if !dropCounted && r.metrics != nil {
			r.metrics.queueDrops.Inc()
			dropCounted = true
		}
	}
	droppedChannel := r.subscription.Dropped
	for {
		select {
		case batch, ok := <-r.subscription.Batches:
			if ok && r.subscription.ReleaseBytes != nil {
				_, retained := domain.RetainedBackingBytes(batch)
				r.subscription.ReleaseBytes(int64(retained))
			}
			r.observeQueue()
			if !ok {
				if r.context.Err() != nil {
					r.complete("PARTIAL", "recording interrupted by server shutdown", true)
					return
				}
				if !dropped && droppedChannel != nil {
					select {
					case <-droppedChannel:
						markDropped()
					default:
					}
				}
				r.integrityMu.Lock()
				incomplete := r.incomplete
				incompleteReason := r.incompleteReason
				r.metadata.DrainVerified = r.drainVerified
				r.metadata.DrainNote = r.drainNote
				r.integrityMu.Unlock()

				if dropped {
					r.metadata.Truncated = true
					r.metrics.observeStopped("queue_overflow")
					r.complete("PARTIAL", "recording queue overflow", true)
				} else if incomplete {
					r.metadata.Truncated = true
					r.complete("PARTIAL", nonEmpty(incompleteReason, "capture incomplete"), true)
				} else {
					r.complete("COMPLETED", "", false)
				}
				return
			}
			if reason, detail, allowed := r.guard.check(); !allowed {
				r.metadata.Truncated = true
				r.metrics.observeStopped(reason)
				r.complete("PARTIAL", (&guardBreachError{reason: reason, detail: detail}).Error(), true)
				return
			}
			limitReached, err := r.writeBatch(batch)
			if err != nil {
				r.completeForError(err)
				return
			}
			if limitReached {
				r.metadata.Truncated = true
				r.metrics.observeStopped("max_session_size")
				r.complete("TRUNCATED", "max_session_size_reached", false)
				return
			}
			if r.reachedSegmentLimit() {
				if err := r.rotate(); err != nil {
					r.completeForError(err)
					return
				}
			}
		case <-droppedChannel:
			markDropped()
			droppedChannel = nil
		case <-flushTicker.C:
			if reason, detail, allowed := r.guard.check(); !allowed {
				r.metadata.Truncated = true
				r.metrics.observeStopped(reason)
				r.complete("PARTIAL", (&guardBreachError{reason: reason, detail: detail}).Error(), true)
				return
			}
			if err := r.flush(); err != nil {
				r.completeForError(err)
				return
			}
			if !r.rolling && r.reachedSessionLimit() {
				r.metadata.Truncated = true
				r.metrics.observeStopped("max_session_size")
				r.complete("TRUNCATED", "max_session_size_reached", false)
				return
			}
			if r.reachedSegmentLimit() {
				if err := r.rotate(); err != nil {
					r.completeForError(err)
					return
				}
			}
		case <-syncTicker.C:
			if err := r.sync(); err != nil {
				r.completeForError(err)
				return
			}
		case <-r.context.Done():
			r.complete("PARTIAL", "recording interrupted by server shutdown", true)
			return
		}
	}
}

func nonEmpty(value, fallback string) string {
	if value != "" {
		return value
	}
	return fallback
}

func (r *sessionRecorder) completeForError(err error) {
	if errors.Is(err, errMaxSegmentsReached) {
		r.metadata.Truncated = true
		r.metrics.observeStopped("max_segments")
		r.complete("TRUNCATED", "max_segments_reached", false)
		return
	}
	var breach *guardBreachError
	if errors.As(err, &breach) {
		r.metadata.Truncated = true
		r.metrics.observeStopped(breach.reason)
		r.complete("PARTIAL", breach.Error(), true)
		return
	}
	r.metrics.observeStopped("io_error")
	r.complete("FAILED", err.Error(), true)
}

func (r *sessionRecorder) observeQueue() {
	if r.metrics == nil {
		return
	}
	depth := len(r.subscription.Batches)
	r.metrics.queueDepth.Add(float64(depth - r.queueDepth))
	r.queueDepth = depth
	if r.subscription.QueuedBytes != nil {
		qb := r.subscription.QueuedBytes()
		r.metrics.queueRetainedBytes.Add(float64(qb - r.queueBytes))
		r.queueBytes = qb
	}
	if capacity := cap(r.subscription.Batches); capacity > 0 {
		r.metrics.queueUsage.Observe(float64(depth) / float64(capacity))
	}
}

func (r *sessionRecorder) observeUnsynced() {
	if r.writer == nil {
		r.clearUnsynced()
		return
	}
	pending := r.writer.BytesWritten() - r.syncedOffset
	if pending < 0 {
		pending = 0
	}
	if pending > 0 && r.firstUnsyncedAt.IsZero() {
		r.firstUnsyncedAt = time.Now()
	} else if pending == 0 {
		r.firstUnsyncedAt = time.Time{}
	}
	if r.metrics != nil {
		r.metrics.unsyncedBytes.Add(float64(pending - r.unsyncedReported))
		r.unsyncedReported = pending
		if !r.firstUnsyncedAt.IsZero() {
			r.metrics.unsyncedAge.Set(time.Since(r.firstUnsyncedAt).Seconds())
		} else {
			r.metrics.unsyncedAge.Set(0)
		}
	}
}

func (r *sessionRecorder) clearUnsynced() {
	r.firstUnsyncedAt = time.Time{}
	if r.metrics != nil {
		if r.unsyncedReported != 0 {
			r.metrics.unsyncedBytes.Sub(float64(r.unsyncedReported))
			r.unsyncedReported = 0
		}
		r.metrics.unsyncedAge.Set(0)
	}
}

func (r *sessionRecorder) writeBatch(batch domain.PacketBatch) (limitReached bool, err error) {
	started := time.Now()
	defer func() {
		if r.metrics == nil {
			return
		}
		r.metrics.writeDuration.Observe(time.Since(started).Seconds())
		if err != nil {
			r.metrics.writeErrors.Inc()
			r.metrics.observeStageError("write")
		}
	}()
	var capturedBytes uint64
	var writtenBytes int64
	writtenPackets := 0
	for index, packet := range batch.Packets {
		bytesBefore := r.writer.BytesWritten()
		if err = r.writer.WritePacket(batch, packet); err != nil {
			return false, err
		}
		writtenBytes += r.writer.BytesWritten() - bytesBefore
		writtenPackets++
		r.segmentPkts++
		r.metadata.PacketCount++
		r.segmentBytes += uint64(packet.CapturedLength)
		r.metadata.CapturedBytes += uint64(packet.CapturedLength)
		capturedBytes += uint64(packet.CapturedLength)
		if !r.rolling && r.reachedSessionLimit() {
			limitReached = true
			break
		}
		if index < len(batch.Packets)-1 && r.reachedSegmentLimit() {
			if err = r.rotate(); err != nil {
				return false, err
			}
		}
	}
	if r.metrics != nil {
		r.metrics.packets.Add(float64(writtenPackets))
		r.metrics.capturedBytes.Add(float64(capturedBytes))
		r.metrics.batchPackets.Observe(float64(writtenPackets))
		if writtenBytes > 0 {
			r.metrics.writeBytes.Add(float64(writtenBytes))
		}
	}
	if r.writer != nil {
		r.activeBytes.Store(r.writer.BytesWritten())
	}
	r.observeUnsynced()
	return limitReached, nil
}

func (r *sessionRecorder) openSegment() error {
	if r.config.MaxSegments > 0 && len(r.metadata.Segments) >= r.config.MaxSegments {
		return errMaxSegmentsReached
	}
	if reason, detail, allowed := r.guard.check(); !allowed {
		return &guardBreachError{reason: reason, detail: detail}
	}
	r.sequence++
	path := filepath.Join(r.sessionDir, r.segmentName(true, false))
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return fmt.Errorf("create recording segment: %w", err)
	}
	r.file = file
	r.writer = pcapng.NewWriterWithBufferSize(file, r.config.WriteBufferSize, r.config.FlushMaxPackets, r.config.FlushInterval)
	r.segmentStart = time.Now().UTC()
	r.segmentPkts = 0
	r.segmentBytes = 0
	r.syncedOffset = 0
	r.clearUnsynced()
	return nil
}

func (r *sessionRecorder) flush() (err error) {
	if r.writer == nil {
		return nil
	}
	started := time.Now()
	defer func() {
		if r.metrics != nil {
			r.metrics.flushDuration.Observe(time.Since(started).Seconds())
			if err != nil {
				r.metrics.writeErrors.Inc()
				r.metrics.observeStageError("flush")
			}
		}
	}()
	return r.writer.Flush()
}

func (r *sessionRecorder) sync() (err error) {
	started := time.Now()
	defer func() {
		if r.metrics != nil {
			r.metrics.syncDuration.Observe(time.Since(started).Seconds())
			if err != nil {
				r.metrics.writeErrors.Inc()
			}
		}
	}()
	if err = r.flush(); err != nil {
		return err
	}
	if r.file != nil {
		err = r.ops.SyncFileHandle(r.file)
		if err != nil {
			r.metrics.observeStageError("sync")
			return err
		}
		if r.writer != nil {
			r.syncedOffset = r.writer.BytesWritten()
		}
		r.clearUnsynced()
		return nil
	}
	return nil
}

func (r *sessionRecorder) reachedSegmentLimit() bool {
	return r.config.SegmentSize > 0 && r.writer != nil && r.writer.BytesWritten() >= r.config.SegmentSize
}

func (r *sessionRecorder) reachedSessionLimit() bool {
	return r.config.MaxSessionSize > 0 && r.writer != nil && r.metadata.TotalFileSize+r.writer.BytesWritten() >= r.config.MaxSessionSize
}

func (r *sessionRecorder) rotate() error {
	started := time.Now()
	defer func() {
		if r.metrics != nil {
			r.metrics.rotationDuration.Observe(time.Since(started).Seconds())
		}
	}()
	if err := r.finishSegment(false); err != nil {
		return err
	}
	if r.rolling {
		if err := r.pruneOldest(r.config.SegmentSize); err != nil {
			return err
		}
	}
	if err := r.writeMetadata(false); err != nil {
		return err
	}
	return r.openSegment()
}

func (r *sessionRecorder) finishSegment(partial bool) (err error) {
	if r.file == nil {
		return nil
	}
	started := time.Now()
	defer func() {
		if r.metrics != nil {
			r.metrics.finalizeDuration.Observe(time.Since(started).Seconds())
			if err != nil {
				r.metrics.writeErrors.Inc()
			}
		}
	}()
	file := r.file
	writer := r.writer
	partPath := file.Name()
	clearActive := func() {
		r.file = nil
		r.writer = nil
		r.activeBytes.Store(0)
	}
	if r.segmentPkts == 0 {
		_ = r.ops.CloseFileHandle(file)
		clearActive()
		if err := r.ops.RemoveDurable(partPath); err != nil {
			r.metrics.observeStageError("prune")
			return fmt.Errorf("remove empty recording segment: %w", err)
		}
		return nil
	}
	if err := writer.Flush(); err != nil {
		_ = r.ops.CloseFileHandle(file)
		clearActive()
		r.metrics.observeStageError("flush")
		return err
	}
	if err := r.ops.SyncFileHandle(file); err != nil {
		_ = r.ops.CloseFileHandle(file)
		clearActive()
		r.metrics.observeStageError("sync")
		return fmt.Errorf("sync recording segment: %w", err)
	}
	r.clearUnsynced()
	if r.config.DropPageCache {
		if advErr := r.ops.DropFilePageCache(file); advErr != nil {
			r.metrics.observeStageError("fadvise")
			r.logger.Warn("drop page cache hint failed after fsync", "session_id", r.metadata.SessionID, "file", filepath.Base(partPath), "error", advErr)
		}
	}
	clearActive()
	if err := r.ops.CloseFileHandle(file); err != nil {
		r.metrics.observeStageError("close")
		return fmt.Errorf("close recording segment: %w", err)
	}
	finishedAt := time.Now().UTC()
	name := r.segmentName(false, partial)
	finalPath := filepath.Join(r.sessionDir, name)
	if err := r.ops.RenameFile(partPath, finalPath); err != nil {
		r.metrics.observeStageError("rename")
		return fmt.Errorf("finalize recording segment: %w", err)
	}
	if err := r.ops.SyncDirectory(r.sessionDir); err != nil {
		// Intentionally retain finalPath on disk for startup reconciliation.
		r.metrics.observeStageError("dir_sync")
		return fmt.Errorf("sync recording segment directory: %w", err)
	}
	info, err := os.Stat(finalPath)
	if err != nil {
		r.metrics.observeStageError("rename")
		return fmt.Errorf("stat recording segment: %w", err)
	}
	r.metadata.TotalFileSize += info.Size()
	r.metadata.Segments = append(r.metadata.Segments, segmentMetadata{
		Sequence:      r.sequence,
		File:          name,
		Size:          info.Size(),
		PacketCount:   r.segmentPkts,
		CapturedBytes: r.segmentBytes,
		StartedAt:     r.segmentStart,
		FinishedAt:    finishedAt,
		State:         segmentStateFinalizedLocal,
	})
	if r.metrics != nil {
		r.metrics.segments.Inc()
		r.metrics.fileBytes.Add(float64(info.Size()))
	}
	r.retainedSize.Store(r.metadata.TotalFileSize)
	r.segmentCount.Store(int64(len(r.metadata.Segments)))
	return nil
}

func (r *sessionRecorder) complete(status, message string, partial bool) {
	// Always snapshot Phase 4 drain verification flags so they are preserved
	// even if shutdown, write failure, or final checkpoint error flips status.
	r.integrityMu.Lock()
	if r.drainVerified || r.drainNote != "" {
		r.metadata.DrainVerified = r.drainVerified
		r.metadata.DrainNote = r.drainNote
	}
	r.integrityMu.Unlock()

	appendErr := func(detail string) {
		if detail == "" {
			return
		}
		if message == "" {
			message = detail
		} else {
			message += "; " + detail
		}
	}
	if err := r.finishSegment(partial); err != nil {
		status = "FAILED"
		appendErr(err.Error())
	}
	if r.rolling {
		if err := r.pruneOldest(0); err != nil {
			status = "FAILED"
			appendErr(err.Error())
		}
	}
	finishedAt := time.Now().UTC()
	r.metadata.Status = status
	r.metadata.Error = message
	r.metadata.FinishedAt = &finishedAt
	if err := r.writeMetadata(true); err != nil {
		status = "FAILED"
		appendErr("finalize metadata: " + err.Error())
		r.metadata.Status = status
		r.metadata.Error = message
		r.logger.Error("finalize recording metadata failed", "session_id", r.metadata.SessionID, "error", err)
	}
	r.finalStatus = status
	r.finalError = message
	if r.metrics != nil {
		r.metrics.active.Dec()
		r.metrics.completed.WithLabelValues(status).Inc()
	}
	if status == "COMPLETED" {
		r.logger.Info("capture recording completed", "session_id", r.metadata.SessionID, "segments", len(r.metadata.Segments), "file_size", r.metadata.TotalFileSize, "packets", r.metadata.PacketCount)
	} else {
		r.logger.Warn("capture recording ended", "session_id", r.metadata.SessionID, "status", status, "error", message, "segments", len(r.metadata.Segments), "file_size", r.metadata.TotalFileSize)
	}
}

func (r *sessionRecorder) usage() domain.RecordingUsage {
	retained := r.retainedSize.Load()
	count := int(r.segmentCount.Load())
	if active := r.activeBytes.Load(); active > 0 {
		retained += active
		count++
	}
	return domain.RecordingUsage{RetainedSize: retained, SegmentCount: count}
}

func (r *sessionRecorder) segmentName(part, partial bool) string {
	base := fmt.Sprintf("capture-%06d", r.sequence)
	if r.rolling {
		base = fmt.Sprintf("trace-%s-%06d", r.runID, r.sequence)
	}
	if partial {
		base += ".partial"
	}
	name := base + ".pcapng"
	if part {
		name += ".part"
	}
	return name
}

func (r *sessionRecorder) loadExistingSegments() error {
	if err := reconcileSegmentDeleteIntent(r.sessionDir, r.ops, r.logger); err != nil {
		return fmt.Errorf("reconcile delete intent: %w", err)
	}
	previous, hasPrevious := readSessionMetadata(r.sessionDir)

	entries, err := os.ReadDir(r.sessionDir)
	if err != nil {
		return fmt.Errorf("scan recording directory: %w", err)
	}
	currentPrefix := "capture-"
	if r.rolling {
		currentPrefix = "trace-" + r.runID + "-"
	}
	updateSeqFromName := func(name string) {
		if !strings.HasPrefix(name, currentPrefix) {
			return
		}
		remainder := strings.TrimPrefix(name, currentPrefix)
		if dot := strings.IndexByte(remainder, '.'); dot >= 0 {
			remainder = remainder[:dot]
		}
		if seq, parseErr := strconv.Atoi(remainder); parseErr == nil && seq > r.sequence {
			r.sequence = seq
		}
	}

	quarantinedByRel := make(map[string]quarantinedFile)
	var quarantined []quarantinedFile
	if hasPrevious {
		for _, q := range previous.Quarantined {
			rel := filepath.ToSlash(filepath.Clean(q.File))
			if !strings.HasPrefix(rel, quarantineDirName+"/") || strings.Contains(rel, "..") {
				continue
			}
			info, statErr := os.Stat(filepath.Join(r.sessionDir, filepath.FromSlash(rel)))
			if statErr != nil || !info.Mode().IsRegular() {
				continue
			}
			q.File = rel
			q.Size = info.Size()
			quarantined = append(quarantined, q)
			quarantinedByRel[rel] = q
			updateSeqFromName(q.OriginalName)
		}
	}

	diskFiles := make(map[string]os.FileInfo)
	for _, entry := range entries {
		name := entry.Name()
		isRecording := strings.HasPrefix(name, "capture-") || strings.HasPrefix(name, "trace-")
		if entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		if !entry.IsDir() && isRecording && strings.HasSuffix(name, ".pcapng.part") {
			updateSeqFromName(name)
			q, qErr := r.quarantineFile(name, "stale_part_after_crash")
			if qErr != nil {
				return qErr
			}
			quarantined = append(quarantined, q)
			quarantinedByRel[q.File] = q
			continue
		}
		if entry.IsDir() || !isRecording || !strings.HasSuffix(name, ".pcapng") {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			return fmt.Errorf("stat recording segment %s: %w", name, infoErr)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		diskFiles[name] = info
		updateSeqFromName(name)
	}

	// Preserve existing files inside quarantine/ even if a previous crash
	// occurred between rename into quarantine/ and manifest commit.
	qDir := filepath.Join(r.sessionDir, quarantineDirName)
	if qEntries, qReadErr := os.ReadDir(qDir); qReadErr == nil {
		for _, entry := range qEntries {
			if entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
				continue
			}
			rel := quarantineDirName + "/" + entry.Name()
			if _, exists := quarantinedByRel[rel]; exists {
				continue
			}
			info, infoErr := entry.Info()
			if infoErr != nil || !info.Mode().IsRegular() {
				continue
			}
			q := quarantinedFile{
				File:          rel,
				OriginalName:  entry.Name(),
				Size:          info.Size(),
				Reason:        "recovered_quarantine_entry",
				QuarantinedAt: info.ModTime().UTC(),
			}
			quarantined = append(quarantined, q)
			quarantinedByRel[rel] = q
			updateSeqFromName(entry.Name())
		}
	}

	// Load committed segments from prior metadata first, preserving exact
	// Sequence, PacketCount, CapturedBytes, and timestamps (P5-03c).
	var segments []segmentMetadata
	seen := make(map[string]struct{})
	maxSeq := 0
	if hasPrevious {
		for _, seg := range previous.Segments {
			info, exists := diskFiles[seg.File]
			if !exists {
				continue
			}
			if _, dup := seen[seg.File]; dup {
				continue
			}
			seen[seg.File] = struct{}{}
			if seg.Size <= 0 {
				seg.Size = info.Size()
			}
			if seg.State == "" {
				seg.State = segmentStateFinalizedLocal
			}
			if seg.Sequence > maxSeq {
				maxSeq = seg.Sequence
			}
			segments = append(segments, seg)
		}
	}

	// Reconcile orphan finalized .pcapng files absent from prior metadata.
	type orphanEntry struct {
		name string
		info os.FileInfo
	}
	var orphans []orphanEntry
	for name, info := range diskFiles {
		if _, ok := seen[name]; !ok {
			orphans = append(orphans, orphanEntry{name: name, info: info})
		}
	}
	sort.Slice(orphans, func(i, j int) bool {
		ti, tj := orphans[i].info.ModTime(), orphans[j].info.ModTime()
		if ti.Equal(tj) {
			return orphans[i].name < orphans[j].name
		}
		return ti.Before(tj)
	})
	for _, orphan := range orphans {
		fullPath := filepath.Join(r.sessionDir, orphan.name)
		if !hasValidPCAPNGHeader(fullPath) {
			q, qErr := r.quarantineFile(orphan.name, "invalid_orphan_pcapng")
			if qErr != nil {
				return qErr
			}
			quarantined = append(quarantined, q)
			continue
		}
		maxSeq++
		segments = append(segments, segmentMetadata{
			Sequence:   maxSeq,
			File:       orphan.name,
			Size:       orphan.info.Size(),
			StartedAt:  orphan.info.ModTime().UTC(),
			FinishedAt: orphan.info.ModTime().UTC(),
			State:      segmentStateFinalizedLocal,
			Reconciled: true,
		})
	}

	if !r.rolling && maxSeq > r.sequence {
		r.sequence = maxSeq
	}
	r.metadata.TotalFileSize = 0
	r.metadata.PacketCount = 0
	r.metadata.CapturedBytes = 0
	for _, seg := range segments {
		r.metadata.TotalFileSize += seg.Size
		r.metadata.PacketCount += seg.PacketCount
		r.metadata.CapturedBytes += seg.CapturedBytes
	}
	if segments == nil {
		segments = make([]segmentMetadata, 0)
	}
	r.metadata.Segments = segments
	r.metadata.Quarantined = quarantined
	r.metadata.QuarantinedBytes = 0
	for _, q := range quarantined {
		r.metadata.QuarantinedBytes += q.Size
	}
	r.retainedSize.Store(r.metadata.TotalFileSize)
	r.segmentCount.Store(int64(len(segments)))
	return nil
}

func (r *sessionRecorder) quarantineFile(name, reason string) (quarantinedFile, error) {
	src := filepath.Join(r.sessionDir, name)
	info, err := os.Stat(src)
	if err != nil {
		return quarantinedFile{}, fmt.Errorf("stat quarantine candidate %s: %w", name, err)
	}
	qDir := filepath.Join(r.sessionDir, quarantineDirName)
	if err := os.MkdirAll(qDir, 0o750); err != nil {
		return quarantinedFile{}, fmt.Errorf("create quarantine directory: %w", err)
	}
	dstName := name
	dst := filepath.Join(qDir, dstName)
	for suffix := 1; ; suffix++ {
		if _, statErr := os.Stat(dst); errors.Is(statErr, os.ErrNotExist) {
			break
		}
		dstName = fmt.Sprintf("%s.%d", name, suffix)
		dst = filepath.Join(qDir, dstName)
	}
	if err := r.ops.RenameFile(src, dst); err != nil {
		return quarantinedFile{}, fmt.Errorf("quarantine recording file %s: %w", name, err)
	}
	if err := r.ops.SyncDirectory(qDir); err != nil {
		return quarantinedFile{}, fmt.Errorf("sync quarantine directory: %w", err)
	}
	if err := r.ops.SyncDirectory(r.sessionDir); err != nil {
		return quarantinedFile{}, fmt.Errorf("sync recording directory after quarantine: %w", err)
	}
	if r.metrics != nil {
		r.metrics.quarantinedFiles.Inc()
		r.metrics.quarantinedBytes.Add(float64(info.Size()))
	}
	r.logger.Warn("quarantined recording file during recovery", "session_id", r.metadata.SessionID, "file", name, "quarantine_path", quarantineDirName+"/"+dstName, "size", info.Size(), "reason", reason)
	return quarantinedFile{
		File:          quarantineDirName + "/" + dstName,
		OriginalName:  name,
		Size:          info.Size(),
		Reason:        reason,
		QuarantinedAt: time.Now().UTC(),
	}, nil
}

// hasValidPCAPNGHeader validates the Section Header Block (SHB) magic
// (0x0a0d0d0a), minimum SHB length (28 bytes), and byte-order magic.
func hasValidPCAPNGHeader(path string) bool {
	file, err := os.Open(path)
	if err != nil {
		return false
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || info.Size() < 28 {
		return false
	}
	var hdr [12]byte
	if _, err := file.ReadAt(hdr[:], 0); err != nil {
		return false
	}
	if hdr[0] != 0x0a || hdr[1] != 0x0d || hdr[2] != 0x0d || hdr[3] != 0x0a {
		return false
	}
	le := hdr[8] == 0x4d && hdr[9] == 0x3c && hdr[10] == 0x2b && hdr[11] == 0x1a
	be := hdr[8] == 0x1a && hdr[9] == 0x2b && hdr[10] == 0x3c && hdr[11] == 0x4d
	return le || be
}

func reconcileSegmentDeleteIntent(sessionDir string, ops *storageio.FileOps, logger *slog.Logger) error {
	intentPath := filepath.Join(sessionDir, deleteIntentFile)
	data, err := os.ReadFile(intentPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var intent deleteIntent
	if uErr := json.Unmarshal(data, &intent); uErr != nil || intent.Target == "" {
		return ops.RemoveDurable(intentPath)
	}
	if filepath.Base(intent.Target) != intent.Target || strings.Contains(intent.Target, "..") || !strings.HasSuffix(intent.Target, ".pcapng") {
		if logger != nil {
			logger.Warn("ignoring unsafe segment delete intent", "directory", sessionDir, "target", intent.Target)
		}
		return ops.RemoveDurable(intentPath)
	}
	targetPath := filepath.Join(sessionDir, intent.Target)
	if info, lErr := os.Lstat(targetPath); lErr == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing to complete delete intent for symlink %s", intent.Target)
		}
		if rmErr := ops.RemoveDurable(targetPath); rmErr != nil {
			return rmErr
		}
	} else if !errors.Is(lErr, os.ErrNotExist) {
		return lErr
	}
	return ops.RemoveDurable(intentPath)
}

func readRecovery(path string) (recoveryMetadata, error) {
	var best recoveryMetadata
	found := false
	var readErr error
	for _, candidate := range []string{path, path + ".part"} {
		data, err := os.ReadFile(candidate)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			readErr = errors.Join(readErr, err)
			continue
		}
		var state recoveryMetadata
		if err := json.Unmarshal(data, &state); err != nil {
			readErr = errors.Join(readErr, fmt.Errorf("decode %s: %w", candidate, err))
			continue
		}
		if !found || state.Generation > best.Generation {
			best = state
			found = true
		}
	}
	if found {
		return best, nil
	}
	if readErr != nil {
		return recoveryMetadata{}, readErr
	}
	return recoveryMetadata{}, os.ErrNotExist
}

func writeRecovery(path string, state recoveryMetadata) error {
	return writeRecoveryWithOps(nil, path, state)
}

func writeRecoveryWithOps(ops *storageio.FileOps, path string, state recoveryMetadata) error {
	if err := ops.WriteJSONAtomic(path, state, 0o640); err != nil {
		return err
	}
	// Clean up any legacy .part file only after the canonical file is committed.
	_ = ops.RemoveDurable(path + ".part")
	return nil
}

func (r *sessionRecorder) pruneOldest(reserve int64) error {
	if !r.rolling || r.config.MaxSessionSize <= 0 {
		return nil
	}
	intentPath := filepath.Join(r.sessionDir, deleteIntentFile)
	for r.metadata.TotalFileSize+reserve > r.config.MaxSessionSize {
		idx := -1
		for i, seg := range r.metadata.Segments {
			if seg.State == "" || seg.State == segmentStateFinalizedLocal {
				idx = i
				break
			}
		}
		if idx < 0 {
			break
		}
		oldest := r.metadata.Segments[idx]
		intent := deleteIntent{
			SchemaVersion: 1,
			Target:        oldest.File,
			SessionID:     r.metadata.SessionID,
			Size:          oldest.Size,
			CreatedAt:     time.Now().UTC(),
		}
		if err := r.ops.WriteJSONAtomic(intentPath, intent, 0o640); err != nil {
			r.metrics.observeStageError("prune")
			return fmt.Errorf("persist delete intent for %s: %w", oldest.File, err)
		}
		path := filepath.Join(r.sessionDir, oldest.File)
		if err := r.ops.RemoveDurable(path); err != nil {
			r.metrics.observeStageError("prune")
			return fmt.Errorf("delete oldest continuous segment %s: %w", oldest.File, err)
		}
		r.metadata.TotalFileSize -= oldest.Size
		r.metadata.Segments = append(r.metadata.Segments[:idx], r.metadata.Segments[idx+1:]...)
		if err := r.ops.RemoveDurable(intentPath); err != nil {
			r.metrics.observeStageError("prune")
			return fmt.Errorf("clear delete intent for %s: %w", oldest.File, err)
		}
		if r.metrics != nil {
			r.metrics.deletedSegments.Inc()
			r.metrics.deletedBytes.Add(float64(oldest.Size))
		}
	}
	r.retainedSize.Store(r.metadata.TotalFileSize)
	r.segmentCount.Store(int64(len(r.metadata.Segments)))
	return nil
}

func (r *sessionRecorder) writeMetadata(final bool) (err error) {
	started := time.Now()
	defer func() {
		if r.metrics != nil {
			r.metrics.manifestWriteDuration.Observe(time.Since(started).Seconds())
			if err != nil {
				r.metrics.observeStageError("manifest")
			}
		}
	}()
	data, err := json.Marshal(r.metadata)
	if err != nil {
		return fmt.Errorf("encode recording metadata: %w", err)
	}
	payload := append(data, '\n')
	partPath := filepath.Join(r.sessionDir, "metadata.json.part")
	if final || r.rolling {
		finalPath := filepath.Join(r.sessionDir, "metadata.json")
		if err := r.ops.WriteAtomic(finalPath, payload, 0o640); err != nil {
			return fmt.Errorf("finalize recording metadata: %w", err)
		}
		// Remove any in-progress .part only after metadata.json is durably committed.
		_ = r.ops.RemoveDurable(partPath)
	} else {
		if err := r.ops.WriteAtomic(partPath, payload, 0o640); err != nil {
			return fmt.Errorf("write recording metadata: %w", err)
		}
	}
	if r.metrics != nil {
		r.metrics.manifestBytes.Set(float64(len(payload)))
	}
	return nil
}
