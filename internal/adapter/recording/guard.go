package recording

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/adapter/storageio"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

const (
	defaultGuardInterval      = 2 * time.Second
	defaultAccountingInterval = 30 * time.Second
	guardStalenessMultiplier  = 3
)

var accountingCategories = []string{
	"normal",
	"continuous",
	"logs",
	"part",
	"quarantine",
	"metadata",
	"upload_pending",
}

type fsSnapshot struct {
	stats     storageio.FSStats
	err       error
	sampledAt time.Time
}

type accountingSnapshot struct {
	byCategory map[string]int64
	total      int64
	err        error
	sampledAt  time.Time
}

type guardBreachError struct {
	reason string
	detail string
}

func (e *guardBreachError) Error() string {
	if e.detail != "" {
		return "storage_guard_" + e.reason + ": " + e.detail
	}
	return "storage_guard_" + e.reason
}

// spoolGuard caches periodic statfs and root disk accounting snapshots so
// admission and hot-path checks run without per-packet syscalls or global locks.
// Missing, errored, or stale snapshots fail closed for recording (Plan Rv2 6.1).
type spoolGuard struct {
	root               string
	ops                *storageio.FileOps
	metrics            *Metrics
	logger             *slog.Logger
	minFreeBytes       int64
	minFreeInodes      uint64
	maxSpoolSize       int64
	guardInterval      time.Duration
	accountingInterval time.Duration
	nowFn              func() time.Time

	fsSnap  atomic.Pointer[fsSnapshot]
	accSnap atomic.Pointer[accountingSnapshot]
}

func newSpoolGuard(root string, cfg Config, ops *storageio.FileOps, metrics *Metrics, logger *slog.Logger) *spoolGuard {
	gi := cfg.GuardInterval
	if gi <= 0 {
		gi = defaultGuardInterval
	}
	ai := cfg.AccountingInterval
	if ai <= 0 {
		ai = defaultAccountingInterval
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &spoolGuard{
		root:               root,
		ops:                ops,
		metrics:            metrics,
		logger:             logger,
		minFreeBytes:       cfg.MinFreeBytes,
		minFreeInodes:      cfg.MinFreeInodes,
		maxSpoolSize:       cfg.MaxSpoolSize,
		guardInterval:      gi,
		accountingInterval: ai,
		nowFn:              nowFn,
	}
}

func (g *spoolGuard) enabled() bool {
	return g != nil && (g.minFreeBytes > 0 || g.minFreeInodes > 0 || g.maxSpoolSize > 0)
}

func (g *spoolGuard) fsEnabled() bool {
	return g != nil && (g.minFreeBytes > 0 || g.minFreeInodes > 0)
}

func (g *spoolGuard) accountingEnabled() bool {
	return g != nil && g.maxSpoolSize > 0
}

func (g *spoolGuard) refreshFS() {
	if g == nil {
		return
	}
	now := g.nowFn()
	stats, err := g.ops.StatFilesystem(g.root)
	g.fsSnap.Store(&fsSnapshot{stats: stats, err: err, sampledAt: now})
	if g.metrics != nil {
		if err == nil {
			g.metrics.spoolFSFreeBytes.Set(float64(stats.FreeBytes))
			if stats.InodesSupported {
				g.metrics.spoolFSFreeInodes.Set(float64(stats.FreeInodes))
			}
		}
		g.metrics.spoolGuardAge.Set(0)
	}
	if err != nil && g.logger != nil {
		g.logger.Warn("spool statfs refresh failed", "root", g.root, "error", err)
	}
}

func (g *spoolGuard) refreshAccounting(ctx context.Context) {
	if g == nil {
		return
	}
	now := g.nowFn()
	totals := make(map[string]int64, len(accountingCategories))
	for _, cat := range accountingCategories {
		totals[cat] = 0
	}
	var sum int64
	walkErr := filepath.WalkDir(g.root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if entry.Type()&os.ModeSymlink != 0 {
			if entry.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if entry.IsDir() {
			return nil
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			if os.IsNotExist(infoErr) {
				return nil
			}
			return infoErr
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		sz := info.Size()
		cat := classifySpoolFile(g.root, path, entry.Name())
		totals[cat] += sz
		sum += sz
		return nil
	})
	g.accSnap.Store(&accountingSnapshot{byCategory: totals, total: sum, err: walkErr, sampledAt: now})
	if g.metrics != nil {
		if walkErr == nil {
			for _, cat := range accountingCategories {
				g.metrics.spoolAccountedBytes.WithLabelValues(cat).Set(float64(totals[cat]))
			}
		}
		g.metrics.spoolAccountingAge.Set(0)
	}
	if walkErr != nil && ctx.Err() == nil && g.logger != nil {
		g.logger.Warn("spool background accounting failed", "root", g.root, "error", walkErr)
	}
}

func classifySpoolFile(root, fullPath, base string) string {
	rel, err := filepath.Rel(root, fullPath)
	if err != nil {
		return "normal"
	}
	slash := filepath.ToSlash(rel)
	parts := strings.Split(slash, "/")
	for _, p := range parts[:len(parts)-1] {
		if p == quarantineDirName {
			return "quarantine"
		}
	}
	if strings.HasSuffix(base, ".pcapng.part") || strings.HasSuffix(base, ".log.part") || strings.Contains(base, ".tmp-") {
		return "part"
	}
	if base == "metadata.json" || base == "metadata.json.part" ||
		base == recoveryFile || base == recoveryFile+".part" ||
		base == "log-recovery.json" || base == "log-recovery.json.part" ||
		base == deleteIntentFile || base == cleanupIntentFile ||
		base == storageio.LockFileName {
		return "metadata"
	}
	if len(parts) > 1 {
		switch parts[0] {
		case "logs":
			return "logs"
		case "continuous":
			return "continuous"
		}
	}
	return "normal"
}

func (g *spoolGuard) check() (reason string, detail string, ok bool) {
	if !g.enabled() {
		return "", "", true
	}
	now := g.nowFn()
	if g.fsEnabled() {
		snap := g.fsSnap.Load()
		maxAge := guardStalenessMultiplier * g.guardInterval
		if snap == nil {
			return "guard_stale", "statfs sample unavailable", false
		}
		age := now.Sub(snap.sampledAt)
		if g.metrics != nil && age >= 0 {
			g.metrics.spoolGuardAge.Set(age.Seconds())
		}
		if age > maxAge {
			return "guard_stale", fmt.Sprintf("statfs sample age %s exceeds max %s", age.Round(time.Millisecond), maxAge), false
		}
		if snap.err != nil {
			return "guard_stale", fmt.Sprintf("statfs error: %v", snap.err), false
		}
		if g.minFreeBytes > 0 && snap.stats.FreeBytes < uint64(g.minFreeBytes) {
			return "free_bytes", fmt.Sprintf("free=%d below min=%d", snap.stats.FreeBytes, g.minFreeBytes), false
		}
		if g.minFreeInodes > 0 && snap.stats.InodesSupported && snap.stats.FreeInodes < g.minFreeInodes {
			return "free_inodes", fmt.Sprintf("free_inodes=%d below min=%d", snap.stats.FreeInodes, g.minFreeInodes), false
		}
	}
	if g.accountingEnabled() {
		asnap := g.accSnap.Load()
		maxAge := guardStalenessMultiplier * g.accountingInterval
		if asnap == nil {
			return "guard_stale", "root accounting sample unavailable", false
		}
		age := now.Sub(asnap.sampledAt)
		if g.metrics != nil && age >= 0 {
			g.metrics.spoolAccountingAge.Set(age.Seconds())
		}
		if age > maxAge {
			return "guard_stale", fmt.Sprintf("accounting sample age %s exceeds max %s", age.Round(time.Millisecond), maxAge), false
		}
		if asnap.err != nil {
			return "guard_stale", fmt.Sprintf("accounting error: %v", asnap.err), false
		}
		if asnap.total >= g.maxSpoolSize {
			return "spool_size", fmt.Sprintf("accounted=%d reached max_spool_size=%d", asnap.total, g.maxSpoolSize), false
		}
	}
	return "", "", true
}

func (g *spoolGuard) checkAdmissionError() error {
	reason, detail, ok := g.check()
	if ok {
		return nil
	}
	return &ports.RecordingAdmissionError{Reason: reason, Detail: detail}
}

func (g *spoolGuard) run(ctx context.Context) {
	fsTicker := time.NewTicker(g.guardInterval)
	accTicker := time.NewTicker(g.accountingInterval)
	defer fsTicker.Stop()
	defer accTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-fsTicker.C:
			if g.fsEnabled() {
				g.refreshFS()
			}
		case <-accTicker.C:
			g.refreshAccounting(ctx)
		}
	}
}
