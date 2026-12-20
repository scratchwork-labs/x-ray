package xray

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	k8stypes "k8s.io/apimachinery/pkg/types"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
)

// cellWriteTimeout bounds one Persist or Remove. The write runs under its own
// deadline, detached from the caller's cancellation: a client that hangs up
// must not leave a cell half written.
var cellWriteTimeout = 10 * time.Second

// lockCellWrites takes the syncer's write lock and returns the function that
// releases it. The write tools hold it from the store change through the
// persist and any undo, so two writes never interleave. A nil syncer (a server
// without a cluster) has nothing to serialize and gets a no-op.
func lockCellWrites(s *CellSyncer) (unlock func()) {
	if s == nil {
		return func() {}
	}
	s.writeMu.Lock()
	return s.writeMu.Unlock
}

// persistCell writes it to the cluster under cellWriteTimeout.
func persistCell(ctx context.Context, s *CellSyncer, it *MemoryItem, ns string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cellWriteTimeout)
	defer cancel()
	return s.Persist(ctx, it, ns)
}

// maxUndoMirrors bounds the reads of one cell in undoWrite.
const maxUndoMirrors = 5

// undoWrite takes snaps back in memory after their persist failed, then
// mirrors the cell each one stands for as the cache holds it. The undo puts
// back what the store held before the write; the cell is what the cluster says
// now. They differ when a restore of the cell (a GitOps controller) arrived in
// the persist window and Mirror skipped it as older than the pending write, or
// when a timed-out write landed after all. Mirroring with the cell's
// resourceVersion leaves memory saying what the cluster says.
//
// A reconcile may mirror a newer version while this one runs, so the cell is
// read again after each mirror until the version read is the one just mirrored:
// the cache only moves forward, so the last mirror is the newest. A cell the
// mirror changes has its vector taken from the cell's own embedding, or dropped,
// unless a reconcile has mirrored a newer version since. A cell that is gone on
// a re-read was deleted after the copy mirrored last was read: that copy is
// forgotten, if the store still holds it.
func (s *CellSyncer) undoWrite(ctx context.Context, ns string, snaps ...ItemSnapshot) {
	s.memory.UndoWrite(snaps...)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cellWriteTimeout)
	defer cancel()
	for _, snap := range snaps {
		mirrored := ""
		for range maxUndoMirrors {
			cell := &mcell.MemoryCell{}
			err := s.Get(ctx, k8stypes.NamespacedName{Namespace: ns, Name: cellResourceName(snap.ID)}, cell)
			if err != nil {
				if apierrors.IsNotFound(err) {
					// The cell was deleted after the copy mirrored last was read, and
					// its delete event has been consumed: that copy must not outlive it.
					s.memory.forgetMirrored(snap.ID, mirrored)
				} else {
					s.logger.Warn().Err(err).Str("id", snap.ID).Msg("undo: read cell failed; the cell watch reconciles it")
				}
				break
			}
			if cell.Spec.Kind == "system_configuration" || cell.ResourceVersion == mirrored {
				break
			}
			mirrored = cell.ResourceVersion
			if s.memory.MirrorCell(cell) {
				s.memory.seedMirrored(cell)
			}
		}
	}
}

// removeCell deletes the cell of id from the cluster under cellWriteTimeout.
func removeCell(ctx context.Context, s *CellSyncer, id, ns string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cellWriteTimeout)
	defer cancel()
	return s.Remove(ctx, id, ns)
}

// notSavedMsg is the text a write tool answers with when the cluster did not
// take the write: "not saved: <class>: <err>", the class being one of quota
// exceeded, conflict, timeout, API unavailable or refused. After a timeout (the
// write's deadline, the API server's, or the client connection's) or an
// unavailable API the write may have landed anyway, and the text says so.
func notSavedMsg(err error) string { return notSaved(err, "written") }

// notDeletedMsg is notSavedMsg for a delete: one that may have landed says the
// cell may have been deleted.
func notDeletedMsg(err error) string { return notSaved(err, "deleted") }

func notSaved(err error, done string) string {
	switch {
	case apierrors.IsForbidden(err) && strings.Contains(err.Error(), "exceeded quota"):
		return fmt.Sprintf("not saved: quota exceeded: %v", err)
	case apierrors.IsConflict(err):
		return fmt.Sprintf("not saved: conflict: %v", err)
	case errors.Is(err, context.DeadlineExceeded), apierrors.IsTimeout(err), apierrors.IsServerTimeout(err),
		errors.Is(err, os.ErrDeadlineExceeded), isNetTimeout(err):
		return fmt.Sprintf("not saved: timeout: %v; the cell may still have been %s; the cell watch reconciles it", err, done)
	case apierrors.IsServiceUnavailable(err), errors.Is(err, syscall.ECONNREFUSED):
		return fmt.Sprintf("not saved: API unavailable: %v; the cell may still have been %s; the cell watch reconciles it", err, done)
	default:
		return fmt.Sprintf("not saved: refused: %v", err)
	}
}

// isNetTimeout reports whether err is a network error that timed out.
func isNetTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// persistOutcome is what persistInOrder did: the ids it persisted, the ids it
// did not (the failed item and every one after it), and the error that stopped it.
type persistOutcome struct {
	Persisted, Failed []string
	Err               error
}

// persistInOrder persists items one by one. At the first error it logs it, takes
// snaps[i:] back in memory, the failed item's and those of the items it never tried,
// and stops. snaps[i] must be the snapshot of items[i], as the store's write
// methods return them.
func persistInOrder(ctx context.Context, logger zerolog.Logger, s *CellSyncer, ns string, items []*MemoryItem, snaps []ItemSnapshot) persistOutcome {
	var out persistOutcome
	for i, it := range items {
		if err := persistCell(ctx, s, it, ns); err != nil {
			logger.Error().Err(err).Str("id", it.ID).Msg("persist cell CR failed")
			s.undoWrite(ctx, ns, snaps[i:]...)
			out.Err = err
			for _, rest := range items[i:] {
				out.Failed = append(out.Failed, rest.ID)
			}
			return out
		}
		out.Persisted = append(out.Persisted, it.ID)
	}
	return out
}
