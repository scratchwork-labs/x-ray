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
	"sigs.k8s.io/controller-runtime/pkg/event"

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
	return func() {
		s.memory.settleWrites()
		s.writeMu.Unlock()
	}
}

// persistCell writes it to the cluster under cellWriteTimeout.
func persistCell(ctx context.Context, s *CellSyncer, it *MemoryItem, ns string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cellWriteTimeout)
	defer cancel()
	return s.Persist(ctx, it, ns)
}

// undoWrite takes snaps back in memory after their persist failed, and has the
// reconcile path bring each cell to what the cluster says now. The undo puts
// back what the store held before the write, with the cell version seen then;
// the cell may differ: a restore of it (a GitOps controller) may have arrived in
// the persist window and been skipped as older than the pending write, or a
// timed-out write may have landed, or the cell may be gone. Only the reconcile
// path mirrors cells into the store and the vector index, one reconcile of a
// cell at a time, so the undo does not: it queues a reconcile of each cell, which
// reads the cache and applies the newest version, or forgets the item of a cell
// that is gone.
func (s *CellSyncer) undoWrite(ns string, snaps ...ItemSnapshot) {
	s.memory.UndoWrite(snaps...)
	for _, snap := range snaps {
		name := cellResourceName(snap.ID)
		s.idsMu.Lock()
		s.ids[name] = snap.ID // a delete carries only the name
		s.idsMu.Unlock()
		s.requeueCell(ns, name)
	}
}

// requeueCell asks the controller to reconcile the cell ns/name again. The
// buffer is large; when it is full the request waits on its own goroutine, until
// the controller stops, rather than blocking a write tool.
func (s *CellSyncer) requeueCell(ns, name string) {
	cell := &mcell.MemoryCell{}
	cell.Namespace, cell.Name = ns, name
	evt := event.GenericEvent{Object: cell}
	select {
	case s.requeue <- evt:
	default:
		go func() {
			select {
			case s.requeue <- evt:
			case <-s.stopped:
			}
		}()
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
			s.undoWrite(ns, snaps[i:]...)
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
