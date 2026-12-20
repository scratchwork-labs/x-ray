package xray

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
)

// undoRaceFixture reconciles a GitOps manifest (active, stamped an hour ago)
// into mem and returns what a test needs to play the cluster's side.
func undoRaceFixture(t *testing.T, syncer *CellSyncer, c client.Client) (ctrl.Request, k8stypes.NamespacedName) {
	t.Helper()
	cell := &mcell.MemoryCell{Spec: mcell.MemoryCellSpec{
		ID: "doc-1", Kind: "stable_fact", Scope: "public", Subject: "policy", Title: "Access policy",
		Content: "Access to production requires a ticket.", Status: "active",
		UpdatedAt: metav1.NewTime(time.Now().Add(-time.Hour)),
	}}
	cell.Name, cell.Namespace = cellResourceName("doc-1"), "ns"
	require.NoError(t, c.Create(context.Background(), cell))
	key := k8stypes.NamespacedName{Namespace: "ns", Name: cell.Name}
	req := ctrl.Request{NamespacedName: key}
	_, err := syncer.Reconcile(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, "active", syncer.memory.GetItem("doc-1").Status)
	return req, key
}

// setCluster rewrites the cell as the cluster holds it: a status and a stamp,
// under a new resourceVersion.
func setCluster(t *testing.T, c client.Client, key k8stypes.NamespacedName, status string, stamp time.Time) {
	t.Helper()
	cell := &mcell.MemoryCell{}
	require.NoError(t, c.Get(context.Background(), key, cell))
	cell.Spec.Status = status
	cell.Spec.UpdatedAt = metav1.NewTime(stamp)
	require.NoError(t, c.Update(context.Background(), cell))
}

// F2: a refused expire is undone, then Flux restores the cell with its older
// stamp; the restore is taken.
func TestMCPExpire_RefusedThenGitOpsRestoreIsActive(t *testing.T) {
	mem := NewMemoryStore()
	syncer, c := refusingCellSyncer(t, mem, refuseMode{Update: errRefusedByTest})
	req, key := undoRaceFixture(t, syncer, c)
	srv, sid := persistServer(t, mem, syncer)

	out := callTool(t, srv, sid, "expire_memory", map[string]any{"id": "doc-1"})
	assertNotSaved(t, out, "not saved: refused:")
	require.Equal(t, "active", mem.GetItem("doc-1").Status, "undone")

	setCluster(t, c, key, "stale", time.Now()) // someone retires it for real
	_, err := syncer.Reconcile(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, "stale", mem.GetItem("doc-1").Status)
	setCluster(t, c, key, "active", time.Now().Add(-time.Hour)) // Flux restores the manifest
	_, err = syncer.Reconcile(context.Background(), req)
	require.NoError(t, err)
	assert.Equal(t, "active", mem.GetItem("doc-1").Status)
}

// A restore that arrives inside the persist window of a refused write is skipped
// by Mirror as older than the pending change; the undo must not put back the
// retired item the write started from over what the cluster now holds.
func TestUndoWrite_MirrorsRestoreThatArrivedInPersistWindow(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	syncer, c := refusingCellSyncer(t, mem, refuseMode{})
	req, key := undoRaceFixture(t, syncer, c)

	item, _ := mem.Expire("doc-1")
	require.NotNil(t, item)
	setCluster(t, c, key, "stale", time.Now()) // the retire lands and is read back
	_, err := syncer.Reconcile(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "stale", mem.GetItem("doc-1").Status)

	// A second write on the retired item starts its persist window.
	res, errMsg := mem.Upsert(ctx, "doc-1", "stable_fact", "public", "Access policy", "Access to production requires a ticket and a reviewer.", "policy", "", "", nil, nil)
	require.Empty(t, errMsg)
	// Flux restores the manifest meanwhile; Mirror skips it as older than the pending write.
	setCluster(t, c, key, "active", time.Now().Add(-time.Hour))
	_, err = syncer.Reconcile(ctx, req)
	require.NoError(t, err)

	syncer.undoWrite(ctx, "ns", res.Snapshot) // the write was refused
	assert.Equal(t, "active", mem.GetItem("doc-1").Status, "memory follows the cluster, not the item the write began from")
}

// A write that timed out but landed, its event read before the undo, leaves
// memory following the landed cell.
func TestUndoWrite_MirrorsCellThatLandedAfterTimeout(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	syncer, c := refusingCellSyncer(t, mem, refuseMode{})
	_, key := undoRaceFixture(t, syncer, c)

	item, snaps := mem.Expire("doc-1")
	require.NotNil(t, item)
	setCluster(t, c, key, "stale", time.Now()) // it landed after the deadline

	syncer.undoWrite(ctx, "ns", snaps...)
	assert.Equal(t, "stale", mem.GetItem("doc-1").Status, "the cluster says retired")
}
