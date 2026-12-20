package xray

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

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
// by Mirror as older than the pending change; the undo must not leave memory
// holding the retired item the write began from. The refusing Update applies
// the restore and runs its reconcile, then turns the write away.
func TestMCPUpsert_RefusedAfterRestoreInPersistWindowIsActive(t *testing.T) {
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

	syncer.Client = interceptor.NewClient(syncer.Client.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, _ client.WithWatch, obj client.Object, _ ...client.UpdateOption) error {
			setCluster(t, c, key, "active", time.Now().Add(-time.Hour)) // Flux restores the manifest
			_, err := syncer.Reconcile(ctx, req)                        // Mirror skips it: a write is pending
			require.NoError(t, err)
			return errRefusedByTest
		},
	})
	srv, sid := persistServer(t, mem, syncer)

	out := callTool(t, srv, sid, "upsert_memory", map[string]any{
		"id": "doc-1", "kind": "stable_fact", "scope": "public", "subject": "policy", "title": "Access policy", "confidence": "high",
		"content": "Access to production requires a ticket and a reviewer."})

	assertNotSaved(t, out, "not saved: refused:")
	assert.Equal(t, "active", mem.GetItem("doc-1").Status, "memory follows the cluster, not the item the write began from")
}

// The undo reads the cell, a reconcile mirrors a newer version of it, and the
// version read first is mirrored after it: the undo reads again and ends on the
// newest.
func TestUndoWrite_ReadsAgainWhenAReconcileMirroredANewerVersion(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	syncer, c := refusingCellSyncer(t, mem, refuseMode{})
	req, key := undoRaceFixture(t, syncer, c)

	_, snaps := mem.Expire("doc-1")
	setCluster(t, c, key, "stale", time.Now()) // the write landed after all

	var armed atomic.Bool
	armed.Store(true)
	syncer.Client = interceptor.NewClient(syncer.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := cl.Get(ctx, k, obj, opts...); err != nil || !armed.CompareAndSwap(true, false) {
				return err
			}
			read := obj.DeepCopyObject() // the version the undo holds
			setCluster(t, c, key, "active", time.Now().Add(-time.Hour))
			_, err := syncer.Reconcile(ctx, req) // a newer version is mirrored meanwhile
			require.NoError(t, err)
			obj.(*mcell.MemoryCell).Spec = read.(*mcell.MemoryCell).Spec
			obj.SetResourceVersion(read.(metav1.Object).GetResourceVersion())
			return nil
		},
	})

	syncer.undoWrite(ctx, "ns", snaps...)
	assert.Equal(t, "active", mem.GetItem("doc-1").Status, "the newest version, not the one read first")
}

// The cell the undo mirrors brings its own vector, from its stored embedding, with
// no embedder request; the vector of the item the write began from is not kept.
func TestUndoWrite_SeedsTheMirroredCellFromItsEmbedding(t *testing.T) {
	ctx := context.Background()
	mem, calls := newSemanticStore(t)
	syncer, c := refusingCellSyncer(t, mem, refuseMode{})
	req, key := undoRaceFixture(t, syncer, c) // the reconcile embeds the cell and stores the vector
	require.NotEmpty(t, cellOf(t, c, "doc-1").Spec.Embedding)

	item, _ := mem.Expire("doc-1")
	require.NotNil(t, item)
	setCluster(t, c, key, "stale", time.Now())
	_, err := syncer.Reconcile(ctx, req)
	require.NoError(t, err)
	_, held := mem.cells.Embedding("doc-1")
	require.False(t, held, "a retired cell is out of the vector index")

	res, errMsg := mem.Upsert(ctx, "doc-1", "stable_fact", "public", "Access policy", "Access to production requires a ticket and a reviewer.", "policy", "", "", nil, nil)
	require.Empty(t, errMsg)
	setCluster(t, c, key, "active", time.Now().Add(-time.Hour)) // Flux restores the manifest, embedding and all
	requests := calls.Load()

	syncer.undoWrite(ctx, "ns", res.Snapshot)

	assert.Equal(t, "active", mem.GetItem("doc-1").Status)
	_, held = mem.cells.Embedding("doc-1")
	assert.True(t, held, "the restored cell is searchable by meaning")
	assert.Equal(t, requests, calls.Load(), "no embedder request")
}

// ── one test per undo call site: each fails if the site goes back to MemoryStore.UndoWrite ──

// landedCell asserts the store holds id as the cluster's cell, not as a local copy.
func landedCell(t *testing.T, mem *MemoryStore, c client.Client, id string) {
	t.Helper()
	it, ok := mem.eng.Get(id)
	require.True(t, ok, "the landed write is held")
	cell := cellOf(t, c, id)
	require.NotNil(t, cell)
	assert.True(t, it.CellOriginated, "held from the cell")
	assert.Equal(t, cell.ResourceVersion, it.ResourceVersion)
	assert.Equal(t, cell.Spec.Status, it.Status)
}

// reloadFromCells gives syncer a fresh store and has the watch deliver the cells
// of ids into it, as a restart does: each is held as the cluster's cell, with its
// resourceVersion seen. (A cell read back into the store that wrote it is older
// than the item by the stamp's lost sub-second, and is skipped.)
func reloadFromCells(t *testing.T, syncer *CellSyncer, ids ...string) *MemoryStore {
	t.Helper()
	syncer.memory = NewMemoryStore()
	for _, id := range ids {
		reconcile(t, syncer, cellResourceName(id))
		require.NotNil(t, syncer.memory.GetItem(id), id)
	}
	return syncer.memory
}

func TestMCPExpire_TimeoutAfterUpdateLandedFollowsTheCell(t *testing.T) {
	mem := NewMemoryStore()
	upsertItem(t, mem, "old", "note", "public", "Old", "an out of date note", "", nil)
	syncer, c := refusingCellSyncer(t, mem, refuseMode{UpdateThenFail: true})
	persistItems(t, c, mem, "old")
	mem = reloadFromCells(t, syncer, "old")
	srv, sid := persistServer(t, mem, syncer)

	out := callTool(t, srv, sid, "expire_memory", map[string]any{"id": "old"})

	assertNotSaved(t, out, "not saved: timeout:")
	require.Equal(t, "stale", cellOf(t, c, "old").Spec.Status)
	landedCell(t, mem, c, "old")
}

func TestMCPConsolidate_TimeoutAfterUpdateLandedFollowsTheCells(t *testing.T) {
	mem := NewMemoryStore()
	a, b := seedDuplicates(t, mem)
	syncer, c := refusingCellSyncer(t, mem, refuseMode{UpdateThenFail: true})
	persistItems(t, c, mem, a, b)
	mem = reloadFromCells(t, syncer, a, b)
	srv, sid := persistServer(t, mem, syncer)

	out := callTool(t, srv, sid, "consolidate_memory", map[string]any{"apply": true})

	assertNotSaved(t, out, "not saved: timeout:")
	retired := 0
	for _, id := range []string{a, b} {
		if cellOf(t, c, id).Spec.Status != "active" {
			retired++
		}
	}
	require.Equal(t, 1, retired, "the first persist landed")
	assertClusterMatchesStore(t, c, mem, a, b)
	for _, id := range []string{a, b} {
		if cellOf(t, c, id).Spec.Status != "active" {
			landedCell(t, mem, c, id)
		}
	}
}

func voiceLandedCell(t *testing.T, mem *MemoryStore, c client.Client) {
	t.Helper()
	list := &mcell.MemoryCellList{}
	require.NoError(t, c.List(context.Background(), list))
	require.Len(t, list.Items, 1, "the create landed")
	landedCell(t, mem, c, list.Items[0].Spec.ID)
	assert.Len(t, storeState(mem), 1)
}

func TestVoiceUpsert_TimeoutAfterCreateLandedFollowsTheCell(t *testing.T) {
	mem := NewMemoryStore()
	user := stableUserID("azure:user-a")
	syncer, c := refusingCellSyncer(t, mem, refuseMode{CreateThenFail: true})

	result, err := persistVoiceTool(t, mem, syncer, user, "upsert_memory").handler(context.Background(),
		map[string]any{"kind": "note", "scope": "private", "title": "Voice note", "content": "a note whose create landed"})

	require.NoError(t, err)
	assert.Contains(t, result, `"error":"not saved: timeout:`)
	voiceLandedCell(t, mem, c)
}

func TestVoiceSave_TimeoutAfterCreateLandedFollowsTheCell(t *testing.T) {
	mem := NewMemoryStore()
	user := stableUserID("azure:user-a")
	syncer, c := refusingCellSyncer(t, mem, refuseMode{CreateThenFail: true})

	result, err := persistVoiceTool(t, mem, syncer, user, "save_memory").handler(context.Background(),
		map[string]any{"title": "Session", "content": "what this session decided", "kind": "episodic"})

	require.NoError(t, err)
	assert.Contains(t, result, `"error":"not saved: timeout:`)
	voiceLandedCell(t, mem, c)
}
