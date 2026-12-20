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

func TestMCPExpire_TimeoutAfterUpdateLandedFollowsTheCell(t *testing.T) {
	mem := NewMemoryStore()
	upsertItem(t, mem, "old", "note", "public", "Old", "an out of date note", "", nil)
	syncer, c := refusingCellSyncer(t, mem, refuseMode{UpdateThenFail: true})
	persistItems(t, c, mem, "old")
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

// A write persists, and the informer cache still serves the version it replaced
// when a reconcile reads it: that version is not a newer cell than the write, and
// must not replace the item the write stored.
func TestPersist_LaggingCacheReconcileDoesNotReplaceTheWrittenItem(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	syncer, c := refusingCellSyncer(t, mem, refuseMode{})
	upsertItem(t, mem, "doc-1", "note", "public", "Doc", "content a", "", nil)
	require.NoError(t, syncer.Persist(ctx, mem.GetItem("doc-1"), "ns"))
	before := cellOf(t, c, "doc-1") // what a lagging cache keeps serving

	upsertItem(t, mem, "doc-1", "note", "public", "Doc", "content b", "", nil)
	require.NoError(t, syncer.Persist(ctx, mem.GetItem("doc-1"), "ns"))
	require.NotEqual(t, before.ResourceVersion, cellOf(t, c, "doc-1").ResourceVersion)

	syncer.Client = interceptor.NewClient(syncer.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
			before.DeepCopyInto(obj.(*mcell.MemoryCell))
			return nil
		},
	})
	reconcile(t, syncer, cellResourceName("doc-1"))

	assert.Equal(t, "content b", mem.GetItem("doc-1").Content, "the stale version of the cell is not a newer one")
}

// The landed update's event arrives inside the persist window and is taken for
// our write coming back; the write is then refused. The undo puts back the item
// and the version seen before the write, so the mirror of the landed cell that
// follows is taken.
func TestUndoWrite_EventInsidePersistWindowThenRefusedFollowsTheCluster(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	syncer, c := refusingCellSyncer(t, mem, refuseMode{})
	upsertItem(t, mem, "doc-1", "note", "public", "Doc", "content a", "", nil)
	require.NoError(t, syncer.Persist(ctx, mem.GetItem("doc-1"), "ns"))

	syncer.Client = interceptor.NewClient(syncer.Client.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, _ ...client.UpdateOption) error {
			landed := obj.(*mcell.MemoryCell).DeepCopy()
			landed.Spec.UpdatedAt = metav1.NewTime(time.Now().Add(-time.Hour))
			require.NoError(t, cl.Update(ctx, landed)) // the write lands
			reconcile(t, syncer, landed.Name)          // its event arrives inside the window
			return context.DeadlineExceeded            // and the caller is told it timed out
		},
	})
	srv, sid := persistServer(t, mem, syncer)

	out := callTool(t, srv, sid, "expire_memory", map[string]any{"id": "doc-1"})

	assertNotSaved(t, out, "not saved: timeout:")
	require.Equal(t, "stale", cellOf(t, c, "doc-1").Spec.Status)
	assert.Equal(t, "stale", mem.GetItem("doc-1").Status, "memory follows the cluster")
}

// roundTripThroughTheAPI makes the client answer a Create or Update as an API
// server does: with the cell as stored, whole seconds only.
func roundTripThroughTheAPI(syncer *CellSyncer) {
	stored := func(ctx context.Context, cl client.WithWatch, obj client.Object) error {
		return cl.Get(ctx, client.ObjectKeyFromObject(obj), obj)
	}
	syncer.Client = interceptor.NewClient(syncer.Client.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := cl.Create(ctx, obj, opts...); err != nil {
				return err
			}
			return stored(ctx, cl, obj)
		},
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if err := cl.Update(ctx, obj, opts...); err != nil {
				return err
			}
			return stored(ctx, cl, obj)
		},
	})
}

// A note carries a deadline of now plus its retention, to the nanosecond, while
// its cell keeps whole seconds. The version Persist recorded must still stand
// for the item, or an update that lands after a timeout is skipped as a local
// change.
func TestMCPExpire_NoteTimeoutAfterUpdateLandedFollowsTheCell(t *testing.T) {
	mem := NewMemoryStore()
	upsertItem(t, mem, "note-1", "note", "public", "Note", "a note with a deadline", "", nil)
	require.NotZero(t, mem.GetItem("note-1").StaleAfter.Nanosecond(), "the deadline has a sub-second part")
	syncer, c := refusingCellSyncer(t, mem, refuseMode{UpdateThenFail: true})
	roundTripThroughTheAPI(syncer)
	require.NoError(t, syncer.Persist(context.Background(), mem.GetItem("note-1"), "ns"))
	srv, sid := persistServer(t, mem, syncer)

	out := callTool(t, srv, sid, "expire_memory", map[string]any{"id": "note-1"})

	assertNotSaved(t, out, "not saved: timeout:")
	require.Equal(t, "stale", cellOf(t, c, "note-1").Spec.Status)
	assert.Equal(t, "stale", mem.GetItem("note-1").Status, "memory follows the landed cell")
}

// The undo reads a cell, the cell is deleted and its delete reconciled, and the
// undo then mirrors the copy it read. The next read finds nothing: the copy must
// not outlive the cell's deletion.
func TestUndoWrite_ForgetsTheMirroredCopyOfACellDeletedAfterTheRead(t *testing.T) {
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
			gone := &mcell.MemoryCell{}
			gone.Name, gone.Namespace = obj.GetName(), obj.GetNamespace()
			require.NoError(t, cl.Delete(ctx, gone)) // deleted after the read
			_, err := syncer.Reconcile(ctx, req)     // and its event consumed
			require.NoError(t, err)
			return nil
		},
	})

	syncer.undoWrite(ctx, "ns", snaps...)

	assert.Nil(t, mem.GetItem("doc-1"), "the deleted cell's item is gone")
}

// A reconcile has mirrored and seeded a newer version of the cell than the one
// the undo mirrored: the undo's seeding of its older copy leaves that vector.
func TestSeedMirrored_KeepsTheVectorOfANewerVersion(t *testing.T) {
	ctx := context.Background()
	mem, _ := newSemanticStore(t)
	syncer, c := refusingCellSyncer(t, mem, refuseMode{})
	req, _ := undoRaceFixture(t, syncer, c)
	older := cellOf(t, c, "doc-1")
	require.NotEmpty(t, older.Spec.Embedding)
	oldVec, held := mem.cells.Embedding("doc-1")
	require.True(t, held)

	newer := cellOf(t, c, "doc-1")
	newer.Spec.Content = "Access to production requires a ticket and a reviewer."
	newer.Spec.UpdatedAt = metav1.NewTime(time.Now())
	require.NoError(t, c.Update(ctx, newer))
	_, err := syncer.Reconcile(ctx, req) // mirrors the newer version and embeds it
	require.NoError(t, err)
	newVec, held := mem.cells.Embedding("doc-1")
	require.True(t, held)
	require.NotEqual(t, oldVec, newVec)

	mem.seedMirrored(older) // the undo, late with the older copy

	got, held := mem.cells.Embedding("doc-1")
	require.True(t, held)
	assert.Equal(t, newVec, got, "the newer version keeps its vector")
}
