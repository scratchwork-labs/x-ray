package xray

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/pkg/memstore/hub"
	"github.com/triageagent-dev/x-ray/v2/pkg/memstore/index"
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

// drainRequeue runs the reconciles the undos queued, as the controller does, and
// reports how many there were.
func drainRequeue(t *testing.T, syncer *CellSyncer) int {
	t.Helper()
	n := 0
	for {
		select {
		case e := <-syncer.requeue:
			reconcile(t, syncer, e.Object.GetName())
			n++
		default:
			return n
		}
	}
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
	require.Positive(t, drainRequeue(t, syncer), "the undo queued a reconcile")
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
	require.Positive(t, drainRequeue(t, syncer), "the undo queued a reconcile")
	assert.Equal(t, "active", mem.GetItem("doc-1").Status, "memory follows the cluster, not the item the write began from")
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
	require.Positive(t, drainRequeue(t, syncer), "the undo queued a reconcile")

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
	require.Positive(t, drainRequeue(t, syncer), "the undo queued a reconcile")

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
	require.Positive(t, drainRequeue(t, syncer), "the undo queued a reconcile")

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
	require.Positive(t, drainRequeue(t, syncer), "the undo queued a reconcile")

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
	require.Positive(t, drainRequeue(t, syncer), "the undo queued a reconcile")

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
	require.Positive(t, drainRequeue(t, syncer), "the undo queued a reconcile")

	assertNotSaved(t, out, "not saved: timeout:")
	require.Equal(t, "stale", cellOf(t, c, "note-1").Spec.Status)
	assert.Equal(t, "stale", mem.GetItem("note-1").Status, "memory follows the landed cell")
}

// The cell is deleted and the undo puts the item back before the delete event
// is reconciled; the reconcile the undo queues finds the cell gone and forgets the
// item, though no earlier reconcile of the cell is known to this process.
func TestUndoWrite_ForgetsTheItemOfACellDeletedBeforeItsEvent(t *testing.T) {
	mem := NewMemoryStore()
	syncer, c := refusingCellSyncer(t, mem, refuseMode{})
	undoRaceFixture(t, syncer, c)
	_, snaps := mem.Expire("doc-1")
	require.NoError(t, c.Delete(context.Background(), cellOf(t, c, "doc-1")))
	syncer.idsMu.Lock()
	delete(syncer.ids, cellResourceName("doc-1"))
	syncer.idsMu.Unlock()

	syncer.undoWrite("ns", snaps...)
	mem.settleWrites() // the tool's release of the write lock
	require.NotNil(t, mem.GetItem("doc-1"), "the undo put the item back")
	require.Equal(t, 1, drainRequeue(t, syncer))

	assert.Nil(t, mem.GetItem("doc-1"), "the reconcile finds the cell gone")
}

// The undo puts back the item and queues a reconcile; that reconcile seeds the
// vector of the cell as the cluster holds it, from its stored embedding and with
// no embedder request.
func TestUndoWrite_ReconcileSeedsTheVectorFromTheCellsEmbedding(t *testing.T) {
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

	syncer.undoWrite("ns", res.Snapshot)
	require.Equal(t, 1, drainRequeue(t, syncer))

	assert.Equal(t, "active", mem.GetItem("doc-1").Status)
	got, held := mem.cells.Embedding("doc-1")
	require.True(t, held, "the restored cell is searchable by meaning")
	stored, err := index.DecodeEmbedding(cellOf(t, c, "doc-1").Spec.Embedding)
	require.NoError(t, err)
	assert.Equal(t, stored, got, "the vector is the cell's own")
	assert.Equal(t, requests, calls.Load(), "no embedder request")
}

// The echo of a landed retire reaches the store between the change and its
// snapshot, and is taken for our write coming back, which sets the seen version.
// The snapshot must keep the version seen when the change was made: after the
// undo, that retire is a version the store has not taken.
func TestSnapshot_SeenIsTheVersionOfTheChangeNotOfTheSnapshot(t *testing.T) {
	mem := NewMemoryStore()
	manifest := publicCell("doc-1", "policy text")
	manifest.Spec.UpdatedAt = metav1.NewTime(time.Now().Add(-time.Hour))
	manifest.ResourceVersion = "1"
	require.True(t, mem.MirrorCell(manifest))
	retired := manifest.DeepCopy()
	retired.Spec.Status = "stale"
	retired.Spec.UpdatedAt = metav1.NewTime(time.Now().Add(-2 * time.Hour)) // older than the manifest
	retired.ResourceVersion = "2"
	snapshotGap = func() { mem.MirrorCell(retired) }
	defer func() { snapshotGap = nil }()

	_, snaps := mem.Expire("doc-1")
	snapshotGap = nil
	require.Equal(t, "stale", mem.GetItem("doc-1").Status)
	mem.UndoWrite(snaps...)
	require.Equal(t, "active", mem.GetItem("doc-1").Status)

	assert.True(t, mem.MirrorCell(retired), "the cluster's retire is a new version after the undo")
	assert.Equal(t, "stale", mem.GetItem("doc-1").Status)
}

// A shared item is forgotten and a tool recreates the id as a private one before
// the removal is announced: shared clients lose the shared item, and the private
// one reaches its owner alone.
func TestForgetCell_ARecreationAsPrivateStillTakesTheSharedItemFromEveryClient(t *testing.T) {
	mem := NewMemoryStore()
	others, stopOthers := mem.hub.Subscribe("other-hash")
	owner, stopOwner := mem.hub.Subscribe("owner")
	defer stopOthers()
	defer stopOwner()
	require.True(t, mem.MirrorCell(publicCell("doc-1", "policy text")))
	ops := func(ch <-chan hub.Frame) []string {
		var out []string
		for {
			select {
			case f := <-ch:
				var evt struct{ Op string }
				require.NoError(t, json.Unmarshal(f.Data, &evt))
				out = append(out, evt.Op)
			case <-time.After(100 * time.Millisecond):
				return out
			}
		}
	}
	require.Equal(t, []string{"upsert"}, ops(others))
	require.Equal(t, []string{"upsert"}, ops(owner))
	forgetGap = func(id string) {
		_, errMsg := mem.Upsert(context.Background(), id, "note", "private", "Doc", "mine", "owner", "", "", nil, nil)
		require.Empty(t, errMsg)
	}
	defer func() { forgetGap = nil }()

	mem.ForgetCell("doc-1")

	// Announcing the same state twice is harmless, so the sequences are judged by
	// what they end in, not by their length.
	got := ops(others)
	require.NotEmpty(t, got, "other clients are told")
	assert.Equal(t, "delete", got[0], "other clients lose the shared item...")
	assert.NotContains(t, got, "upsert", "...and never see the private one")
	got = ops(owner)
	require.NotEmpty(t, got)
	assert.Equal(t, "delete", got[0], "the owner loses the shared item...")
	assert.Equal(t, "upsert", got[len(got)-1], "...then gets the private one")
}

// A reconcile that finds its cell gone does not forget an item a write tool has
// changed and not yet settled: it may be the one that write made. It looks again.
// Any other item goes at once, though writes are queued behind the lock.
func TestReconcile_DoesNotForgetAnItemWhileItsWriteIsInFlight(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	syncer, c := refusingCellSyncer(t, mem, refuseMode{})
	req, _ := undoRaceFixture(t, syncer, c)
	require.NoError(t, c.Delete(ctx, cellOf(t, c, "doc-1")))

	unlock := lockCellWrites(syncer)
	mem.Expire("doc-1") // the tool's change of the item
	res, err := syncer.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.NotZero(t, res.RequeueAfter, "asks to look again")
	assert.NotNil(t, mem.GetItem("doc-1"), "the item of a write in flight stays")
	unlock()

	_, err = syncer.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.Nil(t, mem.GetItem("doc-1"), "forgotten once the write is settled")
}

func TestReconcile_ForgetsAnUnrelatedItemWhileWritesAreQueued(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	syncer, c := refusingCellSyncer(t, mem, refuseMode{})
	req, _ := undoRaceFixture(t, syncer, c) // doc-1
	require.NoError(t, c.Delete(ctx, cellOf(t, c, "doc-1")))

	unlock := lockCellWrites(syncer) // a write tool is in flight, on another item
	defer unlock()
	_, err := syncer.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.Nil(t, mem.GetItem("doc-1"), "an item no write has changed is forgotten now")
}

// A create and a delete of a cell reach the controller as one reconcile that
// never sees the cell; the item this process persisted is still forgotten.
func TestPersist_RecordsTheIdSoAMergedCreateAndDeleteForgetsTheItem(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	syncer, c := refusingCellSyncer(t, mem, refuseMode{})
	upsertItem(t, mem, "note-1", "note", "public", "Note", "a note", "", nil)
	require.NoError(t, syncer.Persist(ctx, mem.GetItem("note-1"), "ns"))
	mem.settleWrites() // the tool has returned
	require.NoError(t, c.Delete(ctx, cellOf(t, c, "note-1")))

	reconcile(t, syncer, cellResourceName("note-1")) // never saw the cell

	assert.Nil(t, mem.GetItem("note-1"))
}

// The keeper of a consolidation group that retires three items takes its Before
// and Seen from the first retire and its Stored from the last: a refused write is
// taken back whole, and one that landed is brought in by the reconcile.
func seedTriplicates(t *testing.T, mem *MemoryStore) []string {
	t.Helper()
	ctx := context.Background()
	mem.SetWriteDedup(false)
	text := "The edge cache keeps responses for sixty seconds before revalidating against the origin server"
	var ids []string
	for i, conf := range []string{"medium", "medium", "high"} {
		res, errMsg := mem.Upsert(ctx, "", "stable_fact", "public", fmt.Sprintf("TTL %d", i), text, "", conf, "", nil, nil)
		require.Empty(t, errMsg)
		ids = append(ids, res.ID)
	}
	return ids
}

func TestConsolidateThree_RefusedIsTakenBackWhole(t *testing.T) {
	mem := NewMemoryStore()
	ids := seedTriplicates(t, mem)
	syncer, c := refusingCellSyncer(t, mem, refuseMode{Update: errRefusedByTest})
	persistItems(t, c, mem, ids...)
	before := storeState(mem)
	srv, sid := persistServer(t, mem, syncer)

	out := callTool(t, srv, sid, "consolidate_memory", map[string]any{"apply": true})

	assertNotSaved(t, out, "not saved: refused:")
	assert.Equal(t, before, storeState(mem), "all three items are as before, the keeper without its Supersedes")
}

func TestConsolidateThree_LandedIsBroughtInByTheReconcile(t *testing.T) {
	mem := NewMemoryStore()
	ids := seedTriplicates(t, mem)
	syncer, c := refusingCellSyncer(t, mem, refuseMode{UpdateThenFail: true})
	persistItems(t, c, mem, ids...)
	srv, sid := persistServer(t, mem, syncer)

	out := callTool(t, srv, sid, "consolidate_memory", map[string]any{"apply": true})

	assertNotSaved(t, out, "not saved: timeout:")
	require.Positive(t, drainRequeue(t, syncer))
	retired := 0
	for _, id := range ids {
		if cellOf(t, c, id).Spec.Status == "superseded" {
			retired++
		}
	}
	// Only the first persist landed: one retire, and the keeper's cell is untouched.
	require.Equal(t, 1, retired)
	for _, id := range ids {
		assert.Equal(t, cellOf(t, c, id).Spec.Status, mem.GetItem(id).Status, id)
	}
}

// Requests that wait to be queued do not outlive the controller.
func TestRequeueCell_WaitingRequestsEndWhenTheControllerStops(t *testing.T) {
	syncer := NewCellSyncer(nil, NewMemoryStore(), zerolog.Nop())
	before := runtime.NumGoroutine()
	for range cap(syncer.requeue) + 50 { // 50 do not fit
		syncer.requeueCell("ns", "doc")
	}
	require.GreaterOrEqual(t, runtime.NumGoroutine(), before+50)

	close(syncer.stopped)

	assert.Eventually(t, func() bool { return runtime.NumGoroutine() < before+10 }, 2*time.Second, 10*time.Millisecond)
}
