package xray

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/pkg/memstore/hub"
	"github.com/triageagent-dev/x-ray/v2/pkg/memstore/index"
)

// changeRecorder is a hub transport that keeps every shared change in order.
type changeRecorder struct {
	mu   sync.Mutex
	last map[string]hub.ChangeEvent
	hist []string
}

func (r *changeRecorder) PublishHit(hub.HitEvent) {}

func (r *changeRecorder) PublishChange(evt hub.ChangeEvent) {
	id := evt.ID
	if it, ok := evt.Item.(*MemoryItem); ok {
		id = it.ID
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.last[id] = evt
	c := ""
	if it, ok := evt.Item.(*MemoryItem); ok {
		c = it.Content + "/" + it.Status
	}
	r.hist = append(r.hist, evt.Op+" "+c)
}

func (r *changeRecorder) lastOf(id string) (hub.ChangeEvent, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.last[id]
	return e, ok
}

// stressIDs are the cells the stress test works on; doc-2 is the one doc-1 is
// superseded by.
var stressIDs = []string{"doc-1", "doc-2"}

// stressWorld is a syncer over a fake cluster with the controller's behaviour:
// one reconcile at a time, fed by the events of every cluster write, by the
// reconciles the undos queue, and by the retries a reconcile asks for.
type stressWorld struct {
	t      *testing.T
	mem    *MemoryStore
	syncer *CellSyncer
	c      client.Client // the fake underneath, written by the mutator
	rec    *changeRecorder
	events chan string

	busy sync.Mutex // held while a reconcile runs
	stop chan struct{}
	done sync.WaitGroup

	rvMu          sync.Mutex
	rvFloor       map[string]int // the highest resourceVersion a cell of this name has had
	echo          atomic.Bool    // a landed write's event arrives before the change is snapshotted
	recreate      atomic.Bool    // a tool recreates a forgotten item as a private one
	privSnapsMu   sync.Mutex
	privSnaps     []ItemSnapshot
	retries       atomic.Int64 // retries scheduled and not yet delivered
	superseded    atomic.Int64
	privRecreated atomic.Int64
	echoed        atomic.Int64
	echoedNow     atomic.Bool // the echo of this cycle has landed doc-1
	forgets       atomic.Int64
}

func newStressWorld(t *testing.T) *stressWorld {
	mem, _ := newSemanticStore(t)
	rec := &changeRecorder{last: map[string]hub.ChangeEvent{}}
	mem.hub = hub.New(rec)
	syncer, c := refusingCellSyncer(t, mem, refuseMode{})
	w := &stressWorld{t: t, mem: mem, syncer: syncer, c: c, rec: rec, events: make(chan string, 1<<16), stop: make(chan struct{}), rvFloor: map[string]int{}}
	note := func(obj client.Object) {
		w.noteRV(obj)
		w.events <- obj.GetName()
	}
	syncer.Client = interceptor.NewClient(syncer.Client.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			err := cl.Create(ctx, obj, opts...)
			if err == nil {
				note(obj)
			}
			return err
		},
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			err := cl.Update(ctx, obj, opts...)
			if err == nil {
				note(obj)
			}
			return err
		},
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			err := cl.Delete(ctx, obj, opts...)
			if err == nil {
				note(obj)
			}
			return err
		},
	})
	snapshotGap = func() {
		// The echo of a landed retire arrives between the change and its snapshot.
		if it, ok := w.mem.eng.Get("doc-1"); ok && w.echo.Load() && it.Status == "superseded" {
			w.echoed.Add(1)
			w.echoedNow.Store(true)
			w.land("doc-1")
			w.waitIdle()
		}
	}
	forgetGap = func(id string) {
		// A tool recreates the forgotten item as a private one, before the
		// removal is announced.
		if id == "doc-1" {
			w.forgets.Add(1)
		}
		if id == "doc-1" && w.recreate.CompareAndSwap(true, false) {
			res, errMsg := w.mem.Upsert(context.Background(), "doc-1", "note", "private", "Doc", "private", "owner", "", "", nil, nil)
			if errMsg == "" {
				w.privSnapsMu.Lock()
				w.privSnaps = append(w.privSnaps, res.Snapshot)
				w.privSnapsMu.Unlock()
				w.privRecreated.Add(1)
			}
		}
	}
	t.Cleanup(func() { snapshotGap, forgetGap = nil, nil })
	w.done.Add(1)
	go w.controller()
	return w
}

// noteRV records the resourceVersion of a cell the cluster has just taken.
func (w *stressWorld) noteRV(obj client.Object) {
	rv, err := strconv.Atoi(obj.GetResourceVersion())
	if err != nil {
		return
	}
	w.rvMu.Lock()
	defer w.rvMu.Unlock()
	w.rvFloor[obj.GetName()] = max(w.rvFloor[obj.GetName()], rv)
}

// create makes the cell, then touches it until its resourceVersion is above any
// the name has had: an API server's resourceVersions never repeat, the fake
// client's start again at 1 for a recreated cell.
func (w *stressWorld) create(cell *mcell.MemoryCell) bool {
	ctx := context.Background()
	w.rvMu.Lock()
	floor := w.rvFloor[cell.Name]
	w.rvMu.Unlock()
	if w.c.Create(ctx, cell) != nil {
		return false
	}
	w.noteRV(cell)
	for {
		rv, _ := strconv.Atoi(cell.ResourceVersion)
		if rv > floor {
			break
		}
		cell.Labels = map[string]string{"touch": cell.ResourceVersion}
		if w.c.Update(ctx, cell) != nil {
			break
		}
		w.noteRV(cell)
	}
	w.events <- cell.Name
	return true
}

func (w *stressWorld) reconcile(name string) {
	w.busy.Lock()
	defer w.busy.Unlock()
	res, err := w.syncer.Reconcile(context.Background(), ctrl.Request{NamespacedName: k8stypes.NamespacedName{Namespace: "ns", Name: name}})
	assert.NoError(w.t, err)
	if res.RequeueAfter > 0 && res.RequeueAfter <= pendingWriteRetry {
		// The reconcile found a write in flight; look again shortly.
		w.retries.Add(1)
		time.AfterFunc(5*time.Millisecond, func() {
			defer w.retries.Add(-1)
			select {
			case w.events <- name:
			case <-w.stop:
			}
		})
	}
}

func (w *stressWorld) controller() {
	defer w.done.Done()
	for {
		select {
		case <-w.stop:
			return
		case name := <-w.events:
			w.reconcile(name)
		case e := <-w.syncer.requeue:
			w.reconcile(e.Object.GetName())
		}
	}
}

// idle reports whether no event or queued reconcile is left and none is running.
func (w *stressWorld) idle() bool {
	w.busy.Lock()
	defer w.busy.Unlock()
	return len(w.events) == 0 && len(w.syncer.requeue) == 0
}

// waitIdle waits until the controller has caught up.
func (w *stressWorld) waitIdle() {
	for n, deadline := 0, time.Now().Add(20*time.Second); n < 3; time.Sleep(2 * time.Millisecond) {
		require.True(w.t, time.Now().Before(deadline), "the controller did not catch up")
		if w.idle() {
			n++
		} else {
			n = 0
		}
	}
}

// quiesce waits until the controller has nothing left to do, then stops it.
func (w *stressWorld) quiesce() {
	for {
		w.waitIdle()
		if w.retries.Load() == 0 && w.idle() {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	close(w.stop)
	w.done.Wait()
}

// land writes the cell of id as the store holds the item now, as a write that
// landed in the cluster.
func (w *stressWorld) land(id string) { w.landAt(id, time.Now()) }

// landAt is land with the stamp the cell carries.
func (w *stressWorld) landAt(id string, stamp time.Time) {
	it, ok := w.mem.eng.Get(id)
	if !ok {
		return
	}
	ctx := context.Background()
	spec := specOf(viewOf(it), "")
	spec.UpdatedAt = metav1.NewTime(stamp)
	key := k8stypes.NamespacedName{Namespace: "ns", Name: cellResourceName(id)}
	cell := &mcell.MemoryCell{}
	if err := w.c.Get(ctx, key, cell); apierrors.IsNotFound(err) {
		cell.Name, cell.Namespace, cell.Spec = key.Name, key.Namespace, spec
		w.create(cell)
		return
	}
	embedding, fingerprint := cell.Spec.Embedding, cell.Annotations[index.FingerprintAnnotation]
	cell.Spec = spec
	cell.Spec.Embedding = embedding // the embedding stays until the reconcile re-embeds
	if cell.Annotations == nil {
		cell.Annotations = map[string]string{}
	}
	cell.Annotations[index.FingerprintAnnotation] = fingerprint
	if w.c.Update(ctx, cell) == nil {
		w.events <- key.Name
	}
}

// mutate is one change of the cluster by someone else: an update, an update of
// the embedding alone, a retire or restore, a delete, a recreate.
func (w *stressWorld) mutate(rnd *rand.Rand, n int) {
	ctx := context.Background()
	id := stressIDs[rnd.Intn(len(stressIDs))]
	key := k8stypes.NamespacedName{Namespace: "ns", Name: cellResourceName(id)}
	cell := &mcell.MemoryCell{}
	err := w.c.Get(ctx, key, cell)
	if apierrors.IsNotFound(err) {
		cell = &mcell.MemoryCell{}
		cell.Name, cell.Namespace = key.Name, key.Namespace
		cell.Spec = mcell.MemoryCellSpec{ID: id, Kind: "note", Scope: "public", Title: "Doc",
			Content: fmt.Sprintf("recreated %d", n), Status: "active", UpdatedAt: metav1.Now()}
		w.create(cell)
		return
	}
	require.NoError(w.t, err)
	switch rnd.Intn(5) {
	case 0:
		cell.Spec.Content, cell.Spec.UpdatedAt = fmt.Sprintf("content %d", n), metav1.Now()
	case 1:
		enc := index.EncodeEmbedding(textVec(fmt.Sprintf("embedding %d", n)))
		cell.Spec.Embedding = enc
		if cell.Annotations == nil {
			cell.Annotations = map[string]string{}
		}
		cell.Annotations[index.FingerprintAnnotation] = w.mem.cells.EmbeddingFingerprint(entryOfCell(cell), enc)
	case 2:
		if rnd.Intn(2) == 0 {
			cell.Spec.Status = "stale"
		} else {
			cell.Spec.Status = "active"
		}
		cell.Spec.UpdatedAt = metav1.Now()
	case 3:
		if w.c.Delete(ctx, cell) == nil {
			w.events <- key.Name
		}
		if id == "doc-1" {
			w.recreate.Store(true) // the next forget of doc-1 meets a tool that recreates it
		}
		w.waitIdle() // the delete is reconciled before the cell comes back
		return
	case 4:
		cell.Spec.Content, cell.Spec.UpdatedAt = fmt.Sprintf("content %d", n), metav1.Now()
		cell.Spec.Status = "active"
	}
	if w.c.Update(ctx, cell) == nil {
		w.events <- key.Name
	}
}

// undoPrivate takes back the private items the forget gap recreated.
func (w *stressWorld) undoPrivate() {
	w.privSnapsMu.Lock()
	snaps := w.privSnaps
	w.privSnaps = nil
	w.privSnapsMu.Unlock()
	if len(snaps) > 0 {
		unlock := lockCellWrites(w.syncer)
		w.syncer.undoWrite("ns", snaps...)
		unlock()
	}
}

// tool is a write tool whose write the cluster refuses, or whose write lands
// after a timeout: the item is changed here, the cell maybe in the cluster, and
// the write is undone. It holds the write lock as the tools do.
func (w *stressWorld) tool(rnd *rand.Rand, n int) {
	w.undoPrivate()
	ctx := context.Background()
	unlock := lockCellWrites(w.syncer)
	defer unlock()
	landed := rnd.Intn(2) == 0
	var snaps []ItemSnapshot
	var ids []string
	if rnd.Intn(4) == 0 {
		// doc-2 supersedes doc-1: two changes, the retire of doc-1 and the keeper.
		if landed {
			// An earlier write of doc-1 is settled first, so the item is stamped
			// to the nanosecond and the cell, which keeps whole seconds, is read back
			// as its own write: the retire's echo then looks older than the item.
			res, errMsg := w.mem.Upsert(ctx, "doc-1", "note", "public", "Doc", fmt.Sprintf("before %d", n), "", "", "", nil, nil)
			if errMsg != "" {
				return
			}
			if err := persistCell(ctx, w.syncer, res.Item, "ns"); err != nil {
				w.syncer.undoWrite("ns", res.Snapshot) // another writer got there first
				return
			}
			w.waitIdle()
		}
		w.echo.Store(landed)
		w.echoedNow.Store(false)
		_, sn, errMsg := w.mem.Supersede(ctx, "doc-1", "doc-2", "note", "public", "Doc", fmt.Sprintf("superseding %d", n), "", "", nil)
		w.echo.Store(false)
		if errMsg != "" {
			return
		}
		w.superseded.Add(1)
		snaps, ids = sn, []string{"doc-1", "doc-2"}
	} else {
		id := stressIDs[rnd.Intn(len(stressIDs))]
		res, errMsg := w.mem.Upsert(ctx, id, "note", "public", "Doc", fmt.Sprintf("local %d", n), "", "", "", nil, nil)
		if errMsg != "" {
			return
		}
		snaps, ids = []ItemSnapshot{res.Snapshot}, []string{id}
	}
	runtime.Gosched()
	if landed {
		for _, id := range ids {
			if id == "doc-1" && w.echoedNow.Load() {
				continue // the echo landed it, and nothing writes it again
			}
			w.land(id)
		}
	}
	runtime.Gosched()
	w.syncer.undoWrite("ns", snaps...)
}

// assertAgrees checks the item, the vector and the last broadcast of id say what
// the cluster's latest version of the cell says.
func (w *stressWorld) assertAgrees(id, label string) {
	t := w.t
	t.Helper()
	label = id + " " + label
	cell := &mcell.MemoryCell{}
	err := w.c.Get(context.Background(), k8stypes.NamespacedName{Namespace: "ns", Name: cellResourceName(id)}, cell)
	item := w.mem.GetItem(id)
	_, vecHeld := w.mem.cells.Embedding(id)
	last, broadcast := w.rec.lastOf(id)
	if apierrors.IsNotFound(err) {
		assert.Nil(t, item, "%s: the cell is deleted", label)
		assert.False(t, vecHeld, "%s: no vector for a deleted cell", label)
		assert.True(t, !broadcast || last.Op == "delete", "%s: shared clients were last told %v for a deleted cell", label, last.Op)
		return
	}
	require.NoError(t, err)
	if !assert.NotNil(t, item, "%s: the cell exists (%s %q)", label, cell.Spec.Status, cell.Spec.Content) {
		return
	}
	assert.Equal(t, cell.Spec.Content, item.Content, label)
	assert.Equal(t, cell.Spec.Status, item.Status, label)
	assert.ElementsMatch(t, cell.Spec.Supersedes, item.Supersedes, "%s: supersedes", label)
	assert.Equal(t, cell.Spec.Scope, item.Scope, "%s: scope", label)
	if cell.Spec.Scope == "private" {
		// A tool's write of the private item landed: it is the owner's alone.
		assert.False(t, vecHeld, "%s: no vector for a private cell", label)
		assert.True(t, !broadcast || last.Op == "delete", "%s: shared clients were last told %v for a private cell", label, last.Op)
		return
	}
	if cell.Spec.Status != "active" {
		assert.False(t, vecHeld, "%s: no vector for a retired cell", label)
		assert.True(t, !broadcast || last.Op == "delete", "%s: shared clients were last told %v for a retired cell", label, last.Op)
		return
	}
	if assert.True(t, vecHeld, "%s: a vector for an active cell", label) {
		stored, derr := index.DecodeEmbedding(cell.Spec.Embedding)
		require.NoError(t, derr, label)
		got, _ := w.mem.cells.Embedding(id)
		assert.Equal(t, stored, got, "%s: the vector is the cell's own", label)
	}
	if assert.True(t, broadcast && last.Op == "upsert", "%s: shared clients were last told %v for an active cell", label, last.Op) {
		if it, ok := last.Item.(*MemoryItem); ok {
			assert.Equal(t, cell.Spec.Content, it.Content, "%s: the last broadcast carries the cell's content", label)
		}
	}
}

// Undos of refused and landed writes, supersedes among them, race the reconciles
// of updates, embedding-only updates, retires, deletes and recreations of the
// same cells, and tools that recreate a forgotten shared item as a private one.
// At quiescence the item, its vector and what shared clients were last told agree
// with the cluster's latest version.
func TestUndoWrite_RacesReconcilesAndConvergesToTheCluster(t *testing.T) {
	iterations := 60
	if n, err := strconv.Atoi(os.Getenv("XRAY_STRESS_ITERATIONS")); err == nil {
		iterations = n
	}
	if testing.Short() {
		iterations = 10
	}
	var superseded, recreated, echoed, forgets int64
	for i := range iterations {
		w := newStressWorld(t)
		for _, id := range stressIDs {
			cell := &mcell.MemoryCell{}
			cell.Name, cell.Namespace = cellResourceName(id), "ns"
			cell.Spec = mcell.MemoryCellSpec{ID: id, Kind: "note", Scope: "public", Title: "Doc",
				Content: "start", Status: "active", UpdatedAt: metav1.NewTime(time.Now().Add(-time.Hour))}
			require.NoError(t, w.c.Create(context.Background(), cell))
			w.reconcile(cell.Name)
		}

		var wg sync.WaitGroup
		for g, op := range []func(*rand.Rand, int){w.mutate, w.tool} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rnd := rand.New(rand.NewSource(int64(i*10 + g)))
				for n := range 40 {
					op(rnd, n)
					runtime.Gosched()
				}
			}()
		}
		wg.Wait()
		w.recreate.Store(false)
		w.waitIdle()
		w.undoPrivate() // the private items a forget recreated are taken back
		w.quiesce()
		superseded += w.superseded.Load()
		recreated += w.privRecreated.Load()
		echoed += w.echoed.Load()
		forgets += w.forgets.Load()
		for _, id := range stressIDs {
			w.assertAgrees(id, fmt.Sprintf("iteration %d", i))
		}
		if t.Failed() {
			w.rec.mu.Lock()
			h := w.rec.hist
			if len(h) > 12 {
				h = h[len(h)-12:]
			}
			t.Logf("last broadcasts: %q", h)
			for _, id := range stressIDs {
				cell := &mcell.MemoryCell{}
				if err := w.c.Get(context.Background(), k8stypes.NamespacedName{Namespace: "ns", Name: cellResourceName(id)}, cell); err == nil {
					t.Logf("%s cell: rv=%s status=%s content=%q supersedes=%v updated=%s embedded=%v", id, cell.ResourceVersion, cell.Spec.Status, cell.Spec.Content, cell.Spec.Supersedes, cell.Spec.UpdatedAt, cell.Spec.Embedding != "")
				}
				if it := w.mem.GetItem(id); it != nil {
					t.Logf("%s item: scope=%s status=%s content=%q supersedes=%v updated=%s", id, it.Scope, it.Status, it.Content, it.Supersedes, it.UpdatedAt)
				}
			}
			w.rec.mu.Unlock()
			return
		}
	}
	t.Logf("%d iterations: %d supersedes (%d with the echo of the retire in the snapshot gap), %d private recreations of a forgotten item (%d forgets)", iterations, superseded, echoed, recreated, forgets)
}
