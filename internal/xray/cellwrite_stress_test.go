package xray

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"sync"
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

// stressWorld is a syncer over a fake cluster with the controller's behaviour:
// one reconcile at a time, fed by the events of every cluster write and by the
// reconciles the undos queue.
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
}

func newStressWorld(t *testing.T) *stressWorld {
	mem, _ := newSemanticStore(t)
	rec := &changeRecorder{last: map[string]hub.ChangeEvent{}}
	mem.hub = hub.New(rec)
	syncer, c := refusingCellSyncer(t, mem, refuseMode{})
	w := &stressWorld{t: t, mem: mem, syncer: syncer, c: c, rec: rec, events: make(chan string, 1<<16), stop: make(chan struct{})}
	note := func(obj client.Object) { w.events <- obj.GetName() }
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
	w.done.Add(1)
	go w.controller()
	return w
}

func (w *stressWorld) reconcile(name string) {
	w.busy.Lock()
	defer w.busy.Unlock()
	_, err := w.syncer.Reconcile(context.Background(), ctrl.Request{NamespacedName: k8stypes.NamespacedName{Namespace: "ns", Name: name}})
	assert.NoError(w.t, err)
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

// quiesce waits until no event or queued reconcile is left and none is running.
func (w *stressWorld) quiesce() {
	idle := 0
	for deadline := time.Now().Add(20 * time.Second); idle < 3; {
		require.True(w.t, time.Now().Before(deadline), "the world did not quiesce")
		w.busy.Lock()
		empty := len(w.events) == 0 && len(w.syncer.requeue) == 0
		w.busy.Unlock()
		if empty {
			idle++
		} else {
			idle = 0
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(w.stop)
	w.done.Wait()
}

// mutate is one change of the cluster by someone else: an update, an update of
// the embedding alone, a retire or restore, a delete, a recreate.
func (w *stressWorld) mutate(rnd *rand.Rand, n int) {
	ctx := context.Background()
	key := k8stypes.NamespacedName{Namespace: "ns", Name: cellResourceName("doc-1")}
	cell := &mcell.MemoryCell{}
	err := w.c.Get(ctx, key, cell)
	if apierrors.IsNotFound(err) {
		cell = &mcell.MemoryCell{}
		cell.Name, cell.Namespace = key.Name, key.Namespace
		cell.Spec = mcell.MemoryCellSpec{ID: "doc-1", Kind: "note", Scope: "public", Title: "Doc",
			Content: fmt.Sprintf("recreated %d", n), Status: "active", UpdatedAt: metav1.Now()}
		if w.c.Create(ctx, cell) == nil {
			w.events <- key.Name
		}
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
		return
	case 4:
		cell.Spec.Content, cell.Spec.UpdatedAt = fmt.Sprintf("content %d", n), metav1.Now()
		cell.Spec.Status = "active"
	}
	if w.c.Update(ctx, cell) == nil {
		w.events <- key.Name
	}
}

// undoCycle is a write tool whose write the cluster refuses, or whose write
// lands after a timeout: the item is changed here, the cell maybe in the cluster,
// and the write is undone.
func (w *stressWorld) undoCycle(rnd *rand.Rand, n int) {
	ctx := context.Background()
	res, errMsg := w.mem.Upsert(ctx, "doc-1", "note", "public", "Doc", fmt.Sprintf("local %d", n), "", "", "", nil, nil)
	if errMsg != "" {
		return
	}
	runtime.Gosched()
	if rnd.Intn(2) == 0 {
		key := k8stypes.NamespacedName{Namespace: "ns", Name: cellResourceName("doc-1")}
		cell := &mcell.MemoryCell{}
		if w.c.Get(ctx, key, cell) == nil {
			cell.Spec.Content, cell.Spec.UpdatedAt, cell.Spec.Status = fmt.Sprintf("local %d", n), metav1.Now(), "active"
			if w.c.Update(ctx, cell) == nil {
				w.events <- key.Name
			}
		}
	}
	runtime.Gosched()
	w.syncer.undoWrite("ns", res.Snapshot)
}

// assertAgrees checks the item, the vector and the last broadcast of doc-1 say
// what the cluster's latest version of the cell says.
func (w *stressWorld) assertAgrees(label string) {
	t := w.t
	t.Helper()
	cell := &mcell.MemoryCell{}
	err := w.c.Get(context.Background(), k8stypes.NamespacedName{Namespace: "ns", Name: cellResourceName("doc-1")}, cell)
	item := w.mem.GetItem("doc-1")
	_, vecHeld := w.mem.cells.Embedding("doc-1")
	last, broadcast := w.rec.lastOf("doc-1")
	if apierrors.IsNotFound(err) {
		assert.Nil(t, item, "%s: the cell is deleted", label)
		assert.False(t, vecHeld, "%s: no vector for a deleted cell", label)
		assert.True(t, !broadcast || last.Op == "delete", "%s: last broadcast %v for a deleted cell", label, last.Op)
		return
	}
	require.NoError(t, err)
	if !assert.NotNil(t, item, "%s: the cell exists (%s %q)", label, cell.Spec.Status, cell.Spec.Content) {
		return
	}
	assert.Equal(t, cell.Spec.Content, item.Content, label)
	assert.Equal(t, cell.Spec.Status, item.Status, label)
	if cell.Spec.Status != "active" {
		assert.False(t, vecHeld, "%s: no vector for a retired cell", label)
		assert.True(t, !broadcast || last.Op == "delete", "%s: last broadcast %v for a retired cell", label, last.Op)
		return
	}
	if assert.True(t, vecHeld, "%s: a vector for an active cell", label) {
		stored, derr := index.DecodeEmbedding(cell.Spec.Embedding)
		require.NoError(t, derr, label)
		got, _ := w.mem.cells.Embedding("doc-1")
		assert.Equal(t, stored, got, "%s: the vector is the cell's own", label)
	}
	if assert.True(t, broadcast && last.Op == "upsert", "%s: last broadcast %v for an active cell", label, last.Op) {
		if it, ok := last.Item.(*MemoryItem); ok {
			assert.Equal(t, cell.Spec.Content, it.Content, "%s: the last broadcast carries the cell's content", label)
		}
	}
}

// Undos of refused and landed writes race the reconciles of updates, embedding-only
// updates, retires, deletes and recreations of the same cell. At quiescence the
// item, its vector and the last broadcast agree with the cluster's latest version.
func TestUndoWrite_RacesReconcilesAndConvergesToTheCluster(t *testing.T) {
	iterations := 60
	if testing.Short() {
		iterations = 10
	}
	for i := range iterations {
		w := newStressWorld(t)
		cell := &mcell.MemoryCell{}
		cell.Name, cell.Namespace = cellResourceName("doc-1"), "ns"
		cell.Spec = mcell.MemoryCellSpec{ID: "doc-1", Kind: "note", Scope: "public", Title: "Doc",
			Content: "start", Status: "active", UpdatedAt: metav1.NewTime(time.Now().Add(-time.Hour))}
		require.NoError(t, w.c.Create(context.Background(), cell))
		w.reconcile(cell.Name)

		var wg sync.WaitGroup
		for g, op := range []func(*rand.Rand, int){w.mutate, w.undoCycle} {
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
		w.quiesce()
		w.assertAgrees(fmt.Sprintf("iteration %d", i))
		if t.Failed() {
			w.rec.mu.Lock()
			h := w.rec.hist
			if len(h) > 12 {
				h = h[len(h)-12:]
			}
			t.Logf("last broadcasts: %q", h)
			w.rec.mu.Unlock()
			return
		}
	}
}
