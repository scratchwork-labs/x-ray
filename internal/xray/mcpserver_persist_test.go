package xray

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/pkg/memstore/hub"
	"github.com/triageagent-dev/x-ray/v2/pkg/memstore/index"
)

// ── harness ──────────────────────────────────────────────────────────────────

// persistServer is an MCP server over mem that persists its writes through
// syncer into namespace "ns", with an initialized session.
func persistServer(t *testing.T, mem *MemoryStore, syncer *CellSyncer) (*httptest.Server, string) {
	t.Helper()
	srv := httptest.NewServer(NewMCPServer(mem, zerolog.Nop(), func() string { return testMCPToken }, nil, syncer, "ns", nil, 0, 0, 0))
	t.Cleanup(srv.Close)
	return srv, mcpInit(t, srv)
}

// callTool calls tool and decodes its JSON body.
func callTool(t *testing.T, srv *httptest.Server, sessionID, tool string, args map[string]any) map[string]any {
	t.Helper()
	var out map[string]any
	text := mcpResultText(t, mcpCall(t, srv, sessionID, tool, args))
	require.NoError(t, json.Unmarshal([]byte(text), &out), text)
	return out
}

// assertNotSaved checks the body is a not-saved answer whose error starts with
// prefix.
func assertNotSaved(t *testing.T, out map[string]any, prefix string) {
	t.Helper()
	msg, _ := out["error"].(string)
	assert.True(t, strings.HasPrefix(msg, prefix), "body %v should carry an error starting with %q", out, prefix)
}

// storeState is every item mem holds, retired and private ones included, by id.
func storeState(mem *MemoryStore) []*MemoryItem {
	items := mem.ExportAll()
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	return items
}

// cellState is every cell c holds, by name, with its resource version: any
// write to a cell changes it.
func cellState(t *testing.T, c client.Client) map[string]string {
	t.Helper()
	list := &mcell.MemoryCellList{}
	require.NoError(t, c.List(context.Background(), list))
	out := make(map[string]string, len(list.Items))
	for _, cell := range list.Items {
		out[cell.Name] = cell.ResourceVersion
	}
	return out
}

// cellOf is the cell of id in namespace "ns", nil when c holds none.
func cellOf(t *testing.T, c client.Client, id string) *mcell.MemoryCell {
	t.Helper()
	cell := &mcell.MemoryCell{}
	err := c.Get(context.Background(), k8stypes.NamespacedName{Namespace: "ns", Name: cellResourceName(id)}, cell)
	if apierrors.IsNotFound(err) {
		return nil
	}
	require.NoError(t, err)
	return cell
}

// persistItems writes the items of ids, as mem holds them, straight into c.
func persistItems(t *testing.T, c client.Client, mem *MemoryStore, ids ...string) {
	t.Helper()
	direct := NewCellSyncer(c, mem, zerolog.Nop())
	for _, id := range ids {
		it := mem.GetItem(id)
		require.NotNil(t, it, id)
		require.NoError(t, direct.Persist(context.Background(), it, "ns"))
	}
}

// assertClusterMatchesStore checks the cell of each id carries the status mem
// holds for it.
func assertClusterMatchesStore(t *testing.T, c client.Client, mem *MemoryStore, ids ...string) {
	t.Helper()
	for _, id := range ids {
		it, cell := mem.GetItem(id), cellOf(t, c, id)
		require.NotNil(t, it, id)
		require.NotNil(t, cell, id)
		assert.Equal(t, it.Status, cell.Spec.Status, "%s: the cluster and the store agree", id)
	}
}

// refuseWrites wraps c: a Create, Update or Delete of a cell, numbered from 1 in
// the order they come, fails with err without reaching c when refuse(n, name)
// says so. Every other call goes through.
func refuseWrites(c client.WithWatch, err error, refuse func(n int, name string) bool) client.WithWatch {
	var n atomic.Int32
	refused := func(obj client.Object) bool { return refuse(int(n.Add(1)), obj.GetName()) }
	return interceptor.NewClient(c, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if refused(obj) {
				return err
			}
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if refused(obj) {
				return err
			}
			return c.Update(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if refused(obj) {
				return err
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
}

// watchEmbeds wraps s's client so it notes, at every cell write, how much the
// embedder of mem has worked. The returned check asserts it did nothing since
// the last write: the undo after a refused write never embeds.
func watchEmbeds(t *testing.T, s *CellSyncer, mem *MemoryStore, calls *atomic.Int64) func() {
	t.Helper()
	var mu sync.Mutex
	var requests int64
	var metrics index.EmbedMetrics
	note := func() {
		mu.Lock()
		requests, metrics = calls.Load(), mem.EmbedMetrics()
		mu.Unlock()
	}
	s.Client = interceptor.NewClient(s.Client.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			note()
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			note()
			return c.Update(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			note()
			return c.Delete(ctx, obj, opts...)
		},
	})
	return func() {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		assert.Equal(t, requests, calls.Load(), "the undo makes no embedder request")
		assert.Equal(t, metrics, mem.EmbedMetrics(), "nor takes an embedding from the cache")
	}
}

// shortCellWrites bounds every cell write of the test to 50 ms.
func shortCellWrites(t *testing.T) {
	old := cellWriteTimeout
	cellWriteTimeout = 50 * time.Millisecond
	t.Cleanup(func() { cellWriteTimeout = old })
}

// stringsOf is a decoded JSON list of strings.
func stringsOf(v any) []string {
	raw, _ := v.([]any)
	out := make([]string, 0, len(raw))
	for _, e := range raw {
		s, _ := e.(string)
		out = append(out, s)
	}
	return out
}

func noteArgs(id, content string) map[string]any {
	args := map[string]any{"kind": "note", "scope": "public", "title": "Runbook", "content": content}
	if id != "" {
		args["id"] = id
	}
	return args
}

var errRefusedByTest = errors.New("refused by test")

// ── upsert_memory ────────────────────────────────────────────────────────────

func TestMCPUpsert_RefusedCreate_Forbidden(t *testing.T) {
	mem, calls := newSemanticStore(t)
	upsertItem(t, mem, "kept", "note", "public", "Kept", "a note already saved", "", nil)
	quota := apierrors.NewForbidden(memoryCellsResource, "c", errors.New("exceeded quota: memorycells, requested: count/memorycells=1, used: 500, limited: 500"))
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{Create: quota})
	persistItems(t, fakeClient, mem, "kept")
	undoEmbeds := watchEmbeds(t, syncer, mem, calls)
	srv, sid := persistServer(t, mem, syncer)
	before, cellsBefore := storeState(mem), cellState(t, fakeClient)

	out := callTool(t, srv, sid, "upsert_memory", map[string]any{"kind": "note", "scope": "public", "title": "Quota note", "content": "a note the quota turns away"})

	assertNotSaved(t, out, "not saved: quota exceeded:")
	undoEmbeds()
	assert.Equal(t, before, storeState(mem))
	assert.Equal(t, cellsBefore, cellState(t, fakeClient))
	assert.NotContains(t, mcpResultText(t, mcpCall(t, srv, sid, "list_memory", map[string]any{})), "Quota note")
}

func TestMCPUpsert_RefusedUpdate_Conflict(t *testing.T) {
	mem, calls := newSemanticStore(t)
	upsertItem(t, mem, "runbook", "note", "public", "Runbook", "restart the ingest worker before the cache", "", nil)
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{Update: apierrors.NewConflict(memoryCellsResource, "c", errors.New("stale"))})
	persistItems(t, fakeClient, mem, "runbook")
	undoEmbeds := watchEmbeds(t, syncer, mem, calls)
	srv, sid := persistServer(t, mem, syncer)
	before, cellsBefore := storeState(mem), cellState(t, fakeClient)

	out := callTool(t, srv, sid, "upsert_memory", noteArgs("runbook", "drain the queue then restart the worker"))

	assertNotSaved(t, out, "not saved: conflict:")
	undoEmbeds()
	assert.Equal(t, before, storeState(mem))
	assert.Equal(t, cellsBefore, cellState(t, fakeClient))
	assert.Equal(t, "restart the ingest worker before the cache", mem.Get("runbook").Content)
}

func TestMCPUpsert_MergedRefusedKeepsTarget(t *testing.T) {
	ctx := context.Background()
	mem, calls := newSemanticStore(t)
	text := "The edge cache keeps responses for sixty seconds before revalidating against the origin server"
	target, errMsg := mem.Upsert(ctx, "", "stable_fact", "public", "Cache TTL", text, "svc", "high", "", nil, []string{"cache"})
	require.Empty(t, errMsg)
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{Update: apierrors.NewConflict(memoryCellsResource, "c", errors.New("stale"))})
	persistItems(t, fakeClient, mem, target.ID)
	vec := heldVector(t, mem, target.ID)
	undoEmbeds := watchEmbeds(t, syncer, mem, calls)
	srv, sid := persistServer(t, mem, syncer)
	before, cellsBefore := storeState(mem), cellState(t, fakeClient)

	// A restatement lands on the target (status merged), so its cell is the one
	// updated, and the update is refused.
	out := callTool(t, srv, sid, "upsert_memory", map[string]any{
		"kind": "stable_fact", "scope": "public", "title": "Edge cache TTL", "subject": "svc", "confidence": "high",
		"content": "The edge cache keeps responses for sixty seconds before revalidating against the origin", "tags": []any{"edge"},
	})

	assertNotSaved(t, out, "not saved: conflict:")
	undoEmbeds()
	assert.Equal(t, before, storeState(mem), "the target is put back, never deleted")
	assert.Equal(t, cellsBefore, cellState(t, fakeClient))
	got := mem.Get(target.ID)
	require.NotNil(t, got)
	assert.Equal(t, text, got.Content)
	assert.Equal(t, vec, heldVector(t, mem, target.ID), "the target's vector as it was")
	hits, err := mem.cells.SearchExhaustive(ctx, "stable_fact public Cache TTL "+text, "", "")
	require.NoError(t, err)
	require.NotEmpty(t, hits)
	assert.Equal(t, target.ID, hits[0].Document.ID, "a semantic search still finds the target")
}

func TestMCPUpsert_Timeout(t *testing.T) {
	shortCellWrites(t)
	mem, calls := newSemanticStore(t)
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{Block: true})
	undoEmbeds := watchEmbeds(t, syncer, mem, calls)
	srv, sid := persistServer(t, mem, syncer)
	before, cellsBefore := storeState(mem), cellState(t, fakeClient)

	out := callTool(t, srv, sid, "upsert_memory", noteArgs("slow-note", "a note the API never answers for"))

	assertNotSaved(t, out, "not saved: timeout:")
	assert.Contains(t, out["error"], "may still have been written")
	undoEmbeds()
	assert.Equal(t, before, storeState(mem))
	assert.Equal(t, cellsBefore, cellState(t, fakeClient))
}

func TestMCPUpsert_TimeoutAfterCreateLanded(t *testing.T) {
	mem, calls := newSemanticStore(t)
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{CreateThenFail: true})
	undoEmbeds := watchEmbeds(t, syncer, mem, calls)
	srv, sid := persistServer(t, mem, syncer)
	before := storeState(mem)

	out := callTool(t, srv, sid, "upsert_memory", noteArgs("landed-note", "a note whose create landed after all"))

	assertNotSaved(t, out, "not saved: timeout:")
	assert.Contains(t, out["error"], "may still have been written")
	undoEmbeds()
	require.NotNil(t, cellOf(t, fakeClient, "landed-note"), "the create landed")
	_, gone := mem.eng.Get("landed-note")
	require.False(t, gone, "the undo took the unpersisted item back")
	require.Positive(t, drainRequeue(t, syncer), "and queued a reconcile of the cell")
	it, ok := mem.eng.Get("landed-note")
	require.True(t, ok, "the reconcile brings the landed cell in, without waiting for its event")
	assert.True(t, it.CellOriginated, "held from the cell, not the unpersisted local copy")
	assert.NotEmpty(t, it.ResourceVersion, "a cell version, not the local copy's")
	assert.Len(t, storeState(mem), len(before)+1)

	reconcile(t, syncer, cellResourceName("landed-note"))
	got := mem.Get("landed-note")
	require.NotNil(t, got, "the landed write is held")
	assert.Equal(t, "a note whose create landed after all", got.Content)
}

func TestMCPUpsert_OverlappingRefusedUpdatesKeepPersisted(t *testing.T) {
	shortCellWrites(t)
	mem := NewMemoryStore()
	upsertItem(t, mem, "runbook", "note", "public", "Runbook", "the persisted content", "", nil)
	fakeClient := newFakeCellClient(t)
	persistItems(t, fakeClient, mem, "runbook")
	// Both updates are refused. The first hangs until the second call's update
	// arrives or its deadline passes, the second until the first call has
	// answered. Without the write lock the second write lands on the first, the
	// first undo finds the item rewritten and skips it, and the second undo puts
	// back the first call's content. With it the second call waits for the first.
	firstHangs, secondArrived, firstAnswered := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var updates atomic.Int32
	syncer := NewCellSyncer(interceptor.NewClient(fakeClient, interceptor.Funcs{
		Update: func(ctx context.Context, _ client.WithWatch, _ client.Object, _ ...client.UpdateOption) error {
			wait := firstAnswered
			if updates.Add(1) == 1 {
				close(firstHangs)
				wait = secondArrived
			} else {
				close(secondArrived)
			}
			select {
			case <-wait:
			case <-ctx.Done():
			}
			return errRefusedByTest
		},
	}), mem, zerolog.Nop())
	srv, sid := persistServer(t, mem, syncer)
	upsert := func(content string) map[string]any {
		var out map[string]any
		_ = json.Unmarshal([]byte(mcpResultText(t, mcpCall(t, srv, sid, "upsert_memory", noteArgs("runbook", content)))), &out)
		return out
	}

	var first, second map[string]any
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		defer close(firstAnswered)
		first = upsert("first rejected content")
	}()
	select {
	case <-firstHangs:
	case <-time.After(5 * time.Second):
		t.Fatal("the first call never reached its update")
	}
	go func() {
		defer wg.Done()
		second = upsert("second rejected content")
	}()
	wg.Wait()

	assertNotSaved(t, first, "not saved:")
	assertNotSaved(t, second, "not saved:")
	require.NotNil(t, mem.Get("runbook"))
	assert.Equal(t, "the persisted content", mem.Get("runbook").Content, "no undo restores content another refused write put there")
}

func TestMCPUpsert_PersistsBeforeReturn(t *testing.T) {
	mem := NewMemoryStore()
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{})
	srv, sid := persistServer(t, mem, syncer)

	out := callTool(t, srv, sid, "upsert_memory", noteArgs("fresh-note", "a note the cluster takes"))

	assert.Equal(t, "created", out["status"])
	cell := cellOf(t, fakeClient, "fresh-note")
	require.NotNil(t, cell, "the cell is written when the call returns")
	assert.Equal(t, "a note the cluster takes", cell.Spec.Content)
}

// ── refute_memory ────────────────────────────────────────────────────────────

func TestMCPRefute_CascadeStopsAtFirstFailure(t *testing.T) {
	mem, calls := newSemanticStore(t)
	seedOrigin(mem, "root", OriginDerived, nil, nil)
	seedOrigin(mem, "cites-ref", OriginDerived, []string{"cell:root"}, nil)
	seedOrigin(mem, "cites-link", OriginDerived, nil, []mcell.ThoughtLink{{ToID: "root", Relation: "causes"}})
	fakeClient := newFakeCellClient(t)
	persistItems(t, fakeClient, mem, "root", "cites-ref", "cites-link")
	syncer := NewCellSyncer(refuseWrites(fakeClient, errRefusedByTest, func(n int, _ string) bool { return n == 2 }), mem, zerolog.Nop())
	undoEmbeds := watchEmbeds(t, syncer, mem, calls)
	srv, sid := persistServer(t, mem, syncer)

	out := callTool(t, srv, sid, "refute_memory", map[string]any{"id": "root", "reason": "measured otherwise"})

	assertNotSaved(t, out, "not saved: refused:")
	assert.Equal(t, []string{"root"}, stringsOf(out["persisted"]))
	assert.ElementsMatch(t, []string{"cites-ref", "cites-link"}, stringsOf(out["failed"]))
	undoEmbeds()
	assert.Equal(t, "stale", mem.GetItem("root").Status, "the persisted refutation stands")
	assert.NotNil(t, mem.Get("cites-ref"), "the cascade not persisted is undone")
	assert.NotNil(t, mem.Get("cites-link"))
	assertClusterMatchesStore(t, fakeClient, mem, "root", "cites-ref", "cites-link")
}

func TestMCPRefute_PersistsBeforeReturn(t *testing.T) {
	mem := NewMemoryStore()
	seedOrigin(mem, "root", OriginDerived, nil, nil)
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{})
	persistItems(t, fakeClient, mem, "root")
	srv, sid := persistServer(t, mem, syncer)

	out := callTool(t, srv, sid, "refute_memory", map[string]any{"id": "root", "reason": "measured otherwise"})

	assert.Equal(t, "stale", out["status"])
	assert.Equal(t, "stale", cellOf(t, fakeClient, "root").Spec.Status, "the cell is retired when the call returns")
}

// ── consolidate_memory ───────────────────────────────────────────────────────

// seedDuplicates holds two near-duplicate shared facts in mem and returns their ids.
func seedDuplicates(t *testing.T, mem *MemoryStore) (string, string) {
	t.Helper()
	ctx := context.Background()
	mem.SetWriteDedup(false)
	text := "The edge cache keeps responses for sixty seconds before revalidating against the origin server"
	a, errMsg := mem.Upsert(ctx, "", "stable_fact", "public", "TTL", text, "", "medium", "", nil, nil)
	require.Empty(t, errMsg)
	b, errMsg := mem.Upsert(ctx, "", "stable_fact", "public", "TTL again", text, "", "high", "", nil, nil)
	require.Empty(t, errMsg)
	return a.ID, b.ID
}

func TestMCPConsolidate_ApplyRefused(t *testing.T) {
	mem, calls := newSemanticStore(t)
	a, b := seedDuplicates(t, mem)
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{Update: errRefusedByTest})
	persistItems(t, fakeClient, mem, a, b)
	undoEmbeds := watchEmbeds(t, syncer, mem, calls)
	srv, sid := persistServer(t, mem, syncer)
	before, cellsBefore := storeState(mem), cellState(t, fakeClient)

	out := callTool(t, srv, sid, "consolidate_memory", map[string]any{"apply": true})

	assertNotSaved(t, out, "not saved: refused:")
	assert.Equal(t, []any{}, out["persisted"])
	assert.ElementsMatch(t, []string{a, b}, stringsOf(out["failed"]))
	undoEmbeds()
	assert.Equal(t, before, storeState(mem))
	assert.Equal(t, cellsBefore, cellState(t, fakeClient))
}

func TestMCPConsolidate_PersistsBeforeReturn(t *testing.T) {
	mem := NewMemoryStore()
	a, b := seedDuplicates(t, mem)
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{})
	persistItems(t, fakeClient, mem, a, b)
	srv, sid := persistServer(t, mem, syncer)

	out := callTool(t, srv, sid, "consolidate_memory", map[string]any{"apply": true})

	assert.Equal(t, true, out["applied"])
	statuses := []string{cellOf(t, fakeClient, a).Spec.Status, cellOf(t, fakeClient, b).Spec.Status}
	assert.Contains(t, statuses, "superseded", "the duplicate's cell is retired when the call returns")
	assertClusterMatchesStore(t, fakeClient, mem, a, b)
}

// consolidate_memory with apply=false only reads, so it never waits for the
// write lock; apply=true does.
func TestMCPConsolidate_ReportOnlyTakesNoLock(t *testing.T) {
	mem := NewMemoryStore()
	a, b := seedDuplicates(t, mem)
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{})
	persistItems(t, fakeClient, mem, a, b)
	srv, sid := persistServer(t, mem, syncer)
	var release sync.Once
	unlock := lockCellWrites(syncer)
	// registered after the server, so it runs before the server waits for its calls
	t.Cleanup(func() { release.Do(unlock) })

	consolidate := func(apply bool) <-chan map[string]any {
		done := make(chan map[string]any, 1)
		go func() {
			var out map[string]any
			_ = json.Unmarshal([]byte(mcpResultText(t, mcpCall(t, srv, sid, "consolidate_memory", map[string]any{"apply": apply}))), &out)
			done <- out
		}()
		return done
	}

	select {
	case out := <-consolidate(false):
		assert.Equal(t, false, out["applied"])
	case <-time.After(time.Second):
		t.Fatal("a report-only consolidate waited for the write lock")
	}

	applied := consolidate(true)
	select {
	case <-applied:
		t.Fatal("an applying consolidate ran while the write lock was held")
	case <-time.After(100 * time.Millisecond):
	}
	release.Do(unlock)
	select {
	case out := <-applied:
		assert.Equal(t, true, out["applied"])
	case <-time.After(5 * time.Second):
		t.Fatal("the applying consolidate did not run once the lock was released")
	}
}

// ── expire_memory ────────────────────────────────────────────────────────────

func TestMCPExpire_Refused(t *testing.T) {
	mem, calls := newSemanticStore(t)
	upsertItem(t, mem, "old", "note", "public", "Old", "an out of date note", "", nil)
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{Update: errRefusedByTest})
	persistItems(t, fakeClient, mem, "old")
	undoEmbeds := watchEmbeds(t, syncer, mem, calls)
	srv, sid := persistServer(t, mem, syncer)
	before, cellsBefore := storeState(mem), cellState(t, fakeClient)

	out := callTool(t, srv, sid, "expire_memory", map[string]any{"id": "old"})

	assertNotSaved(t, out, "not saved: refused:")
	undoEmbeds()
	assert.Equal(t, before, storeState(mem))
	assert.Equal(t, cellsBefore, cellState(t, fakeClient))
	assert.NotNil(t, mem.Get("old"), "still active")
}

func TestMCPExpire_PersistsBeforeReturn(t *testing.T) {
	mem := NewMemoryStore()
	upsertItem(t, mem, "old", "note", "public", "Old", "an out of date note", "", nil)
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{})
	persistItems(t, fakeClient, mem, "old")
	srv, sid := persistServer(t, mem, syncer)

	out := callTool(t, srv, sid, "expire_memory", map[string]any{"id": "old"})

	assert.Equal(t, "stale", out["status"])
	assert.Equal(t, "stale", cellOf(t, fakeClient, "old").Spec.Status, "the cell is retired when the call returns")
}

// ── supersede_memory ─────────────────────────────────────────────────────────

func supersedeArgs() map[string]any {
	return map[string]any{"old_id": "ttl-v1", "new_id": "ttl-v2", "kind": "note", "scope": "public", "title": "Cache TTL", "content": "ninety seconds"}
}

func TestMCPSupersede_RefusedRetiredKeepsNew(t *testing.T) {
	mem, calls := newSemanticStore(t)
	upsertItem(t, mem, "ttl-v1", "note", "public", "Cache TTL", "sixty seconds", "", nil)
	// The new cell is a create and goes through; the old one's retire is an update.
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{Update: apierrors.NewConflict(memoryCellsResource, "c", errors.New("stale"))})
	persistItems(t, fakeClient, mem, "ttl-v1")
	undoEmbeds := watchEmbeds(t, syncer, mem, calls)
	srv, sid := persistServer(t, mem, syncer)

	out := callTool(t, srv, sid, "supersede_memory", supersedeArgs())

	assertNotSaved(t, out, "not saved: conflict:")
	assert.Equal(t, []string{"ttl-v2"}, stringsOf(out["persisted"]))
	assert.Equal(t, []string{"ttl-v1"}, stringsOf(out["failed"]))
	undoEmbeds()
	assert.NotNil(t, mem.Get("ttl-v1"), "the old cell is still active")
	assert.NotNil(t, mem.Get("ttl-v2"), "the persisted replacement stays")
	assertClusterMatchesStore(t, fakeClient, mem, "ttl-v1", "ttl-v2")
}

func TestMCPSupersede_PersistsBeforeReturn(t *testing.T) {
	mem := NewMemoryStore()
	upsertItem(t, mem, "ttl-v1", "note", "public", "Cache TTL", "sixty seconds", "", nil)
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{})
	persistItems(t, fakeClient, mem, "ttl-v1")
	srv, sid := persistServer(t, mem, syncer)

	out := callTool(t, srv, sid, "supersede_memory", supersedeArgs())

	assert.Equal(t, "ttl-v2", out["id"])
	require.NotNil(t, cellOf(t, fakeClient, "ttl-v2"), "the replacement's cell is written when the call returns")
	assert.Equal(t, "superseded", cellOf(t, fakeClient, "ttl-v1").Spec.Status)
}

// ── delete_memory ────────────────────────────────────────────────────────────

func TestMCPDelete_RemoveFails(t *testing.T) {
	mem := NewMemoryStore()
	upsertItem(t, mem, "doomed", "note", "public", "Doomed", "a note the cluster keeps", "", nil)
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{Delete: errRefusedByTest})
	persistItems(t, fakeClient, mem, "doomed")
	srv, sid := persistServer(t, mem, syncer)
	before, cellsBefore := storeState(mem), cellState(t, fakeClient)

	out := callTool(t, srv, sid, "delete_memory", map[string]any{"id": "doomed"})

	assertNotSaved(t, out, "not saved: refused:")
	assert.NotContains(t, out["error"], "may still have been")
	assert.Equal(t, before, storeState(mem), "the item stays in the store")
	assert.Equal(t, cellsBefore, cellState(t, fakeClient), "and in the cluster")
}

func TestMCPDelete_TimeoutSaysMayBeDeleted(t *testing.T) {
	shortCellWrites(t)
	mem := NewMemoryStore()
	upsertItem(t, mem, "doomed", "note", "public", "Doomed", "a note the API never answers for", "", nil)
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{Block: true})
	persistItems(t, fakeClient, mem, "doomed")
	srv, sid := persistServer(t, mem, syncer)
	before := storeState(mem)

	out := callTool(t, srv, sid, "delete_memory", map[string]any{"id": "doomed"})

	assertNotSaved(t, out, "not saved: timeout:")
	assert.Contains(t, out["error"], "may still have been deleted")
	assert.NotContains(t, out["error"], "written")
	assert.Equal(t, before, storeState(mem), "the item stays in the store")
}

// watchWinsDelete is a syncer over a fake whose Delete of a cell, once it has
// landed, lets the cell watch forget the item before Delete returns: the watch
// event of a delete beating the tool's own update of the store.
func watchWinsDelete(t *testing.T, mem *MemoryStore) (*CellSyncer, client.Client) {
	t.Helper()
	fakeClient := newFakeCellClient(t)
	c := interceptor.NewClient(fakeClient, interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if err := c.Delete(ctx, obj, opts...); err != nil {
				return err
			}
			mem.ForgetCell(obj.(*mcell.MemoryCell).Spec.ID)
			return nil
		},
	})
	return NewCellSyncer(c, mem, zerolog.Nop()), fakeClient
}

// deletesOf counts the delete events for id among what ch has received.
func deletesOf(t *testing.T, ch <-chan hub.Frame, id string) int {
	t.Helper()
	n := 0
	for _, e := range events(t, ch) {
		if e.Op == "delete" && e.ID == id {
			n++
		}
	}
	return n
}

// A deleted private note is announced to its owner alone, even when the cell
// watch forgets it first: a bare id must not tell anyone else the note existed.
func TestMCPDelete_PrivateNoteNotAnnouncedToOthers(t *testing.T) {
	mem := NewMemoryStore()
	note := upsertItem(t, mem, "", "note", "private", "Mine", "a private note", "owner-a", nil)
	syncer, fakeClient := watchWinsDelete(t, mem)
	persistItems(t, fakeClient, mem, note)
	srv, sid := persistServer(t, mem, syncer)
	other, cancelOther := mem.hub.Subscribe("owner-b")
	defer cancelOther()
	owner, cancelOwner := mem.hub.Subscribe("owner-a")
	defer cancelOwner()

	out := callTool(t, srv, sid, "delete_memory", map[string]any{"id": note, "subject": "owner-a"})

	assert.Equal(t, "deleted", out["status"])
	assert.Nil(t, mem.GetItem(note))
	assert.Zero(t, deletesOf(t, other, note), "another user hears nothing of the note")
	assert.Equal(t, 1, deletesOf(t, owner, note), "its owner hears of the delete once")
}

func TestMCPDelete_PersistsBeforeReturn(t *testing.T) {
	mem := NewMemoryStore()
	upsertItem(t, mem, "doomed", "note", "public", "Doomed", "a note to delete", "", nil)
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{})
	persistItems(t, fakeClient, mem, "doomed")
	srv, sid := persistServer(t, mem, syncer)

	out := callTool(t, srv, sid, "delete_memory", map[string]any{"id": "doomed"})

	assert.Equal(t, "deleted", out["status"])
	assert.Nil(t, cellOf(t, fakeClient, "doomed"), "the cell is gone when the call returns")
	assert.Nil(t, mem.GetItem("doomed"))
}

// ── no cluster ───────────────────────────────────────────────────────────────

func TestMCPWriteTools_NilSyncerUnchanged(t *testing.T) {
	mem := newTestStore()
	srv := httptest.NewServer(NewMCPServer(mem, zerolog.Nop(), func() string { return testMCPToken }, nil, nil, "", nil, 0, 0, 0))
	defer srv.Close()
	sid := mcpInit(t, srv)

	assert.Contains(t, mcpResultText(t, mcpCall(t, srv, sid, "upsert_memory", noteArgs("dev-note", "a note with no cluster"))), `status":"created"`)
	assert.Equal(t, "stale", callTool(t, srv, sid, "expire_memory", map[string]any{"id": "dev-note"})["status"])
	assert.Equal(t, "deleted", callTool(t, srv, sid, "delete_memory", map[string]any{"id": "dev-note"})["status"])
	assert.Nil(t, mem.GetItem("dev-note"))
}
