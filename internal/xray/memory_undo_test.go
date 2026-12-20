package xray

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/pkg/memstore/hub"
)

// embedsDuring reports whether fn made the embedder work: a request to the
// gateway, or an answer from the embedder's cache.
func embedsDuring(s *MemoryStore, calls *atomic.Int64, fn func()) bool {
	n, m := calls.Load(), s.EmbedMetrics()
	fn()
	return calls.Load() != n || s.EmbedMetrics() != m
}

func heldVector(t *testing.T, s *MemoryStore, id string) []float32 {
	t.Helper()
	vec, ok := s.cells.Embedding(id)
	require.True(t, ok, "%s has a vector", id)
	return vec
}

func TestUndoWrite_NewItemForgotten(t *testing.T) {
	ctx := context.Background()
	s, calls := newSemanticStore(t)
	res, errMsg := s.Upsert(ctx, "", "note", "public", "Deploy freeze", "deploys freeze on fridays after noon", "", "", "", nil, nil)
	require.Empty(t, errMsg)
	require.Equal(t, "created", res.Status)
	assert.Equal(t, res.ID, res.Snapshot.ID)
	assert.Nil(t, res.Snapshot.Before, "the write created the item")
	require.True(t, inIndex(s, res.ID))

	assert.False(t, embedsDuring(s, calls, func() { s.UndoWrite(res.Snapshot) }), "an undo never embeds")
	assert.Nil(t, s.Get(res.ID))
	assert.Nil(t, s.GetItem(res.ID), "forgotten, not retired")
	assert.False(t, inIndex(s, res.ID))
	assert.Empty(t, s.Search(ctx, "deploys freeze on fridays", "", "", 10))
}

func TestUndoWrite_UpdatedItemRestoredWithVector(t *testing.T) {
	ctx := context.Background()
	s, calls := newSemanticStore(t)
	first, errMsg := s.Upsert(ctx, "runbook", "note", "public", "Runbook", "restart the ingest worker before the cache", "", "", "", nil, nil)
	require.Empty(t, errMsg)
	_, errMsg = s.Upsert(ctx, "other", "note", "public", "Other", "rotate the signing keys every quarter", "", "", "", nil, nil)
	require.Empty(t, errMsg)
	vec := heldVector(t, s, "runbook")

	upd, errMsg := s.Upsert(ctx, "runbook", "note", "public", "Runbook", "drain the queue then restart the worker", "", "", "", nil, nil)
	require.Empty(t, errMsg)
	require.Equal(t, "updated", upd.Status)
	require.NotNil(t, upd.Snapshot.Before)
	assert.Equal(t, first.Item.Content, upd.Snapshot.Before.Content)
	assert.Equal(t, vec, upd.Snapshot.Vector, "the vector the index held before the write")
	require.NotEqual(t, vec, heldVector(t, s, "runbook"), "the write re-embedded the item")

	assert.False(t, embedsDuring(s, calls, func() { s.UndoWrite(upd.Snapshot) }), "an undo never embeds")
	got := s.Get("runbook")
	require.NotNil(t, got)
	assert.Equal(t, first.Item.Content, got.Content)
	assert.True(t, first.Item.UpdatedAt.Equal(got.UpdatedAt), "the item as the first write stored it")
	assert.Equal(t, vec, heldVector(t, s, "runbook"), "the first vector is back in the index")

	hits, err := s.cells.SearchExhaustive(ctx, "note public Runbook restart the ingest worker before the cache", "", "")
	require.NoError(t, err)
	require.NotEmpty(t, hits)
	assert.Equal(t, "runbook", hits[0].Document.ID, "a semantic search for the first content ranks it first")
	lexical := s.KeywordSearch("restart the ingest worker before the cache", "", "", 5)
	require.NotEmpty(t, lexical)
	assert.Equal(t, "runbook", lexical[0].ID)
	assert.Empty(t, s.KeywordSearch("drain the queue", "", "", 5), "the undone content is out of the keyword index")
}

func TestUndoWrite_MergedTargetRestoredNotDeleted(t *testing.T) {
	ctx := context.Background()
	s := newTestStore()
	first, errMsg := s.Upsert(ctx, "", "stable_fact", "public", "Cache TTL",
		"The edge cache keeps responses for sixty seconds before revalidating against the origin server", "svc", "high", "", nil, []string{"cache"})
	require.Empty(t, errMsg)
	again, errMsg := s.Upsert(ctx, "", "stable_fact", "public", "Edge cache TTL",
		"The edge cache keeps responses for sixty seconds before revalidating against the origin", "svc", "high", "", nil, []string{"edge"})
	require.Empty(t, errMsg)
	require.Equal(t, "merged", again.Status)
	require.NotNil(t, again.Snapshot.Before, "a merge changed an existing cell")
	assert.Equal(t, again.ID, again.Snapshot.ID)
	assert.Equal(t, first.Item.Content, again.Snapshot.Before.Content, "the target as it was before the merge")

	s.UndoWrite(again.Snapshot)
	got := s.Get(first.ID)
	require.NotNil(t, got, "the merge target is put back, never deleted")
	assert.Equal(t, first.Item.Content, got.Content)
	assert.Equal(t, first.Item.Title, got.Title)
	assert.Equal(t, []string{"cache"}, got.Tags)
	assert.True(t, first.Item.UpdatedAt.Equal(got.UpdatedAt))
}

func TestUndoWrite_SkipsItemRewrittenSince(t *testing.T) {
	ctx := context.Background()
	s := newTestStore()
	first, errMsg := s.Upsert(ctx, "a", "note", "public", "A", "the first write", "", "", "", nil, nil)
	require.Empty(t, errMsg)
	second, errMsg := s.Upsert(ctx, "a", "note", "public", "A", "the second write", "", "", "", nil, nil)
	require.Empty(t, errMsg)

	s.UndoWrite(first.Snapshot)
	got := s.Get("a")
	require.NotNil(t, got, "the newer write is not taken back with the older one")
	assert.Equal(t, second.Item.Content, got.Content)
	assert.True(t, second.Item.UpdatedAt.Equal(got.UpdatedAt))
}

func TestUndoWrite_PutsBackTheHeldItemWithItsFlags(t *testing.T) {
	ctx := context.Background()
	s := newTestStore()
	require.True(t, s.MirrorCell(publicCell("held", "a fact loaded from its cell")))
	res, errMsg := s.Upsert(ctx, "held", "stable_fact", "public", "T", "a fact rewritten here", "xray", "high", "", nil, nil)
	require.Empty(t, errMsg)
	require.Equal(t, "updated", res.Status)

	s.UndoWrite(res.Snapshot)
	it, ok := s.eng.Get("held")
	require.True(t, ok)
	assert.Equal(t, "a fact loaded from its cell", it.Content)
	assert.True(t, it.CellOriginated, "an undo puts back the item as it was held, internal flags included")
}

func TestRefuteSnapshots_OrderMatchesChanged(t *testing.T) {
	s := newTestStore()
	seedOrigin(s, "root", OriginDerived, nil, nil)
	seedOrigin(s, "cites-ref", OriginDerived, []string{"cell:root"}, nil)
	seedOrigin(s, "cites-link", OriginDerived, nil, []mcell.ThoughtLink{{ToID: "root", Relation: "causes"}})

	changed, snaps, found := s.Refute(context.Background(), "root", "measured otherwise", nil)
	require.True(t, found)
	require.Len(t, changed, 3, "the cell and the two that cite it")
	require.Len(t, snaps, len(changed))
	for i, c := range changed {
		assert.Equal(t, c.ID, snaps[i].ID)
		require.NotNil(t, snaps[i].Before, c.ID)
		assert.Equal(t, "active", snaps[i].Before.Status, c.ID)
		assert.True(t, c.UpdatedAt.Equal(snaps[i].Stored), c.ID)
	}

	s.UndoWrite(snaps...)
	for _, c := range changed {
		got := s.Get(c.ID)
		require.NotNil(t, got, "%s is active again", c.ID)
		assert.NotContains(t, got.Data, "refuted", c.ID)
	}
}

func TestUndoWrite_ExpireSupersedeAndConsolidate(t *testing.T) {
	ctx := context.Background()

	t.Run("an expired cell is active again with its vector", func(t *testing.T) {
		s, calls := newSemanticStore(t)
		upsertItem(t, s, "old", "note", "public", "Old", "an out of date note", "", nil)
		vec := heldVector(t, s, "old")
		got, snaps := s.Expire("old")
		require.NotNil(t, got)
		require.Len(t, snaps, 1)
		require.False(t, inIndex(s, "old"))

		assert.False(t, embedsDuring(s, calls, func() { s.UndoWrite(snaps...) }))
		require.NotNil(t, s.Get("old"))
		assert.Equal(t, vec, heldVector(t, s, "old"))
	})

	t.Run("a supersede is taken back whole", func(t *testing.T) {
		s, calls := newSemanticStore(t)
		upsertItem(t, s, "ttl-v1", "note", "public", "Cache TTL", "sixty seconds", "", nil)
		vec := heldVector(t, s, "ttl-v1")
		changed, snaps, errMsg := s.Supersede(ctx, "ttl-v1", "ttl-v2", "note", "public", "Cache TTL", "ninety seconds", "", "", nil)
		require.Empty(t, errMsg)
		require.Len(t, snaps, len(changed))
		assert.Equal(t, []string{"ttl-v2", "ttl-v1"}, []string{snaps[0].ID, snaps[1].ID})

		assert.False(t, embedsDuring(s, calls, func() { s.UndoWrite(snaps...) }))
		assert.Nil(t, s.GetItem("ttl-v2"), "the replacement the call created is forgotten")
		assert.False(t, inIndex(s, "ttl-v2"))
		require.NotNil(t, s.Get("ttl-v1"))
		assert.Equal(t, vec, heldVector(t, s, "ttl-v1"))
	})

	t.Run("a consolidation is taken back whole", func(t *testing.T) {
		s := newTestStore()
		s.SetWriteDedup(false)
		text := "The edge cache keeps responses for sixty seconds before revalidating against the origin server"
		a, _ := s.Upsert(ctx, "", "stable_fact", "public", "TTL", text, "", "medium", "", nil, nil)
		b, _ := s.Upsert(ctx, "", "stable_fact", "public", "TTL again", text, "", "high", "", nil, nil)

		_, changed, snaps := s.ConsolidateMemory("", true)
		require.Len(t, snaps, len(changed))
		assert.Equal(t, []string{a.ID, b.ID}, []string{snaps[0].ID, snaps[1].ID}, "the retired cell, then the keeper")

		s.UndoWrite(snaps...)
		assert.Equal(t, "active", s.GetItem(a.ID).Status)
		assert.Empty(t, s.GetItem(b.ID).Supersedes)
	})
}

// A private note rewritten as a shared one is broadcast to every client before
// the cluster has it. When the cluster refuses the write, the undo takes the
// note back from every client and returns the private one to its owner only.
func TestUndoWrite_TakesASharedBroadcastBackFromEveryClient(t *testing.T) {
	ctx := context.Background()
	s := newTestStore()
	_, errMsg := s.Upsert(ctx, "n", "note", "private", "Note", "private plan", "user-hash", "", "", nil, nil)
	require.Empty(t, errMsg)
	others, stopOthers := s.hub.Subscribe("other-hash")
	owner, stopOwner := s.hub.Subscribe("user-hash")
	defer stopOthers()
	defer stopOwner()

	res, errMsg := s.Upsert(ctx, "n", "note", "public", "Note", "now shared", "user-hash", "", "", nil, nil)
	require.Empty(t, errMsg)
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
	require.Equal(t, []string{"upsert"}, ops(others), "the write reached everyone")
	require.Equal(t, []string{"upsert"}, ops(owner))

	s.UndoWrite(res.Snapshot)

	assert.Equal(t, []string{"delete"}, ops(others), "other clients lose the shared note")
	assert.Equal(t, []string{"delete", "upsert"}, ops(owner), "the owner gets the private note back")
}
