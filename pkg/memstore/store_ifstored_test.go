package memstore

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStore_PutAndDeleteIfStoredApplyOnlyWhileTheStampHolds(t *testing.T) {
	s := newTestStore()
	first := upsert(t, s, mk("a", "note", "A", "alpha deploy window"))
	second := upsert(t, s, mk("a", "note", "A", "bravo rollback plan"))
	require.False(t, first.UpdatedAt.Equal(&second.UpdatedAt))
	first.CellOriginated = true

	assert.False(t, s.PutIfStored(first, first.UpdatedAt.Time, SeenState{}), "the held item is no longer the one stamped")
	got, _ := s.Get("a")
	assert.Equal(t, "bravo rollback plan", got.Content)
	assert.False(t, s.PutIfStored(mk("b", "note", "B", "charlie"), time.Now(), SeenState{}), "an item not held is not put back")
	_, ok := s.Get("b")
	assert.False(t, ok)

	assert.True(t, s.PutIfStored(first, second.UpdatedAt.Time, SeenState{}))
	got, _ = s.Get("a")
	assert.Equal(t, "alpha deploy window", got.Content)
	assert.True(t, first.UpdatedAt.Equal(&got.UpdatedAt), "put back as given, stamp included")
	assert.True(t, got.CellOriginated, "internal flags included")
	assert.Equal(t, []string{"a"}, ids(s.KeywordSearch("alpha", "", "", 5)), "and indexed again")
	assert.Empty(t, s.KeywordSearch("bravo", "", "", 5))

	_, ok = s.DeleteIfStored("a", second.UpdatedAt.Time)
	assert.False(t, ok, "the held item is no longer the one stamped")
	_, ok = s.Get("a")
	assert.True(t, ok)

	gone, ok := s.DeleteIfStored("a", first.UpdatedAt.Time)
	require.True(t, ok)
	assert.Equal(t, "alpha deploy window", gone.Content)
	_, ok = s.Get("a")
	assert.False(t, ok)
	assert.False(t, s.Indexed("a"))
}
