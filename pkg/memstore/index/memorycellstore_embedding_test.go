package index

import (
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCellStore_EmbeddingIsACopyOfTheHeldVector(t *testing.T) {
	s := NewCellStore(nil, zerolog.Nop())
	require.True(t, s.SeedFromEmbedding(IndexEntry{ID: "a", Subject: "one"}, []float32{1, 2, 3}))
	require.True(t, s.SeedFromEmbedding(IndexEntry{ID: "b", Subject: "two"}, []float32{4, 5, 6}))

	got, ok := s.Embedding("b")
	require.True(t, ok, "found in whichever subject's index holds it")
	assert.Equal(t, []float32{4, 5, 6}, got)

	got[0] = 9
	again, _ := s.Embedding("b")
	assert.Equal(t, []float32{4, 5, 6}, again, "changing the returned slice leaves the index alone")

	_, ok = s.Embedding("missing")
	assert.False(t, ok)
}
