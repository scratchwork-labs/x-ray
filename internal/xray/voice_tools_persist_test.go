package xray

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// persistVoiceTool is the voice tool called name, in a session of userHash, a user
// allowed to write, whose writes persist through syncer into namespace "ns".
func persistVoiceTool(t *testing.T, mem *MemoryStore, syncer *CellSyncer, userHash, name string) voiceToolDef {
	t.Helper()
	tools := buildVoiceTools(mem, syncer, "ns", "user", userHash, []string{userHash}, nil, nil, 0, zerolog.Nop(),
		func() []string { return nil }, &atomic.Bool{}, &atomic.Bool{}, make(chan struct{}))
	for _, tool := range tools {
		if tool.decl.Name == name {
			return tool
		}
	}
	t.Fatalf("no voice tool %s", name)
	return voiceToolDef{}
}

func TestVoiceUpsert_Refused(t *testing.T) {
	mem := NewMemoryStore()
	user := stableUserID("azure:user-a")
	upsertItem(t, mem, "kept", "note", "public", "Kept", "a note already saved", "", nil)
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{Create: errRefusedByTest})
	persistItems(t, fakeClient, mem, "kept")
	before, cellsBefore := storeState(mem), cellState(t, fakeClient)

	result, err := persistVoiceTool(t, mem, syncer, user, "upsert_memory").handler(context.Background(),
		map[string]any{"kind": "note", "scope": "private", "title": "Voice note", "content": "a note the cluster turns away"})

	require.NoError(t, err)
	assert.Contains(t, result, `"error":"not saved:`)
	assert.Equal(t, before, storeState(mem))
	assert.Equal(t, cellsBefore, cellState(t, fakeClient))
}

func TestVoiceSave_Refused(t *testing.T) {
	mem := NewMemoryStore()
	user := stableUserID("azure:user-a")
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{Create: errRefusedByTest})

	result, err := persistVoiceTool(t, mem, syncer, user, "save_memory").handler(context.Background(),
		map[string]any{"title": "Session", "content": "what this session decided", "kind": "episodic"})

	require.NoError(t, err)
	assert.Contains(t, result, `"error":"not saved:`)
	assert.Empty(t, storeState(mem))
	assert.Empty(t, cellState(t, fakeClient))
}

func TestVoiceDelete_Refused(t *testing.T) {
	mem := NewMemoryStore()
	user := stableUserID("azure:user-a")
	note := upsertItem(t, mem, "", "note", "private", "My note", "a note the cluster keeps", user, nil)
	syncer, fakeClient := refusingCellSyncer(t, mem, refuseMode{Delete: errRefusedByTest})
	persistItems(t, fakeClient, mem, note)
	before, cellsBefore := storeState(mem), cellState(t, fakeClient)

	result, err := persistVoiceTool(t, mem, syncer, user, "delete_memory").handler(context.Background(), map[string]any{"id": note})

	require.NoError(t, err)
	assert.Contains(t, result, `"error":"not saved:`)
	assert.Equal(t, before, storeState(mem), "the note stays in the store")
	assert.Equal(t, cellsBefore, cellState(t, fakeClient), "and in the cluster")
}

func TestVoiceDelete_PrivateNoteNotAnnouncedToOthers(t *testing.T) {
	mem := NewMemoryStore()
	user := stableUserID("azure:user-a")
	note := upsertItem(t, mem, "", "note", "private", "My note", "a private note", user, nil)
	syncer, fakeClient := watchWinsDelete(t, mem)
	persistItems(t, fakeClient, mem, note)
	other, cancelOther := mem.hub.Subscribe(stableUserID("azure:user-b"))
	defer cancelOther()
	owner, cancelOwner := mem.hub.Subscribe(user)
	defer cancelOwner()

	result, err := persistVoiceTool(t, mem, syncer, user, "delete_memory").handler(context.Background(), map[string]any{"id": note})

	require.NoError(t, err)
	assert.Contains(t, result, `"status":"deleted"`)
	assert.Nil(t, mem.GetItem(note))
	assert.Zero(t, deletesOf(t, other, note), "another user hears nothing of the note")
	assert.Equal(t, 1, deletesOf(t, owner, note), "its owner hears of the delete once")
}
