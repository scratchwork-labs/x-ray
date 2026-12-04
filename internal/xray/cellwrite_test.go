package xray

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
)

var memoryCellsResource = schema.GroupResource{Group: "xray.triageagent.dev", Resource: "memorycells"}

func TestNotSavedMsg_Classes(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		prefix   string
		mayExist bool
	}{
		{"quota", apierrors.NewForbidden(memoryCellsResource, "c", errors.New("exceeded quota: memorycells")), "not saved: quota exceeded:", false},
		{"conflict", apierrors.NewConflict(memoryCellsResource, "c", errors.New("stale")), "not saved: conflict:", false},
		{"deadline", context.DeadlineExceeded, "not saved: timeout:", true},
		{"server timeout", apierrors.NewServerTimeout(memoryCellsResource, "create", 1), "not saved: timeout:", true},
		{"client i/o timeout", &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}, "not saved: timeout:", true},
		{"client net timeout", &net.DNSError{Err: "i/o timeout", Name: "kubernetes.default.svc", IsTimeout: true}, "not saved: timeout:", true},
		{"unavailable", apierrors.NewServiceUnavailable("etcd down"), "not saved: API unavailable:", true},
		{"connection refused", &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}, "not saved: API unavailable:", true},
		{"forbidden", apierrors.NewForbidden(memoryCellsResource, "c", errors.New("rbac says no")), "not saved: refused:", false},
		{"other", errors.New("boom"), "not saved: refused:", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			msg := notSavedMsg(tc.err)
			assert.True(t, len(msg) > len(tc.prefix) && msg[:len(tc.prefix)] == tc.prefix, "message %q should start with %q", msg, tc.prefix)
			assert.Contains(t, msg, tc.err.Error())
			if tc.mayExist {
				assert.Contains(t, msg, "may still have been written")
			} else {
				assert.NotContains(t, msg, "may still have been written")
			}
		})
	}
}

// A delete that may have landed says the cell may have been deleted, not written.
func TestNotDeletedMsg_SaysDeleted(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		prefix   string
		mayExist bool
	}{
		{"deadline", context.DeadlineExceeded, "not saved: timeout:", true},
		{"client i/o timeout", &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}, "not saved: timeout:", true},
		{"unavailable", apierrors.NewServiceUnavailable("etcd down"), "not saved: API unavailable:", true},
		{"forbidden", apierrors.NewForbidden(memoryCellsResource, "c", errors.New("rbac says no")), "not saved: refused:", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			msg := notDeletedMsg(tc.err)
			assert.True(t, strings.HasPrefix(msg, tc.prefix), "message %q should start with %q", msg, tc.prefix)
			assert.Contains(t, msg, tc.err.Error())
			assert.NotContains(t, msg, "may still have been written")
			if tc.mayExist {
				assert.Contains(t, msg, "may still have been deleted")
			} else {
				assert.NotContains(t, msg, "may still have been deleted")
			}
		})
	}
}

func TestLockCellWrites_Serializes(t *testing.T) {
	s := NewCellSyncer(newFakeCellClient(t), NewMemoryStore(), zerolog.Nop())
	unlock := lockCellWrites(s)

	acquired := make(chan struct{})
	go func() {
		u := lockCellWrites(s)
		close(acquired)
		u()
	}()

	select {
	case <-acquired:
		t.Fatal("second lock returned while the first was held")
	case <-time.After(50 * time.Millisecond):
	}
	unlock()
	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("second lock did not return after the first unlock")
	}

	done := make(chan struct{})
	go func() {
		lockCellWrites(nil)()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("a nil syncer must not block")
	}
}

func TestPersistCell_TimesOut(t *testing.T) {
	old := cellWriteTimeout
	cellWriteTimeout = 50 * time.Millisecond
	t.Cleanup(func() { cellWriteTimeout = old })

	s, _ := refusingCellSyncer(t, NewMemoryStore(), refuseMode{Block: true})
	it := &MemoryItem{ID: "note-slow", Kind: "note", Scope: "public", Title: "t", Content: "c"}

	start := time.Now()
	err := persistCell(context.Background(), s, it, "ns")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), time.Second)
}

func TestRemoveCell_TimesOut(t *testing.T) {
	old := cellWriteTimeout
	cellWriteTimeout = 50 * time.Millisecond
	t.Cleanup(func() { cellWriteTimeout = old })

	mem := NewMemoryStore()
	s, fakeClient := refusingCellSyncer(t, mem, refuseMode{Block: true})
	it := &MemoryItem{ID: "note-slow-del", Kind: "note", Scope: "public", Title: "t", Content: "c"}
	// The cell is there, put in through the fake itself, so Remove reaches Delete.
	require.NoError(t, NewCellSyncer(fakeClient, mem, zerolog.Nop()).Persist(context.Background(), it, "ns"))

	err := removeCell(context.Background(), s, it.ID, "ns")
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestPersistCell_IgnoresCallerCancel(t *testing.T) {
	s, fakeClient := refusingCellSyncer(t, NewMemoryStore(), refuseMode{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	it := &MemoryItem{ID: "note-cancelled", Kind: "note", Scope: "public", Title: "t", Content: "c"}
	require.NoError(t, persistCell(ctx, s, it, "ns"))

	got := &mcell.MemoryCell{}
	require.NoError(t, fakeClient.Get(context.Background(), k8stypes.NamespacedName{Namespace: "ns", Name: cellResourceName(it.ID)}, got))
}

func TestPersistInOrder_StopsAtFirstFailure(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	// id2 exists before the batch; id1 and id3 are new.
	_, msg := mem.Upsert(ctx, "note-2", "note", "public", "two", "old two", "me", "", "", nil, nil)
	require.Empty(t, msg)

	var items []*MemoryItem
	var snaps []ItemSnapshot
	for _, w := range []struct{ id, content string }{{"note-1", "new one"}, {"note-2", "new two"}, {"note-3", "new three"}} {
		res, msg := mem.Upsert(ctx, w.id, "note", "public", w.id, w.content, "me", "", "", nil, nil)
		require.Empty(t, msg)
		items = append(items, res.Item)
		snaps = append(snaps, res.Snapshot)
	}

	fakeClient := newFakeCellClient(t)
	refuse := errors.New("refused by test")
	failing := interceptor.NewClient(fakeClient, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if obj.GetName() == cellResourceName("note-2") {
				return refuse
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	s := NewCellSyncer(failing, mem, zerolog.Nop())

	out := persistInOrder(ctx, zerolog.Nop(), mem, s, "ns", items, snaps)

	assert.Equal(t, []string{"note-1"}, out.Persisted)
	assert.Equal(t, []string{"note-2", "note-3"}, out.Failed)
	require.ErrorIs(t, out.Err, refuse)

	cells := &mcell.MemoryCellList{}
	require.NoError(t, fakeClient.List(ctx, cells))
	require.Len(t, cells.Items, 1)
	assert.Equal(t, cellResourceName("note-1"), cells.Items[0].Name)

	require.NotNil(t, mem.Get("note-1"))
	assert.Equal(t, "new one", mem.Get("note-1").Content)
	require.NotNil(t, mem.Get("note-2"))
	assert.Equal(t, "old two", mem.Get("note-2").Content)
	assert.Nil(t, mem.Get("note-3"))
}

func TestPersistCell_CreateThenFailLeavesTheCell(t *testing.T) {
	s, fakeClient := refusingCellSyncer(t, NewMemoryStore(), refuseMode{CreateThenFail: true})
	it := &MemoryItem{ID: "note-landed", Kind: "note", Scope: "public", Title: "t", Content: "c"}

	err := persistCell(context.Background(), s, it, "ns")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Contains(t, notSavedMsg(err), "may still have been written")

	got := &mcell.MemoryCell{}
	require.NoError(t, fakeClient.Get(context.Background(), k8stypes.NamespacedName{Namespace: "ns", Name: cellResourceName(it.ID)}, got))
}
