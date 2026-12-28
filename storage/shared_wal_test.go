package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/jathurchan/raft/logger"
	"github.com/jathurchan/raft/types"
)

func TestSharedWAL_MultiGroupIsolationAndRecovery(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	opts := DefaultSharedWALOptions()
	opts.SyncOnAppend = true
	wal, err := NewSharedWAL(StorageConfig{Dir: dir}, opts, logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("NewSharedWAL failed: %v", err)
	}

	g1 := wal.ForGroup("g1")
	g2 := wal.ForGroup("g2")

	// Save independent persistent state.
	st1 := types.PersistentState{CurrentTerm: 3, VotedFor: "n1"}
	st2 := types.PersistentState{CurrentTerm: 7, VotedFor: "n2"}
	if err := g1.SaveState(ctx, st1); err != nil {
		t.Fatalf("g1 SaveState failed: %v", err)
	}
	if err := g2.SaveState(ctx, st2); err != nil {
		t.Fatalf("g2 SaveState failed: %v", err)
	}

	// Append entries to both groups.
	entries1 := []types.LogEntry{
		{Index: 1, Term: 1, Command: []byte("g1-a")},
		{Index: 2, Term: 2, Command: []byte("g1-b")},
		{Index: 3, Term: 3, Command: []byte("g1-c")},
	}
	entries2 := []types.LogEntry{
		{Index: 1, Term: 5, Command: []byte("g2-x")},
		{Index: 2, Term: 7, Command: []byte("g2-y")},
	}
	if err := g1.AppendLogEntries(ctx, entries1); err != nil {
		t.Fatalf("g1 AppendLogEntries failed: %v", err)
	}
	if err := g2.AppendLogEntries(ctx, entries2); err != nil {
		t.Fatalf("g2 AppendLogEntries failed: %v", err)
	}

	// Closing a per-group adapter must be a no-op.
	if err := g1.Close(); err != nil {
		t.Fatalf("g1.Close() failed: %v", err)
	}
	if _, err := g1.GetLogEntry(ctx, 1); err != nil {
		t.Fatalf("g1 should remain usable after adapter Close(): %v", err)
	}

	// Truncate suffix on g1, prefix on g2.
	if err := g1.TruncateLogSuffix(ctx, 3); err != nil {
		t.Fatalf("g1 TruncateLogSuffix failed: %v", err)
	}
	if err := g2.TruncateLogPrefix(ctx, 2); err != nil {
		t.Fatalf("g2 TruncateLogPrefix failed: %v", err)
	}

	if err := wal.Close(); err != nil {
		t.Fatalf("wal.Close failed: %v", err)
	}

	// Reopen and verify recovered state and logs.
	wal2, err := NewMultiGroupStorage(StorageConfig{Dir: dir}, opts, logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("NewMultiGroupStorage reopen failed: %v", err)
	}
	defer func() { _ = wal2.Close() }()

	rg1 := wal2.ForGroup("g1")
	rg2 := wal2.ForGroup("g2")

	gotSt1, err := rg1.LoadState(ctx)
	if err != nil || gotSt1 != st1 {
		t.Fatalf("g1 state mismatch: got %+v err=%v, want %+v", gotSt1, err, st1)
	}
	gotSt2, err := rg2.LoadState(ctx)
	if err != nil || gotSt2 != st2 {
		t.Fatalf("g2 state mismatch: got %+v err=%v, want %+v", gotSt2, err, st2)
	}

	if rg1.FirstLogIndex() != 1 || rg1.LastLogIndex() != 2 {
		t.Fatalf("g1 bounds mismatch: got [%d, %d], want [1, 2]", rg1.FirstLogIndex(), rg1.LastLogIndex())
	}
	if rg2.FirstLogIndex() != 2 || rg2.LastLogIndex() != 2 {
		t.Fatalf("g2 bounds mismatch: got [%d, %d], want [2, 2]", rg2.FirstLogIndex(), rg2.LastLogIndex())
	}

	gotEntries1, err := rg1.GetLogEntries(ctx, 1, 3)
	if err != nil || len(gotEntries1) != 2 || !bytes.Equal(gotEntries1[1].Command, []byte("g1-b")) {
		t.Fatalf("g1 entries mismatch: got %+v err=%v", gotEntries1, err)
	}
	gotEntry2, err := rg2.GetLogEntry(ctx, 2)
	if err != nil || !bytes.Equal(gotEntry2.Command, []byte("g2-y")) {
		t.Fatalf("g2 entry 2 mismatch: got %+v err=%v", gotEntry2, err)
	}
}

func TestSharedWAL_GetLogEntriesOutOfRange(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	wal, err := NewSharedWAL(StorageConfig{Dir: dir}, DefaultSharedWALOptions(), logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("NewSharedWAL failed: %v", err)
	}
	defer func() { _ = wal.Close() }()

	g := wal.ForGroup("range-test")
	if err := g.AppendLogEntries(ctx, []types.LogEntry{
		{Index: 5, Term: 1, Command: []byte("e5")},
		{Index: 6, Term: 1, Command: []byte("e6")},
		{Index: 7, Term: 1, Command: []byte("e7")},
	}); err != nil {
		t.Fatalf("AppendLogEntries failed: %v", err)
	}

	// Start before first index.
	if _, err := g.GetLogEntries(ctx, 4, 7); !errors.Is(err, ErrIndexOutOfRange) {
		t.Fatalf("expected ErrIndexOutOfRange for [4, 7), got %v", err)
	}
	// End past last index + 1 (partial overlap must NOT clamp).
	if _, err := g.GetLogEntries(ctx, 6, 9); !errors.Is(err, ErrIndexOutOfRange) {
		t.Fatalf("expected ErrIndexOutOfRange for [6, 9), got %v", err)
	}
	// Invalid range.
	if _, err := g.GetLogEntries(ctx, 6, 6); !errors.Is(err, ErrInvalidLogRange) {
		t.Fatalf("expected ErrInvalidLogRange for [6, 6), got %v", err)
	}
	// Exact valid range [5, 8).
	got, err := g.GetLogEntries(ctx, 5, 8)
	if err != nil || len(got) != 3 {
		t.Fatalf("expected 3 entries for [5, 8), got %d err=%v", len(got), err)
	}
}

func TestSharedWAL_RecoverTruncatesTornTail(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	opts := DefaultSharedWALOptions()
	wal, err := NewSharedWAL(StorageConfig{Dir: dir}, opts, logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("NewSharedWAL failed: %v", err)
	}

	g := wal.ForGroup("torn")
	for i := types.Index(1); i <= 5; i++ {
		if err := g.AppendLogEntries(ctx, []types.LogEntry{
			{Index: i, Term: 1, Command: []byte(fmt.Sprintf("cmd-%d", i))},
		}); err != nil {
			t.Fatalf("append %d failed: %v", i, err)
		}
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	// Append garbage simulating a torn write to the active segment.
	segPath := filepath.Join(dir, "wal", "wal-0000000001.seg")
	origInfo, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("stat segment failed: %v", err)
	}
	f, err := os.OpenFile(segPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open segment for append failed: %v", err)
	}
	if _, err := f.Write([]byte{0x00, 0x00, 0x00, 0x20, 0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02}); err != nil {
		_ = f.Close()
		t.Fatalf("append garbage failed: %v", err)
	}
	_ = f.Close()

	// Reopen: torn tail should be truncated back to origInfo.Size().
	wal2, err := NewSharedWAL(StorageConfig{Dir: dir}, opts, logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("reopen after torn tail failed: %v", err)
	}
	defer func() { _ = wal2.Close() }()

	afterInfo, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("stat segment after recovery failed: %v", err)
	}
	if afterInfo.Size() != origInfo.Size() {
		t.Fatalf("expected segment truncated to %d bytes, got %d", origInfo.Size(), afterInfo.Size())
	}

	rg := wal2.ForGroup("torn")
	if rg.LastLogIndex() != 5 {
		t.Fatalf("expected LastLogIndex=5 after recovery, got %d", rg.LastLogIndex())
	}
	entry, err := rg.GetLogEntry(ctx, 5)
	if err != nil || string(entry.Command) != "cmd-5" {
		t.Fatalf("unexpected entry 5: %+v err=%v", entry, err)
	}
}

func TestSharedWAL_SnapshotAtomicAndDetectsMismatch(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	wal, err := NewSharedWAL(StorageConfig{Dir: dir}, DefaultSharedWALOptions(), logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("NewSharedWAL failed: %v", err)
	}
	defer func() { _ = wal.Close() }()

	g := wal.ForGroup("snap-group")

	// No snapshot initially.
	if _, _, err := g.LoadSnapshot(ctx); !errors.Is(err, ErrNoSnapshot) {
		t.Fatalf("expected ErrNoSnapshot, got %v", err)
	}

	meta1 := types.SnapshotMetadata{LastIncludedIndex: 10, LastIncludedTerm: 2}
	data1 := []byte("snapshot-payload-v1")
	if err := g.SaveSnapshot(ctx, meta1, data1); err != nil {
		t.Fatalf("SaveSnapshot v1 failed: %v", err)
	}

	gotMeta, gotData, err := g.LoadSnapshot(ctx)
	if err != nil {
		t.Fatalf("LoadSnapshot v1 failed: %v", err)
	}
	if gotMeta != meta1 || !bytes.Equal(gotData, data1) {
		t.Fatalf("snapshot v1 mismatch: meta=%+v data=%q", gotMeta, string(gotData))
	}

	// Corrupt snapshot.dat without updating metadata (simulating mismatched metadata/data).
	groupSnapDir := filepath.Join(dir, "snapshots", groupSnapDirName("snap-group"))
	curBytes, err := os.ReadFile(filepath.Join(groupSnapDir, snapshotCurrentFilename))
	if err != nil {
		t.Fatalf("read CURRENT failed: %v", err)
	}
	verName := strings.TrimSpace(string(curBytes))
	dataPath := filepath.Join(groupSnapDir, verName, snapshotDataFilename)
	if err := os.WriteFile(dataPath, []byte("corrupted-payload!1"), 0o644); err != nil {
		t.Fatalf("corrupt snapshot.dat failed: %v", err)
	}

	if _, _, err := g.LoadSnapshot(ctx); !errors.Is(err, ErrCorruptedSnapshot) {
		t.Fatalf("expected ErrCorruptedSnapshot on CRC mismatch, got %v", err)
	}

	// Saving a new valid snapshot should atomically replace CURRENT and succeed.
	meta2 := types.SnapshotMetadata{LastIncludedIndex: 20, LastIncludedTerm: 3}
	data2 := []byte("snapshot-payload-v2-clean")
	if err := g.SaveSnapshot(ctx, meta2, data2); err != nil {
		t.Fatalf("SaveSnapshot v2 failed: %v", err)
	}
	gotMeta2, gotData2, err := g.LoadSnapshot(ctx)
	if err != nil {
		t.Fatalf("LoadSnapshot v2 failed: %v", err)
	}
	if gotMeta2 != meta2 || !bytes.Equal(gotData2, data2) {
		t.Fatalf("snapshot v2 mismatch: meta=%+v data=%q", gotMeta2, string(gotData2))
	}
}

func TestSharedWAL_RejectsOpsAfterClose(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	wal, err := NewSharedWAL(StorageConfig{Dir: dir}, DefaultSharedWALOptions(), logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("NewSharedWAL failed: %v", err)
	}
	g := wal.ForGroup("closed-test")

	if err := wal.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	// Second close is idempotent.
	if err := wal.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}

	if err := g.SaveState(ctx, types.PersistentState{CurrentTerm: 1}); !errors.Is(err, ErrStorageClosed) {
		t.Fatalf("SaveState after Close: got %v, want ErrStorageClosed", err)
	}
	if _, err := g.LoadState(ctx); !errors.Is(err, ErrStorageClosed) {
		t.Fatalf("LoadState after Close: got %v, want ErrStorageClosed", err)
	}
	if err := g.AppendLogEntries(ctx, []types.LogEntry{{Index: 1, Term: 1}}); !errors.Is(err, ErrStorageClosed) {
		t.Fatalf("AppendLogEntries after Close: got %v, want ErrStorageClosed", err)
	}
	if _, err := g.GetLogEntries(ctx, 1, 2); !errors.Is(err, ErrStorageClosed) {
		t.Fatalf("GetLogEntries after Close: got %v, want ErrStorageClosed", err)
	}
	if _, err := g.GetLogEntry(ctx, 1); !errors.Is(err, ErrStorageClosed) {
		t.Fatalf("GetLogEntry after Close: got %v, want ErrStorageClosed", err)
	}
	if err := g.TruncateLogSuffix(ctx, 1); !errors.Is(err, ErrStorageClosed) {
		t.Fatalf("TruncateLogSuffix after Close: got %v, want ErrStorageClosed", err)
	}
	if err := g.TruncateLogPrefix(ctx, 1); !errors.Is(err, ErrStorageClosed) {
		t.Fatalf("TruncateLogPrefix after Close: got %v, want ErrStorageClosed", err)
	}
	if err := g.ResetLog(ctx, types.LogEntry{Index: 1, Term: 1}); !errors.Is(err, ErrStorageClosed) {
		t.Fatalf("ResetLog after Close: got %v, want ErrStorageClosed", err)
	}
	if err := g.SaveSnapshot(ctx, types.SnapshotMetadata{LastIncludedIndex: 1}, []byte("x")); !errors.Is(err, ErrStorageClosed) {
		t.Fatalf("SaveSnapshot after Close: got %v, want ErrStorageClosed", err)
	}
	if _, _, err := g.LoadSnapshot(ctx); !errors.Is(err, ErrStorageClosed) {
		t.Fatalf("LoadSnapshot after Close: got %v, want ErrStorageClosed", err)
	}
}

func TestSharedWAL_ConcurrentGroupCommitAndSegmentRotation(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	opts := DefaultSharedWALOptions()
	opts.SegmentSize = 256 // Force frequent segment rotation.
	opts.MaxBatchSize = 16
	opts.EnableMetrics = true
	wal, err := NewSharedWAL(StorageConfig{Dir: dir}, opts, logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("NewSharedWAL failed: %v", err)
	}

	const numGroups = 6
	const entriesPerGroup = 10
	var wg sync.WaitGroup
	for gIdx := 0; gIdx < numGroups; gIdx++ {
		wg.Add(1)
		go func(gid string) {
			defer wg.Done()
			st := wal.ForGroup(gid)
			for i := types.Index(1); i <= entriesPerGroup; i++ {
				if err := st.AppendLogEntries(ctx, []types.LogEntry{
					{Index: i, Term: 1, Command: []byte(fmt.Sprintf("%s-entry-%d", gid, i))},
				}); err != nil {
					t.Errorf("group %s append %d failed: %v", gid, i, err)
					return
				}
			}
		}(fmt.Sprintf("group-%d", gIdx))
	}
	wg.Wait()

	metrics := wal.GetMetrics()
	if metrics == nil || metrics["append_ops"] != numGroups*entriesPerGroup {
		t.Fatalf("unexpected metrics: %+v", metrics)
	}
	if wal.GetMetricsSummary() == "Storage metrics disabled" {
		t.Fatalf("expected non-disabled metrics summary")
	}

	if err := wal.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen and verify all groups recovered across rotated segments.
	wal2, err := NewSharedWAL(StorageConfig{Dir: dir}, opts, logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer func() { _ = wal2.Close() }()

	for gIdx := 0; gIdx < numGroups; gIdx++ {
		gid := fmt.Sprintf("group-%d", gIdx)
		st := wal2.ForGroup(gid)
		if st.LastLogIndex() != entriesPerGroup {
			t.Fatalf("group %s LastLogIndex=%d, want %d", gid, st.LastLogIndex(), entriesPerGroup)
		}
		e, err := st.GetLogEntry(ctx, entriesPerGroup)
		want := fmt.Sprintf("%s-entry-%d", gid, entriesPerGroup)
		if err != nil || string(e.Command) != want {
			t.Fatalf("group %s last entry mismatch: got %q err=%v, want %q", gid, string(e.Command), err, want)
		}
	}

	wal2.ResetMetrics()
	if m := wal2.GetMetrics(); m["append_ops"] != 0 {
		t.Fatalf("expected append_ops reset to 0, got %d", m["append_ops"])
	}
}

func TestSharedWAL_ForGroupValidation(t *testing.T) {
	dir := t.TempDir()
	wal, err := NewSharedWAL(StorageConfig{Dir: dir}, DefaultSharedWALOptions(), logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("NewSharedWAL failed: %v", err)
	}
	defer func() { _ = wal.Close() }()

	assertPanics := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if r := recover(); r == nil {
				t.Fatalf("%s: expected panic, got nil", name)
			}
		}()
		fn()
	}

	assertPanics("empty groupID", func() { _ = wal.ForGroup("") })
	assertPanics("oversized groupID", func() { _ = wal.ForGroup(strings.Repeat("g", math.MaxUint16+1)) })
}

func TestSharedWAL_CloseDrainsMoreThanMaxBatchSizeAndConcurrentClose(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultSharedWALOptions()
	opts.MaxBatchSize = 4
	opts.SyncOnAppend = true
	wal, err := NewSharedWAL(StorageConfig{Dir: dir}, opts, logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("NewSharedWAL failed: %v", err)
	}

	const numGroups = 24
	var wg sync.WaitGroup
	errCh := make(chan error, numGroups)
	for i := 0; i < numGroups; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			g := wal.ForGroup(fmt.Sprintf("drain-%d", id))
			err := g.AppendLogEntries(context.Background(), []types.LogEntry{
				{Index: 1, Term: 1, Command: []byte("payload")},
			})
			if err != nil && !errors.Is(err, ErrStorageClosed) {
				errCh <- err
			}
		}(i)
	}

	// Trigger multiple concurrent Close calls while writes are flooding submitCh.
	var closeWg sync.WaitGroup
	for i := 0; i < 4; i++ {
		closeWg.Add(1)
		go func() {
			defer closeWg.Done()
			if err := wal.Close(); err != nil {
				errCh <- err
			}
		}()
	}

	wg.Wait()
	closeWg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("unexpected error during close drain: %v", err)
	}
}

func TestSharedWAL_SubmitContextCancelStaysConsistent(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultSharedWALOptions()
	opts.SyncOnAppend = true
	wal, err := NewSharedWAL(StorageConfig{Dir: dir}, opts, logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("NewSharedWAL failed: %v", err)
	}

	g := wal.ForGroup("cancel-test")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := g.AppendLogEntries(ctx, []types.LogEntry{{Index: 1, Term: 1, Command: []byte("canceled")}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// Enqueue an already-valid request with a short timeout and verify disk/memory match after reopen.
	ctx2, cancel2 := context.WithCancel(context.Background())
	rec, _, err := encodeWALRecord(walRecState, "cancel-test", make([]byte, 10))
	if err != nil {
		t.Fatalf("encodeWALRecord failed: %v", err)
	}
	req := &walWriteReq{
		records:       [][]byte{rec},
		relCmdOffsets: []int64{-1},
		done:          make(chan struct{}),
	}
	cancel2()
	// Bypassing submit's initial ctx check simulates cancellation after enqueue but before flush.
	req.ctx = ctx2
	wal.submitCh <- req
	<-req.done
	if !errors.Is(req.err, context.Canceled) {
		t.Fatalf("expected canceled request to be skipped before write, got %v", req.err)
	}

	if err := wal.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	wal2, err := NewSharedWAL(StorageConfig{Dir: dir}, opts, logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer func() { _ = wal2.Close() }()
	rg := wal2.ForGroup("cancel-test")
	if rg.LastLogIndex() != 0 {
		t.Fatalf("expected LastLogIndex=0 after canceled append, got %d", rg.LastLogIndex())
	}
}

func TestSharedWAL_RecoverRejectsCorruptHistoricalSegment(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultSharedWALOptions()
	opts.SegmentSize = 16 // Force each entry onto its own segment.
	wal, err := NewSharedWAL(StorageConfig{Dir: dir}, opts, logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("NewSharedWAL failed: %v", err)
	}

	g := wal.ForGroup("hist")
	for i := types.Index(1); i <= 3; i++ {
		if err := g.AppendLogEntries(context.Background(), []types.LogEntry{
			{Index: i, Term: 1, Command: []byte(fmt.Sprintf("cmd-%d", i))},
		}); err != nil {
			t.Fatalf("append %d failed: %v", i, err)
		}
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Append garbage to segment 1 (non-final historical segment).
	seg1Path := filepath.Join(dir, "wal", "wal-0000000001.seg")
	f, err := os.OpenFile(seg1Path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open seg1 failed: %v", err)
	}
	if _, err := f.Write([]byte{0x00, 0x00, 0x00, 0x10, 0xDE, 0xAD, 0xBE, 0xEF, 0x01}); err != nil {
		_ = f.Close()
		t.Fatalf("append garbage to seg1 failed: %v", err)
	}
	_ = f.Close()

	wal2, err := NewSharedWAL(StorageConfig{Dir: dir}, opts, logger.NewNoOpLogger())
	if err == nil {
		_ = wal2.Close()
		t.Fatal("expected recovery error for corrupted historical segment")
	}
	if !errors.Is(err, ErrCorruptedLog) {
		t.Fatalf("expected ErrCorruptedLog, got %v", err)
	}
}

func TestSharedWAL_LogBoundsContracts(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	wal, err := NewSharedWAL(StorageConfig{Dir: dir}, DefaultSharedWALOptions(), logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("NewSharedWAL failed: %v", err)
	}
	defer func() { _ = wal.Close() }()

	g := wal.ForGroup("bounds")

	// Reject Index == 0.
	if err := g.AppendLogEntries(ctx, []types.LogEntry{{Index: 0, Term: 1}}); !errors.Is(err, ErrIndexOutOfRange) {
		t.Fatalf("AppendLogEntries index 0: got %v, want ErrIndexOutOfRange", err)
	}
	if err := g.ResetLog(ctx, types.LogEntry{Index: 0, Term: 1}); !errors.Is(err, ErrIndexOutOfRange) {
		t.Fatalf("ResetLog index 0: got %v, want ErrIndexOutOfRange", err)
	}

	// Empty log truncations match FileStorage.
	if err := g.TruncateLogSuffix(ctx, 1); err != nil {
		t.Fatalf("TruncateLogSuffix on empty log failed: %v", err)
	}
	if err := g.TruncateLogPrefix(ctx, 1); err != nil {
		t.Fatalf("TruncateLogPrefix(1) on empty log failed: %v", err)
	}
	if err := g.TruncateLogPrefix(ctx, 2); !errors.Is(err, ErrIndexOutOfRange) {
		t.Fatalf("TruncateLogPrefix(2) on empty log: got %v, want ErrIndexOutOfRange", err)
	}

	// Populate compacted log [5, 6, 7].
	if err := g.AppendLogEntries(ctx, []types.LogEntry{
		{Index: 5, Term: 1, Command: []byte("e5")},
		{Index: 6, Term: 1, Command: []byte("e6")},
		{Index: 7, Term: 1, Command: []byte("e7")},
	}); err != nil {
		t.Fatalf("AppendLogEntries failed: %v", err)
	}

	// TruncateLogSuffix protects compacted boundary when first > 1.
	if err := g.TruncateLogSuffix(ctx, 5); !errors.Is(err, ErrIndexOutOfRange) {
		t.Fatalf("TruncateLogSuffix at compacted boundary: got %v, want ErrIndexOutOfRange", err)
	}
	if err := g.TruncateLogSuffix(ctx, 8); err != nil {
		t.Fatalf("TruncateLogSuffix at last+1 should be no-op, got %v", err)
	}
	if err := g.TruncateLogSuffix(ctx, 9); !errors.Is(err, ErrIndexOutOfRange) {
		t.Fatalf("TruncateLogSuffix past last+1: got %v, want ErrIndexOutOfRange", err)
	}

	// TruncateLogPrefix is no-op for <= first and rejects > last+1.
	if err := g.TruncateLogPrefix(ctx, 3); err != nil {
		t.Fatalf("TruncateLogPrefix below first should be no-op, got %v", err)
	}
	if err := g.TruncateLogPrefix(ctx, 9); !errors.Is(err, ErrIndexOutOfRange) {
		t.Fatalf("TruncateLogPrefix past last+1: got %v, want ErrIndexOutOfRange", err)
	}
}

func TestSharedWAL_RecordSizeBounds(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	wal, err := NewSharedWAL(StorageConfig{Dir: dir}, DefaultSharedWALOptions(), logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("NewSharedWAL failed: %v", err)
	}
	defer func() { _ = wal.Close() }()

	g := wal.ForGroup("sizes")
	oversizedVote := types.NodeID(strings.Repeat("v", math.MaxUint16+1))
	if err := g.SaveState(ctx, types.PersistentState{CurrentTerm: 1, VotedFor: oversizedVote}); !errors.Is(err, ErrStorageIO) {
		t.Fatalf("expected ErrStorageIO for oversized VotedFor, got %v", err)
	}

	oversizedPayload := make([]byte, maxWALBodyLen+1)
	if _, _, err := encodeWALRecord(walRecAppend, "sizes", oversizedPayload); !errors.Is(err, ErrStorageIO) {
		t.Fatalf("expected ErrStorageIO for oversized WAL body, got %v", err)
	}
}

func TestSharedWAL_SnapshotIsolationAndRestartNoCollision(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	opts := DefaultSharedWALOptions()

	wal, err := NewSharedWAL(StorageConfig{Dir: dir}, opts, logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("NewSharedWAL failed: %v", err)
	}

	// Colliding names under the old sanitizer plus "." must remain completely isolated.
	groups := map[string][]byte{
		"a/b": []byte("slash"),
		"a_b": []byte("underscore"),
		".":   []byte("dot"),
	}
	meta := types.SnapshotMetadata{LastIncludedIndex: 10, LastIncludedTerm: 2}
	for gid, data := range groups {
		if err := wal.ForGroup(gid).SaveSnapshot(ctx, meta, data); err != nil {
			t.Fatalf("SaveSnapshot %q failed: %v", gid, err)
		}
	}
	for gid, want := range groups {
		gotMeta, gotData, err := wal.ForGroup(gid).LoadSnapshot(ctx)
		if err != nil || gotMeta != meta || !bytes.Equal(gotData, want) {
			t.Fatalf("LoadSnapshot %q mismatch: meta=%+v data=%q err=%v", gid, gotMeta, string(gotData), err)
		}
	}

	if err := wal.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// After restart (snapSeq resets to 0), saving the same (Index, Term) must succeed.
	wal2, err := NewSharedWAL(StorageConfig{Dir: dir}, opts, logger.NewNoOpLogger())
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer func() { _ = wal2.Close() }()

	updated := []byte("slash-after-restart")
	if err := wal2.ForGroup("a/b").SaveSnapshot(ctx, meta, updated); err != nil {
		t.Fatalf("SaveSnapshot same (index,term) after restart failed: %v", err)
	}
	gotMeta, gotData, err := wal2.ForGroup("a/b").LoadSnapshot(ctx)
	if err != nil || gotMeta != meta || !bytes.Equal(gotData, updated) {
		t.Fatalf("LoadSnapshot after restart mismatch: meta=%+v data=%q err=%v", gotMeta, string(gotData), err)
	}
}
