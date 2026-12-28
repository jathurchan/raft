package raft

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jathurchan/raft/logger"
	"github.com/jathurchan/raft/raft/proto"
	"github.com/jathurchan/raft/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type recordingRPCHandler struct {
	voteTerm     types.Term
	appendTerm   types.Term
	snapTerm     types.Term
	voteCalls    atomic.Int64
	appendCalls  atomic.Int64
	snapCalls    atomic.Int64
}

func (h *recordingRPCHandler) RequestVote(_ context.Context, _ *types.RequestVoteArgs) (*types.RequestVoteReply, error) {
	h.voteCalls.Add(1)
	return &types.RequestVoteReply{Term: h.voteTerm, VoteGranted: true}, nil
}

func (h *recordingRPCHandler) AppendEntries(_ context.Context, _ *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
	h.appendCalls.Add(1)
	return &types.AppendEntriesReply{Term: h.appendTerm, Success: true}, nil
}

func (h *recordingRPCHandler) InstallSnapshot(_ context.Context, _ *types.InstallSnapshotArgs) (*types.InstallSnapshotReply, error) {
	h.snapCalls.Add(1)
	return &types.InstallSnapshotReply{Term: h.snapTerm}, nil
}

func TestMultiGroupNetworkManager_RoutesByGroupID(t *testing.T) {
	var serverShutdown atomic.Bool
	serverNM, err := NewMultiGroupGRPCNetworkManager(
		"node-2",
		"127.0.0.1:0",
		nil,
		&serverShutdown,
		logger.NewNoOpLogger(),
		NewNoOpMetrics(),
		NewStandardClock(),
		DefaultGRPCNetworkManagerOptions(),
	)
	if err != nil {
		t.Fatalf("NewMultiGroupGRPCNetworkManager server failed: %v", err)
	}

	h1 := &recordingRPCHandler{voteTerm: 11, appendTerm: 12, snapTerm: 13}
	h2 := &recordingRPCHandler{voteTerm: 21, appendTerm: 22, snapTerm: 23}

	if err := serverNM.RegisterGroup("", h1); err == nil {
		t.Fatal("expected error for empty group ID")
	}
	if err := serverNM.RegisterGroup("g1", nil); err == nil {
		t.Fatal("expected error for nil handler")
	}
	if err := serverNM.RegisterGroup("g1", h1); err != nil {
		t.Fatalf("RegisterGroup g1 failed: %v", err)
	}
	if err := serverNM.RegisterGroup("g1", h1); err == nil {
		t.Fatal("expected error for duplicate group ID")
	}
	if err := serverNM.RegisterGroup("g2", h2); err != nil {
		t.Fatalf("RegisterGroup g2 failed: %v", err)
	}

	if err := serverNM.Start(); err != nil {
		t.Fatalf("serverNM.Start failed: %v", err)
	}
	defer func() {
		serverShutdown.Store(true)
		_ = serverNM.Stop()
	}()

	var clientShutdown atomic.Bool
	clientNM, err := NewMultiGroupGRPCNetworkManager(
		"node-1",
		"127.0.0.1:0",
		map[types.NodeID]PeerConfig{
			"node-2": {Address: serverNM.LocalAddr()},
		},
		&clientShutdown,
		logger.NewNoOpLogger(),
		NewNoOpMetrics(),
		NewStandardClock(),
		DefaultGRPCNetworkManagerOptions(),
	)
	if err != nil {
		t.Fatalf("NewMultiGroupGRPCNetworkManager client failed: %v", err)
	}
	if err := clientNM.Start(); err != nil {
		t.Fatalf("clientNM.Start failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	c1 := clientNM.ForGroup("g1")
	c2 := clientNM.ForGroup("g2")

	// RequestVote routing.
	rv1, err := c1.SendRequestVote(ctx, "node-2", &types.RequestVoteArgs{Term: 1, CandidateID: "node-1"})
	if err != nil || rv1.Term != 11 {
		t.Fatalf("g1 RequestVote mismatch: reply=%+v err=%v", rv1, err)
	}
	rv2, err := c2.SendRequestVote(ctx, "node-2", &types.RequestVoteArgs{Term: 1, CandidateID: "node-1"})
	if err != nil || rv2.Term != 21 {
		t.Fatalf("g2 RequestVote mismatch: reply=%+v err=%v", rv2, err)
	}

	// AppendEntries routing.
	ae1, err := c1.SendAppendEntries(ctx, "node-2", &types.AppendEntriesArgs{Term: 1, LeaderID: "node-1"})
	if err != nil || ae1.Term != 12 {
		t.Fatalf("g1 AppendEntries mismatch: reply=%+v err=%v", ae1, err)
	}
	ae2, err := c2.SendAppendEntries(ctx, "node-2", &types.AppendEntriesArgs{Term: 1, LeaderID: "node-1"})
	if err != nil || ae2.Term != 22 {
		t.Fatalf("g2 AppendEntries mismatch: reply=%+v err=%v", ae2, err)
	}

	// InstallSnapshot routing.
	is1, err := c1.SendInstallSnapshot(ctx, "node-2", &types.InstallSnapshotArgs{Term: 1, LeaderID: "node-1", Data: []byte("s1")})
	if err != nil || is1.Term != 13 {
		t.Fatalf("g1 InstallSnapshot mismatch: reply=%+v err=%v", is1, err)
	}
	is2, err := c2.SendInstallSnapshot(ctx, "node-2", &types.InstallSnapshotArgs{Term: 1, LeaderID: "node-1", Data: []byte("s2")})
	if err != nil || is2.Term != 23 {
		t.Fatalf("g2 InstallSnapshot mismatch: reply=%+v err=%v", is2, err)
	}

	if h1.voteCalls.Load() != 1 || h1.appendCalls.Load() != 1 || h1.snapCalls.Load() != 1 {
		t.Fatalf("unexpected h1 counts: v=%d a=%d s=%d", h1.voteCalls.Load(), h1.appendCalls.Load(), h1.snapCalls.Load())
	}
	if h2.voteCalls.Load() != 1 || h2.appendCalls.Load() != 1 || h2.snapCalls.Load() != 1 {
		t.Fatalf("unexpected h2 counts: v=%d a=%d s=%d", h2.voteCalls.Load(), h2.appendCalls.Load(), h2.snapCalls.Load())
	}

	// Missing and unknown group_id errors.
	rawConn, err := grpc.NewClient(serverNM.LocalAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("raw grpc.NewClient failed: %v", err)
	}
	defer func() { _ = rawConn.Close() }()
	rawClient := proto.NewRaftClient(rawConn)

	if _, err := rawClient.RequestVote(ctx, &proto.RequestVoteRequest{Term: 1, CandidateId: "node-1"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for missing group_id, got %v", err)
	}
	if _, err := rawClient.RequestVote(ctx, &proto.RequestVoteRequest{Term: 1, CandidateId: "node-1", GroupId: "unknown"}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound for unknown group_id, got %v", err)
	}

	// Unregister group routes to NotFound.
	serverNM.UnregisterGroup("g2")
	if _, err := rawClient.RequestVote(ctx, &proto.RequestVoteRequest{Term: 1, CandidateId: "node-1", GroupId: "g2"}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound for unregistered g2, got %v", err)
	}

	// Per-group Stop() is a no-op.
	if err := c1.Stop(); err != nil {
		t.Fatalf("c1.Stop() failed: %v", err)
	}

	// After clientNM.Stop(), no post-Stop dials may occur.
	clientShutdown.Store(true)
	if err := clientNM.Stop(); err != nil {
		t.Fatalf("clientNM.Stop failed: %v", err)
	}

	if _, err := c1.SendRequestVote(ctx, "node-2", &types.RequestVoteArgs{Term: 2}); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("expected ErrShuttingDown on SendRequestVote after Stop, got %v", err)
	}
	if _, err := c1.SendAppendEntries(ctx, "node-2", &types.AppendEntriesArgs{Term: 2}); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("expected ErrShuttingDown on SendAppendEntries after Stop, got %v", err)
	}
	if _, err := c1.SendInstallSnapshot(ctx, "node-2", &types.InstallSnapshotArgs{Term: 2}); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("expected ErrShuttingDown on SendInstallSnapshot after Stop, got %v", err)
	}
	if err := c1.ResetConnection(ctx, "node-2"); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("expected ErrShuttingDown on ResetConnection after Stop, got %v", err)
	}
}

type errRPCHandler struct {
	err error
}

func (h *errRPCHandler) RequestVote(context.Context, *types.RequestVoteArgs) (*types.RequestVoteReply, error) {
	return nil, h.err
}
func (h *errRPCHandler) AppendEntries(context.Context, *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
	return nil, h.err
}
func (h *errRPCHandler) InstallSnapshot(context.Context, *types.InstallSnapshotArgs) (*types.InstallSnapshotReply, error) {
	return nil, h.err
}

func TestMultiGroupNetworkManager_ForGroupPanicsOnEmpty(t *testing.T) {
	var shutdown atomic.Bool
	nm, err := NewMultiGroupGRPCNetworkManager(
		"node-1",
		"127.0.0.1:0",
		nil,
		&shutdown,
		logger.NewNoOpLogger(),
		NewNoOpMetrics(),
		NewStandardClock(),
		DefaultGRPCNetworkManagerOptions(),
	)
	if err != nil {
		t.Fatalf("NewMultiGroupGRPCNetworkManager failed: %v", err)
	}

	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected ForGroup(\"\") to panic")
		}
	}()
	_ = nm.ForGroup("")
}

func TestMultiGroupNetworkManager_GroupErrorsAndResetIsolation(t *testing.T) {
	var serverShutdown atomic.Bool
	serverNM, err := NewMultiGroupGRPCNetworkManager(
		"node-2",
		"127.0.0.1:0",
		nil,
		&serverShutdown,
		logger.NewNoOpLogger(),
		NewNoOpMetrics(),
		NewStandardClock(),
		DefaultGRPCNetworkManagerOptions(),
	)
	if err != nil {
		t.Fatalf("server NewMultiGroupGRPCNetworkManager failed: %v", err)
	}
	if err := serverNM.RegisterGroup("ok", &recordingRPCHandler{voteTerm: 7}); err != nil {
		t.Fatalf("RegisterGroup ok failed: %v", err)
	}
	if err := serverNM.RegisterGroup("stopping", &errRPCHandler{err: ErrShuttingDown}); err != nil {
		t.Fatalf("RegisterGroup stopping failed: %v", err)
	}
	if err := serverNM.Start(); err != nil {
		t.Fatalf("server Start failed: %v", err)
	}
	defer func() {
		serverShutdown.Store(true)
		_ = serverNM.Stop()
	}()

	var clientShutdown atomic.Bool
	clientNM, err := NewMultiGroupGRPCNetworkManager(
		"node-1",
		"127.0.0.1:0",
		map[types.NodeID]PeerConfig{"node-2": {Address: serverNM.LocalAddr()}},
		&clientShutdown,
		logger.NewNoOpLogger(),
		NewNoOpMetrics(),
		NewStandardClock(),
		DefaultGRPCNetworkManagerOptions(),
	)
	if err != nil {
		t.Fatalf("client NewMultiGroupGRPCNetworkManager failed: %v", err)
	}
	if err := clientNM.Start(); err != nil {
		t.Fatalf("client Start failed: %v", err)
	}
	defer func() {
		clientShutdown.Store(true)
		_ = clientNM.Stop()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	okAdapter := clientNM.ForGroup("ok")
	if _, err := okAdapter.SendRequestVote(ctx, "node-2", &types.RequestVoteArgs{Term: 1, CandidateID: "node-1"}); err != nil {
		t.Fatalf("initial ok RPC failed: %v", err)
	}

	// Per-group ResetConnection must be a no-op and keep the shared connection intact.
	if err := okAdapter.ResetConnection(ctx, "node-2"); err != nil {
		t.Fatalf("expected no-op ResetConnection to return nil, got %v", err)
	}
	st, err := clientNM.PeerStatus("node-2")
	if err != nil || !st.Connected {
		t.Fatalf("expected peer to remain connected after no-op ResetConnection, got %+v err=%v", st, err)
	}

	// Group-level NotFound error must not mark the shared peer connection unhealthy.
	missingAdapter := clientNM.ForGroup("missing")
	if _, err := missingAdapter.SendRequestVote(ctx, "node-2", &types.RequestVoteArgs{Term: 1, CandidateID: "node-1"}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound for missing group, got %v", err)
	}
	st, err = clientNM.PeerStatus("node-2")
	if err != nil || !st.Connected {
		t.Fatalf("expected peer to remain connected after NotFound group error, got %+v err=%v", st, err)
	}

	// ErrShuttingDown from a single stopping group must map to codes.Aborted / ErrShuttingDown.
	stoppingAdapter := clientNM.ForGroup("stopping")
	if _, err := stoppingAdapter.SendRequestVote(ctx, "node-2", &types.RequestVoteArgs{Term: 1, CandidateID: "node-1"}); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("expected ErrShuttingDown for stopping group RequestVote, got %v", err)
	}
	if _, err := stoppingAdapter.SendAppendEntries(ctx, "node-2", &types.AppendEntriesArgs{Term: 1, LeaderID: "node-1"}); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("expected ErrShuttingDown for stopping group AppendEntries, got %v", err)
	}
	if _, err := stoppingAdapter.SendInstallSnapshot(ctx, "node-2", &types.InstallSnapshotArgs{Term: 1, LeaderID: "node-1"}); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("expected ErrShuttingDown for stopping group InstallSnapshot, got %v", err)
	}
}
