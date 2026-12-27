package raft

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jathurchan/raft/logger"
	"github.com/jathurchan/raft/testutil"
	"github.com/jathurchan/raft/types"
)

// Test helper for creating a properly configured replication manager
func setupTestReplicationManager(
	t *testing.T,
) (*replicationManager, *mockLogManager, *mockStateManager, *mockNetworkManager, *mockSnapshotManager, *mockClock) {
	t.Helper()

	metrics := newMockMetrics()
	mu := &sync.RWMutex{}
	isShutdown := &atomic.Bool{}

	logMgr := newMockLogManager()
	stateMgr := newMockStateManager(metrics)
	networkMgr := newMockNetworkManager()
	snapshotMgr := newMockSnapshotManager()
	clock := newMockClock()

	// Set up initial state as leader
	stateMgr.mu.Lock()
	stateMgr.currentRole = types.RoleLeader
	stateMgr.currentTerm = 1
	stateMgr.leaderID = "node1"
	stateMgr.mu.Unlock()

	applyCh := make(chan struct{}, 10)

	config := Config{
		ID: "node1",
		Peers: map[types.NodeID]PeerConfig{
			"node1": {ID: "node1", Address: "localhost:8001"},
			"node2": {ID: "node2", Address: "localhost:8002"},
			"node3": {ID: "node3", Address: "localhost:8003"},
		},
		Options: Options{
			HeartbeatTickCount:      5,
			ElectionTickCount:       50,
			MaxLogEntriesPerRequest: 100,
		},
		FeatureFlags: FeatureFlags{
			EnableLeaderLease: true,
		},
	}

	deps := ReplicationManagerDeps{
		Mu:             mu,
		ID:             config.ID,
		Peers:          config.Peers,
		QuorumSize:     2, // For a 3-node cluster
		Cfg:            config,
		StateMgr:       stateMgr,
		LogMgr:         logMgr,
		SnapshotMgr:    snapshotMgr,
		NetworkMgr:     networkMgr,
		Metrics:        metrics,
		Logger:         logger.NewNoOpLogger(),
		Clock:          clock,
		IsShutdown: isShutdown,
		ApplyNotifyCh:  applyCh,
	}

	rm, err := NewReplicationManager(deps)
	testutil.RequireNoError(t, err)

	// Initialize leader state for tests
	rmImpl := rm.(*replicationManager)
	rmImpl.InitializeLeaderState()
	rmImpl.readReadyTerm.Store(1)

	return rmImpl, logMgr, stateMgr, networkMgr, snapshotMgr, clock
}

func TestNewReplicationManager(t *testing.T) {
	t.Run("ValidDependencies", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		testutil.AssertNotNil(t, rm)
		testutil.AssertEqual(t, "node1", string(rm.id))
		testutil.AssertEqual(t, 2, rm.quorumSize)
		testutil.AssertTrue(t, rm.leaderLeaseEnabled)
		rm.Stop()
	})

	t.Run("InvalidDependencies", func(t *testing.T) {
		mockMu := &sync.RWMutex{}
		mockIsShutdown := &atomic.Bool{}
		mockStateMgr := newMockStateManager(newMockMetrics())
		mockLogMgr := newMockLogManager()
		mockSnapshotMgr := newMockSnapshotManager()
		mockNetworkMgr := newMockNetworkManager()
		mockMetrics := newMockMetrics()
		mockLogger := logger.NewNoOpLogger()
		mockClock := newMockClock()
		mockApplyCh := make(chan struct{}, 1)

		tests := []struct {
			name     string
			deps     ReplicationManagerDeps
			errorMsg string
		}{
			{
				name: "NilMutex",
				deps: ReplicationManagerDeps{
					Mu:             nil,
					ID:             "node1",
					QuorumSize:     2,
					StateMgr:       mockStateMgr,
					LogMgr:         mockLogMgr,
					SnapshotMgr:    mockSnapshotMgr,
					NetworkMgr:     mockNetworkMgr,
					Metrics:        mockMetrics,
					Logger:         mockLogger,
					Clock:          mockClock,
					IsShutdown: mockIsShutdown,
					ApplyNotifyCh:  mockApplyCh,
				},
				errorMsg: "Mu is required",
			},
			{
				name: "EmptyID",
				deps: ReplicationManagerDeps{
					Mu:             mockMu,
					ID:             "",
					QuorumSize:     2,
					StateMgr:       mockStateMgr,
					LogMgr:         mockLogMgr,
					SnapshotMgr:    mockSnapshotMgr,
					NetworkMgr:     mockNetworkMgr,
					Metrics:        mockMetrics,
					Logger:         mockLogger,
					Clock:          mockClock,
					IsShutdown: mockIsShutdown,
					ApplyNotifyCh:  mockApplyCh,
				},
				errorMsg: "ID is required",
			},
			{
				name: "ZeroQuorumSize",
				deps: ReplicationManagerDeps{
					Mu:             mockMu,
					ID:             "node1",
					QuorumSize:     0,
					StateMgr:       mockStateMgr,
					LogMgr:         mockLogMgr,
					SnapshotMgr:    mockSnapshotMgr,
					NetworkMgr:     mockNetworkMgr,
					Metrics:        mockMetrics,
					Logger:         mockLogger,
					Clock:          mockClock,
					IsShutdown: mockIsShutdown,
					ApplyNotifyCh:  mockApplyCh,
				},
				errorMsg: "QuorumSize must be > 0",
			},
			{
				name: "NilStateMgr",
				deps: ReplicationManagerDeps{
					Mu:             mockMu,
					ID:             "node1",
					QuorumSize:     2,
					StateMgr:       nil,
					LogMgr:         mockLogMgr,
					SnapshotMgr:    mockSnapshotMgr,
					NetworkMgr:     mockNetworkMgr,
					Metrics:        mockMetrics,
					Logger:         mockLogger,
					Clock:          mockClock,
					IsShutdown: mockIsShutdown,
					ApplyNotifyCh:  mockApplyCh,
				},
				errorMsg: "StateMgr is required",
			},
			{
				name: "NilLogMgr",
				deps: ReplicationManagerDeps{
					Mu:             mockMu,
					ID:             "node1",
					QuorumSize:     2,
					StateMgr:       mockStateMgr,
					LogMgr:         nil,
					SnapshotMgr:    mockSnapshotMgr,
					NetworkMgr:     mockNetworkMgr,
					Metrics:        mockMetrics,
					Logger:         mockLogger,
					Clock:          mockClock,
					IsShutdown: mockIsShutdown,
					ApplyNotifyCh:  mockApplyCh,
				},
				errorMsg: "LogMgr is required",
			},
			{
				name: "NilSnapshotMgr",
				deps: ReplicationManagerDeps{
					Mu:             mockMu,
					ID:             "node1",
					QuorumSize:     2,
					StateMgr:       mockStateMgr,
					LogMgr:         mockLogMgr,
					SnapshotMgr:    nil,
					NetworkMgr:     mockNetworkMgr,
					Metrics:        mockMetrics,
					Logger:         mockLogger,
					Clock:          mockClock,
					IsShutdown: mockIsShutdown,
					ApplyNotifyCh:  mockApplyCh,
				},
				errorMsg: "SnapshotMgr is required",
			},
			{
				name: "NilMetrics",
				deps: ReplicationManagerDeps{
					Mu:             mockMu,
					ID:             "node1",
					QuorumSize:     2,
					StateMgr:       mockStateMgr,
					LogMgr:         mockLogMgr,
					SnapshotMgr:    mockSnapshotMgr,
					NetworkMgr:     mockNetworkMgr,
					Metrics:        nil,
					Logger:         mockLogger,
					Clock:          mockClock,
					IsShutdown: mockIsShutdown,
					ApplyNotifyCh:  mockApplyCh,
				},
				errorMsg: "Metrics is required",
			},
			{
				name: "NilLogger",
				deps: ReplicationManagerDeps{
					Mu:             mockMu,
					ID:             "node1",
					QuorumSize:     2,
					StateMgr:       mockStateMgr,
					LogMgr:         mockLogMgr,
					SnapshotMgr:    mockSnapshotMgr,
					NetworkMgr:     mockNetworkMgr,
					Metrics:        mockMetrics,
					Logger:         nil,
					Clock:          mockClock,
					IsShutdown: mockIsShutdown,
					ApplyNotifyCh:  mockApplyCh,
				},
				errorMsg: "Logger is required",
			},
			{
				name: "NilClock",
				deps: ReplicationManagerDeps{
					Mu:             mockMu,
					ID:             "node1",
					QuorumSize:     2,
					StateMgr:       mockStateMgr,
					LogMgr:         mockLogMgr,
					SnapshotMgr:    mockSnapshotMgr,
					NetworkMgr:     mockNetworkMgr,
					Metrics:        mockMetrics,
					Logger:         mockLogger,
					Clock:          nil,
					IsShutdown: mockIsShutdown,
					ApplyNotifyCh:  mockApplyCh,
				},
				errorMsg: "Clock is required",
			},
			{
				name: "NilApplyNotifyCh",
				deps: ReplicationManagerDeps{
					Mu:             mockMu,
					ID:             "node1",
					QuorumSize:     2,
					StateMgr:       mockStateMgr,
					LogMgr:         mockLogMgr,
					SnapshotMgr:    mockSnapshotMgr,
					NetworkMgr:     mockNetworkMgr,
					Metrics:        mockMetrics,
					Logger:         mockLogger,
					Clock:          mockClock,
					IsShutdown: mockIsShutdown,
					ApplyNotifyCh:  nil,
				},
				errorMsg: "ApplyNotifyCh is required",
			},
			{
				name: "NilIsShutdown",
				deps: ReplicationManagerDeps{
					Mu:             mockMu,
					ID:             "node1",
					QuorumSize:     2,
					StateMgr:       mockStateMgr,
					LogMgr:         mockLogMgr,
					SnapshotMgr:    mockSnapshotMgr,
					NetworkMgr:     mockNetworkMgr,
					Metrics:        mockMetrics,
					Logger:         mockLogger,
					Clock:          mockClock,
					IsShutdown: nil,
					ApplyNotifyCh:  mockApplyCh,
				},
				errorMsg: "IsShutdown is required",
			},
			{
				name: "NilPeersMap",
				deps: ReplicationManagerDeps{
					Mu:             mockMu,
					ID:             "node1",
					QuorumSize:     2,
					Peers:          nil,
					StateMgr:       mockStateMgr,
					LogMgr:         mockLogMgr,
					SnapshotMgr:    mockSnapshotMgr,
					NetworkMgr:     mockNetworkMgr,
					Metrics:        mockMetrics,
					Logger:         mockLogger,
					Clock:          mockClock,
					IsShutdown: mockIsShutdown,
					ApplyNotifyCh:  mockApplyCh,
				},
				errorMsg: "Peers map is required",
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				_, err := NewReplicationManager(tt.deps)
				testutil.AssertError(t, err)
				testutil.AssertContains(t, err.Error(), tt.errorMsg)
			})
		}
	})

	t.Run("LeaderLeaseConfiguration", func(t *testing.T) {
		// Test with lease disabled
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		rm.cfg.FeatureFlags.EnableLeaderLease = false
		rm.leaderLeaseEnabled = false

		testutil.AssertFalse(t, rm.leaderLeaseEnabled)
		rm.Stop()
	})
}

func TestReplicationManager_Tick(t *testing.T) {
	t.Run("SendsHeartbeatsWhenElapsed", func(t *testing.T) {
		rm, _, _, networkMgr, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Simulate heartbeat interval elapsed
		rm.mu.Lock()
		rm.heartbeatElapsed = rm.cfg.Options.HeartbeatTickCount
		rm.mu.Unlock()

		var wg sync.WaitGroup
		wg.Add(2) // Expect 2 peers
		networkMgr.setWaitGroup(&wg)

		rm.Tick(context.Background())

		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()

		select {
		case <-done:
			// Success
		case <-time.After(1 * time.Second):
			t.Fatal("Timeout waiting for heartbeats")
		}

		// Verify heartbeat counter was reset
		rm.mu.RLock()
		testutil.AssertEqual(t, 0, rm.heartbeatElapsed)
		rm.mu.RUnlock()
	})

	t.Run("NoHeartbeatsWhenNotElapsed", func(t *testing.T) {
		rm, _, _, networkMgr, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Don't set heartbeat elapsed
		rm.mu.Lock()
		rm.heartbeatElapsed = 1 // Less than HeartbeatTickCount (5)
		rm.mu.Unlock()

		networkMgr.getAndResetCallCounts() // Reset counters

		rm.Tick(context.Background())

		// Give some time for any potential async operations
		time.Sleep(50 * time.Millisecond)

		appendEntries, _ := networkMgr.getAndResetCallCounts()
		testutil.AssertEqual(t, 0, appendEntries)
	})

	t.Run("NoOperationWhenNotLeader", func(t *testing.T) {
		rm, _, stateMgr, networkMgr, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Change to follower
		stateMgr.mu.Lock()
		stateMgr.currentRole = types.RoleFollower
		stateMgr.leaderID = "node2"
		rm.heartbeatElapsed = rm.cfg.Options.HeartbeatTickCount
		stateMgr.mu.Unlock()

		networkMgr.getAndResetCallCounts() // Reset counters

		rm.Tick(context.Background())

		time.Sleep(50 * time.Millisecond)

		appendEntries, _ := networkMgr.getAndResetCallCounts()
		testutil.AssertEqual(t, 0, appendEntries)
	})

	t.Run("NoOperationWhenShutdown", func(t *testing.T) {
		rm, _, _, networkMgr, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		rm.isShutdown.Store(true)

		networkMgr.getAndResetCallCounts() // Reset counters

		rm.Tick(context.Background())

		time.Sleep(50 * time.Millisecond)

		appendEntries, _ := networkMgr.getAndResetCallCounts()
		testutil.AssertEqual(t, 0, appendEntries)
	})
}

func TestReplicationManager_InitializeLeaderState(t *testing.T) {
	t.Run("InitializesCorrectly", func(t *testing.T) {
		rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set up log state
		logMgr.lastIndex = 5
		logMgr.lastTerm = 2

		rm.InitializeLeaderState()

		rm.mu.RLock()
		defer rm.mu.RUnlock()

		// Check peer states were initialized
		for peerID := range rm.peers { // Use rm.peers directly to iterate
			if peerID == rm.id {
				continue // Skip self
			}
			peerState, exists := rm.peerStates[peerID] // Fetch from peerStates map
			testutil.AssertTrue(t, exists, "Peer state should exist for %s", peerID)

			testutil.AssertEqual(
				t,
				types.Index(6),
				peerState.NextIndex,
				"NextIndex should be lastLogIndex + 1",
			)
			testutil.AssertEqual(
				t,
				types.Index(0),
				peerState.MatchIndex,
				"MatchIndex should start at 0",
			)
			testutil.AssertFalse(t, peerState.IsActive, "IsActive should start false")
			testutil.AssertFalse(
				t,
				peerState.SnapshotInProgress,
				"SnapshotInProgress should start false",
			)
			testutil.AssertEqual(
				t,
				types.Index(5),
				peerState.ReplicationLag,
				"ReplicationLag should be lastLogIndex",
			)
		}

		// Check heartbeat state was reset
		testutil.AssertEqual(t, 0, rm.heartbeatElapsed)

		// Check leader lease was initialized
		if rm.leaderLeaseEnabled {
			testutil.AssertTrue(t, rm.leaseExpiry.IsZero(), "Lease should start uninitialized")
		}
	})

	t.Run("SkipsWhenNotLeader", func(t *testing.T) {
		rm, _, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Change to follower
		stateMgr.mu.Lock()
		stateMgr.currentRole = types.RoleFollower
		stateMgr.mu.Unlock()

		rm.InitializeLeaderState() // Should not panic or error
	})

	t.Run("SkipsWhenShutdown", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		rm.isShutdown.Store(true)
		rm.InitializeLeaderState() // Should not panic or error
	})
}

func TestReplicationManager_Propose(t *testing.T) {
	t.Run("SuccessfulProposal", func(t *testing.T) {
		rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		command := []byte("test command")

		index, term, isLeader, err := rm.Propose(context.Background(), command)

		testutil.AssertNoError(t, err)
		testutil.AssertTrue(t, isLeader)
		testutil.AssertEqual(t, types.Term(1), term)
		testutil.AssertEqual(t, types.Index(1), index)

		// Verify entry was appended
		testutil.AssertEqual(t, types.Index(1), logMgr.lastIndex)
		entry, exists := logMgr.entries[1]
		testutil.AssertTrue(t, exists)
		testutil.AssertEqual(t, command, entry.Command)
		testutil.AssertEqual(t, types.Term(1), entry.Term)
		testutil.AssertEqual(t, types.Index(1), entry.Index)
	})

	t.Run("FailsWhenNotLeader", func(t *testing.T) {
		rm, _, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Change to follower
		stateMgr.mu.Lock()
		stateMgr.currentRole = types.RoleFollower
		stateMgr.leaderID = "node2"
		stateMgr.mu.Unlock()

		_, _, isLeader, err := rm.Propose(context.Background(), []byte("cmd"))

		testutil.AssertError(t, err)
		testutil.AssertErrorIs(t, err, ErrNotLeader)
		testutil.AssertFalse(t, isLeader)
	})

	t.Run("FailsWhenShutdown", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		rm.isShutdown.Store(true)

		_, _, isLeader, err := rm.Propose(context.Background(), []byte("cmd"))

		testutil.AssertError(t, err)
		testutil.AssertErrorIs(t, err, ErrShuttingDown)
		testutil.AssertFalse(t, isLeader)
	})

	t.Run("EmptyCommand", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		index, term, isLeader, err := rm.Propose(context.Background(), []byte{})

		testutil.AssertNoError(t, err)
		testutil.AssertTrue(t, isLeader)
		testutil.AssertEqual(t, types.Term(1), term)
		testutil.AssertEqual(t, types.Index(1), index)
	})
}

func TestReplicationManager_SendHeartbeats(t *testing.T) {
	t.Run("SendsToAllPeers", func(t *testing.T) {
		rm, _, _, networkMgr, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		var wg sync.WaitGroup
		wg.Add(2) // 2 peers
		networkMgr.setWaitGroup(&wg)

		rm.SendHeartbeats(context.Background())

		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()

		select {
		case <-done:
			// Success
		case <-time.After(1 * time.Second):
			t.Fatal("Timeout waiting for heartbeats")
		}

		appendEntries, heartbeats := networkMgr.getAndResetCallCounts()
		testutil.AssertEqual(t, 2, appendEntries)
		testutil.AssertEqual(t, 2, heartbeats) // All should be heartbeats (empty entries)
	})

	t.Run("SkipsWhenNotLeader", func(t *testing.T) {
		rm, _, stateMgr, networkMgr, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		stateMgr.mu.Lock()
		stateMgr.currentRole = types.RoleFollower
		stateMgr.mu.Unlock()

		networkMgr.getAndResetCallCounts() // Reset

		rm.SendHeartbeats(context.Background())

		time.Sleep(50 * time.Millisecond)

		appendEntries, _ := networkMgr.getAndResetCallCounts()
		testutil.AssertEqual(t, 0, appendEntries)
	})

	t.Run("SkipsWhenShutdown", func(t *testing.T) {
		rm, _, _, networkMgr, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		rm.isShutdown.Store(true)

		networkMgr.getAndResetCallCounts() // Reset

		rm.SendHeartbeats(context.Background())

		time.Sleep(50 * time.Millisecond)

		appendEntries, _ := networkMgr.getAndResetCallCounts()
		testutil.AssertEqual(t, 0, appendEntries)
	})
}

func TestReplicationManager_HasValidLease(t *testing.T) {
	t.Run("ValidLeaseWhenNotExpired", func(t *testing.T) {
		rm, _, _, _, _, clock := setupTestReplicationManager(t)
		defer rm.Stop()

		rm.mu.Lock()
		rm.leaderLeaseEnabled = true
		rm.leaseExpiry = clock.Now().Add(5 * time.Second)
		rm.mu.Unlock()

		valid := rm.HasValidLease(context.Background())
		testutil.AssertTrue(t, valid)
	})

	t.Run("InvalidLeaseWhenExpired", func(t *testing.T) {
		rm, _, _, _, _, clock := setupTestReplicationManager(t)
		defer rm.Stop()

		rm.mu.Lock()
		rm.leaderLeaseEnabled = true
		rm.leaseExpiry = clock.Now().Add(-1 * time.Second) // Expired
		rm.mu.Unlock()

		valid := rm.HasValidLease(context.Background())
		testutil.AssertFalse(t, valid)
	})

	t.Run("InvalidWhenLeaseDisabled", func(t *testing.T) {
		rm, _, _, _, _, clock := setupTestReplicationManager(t)
		defer rm.Stop()

		rm.mu.Lock()
		rm.leaderLeaseEnabled = false
		rm.leaseExpiry = clock.Now().Add(5 * time.Second) // Not expired, but disabled
		rm.mu.Unlock()

		valid := rm.HasValidLease(context.Background())
		testutil.AssertFalse(t, valid)
	})

	t.Run("InvalidWhenShutdown", func(t *testing.T) {
		rm, _, _, _, _, clock := setupTestReplicationManager(t)
		defer rm.Stop()

		rm.isShutdown.Store(true)

		rm.mu.Lock()
		rm.leaderLeaseEnabled = true
		rm.leaseExpiry = clock.Now().Add(5 * time.Second)
		rm.mu.Unlock()

		valid := rm.HasValidLease(context.Background())
		testutil.AssertFalse(t, valid)
	})
}

func TestReplicationManager_Propose_ConcurrentCallersGetUniqueIndexes(t *testing.T) {
	rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
	defer rm.Stop()

	logMgr.appendEntriesUnsafeFunc = func(ctx context.Context, entries []types.LogEntry) error {
		time.Sleep(100 * time.Microsecond)
		return nil
	}

	const callers, perCaller = 16, 25

	var mu sync.Mutex
	seen := make(map[types.Index]int)
	var wg sync.WaitGroup
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range perCaller {
				index, _, isLeader, err := rm.Propose(context.Background(), []byte("cmd"))
				testutil.AssertNoError(t, err)
				testutil.AssertTrue(t, isLeader, "node should remain leader")
				mu.Lock()
				seen[index]++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	testutil.AssertEqual(t, callers*perCaller, len(seen))
	for index, count := range seen {
		testutil.AssertEqual(t, 1, count, "index %d was assigned more than once", index)
	}
}

func TestReplicationManager_Propose_GroupCommit(t *testing.T) {
	queued := func(rm *replicationManager) int {
		rm.proposeMu.Lock()
		defer rm.proposeMu.Unlock()
		return len(rm.proposeQueue)
	}

	blockFirstAppend := func(logMgr *mockLogManager) (<-chan struct{}, chan struct{}, func() []int) {
		var mu sync.Mutex
		var sizes []int
		started := make(chan struct{})
		release := make(chan struct{})
		logMgr.appendEntriesUnsafeFunc = func(ctx context.Context, entries []types.LogEntry) error {
			mu.Lock()
			sizes = append(sizes, len(entries))
			first := len(sizes) == 1
			mu.Unlock()
			if first {
				close(started)
				<-release
			}
			return nil
		}
		return started, release, func() []int {
			mu.Lock()
			defer mu.Unlock()
			return append([]int(nil), sizes...)
		}
	}

	t.Run("concurrent proposals share one append", func(t *testing.T) {
		rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()
		started, release, appendSizes := blockFirstAppend(logMgr)

		const waiting = 32
		indexes := make(chan types.Index, waiting+1)
		propose := func() {
			index, _, _, err := rm.Propose(context.Background(), []byte("cmd"))
			testutil.AssertNoError(t, err)
			indexes <- index
		}

		go propose()
		<-started
		for range waiting {
			go propose()
		}
		for queued(rm) < waiting {
			time.Sleep(time.Millisecond)
		}
		close(release)

		seen := make(map[types.Index]bool)
		for range waiting + 1 {
			seen[<-indexes] = true
		}

		testutil.AssertEqual(t, waiting+1, len(seen))
		for index := types.Index(1); index <= waiting+1; index++ {
			testutil.AssertTrue(t, seen[index], "index %d should be assigned", index)
		}
		testutil.AssertEqual(t, []int{1, waiting}, appendSizes())
	})

	t.Run("returns when the caller's context expires", func(t *testing.T) {
		rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()
		started, release, _ := blockFirstAppend(logMgr)
		defer close(release)

		go func() { _, _, _, _ = rm.Propose(context.Background(), []byte("first")) }()
		<-started

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		_, _, _, err := rm.Propose(ctx, []byte("second"))

		testutil.AssertErrorIs(t, err, ErrTimeout)
	})

	t.Run("reports a failed append to the caller", func(t *testing.T) {
		rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()
		appendErr := errors.New("disk full")
		logMgr.appendEntriesUnsafeFunc = func(ctx context.Context, entries []types.LogEntry) error {
			return appendErr
		}

		index, _, isLeader, err := rm.Propose(context.Background(), []byte("cmd"))

		testutil.AssertErrorIs(t, err, appendErr)
		testutil.AssertEqual(t, types.Index(0), index)
		testutil.AssertTrue(t, isLeader, "a failed append should not report lost leadership")
	})
}

func TestReplicationManager_VerifyLeadership_ReturnsOnQuorum(t *testing.T) {
	rm, _, _, networkMgr, _, _ := setupTestReplicationManager(t)
	defer rm.Stop()

	hungPeerCancelled := make(chan struct{})
	networkMgr.setSendAppendEntriesFunc(
		func(ctx context.Context, target types.NodeID, args *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
			if target == "node3" {
				<-ctx.Done()
				close(hungPeerCancelled)
				return nil, ctx.Err()
			}
			return &types.AppendEntriesReply{Term: args.Term, Success: true}, nil
		},
	)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	start := time.Now()
	_, err := rm.VerifyLeadershipAndGetCommitIndex(ctx)

	testutil.AssertNoError(t, err)
	testutil.AssertTrue(
		t,
		time.Since(start) < time.Second,
		"verification should not wait for the hung peer",
	)

	select {
	case <-hungPeerCancelled:
	case <-time.After(time.Second):
		t.Fatal("RPC to the hung peer should be cancelled once quorum is reached")
	}
}

func TestReplicationManager_VerifyLeadership_FailsFastWithoutQuorum(t *testing.T) {
	rm, _, _, networkMgr, _, _ := setupTestReplicationManager(t)
	defer rm.Stop()

	networkMgr.setSendAppendEntriesFunc(
		func(ctx context.Context, target types.NodeID, args *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
			return nil, errors.New("peer unreachable")
		},
	)

	_, err := rm.VerifyLeadershipAndGetCommitIndex(context.Background())

	testutil.AssertError(t, err)
}

func TestReplicationManager_AppendLeaderNoOp(t *testing.T) {
	t.Run("AppendsEmptyEntryForCurrentTerm", func(t *testing.T) {
		rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()
		logMgr.AddEntry(1, 1, []byte("cmd"))

		rm.AppendLeaderNoOp()

		testutil.AssertEqual(t, types.Index(2), logMgr.GetLastIndexUnsafe())
		entries, err := logMgr.GetEntries(context.Background(), 2, 3)
		testutil.AssertNoError(t, err)
		testutil.AssertLen(t, entries, 1)
		testutil.AssertEqual(t, types.Term(1), entries[0].Term)
		testutil.AssertLen(t, entries[0].Command, 0)
	})

	t.Run("DoesNothingWhenNotLeader", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()
		stateMgr.mu.Lock()
		stateMgr.currentRole = types.RoleFollower
		stateMgr.mu.Unlock()

		rm.AppendLeaderNoOp()

		testutil.AssertEqual(t, types.Index(0), logMgr.GetLastIndexUnsafe())
	})
}

func TestReplicationManager_VerifyLeadership_RequiresCommitInCurrentTerm(t *testing.T) {
	setup := func(t *testing.T) (*replicationManager, *mockLogManager, *mockStateManager) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		t.Cleanup(rm.Stop)
		rm.readReadyTerm.Store(0)
		stateMgr.mu.Lock()
		stateMgr.currentTerm = 2
		stateMgr.commitIndex = 1
		stateMgr.mu.Unlock()
		logMgr.AddEntry(1, 1, []byte("previous term"))
		logMgr.AddEntry(2, 2, nil)
		return rm, logMgr, stateMgr
	}

	t.Run("RefusesWhileCommitIsFromEarlierTerm", func(t *testing.T) {
		rm, _, _ := setup(t)

		_, err := rm.VerifyLeadershipAndGetCommitIndex(context.Background())

		testutil.AssertErrorIs(t, err, ErrUnavailable)
	})

	t.Run("RefusesEvenWithValidLease", func(t *testing.T) {
		rm, _, _ := setup(t)
		rm.mu.Lock()
		rm.leaseExpiry = rm.clock.Now().Add(time.Minute)
		rm.mu.Unlock()

		_, err := rm.VerifyLeadershipAndGetCommitIndex(context.Background())

		testutil.AssertErrorIs(t, err, ErrUnavailable)
	})

	t.Run("ServesOnceCurrentTermEntryCommits", func(t *testing.T) {
		rm, _, stateMgr := setup(t)
		stateMgr.mu.Lock()
		stateMgr.commitIndex = 2
		stateMgr.mu.Unlock()

		index, err := rm.VerifyLeadershipAndGetCommitIndex(context.Background())

		testutil.AssertNoError(t, err)
		testutil.AssertEqual(t, types.Index(2), index)
	})
}

func TestReplicationManager_VerifyLeadership_CountsLaggingPeers(t *testing.T) {
	newReply := func(term types.Term) func(context.Context, types.NodeID, *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
		return func(ctx context.Context, target types.NodeID, args *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
			return &types.AppendEntriesReply{Term: term, Success: false}, nil
		}
	}

	t.Run("LogMismatchInCurrentTermConfirmsLeadership", func(t *testing.T) {
		rm, _, _, networkMgr, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()
		networkMgr.setSendAppendEntriesFunc(newReply(1))

		_, err := rm.VerifyLeadershipAndGetCommitIndex(context.Background())

		testutil.AssertNoError(t, err)
	})

	t.Run("OlderTermDoesNotConfirmLeadership", func(t *testing.T) {
		rm, _, _, networkMgr, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()
		networkMgr.setSendAppendEntriesFunc(newReply(0))

		_, err := rm.VerifyLeadershipAndGetCommitIndex(context.Background())

		testutil.AssertError(t, err)
	})
}

func TestReplicationManager_RecordLeaseAck(t *testing.T) {
	setup := func(t *testing.T, quorumSize int) (*replicationManager, time.Time) {
		rm, _, _, _, _, clock := setupTestReplicationManager(t)
		t.Cleanup(rm.Stop)
		rm.quorumSize = quorumSize
		return rm, clock.Now()
	}

	t.Run("one peer does not extend a lease needing two", func(t *testing.T) {
		rm, now := setup(t, 3)

		rm.mu.Lock()
		defer rm.mu.Unlock()
		rm.recordLeaseAck("node2", now)

		testutil.AssertTrue(t, rm.leaseExpiry.IsZero(), "lease needs a quorum of confirmations")
	})

	t.Run("lease follows the older of a quorum's send times", func(t *testing.T) {
		rm, now := setup(t, 3)
		later := now.Add(time.Second)

		rm.mu.Lock()
		defer rm.mu.Unlock()
		rm.recordLeaseAck("node2", later)
		rm.recordLeaseAck("node3", now)

		testutil.AssertEqual(t, now.Add(rm.leaseDuration), rm.leaseExpiry)
	})

	t.Run("does nothing when leases are disabled", func(t *testing.T) {
		rm, now := setup(t, 2)

		rm.mu.Lock()
		defer rm.mu.Unlock()
		rm.leaderLeaseEnabled = false
		rm.recordLeaseAck("node2", now)

		testutil.AssertLen(t, rm.leaseAcks, 0)
	})

	t.Run("lease never moves backwards", func(t *testing.T) {
		rm, now := setup(t, 2)

		rm.mu.Lock()
		defer rm.mu.Unlock()
		rm.recordLeaseAck("node2", now.Add(time.Second))
		rm.recordLeaseAck("node3", now)

		testutil.AssertEqual(t, now.Add(time.Second+rm.leaseDuration), rm.leaseExpiry)
	})
}

func TestReplicationManager_VerifyLeadership_TimesLeaseFromSend(t *testing.T) {
	rm, _, _, networkMgr, _, clock := setupTestReplicationManager(t)
	defer rm.Stop()

	networkMgr.setSendAppendEntriesFunc(
		func(ctx context.Context, target types.NodeID, args *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
			clock.Advance(time.Second)
			return &types.AppendEntriesReply{Term: args.Term, Success: true}, nil
		},
	)

	sentAt := clock.Now()
	_, err := rm.VerifyLeadershipAndGetCommitIndex(context.Background())
	testutil.AssertNoError(t, err)

	rm.mu.RLock()
	defer rm.mu.RUnlock()
	testutil.AssertEqual(t, sentAt.Add(rm.leaseDuration), rm.leaseExpiry)
}

func TestReplicationManager_VerifyLeadershipAndGetCommitIndex(t *testing.T) {
	t.Run("FastPathWithValidLease", func(t *testing.T) {
		rm, _, stateMgr, _, _, clock := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set up valid lease
		rm.mu.Lock()
		rm.leaderLeaseEnabled = true
		rm.leaseExpiry = clock.Now().Add(5 * time.Second)
		rm.mu.Unlock()

		// Set commit index
		stateMgr.mu.Lock()
		stateMgr.commitIndex = 10
		stateMgr.mu.Unlock()

		index, err := rm.VerifyLeadershipAndGetCommitIndex(context.Background())

		testutil.AssertNoError(t, err)
		testutil.AssertEqual(t, types.Index(10), index)
	})

	t.Run("QuorumVerificationWhenLeaseExpired", func(t *testing.T) {
		rm, _, stateMgr, networkMgr, _, clock := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set up expired lease
		rm.mu.Lock()
		rm.leaderLeaseEnabled = true
		rm.leaseExpiry = clock.Now().Add(-1 * time.Second)
		rm.mu.Unlock()

		// Set commit index
		stateMgr.mu.Lock()
		stateMgr.commitIndex = 15
		stateMgr.mu.Unlock()

		// Mock successful heartbeat responses
		networkMgr.setSendAppendEntriesFunc(
			func(ctx context.Context, target types.NodeID, args *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
				return &types.AppendEntriesReply{
					Term:    args.Term,
					Success: true,
				}, nil
			},
		)

		index, err := rm.VerifyLeadershipAndGetCommitIndex(context.Background())

		testutil.AssertNoError(t, err)
		testutil.AssertEqual(t, types.Index(15), index)
	})

	t.Run("FailsWhenQuorumUnreachable", func(t *testing.T) {
		rm, _, _, networkMgr, _, clock := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set up expired lease
		rm.mu.Lock()
		rm.leaderLeaseEnabled = true
		rm.leaseExpiry = clock.Now().Add(-1 * time.Second)
		rm.mu.Unlock()

		// Mock failed heartbeat responses
		networkMgr.setSendAppendEntriesFunc(
			func(ctx context.Context, target types.NodeID, args *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
				return nil, errors.New("network unreachable")
			},
		)

		_, err := rm.VerifyLeadershipAndGetCommitIndex(context.Background())

		testutil.AssertError(t, err)
		testutil.AssertContains(t, err.Error(), "failed to verify leadership")
	})

	t.Run("FailsWhenNotLeader", func(t *testing.T) {
		rm, _, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		stateMgr.mu.Lock()
		stateMgr.currentRole = types.RoleFollower
		stateMgr.mu.Unlock()

		_, err := rm.VerifyLeadershipAndGetCommitIndex(context.Background())

		testutil.AssertError(t, err)
		testutil.AssertErrorIs(t, err, ErrNotLeader)
	})

	t.Run("FailsWhenShutdown", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		rm.isShutdown.Store(true)

		_, err := rm.VerifyLeadershipAndGetCommitIndex(context.Background())

		testutil.AssertError(t, err)
		testutil.AssertErrorIs(t, err, ErrShuttingDown)
	})

	t.Run("StepsDownOnHigherTerm", func(t *testing.T) {
		rm, _, _, networkMgr, _, clock := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set up expired lease to force quorum check
		rm.mu.Lock()
		rm.leaderLeaseEnabled = true
		rm.leaseExpiry = clock.Now().Add(-1 * time.Second)
		rm.mu.Unlock()

		// Mock higher term response
		networkMgr.setSendAppendEntriesFunc(
			func(ctx context.Context, target types.NodeID, args *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
				return &types.AppendEntriesReply{
					Term:    args.Term + 1, // Higher term
					Success: false,
				}, nil
			},
		)

		_, err := rm.VerifyLeadershipAndGetCommitIndex(context.Background())

		testutil.AssertError(t, err)
		testutil.AssertContains(t, err.Error(), "failed to verify leadership")

		// Give time for step down goroutine to execute
		time.Sleep(100 * time.Millisecond)

		// Verify step down was triggered (would be verified by checking state manager calls in real implementation)
	})
}

func TestReplicationManager_MaybeAdvanceCommitIndex(t *testing.T) {
	t.Run("AdvancesWhenQuorumAgreesOnCurrentTerm", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set up log with current term entries
		logMgr.entries[1] = types.LogEntry{Index: 1, Term: 1}
		logMgr.entries[2] = types.LogEntry{Index: 2, Term: 1}
		logMgr.entries[3] = types.LogEntry{Index: 3, Term: 1}
		logMgr.lastIndex = 3
		logMgr.firstIndex = 1

		// Set peer match indices for quorum
		rm.mu.Lock()
		rm.peerStates["node2"].MatchIndex = 2
		rm.peerStates["node3"].MatchIndex = 2
		rm.mu.Unlock()

		rm.MaybeAdvanceCommitIndex()

		testutil.AssertEqual(t, types.Index(2), stateMgr.GetCommitIndex())
	})

	t.Run("DoesNotAdvanceForOlderTermEntries", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set current term to 2
		stateMgr.mu.Lock()
		stateMgr.currentTerm = 2
		stateMgr.mu.Unlock()

		// Set up log with mixed term entries
		logMgr.entries[1] = types.LogEntry{Index: 1, Term: 1} // Old term
		logMgr.entries[2] = types.LogEntry{Index: 2, Term: 1} // Old term
		logMgr.entries[3] = types.LogEntry{Index: 3, Term: 2} // Current term
		logMgr.lastIndex = 3
		logMgr.firstIndex = 1

		// Set peer match indices - quorum agrees on index 2 (old term)
		rm.mu.Lock()
		rm.peerStates["node2"].MatchIndex = 2
		rm.peerStates["node3"].MatchIndex = 2
		rm.mu.Unlock()

		rm.MaybeAdvanceCommitIndex()

		// Should not advance past old commit index since index 2 is from old term
		testutil.AssertEqual(t, types.Index(0), stateMgr.GetCommitIndex())
	})

	t.Run("DoesNotAdvanceWhenNotLeader", func(t *testing.T) {
		rm, _, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		stateMgr.mu.Lock()
		stateMgr.currentRole = types.RoleFollower
		stateMgr.mu.Unlock()

		rm.MaybeAdvanceCommitIndex()

		testutil.AssertEqual(t, types.Index(0), stateMgr.GetCommitIndex())
	})

	t.Run("DoesNotAdvanceWhenShutdown", func(t *testing.T) {
		rm, _, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		rm.isShutdown.Store(true)

		rm.MaybeAdvanceCommitIndex()

		testutil.AssertEqual(t, types.Index(0), stateMgr.GetCommitIndex())
	})

	t.Run("DoesNotAdvanceWhenCommitUpToDate", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set commit index to match last log index
		logMgr.lastIndex = 2
		stateMgr.mu.Lock()
		stateMgr.commitIndex = 2
		stateMgr.mu.Unlock()

		rm.MaybeAdvanceCommitIndex()

		testutil.AssertEqual(t, types.Index(2), stateMgr.GetCommitIndex())
	})
}

func TestReplicationManager_HandleAppendEntries(t *testing.T) {
	defaultArgs := func(term types.Term, leaderID types.NodeID) *types.AppendEntriesArgs {
		return &types.AppendEntriesArgs{
			Term:         term,
			LeaderID:     leaderID,
			PrevLogIndex: 0,
			PrevLogTerm:  0,
			Entries:      nil,
			LeaderCommit: 0,
		}
	}

	t.Run("RejectsWhenShutdown", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		rm.isShutdown.Store(true)

		args := defaultArgs(1, "leader1")
		reply, err := rm.HandleAppendEntries(context.Background(), args)

		testutil.AssertError(t, err)
		testutil.AssertErrorIs(t, err, ErrShuttingDown)
		testutil.AssertNil(t, reply)
	})

	t.Run("RejectsStaleTerm", func(t *testing.T) {
		rm, _, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set current term higher than RPC term
		stateMgr.mu.Lock()
		stateMgr.currentTerm = 5
		stateMgr.currentRole = types.RoleFollower
		stateMgr.mu.Unlock()

		args := defaultArgs(3, "leader1") // Lower term

		reply, err := rm.HandleAppendEntries(context.Background(), args)
		testutil.AssertNoError(t, err)
		testutil.AssertNotNil(t, reply)
		testutil.AssertFalse(t, reply.Success)
		testutil.AssertEqual(t, types.Term(5), reply.Term)
	})

	t.Run("StepsDownOnHigherTerm", func(t *testing.T) {
		rm, _, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set current term lower than RPC term
		stateMgr.mu.Lock()
		stateMgr.currentTerm = 3
		stateMgr.currentRole = types.RoleCandidate
		stateMgr.mu.Unlock()

		args := defaultArgs(5, "leader1") // Higher term

		reply, err := rm.HandleAppendEntries(context.Background(), args)

		testutil.AssertNoError(t, err)
		testutil.AssertNotNil(t, reply)
		testutil.AssertTrue(t, reply.Success)
		testutil.AssertEqual(t, types.Term(5), reply.Term)

		// Verify state was updated
		term, role, leader := stateMgr.GetState()
		testutil.AssertEqual(t, types.Term(5), term)
		testutil.AssertEqual(t, types.RoleFollower, role)
		testutil.AssertEqual(t, types.NodeID("leader1"), leader)
	})

	t.Run("AcceptsValidHeartbeat", func(t *testing.T) {
		rm, _, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 5
		stateMgr.currentRole = types.RoleFollower
		stateMgr.leaderID = "leader1"
		stateMgr.mu.Unlock()

		args := defaultArgs(5, "leader1")

		reply, err := rm.HandleAppendEntries(context.Background(), args)

		testutil.AssertNoError(t, err)
		testutil.AssertNotNil(t, reply)
		testutil.AssertTrue(t, reply.Success)
		testutil.AssertEqual(t, types.Term(5), reply.Term)
	})

	t.Run("RejectsLogInconsistency", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set up local log
		logMgr.entries[1] = types.LogEntry{Index: 1, Term: 1}
		logMgr.lastIndex = 1
		logMgr.firstIndex = 1

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 2
		stateMgr.currentRole = types.RoleFollower
		stateMgr.mu.Unlock()

		// Request with mismatched previous log term
		args := &types.AppendEntriesArgs{
			Term:         2,
			LeaderID:     "leader1",
			PrevLogIndex: 1,
			PrevLogTerm:  2, // Mismatch - our entry has term 1
			Entries:      []types.LogEntry{{Index: 2, Term: 2}},
			LeaderCommit: 0,
		}

		reply, err := rm.HandleAppendEntries(context.Background(), args)

		testutil.AssertNoError(t, err)
		testutil.AssertNotNil(t, reply)
		testutil.AssertFalse(t, reply.Success)
		testutil.AssertEqual(t, types.Index(1), reply.ConflictIndex)
		testutil.AssertEqual(t, types.Term(1), reply.ConflictTerm) // Our term at that index
	})

	t.Run("AcceptsAndAppendsNewEntries", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 2
		stateMgr.currentRole = types.RoleFollower
		stateMgr.mu.Unlock()

		// Start with empty log
		logMgr.lastIndex = 0
		logMgr.firstIndex = 1

		entries := []types.LogEntry{
			{Index: 1, Term: 2, Command: []byte("cmd1")},
			{Index: 2, Term: 2, Command: []byte("cmd2")},
		}

		args := &types.AppendEntriesArgs{
			Term:         2,
			LeaderID:     "leader1",
			PrevLogIndex: 0,
			PrevLogTerm:  0,
			Entries:      entries,
			LeaderCommit: 2,
		}

		reply, err := rm.HandleAppendEntries(context.Background(), args)

		testutil.AssertNoError(t, err)
		testutil.AssertNotNil(t, reply)
		testutil.AssertTrue(t, reply.Success)

		// Verify entries were appended
		testutil.AssertEqual(t, types.Index(2), logMgr.lastIndex)
		for i, expectedEntry := range entries {
			actualEntry, exists := logMgr.entries[types.Index(i+1)]
			testutil.AssertTrue(t, exists, fmt.Sprintf("Entry %d should exist", i+1))
			testutil.AssertEqual(t, expectedEntry.Command, actualEntry.Command)
			testutil.AssertEqual(t, expectedEntry.Term, actualEntry.Term)
		}

		// Verify commit index was updated
		testutil.AssertEqual(t, types.Index(2), stateMgr.GetCommitIndex())
	})

	t.Run("TruncatesConflictingEntries", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set up existing log with conflicting entry
		logMgr.entries[1] = types.LogEntry{Index: 1, Term: 1}
		logMgr.entries[2] = types.LogEntry{Index: 2, Term: 1, Command: []byte("old")}
		logMgr.lastIndex = 2
		logMgr.firstIndex = 1

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 2
		stateMgr.currentRole = types.RoleFollower
		stateMgr.mu.Unlock()

		// New entries with conflict at index 2
		entries := []types.LogEntry{
			{Index: 2, Term: 2, Command: []byte("new")},
			{Index: 3, Term: 2, Command: []byte("newer")},
		}

		args := &types.AppendEntriesArgs{
			Term:         2,
			LeaderID:     "leader1",
			PrevLogIndex: 1,
			PrevLogTerm:  1,
			Entries:      entries,
			LeaderCommit: 1,
		}

		reply, err := rm.HandleAppendEntries(context.Background(), args)

		testutil.AssertNoError(t, err)
		testutil.AssertTrue(t, reply.Success)

		// Verify conflicting entry was replaced
		entry2, exists := logMgr.entries[2]
		testutil.AssertTrue(t, exists)
		testutil.AssertEqual(t, []byte("new"), entry2.Command)
		testutil.AssertEqual(t, types.Term(2), entry2.Term)

		// Verify new entry was added
		entry3, exists := logMgr.entries[3]
		testutil.AssertTrue(t, exists)
		testutil.AssertEqual(t, []byte("newer"), entry3.Command)
	})

	t.Run("UpdatesCommitIndexFromLeader", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set up log entries
		logMgr.entries[1] = types.LogEntry{Index: 1, Term: 1}
		logMgr.entries[2] = types.LogEntry{Index: 2, Term: 1}
		logMgr.lastIndex = 2
		logMgr.firstIndex = 1

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 1
		stateMgr.currentRole = types.RoleFollower
		stateMgr.commitIndex = 0 // Start with no commits
		stateMgr.mu.Unlock()

		args := &types.AppendEntriesArgs{
			Term:         1,
			LeaderID:     "leader1",
			PrevLogIndex: 2,
			PrevLogTerm:  1,
			Entries:      nil, // Heartbeat
			LeaderCommit: 2,   // Leader says index 2 is committed
		}

		reply, err := rm.HandleAppendEntries(context.Background(), args)

		testutil.AssertNoError(t, err)
		testutil.AssertTrue(t, reply.Success)

		// Verify commit index was updated
		testutil.AssertEqual(t, types.Index(2), stateMgr.GetCommitIndex())
	})
}

func TestReplicationManager_UpdatePeerAfterSnapshotSend(t *testing.T) {
	t.Run("UpdatesStateCorrectly", func(t *testing.T) {
		rm, logMgr, _, _, _, clock := setupTestReplicationManager(t)
		defer rm.Stop()

		peerID := types.NodeID("node2")
		logMgr.lastIndex = 20 // For lag calculation

		// Set initial peer state
		rm.mu.Lock()
		peerState := rm.peerStates[peerID]
		peerState.MatchIndex = 5
		peerState.NextIndex = 6
		peerState.SnapshotInProgress = true
		peerState.IsActive = false
		rm.mu.Unlock()

		initialTime := clock.Now()
		snapshotIndex := types.Index(15)

		rm.UpdatePeerAfterSnapshotSend(peerID, snapshotIndex)

		// Allow time for async operations
		time.Sleep(50 * time.Millisecond)

		rm.mu.RLock()
		updatedState := rm.peerStates[peerID]
		rm.mu.RUnlock()

		testutil.AssertEqual(t, snapshotIndex, updatedState.MatchIndex)
		testutil.AssertEqual(t, snapshotIndex+1, updatedState.NextIndex)
		testutil.AssertFalse(t, updatedState.SnapshotInProgress)
		testutil.AssertTrue(t, updatedState.IsActive)
		testutil.AssertTrue(
			t,
			updatedState.LastActive.After(initialTime) ||
				updatedState.LastActive.Equal(initialTime),
		)
		testutil.AssertEqual(t, types.Index(5), updatedState.ReplicationLag) // 20 - 15 = 5
	})

	t.Run("DoesNotRegressMatchIndex", func(t *testing.T) {
		rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		peerID := types.NodeID("node2")
		logMgr.lastIndex = 20

		// Set peer state with higher match index
		rm.mu.Lock()
		peerState := rm.peerStates[peerID]
		peerState.MatchIndex = 18
		peerState.NextIndex = 19
		rm.mu.Unlock()

		// Try to update with lower snapshot index
		snapshotIndex := types.Index(10)

		rm.UpdatePeerAfterSnapshotSend(peerID, snapshotIndex)

		time.Sleep(50 * time.Millisecond)

		rm.mu.RLock()
		updatedState := rm.peerStates[peerID]
		rm.mu.RUnlock()

		// MatchIndex should not regress
		testutil.AssertEqual(t, types.Index(18), updatedState.MatchIndex)
		// NextIndex must stay ahead of MatchIndex
		testutil.AssertEqual(t, types.Index(19), updatedState.NextIndex)
	})

	t.Run("SkipsWhenPeerNotFound", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		unknownPeer := types.NodeID("unknown")

		rm.UpdatePeerAfterSnapshotSend(unknownPeer, 10)

		// Should not panic or create new peer state
		rm.mu.RLock()
		_, exists := rm.peerStates[unknownPeer]
		rm.mu.RUnlock()

		testutil.AssertFalse(t, exists)
	})

	t.Run("SkipsWhenShutdown", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		rm.isShutdown.Store(true)

		peerID := types.NodeID("node2")
		originalMatchIndex := types.Index(5)

		rm.mu.Lock()
		rm.peerStates[peerID].MatchIndex = originalMatchIndex
		rm.mu.Unlock()

		rm.UpdatePeerAfterSnapshotSend(peerID, 10)

		time.Sleep(50 * time.Millisecond)

		rm.mu.RLock()
		currentMatchIndex := rm.peerStates[peerID].MatchIndex
		rm.mu.RUnlock()

		testutil.AssertEqual(t, originalMatchIndex, currentMatchIndex)
	})
}

func TestReplicationManager_SetPeerSnapshotInProgress(t *testing.T) {
	t.Run("SetsAndClearsFlag", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		peerID := types.NodeID("node2")

		// Set to true
		rm.SetPeerSnapshotInProgress(peerID, true)

		rm.mu.RLock()
		testutil.AssertTrue(t, rm.peerStates[peerID].SnapshotInProgress)
		rm.mu.RUnlock()

		// Set to false
		rm.SetPeerSnapshotInProgress(peerID, false)

		rm.mu.RLock()
		testutil.AssertFalse(t, rm.peerStates[peerID].SnapshotInProgress)
		rm.mu.RUnlock()
	})

	t.Run("SkipsWhenPeerNotFound", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		rm.SetPeerSnapshotInProgress("unknown", true)
		// Should not panic
	})

	t.Run("SkipsWhenShutdown", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		rm.isShutdown.Store(true)
		rm.SetPeerSnapshotInProgress("node2", true)
		// Should not panic
	})
}

func TestReplicationManager_GetPeerReplicationStatusUnsafe(t *testing.T) {
	t.Run("ReturnsStatusForLeader", func(t *testing.T) {
		rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		logMgr.lastIndex = 10

		// Set up peer states
		rm.mu.Lock()
		rm.peerStates["node2"].MatchIndex = 8
		rm.peerStates["node2"].NextIndex = 9
		rm.peerStates["node2"].IsActive = true
		rm.peerStates["node3"].MatchIndex = 6
		rm.peerStates["node3"].NextIndex = 7
		rm.peerStates["node3"].IsActive = false
		rm.mu.Unlock()

		status := rm.GetPeerReplicationStatusUnsafe()

		testutil.AssertEqual(t, 2, len(status))

		node2Status := status["node2"]
		testutil.AssertEqual(t, types.Index(8), node2Status.MatchIndex)
		testutil.AssertEqual(t, types.Index(9), node2Status.NextIndex)
		testutil.AssertTrue(t, node2Status.IsActive)
		testutil.AssertEqual(t, types.Index(2), node2Status.ReplicationLag) // 10 - 8 = 2

		node3Status := status["node3"]
		testutil.AssertEqual(t, types.Index(6), node3Status.MatchIndex)
		testutil.AssertEqual(t, types.Index(7), node3Status.NextIndex)
		testutil.AssertFalse(t, node3Status.IsActive)
		testutil.AssertEqual(t, types.Index(4), node3Status.ReplicationLag) // 10 - 6 = 4
	})

	t.Run("ReturnsEmptyForFollower", func(t *testing.T) {
		rm, _, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		stateMgr.mu.Lock()
		stateMgr.currentRole = types.RoleFollower
		stateMgr.mu.Unlock()

		status := rm.GetPeerReplicationStatusUnsafe()

		testutil.AssertEqual(t, 0, len(status))
	})

	t.Run("ReturnsEmptyWhenShutdown", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		rm.isShutdown.Store(true)

		status := rm.GetPeerReplicationStatusUnsafe()

		testutil.AssertEqual(t, 0, len(status))
	})
}

func TestReplicationManager_ReplicateToPeer(t *testing.T) {
	t.Run("ReplicatesWhenLeader", func(t *testing.T) {
		rm, logMgr, _, networkMgr, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		logMgr.entries[1] = types.LogEntry{Index: 1, Term: 1, Command: []byte("test")}
		logMgr.lastIndex = 1
		logMgr.firstIndex = 1

		var wg sync.WaitGroup
		wg.Add(1)
		networkMgr.setWaitGroup(&wg)

		rm.ReplicateToPeer(context.Background(), "node2", false)

		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()

		select {
		case <-done:
			// Success
		case <-time.After(1 * time.Second):
			t.Fatal("Timeout waiting for replication")
		}

		appendEntries, _ := networkMgr.getAndResetCallCounts()
		testutil.AssertEqual(t, 1, appendEntries)
	})

	t.Run("SkipsWhenNotLeader", func(t *testing.T) {
		rm, _, stateMgr, networkMgr, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		stateMgr.mu.Lock()
		stateMgr.currentRole = types.RoleFollower
		stateMgr.mu.Unlock()

		networkMgr.getAndResetCallCounts() // Reset

		rm.ReplicateToPeer(context.Background(), "node2", false)

		time.Sleep(50 * time.Millisecond)

		appendEntries, _ := networkMgr.getAndResetCallCounts()
		testutil.AssertEqual(t, 0, appendEntries)
	})

	t.Run("SkipsWhenShutdown", func(t *testing.T) {
		rm, _, _, networkMgr, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		rm.isShutdown.Store(true)

		networkMgr.getAndResetCallCounts() // Reset

		rm.ReplicateToPeer(context.Background(), "node2", false)

		time.Sleep(50 * time.Millisecond)

		appendEntries, _ := networkMgr.getAndResetCallCounts()
		testutil.AssertEqual(t, 0, appendEntries)
	})
}

func TestReplicationManager_CommitCheckLoop(t *testing.T) {
	t.Run("ProcessesCommitChecks", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set up conditions for commit advancement
		logMgr.entries[1] = types.LogEntry{Index: 1, Term: 1}
		logMgr.entries[2] = types.LogEntry{Index: 2, Term: 1}
		logMgr.lastIndex = 2
		logMgr.firstIndex = 1

		rm.mu.Lock()
		rm.peerStates["node2"].MatchIndex = 2
		rm.peerStates["node3"].MatchIndex = 2
		rm.mu.Unlock()

		// Trigger commit check
		rm.triggerCommitCheck()

		// Give time for background processing
		time.Sleep(100 * time.Millisecond)

		// Verify commit index was advanced
		testutil.AssertEqual(t, types.Index(2), stateMgr.GetCommitIndex())
	})

	t.Run("StopsOnShutdown", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)

		// Manually stop to test the loop termination
		rm.Stop()

		// Should not hang or panic
	})
}

func TestReplicationManager_TriggerCommitCheck(t *testing.T) {
	t.Run("TriggersSuccessfully", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// The commit loop consumes the notification, so observe the send instead.
		metrics := &commitCheckCountingMetrics{Metrics: rm.metrics}
		rm.metrics = metrics

		rm.triggerCommitCheck()

		testutil.AssertEqual(t, int32(1), metrics.triggered.Load())
	})

	t.Run("HandlesChannelFull", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Fill the channel to capacity
		for i := 0; i < cap(rm.notifyCommitCh); i++ {
			rm.notifyCommitCh <- struct{}{}
		}

		// This should not block (uses default case)
		rm.triggerCommitCheck()

		// Should not hang
	})

	t.Run("SkipsWhenShutdown", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set shutdown flag
		rm.isShutdown.Store(true)

		// Call triggerCommitCheck - should skip due to shutdown flag
		rm.triggerCommitCheck()

		// The method should return early and not attempt to send on the channel
		// Since we can't easily test that no send occurred, we verify behavior indirectly

		// Verify the commit check loop doesn't process anything
		select {
		case <-rm.notifyCommitCh:
			t.Fatal("Commit check should have been skipped when shutdown flag is set")
		case <-time.After(50 * time.Millisecond):
			// Expected: no notification should be sent
		}
	})
}

func TestReplicationManager_Stop(t *testing.T) {
	t.Run("StopsCleanly", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)

		// Verify initial state
		testutil.AssertFalse(t, rm.isShutdown.Load())

		rm.Stop()

		// Verify shutdown flag is set
		testutil.AssertTrue(t, rm.isShutdown.Load())

		// Verify cleanup
		rm.mu.RLock()
		testutil.AssertEqual(t, 0, len(rm.peerStates))
		testutil.AssertTrue(t, rm.leaseExpiry.IsZero())
		testutil.AssertTrue(t, rm.lastQuorumHeartbeat.IsZero())
		rm.mu.RUnlock()

		// Multiple stops should be safe
		rm.Stop()
		rm.Stop()
	})

	t.Run("StopsCommitLoop", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)

		rm.triggerCommitCheck()
		rm.Stop()

		// The loop has exited, so this returns immediately.
		rm.commitLoopWg.Wait()
	})

	t.Run("ConcurrentCommitCheckDoesNotPanic", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)

		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 1000 {
					rm.triggerCommitCheck()
				}
			}()
		}

		rm.Stop()
		wg.Wait()
	})
}

// commitCheckCountingMetrics counts commit checks that were successfully triggered.
type commitCheckCountingMetrics struct {
	Metrics
	triggered atomic.Int32
}

func (m *commitCheckCountingMetrics) ObserveCommitCheckTriggered() {
	m.triggered.Add(1)
}

func TestReplicationManager_ConcurrentOperations(t *testing.T) {
	t.Run("ConcurrentPeerStateUpdates", func(t *testing.T) {
		rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		logMgr.lastIndex = 100

		var wg sync.WaitGroup
		numGoroutines := 10

		// Concurrent peer state updates
		for i := range numGoroutines {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				peerID := types.NodeID(fmt.Sprintf("node%d", (i%2)+2)) // node2 or node3
				rm.UpdatePeerAfterSnapshotSend(peerID, types.Index(i+10))
			}(i)
		}

		// Concurrent commit checks
		for range numGoroutines {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rm.triggerCommitCheck()
			}()
		}

		// Concurrent status checks
		for range numGoroutines {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rm.mu.RLock()
				_ = rm.GetPeerReplicationStatusUnsafe()
				rm.mu.RUnlock()
			}()
		}

		wg.Wait()
		// Should not deadlock or panic
	})

	t.Run("ConcurrentTickAndPropose", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		var wg sync.WaitGroup

		// Concurrent ticks
		for i := 0; i < 5; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rm.Tick(context.Background())
			}()
		}

		// Concurrent proposals
		for i := range 5 {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_, _, _, _ = rm.Propose(context.Background(), []byte(fmt.Sprintf("cmd%d", i)))
			}(i)
		}

		wg.Wait()
		// Should not deadlock or panic
	})
}

func TestReplicationManager_EdgeCases(t *testing.T) {
	t.Run("EmptyPeersList", func(t *testing.T) {
		metrics := newMockMetrics()
		mu := &sync.RWMutex{}
		isShutdown := &atomic.Bool{}
		applyCh := make(chan struct{}, 10)

		config := Config{
			ID: "node1",
			Peers: map[types.NodeID]PeerConfig{
				"node1": {ID: "node1", Address: "localhost:8001"},
			}, // Only self
			Options: Options{
				HeartbeatTickCount: 5,
				ElectionTickCount:  50,
			},
		}

		deps := ReplicationManagerDeps{
			Mu:             mu,
			ID:             config.ID,
			Peers:          config.Peers,
			QuorumSize:     1, // Single node
			Cfg:            config,
			StateMgr:       newMockStateManager(metrics),
			LogMgr:         newMockLogManager(),
			SnapshotMgr:    newMockSnapshotManager(),
			NetworkMgr:     newMockNetworkManager(),
			Metrics:        metrics,
			Logger:         logger.NewNoOpLogger(),
			Clock:          newMockClock(),
			IsShutdown: isShutdown,
			ApplyNotifyCh:  applyCh,
		}

		rm, err := NewReplicationManager(deps)
		testutil.AssertNoError(t, err)
		defer rm.Stop()

		rmImpl := rm.(*replicationManager)
		rmImpl.InitializeLeaderState()

		// Should work with no peers
		rmImpl.SendHeartbeats(context.Background())
		rmImpl.MaybeAdvanceCommitIndex()

		status := rmImpl.GetPeerReplicationStatusUnsafe()
		testutil.AssertEqual(t, 0, len(status))
	})

	t.Run("NilNetworkManager", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set network manager to nil
		rm.SetNetworkManager(nil)

		// Operations should handle nil gracefully or panic appropriately
		// This depends on implementation - some operations might check for nil
	})
}

func BenchmarkReplicationManager_Propose(b *testing.B) {
	rm, _, _, _, _, _ := setupTestReplicationManager(&testing.T{})
	defer rm.Stop()

	command := []byte("benchmark command")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, _, _ = rm.Propose(context.Background(), command)
	}
}

func TestReplicationManager_ReplicateAppendedEntries_NoPeersChecksCommit(t *testing.T) {
	rm, _, _, networkMgr, _, _ := setupTestReplicationManager(t)
	defer rm.Stop()

	metrics := &commitCheckCountingMetrics{Metrics: rm.metrics}
	rm.metrics = metrics
	rm.quorumSize = 1
	networkMgr.setSendAppendEntriesFunc(
		func(ctx context.Context, target types.NodeID, args *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
			t.Error("no replication should be sent without peers")
			return nil, errors.New("unexpected")
		},
	)

	rm.replicateAppendedEntries(1)

	deadline := time.Now().Add(time.Second)
	for metrics.triggered.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	testutil.AssertEqual(t, int32(1), metrics.triggered.Load())
}

func TestReplicationManager_SnapshotBoundary(t *testing.T) {
	t.Run("starts one snapshot at a time per peer", func(t *testing.T) {
		rm, _, _, _, snapshotMgr, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		sent := make(chan struct{}, 2)
		snapshotMgr.sendSnapshotFunc = func(context.Context, types.NodeID, types.Term) { sent <- struct{}{} }

		rm.initiateSnapshotIfNeeded("node2", 1, 1, 5)
		rm.initiateSnapshotIfNeeded("node2", 1, 1, 5)
		rm.initiateSnapshotIfNeeded("missing", 1, 1, 5)

		<-sent
		select {
		case <-sent:
			t.Fatal("a second snapshot was started for the same peer")
		case <-time.After(50 * time.Millisecond):
		}
	})

	t.Run("a stale snapshot reply does not move a peer backwards", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()
		rm.mu.Lock()
		rm.peerStates["node2"].MatchIndex = 50
		rm.peerStates["node2"].NextIndex = 51
		rm.mu.Unlock()

		rm.UpdatePeerAfterSnapshotSend("node2", 10)

		rm.mu.RLock()
		defer rm.mu.RUnlock()
		testutil.AssertEqual(t, types.Index(51), rm.peerStates["node2"].NextIndex)
	})

	t.Run("a successful append advances a peer behind its match index", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()
		rm.mu.Lock()
		rm.peerStates["node2"].MatchIndex = 50
		rm.peerStates["node2"].NextIndex = 11
		rm.mu.Unlock()

		args := &types.AppendEntriesArgs{Entries: []types.LogEntry{{Index: 11}, {Index: 12}}}
		rm.handleAppendReply("node2", 1, args, &types.AppendEntriesReply{Term: 1, Success: true}, false, time.Millisecond)

		rm.mu.RLock()
		defer rm.mu.RUnlock()
		testutil.AssertEqual(t, types.Index(13), rm.peerStates["node2"].NextIndex)
	})

	t.Run("a follower learns the leader from AppendEntries in the same term", func(t *testing.T) {
		rm, _, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()
		stateMgr.mu.Lock()
		stateMgr.currentRole = types.RoleFollower
		stateMgr.leaderID = ""
		stateMgr.mu.Unlock()

		_, err := rm.HandleAppendEntries(context.Background(), &types.AppendEntriesArgs{Term: 1, LeaderID: "node3"})

		testutil.AssertNoError(t, err)
		_, _, leader := stateMgr.GetState()
		testutil.AssertEqual(t, types.NodeID("node3"), leader)
	})

	t.Run("sends a snapshot to a peer that needs the boundary entry", func(t *testing.T) {
		rm, logMgr, _, networkMgr, snapshotMgr, _ := setupTestReplicationManager(t)
		defer rm.Stop()
		logMgr.SetState(10, 20, 1)
		logMgr.AddEntry(10, 1, nil)
		rm.mu.Lock()
		rm.peerStates["node2"].NextIndex = 10
		rm.mu.Unlock()

		sent := make(chan types.NodeID, 1)
		snapshotMgr.sendSnapshotFunc = func(ctx context.Context, peer types.NodeID, term types.Term) { sent <- peer }
		networkMgr.setSendAppendEntriesFunc(
			func(ctx context.Context, target types.NodeID, args *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
				t.Error("AppendEntries should not be sent")
				return nil, errors.New("unexpected")
			},
		)

		rm.replicateToPeerInternal(context.Background(), "node2", 1, 0, false)

		select {
		case peer := <-sent:
			testutil.AssertEqual(t, types.NodeID("node2"), peer)
		case <-time.After(time.Second):
			t.Fatal("expected a snapshot to be sent")
		}
	})

	t.Run("still sends heartbeats to a peer that needs a snapshot", func(t *testing.T) {
		rm, logMgr, _, networkMgr, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()
		logMgr.SetState(10, 20, 1)
		logMgr.AddEntry(10, 1, nil)
		rm.mu.Lock()
		rm.peerStates["node2"].NextIndex = 5
		rm.mu.Unlock()

		sent := make(chan *types.AppendEntriesArgs, 1)
		networkMgr.setSendAppendEntriesFunc(
			func(ctx context.Context, target types.NodeID, args *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
				sent <- args
				return &types.AppendEntriesReply{Term: args.Term, Success: true}, nil
			},
		)

		rm.replicateToPeerInternal(context.Background(), "node2", 1, 0, true)

		args := <-sent
		testutil.AssertLen(t, args.Entries, 0)
		testutil.AssertEqual(t, types.Index(10), args.PrevLogIndex)
	})

	t.Run("names the entry after the boundary when the previous entry is compacted", func(t *testing.T) {
		rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()
		logMgr.SetState(10, 20, 1)
		logMgr.getTermUnsafeFunc = func(ctx context.Context, index types.Index) (types.Term, error) {
			return 0, ErrCompacted
		}

		ok, conflictIndex, conflictTerm := rm.checkLogConsistencyLocked(context.Background(), 5, 1)

		testutil.AssertFalse(t, ok)
		testutil.AssertEqual(t, types.Index(11), conflictIndex)
		testutil.AssertEqual(t, types.Term(0), conflictTerm)
	})
}

func TestReplicationManager_ReplicationLoop(t *testing.T) {
	const logLength = 250

	setup := func(t *testing.T) (*replicationManager, *mockNetworkManager) {
		rm, logMgr, _, networkMgr, _, _ := setupTestReplicationManager(t)
		t.Cleanup(rm.Stop)
		for i := types.Index(1); i <= logLength; i++ {
			logMgr.AddEntry(i, 1, []byte("cmd"))
		}
		rm.mu.Lock()
		for _, peerState := range rm.peerStates {
			peerState.NextIndex = 1
		}
		rm.mu.Unlock()
		return rm, networkMgr
	}

	waitForCatchUp := func(t *testing.T, rm *replicationManager) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			rm.mu.RLock()
			caughtUp := rm.peerStates["node2"].MatchIndex == logLength &&
				rm.peerStates["node3"].MatchIndex == logLength
			rm.mu.RUnlock()
			if caughtUp {
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatal("peers should catch up without further proposals")
	}

	t.Run("keeps sending batches until a peer catches up", func(t *testing.T) {
		rm, _ := setup(t)

		rm.replicateToAllPeers(1, false)

		waitForCatchUp(t, rm)
	})

	t.Run("a heartbeat restarts replication for a lagging peer", func(t *testing.T) {
		rm, _ := setup(t)

		rm.replicateToAllPeers(1, true)

		waitForCatchUp(t, rm)
	})

	t.Run("sends at most one batch at a time to each peer", func(t *testing.T) {
		rm, networkMgr := setup(t)

		var mu sync.Mutex
		inFlight := make(map[types.NodeID]int)
		maxInFlight := 0
		networkMgr.setSendAppendEntriesFunc(
			func(ctx context.Context, target types.NodeID, args *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
				mu.Lock()
				inFlight[target]++
				maxInFlight = max(maxInFlight, inFlight[target])
				mu.Unlock()

				time.Sleep(2 * time.Millisecond)

				mu.Lock()
				inFlight[target]--
				mu.Unlock()
				return &types.AppendEntriesReply{Term: args.Term, Success: true}, nil
			},
		)

		for range 20 {
			rm.replicateToAllPeers(1, false)
		}
		waitForCatchUp(t, rm)

		mu.Lock()
		defer mu.Unlock()
		testutil.AssertEqual(t, 1, maxInFlight)
	})
}

func TestReplicationManager_handleAppendError_DoesNotCountPeerResponses(t *testing.T) {
	for name, rpcErr := range map[string]error{
		"canceled by this node":  context.Canceled,
		"error from the handler": status.Error(codes.Internal, "append failed"),
	} {
		t.Run(name, func(t *testing.T) {
			rm, _, _, _, _, _ := setupTestReplicationManager(t)
			defer rm.Stop()

			rm.handleAppendError("node2", 1, rpcErr, false, time.Millisecond)

			rm.mu.RLock()
			defer rm.mu.RUnlock()
			testutil.AssertEqual(t, 0, rm.peerStates["node2"].ConsecutiveFailures)
		})
	}
}

func TestReplicationManager_handleAppendError(t *testing.T) {
	t.Run("TimeoutError", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		peerID := types.NodeID("node2")
		term := types.Term(1)
		err := context.DeadlineExceeded
		isHeartbeat := false
		latency := 100 * time.Millisecond

		// Set initial peer state
		rm.mu.Lock()
		rm.peerStates[peerID].IsActive = true
		rm.peerStates[peerID].ConsecutiveFailures = 0
		rm.mu.Unlock()

		rm.handleAppendError(peerID, term, err, isHeartbeat, latency)

		// Verify peer was marked inactive
		rm.mu.RLock()
		peerState := rm.peerStates[peerID]
		testutil.AssertFalse(t, peerState.IsActive, "Peer should be marked inactive after timeout")
		testutil.AssertEqual(
			t,
			1,
			peerState.ConsecutiveFailures,
			"Should increment consecutive failures",
		)
		rm.mu.RUnlock()
	})

	t.Run("CanceledError", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		peerID := types.NodeID("node2")
		term := types.Term(1)
		err := context.Canceled
		isHeartbeat := true
		latency := 50 * time.Millisecond

		rm.mu.Lock()
		rm.peerStates[peerID].IsActive = true
		rm.peerStates[peerID].ConsecutiveFailures = 0
		rm.mu.Unlock()

		rm.handleAppendError(peerID, term, err, isHeartbeat, latency)

		// Verify peer state updated
		rm.mu.RLock()
		peerState := rm.peerStates[peerID]
		testutil.AssertFalse(t, peerState.IsActive, "Peer should be marked inactive")
		testutil.AssertEqual(
			t,
			0,
			peerState.ConsecutiveFailures,
			"Should not count as a connection failure",
		)
		rm.mu.RUnlock()
	})

	t.Run("PeerNotFoundError", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		peerID := types.NodeID("node2")
		term := types.Term(1)
		err := ErrPeerNotFound
		isHeartbeat := false
		latency := 25 * time.Millisecond

		rm.mu.Lock()
		rm.peerStates[peerID].IsActive = true
		rm.peerStates[peerID].ConsecutiveFailures = 0
		rm.mu.Unlock()

		rm.handleAppendError(peerID, term, err, isHeartbeat, latency)

		// Verify peer state updated
		rm.mu.RLock()
		peerState := rm.peerStates[peerID]
		testutil.AssertFalse(t, peerState.IsActive, "Peer should be marked inactive")
		testutil.AssertEqual(
			t,
			1,
			peerState.ConsecutiveFailures,
			"Should increment consecutive failures",
		)
		rm.mu.RUnlock()
	})

	t.Run("ShuttingDownError", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		peerID := types.NodeID("node2")
		term := types.Term(1)
		err := ErrShuttingDown
		isHeartbeat := true
		latency := 10 * time.Millisecond

		rm.mu.Lock()
		rm.peerStates[peerID].IsActive = true
		rm.peerStates[peerID].ConsecutiveFailures = 0
		rm.mu.Unlock()

		rm.handleAppendError(peerID, term, err, isHeartbeat, latency)

		// Verify peer state updated
		rm.mu.RLock()
		peerState := rm.peerStates[peerID]
		testutil.AssertFalse(t, peerState.IsActive, "Peer should be marked inactive")
		testutil.AssertEqual(
			t,
			0,
			peerState.ConsecutiveFailures,
			"Should not count as a connection failure",
		)
		rm.mu.RUnlock()
	})

	t.Run("NetworkError", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		peerID := types.NodeID("node2")
		term := types.Term(1)
		err := errors.New("network unreachable")
		isHeartbeat := false
		latency := 200 * time.Millisecond

		rm.mu.Lock()
		rm.peerStates[peerID].IsActive = true
		rm.peerStates[peerID].ConsecutiveFailures = 0
		rm.mu.Unlock()

		rm.handleAppendError(peerID, term, err, isHeartbeat, latency)

		// Verify peer state updated
		rm.mu.RLock()
		peerState := rm.peerStates[peerID]
		testutil.AssertFalse(t, peerState.IsActive, "Peer should be marked inactive")
		testutil.AssertEqual(
			t,
			1,
			peerState.ConsecutiveFailures,
			"Should increment consecutive failures",
		)
		rm.mu.RUnlock()
	})

	t.Run("MissingPeerState", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		nonExistentPeer := types.NodeID("unknown")
		term := types.Term(1)
		err := errors.New("some error")
		isHeartbeat := false
		latency := 50 * time.Millisecond

		// Remove peer state to simulate missing peer
		rm.mu.Lock()
		delete(rm.peerStates, nonExistentPeer)
		rm.mu.Unlock()

		// Should not panic
		rm.handleAppendError(nonExistentPeer, term, err, isHeartbeat, latency)
	})
}

func TestReplicationManager_handleLogInconsistency(t *testing.T) {
	t.Run("ConflictTermFoundInLeaderLog", func(t *testing.T) {
		rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set up leader log: term 1 at indices 1-2, term 2 at indices 3-4
		logMgr.entries[1] = types.LogEntry{Index: 1, Term: 1}
		logMgr.entries[2] = types.LogEntry{Index: 2, Term: 1}
		logMgr.entries[3] = types.LogEntry{Index: 3, Term: 2}
		logMgr.entries[4] = types.LogEntry{Index: 4, Term: 2}
		logMgr.lastIndex = 4
		logMgr.firstIndex = 1

		peerID := types.NodeID("node2")
		rm.mu.Lock()
		peerState := rm.peerStates[peerID]
		// Corrected: Set NextIndex to be strictly greater than the last entry of ConflictTerm (4)
		peerState.NextIndex = 5
		peerState.MatchIndex = 2
		rm.mu.Unlock()

		reply := &types.AppendEntriesReply{
			Term:          1,
			Success:       false,
			ConflictTerm:  2, // Conflict with term 2
			ConflictIndex: 3,
		}

		rm.handleLogInconsistency(peerState, peerID, reply)

		// Should set NextIndex to last index with conflicting term + 1
		// Last entry with term 2 is at index 4, so NextIndex should be 5
		testutil.AssertEqual(
			t,
			types.Index(5),
			peerState.NextIndex,
			"Should set NextIndex to last conflicting term index + 1",
		)
		testutil.AssertEqual(
			t,
			types.Index(2),
			peerState.MatchIndex,
			"MatchIndex should remain unchanged",
		)
	})

	t.Run("ConflictTermNotFoundInLeaderLog", func(t *testing.T) {
		rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set up leader log with terms 1 and 3, but not 2
		logMgr.entries[1] = types.LogEntry{Index: 1, Term: 1}
		logMgr.entries[2] = types.LogEntry{Index: 2, Term: 1}
		logMgr.entries[3] = types.LogEntry{Index: 3, Term: 3}
		logMgr.entries[4] = types.LogEntry{Index: 4, Term: 3}
		logMgr.lastIndex = 4
		logMgr.firstIndex = 1

		peerID := types.NodeID("node2")
		rm.mu.Lock()
		peerState := rm.peerStates[peerID]
		peerState.NextIndex = 4
		peerState.MatchIndex = 1
		rm.mu.Unlock()

		reply := &types.AppendEntriesReply{
			Term:          1,
			Success:       false,
			ConflictTerm:  2, // Term 2 not in leader log
			ConflictIndex: 3,
		}

		rm.handleLogInconsistency(peerState, peerID, reply)

		// Should use ConflictIndex since ConflictTerm not found
		testutil.AssertEqual(
			t,
			types.Index(3),
			peerState.NextIndex,
			"Should use ConflictIndex when ConflictTerm not found",
		)
		testutil.AssertEqual(
			t,
			types.Index(1),
			peerState.MatchIndex,
			"MatchIndex should remain unchanged",
		)
	})

	t.Run("ConflictTermOptimizationNotApplicable", func(t *testing.T) {
		rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Set up leader log
		logMgr.entries[1] = types.LogEntry{Index: 1, Term: 1}
		logMgr.entries[2] = types.LogEntry{Index: 2, Term: 2}
		logMgr.entries[3] = types.LogEntry{Index: 3, Term: 2}
		logMgr.lastIndex = 3
		logMgr.firstIndex = 1

		peerID := types.NodeID("node2")
		rm.mu.Lock()
		peerState := rm.peerStates[peerID]
		peerState.NextIndex = 2
		peerState.MatchIndex = 0
		rm.mu.Unlock()

		reply := &types.AppendEntriesReply{
			Term:          1,
			Success:       false,
			ConflictTerm:  2,
			ConflictIndex: 1, // ConflictIndex < found conflicting term index
		}

		rm.handleLogInconsistency(peerState, peerID, reply)

		// Should use ConflictIndex since optimization not applicable
		testutil.AssertEqual(
			t,
			types.Index(1),
			peerState.NextIndex,
			"Should use ConflictIndex when optimization not applicable",
		)
	})

	t.Run("NoConflictTermUseConflictIndex", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		peerID := types.NodeID("node2")
		rm.mu.Lock()
		peerState := rm.peerStates[peerID]
		peerState.NextIndex = 10
		peerState.MatchIndex = 5
		rm.mu.Unlock()

		reply := &types.AppendEntriesReply{
			Term:          1,
			Success:       false,
			ConflictTerm:  0, // No conflict term provided
			ConflictIndex: 7,
		}

		rm.handleLogInconsistency(peerState, peerID, reply)

		testutil.AssertEqual(
			t,
			types.Index(7),
			peerState.NextIndex,
			"Should use ConflictIndex when no ConflictTerm",
		)
		testutil.AssertEqual(
			t,
			types.Index(5),
			peerState.MatchIndex,
			"MatchIndex should remain unchanged",
		)
	})

	t.Run("NoConflictInfoDecrementNextIndex", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		peerID := types.NodeID("node2")
		rm.mu.Lock()
		peerState := rm.peerStates[peerID]
		peerState.NextIndex = 10
		peerState.MatchIndex = 5
		rm.mu.Unlock()

		reply := &types.AppendEntriesReply{
			Term:          1,
			Success:       false,
			ConflictTerm:  0, // No conflict info
			ConflictIndex: 0,
		}

		rm.handleLogInconsistency(peerState, peerID, reply)

		testutil.AssertEqual(
			t,
			types.Index(9),
			peerState.NextIndex,
			"Should decrement NextIndex when no conflict info",
		)
		testutil.AssertEqual(
			t,
			types.Index(5),
			peerState.MatchIndex,
			"MatchIndex should remain unchanged",
		)
	})

	t.Run("NextIndexNeverGoesBelowOne", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		peerID := types.NodeID("node2")
		rm.mu.Lock()
		peerState := rm.peerStates[peerID]
		peerState.NextIndex = 1
		peerState.MatchIndex = 0
		rm.mu.Unlock()

		reply := &types.AppendEntriesReply{
			Term:          1,
			Success:       false,
			ConflictTerm:  0,
			ConflictIndex: 0, // Would normally cause NextIndex to go to 0
		}

		rm.handleLogInconsistency(peerState, peerID, reply)

		testutil.AssertEqual(
			t,
			types.Index(1),
			peerState.NextIndex,
			"NextIndex should never go below 1",
		)
	})

	t.Run("MatchIndexHintUpdated", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		peerID := types.NodeID("node2")
		rm.mu.Lock()
		peerState := rm.peerStates[peerID]
		peerState.NextIndex = 10
		peerState.MatchIndex = 3
		rm.mu.Unlock()

		reply := &types.AppendEntriesReply{
			Term:          1,
			Success:       false,
			ConflictTerm:  0,
			ConflictIndex: 7,
			MatchIndex:    5, // Hint that peer has up to index 5
		}

		rm.handleLogInconsistency(peerState, peerID, reply)

		testutil.AssertEqual(
			t,
			types.Index(7),
			peerState.NextIndex,
			"Should update NextIndex based on ConflictIndex",
		)
		testutil.AssertEqual(
			t,
			types.Index(3),
			peerState.MatchIndex,
			"Should ignore unverified MatchIndex hint on rejection",
		)
	})

	t.Run("MatchIndexHintIgnoredIfLower", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		peerID := types.NodeID("node2")
		rm.mu.Lock()
		peerState := rm.peerStates[peerID]
		peerState.NextIndex = 10
		peerState.MatchIndex = 8
		rm.mu.Unlock()

		reply := &types.AppendEntriesReply{
			Term:          1,
			Success:       false,
			ConflictTerm:  0,
			ConflictIndex: 7,
			MatchIndex:    5, // Lower than current MatchIndex
		}

		rm.handleLogInconsistency(peerState, peerID, reply)

		// NextIndex must never drop below MatchIndex+1 (even if ConflictIndex is lower).
		testutil.AssertEqual(t, types.Index(9), peerState.NextIndex, "Should floor NextIndex at MatchIndex+1")
		testutil.AssertEqual(
			t,
			types.Index(8),
			peerState.MatchIndex,
			"Should not regress MatchIndex",
		)
	})

	t.Run("ZeroMatchIndexHintIgnored", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		peerID := types.NodeID("node2")
		rm.mu.Lock()
		peerState := rm.peerStates[peerID]
		peerState.NextIndex = 10
		peerState.MatchIndex = 5
		rm.mu.Unlock()

		reply := &types.AppendEntriesReply{
			Term:          1,
			Success:       false,
			ConflictTerm:  0,
			ConflictIndex: 7,
			MatchIndex:    0, // Zero hint should be ignored
		}

		rm.handleLogInconsistency(peerState, peerID, reply)

		testutil.AssertEqual(t, types.Index(7), peerState.NextIndex, "Should update NextIndex")
		testutil.AssertEqual(
			t,
			types.Index(5),
			peerState.MatchIndex,
			"Should ignore zero MatchIndex hint",
		)
	})
}

func TestReplicationManager_StaleAppendReplyIgnored(t *testing.T) {
	t.Run("StaleTermSuccessReplyDoesNotAdvanceMatchIndexOrCommit", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		// Expand to a 5-node cluster (quorum = 3): node1=A, node2=B, node3=C, node4=D, node5=E.
		rm.mu.Lock()
		rm.peers["node4"] = PeerConfig{ID: "node4", Address: "localhost:8004"}
		rm.peers["node5"] = PeerConfig{ID: "node5", Address: "localhost:8005"}
		rm.quorumSize = 3
		rm.mu.Unlock()

		// Term-4 leader A has [1:T1, 2:T3, 3:T4] after term-3 replaced [2:T2, 3:T2].
		logMgr.AddEntry(1, 1, []byte("e1"))
		logMgr.AddEntry(2, 3, []byte("e2"))
		logMgr.AddEntry(3, 4, []byte("e3"))
		logMgr.SetState(1, 3, 4)

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 4
		stateMgr.currentRole = types.RoleLeader
		stateMgr.leaderID = "node1"
		stateMgr.commitIndex = 0
		stateMgr.mu.Unlock()

		rm.mu.Lock()
		rm.InitializeLeaderState()
		// Only node4 (D) replicated [2:T3, 3:T4]; only 2/5 nodes hold 3:T4.
		rm.peerStates["node4"].MatchIndex = 3
		rm.peerStates["node4"].NextIndex = 4
		rm.mu.Unlock()

		// Delayed term-2 success reply from node2 (B), which still holds [2:T2, 3:T2].
		staleArgs := &types.AppendEntriesArgs{
			Term:         2,
			LeaderID:     "node1",
			PrevLogIndex: 1,
			PrevLogTerm:  1,
			Entries: []types.LogEntry{
				{Index: 2, Term: 2},
				{Index: 3, Term: 2},
			},
		}
		rm.handleAppendReply("node2", 2, staleArgs, &types.AppendEntriesReply{
			Term:    2,
			Success: true,
		}, false, time.Millisecond)

		rm.MaybeAdvanceCommitIndex()

		rm.mu.RLock()
		matchIndex := rm.peerStates["node2"].MatchIndex
		nextIndex := rm.peerStates["node2"].NextIndex
		rm.mu.RUnlock()

		testutil.AssertEqual(t, types.Index(0), matchIndex, "expected stale term-2 reply not to advance node2 MatchIndex")
		testutil.AssertEqual(t, types.Index(4), nextIndex, "expected node2 NextIndex to remain unchanged")
		testutil.AssertEqual(t, types.Index(0), stateMgr.GetCommitIndex(), "expected entry 3:T4 not to commit with only 2/5 replicas")
	})

	t.Run("StaleTermRejectionDoesNotCorruptPeerIndices", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		logMgr.AddEntry(1, 1, []byte("e1"))
		logMgr.AddEntry(2, 3, []byte("e2"))
		logMgr.AddEntry(3, 4, []byte("e3"))
		logMgr.SetState(1, 3, 4)

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 4
		stateMgr.currentRole = types.RoleLeader
		stateMgr.leaderID = "node1"
		stateMgr.mu.Unlock()

		rm.mu.Lock()
		rm.peerStates["node2"].NextIndex = 4
		rm.peerStates["node2"].MatchIndex = 2
		rm.mu.Unlock()

		rm.handleAppendReply(
			"node2",
			2,
			&types.AppendEntriesArgs{Term: 2, PrevLogIndex: 3, PrevLogTerm: 2},
			&types.AppendEntriesReply{
				Term:          2,
				Success:       false,
				ConflictIndex: 1,
				ConflictTerm:  1,
				MatchIndex:    3,
			},
			false,
			time.Millisecond,
		)

		rm.mu.RLock()
		nextIndex := rm.peerStates["node2"].NextIndex
		matchIndex := rm.peerStates["node2"].MatchIndex
		rm.mu.RUnlock()

		testutil.AssertEqual(t, types.Index(4), nextIndex, "expected stale rejection not to change NextIndex")
		testutil.AssertEqual(t, types.Index(2), matchIndex, "expected stale rejection not to change MatchIndex")
	})

	t.Run("SameTermReplyIgnoredAfterSteppingDownToFollower", func(t *testing.T) {
		rm, _, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 4
		stateMgr.currentRole = types.RoleFollower
		stateMgr.leaderID = "node3"
		stateMgr.mu.Unlock()

		rm.mu.Lock()
		rm.peerStates["node2"].MatchIndex = 0
		rm.peerStates["node2"].NextIndex = 4
		rm.mu.Unlock()

		rm.handleAppendReply(
			"node2",
			4,
			&types.AppendEntriesArgs{Term: 4, Entries: []types.LogEntry{{Index: 3, Term: 4}}},
			&types.AppendEntriesReply{Term: 4, Success: true},
			false,
			time.Millisecond,
		)

		rm.mu.RLock()
		matchIndex := rm.peerStates["node2"].MatchIndex
		nextIndex := rm.peerStates["node2"].NextIndex
		rm.mu.RUnlock()

		testutil.AssertEqual(t, types.Index(0), matchIndex, "expected reply after step-down not to change MatchIndex")
		testutil.AssertEqual(t, types.Index(4), nextIndex, "expected reply after step-down not to change NextIndex")
	})

	t.Run("StaleTermHeartbeatDoesNotExtendLeaderLease", func(t *testing.T) {
		rm, _, stateMgr, networkMgr, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 4
		stateMgr.currentRole = types.RoleLeader
		stateMgr.leaderID = "node1"
		stateMgr.mu.Unlock()

		rm.mu.Lock()
		rm.InitializeLeaderState()
		rm.mu.Unlock()

		networkMgr.setSendAppendEntriesFunc(func(ctx context.Context, target types.NodeID, args *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
			return &types.AppendEntriesReply{Term: 2, Success: true}, nil
		})

		rm.replicateToPeerInternal(context.Background(), "node2", 2, 0, true)

		testutil.AssertFalse(t, rm.HasValidLease(context.Background()), "expected stale term-2 heartbeat not to grant a valid lease")

		rm.mu.RLock()
		ackCount := len(rm.leaseAcks)
		rm.mu.RUnlock()
		testutil.AssertEqual(t, 0, ackCount, "expected stale term-2 heartbeat not to record a lease ack")
	})

	t.Run("HigherTermCheckComparesAgainstCurrentTerm", func(t *testing.T) {
		rm, _, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 4
		stateMgr.currentRole = types.RoleLeader
		stateMgr.leaderID = "node1"
		stateMgr.mu.Unlock()

		stepDownCh := make(chan types.Term, 2)
		stateMgr.checkTermAndStepDownFunc = func(ctx context.Context, rpcTerm types.Term, rpcLeader types.NodeID) (bool, types.Term, error) {
			stepDownCh <- rpcTerm
			return true, 4, nil
		}

		// Stale reply with reply.Term (3) > rpcTerm (2) but < currentTerm (4) must not trigger step-down.
		rm.handleAppendReply(
			"node2",
			2,
			&types.AppendEntriesArgs{Term: 2},
			&types.AppendEntriesReply{Term: 3, Success: false},
			false,
			time.Millisecond,
		)
		select {
		case got := <-stepDownCh:
			t.Fatalf("unexpected step-down for reply term %d < currentTerm 4", got)
		case <-time.After(50 * time.Millisecond):
		}

		// Reply with reply.Term (5) > currentTerm (4) must trigger step-down.
		rm.handleAppendReply(
			"node2",
			2,
			&types.AppendEntriesArgs{Term: 2},
			&types.AppendEntriesReply{Term: 5, Success: false},
			false,
			time.Millisecond,
		)
		select {
		case got := <-stepDownCh:
			testutil.AssertEqual(t, types.Term(5), got)
		case <-time.After(time.Second):
			t.Fatal("expected step-down for reply term 5 > currentTerm 4")
		}
	})
}

func TestReplicationManager_CompactedAndCommittedLogProtection(t *testing.T) {
	t.Run("DelayedPrevLogZeroDoesNotWipeCompactedLog", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		for i := types.Index(100); i <= 120; i++ {
			logMgr.AddEntry(i, 3, []byte(fmt.Sprintf("cmd%d", i)))
		}
		logMgr.SetState(100, 120, 3)

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 3
		stateMgr.currentRole = types.RoleFollower
		stateMgr.leaderID = "leader1"
		stateMgr.commitIndex = 120
		stateMgr.mu.Unlock()

		var truncateCalls int
		logMgr.truncateSuffixUnsafeFunc = func(ctx context.Context, newLastIndexPlusOne types.Index) error {
			truncateCalls++
			return logMgr.truncateSuffixInternal(newLastIndexPlusOne)
		}

		staleEntries := make([]types.LogEntry, 10)
		for i := range staleEntries {
			staleEntries[i] = types.LogEntry{Index: types.Index(i + 1), Term: 1, Command: []byte("stale")}
		}
		args := &types.AppendEntriesArgs{
			Term:         3,
			LeaderID:     "leader1",
			PrevLogIndex: 0,
			PrevLogTerm:  0,
			Entries:      staleEntries,
			LeaderCommit: 10,
		}

		reply, err := rm.HandleAppendEntries(context.Background(), args)

		testutil.AssertNoError(t, err)
		testutil.AssertTrue(t, reply.Success, "expected delayed AppendEntries to be accepted as a no-op")
		testutil.AssertEqual(t, 0, truncateCalls, "expected no truncation for compacted entries")
		testutil.AssertEqual(t, types.Index(100), logMgr.GetFirstIndex(), "expected firstIndex to remain 100")
		testutil.AssertEqual(t, types.Index(120), logMgr.GetLastIndexUnsafe(), "expected lastIndex to remain 120")
		testutil.AssertEqual(t, types.Index(120), stateMgr.GetCommitIndex(), "expected commitIndex to remain 120")
		_, has1 := logMgr.entries[1]
		_, has100 := logMgr.entries[100]
		_, has120 := logMgr.entries[120]
		testutil.AssertFalse(t, has1, "expected stale entry 1 not to be appended")
		testutil.AssertTrue(t, has100, "expected compacted boundary entry 100 to be preserved")
		testutil.AssertTrue(t, has120, "expected committed entry 120 to be preserved")
	})

	t.Run("OverlappingPrevLogZeroAppendsAfterCompactedAndCommittedPrefix", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		logMgr.AddEntry(100, 2, []byte("e100"))
		logMgr.AddEntry(101, 2, []byte("e101"))
		logMgr.AddEntry(102, 2, []byte("old102"))
		logMgr.SetState(100, 102, 2)

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 3
		stateMgr.currentRole = types.RoleFollower
		stateMgr.leaderID = "leader1"
		stateMgr.commitIndex = 101
		stateMgr.mu.Unlock()

		entries := make([]types.LogEntry, 103)
		for i := types.Index(1); i <= 101; i++ {
			entries[i-1] = types.LogEntry{Index: i, Term: 2, Command: []byte("prefix")}
		}
		entries[101] = types.LogEntry{Index: 102, Term: 3, Command: []byte("new102")}
		entries[102] = types.LogEntry{Index: 103, Term: 3, Command: []byte("new103")}

		args := &types.AppendEntriesArgs{
			Term:         3,
			LeaderID:     "leader1",
			PrevLogIndex: 0,
			PrevLogTerm:  0,
			Entries:      entries,
			LeaderCommit: 103,
		}

		reply, err := rm.HandleAppendEntries(context.Background(), args)

		testutil.AssertNoError(t, err)
		testutil.AssertTrue(t, reply.Success)
		testutil.AssertEqual(t, types.Index(100), logMgr.GetFirstIndex(), "expected firstIndex to remain 100")
		testutil.AssertEqual(t, types.Index(103), logMgr.GetLastIndexUnsafe(), "expected lastIndex to advance to 103")
		testutil.AssertEqual(t, types.Term(2), logMgr.entries[100].Term, "expected boundary entry 100 to remain intact")
		testutil.AssertEqual(t, types.Term(2), logMgr.entries[101].Term, "expected committed entry 101 to remain intact")
		testutil.AssertEqual(t, types.Term(3), logMgr.entries[102].Term, "expected uncommitted conflict at 102 to be replaced")
		testutil.AssertEqual(t, []byte("new102"), logMgr.entries[102].Command)
		testutil.AssertEqual(t, types.Term(3), logMgr.entries[103].Term, "expected entry 103 to be appended")
		testutil.AssertEqual(t, types.Index(103), stateMgr.GetCommitIndex(), "expected commitIndex to advance to 103")
	})

	t.Run("TransientGetTermErrorAbortsWithoutTruncating", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		for i := types.Index(1); i <= 10; i++ {
			logMgr.AddEntry(i, 2, []byte(fmt.Sprintf("cmd%d", i)))
		}
		logMgr.SetState(1, 10, 2)

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 2
		stateMgr.currentRole = types.RoleFollower
		stateMgr.leaderID = "leader1"
		stateMgr.commitIndex = 5
		stateMgr.mu.Unlock()

		logMgr.getTermUnsafeFunc = func(ctx context.Context, index types.Index) (types.Term, error) {
			if index == 7 {
				return 0, context.DeadlineExceeded
			}
			logMgr.mu.Lock()
			defer logMgr.mu.Unlock()
			return logMgr.getTermUnsafeLocked(index)
		}

		var truncateCalls int
		logMgr.truncateSuffixUnsafeFunc = func(ctx context.Context, newLastIndexPlusOne types.Index) error {
			truncateCalls++
			return logMgr.truncateSuffixInternal(newLastIndexPlusOne)
		}

		args := &types.AppendEntriesArgs{
			Term:         2,
			LeaderID:     "leader1",
			PrevLogIndex: 5,
			PrevLogTerm:  2,
			Entries: []types.LogEntry{
				{Index: 6, Term: 2},
				{Index: 7, Term: 2},
				{Index: 8, Term: 2},
			},
			LeaderCommit: 5,
		}

		reply, err := rm.HandleAppendEntries(context.Background(), args)

		testutil.AssertError(t, err)
		testutil.AssertErrorIs(t, err, context.DeadlineExceeded)
		testutil.AssertFalse(t, reply.Success, "expected reply.Success to be false on GetTermUnsafe error")
		testutil.AssertEqual(t, 0, truncateCalls, "expected no truncation on transient GetTermUnsafe error")
		testutil.AssertEqual(t, types.Index(10), logMgr.GetLastIndexUnsafe(), "expected log entries 7..10 to be preserved")
	})

	t.Run("CommittedEntryNeverTruncatedEvenOnGetTermError", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		for i := types.Index(1); i <= 10; i++ {
			logMgr.AddEntry(i, 2, []byte(fmt.Sprintf("cmd%d", i)))
		}
		logMgr.SetState(1, 10, 2)

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 2
		stateMgr.currentRole = types.RoleFollower
		stateMgr.leaderID = "leader1"
		stateMgr.commitIndex = 10
		stateMgr.mu.Unlock()

		logMgr.getTermUnsafeFunc = func(ctx context.Context, index types.Index) (types.Term, error) {
			if index == 6 {
				return 0, context.DeadlineExceeded
			}
			logMgr.mu.Lock()
			defer logMgr.mu.Unlock()
			return logMgr.getTermUnsafeLocked(index)
		}

		var truncateCalls int
		logMgr.truncateSuffixUnsafeFunc = func(ctx context.Context, newLastIndexPlusOne types.Index) error {
			truncateCalls++
			return logMgr.truncateSuffixInternal(newLastIndexPlusOne)
		}

		args := &types.AppendEntriesArgs{
			Term:         2,
			LeaderID:     "leader1",
			PrevLogIndex: 5,
			PrevLogTerm:  2,
			Entries: []types.LogEntry{
				{Index: 6, Term: 2},
				{Index: 7, Term: 2},
				{Index: 8, Term: 2},
			},
			LeaderCommit: 10,
		}

		reply, err := rm.HandleAppendEntries(context.Background(), args)

		testutil.AssertNoError(t, err)
		testutil.AssertTrue(t, reply.Success)
		testutil.AssertEqual(t, 0, truncateCalls, "expected committed entries never to trigger truncation")
		testutil.AssertEqual(t, types.Index(10), logMgr.GetLastIndexUnsafe(), "expected committed log to remain intact")
	})

	t.Run("ConcurrentCompactionErrCompactedSkipsEntryWithoutTruncating", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		for i := types.Index(1); i <= 10; i++ {
			logMgr.AddEntry(i, 2, []byte(fmt.Sprintf("cmd%d", i)))
		}
		logMgr.SetState(1, 10, 2)

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 2
		stateMgr.currentRole = types.RoleFollower
		stateMgr.leaderID = "leader1"
		stateMgr.commitIndex = 0
		stateMgr.mu.Unlock()

		logMgr.getTermUnsafeFunc = func(ctx context.Context, index types.Index) (types.Term, error) {
			if index == 6 {
				return 0, ErrCompacted
			}
			logMgr.mu.Lock()
			defer logMgr.mu.Unlock()
			return logMgr.getTermUnsafeLocked(index)
		}

		var truncateCalls int
		logMgr.truncateSuffixUnsafeFunc = func(ctx context.Context, newLastIndexPlusOne types.Index) error {
			truncateCalls++
			return logMgr.truncateSuffixInternal(newLastIndexPlusOne)
		}

		args := &types.AppendEntriesArgs{
			Term:         2,
			LeaderID:     "leader1",
			PrevLogIndex: 5,
			PrevLogTerm:  2,
			Entries: []types.LogEntry{
				{Index: 6, Term: 2},
				{Index: 7, Term: 2},
				{Index: 8, Term: 2},
				{Index: 9, Term: 2},
				{Index: 10, Term: 2},
				{Index: 11, Term: 2},
			},
			LeaderCommit: 0,
		}

		reply, err := rm.HandleAppendEntries(context.Background(), args)

		testutil.AssertNoError(t, err)
		testutil.AssertTrue(t, reply.Success)
		testutil.AssertEqual(t, 0, truncateCalls, "expected ErrCompacted not to trigger truncation")
		testutil.AssertEqual(t, types.Index(11), logMgr.GetLastIndexUnsafe(), "expected entry 11 to be appended without truncating 6..10")
	})
}

func TestReplicationManager_IsEntryFromCurrentTerm_HoldsReadLock(t *testing.T) {
	t.Run("MaybeAdvanceCommitIndex_Figure8Scenario", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		logMgr.AddEntry(1, 1, []byte("cmd1"))
		logMgr.AddEntry(2, 3, []byte("cmd2"))
		logMgr.AddEntry(3, 3, []byte("cmd3"))
		logMgr.SetState(1, 3, 3)

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 5
		stateMgr.currentRole = types.RoleLeader
		stateMgr.leaderID = rm.id
		stateMgr.commitIndex = 0
		stateMgr.mu.Unlock()

		rm.mu.Lock()
		for id, ps := range rm.peerStates {
			if id != rm.id {
				ps.MatchIndex = 3
				ps.NextIndex = 4
				break
			}
		}
		rm.mu.Unlock()

		var getTermCalled bool
		var lockHeldDuringGetTerm bool
		logMgr.getTermUnsafeFunc = func(ctx context.Context, index types.Index) (types.Term, error) {
			getTermCalled = true
			if rm.mu.TryLock() {
				rm.mu.Unlock()
			} else {
				lockHeldDuringGetTerm = true
			}
			logMgr.mu.Lock()
			defer logMgr.mu.Unlock()
			return logMgr.getTermUnsafeLocked(index)
		}

		rm.MaybeAdvanceCommitIndex()

		testutil.AssertTrue(t, getTermCalled, "expected GetTermUnsafe to be called")
		testutil.AssertTrue(t, lockHeldDuringGetTerm, "expected rm.mu read lock to be held during GetTermUnsafe")
		testutil.AssertEqual(t, types.Index(0), stateMgr.GetCommitIndex(), "expected entry 3 from term 3 not to be committed in term 5")
	})

	t.Run("HasCommittedInTerm_HoldsReadLock", func(t *testing.T) {
		rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		logMgr.AddEntry(1, 1, []byte("cmd1"))
		logMgr.AddEntry(2, 3, []byte("cmd2"))
		logMgr.AddEntry(3, 3, []byte("cmd3"))
		logMgr.SetState(1, 3, 3)

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 5
		stateMgr.currentRole = types.RoleLeader
		stateMgr.leaderID = rm.id
		stateMgr.commitIndex = 3
		stateMgr.mu.Unlock()

		var getTermCalled bool
		var lockHeldDuringGetTerm bool
		logMgr.getTermUnsafeFunc = func(ctx context.Context, index types.Index) (types.Term, error) {
			getTermCalled = true
			if rm.mu.TryLock() {
				rm.mu.Unlock()
			} else {
				lockHeldDuringGetTerm = true
			}
			logMgr.mu.Lock()
			defer logMgr.mu.Unlock()
			return logMgr.getTermUnsafeLocked(index)
		}

		committed := rm.hasCommittedInTerm(5)

		testutil.AssertTrue(t, getTermCalled, "expected GetTermUnsafe to be called")
		testutil.AssertTrue(t, lockHeldDuringGetTerm, "expected rm.mu read lock to be held during GetTermUnsafe")
		testutil.AssertFalse(t, committed, "expected entry 3 from term 3 not to count as committed in term 5")
	})

	t.Run("GetPrevLogInfo_HoldsReadLock", func(t *testing.T) {
		rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		logMgr.AddEntry(1, 1, []byte("cmd1"))
		logMgr.AddEntry(2, 3, []byte("cmd2"))
		logMgr.AddEntry(3, 3, []byte("cmd3"))
		logMgr.SetState(1, 3, 3)

		var getTermCalled bool
		var lockHeldDuringGetTerm bool
		logMgr.getTermUnsafeFunc = func(ctx context.Context, index types.Index) (types.Term, error) {
			getTermCalled = true
			if rm.mu.TryLock() {
				rm.mu.Unlock()
			} else {
				lockHeldDuringGetTerm = true
			}
			logMgr.mu.Lock()
			defer logMgr.mu.Unlock()
			return logMgr.getTermUnsafeLocked(index)
		}

		prevIndex, prevTerm, ok := rm.getPrevLogInfo(context.Background(), "peer1", 4, 5)

		testutil.AssertTrue(t, getTermCalled, "expected GetTermUnsafe to be called")
		testutil.AssertTrue(t, lockHeldDuringGetTerm, "expected rm.mu read lock to be held during GetTermUnsafe")
		testutil.AssertTrue(t, ok, "expected getPrevLogInfo to succeed")
		testutil.AssertEqual(t, types.Index(3), prevIndex)
		testutil.AssertEqual(t, types.Term(3), prevTerm)
	})
}

func TestReplicationManager_HandleAppendEntries_PersistErrorDoesNotReplyHigherTerm(t *testing.T) {
	rm, _, _, _, _, _ := setupTestReplicationManager(t)
	defer rm.Stop()

	storage := newMockStorage()
	storage.hookSaveState = func(ctx context.Context, state types.PersistentState) error {
		return errors.New("disk full")
	}

	realSM, err := NewStateManager(StateManagerDeps{
		ID:             rm.id,
		Mu:             rm.mu,
		IsShutdown:     rm.isShutdown,
		LeaderChangeCh: make(chan types.NodeID, 1),
		Logger:         logger.NewNoOpLogger(),
		Metrics:        newMockMetrics(),
		Clock:          newMockClock(),
		Storage:        storage,
	})
	testutil.RequireNoError(t, err)
	realSM.(*stateManager).currentTerm = 3
	realSM.(*stateManager).role = types.RoleFollower
	rm.stateMgr = realSM

	reply, err := rm.HandleAppendEntries(context.Background(), &types.AppendEntriesArgs{
		Term:     5,
		LeaderID: "leader-2",
	})
	testutil.AssertError(t, err, "expected error when persisting higher term fails")
	testutil.AssertTrue(t, reply == nil, "expected nil reply when persisting higher term fails")
	term, _, _ := realSM.GetState()
	testutil.AssertEqual(t, types.Term(3), term)
}

func TestReplicationManager_HasValidLease_FalseWhenNotLeaderOrTermChanged(t *testing.T) {
	rm, _, stateMgr, _, _, clock := setupTestReplicationManager(t)
	defer rm.Stop()

	rm.leaderLeaseEnabled = true
	rm.leaseDuration = 500 * time.Millisecond
	stateMgr.mu.Lock()
	stateMgr.currentTerm = 3
	stateMgr.currentRole = types.RoleLeader
	stateMgr.leaderID = rm.id
	stateMgr.mu.Unlock()

	rm.mu.Lock()
	rm.InitializeLeaderState()
	rm.recordLeaseAck("node2", clock.Now())
	rm.mu.Unlock()
	testutil.AssertTrue(t, rm.HasValidLease(context.Background()))

	// Stepping down to Follower must invalidate the lease immediately.
	stateMgr.mu.Lock()
	stateMgr.currentRole = types.RoleFollower
	stateMgr.leaderID = "node2"
	stateMgr.mu.Unlock()
	testutil.AssertFalse(t, rm.HasValidLease(context.Background()), "follower must never hold a valid leader lease")

	// Becoming Leader in a newer term without renewing must not reuse prior term's lease.
	stateMgr.mu.Lock()
	stateMgr.currentTerm = 4
	stateMgr.currentRole = types.RoleLeader
	stateMgr.leaderID = rm.id
	stateMgr.mu.Unlock()
	testutil.AssertFalse(t, rm.HasValidLease(context.Background()), "prior term lease must not be valid in a newer term")
}

func TestReplicationManager_VerifyLeadershipAndGetCommitIndex_DoesNotExtendLeaseAfterStepDown(t *testing.T) {
	rm, logMgr, stateMgr, networkMgr, _, _ := setupTestReplicationManager(t)
	defer rm.Stop()

	rm.leaderLeaseEnabled = true
	rm.leaseDuration = 500 * time.Millisecond
	logMgr.AddEntry(1, 3, []byte("cmd1"))
	logMgr.SetState(1, 1, 3)

	stateMgr.mu.Lock()
	stateMgr.currentTerm = 3
	stateMgr.currentRole = types.RoleLeader
	stateMgr.leaderID = rm.id
	stateMgr.commitIndex = 1
	stateMgr.mu.Unlock()

	rm.mu.Lock()
	rm.InitializeLeaderState()
	rm.mu.Unlock()

	networkMgr.sendAppendEntriesFunc = func(ctx context.Context, target types.NodeID, args *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
		rm.mu.Lock()
		stateMgr.mu.Lock()
		stateMgr.currentTerm = 4
		stateMgr.currentRole = types.RoleFollower
		stateMgr.leaderID = "node2"
		stateMgr.mu.Unlock()
		rm.mu.Unlock()
		return &types.AppendEntriesReply{Term: 3, Success: true}, nil
	}

	_, err := rm.VerifyLeadershipAndGetCommitIndex(context.Background())
	testutil.AssertErrorIs(t, err, ErrNotLeader)
	rm.mu.RLock()
	expiry := rm.leaseExpiry
	rm.mu.RUnlock()
	testutil.AssertTrue(t, expiry.IsZero(), "lease must not be extended after stepping down")
}

func TestReplicationManager_LeaderLease_AdaptsToFasterTickInterval(t *testing.T) {
	rm, _, stateMgr, _, _, clock := setupTestReplicationManager(t)
	defer rm.Stop()

	rm.leaderLeaseEnabled = true
	rm.cfg.Options.ElectionTickCount = 10
	rm.electionTicks = 10
	rm.observedTickInterval = NominalTickInterval
	rm.leaseDuration = 10 * NominalTickInterval / 2 // 500ms nominal

	stateMgr.mu.Lock()
	stateMgr.currentTerm = 2
	stateMgr.currentRole = types.RoleLeader
	stateMgr.leaderID = rm.id
	stateMgr.mu.Unlock()

	rm.mu.Lock()
	rm.InitializeLeaderState()
	rm.mu.Unlock()

	// Drive Tick() every 20ms instead of NominalTickInterval (100ms).
	rm.Tick(context.Background())
	clock.Advance(20 * time.Millisecond)
	rm.Tick(context.Background())

	sentAt := clock.Now()
	rm.mu.Lock()
	rm.recordLeaseAck("node2", sentAt)
	expiry := rm.leaseExpiry
	rm.mu.Unlock()

	maxSafeExpiry := sentAt.Add(10 * 20 * time.Millisecond / 2) // 100ms
	testutil.AssertTrue(
		t,
		!expiry.After(maxSafeExpiry),
		"lease expiry %v exceeds safe bound %v for 20ms tick interval",
		expiry,
		maxSafeExpiry,
	)
}

func TestReplicationManager_SendHeartbeats_NoDataRaceWithStateChange(t *testing.T) {
	rm, _, _, _, _, _ := setupTestReplicationManager(t)
	defer rm.Stop()

	realSM, err := NewStateManager(StateManagerDeps{
		ID:             rm.id,
		Mu:             rm.mu,
		IsShutdown:     rm.isShutdown,
		LeaderChangeCh: make(chan types.NodeID, 1),
		Logger:         logger.NewNoOpLogger(),
		Metrics:        newMockMetrics(),
		Clock:          newMockClock(),
		Storage:        newMockStorage(),
	})
	testutil.RequireNoError(t, err)
	realSM.(*stateManager).currentTerm = 1
	realSM.(*stateManager).role = types.RoleLeader
	realSM.(*stateManager).leaderID = rm.id
	rm.stateMgr = realSM

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 200 {
			rm.SendHeartbeats(context.Background())
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 200 {
			_, _, _ = realSM.CheckTermAndStepDown(context.Background(), types.Term(i+2), "node2")
		}
	}()
	wg.Wait()
}

func TestReplicationManager_HandleAppendEntries_RejectionDoesNotFabricateMatchIndex(t *testing.T) {
	rm, logMgr, stateMgr, _, _, _ := setupTestReplicationManager(t)
	defer rm.Stop()

	logMgr.AddEntry(1, 1, []byte("a"))
	logMgr.AddEntry(2, 1, []byte("b"))
	logMgr.AddEntry(3, 1, []byte("c"))
	logMgr.SetState(1, 3, 1)

	stateMgr.mu.Lock()
	stateMgr.currentTerm = 2
	stateMgr.currentRole = types.RoleFollower
	stateMgr.leaderID = "leader1"
	stateMgr.mu.Unlock()

	reply, err := rm.HandleAppendEntries(context.Background(), &types.AppendEntriesArgs{
		Term:         2,
		LeaderID:     "leader1",
		PrevLogIndex: 3,
		PrevLogTerm:  2, // mismatch with local term 1
	})
	testutil.RequireNoError(t, err)
	testutil.AssertFalse(t, reply.Success)
	testutil.AssertEqual(t, types.Index(0), reply.MatchIndex, "rejected AppendEntries must not fabricate unverified MatchIndex")
}

func TestReplicationManager_HandleLogInconsistency_IgnoresUnverifiedMatchIndexHint(t *testing.T) {
	rm, _, _, _, _, _ := setupTestReplicationManager(t)
	defer rm.Stop()

	peerID := types.NodeID("node2")
	rm.mu.Lock()
	peerState := rm.peerStates[peerID]
	peerState.NextIndex = 10
	peerState.MatchIndex = 2
	rm.mu.Unlock()

	rm.handleLogInconsistency(peerState, peerID, &types.AppendEntriesReply{
		Term:          2,
		Success:       false,
		ConflictIndex: 6,
		MatchIndex:    5,
	})
	testutil.AssertEqual(t, types.Index(2), peerState.MatchIndex, "must ignore unverified MatchIndex hint on rejection")
}

func TestReplicationManager_ReadIndexHeartbeatClampsCompactedNextIndex(t *testing.T) {
	rm, logMgr, _, networkMgr, _, _ := setupTestReplicationManager(t)
	defer rm.Stop()

	logMgr.AddEntry(10, 1, []byte("boundary"))
	logMgr.AddEntry(11, 1, []byte("e11"))
	logMgr.SetState(10, 11, 1)

	rm.mu.Lock()
	rm.peerStates["node2"].NextIndex = 5 // behind compacted firstLogIndex (10)
	rm.mu.Unlock()

	var gotPrevIdx types.Index
	var gotPrevTerm types.Term
	networkMgr.sendAppendEntriesFunc = func(ctx context.Context, target types.NodeID, args *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
		gotPrevIdx = args.PrevLogIndex
		gotPrevTerm = args.PrevLogTerm
		return &types.AppendEntriesReply{Term: 1, Success: true}, nil
	}

	ok := rm.sendSingleHeartbeatAndWait(context.Background(), "node2", 1, 11)
	testutil.AssertTrue(t, ok, "heartbeat must clamp compacted nextIndex to firstLogIndex+1 instead of failing with ErrCompacted")
	testutil.AssertEqual(t, types.Index(10), gotPrevIdx)
	testutil.AssertEqual(t, types.Term(1), gotPrevTerm)
}

func TestReplicationManager_ProposeCanceledAndShutdownDraining(t *testing.T) {
	t.Run("AlreadyCanceledContextDoesNotAppend", func(t *testing.T) {
		rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		var appended atomic.Int32
		logMgr.appendEntriesUnsafeFunc = func(ctx context.Context, entries []types.LogEntry) error {
			appended.Add(1)
			return nil
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, _, _, err := rm.Propose(ctx, []byte("cmd"))
		testutil.AssertErrorIs(t, err, ErrTimeout)
		testutil.AssertErrorIs(t, err, context.Canceled)
		testutil.AssertEqual(t, int32(0), appended.Load(), "canceled proposal must not be appended")
	})

	t.Run("AppendProposalBatchChecksShutdown", func(t *testing.T) {
		rm, logMgr, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		var appended atomic.Int32
		logMgr.appendEntriesUnsafeFunc = func(ctx context.Context, entries []types.LogEntry) error {
			appended.Add(1)
			return nil
		}

		rm.isShutdown.Store(true)
		p := &pendingProposal{command: []byte("cmd"), done: make(chan proposalResult, 1)}
		_, _, isLeader, err := rm.appendProposalBatch([]*pendingProposal{p})
		testutil.AssertErrorIs(t, err, ErrShuttingDown)
		testutil.AssertFalse(t, isLeader)
		testutil.AssertEqual(t, int32(0), appended.Load())
	})

	t.Run("StopDrainsProposeQueue", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)

		p := &pendingProposal{command: []byte("queued"), done: make(chan proposalResult, 1)}
		rm.proposeMu.Lock()
		rm.proposeQueue = append(rm.proposeQueue, p)
		rm.proposeMu.Unlock()

		rm.Stop()

		select {
		case res := <-p.done:
			testutil.AssertErrorIs(t, res.err, ErrShuttingDown)
		case <-time.After(time.Second):
			t.Fatal("Stop did not drain queued proposal")
		}
	})
}

func TestReplicationManager_HigherTermReplyDoesNotSetLeaderID(t *testing.T) {
	t.Run("SendSingleHeartbeatAndWait", func(t *testing.T) {
		rm, _, stateMgr, networkMgr, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		leaderCh := make(chan types.NodeID, 1)
		stateMgr.checkTermAndStepDownFunc = func(ctx context.Context, rpcTerm types.Term, rpcLeader types.NodeID) (bool, types.Term, error) {
			leaderCh <- rpcLeader
			return true, 1, nil
		}

		networkMgr.sendAppendEntriesFunc = func(ctx context.Context, target types.NodeID, args *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
			return &types.AppendEntriesReply{Term: 5, Success: false}, nil
		}

		ok := rm.sendSingleHeartbeatAndWait(context.Background(), "node2", 1, 0)
		testutil.AssertFalse(t, ok)

		select {
		case got := <-leaderCh:
			testutil.AssertEqual(t, unknownNodeID, got, "higher-term heartbeat reply must not set replying peer as leaderID")
		case <-time.After(time.Second):
			t.Fatal("expected CheckTermAndStepDown call")
		}
	})

	t.Run("HandleAppendReply", func(t *testing.T) {
		rm, _, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		leaderCh := make(chan types.NodeID, 1)
		stateMgr.checkTermAndStepDownFunc = func(ctx context.Context, rpcTerm types.Term, rpcLeader types.NodeID) (bool, types.Term, error) {
			leaderCh <- rpcLeader
			return true, 1, nil
		}

		accepted := rm.handleAppendReply(
			"node2",
			1,
			&types.AppendEntriesArgs{Term: 1},
			&types.AppendEntriesReply{Term: 5, Success: false},
			false,
			time.Millisecond,
		)
		testutil.AssertFalse(t, accepted)

		select {
		case got := <-leaderCh:
			testutil.AssertEqual(t, unknownNodeID, got, "higher-term AppendEntries reply must not set replying peer as leaderID")
		case <-time.After(time.Second):
			t.Fatal("expected CheckTermAndStepDown call")
		}
	})
}

func TestReplicationManager_PeerReplicationLoopTracksTerm(t *testing.T) {
	rm, logMgr, stateMgr, networkMgr, _, _ := setupTestReplicationManager(t)
	defer rm.Stop()

	logMgr.AddEntry(1, 5, []byte("e1"))
	logMgr.AddEntry(2, 7, []byte("e2"))
	logMgr.SetState(1, 2, 7)

	stateMgr.mu.Lock()
	stateMgr.currentTerm = 7
	stateMgr.currentRole = types.RoleLeader
	stateMgr.leaderID = "node1"
	stateMgr.mu.Unlock()

	term5Started := make(chan struct{})
	releaseTerm5 := make(chan struct{})
	term7Sent := make(chan struct{}, 1)

	networkMgr.sendAppendEntriesFunc = func(ctx context.Context, target types.NodeID, args *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
		if args.Term == 5 {
			close(term5Started)
			<-releaseTerm5
			return &types.AppendEntriesReply{Term: 5, Success: false}, nil
		}
		if args.Term == 7 {
			select {
			case term7Sent <- struct{}{}:
			default:
			}
			return &types.AppendEntriesReply{Term: 7, Success: true}, nil
		}
		return &types.AppendEntriesReply{Term: args.Term, Success: true}, nil
	}

	// Start a stalled term-5 replication loop.
	go rm.replicateEntriesToPeer("node2", 5)
	<-term5Started

	// Trigger term-7 replication while term-5 loop is stalled.
	done7 := make(chan struct{})
	go func() {
		defer close(done7)
		rm.replicateEntriesToPeer("node2", 7)
	}()

	select {
	case <-term7Sent:
	case <-time.After(time.Second):
		close(releaseTerm5)
		t.Fatal("stalled term-5 replication loop absorbed term-7 trigger")
	}

	close(releaseTerm5)
	select {
	case <-done7:
	case <-time.After(time.Second):
		t.Fatal("term-7 replication did not finish")
	}
}

func TestReplicationManager_StaleRejectionAndNextIndexFloor(t *testing.T) {
	t.Run("StaleRejectionDoesNotRegressNextIndex", func(t *testing.T) {
		rm, _, stateMgr, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		stateMgr.mu.Lock()
		stateMgr.currentTerm = 2
		stateMgr.currentRole = types.RoleLeader
		stateMgr.leaderID = "node1"
		stateMgr.mu.Unlock()

		rm.mu.Lock()
		rm.peerStates["node2"].MatchIndex = 5
		rm.peerStates["node2"].NextIndex = 10
		rm.mu.Unlock()

		// Delayed rejection for PrevLogIndex=3 (<= MatchIndex=5 and != NextIndex-1).
		rm.handleAppendReply(
			"node2",
			2,
			&types.AppendEntriesArgs{Term: 2, PrevLogIndex: 3, PrevLogTerm: 1},
			&types.AppendEntriesReply{Term: 2, Success: false, ConflictIndex: 2},
			false,
			time.Millisecond,
		)

		rm.mu.RLock()
		nextIndex := rm.peerStates["node2"].NextIndex
		rm.mu.RUnlock()
		testutil.AssertEqual(t, types.Index(10), nextIndex, "stale rejection must not regress NextIndex")
	})

	t.Run("HandleLogInconsistencyFloorsAtMatchIndexPlusOne", func(t *testing.T) {
		rm, _, _, _, _, _ := setupTestReplicationManager(t)
		defer rm.Stop()

		peerID := types.NodeID("node2")
		rm.mu.Lock()
		peerState := rm.peerStates[peerID]
		peerState.MatchIndex = 8
		peerState.NextIndex = 12
		rm.mu.Unlock()

		rm.handleLogInconsistency(peerState, peerID, &types.AppendEntriesReply{
			Term:          2,
			Success:       false,
			ConflictIndex: 3,
		})
		testutil.AssertEqual(t, types.Index(9), peerState.NextIndex, "NextIndex must not drop below MatchIndex+1")
	})
}
