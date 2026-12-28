package raft

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jathurchan/raft/types"
)

type stubTickRaft struct {
	ticks atomic.Int64
}

func (s *stubTickRaft) RequestVote(context.Context, *types.RequestVoteArgs) (*types.RequestVoteReply, error) {
	return &types.RequestVoteReply{}, nil
}
func (s *stubTickRaft) AppendEntries(context.Context, *types.AppendEntriesArgs) (*types.AppendEntriesReply, error) {
	return &types.AppendEntriesReply{}, nil
}
func (s *stubTickRaft) InstallSnapshot(context.Context, *types.InstallSnapshotArgs) (*types.InstallSnapshotReply, error) {
	return &types.InstallSnapshotReply{}, nil
}
func (s *stubTickRaft) SetNetworkManager(NetworkManager) {}
func (s *stubTickRaft) Start() error                     { return nil }
func (s *stubTickRaft) Stop(context.Context) error       { return nil }
func (s *stubTickRaft) Tick(context.Context)             { s.ticks.Add(1) }
func (s *stubTickRaft) Propose(context.Context, []byte) (types.Index, types.Term, bool, error) {
	return 0, 0, false, nil
}
func (s *stubTickRaft) ReadIndex(context.Context) (types.Index, error) { return 0, nil }
func (s *stubTickRaft) Status() types.RaftStatus                       { return types.RaftStatus{} }
func (s *stubTickRaft) GetState() (types.Term, bool)                   { return 0, false }
func (s *stubTickRaft) GetLeaderID() types.NodeID                      { return "" }
func (s *stubTickRaft) GetCommitIndex() types.Index                    { return 0 }
func (s *stubTickRaft) ApplyChannel() <-chan types.ApplyMsg            { return nil }
func (s *stubTickRaft) LeaderChangeChannel() <-chan types.NodeID       { return nil }

func TestMultiRaftEngine_RegistrationAndTicking(t *testing.T) {
	opts := DefaultMultiRaftEngineOptions()
	opts.TickInterval = 10 * time.Millisecond
	opts.WorkerCount = 2
	engine := NewTickManager(opts)

	if err := engine.RegisterGroup("", &stubTickRaft{}); err == nil {
		t.Fatal("expected error for empty group ID")
	}
	if err := engine.RegisterGroup("g1", nil); err == nil {
		t.Fatal("expected error for nil node")
	}

	n1 := &stubTickRaft{}
	n2 := &stubTickRaft{}
	if err := engine.RegisterGroup("g2", n2); err != nil {
		t.Fatalf("RegisterGroup g2 failed: %v", err)
	}
	if err := engine.RegisterGroup("g1", n1); err != nil {
		t.Fatalf("RegisterGroup g1 failed: %v", err)
	}
	if err := engine.RegisterGroup("g1", n1); err == nil {
		t.Fatal("expected error for duplicate group registration")
	}

	if got, ok := engine.GetGroup("g1"); !ok || got != n1 {
		t.Fatalf("GetGroup(g1) mismatch: got %v, ok=%v", got, ok)
	}
	if ids := engine.GroupIDs(); !reflect.DeepEqual(ids, []string{"g1", "g2"}) {
		t.Fatalf("GroupIDs mismatch: got %v, want [g1 g2]", ids)
	}

	// Deterministic synchronous tick.
	engine.TickOnce(context.Background())
	if n1.ticks.Load() != 1 || n2.ticks.Load() != 1 {
		t.Fatalf("expected 1 tick each after TickOnce, got n1=%d n2=%d", n1.ticks.Load(), n2.ticks.Load())
	}

	// Start background ticker and verify both groups keep ticking.
	if err := engine.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if err := engine.Start(); err == nil {
		t.Fatal("expected error on duplicate Start")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if n1.ticks.Load() >= 4 && n2.ticks.Load() >= 4 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if n1.ticks.Load() < 4 || n2.ticks.Load() < 4 {
		t.Fatalf("expected background ticks >= 4, got n1=%d n2=%d", n1.ticks.Load(), n2.ticks.Load())
	}

	engine.UnregisterGroup("g2")
	if _, ok := engine.GetGroup("g2"); ok {
		t.Fatal("expected g2 to be unregistered")
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := engine.Stop(stopCtx); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	// Calling Start after Stop must fail with ErrShuttingDown.
	if err := engine.Start(); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("expected ErrShuttingDown after Stop, got %v", err)
	}
}

type orderedTickRaft struct {
	stubTickRaft
	id     string
	mu     *sync.Mutex
	order  *[]string
	active atomic.Int32
	maxAct atomic.Int32
	delay  time.Duration
}

func (o *orderedTickRaft) Tick(context.Context) {
	cur := o.active.Add(1)
	for {
		prev := o.maxAct.Load()
		if cur <= prev || o.maxAct.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer o.active.Add(-1)

	if o.delay > 0 {
		time.Sleep(o.delay)
	}
	o.ticks.Add(1)
	if o.mu != nil && o.order != nil {
		o.mu.Lock()
		*o.order = append(*o.order, o.id)
		o.mu.Unlock()
	}
}

func TestMultiRaftEngine_ConcurrentStartStop(t *testing.T) {
	for i := 0; i < 50; i++ {
		opts := DefaultMultiRaftEngineOptions()
		opts.TickInterval = time.Millisecond
		opts.WorkerCount = 4
		engine := NewMultiRaftEngine(opts)
		_ = engine.RegisterGroup("g1", &stubTickRaft{})
		_ = engine.RegisterGroup("g2", &stubTickRaft{})

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = engine.Start()
		}()
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := engine.Stop(ctx); err != nil {
				t.Errorf("Stop failed: %v", err)
			}
		}()
		wg.Wait()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_ = engine.Stop(ctx)
		cancel()
	}
}

func TestMultiRaftEngine_NoOverlappingGroupTicks(t *testing.T) {
	opts := DefaultMultiRaftEngineOptions()
	opts.TickInterval = 5 * time.Millisecond
	opts.WorkerCount = 4
	engine := NewMultiRaftEngine(opts)

	slow := &orderedTickRaft{delay: 30 * time.Millisecond}
	fast := &orderedTickRaft{}
	if err := engine.RegisterGroup("slow", slow); err != nil {
		t.Fatalf("RegisterGroup slow failed: %v", err)
	}
	if err := engine.RegisterGroup("fast", fast); err != nil {
		t.Fatalf("RegisterGroup fast failed: %v", err)
	}

	if err := engine.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if slow.ticks.Load() >= 3 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := engine.Stop(stopCtx); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	if slow.ticks.Load() < 3 {
		t.Fatalf("expected slow node to tick >= 3 times, got %d", slow.ticks.Load())
	}
	if slow.maxAct.Load() > 1 {
		t.Fatalf("expected no overlapping ticks for slow node, max concurrent=%d", slow.maxAct.Load())
	}
}

func TestMultiRaftEngine_TickOnceDeterministicAndContextAware(t *testing.T) {
	engine := NewMultiRaftEngine(DefaultMultiRaftEngineOptions())
	var mu sync.Mutex
	var order []string
	for _, id := range []string{"c", "a", "b"} {
		if err := engine.RegisterGroup(id, &orderedTickRaft{id: id, mu: &mu, order: &order}); err != nil {
			t.Fatalf("RegisterGroup %s failed: %v", id, err)
		}
	}

	engine.TickOnce(context.Background())
	want := []string{"a", "b", "c"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("TickOnce order mismatch: got %v, want %v", order, want)
	}

	order = nil
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	engine.TickOnce(ctx)
	if len(order) != 0 {
		t.Fatalf("expected canceled TickOnce to skip ticks, got %v", order)
	}
}
