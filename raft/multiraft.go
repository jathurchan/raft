package raft

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jathurchan/raft/logger"
)

// MultiRaftEngineOptions configures a MultiRaftEngine (TickManager).
type MultiRaftEngineOptions struct {
	// TickInterval is the interval between ticks across all registered Raft groups.
	// Defaults to NominalTickInterval (100ms) if <= 0.
	TickInterval time.Duration

	// WorkerCount is the size of the bounded worker pool used to tick groups in parallel.
	// Defaults to runtime.GOMAXPROCS(0) if <= 0.
	WorkerCount int

	// Logger is used for engine lifecycle and error logging.
	// Defaults to a no-op logger if nil.
	Logger logger.Logger
}

// DefaultMultiRaftEngineOptions returns the default options for MultiRaftEngine.
func DefaultMultiRaftEngineOptions() MultiRaftEngineOptions {
	return MultiRaftEngineOptions{
		TickInterval: NominalTickInterval,
		WorkerCount:  runtime.GOMAXPROCS(0),
		Logger:       logger.NewNoOpLogger(),
	}
}

// MultiRaftEngine drives multiple Raft groups from a single ticker goroutine,
// fanning out Tick() calls across a bounded worker pool sized to runtime.GOMAXPROCS(0).
type MultiRaftEngine struct {
	opts MultiRaftEngineOptions

	mu     sync.RWMutex
	groups map[string]Raft

	lifecycleMu  sync.Mutex
	started      atomic.Bool
	stopped      atomic.Bool
	stopCh       chan struct{}
	stopOnce     sync.Once
	waitOnce     sync.Once
	allStoppedCh chan struct{}
	wg           sync.WaitGroup
}

type tickBatch struct {
	nodes []Raft
	wg    *sync.WaitGroup
}

// TickManager is an alias for MultiRaftEngine.
type TickManager = MultiRaftEngine

// NewMultiRaftEngine creates a new MultiRaftEngine with the given options.
func NewMultiRaftEngine(opts MultiRaftEngineOptions) *MultiRaftEngine {
	if opts.TickInterval <= 0 {
		opts.TickInterval = NominalTickInterval
	}
	if opts.WorkerCount <= 0 {
		opts.WorkerCount = runtime.GOMAXPROCS(0)
		if opts.WorkerCount <= 0 {
			opts.WorkerCount = 1
		}
	}
	if opts.Logger == nil {
		opts.Logger = logger.NewNoOpLogger()
	}

	return &MultiRaftEngine{
		opts:         opts,
		groups:       make(map[string]Raft),
		stopCh:       make(chan struct{}),
		allStoppedCh: make(chan struct{}),
	}
}

// NewTickManager creates a new TickManager (alias for NewMultiRaftEngine).
func NewTickManager(opts MultiRaftEngineOptions) *TickManager {
	return NewMultiRaftEngine(opts)
}

// RegisterGroup registers a Raft instance under the given groupID.
func (e *MultiRaftEngine) RegisterGroup(groupID string, node Raft) error {
	if groupID == "" {
		return errors.New("group ID cannot be empty")
	}
	if node == nil {
		return errors.New("raft node cannot be nil")
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if _, exists := e.groups[groupID]; exists {
		return fmt.Errorf("group %q is already registered", groupID)
	}
	e.groups[groupID] = node
	return nil
}

// UnregisterGroup removes a Raft instance from the engine.
func (e *MultiRaftEngine) UnregisterGroup(groupID string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.groups, groupID)
}

// GetGroup returns the Raft instance registered for groupID, if any.
func (e *MultiRaftEngine) GetGroup(groupID string) (Raft, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	node, ok := e.groups[groupID]
	return node, ok
}

// GroupIDs returns a sorted slice of all currently registered group IDs.
func (e *MultiRaftEngine) GroupIDs() []string {
	e.mu.RLock()
	defer e.mu.RUnlock()

	ids := make([]string, 0, len(e.groups))
	for id := range e.groups {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// Start launches the single shared ticker goroutine and its bounded worker pool.
func (e *MultiRaftEngine) Start() error {
	e.lifecycleMu.Lock()
	defer e.lifecycleMu.Unlock()

	if e.stopped.Load() {
		return ErrShuttingDown
	}
	if !e.started.CompareAndSwap(false, true) {
		return errors.New("multi-raft engine already started")
	}

	workerCount := e.opts.WorkerCount
	workCh := make(chan tickBatch, workerCount)

	for i := 0; i < workerCount; i++ {
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			for item := range workCh {
				func() {
					defer item.wg.Done()
					for _, node := range item.nodes {
						select {
						case <-e.stopCh:
							return
						default:
						}
						node.Tick(context.Background())
					}
				}()
			}
		}()
	}

	e.wg.Add(1)
	go e.runTicker(workCh, workerCount)

	e.opts.Logger.Infow("MultiRaftEngine started",
		"tick_interval", e.opts.TickInterval,
		"worker_count", workerCount,
	)
	return nil
}

func (e *MultiRaftEngine) runTicker(workCh chan<- tickBatch, workerCount int) {
	defer func() {
		close(workCh)
		e.wg.Done()
	}()

	ticker := time.NewTicker(e.opts.TickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-e.stopCh:
			return
		case <-ticker.C:
			nodes := e.snapshotNodesSorted()
			if len(nodes) == 0 {
				continue
			}

			// Partition nodes across up to workerCount shards.
			shards := min(workerCount, len(nodes))
			buckets := make([][]Raft, shards)
			for i, n := range nodes {
				b := i % shards
				buckets[b] = append(buckets[b], n)
			}

			var waveWg sync.WaitGroup
			for _, bucket := range buckets {
				waveWg.Add(1)
				select {
				case workCh <- tickBatch{nodes: bucket, wg: &waveWg}:
				case <-e.stopCh:
					waveWg.Done()
					waveWg.Wait()
					return
				}
			}

			// Wait for the current wave to complete before starting the next so a
			// single Raft group is never ticked concurrently or back-to-back.
			waveWg.Wait()
			select {
			case <-e.stopCh:
				return
			default:
			}
		}
	}
}

// TickOnce synchronously ticks all registered groups once in sorted group ID order.
// Useful for deterministic testing.
func (e *MultiRaftEngine) TickOnce(ctx context.Context) {
	nodes := e.snapshotNodesSorted()
	for _, n := range nodes {
		if ctx.Err() != nil {
			return
		}
		n.Tick(ctx)
	}
}

func (e *MultiRaftEngine) snapshotNodesSorted() []Raft {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if len(e.groups) == 0 {
		return nil
	}
	ids := make([]string, 0, len(e.groups))
	for id := range e.groups {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	nodes := make([]Raft, len(ids))
	for i, id := range ids {
		nodes[i] = e.groups[id]
	}
	return nodes
}

// Stop gracefully shuts down the ticker goroutine and waits for workers to finish.
func (e *MultiRaftEngine) Stop(ctx context.Context) error {
	e.lifecycleMu.Lock()
	e.stopped.Store(true)
	if !e.started.Load() {
		e.lifecycleMu.Unlock()
		return nil
	}

	e.stopOnce.Do(func() {
		close(e.stopCh)
	})

	e.waitOnce.Do(func() {
		go func() {
			e.wg.Wait()
			close(e.allStoppedCh)
		}()
	})
	e.lifecycleMu.Unlock()

	select {
	case <-e.allStoppedCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
