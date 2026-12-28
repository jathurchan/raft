package raft

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jathurchan/raft/logger"
	"github.com/jathurchan/raft/raft/proto"
	"github.com/jathurchan/raft/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

// NetworkManager represents the RPC communication layer between Raft peers.
//
// It handles connection management, serialization, context cancellation,
// and efficient transfer of large payloads (e.g., snapshots).
//
// Peer membership is fixed at construction. Configuration must be provided
// at initialization, not via methods like Start.
//
// Implementations must be safe for concurrent use.
type NetworkManager interface {
	// Start activates the network layer and begins listening for peer RPCs.
	// Must succeed before participating in Raft consensus.
	Start() error

	// Stop gracefully shuts down the network layer, closes connections,
	// and releases resources. Blocks until shutdown completes.
	Stop() error

	// SendRequestVote sends a RequestVote RPC to a target peer.
	SendRequestVote(
		ctx context.Context,
		target types.NodeID,
		args *types.RequestVoteArgs,
	) (*types.RequestVoteReply, error)

	// SendAppendEntries sends an AppendEntries RPC (log replication or heartbeat) to a target peer.
	SendAppendEntries(
		ctx context.Context,
		target types.NodeID,
		args *types.AppendEntriesArgs,
	) (*types.AppendEntriesReply, error)

	// SendInstallSnapshot efficiently streams or chunks snapshot data to a target peer.
	SendInstallSnapshot(
		ctx context.Context,
		target types.NodeID,
		args *types.InstallSnapshotArgs,
	) (*types.InstallSnapshotReply, error)

	// PeerStatus returns health and connection info for a known peer.
	PeerStatus(peer types.NodeID) (types.PeerConnectionStatus, error)

	// LocalAddr returns the local address (e.g., "host:port") or empty string if unavailable.
	LocalAddr() string

	// ResetConnection explicitly closes and re-establishes the connection to a peer.
	// This is useful when the connection is suspected to be in a bad state.
	ResetConnection(ctx context.Context, peerID types.NodeID) error
}

// gRPCNetworkManager implements the NetworkManager interface using gRPC
// for Raft peer-to-peer communication. It manages server lifecycle,
// client connections to peers, and marshaling/unmarshaling of RPC messages.
type gRPCNetworkManager struct {
	mu         sync.RWMutex // Protects access to peerClients map
	isShutdown *atomic.Bool // Flag indicating if the manager is shutting down

	id         types.NodeID // ID of the local node
	localAddr  string       // Address the local gRPC server listens on
	rpcHandler RPCHandler   // Handler for incoming Raft RPCs (single-group mode)

	multiGroup    bool
	groupMu       sync.RWMutex
	groupHandlers map[string]RPCHandler

	logger  logger.Logger
	metrics Metrics
	clock   Clock

	opts GRPCNetworkManagerOptions

	peers       map[types.NodeID]PeerConfig      // Static configuration of peers
	peerClients map[types.NodeID]*peerConnection // Active connections to peers
	server      *grpc.Server                     // The gRPC server instance
	listener    net.Listener                     // Network listener for the server

	serverStarted atomic.Bool   // Tracks if Serve() has been called
	serverReady   chan struct{} // Signals when the server goroutine is ready
	stopOnce      sync.Once     // Ensures Stop logic runs only once
}

// peerConnection encapsulates the state for a gRPC connection to a single Raft peer.
type peerConnection struct {
	mu         sync.Mutex // Protects conn, client, gen, lastError, and lastActive
	id         types.NodeID
	addr       string
	client     proto.RaftClient
	conn       *grpc.ClientConn
	gen        uint64
	pendingOps atomic.Int32
	lastError  error
	lastActive time.Time
	connected  atomic.Bool
}

// hasConn reports whether a gRPC connection exists. A failed RPC leaves it in place,
// since gRPC reconnects by itself and closing it would cancel other RPCs.
func (c *peerConnection) hasConn() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn != nil
}

// rpcClient returns the current gRPC client and connection generation, which a reconnect can replace.
func (c *peerConnection) rpcClient() (proto.RaftClient, uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.client, c.gen
}

// recordSuccess marks the connection healthy after a successful RPC for the matching generation.
func (c *peerConnection) recordSuccess(now time.Time, gen uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gen != gen {
		return
	}
	c.lastActive = now
	c.lastError = nil
	c.connected.Store(true)
}

// recordFailure marks the connection unhealthy after a transport failure for the matching generation.
func (c *peerConnection) recordFailure(err error, gen uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gen != gen {
		return
	}
	c.lastError = err
	c.connected.Store(false)
}

// isTransportError reports whether err indicates a peer/transport issue rather than a
// group-level application or routing error.
func isTransportError(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return true
	}
	switch st.Code() {
	case codes.NotFound, codes.InvalidArgument, codes.FailedPrecondition, codes.AlreadyExists:
		return false
	default:
		return true
	}
}

// GRPCNetworkManagerOptions configures a gRPCNetworkManager.
type GRPCNetworkManagerOptions struct {
	MaxRecvMsgSize     int           // Maximum gRPC receive message size in bytes
	MaxSendMsgSize     int           // Maximum gRPC send message size in bytes
	DialTimeout        time.Duration // Timeout for establishing a connection to a peer
	ServerStartTimeout time.Duration // Max time to wait for the gRPC server to start listening
	KeepaliveTime      time.Duration // Client/Server: Ping interval when idle
	KeepaliveTimeout   time.Duration // Client/Server: Timeout for waiting for ping ack

	ServerMaxConnectionIdle     time.Duration // Server: Max duration a connection can be idle before closing
	ServerMaxConnectionAge      time.Duration // Server: Max duration a connection may exist before graceful close
	ServerMaxConnectionAgeGrace time.Duration // Server: Time to allow RPCs to complete after graceful close signal
}

// DefaultGRPCNetworkManagerOptions provides reasonable default configuration values
// using constants defined in constants.go.
func DefaultGRPCNetworkManagerOptions() GRPCNetworkManagerOptions {
	return GRPCNetworkManagerOptions{
		MaxRecvMsgSize:              DefaultMaxRecvMsgSize,
		MaxSendMsgSize:              DefaultMaxSendMsgSize,
		DialTimeout:                 DefaultDialTimeout,
		ServerStartTimeout:          DefaultServerStartTimeout,
		KeepaliveTime:               DefaultKeepaliveTime,
		KeepaliveTimeout:            DefaultKeepaliveTimeout,
		ServerMaxConnectionIdle:     DefaultServerMaxConnectionIdle,
		ServerMaxConnectionAge:      DefaultServerMaxConnectionAge,
		ServerMaxConnectionAgeGrace: DefaultServerMaxConnectionAgeGrace,
	}
}

// NewGRPCNetworkManager creates a new GRPCNetworkManager.
func NewGRPCNetworkManager(
	id types.NodeID,
	addr string,
	peers map[types.NodeID]PeerConfig,
	rpcHandler RPCHandler,
	isShutdown *atomic.Bool,
	logger logger.Logger,
	metrics Metrics,
	clock Clock,
	opts GRPCNetworkManagerOptions,
) (*gRPCNetworkManager, error) {
	if rpcHandler == nil {
		return nil, errors.New("RPC handler cannot be nil")
	}
	return newGRPCNetworkManagerInternal(
		id,
		addr,
		peers,
		rpcHandler,
		false,
		isShutdown,
		logger,
		metrics,
		clock,
		opts,
	)
}

// MultiGroupNetworkManager multiplexes multiple Raft groups over a single gRPC server
// and a shared pool of peer gRPC connections.
type MultiGroupNetworkManager struct {
	*gRPCNetworkManager
}

// NewMultiGroupGRPCNetworkManager creates a new MultiGroupNetworkManager that listens on a single
// gRPC port, shares a single grpc.ClientConn pool per peer, and demultiplexes incoming RPCs
// by group_id.
func NewMultiGroupGRPCNetworkManager(
	id types.NodeID,
	listenAddr string,
	peers map[types.NodeID]PeerConfig,
	isShutdown *atomic.Bool,
	lg logger.Logger,
	metrics Metrics,
	clock Clock,
	opts GRPCNetworkManagerOptions,
) (*MultiGroupNetworkManager, error) {
	nm, err := newGRPCNetworkManagerInternal(
		id,
		listenAddr,
		peers,
		nil,
		true,
		isShutdown,
		lg,
		metrics,
		clock,
		opts,
	)
	if err != nil {
		return nil, err
	}
	return &MultiGroupNetworkManager{gRPCNetworkManager: nm}, nil
}

func newGRPCNetworkManagerInternal(
	id types.NodeID,
	addr string,
	peers map[types.NodeID]PeerConfig,
	rpcHandler RPCHandler,
	multiGroup bool,
	isShutdown *atomic.Bool,
	logger logger.Logger,
	metrics Metrics,
	clock Clock,
	opts GRPCNetworkManagerOptions,
) (*gRPCNetworkManager, error) {
	if id == "" {
		return nil, errors.New("node ID cannot be empty")
	}
	if addr == "" {
		return nil, errors.New("local address cannot be empty")
	}
	if isShutdown == nil {
		return nil, errors.New("shutdown flag cannot be nil")
	}
	if logger == nil {
		return nil, errors.New("logger cannot be nil")
	}
	if metrics == nil {
		metrics = NewNoOpMetrics()
		logger.Warnw("No metrics implementation provided, using no-op metrics.")
	}
	if clock == nil {
		return nil, errors.New("clock cannot be nil")
	}
	peersCopy := make(map[types.NodeID]PeerConfig, len(peers))
	for peerID, peerCfg := range peers {
		if peerID == "" {
			return nil, errors.New("peer ID cannot be empty")
		}
		if peerCfg.Address == "" {
			return nil, fmt.Errorf("address for peer %s cannot be empty", peerID)
		}
		if peerID == id && peerCfg.Address != addr {
			logger.Warnw(
				"Peer configuration for self has different address",
				"self_id",
				id,
				"configured_addr",
				peerCfg.Address,
				"local_addr",
				addr,
			)
		}
		peersCopy[peerID] = peerCfg
	}

	defaults := DefaultGRPCNetworkManagerOptions()
	if opts.MaxRecvMsgSize <= 0 {
		opts.MaxRecvMsgSize = defaults.MaxRecvMsgSize
	}
	if opts.MaxSendMsgSize <= 0 {
		opts.MaxSendMsgSize = defaults.MaxSendMsgSize
	}
	if opts.DialTimeout <= 0 {
		opts.DialTimeout = defaults.DialTimeout
	}
	if opts.ServerStartTimeout <= 0 {
		opts.ServerStartTimeout = defaults.ServerStartTimeout
	}
	if opts.KeepaliveTime <= 0 {
		opts.KeepaliveTime = defaults.KeepaliveTime
	}
	if opts.KeepaliveTimeout <= 0 {
		opts.KeepaliveTimeout = defaults.KeepaliveTimeout
	}
	if opts.ServerMaxConnectionIdle <= 0 {
		opts.ServerMaxConnectionIdle = defaults.ServerMaxConnectionIdle
	}
	if opts.ServerMaxConnectionAge <= 0 {
		opts.ServerMaxConnectionAge = defaults.ServerMaxConnectionAge
	}
	if opts.ServerMaxConnectionAgeGrace <= 0 {
		opts.ServerMaxConnectionAgeGrace = defaults.ServerMaxConnectionAgeGrace
	}

	serverKeepaliveParams := keepalive.ServerParameters{
		MaxConnectionIdle:     opts.ServerMaxConnectionIdle,
		MaxConnectionAge:      opts.ServerMaxConnectionAge,
		MaxConnectionAgeGrace: opts.ServerMaxConnectionAgeGrace,
		Time:                  opts.KeepaliveTime,
		Timeout:               opts.KeepaliveTimeout,
	}
	minClientPingInterval := max(opts.KeepaliveTime/2, time.Second)
	enforcementPolicy := keepalive.EnforcementPolicy{
		MinTime:             minClientPingInterval, // Disallow pings more frequent than roughly half the keepalive time
		PermitWithoutStream: true,                  // Allow pings even when there are no active streams
	}

	server := grpc.NewServer(
		grpc.KeepaliveParams(serverKeepaliveParams),
		grpc.KeepaliveEnforcementPolicy(enforcementPolicy),
		grpc.MaxRecvMsgSize(opts.MaxRecvMsgSize),
		grpc.MaxSendMsgSize(opts.MaxSendMsgSize),
	)

	nm := &gRPCNetworkManager{
		id:            id,
		localAddr:     addr,
		rpcHandler:    rpcHandler,
		multiGroup:    multiGroup,
		groupHandlers: make(map[string]RPCHandler),
		isShutdown:    isShutdown,
		logger:        logger.WithComponent("network"),
		metrics:       metrics,
		clock:         clock,
		opts:          opts,
		peers:         peersCopy,
		peerClients:   make(map[types.NodeID]*peerConnection),
		server:        server,
		serverReady:   make(chan struct{}),
	}

	proto.RegisterRaftServer(server, &grpcServerHandler{
		nm:         nm,
		rpcHandler: rpcHandler,
		logger:     logger.WithComponent("grpc-server"),
	})

	nm.logger.Infow("gRPC Network Manager created", "id", id, "address", addr, "multi_group", multiGroup, "options", opts)
	return nm, nil
}

// RegisterGroup registers an RPCHandler (such as a raft.Raft instance) for the given groupID.
func (nm *gRPCNetworkManager) RegisterGroup(groupID string, handler RPCHandler) error {
	if groupID == "" {
		return errors.New("group ID cannot be empty")
	}
	if handler == nil {
		return errors.New("RPC handler cannot be nil")
	}

	nm.groupMu.Lock()
	defer nm.groupMu.Unlock()

	if _, exists := nm.groupHandlers[groupID]; exists {
		return fmt.Errorf("group %q is already registered", groupID)
	}
	nm.groupHandlers[groupID] = handler
	return nil
}

// UnregisterGroup removes the RPCHandler for the given groupID.
func (nm *gRPCNetworkManager) UnregisterGroup(groupID string) {
	nm.groupMu.Lock()
	defer nm.groupMu.Unlock()
	delete(nm.groupHandlers, groupID)
}

// ForGroup returns a per-group NetworkManager adapter that stamps groupID on outgoing RPCs.
func (nm *gRPCNetworkManager) ForGroup(groupID string) NetworkManager {
	if groupID == "" {
		panic("raft: ForGroup requires a non-empty groupID")
	}
	return &groupNetworkManager{
		nm:      nm,
		groupID: groupID,
	}
}

type groupNetworkManager struct {
	nm      *gRPCNetworkManager
	groupID string
}

func (g *groupNetworkManager) Start() error {
	return nil
}

func (g *groupNetworkManager) Stop() error {
	return nil
}

func (g *groupNetworkManager) SendRequestVote(
	ctx context.Context,
	target types.NodeID,
	args *types.RequestVoteArgs,
) (*types.RequestVoteReply, error) {
	return g.nm.sendRequestVoteWithGroup(ctx, target, g.groupID, args)
}

func (g *groupNetworkManager) SendAppendEntries(
	ctx context.Context,
	target types.NodeID,
	args *types.AppendEntriesArgs,
) (*types.AppendEntriesReply, error) {
	return g.nm.sendAppendEntriesWithGroup(ctx, target, g.groupID, args)
}

func (g *groupNetworkManager) SendInstallSnapshot(
	ctx context.Context,
	target types.NodeID,
	args *types.InstallSnapshotArgs,
) (*types.InstallSnapshotReply, error) {
	return g.nm.sendInstallSnapshotWithGroup(ctx, target, g.groupID, args)
}

func (g *groupNetworkManager) PeerStatus(peer types.NodeID) (types.PeerConnectionStatus, error) {
	return g.nm.PeerStatus(peer)
}

func (g *groupNetworkManager) LocalAddr() string {
	return g.nm.LocalAddr()
}

func (g *groupNetworkManager) ResetConnection(_ context.Context, _ types.NodeID) error {
	if g.nm.isShutdown.Load() {
		return ErrShuttingDown
	}
	// No-op: the shared peer connection is owned by MultiGroupNetworkManager.
	return nil
}

// Start initializes the network manager by starting its local gRPC server.
func (nm *gRPCNetworkManager) Start() error {
	nm.logger.Infow("Starting gRPC network manager", "address", nm.localAddr)

	if nm.isShutdown.Load() {
		nm.logger.Warnw("Start called but manager is shut down")
		return ErrShuttingDown
	}

	if !nm.serverStarted.CompareAndSwap(false, true) {
		nm.logger.Warnw("Start called but server already started")
		return nil
	}

	nm.mu.Lock()
	l := nm.listener
	nm.mu.Unlock()
	if l == nil {
		var err error
		l, err = net.Listen("tcp", nm.localAddr)
		if err != nil {
			nm.serverStarted.Store(false)
			nm.logger.Errorw(
				"Failed to listen on local address",
				"address",
				nm.localAddr,
				"error",
				err,
			)
			return fmt.Errorf("failed to listen on %s: %w", nm.localAddr, err)
		}
		nm.mu.Lock()
		nm.listener = l
		nm.mu.Unlock()
	}

	actualAddr := l.Addr().String()
	nm.logger.Infow("gRPC server listener started", "address", actualAddr)

	go func() {
		nm.logger.Infow("gRPC server starting to serve requests", "address", actualAddr)
		close(nm.serverReady)

		if err := nm.server.Serve(l); err != nil {
			if !nm.isShutdown.Load() && !errors.Is(err, grpc.ErrServerStopped) &&
				!errors.Is(err, net.ErrClosed) {
				nm.logger.Errorw(
					"gRPC server encountered an error",
					"address", actualAddr,
					"error", err,
				)
			} else {
				nm.logger.Infow("gRPC server stopped serving", "address", actualAddr)
			}
		}
	}()

	select {
	case <-nm.serverReady:
		nm.logger.Infow("gRPC server goroutine is running", "address", actualAddr)
	case <-nm.clock.After(nm.opts.ServerStartTimeout):
		_ = l.Close()
		return fmt.Errorf(
			"timeout waiting for gRPC server to start listening after %v",
			nm.opts.ServerStartTimeout,
		)
	}

	nm.logger.Infow("Network manager's server started successfully", "self_id", nm.id)
	return nil
}

// Stop gracefully shuts down the network manager.
func (nm *gRPCNetworkManager) Stop() error {
	err := fmt.Errorf("stop already called")
	nm.stopOnce.Do(func() {
		err = nm.stopInternal()
	})
	return err
}

func (nm *gRPCNetworkManager) stopInternal() error {
	nm.logger.Infow("Stopping network manager...")

	if !nm.isShutdown.Load() {
		nm.logger.Warnw("Stop called but isShutdown flag was not set; setting it now.")
		nm.isShutdown.Store(true)
	}

	nm.mu.RLock()
	l := nm.listener
	nm.mu.RUnlock()
	if l != nil {
		addr := l.Addr().String()
		nm.logger.Debugw("Closing server listener", "address", addr)
		if cerr := l.Close(); cerr != nil && !errors.Is(cerr, net.ErrClosed) {
			nm.logger.Warnw("Error closing listener", "address", addr, "error", cerr)
		}
	}

	type peerConnToClose struct {
		peerID types.NodeID
		conn   *grpc.ClientConn
	}

	nm.mu.Lock()
	connsToClose := make([]peerConnToClose, 0, len(nm.peerClients))
	for peerID, pc := range nm.peerClients {
		if pc == nil {
			continue
		}
		pc.mu.Lock()
		conn := pc.conn
		pc.conn = nil
		pc.connected.Store(false)
		pc.mu.Unlock()
		if conn != nil {
			connsToClose = append(connsToClose, peerConnToClose{peerID: peerID, conn: conn})
		}
	}
	nm.mu.Unlock()

	var wg sync.WaitGroup
	for _, item := range connsToClose {
		wg.Add(1)
		go func(peerID types.NodeID, conn *grpc.ClientConn) {
			defer wg.Done()
			nm.logger.Debugw("Closing client connection to peer", "peer_id", peerID)
			if cerr := conn.Close(); cerr != nil {
				nm.logger.Warnw(
					"Error closing connection to peer",
					"peer_id",
					peerID,
					"error",
					cerr,
				)
			}
		}(item.peerID, item.conn)
	}
	wg.Wait()
	nm.logger.Debugw("Finished closing client connections")

	if nm.server != nil && nm.serverStarted.Load() {
		nm.logger.Debugw("Initiating graceful stop of gRPC server")
		nm.server.GracefulStop() // Waits for active RPCs
		nm.logger.Debugw("gRPC server gracefully stopped")
	}

	nm.logger.Infow("Network manager stopped")
	return nil
}

// SendRequestVote sends a RequestVote RPC to a target peer.
func (nm *gRPCNetworkManager) SendRequestVote(
	ctx context.Context,
	target types.NodeID,
	args *types.RequestVoteArgs,
) (*types.RequestVoteReply, error) {
	return nm.sendRequestVoteWithGroup(ctx, target, "", args)
}

func (nm *gRPCNetworkManager) sendRequestVoteWithGroup(
	ctx context.Context,
	target types.NodeID,
	groupID string,
	args *types.RequestVoteArgs,
) (*types.RequestVoteReply, error) {
	if nm.isShutdown.Load() {
		return nil, ErrShuttingDown
	}

	client, err := nm.getOrCreatePeerClient(ctx, target)
	if err != nil {
		return nil, fmt.Errorf("SendRequestVote: failed to get client for peer %s: %w", target, err)
	}

	startTime := nm.clock.Now()
	client.pendingOps.Add(1)
	defer client.pendingOps.Add(-1)

	req := &proto.RequestVoteRequest{
		Term:         uint64(args.Term),
		CandidateId:  string(args.CandidateID),
		LastLogIndex: uint64(args.LastLogIndex),
		LastLogTerm:  uint64(args.LastLogTerm),
		IsPreVote:    args.IsPreVote,
		GroupId:      groupID,
	}

	nm.logger.Debugw(
		"Sending RequestVote RPC",
		"group_id",
		groupID,
		"target",
		target,
		"term",
		args.Term,
		"is_prevote",
		args.IsPreVote,
	)

	rpcClient, gen := client.rpcClient()
	resp, err := rpcClient.RequestVote(ctx, req)
	latency := nm.clock.Since(startTime)
	nm.metrics.ObserveHistogram(
		"grpc_client_rpc_latency_seconds",
		latency.Seconds(),
		"rpc",
		"RequestVote",
		"peer_id",
		string(target),
	)

	if err != nil {
		nm.logger.Debugw(
			"RequestVote RPC failed",
			"group_id",
			groupID,
			"target",
			target,
			"term",
			args.Term,
			"error",
			err,
			"latency",
			latency,
		)
		if isTransportError(err) {
			client.recordFailure(err, gen)
		}
		nm.metrics.IncCounter(
			"grpc_client_rpc_failures_total",
			"rpc",
			"RequestVote",
			"peer_id",
			string(target),
		)
		return nil, formatGRPCError(err)
	}

	client.recordSuccess(nm.clock.Now(), gen)

	reply := &types.RequestVoteReply{
		Term:        types.Term(resp.Term),
		VoteGranted: resp.VoteGranted,
	}

	nm.logger.Debugw(
		"RequestVote RPC succeeded",
		"target",
		target,
		"term",
		args.Term,
		"vote_granted",
		reply.VoteGranted,
		"reply_term",
		reply.Term,
		"latency",
		latency,
	)
	nm.metrics.IncCounter(
		"grpc_client_rpc_success_total",
		"rpc",
		"RequestVote",
		"peer_id",
		string(target),
	)

	return reply, nil
}

// SendAppendEntries sends an AppendEntries RPC to a target peer.
func (nm *gRPCNetworkManager) SendAppendEntries(
	ctx context.Context,
	target types.NodeID,
	args *types.AppendEntriesArgs,
) (*types.AppendEntriesReply, error) {
	return nm.sendAppendEntriesWithGroup(ctx, target, "", args)
}

func (nm *gRPCNetworkManager) sendAppendEntriesWithGroup(
	ctx context.Context,
	target types.NodeID,
	groupID string,
	args *types.AppendEntriesArgs,
) (*types.AppendEntriesReply, error) {
	if nm.isShutdown.Load() {
		return nil, ErrShuttingDown
	}

	client, err := nm.getOrCreatePeerClient(ctx, target)
	if err != nil {
		return nil, fmt.Errorf(
			"SendAppendEntries: failed to get client for peer %s: %w",
			target,
			err,
		)
	}

	startTime := nm.clock.Now()
	client.pendingOps.Add(1)
	defer client.pendingOps.Add(-1)

	isHeartbeat := len(args.Entries) == 0
	rpcType := "AppendEntries"
	if isHeartbeat {
		rpcType = "Heartbeat"
	}

	entries := make([]*proto.LogEntry, len(args.Entries))
	var totalDataSize int64
	for i, entry := range args.Entries {
		entries[i] = &proto.LogEntry{
			Term:    uint64(entry.Term),
			Index:   uint64(entry.Index),
			Command: entry.Command,
		}
		totalDataSize += int64(len(entry.Command))
	}

	req := &proto.AppendEntriesRequest{
		Term:         uint64(args.Term),
		LeaderId:     string(args.LeaderID),
		PrevLogIndex: uint64(args.PrevLogIndex),
		PrevLogTerm:  uint64(args.PrevLogTerm),
		Entries:      entries,
		LeaderCommit: uint64(args.LeaderCommit),
		GroupId:      groupID,
	}

	if !isHeartbeat {
		nm.logger.Debugw(
			"Sending AppendEntries RPC",
			"group_id",
			groupID,
			"target",
			target,
			"term",
			args.Term,
			"entries_count",
			len(args.Entries),
			"prev_idx",
			args.PrevLogIndex,
			"prev_term",
			args.PrevLogTerm,
		)
	} else {
		nm.logger.Debugw("Sending Heartbeat", "group_id", groupID, "target", target, "term", args.Term, "prev_idx", args.PrevLogIndex, "prev_term", args.PrevLogTerm)
	}

	rpcClient, gen := client.rpcClient()
	resp, err := rpcClient.AppendEntries(ctx, req)
	latency := nm.clock.Since(startTime)
	nm.metrics.ObserveHistogram(
		"grpc_client_rpc_latency_seconds",
		latency.Seconds(),
		"rpc",
		rpcType,
		"peer_id",
		string(target),
	)

	if err != nil {
		logLevel := nm.logger.Debugw
		if !isHeartbeat {
			logLevel = nm.logger.Warnw
		}
		logLevel(
			rpcType+" RPC failed",
			"group_id",
			groupID,
			"target",
			target,
			"term",
			args.Term,
			"error",
			err,
			"latency",
			latency,
		)
		if isTransportError(err) {
			client.recordFailure(err, gen)
		}
		nm.metrics.IncCounter(
			"grpc_client_rpc_failures_total",
			"rpc",
			rpcType,
			"peer_id",
			string(target),
		)
		return nil, formatGRPCError(err)
	}

	client.recordSuccess(nm.clock.Now(), gen)

	reply := &types.AppendEntriesReply{
		Term:          types.Term(resp.Term),
		Success:       resp.Success,
		ConflictIndex: types.Index(resp.ConflictIndex),
		ConflictTerm:  types.Term(resp.ConflictTerm),
		MatchIndex:    types.Index(resp.MatchIndex),
	}

	logFields := []any{
		"target", target, "reply_term", reply.Term, "success", reply.Success, "latency", latency,
	}
	if !isHeartbeat || !reply.Success {
		logFields = append(
			logFields,
			"term",
			args.Term,
			"entries_count",
			len(args.Entries),
			"reply_conflict_idx",
			reply.ConflictIndex,
			"reply_conflict_term",
			reply.ConflictTerm,
			"reply_match_idx",
			reply.MatchIndex,
		)
		nm.logger.Debugw(rpcType+" RPC response", logFields...)
	} else {
		nm.logger.Debugw(rpcType+" successful", logFields...)
	}
	nm.metrics.IncCounter(
		"grpc_client_rpc_success_total",
		"rpc",
		rpcType,
		"peer_id",
		string(target),
	)
	if !isHeartbeat {
		nm.metrics.AddCounter(
			"grpc_client_sent_bytes_total",
			float64(totalDataSize),
			"rpc",
			rpcType,
			"peer_id",
			string(target),
		)
		nm.metrics.AddCounter(
			"grpc_client_sent_entries_total",
			float64(len(entries)),
			"rpc",
			rpcType,
			"peer_id",
			string(target),
		)
	}

	return reply, nil
}

// SendInstallSnapshot sends an InstallSnapshot RPC to a target peer.
func (nm *gRPCNetworkManager) SendInstallSnapshot(
	ctx context.Context,
	target types.NodeID,
	args *types.InstallSnapshotArgs,
) (*types.InstallSnapshotReply, error) {
	return nm.sendInstallSnapshotWithGroup(ctx, target, "", args)
}

func (nm *gRPCNetworkManager) sendInstallSnapshotWithGroup(
	ctx context.Context,
	target types.NodeID,
	groupID string,
	args *types.InstallSnapshotArgs,
) (*types.InstallSnapshotReply, error) {
	if nm.isShutdown.Load() {
		return nil, ErrShuttingDown
	}

	client, err := nm.getOrCreatePeerClient(ctx, target)
	if err != nil {
		return nil, fmt.Errorf(
			"SendInstallSnapshot: failed to get client for peer %s: %w",
			target,
			err,
		)
	}

	startTime := nm.clock.Now()
	client.pendingOps.Add(1)
	defer client.pendingOps.Add(-1)

	req := &proto.InstallSnapshotRequest{
		Term:              uint64(args.Term),
		LeaderId:          string(args.LeaderID),
		LastIncludedIndex: uint64(args.LastIncludedIndex),
		LastIncludedTerm:  uint64(args.LastIncludedTerm),
		Data:              args.Data,
		Offset:            args.Offset,
		MoreChunks:        args.MoreChunks,
		GroupId:           groupID,
	}
	dataSize := len(args.Data)

	nm.logger.Infow(
		"Sending InstallSnapshot RPC",
		"group_id",
		groupID,
		"target",
		target,
		"term",
		args.Term,
		"last_included_index",
		args.LastIncludedIndex,
		"last_included_term",
		args.LastIncludedTerm,
		"data_size",
		dataSize,
	)

	rpcClient, gen := client.rpcClient()
	resp, err := rpcClient.InstallSnapshot(ctx, req)
	latency := nm.clock.Since(startTime)
	nm.metrics.ObserveHistogram(
		"grpc_client_rpc_latency_seconds",
		latency.Seconds(),
		"rpc",
		"InstallSnapshot",
		"peer_id",
		string(target),
	)

	if err != nil {
		nm.logger.Warnw(
			"InstallSnapshot RPC failed",
			"group_id",
			groupID,
			"target",
			target,
			"term",
			args.Term,
			"error",
			err,
			"latency",
			latency,
		)
		if isTransportError(err) {
			client.recordFailure(err, gen)
		}
		nm.metrics.IncCounter(
			"grpc_client_rpc_failures_total",
			"rpc",
			"InstallSnapshot",
			"peer_id",
			string(target),
		)
		return nil, formatGRPCError(err)
	}

	client.recordSuccess(nm.clock.Now(), gen)

	reply := &types.InstallSnapshotReply{
		Term: types.Term(resp.Term),
	}

	nm.logger.Infow(
		"InstallSnapshot RPC succeeded",
		"target",
		target,
		"term",
		args.Term,
		"reply_term",
		reply.Term,
		"latency",
		latency,
	)
	nm.metrics.IncCounter(
		"grpc_client_rpc_success_total",
		"rpc",
		"InstallSnapshot",
		"peer_id",
		string(target),
	)
	nm.metrics.AddCounter(
		"grpc_client_sent_bytes_total",
		float64(dataSize),
		"rpc",
		"InstallSnapshot",
		"peer_id",
		string(target),
	)

	return reply, nil
}

// PeerStatus returns health and connection info for a known peer.
func (nm *gRPCNetworkManager) PeerStatus(peer types.NodeID) (types.PeerConnectionStatus, error) {
	if nm.isShutdown.Load() {
		return types.PeerConnectionStatus{}, ErrShuttingDown
	}

	nm.mu.RLock()
	defer nm.mu.RUnlock()

	client, exists := nm.peerClients[peer]
	if !exists {
		if _, cfgExists := nm.peers[peer]; !cfgExists {
			return types.PeerConnectionStatus{}, ErrPeerNotFound
		}
		return types.PeerConnectionStatus{Connected: false}, nil
	}

	client.mu.Lock()
	defer client.mu.Unlock()

	return types.PeerConnectionStatus{
		Connected:   client.connected.Load(),
		LastError:   client.lastError,
		LastActive:  client.lastActive,
		PendingRPCs: int(client.pendingOps.Load()),
	}, nil
}

// LocalAddr returns the network address the manager's server is listening on.
func (nm *gRPCNetworkManager) LocalAddr() string {
	nm.mu.RLock()
	l := nm.listener
	nm.mu.RUnlock()
	if l != nil {
		return l.Addr().String()
	}
	return nm.localAddr
}

// formatGRPCError converts gRPC status errors into more specific Raft or context errors.
func formatGRPCError(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		if errors.Is(err, context.DeadlineExceeded) {
			return ErrTimeout
		}
		if errors.Is(err, context.Canceled) {
			return context.Canceled
		}
		return fmt.Errorf("network error: %w", err)
	}

	switch st.Code() {
	case codes.DeadlineExceeded:
		return ErrTimeout
	case codes.Canceled:
		return context.Canceled
	case codes.Unavailable:
		return fmt.Errorf("peer unavailable: %w", err)
	case codes.Aborted:
		return ErrShuttingDown
	default:
		return err
	}
}

// grpcServerHandler implements the proto.RaftServer interface.
type grpcServerHandler struct {
	proto.UnimplementedRaftServer
	nm         *gRPCNetworkManager
	rpcHandler RPCHandler
	logger     logger.Logger
}

func (h *grpcServerHandler) resolveHandler(groupID string) (RPCHandler, error) {
	if groupID == "" {
		if !h.nm.multiGroup && h.rpcHandler != nil {
			return h.rpcHandler, nil
		}
		return nil, status.Error(codes.InvalidArgument, "group_id is required")
	}

	h.nm.groupMu.RLock()
	handler, ok := h.nm.groupHandlers[groupID]
	h.nm.groupMu.RUnlock()
	if !ok {
		return nil, status.Errorf(codes.NotFound, "unknown raft group: %s", groupID)
	}
	return handler, nil
}

// RequestVote handles incoming RequestVote RPCs.
func (h *grpcServerHandler) RequestVote(
	ctx context.Context,
	req *proto.RequestVoteRequest,
) (*proto.RequestVoteResponse, error) {
	rpc := "RequestVote"
	if h.nm.isShutdown.Load() {
		h.logger.Debugw("Rejecting RPC: server shutting down", "rpc", rpc, "from", req.CandidateId)
		h.nm.metrics.IncCounter("grpc_server_rpc_rejected_total", "rpc", rpc, "reason", "shutdown")
		return nil, status.Error(codes.Aborted, "server shutting down")
	}

	handler, err := h.resolveHandler(req.GroupId)
	if err != nil {
		return nil, err
	}

	startTime := h.nm.clock.Now()

	args := &types.RequestVoteArgs{
		Term:         types.Term(req.Term),
		CandidateID:  types.NodeID(req.CandidateId),
		LastLogIndex: types.Index(req.LastLogIndex),
		LastLogTerm:  types.Term(req.LastLogTerm),
		IsPreVote:    req.IsPreVote,
	}

	h.logger.Debugw("Received RPC", "rpc", rpc,
		"group_id", req.GroupId,
		"from", args.CandidateID, "term", args.Term, "is_prevote", args.IsPreVote,
		"last_log_index", args.LastLogIndex, "last_log_term", args.LastLogTerm)
	h.nm.metrics.IncCounter("grpc_server_rpc_received_total", "rpc", rpc)

	reply, err := handler.RequestVote(ctx, args)
	latency := h.nm.clock.Since(startTime)
	h.nm.metrics.ObserveHistogram("grpc_server_rpc_latency_seconds", latency.Seconds(), "rpc", rpc)

	if err != nil {
		h.logger.Warnw(
			"Internal handler failed for RPC",
			"rpc",
			rpc,
			"error",
			err,
			"from",
			args.CandidateID,
		)
		h.nm.metrics.IncCounter("grpc_server_rpc_handler_errors_total", "rpc", rpc)

		if errors.Is(err, ErrShuttingDown) {
			return nil, status.Error(codes.Aborted, "raft group shutting down")
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, status.Error(codes.DeadlineExceeded, "handler deadline exceeded")
		}
		if errors.Is(err, context.Canceled) {
			return nil, status.Error(codes.Canceled, "handler context canceled")
		}

		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Error(
			codes.Internal,
			fmt.Sprintf("internal raft handler error: %v", err),
		)
	}

	resp := &proto.RequestVoteResponse{
		Term:        uint64(reply.Term),
		VoteGranted: reply.VoteGranted,
	}

	h.logger.Debugw(
		"Sending RPC reply",
		"rpc",
		rpc,
		"to",
		args.CandidateID,
		"term",
		resp.Term,
		"granted",
		resp.VoteGranted,
	)
	h.nm.metrics.IncCounter("grpc_server_rpc_success_total", "rpc", rpc)
	return resp, nil
}

// AppendEntries handles incoming AppendEntries RPCs.
func (h *grpcServerHandler) AppendEntries(
	ctx context.Context,
	req *proto.AppendEntriesRequest,
) (*proto.AppendEntriesResponse, error) {
	isHeartbeat := len(req.Entries) == 0
	rpcType := "AppendEntries"
	if isHeartbeat {
		rpcType = "Heartbeat"
	}

	if h.nm.isShutdown.Load() {
		if h.logger != nil {
			h.logger.Debugw(
				"Rejecting RPC: server shutting down",
				"rpc",
				rpcType,
				"from",
				req.LeaderId,
			)
		}
		if h.nm != nil && h.nm.metrics != nil {
			h.nm.metrics.IncCounter(
				"grpc_server_rpc_rejected_total",
				"rpc",
				rpcType,
				"reason",
				"shutdown",
			)
		}
		return nil, status.Error(codes.Aborted, "server shutting down")
	}

	handler, err := h.resolveHandler(req.GroupId)
	if err != nil {
		return nil, err
	}

	startTime := h.nm.clock.Now()

	entries := make([]types.LogEntry, len(req.Entries))
	var totalDataSize int64
	for i, e := range req.Entries {
		entries[i] = types.LogEntry{
			Term:    types.Term(e.Term),
			Index:   types.Index(e.Index),
			Command: e.Command,
		}
		totalDataSize += int64(len(e.Command))
	}

	args := &types.AppendEntriesArgs{
		Term:         types.Term(req.Term),
		LeaderID:     types.NodeID(req.LeaderId),
		PrevLogIndex: types.Index(req.PrevLogIndex),
		PrevLogTerm:  types.Term(req.PrevLogTerm),
		Entries:      entries,
		LeaderCommit: types.Index(req.LeaderCommit),
	}

	logFields := []any{"rpc", rpcType, "group_id", req.GroupId, "from", args.LeaderID, "term", args.Term}
	if !isHeartbeat {
		logFields = append(logFields,
			"entries_count", len(entries), "prev_log_index", args.PrevLogIndex,
			"prev_log_term", args.PrevLogTerm, "leader_commit", args.LeaderCommit)
	}
	h.logger.Debugw("Received RPC", logFields...)
	h.nm.metrics.IncCounter("grpc_server_rpc_received_total", "rpc", rpcType)
	if !isHeartbeat {
		h.nm.metrics.AddCounter(
			"grpc_server_received_bytes_total",
			float64(totalDataSize),
			"rpc",
			rpcType,
		)
		h.nm.metrics.AddCounter(
			"grpc_server_received_entries_total",
			float64(len(entries)),
			"rpc",
			rpcType,
		)
	}

	reply, err := handler.AppendEntries(ctx, args)
	latency := h.nm.clock.Since(startTime)
	h.nm.metrics.ObserveHistogram(
		"grpc_server_rpc_latency_seconds",
		latency.Seconds(),
		"rpc",
		rpcType,
	)

	if err != nil {
		h.logger.Warnw(
			"Internal handler failed for RPC",
			"rpc",
			rpcType,
			"error",
			err,
			"from",
			args.LeaderID,
		)
		h.nm.metrics.IncCounter("grpc_server_rpc_handler_errors_total", "rpc", rpcType)

		if errors.Is(err, ErrShuttingDown) {
			return nil, status.Error(codes.Aborted, "raft group shutting down")
		}
		if s, ok := status.FromError(err); ok {
			return nil, s.Err()
		}
		return nil, status.Error(
			codes.Internal,
			fmt.Sprintf("internal raft handler error: %v", err),
		)
	}

	resp := &proto.AppendEntriesResponse{
		Term:          uint64(reply.Term),
		Success:       reply.Success,
		ConflictIndex: uint64(reply.ConflictIndex),
		ConflictTerm:  uint64(reply.ConflictTerm),
		MatchIndex:    uint64(reply.MatchIndex),
	}

	replyLogFields := []any{
		"rpc",
		rpcType,
		"to",
		args.LeaderID,
		"term",
		resp.Term,
		"success",
		resp.Success,
	}
	if !isHeartbeat || !resp.Success {
		replyLogFields = append(
			replyLogFields,
			"conflict_idx",
			resp.ConflictIndex,
			"conflict_term",
			resp.ConflictTerm,
			"match_idx",
			resp.MatchIndex,
		)
	}
	h.logger.Debugw("Sending RPC reply", replyLogFields...)
	h.nm.metrics.IncCounter("grpc_server_rpc_success_total", "rpc", rpcType)

	return resp, nil
}

// InstallSnapshot handles incoming InstallSnapshot RPCs.
func (h *grpcServerHandler) InstallSnapshot(
	ctx context.Context,
	req *proto.InstallSnapshotRequest,
) (*proto.InstallSnapshotResponse, error) {
	rpc := "InstallSnapshot"
	if h.nm.isShutdown.Load() {
		h.logger.Debugw("Rejecting RPC: server shutting down", "rpc", rpc, "from", req.LeaderId)
		h.nm.metrics.IncCounter("grpc_server_rpc_rejected_total", "rpc", rpc, "reason", "shutdown")
		return nil, status.Error(codes.Aborted, "server shutting down")
	}

	handler, err := h.resolveHandler(req.GroupId)
	if err != nil {
		return nil, err
	}

	startTime := h.nm.clock.Now()
	dataSize := len(req.Data)

	args := &types.InstallSnapshotArgs{
		Term:              types.Term(req.Term),
		LeaderID:          types.NodeID(req.LeaderId),
		LastIncludedIndex: types.Index(req.LastIncludedIndex),
		LastIncludedTerm:  types.Term(req.LastIncludedTerm),
		Data:              req.Data,
		Offset:            req.Offset,
		MoreChunks:        req.MoreChunks,
	}

	h.logger.Infow(
		"Received RPC",
		"rpc",
		rpc,
		"group_id",
		req.GroupId,
		"from",
		args.LeaderID,
		"term",
		args.Term,
		"last_included_index",
		args.LastIncludedIndex,
		"last_included_term",
		args.LastIncludedTerm,
		"data_size",
		dataSize,
	)
	h.nm.metrics.IncCounter("grpc_server_rpc_received_total", "rpc", rpc)
	h.nm.metrics.AddCounter("grpc_server_received_bytes_total", float64(dataSize), "rpc", rpc)

	reply, err := handler.InstallSnapshot(ctx, args)
	latency := h.nm.clock.Since(startTime)
	h.nm.metrics.ObserveHistogram("grpc_server_rpc_latency_seconds", latency.Seconds(), "rpc", rpc)

	if err != nil {
		h.logger.Warnw(
			"Internal handler failed for RPC",
			"rpc",
			rpc,
			"error",
			err,
			"from",
			args.LeaderID,
		)
		h.nm.metrics.IncCounter("grpc_server_rpc_handler_errors_total", "rpc", rpc)
		if errors.Is(err, ErrShuttingDown) {
			return nil, status.Error(codes.Aborted, "raft group shutting down")
		}
		if s, ok := status.FromError(err); ok {
			return nil, s.Err()
		}
		return nil, status.Error(
			codes.Internal,
			fmt.Sprintf("internal raft handler error: %v", err),
		)
	}

	resp := &proto.InstallSnapshotResponse{
		Term: uint64(reply.Term),
	}

	h.logger.Infow("Sending RPC reply", "rpc", rpc, "to", args.LeaderID, "term", resp.Term)
	h.nm.metrics.IncCounter("grpc_server_rpc_success_total", "rpc", rpc)

	return resp, nil
}

// ResetConnection forcefully closes the current gRPC connection to a peer
// and attempts to establish a new one. This is useful for recovering from
// persistent network errors where the gRPC client's internal reconnect
// logic may not be sufficient.
func (nm *gRPCNetworkManager) ResetConnection(ctx context.Context, peerID types.NodeID) error {
	nm.mu.Lock()
	defer nm.mu.Unlock()

	if nm.isShutdown.Load() {
		return ErrShuttingDown
	}

	pc, exists := nm.peerClients[peerID]
	if !exists || pc == nil {
		// If no connection state exists, create it. This will trigger a connection attempt.
		_, err := nm.getOrCreatePeerClientLocked(ctx, peerID)
		return err
	}

	nm.logger.Infow("Explicitly resetting connection to peer", "peer_id", peerID)

	// Close existing connection if it exists
	pc.mu.Lock()
	if pc.conn != nil {
		_ = pc.conn.Close()
		pc.conn = nil
	}
	pc.connected.Store(false)
	pc.mu.Unlock()

	// Attempt to reconnect immediately
	return nm.connectToPeerLocked(pc)
}

// getOrCreatePeerClient retrieves an active client connection, creating and
// connecting it if one doesn't exist or if the existing one is disconnected.
func (nm *gRPCNetworkManager) getOrCreatePeerClient(
	ctx context.Context,
	peerID types.NodeID,
) (*peerConnection, error) {
	if nm.isShutdown.Load() {
		return nil, ErrShuttingDown
	}

	nm.mu.RLock()
	client, exists := nm.peerClients[peerID]
	nm.mu.RUnlock()

	if exists && client != nil && client.hasConn() {
		return client, nil
	}

	nm.mu.Lock()
	defer nm.mu.Unlock()
	return nm.getOrCreatePeerClientLocked(ctx, peerID)
}

// getOrCreatePeerClientLocked is the lock-held version of getOrCreatePeerClient.
func (nm *gRPCNetworkManager) getOrCreatePeerClientLocked(
	ctx context.Context,
	peerID types.NodeID,
) (*peerConnection, error) {
	if nm.isShutdown.Load() {
		return nil, ErrShuttingDown
	}

	client, exists := nm.peerClients[peerID]
	if exists && client != nil && client.hasConn() {
		return client, nil // Another goroutine connected it
	}

	peerCfg, ok := nm.peers[peerID]
	if !ok {
		return nil, fmt.Errorf("peer %s not found in configuration: %w", peerID, ErrPeerNotFound)
	}

	if !exists || client == nil {
		client = &peerConnection{id: peerID, addr: peerCfg.Address}
		nm.peerClients[peerID] = client
	}

	if err := nm.connectToPeerLocked(client); err != nil {
		return nil, fmt.Errorf("failed to connect to peer %s: %w", peerID, err)
	}

	return client, nil
}

// connectToPeerLocked establishes a gRPC connection. Assumes nm.mu is held.
func (nm *gRPCNetworkManager) connectToPeerLocked(
	client *peerConnection,
) error {
	if nm.isShutdown.Load() {
		return ErrShuttingDown
	}

	client.mu.Lock()
	defer client.mu.Unlock()

	if client.conn != nil {
		_ = client.conn.Close()
	}

	dialKeepaliveParams := keepalive.ClientParameters{
		Time:                nm.opts.KeepaliveTime,
		Timeout:             nm.opts.KeepaliveTimeout,
		PermitWithoutStream: true,
	}

	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(
			insecure.NewCredentials(),
		), // TODO: Replace with secure credentials
		grpc.WithKeepaliveParams(dialKeepaliveParams),
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "tcp", addr)
		}),
	}

	nm.logger.Debugw("Attempting to connect to peer",
		"peer_id", client.id, "address", client.addr, "timeout", nm.opts.DialTimeout)

	conn, err := grpc.NewClient(client.addr, dialOpts...)
	if err != nil {
		client.lastError = err
		client.connected.Store(false)
		nm.logger.Warnw("Failed to connect to peer",
			"peer_id", client.id, "address", client.addr, "error", err)
		return fmt.Errorf("failed to connect to peer %s at %s: %w", client.id, client.addr, err)
	}

	client.conn = conn
	client.client = proto.NewRaftClient(conn)
	client.gen++
	client.connected.Store(true)
	client.lastError = nil
	client.lastActive = nm.clock.Now()
	nm.logger.Infow("Successfully connected to peer", "peer_id", client.id, "address", client.addr)
	return nil
}
