package syncer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"slices"
	"strconv"
	"sync"
	"time"

	"go.sia.tech/core/consensus"
	"go.sia.tech/core/gateway"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/threadgroup"
	"go.uber.org/zap"
	"lukechampine.com/frand"
)

// ErrNoPeers is returned when there are no peers available to relay to.
var ErrNoPeers = errors.New("no peers available")

const (
	// maxIPv4PrefixBits and maxIPv6PrefixBits are the largest valid prefix
	// lengths for grouping remote addresses into subnets.
	maxIPv4PrefixBits = 32
	maxIPv6PrefixBits = 128

	// defaultInflightIPv4PrefixBits and defaultInflightIPv6PrefixBits are the
	// prefix lengths used to group remote addresses into subnets when none are
	// configured (or an invalid value is provided).
	defaultInflightIPv4PrefixBits = 32
	defaultInflightIPv6PrefixBits = 48
)

// A ChainManager manages blockchain state.
type ChainManager interface {
	History() ([32]types.BlockID, error)
	BlocksForHistory(history []types.BlockID, max uint64) ([]types.Block, uint64, error)
	Headers(index types.ChainIndex, max uint64) ([]types.BlockHeader, uint64, error)
	Block(id types.BlockID) (types.Block, bool)
	State(id types.BlockID) (consensus.State, bool)
	AddBlocks(blocks []types.Block) error
	AddValidatedV2Blocks(blocks []types.Block, states []consensus.State) error
	Tip() types.ChainIndex
	TipState() consensus.State

	PoolTransaction(txid types.TransactionID) (types.Transaction, bool)
	AddPoolTransactions(txns []types.Transaction) (bool, error)
	V2PoolTransaction(txid types.TransactionID) (types.V2Transaction, bool)
	AddV2PoolTransactions(basis types.ChainIndex, txns []types.V2Transaction) (bool, error)
	TransactionsForPartialBlock(missing []types.Hash256) ([]types.Transaction, []types.V2Transaction)
}

// PeerInfo contains metadata about a peer.
type PeerInfo struct {
	Address      string        `json:"address"`
	FirstSeen    time.Time     `json:"firstSeen"`
	LastConnect  time.Time     `json:"lastConnect,omitempty"`
	SyncedBlocks uint64        `json:"syncedBlocks,omitempty"`
	SyncDuration time.Duration `json:"syncDuration,omitempty"`
}

// A PeerStore stores peers and bans.
type PeerStore interface {
	// AddPeer adds a peer to the store. If the peer already exists, nil should
	// be returned.
	AddPeer(addr string) error
	// Peers returns the set of known peers.
	Peers() ([]PeerInfo, error)
	// PeerInfo returns the metadata for the specified peer or ErrPeerNotFound
	// if the peer wasn't found in the store.
	PeerInfo(addr string) (PeerInfo, error)
	// UpdatePeerInfo updates the metadata for the specified peer. If the peer
	// is not found, the error should be ErrPeerNotFound.
	UpdatePeerInfo(addr string, fn func(*PeerInfo)) error
	// Ban temporarily bans one or more IPs. The addr should either be a single
	// IP with port (e.g. 1.2.3.4:5678) or a CIDR subnet (e.g. 1.2.3.4/16).
	Ban(addr string, duration time.Duration, reason string) error

	// Banned returns true, nil if the peer is banned.
	Banned(addr string) (bool, error)
}

var (
	// ErrPeerBanned is returned when a peer is banned.
	ErrPeerBanned = errors.New("peer is banned")
	// ErrPeerNotFound is returned when the peer is not found.
	ErrPeerNotFound = errors.New("peer not found")
)

// Subnet normalizes the provided CIDR subnet string.
func Subnet(addr, mask string) string {
	ip, ipnet, err := net.ParseCIDR(addr + mask)
	if err != nil {
		return "" // shouldn't happen
	}
	return ip.Mask(ipnet.Mask).String() + mask
}

// maxHostLen is the maximum length of a peer's host component per RFC 1035.
const maxHostLen = 253

func validatePeer(addr string) error {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	} else if len(host) == 0 {
		return errors.New("empty host")
	} else if len(host) > maxHostLen {
		return errors.New("host too long")
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return errors.New("invalid port")
	}
	return nil
}

type config struct {
	Dialer                     Dialer
	MaxInboundPeers            int
	MaxOutboundPeers           int
	MaxInflightRPCs            int
	MaxInflightRPCsPerSubnet   int
	InflightIPv4PrefixBits     int
	InflightIPv6PrefixBits     int
	RPCTimeout                 time.Duration
	ConnectTimeout             time.Duration
	ShareNodesTimeout          time.Duration
	SendBlockTimeout           time.Duration
	SendTransactionsTimeout    time.Duration
	RelayHeaderTimeout         time.Duration
	RelayBlockOutlineTimeout   time.Duration
	RelayTransactionSetTimeout time.Duration
	SendHeadersTimeout         time.Duration
	MaxSendHeaders             uint64
	SendBlocksTimeout          time.Duration
	MaxSendBlocks              uint64
	PeerDiscoveryInterval      time.Duration
	SyncInterval               time.Duration
	BanDuration                time.Duration
	Logger                     *zap.Logger
}

func defaultConfig() config {
	return config{
		Dialer:                     &net.Dialer{},
		MaxInboundPeers:            64,
		MaxOutboundPeers:           16,
		MaxInflightRPCs:            64,
		MaxInflightRPCsPerSubnet:   256,
		InflightIPv4PrefixBits:     defaultInflightIPv4PrefixBits,
		InflightIPv6PrefixBits:     defaultInflightIPv6PrefixBits,
		ConnectTimeout:             10 * time.Second,
		RPCTimeout:                 5 * time.Minute,
		ShareNodesTimeout:          5 * time.Second,
		SendBlockTimeout:           60 * time.Second,
		SendTransactionsTimeout:    3 * time.Minute,
		RelayHeaderTimeout:         5 * time.Second,
		RelayBlockOutlineTimeout:   60 * time.Second,
		RelayTransactionSetTimeout: 60 * time.Second,
		SendHeadersTimeout:         30 * time.Second,
		MaxSendHeaders:             10000,
		SendBlocksTimeout:          120 * time.Second,
		MaxSendBlocks:              100,
		PeerDiscoveryInterval:      5 * time.Second,
		SyncInterval:               5 * time.Second,
		BanDuration:                24 * time.Hour,
		Logger:                     zap.NewNop(),
	}
}

// An Option modifies a Syncer's configuration.
type Option func(*config)

// WithDialer sets the Dialer used to dial network connections.
func WithDialer(d Dialer) Option {
	return func(c *config) {
		c.Dialer = d
	}
}

// WithMaxInboundPeers sets the maximum number of inbound connections. The
// default is 8.
func WithMaxInboundPeers(n int) Option {
	return func(c *config) { c.MaxInboundPeers = n }
}

// WithMaxOutboundPeers sets the maximum number of outbound connections. The
// default is 8.
func WithMaxOutboundPeers(n int) Option {
	return func(c *config) { c.MaxOutboundPeers = n }
}

// WithMaxInflightRPCs sets the maximum number of concurrent RPCs per peer. When
// a peer reaches this limit, the syncer stops accepting new RPCs from it until
// an in-flight one completes, i.e. it applies backpressure rather than dropping
// RPCs. The default is 64.
func WithMaxInflightRPCs(n int) Option {
	return func(c *config) { c.MaxInflightRPCs = n }
}

// WithMaxInflightRPCsPerSubnet sets the maximum number of concurrent RPCs
// permitted from a single remote subnet. Unlike the per-peer limit, RPCs that
// exceed this limit are dropped (the stream is closed) rather than backpressured,
// since a subnet over its budget is treated as abusive. A value <= 0 disables
// the limit. The default is 64.
func WithMaxInflightRPCsPerSubnet(n int) Option {
	return func(c *config) { c.MaxInflightRPCsPerSubnet = n }
}

// WithInflightRPCSubnetPrefixes sets the prefix lengths used to group remote
// addresses into subnets for WithMaxInflightRPCsPerSubnet. Valid prefix lengths
// are 0-32 for IPv4 and 0-128 for IPv6; a value outside its range is ignored
// and the default is used instead. The defaults are /32 (exact address) for
// IPv4 and /48 for IPv6.
func WithInflightRPCSubnetPrefixes(ipv4Bits, ipv6Bits int) Option {
	return func(c *config) {
		c.InflightIPv4PrefixBits = defaultInflightIPv4PrefixBits
		if ipv4Bits >= 0 && ipv4Bits <= maxIPv4PrefixBits {
			c.InflightIPv4PrefixBits = ipv4Bits
		}
		c.InflightIPv6PrefixBits = defaultInflightIPv6PrefixBits
		if ipv6Bits >= 0 && ipv6Bits <= maxIPv6PrefixBits {
			c.InflightIPv6PrefixBits = ipv6Bits
		}
	}
}

// WithConnectTimeout sets the timeout when connecting to a peer. The default is
// 5 seconds.
func WithConnectTimeout(d time.Duration) Option {
	return func(c *config) { c.ConnectTimeout = d }
}

// WithRPCTimeout sets the timeout for all incoming RPCs. The default is 2 minutes.
func WithRPCTimeout(d time.Duration) Option {
	return func(c *config) { c.RPCTimeout = d }
}

// WithShareNodesTimeout sets the timeout for the ShareNodes RPC. The default is
// 5 seconds.
func WithShareNodesTimeout(d time.Duration) Option {
	return func(c *config) { c.ShareNodesTimeout = d }
}

// WithSendBlockTimeout sets the timeout for the SendBlock RPC. The default is
// 60 seconds.
func WithSendBlockTimeout(d time.Duration) Option {
	return func(c *config) { c.SendBlockTimeout = d }
}

// WithSendBlocksTimeout sets the timeout for the SendBlocks RPC. The default is
// 120 seconds.
func WithSendBlocksTimeout(d time.Duration) Option {
	return func(c *config) { c.SendBlocksTimeout = d }
}

// WithMaxSendBlocks sets the maximum number of blocks requested per SendBlocks
// RPC. The default is 100.
func WithMaxSendBlocks(n uint64) Option {
	return func(c *config) { c.MaxSendBlocks = n }
}

// WithSendTransactionsTimeout sets the timeout for the SendTransactions RPC.
// The default is 60 seconds.
func WithSendTransactionsTimeout(d time.Duration) Option {
	return func(c *config) { c.SendTransactionsTimeout = d }
}

// WithRelayHeaderTimeout sets the timeout for the RelayHeader and RelayV2Header
// RPCs. The default is 5 seconds.
func WithRelayHeaderTimeout(d time.Duration) Option {
	return func(c *config) { c.RelayHeaderTimeout = d }
}

// WithRelayBlockOutlineTimeout sets the timeout for the RelayV2BlockOutline
// RPC. The default is 60 seconds.
func WithRelayBlockOutlineTimeout(d time.Duration) Option {
	return func(c *config) { c.RelayBlockOutlineTimeout = d }
}

// WithRelayTransactionSetTimeout sets the timeout for the RelayTransactionSet
// RPC. The default is 60 seconds.
func WithRelayTransactionSetTimeout(d time.Duration) Option {
	return func(c *config) { c.RelayTransactionSetTimeout = d }
}

// WithPeerDiscoveryInterval sets the frequency at which the syncer attempts to
// discover and connect to new peers. The default is 5 seconds.
func WithPeerDiscoveryInterval(d time.Duration) Option {
	return func(c *config) { c.PeerDiscoveryInterval = d }
}

// WithSyncInterval sets the frequency at which the syncer attempts to sync with
// peers. The default is 5 seconds.
func WithSyncInterval(d time.Duration) Option {
	return func(c *config) { c.SyncInterval = d }
}

// WithBanDuration sets the duration for which a peer is banned when
// misbehaving.
func WithBanDuration(d time.Duration) Option {
	return func(c *config) { c.BanDuration = d }
}

// WithLogger sets the logger used by a Syncer. The default is a logger that
// outputs to io.Discard.
func WithLogger(l *zap.Logger) Option {
	return func(c *config) { c.Logger = l }
}

// A Dialer is responsible for dialing the Syncer's outgoing network
// connections.
type Dialer interface {
	DialContext(ctx context.Context, network, address string) (net.Conn, error)
}

// A Syncer synchronizes blockchain data with peers.
type Syncer struct {
	d      Dialer
	l      net.Listener
	cm     ChainManager
	pm     PeerStore
	header gateway.Header
	config config
	log    *zap.Logger // redundant, but convenient

	tg *threadgroup.ThreadGroup

	mu          sync.Mutex
	peerRemoved sync.Cond // broadcasts when peer is removed from 'peers'
	peers       map[gateway.UniqueID]*Peer
	strikes     map[string]int

	inflightMu     sync.Mutex
	inflightSubnet map[string]int // subnet key -> live inbound handler count
}

func (s *Syncer) resync(p *Peer, reason string) {
	if p.Synced() {
		p.setSynced(false)
		s.log.Debug("resync triggered", zap.String("peer", p.t.Addr), zap.String("reason", reason))
	}
}

func (s *Syncer) ban(p *Peer, err error) error {
	s.log.Debug("banning peer", zap.Stringer("peer", p), zap.Error(err))
	p.setErr(ErrPeerBanned)
	if err := s.pm.Ban(p.ConnAddr, s.config.BanDuration, err.Error()); err != nil {
		return fmt.Errorf("failed to ban peer: %w", err)
	}

	host, _, err := net.SplitHostPort(p.ConnAddr)
	if err != nil {
		return err
	}
	// add a strike to each subnet
	for subnet, maxStrikes := range map[string]int{
		Subnet(host, "/32"): 2,   // 1.2.3.4:*
		Subnet(host, "/24"): 8,   // 1.2.3.*
		Subnet(host, "/16"): 64,  // 1.2.*
		Subnet(host, "/8"):  512, // 1.*
	} {
		s.mu.Lock()
		ban := (s.strikes[subnet] + 1) >= maxStrikes
		if ban {
			delete(s.strikes, subnet)
		} else {
			s.strikes[subnet]++
		}
		s.mu.Unlock()
		if !ban {
			continue
		} else if err := s.pm.Ban(subnet, s.config.BanDuration, "too many strikes"); err != nil {
			return fmt.Errorf("failed to ban subnet %q: %w", subnet, err)
		}
	}
	return nil
}

// addPeer adds a peer to the Syncer. If it returns without error it must be
// passed to runPeer to ensure it gets removed.
func (s *Syncer) addPeer(p *Peer) error {
	// reserve the slot before touching the store so rejected peers aren't stored
	s.mu.Lock()
	if _, exists := s.peers[p.t.UniqueID]; exists {
		s.mu.Unlock()
		return errors.New("already connected to peer")
	}
	// recheck since allowConnect ran before the handshake
	if p.Inbound {
		if err := s.checkPeerLimit(true); err != nil {
			s.mu.Unlock()
			return err
		}
	}
	s.peers[p.t.UniqueID] = p
	s.mu.Unlock()

	if err := s.pm.AddPeer(p.t.Addr); err != nil {
		s.removePeer(p)
		return fmt.Errorf("failed to add peer: %w", err)
	} else if err := s.pm.UpdatePeerInfo(p.t.Addr, func(info *PeerInfo) {
		info.LastConnect = time.Now()
	}); err != nil {
		s.removePeer(p)
		return fmt.Errorf("failed to update peer info: %w", err)
	}
	return nil
}

func (s *Syncer) removePeer(p *Peer) {
	s.mu.Lock()
	delete(s.peers, p.t.UniqueID)
	s.mu.Unlock()

	// notify goroutines of removed peer
	s.peerRemoved.Broadcast()
}

// subnetKey normalizes a connection's remote address to a subnet key in CIDR
// notation (e.g. "192.168.1.0/24")
func (s *Syncer) subnetKey(connAddr string) string {
	host, _, err := net.SplitHostPort(connAddr)
	if err != nil {
		host = connAddr
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return ""
	}
	bits, size := s.config.InflightIPv6PrefixBits, 128
	if v4 := ip.To4(); v4 != nil {
		ip, bits, size = v4, s.config.InflightIPv4PrefixBits, 32
	}
	mask := net.CIDRMask(bits, size)
	return (&net.IPNet{IP: ip.Mask(mask), Mask: mask}).String()
}

// acquireInflight reserves an inbound-RPC slot for the given subnet key,
// returning false if the subnet is already at capacity. The slot is held for
// the lifetime of the handler rather than the connection, so a peer cannot
// obtain a fresh allowance by disconnecting and reconnecting.
func (s *Syncer) acquireInflight(key string) bool {
	if key == "" || s.config.MaxInflightRPCsPerSubnet <= 0 {
		return true
	}
	s.inflightMu.Lock()
	defer s.inflightMu.Unlock()
	if s.inflightSubnet[key] >= s.config.MaxInflightRPCsPerSubnet {
		return false
	}
	s.inflightSubnet[key]++
	return true
}

// releaseInflight releases a slot previously reserved by acquireInflight.
func (s *Syncer) releaseInflight(key string) {
	if key == "" || s.config.MaxInflightRPCsPerSubnet <= 0 {
		return
	}
	s.inflightMu.Lock()
	defer s.inflightMu.Unlock()
	if s.inflightSubnet[key]--; s.inflightSubnet[key] <= 0 {
		delete(s.inflightSubnet, key)
	}
}

func (s *Syncer) runPeer(p *Peer) {
	defer s.removePeer(p)

	done, err := s.tg.Add()
	if err != nil {
		return
	}
	defer done()

	subnet := s.subnetKey(p.ConnAddr)
	inflight := make(chan struct{}, s.config.MaxInflightRPCs)
	for {
		if p.Err() != nil {
			return
		}
		id, stream, err := p.acceptRPC()
		if err != nil {
			p.setErr(err)
			return
		}
		select {
		case inflight <- struct{}{}:
		case <-s.tg.Done():
			return
		}
		// enforce the per-subnet in-flight cap; the slot is held until the
		// handler completes, so reconnecting does not grant a fresh allowance.
		if !s.acquireInflight(subnet) {
			<-inflight
			stream.Close()
			s.log.Debug("rejected rpc: subnet in-flight limit reached", zap.Stringer("peer", p), zap.Stringer("rpc", id), zap.String("subnet", subnet), zap.Int("limit", s.config.MaxInflightRPCsPerSubnet))
			continue
		}

		go func() {
			defer func() { <-inflight }()
			defer s.releaseInflight(subnet)

			done, err := s.tg.Add()
			if err != nil {
				return
			}
			defer done()
			defer stream.Close()
			if err := stream.SetDeadline(time.Now().Add(s.config.RPCTimeout)); err != nil {
				s.log.Debug("failed to set rpc deadline", zap.Error(err))
			} else if err := s.handleRPC(id, stream, p); err != nil {
				s.log.Debug("rpc failed", zap.Stringer("peer", p), zap.Stringer("rpc", id), zap.Error(err))
			}
		}()
	}
}

// withPeers is a helper function that calls fn concurrently for all connected peers
// except the origin peer. It returns nil if at least one call returns nil. If all calls
// fail, it returns the first error encountered. If there are no peers, it returns [ErrNoPeers].
//
// The Syncer mutex will be locked while calling fn
func (s *Syncer) withPeers(origin *Peer, fn func(p *Peer) error) error {
	s.mu.Lock()
	peers := slices.Collect(maps.Values(s.peers))
	s.mu.Unlock()
	var inflight int
	errCh := make(chan error, len(peers))
	for _, p := range peers {
		if p == origin {
			continue
		}
		inflight++
		go func(p *Peer) {
			done, err := s.tg.Add()
			if err != nil {
				errCh <- err
				return
			}
			defer done()
			errCh <- fn(p)
		}(p)
	}
	if inflight == 0 {
		return ErrNoPeers
	}
	var err error
	for ; inflight > 0; inflight-- {
		// block until at least one relay has succeeded
		// or all relays have failed
		peerErr := <-errCh
		if peerErr == nil {
			return nil
		} else if err == nil {
			err = peerErr // return the first error if all relays fail
		}
	}
	return err
}

func (s *Syncer) relayV2Header(bh types.BlockHeader, origin *Peer) error {
	return s.withPeers(origin, func(p *Peer) error { return p.RelayV2Header(bh, s.config.RelayHeaderTimeout) })
}

func (s *Syncer) relayV2BlockOutline(pb gateway.V2BlockOutline, origin *Peer) error {
	return s.withPeers(origin, func(p *Peer) error { return p.RelayV2BlockOutline(pb, s.config.RelayBlockOutlineTimeout) })
}

func (s *Syncer) relayV2TransactionSet(index types.ChainIndex, txns []types.V2Transaction, origin *Peer) error {
	if len(txns) == 0 {
		return nil
	}
	return s.withPeers(origin, func(p *Peer) error { return p.RelayV2TransactionSet(index, txns, s.config.RelayTransactionSetTimeout) })
}

func (s *Syncer) allowConnect(ctx context.Context, peer string, inbound bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	done, err := s.tg.Add()
	if err != nil {
		return err
	}
	defer done()

	var addrs []net.IPAddr
	if peerHost, _, err := net.SplitHostPort(peer); err != nil {
		return fmt.Errorf("failed to split peer host and port: %w", err)
	} else if addrs, err = (&net.Resolver{}).LookupIPAddr(ctx, peerHost); err != nil {
		return fmt.Errorf("failed to resolve peer address: %w", err)
	} else if len(addrs) == 0 {
		return fmt.Errorf("peer didn't resolve to any addresses")
	}
	for _, addr := range addrs {
		if banned, err := s.pm.Banned(addr.String()); err != nil {
			return err
		} else if banned {
			return ErrPeerBanned
		}
	}
	return s.checkPeerLimit(inbound)
}

// checkPeerLimit returns an error if adding a peer would exceed the inbound or
// outbound limit. The caller must hold s.mu.
func (s *Syncer) checkPeerLimit(inbound bool) error {
	var in, out int
	for _, p := range s.peers {
		if p.Inbound {
			in++
		} else {
			out++
		}
	}
	// TODO: subnet-based limits
	if inbound && in >= s.config.MaxInboundPeers {
		return errors.New("too many inbound peers")
	} else if !inbound && out >= s.config.MaxOutboundPeers {
		return errors.New("too many outbound peers")
	}
	return nil
}

func (s *Syncer) acceptLoop(ctx context.Context) error {
	ctx, done, err := s.tg.AddContext(ctx)
	if err != nil {
		return err
	}
	defer done()

	for {
		select {
		case <-ctx.Done():
			return threadgroup.ErrClosed
		default:
		}

		conn, err := s.l.Accept()
		if err != nil {
			return err
		}

		go func() {
			done, err := s.tg.Add()
			if err != nil {
				return
			}
			defer done()
			defer conn.Close()
			// set timeout for initial handshake
			conn.SetDeadline(time.Now().Add(s.config.ConnectTimeout))
			if err := s.allowConnect(ctx, conn.RemoteAddr().String(), true); err != nil {
				s.log.Debug("rejected inbound connection", zap.Stringer("remoteAddress", conn.RemoteAddr()), zap.Error(err))
				return
			}

			t, err := gateway.Accept(conn, s.header)
			if err != nil {
				// note: most likely a timeout or other temp network error.
				// logging is very noisy
				return
			}
			conn.SetDeadline(time.Time{})
			p := &Peer{
				t:        t,
				ConnAddr: conn.RemoteAddr().String(),
				Inbound:  true,
			}
			if err := s.addPeer(p); err != nil {
				s.log.Debug("failed to add peer", zap.Stringer("remoteAddress", conn.RemoteAddr()), zap.Error(err))
				return
			}
			s.runPeer(p)
		}()
	}
}

func (s *Syncer) peerLoop(ctx context.Context) error {
	log := s.log.Named("peerLoop")
	numOutbound := func() (n int) {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, p := range s.peers {
			if !p.Inbound {
				n++
			}
		}
		return
	}

	lastTried := make(map[string]time.Time)
	peersForConnect := func() (peers []string) {
		p, err := s.pm.Peers()
		if err != nil {
			log.Error("failed to fetch peers", zap.Error(err))
			return
		}

		s.mu.Lock()
		defer s.mu.Unlock()
		connected := make(map[string]bool, len(s.peers))
		for _, p := range s.peers {
			connected[p.t.Addr] = true
		}
		for _, p := range p {
			if err := validatePeer(p.Address); err != nil {
				log.Debug("ignoring invalid peer address", zap.String("peer", p.Address), zap.Error(err))
				continue
			}
			// TODO: don't include port in comparison
			if !connected[p.Address] && time.Since(lastTried[p.Address]) > 5*time.Minute {
				peers = append(peers, p.Address)
			}
		}
		// TODO: weighted random selection?
		frand.Shuffle(len(peers), func(i, j int) {
			peers[i], peers[j] = peers[j], peers[i]
		})
		return peers
	}
	discoverPeers := func() {
		// try up to three randomly-chosen peers
		var peers []*Peer
		s.mu.Lock()
		for _, p := range s.peers {
			if peers = append(peers, p); len(peers) >= 3 {
				break
			}
		}
		s.mu.Unlock()
		for _, p := range peers {
			nodes, err := p.ShareNodes(s.config.ShareNodesTimeout)
			if err != nil {
				continue
			}
			for _, n := range nodes {
				if err := validatePeer(n); err != nil {
					log.Debug("ignoring invalid peer address", zap.String("peer", n), zap.Error(err))
					continue
				} else if err := s.pm.AddPeer(n); err != nil {
					log.Debug("failed to add peer", zap.String("peer", n), zap.Error(err))
				}
			}
		}
	}

	ticker := time.NewTicker(s.config.PeerDiscoveryInterval)
	defer ticker.Stop()
	sleep := func() bool {
		select {
		case <-ticker.C:
			return true
		case <-ctx.Done():
			return false
		}
	}
	for fst := true; fst || sleep(); fst = false {
		select {
		case <-ctx.Done():
			return nil // avoid spamming "failed to connect" after context is cancelled
		default:
		}

		if numOutbound() >= s.config.MaxOutboundPeers {
			continue
		}
		candidates := peersForConnect()
		if len(candidates) == 0 {
			log.Debug("no peers to connect to")
			discoverPeers()
			continue
		}
		for _, p := range candidates {
			if numOutbound() >= s.config.MaxOutboundPeers {
				break
			} else if err := s.allowConnect(ctx, p, false); err != nil {
				log.Debug("rejected outbound peer", zap.String("peer", p), zap.Error(err))
				continue
			}

			ctx, cancel := context.WithTimeout(ctx, s.config.ConnectTimeout)
			s.Connect(ctx, p)
			cancel()
			lastTried[p] = time.Now()
		}
	}
	return nil
}

// a headerBatch is one SendHeaders response and the state it extends.
type headerBatch struct {
	cs      consensus.State
	headers []types.BlockHeader
}

// a peerChain is the result of walking a peer's header chain.
type peerChain struct {
	fork      consensus.State   // state at the fork point
	tip       types.BlockHeader // last header needed to outweigh our chain
	batchTips []types.BlockID   // last header of each batch, to detect a reorg
	remaining uint64            // headers the peer has beyond tip
	heavier   bool
	retained  []headerBatch // the walked batches, if kept
}

// batches is the number of SendHeaders calls needed to reach tip.
func (pc peerChain) batches() int { return len(pc.batchTips) }

// headersRetained reports whether every walked batch was kept.
func (pc peerChain) headersRetained() bool { return len(pc.retained) == len(pc.batchTips) }

const (
	// retainedBatches bounds how many batches a walk keeps
	retainedBatches = 2

	// maxHeaderWalk bounds one peer's walk; a sync round waits for every peer,
	// and a peer that cannot finish within it is dropped
	maxHeaderWalk = 2 * time.Minute

	// maxChainSync backstops a wedged download; a sync round waits for every
	// peer, and parallelSync only bounds individual requests
	maxChainSync = 15 * time.Minute
)

var (
	// A peer syncing from a checkpoint may have none of the indices in our
	// sparse history, even when we're on the same chain.
	errNoCommonHistory = errors.New("no common history")

	// errWalkAbandoned wraps the reasons a walk stops without a verdict; the
	// peer stays eligible and is retried next tick
	errWalkAbandoned = errors.New("header walk abandoned")
	errPeerReorg     = fmt.Errorf("%w: peer reorged", errWalkAbandoned)

	// errPeerHeaders marks a failure attributable to the peer, unlike a block
	// download, which may have involved any peer
	errPeerHeaders = errors.New("peer failed to serve headers")
	errWalkTimeout = fmt.Errorf("%w: walk exceeded %v", errPeerHeaders, maxHeaderWalk)
)

// walkPeerChain requests headers from p until its chain outweighs ts or it runs
// out of them, reporting whether the chain is worth downloading blocks for.
func (s *Syncer) walkPeerChain(p *Peer, hist [32]types.BlockID, ts consensus.State) (peerChain, error) {
	// the deadline covers history probing too, and clamps each request
	deadline := time.Now().Add(maxHeaderWalk)
	sendHeaders := func(cs consensus.State) ([]types.BlockHeader, consensus.State, uint64, error) {
		timeout := min(s.config.SendHeadersTimeout, time.Until(deadline))
		if timeout <= 0 {
			return nil, consensus.State{}, 0, errWalkTimeout
		}
		headers, tip, remaining, err := p.SendHeaders(cs, s.config.MaxSendHeaders, timeout)
		if err != nil && !time.Now().Before(deadline) {
			return nil, consensus.State{}, 0, errWalkTimeout
		}
		return headers, tip, remaining, err
	}
	for _, id := range hist {
		if id == (types.BlockID{}) {
			// skip empty history entries which can occur when we don't have a
			// full history of blocks.
			continue
		}
		fork, ok := s.cm.State(id)
		if !ok {
			return peerChain{}, errors.New("missing state for history")
		}
		headers, tip, remaining, err := sendHeaders(fork)
		if errors.Is(err, io.EOF) {
			if fork.Index.Height == 0 {
				break // the rest of the history just repeats genesis
			}
			continue // probably "index is not on our best chain"
		} else if err != nil {
			return peerChain{}, err
		} else if fork.Index.Height == 0 && len(headers) == 0 && remaining > 0 {
			// The peer knows genesis but can't serve headers from it.
			return peerChain{}, errNoCommonHistory
		}
		pc, cs := peerChain{fork: fork}, fork
		for {
			if len(headers) > 0 {
				pc.tip = headers[len(headers)-1]
				pc.batchTips = append(pc.batchTips, pc.tip.ID())
				if len(pc.batchTips) <= retainedBatches {
					pc.retained = append(pc.retained, headerBatch{cs: cs, headers: headers})
				} else {
					pc.retained = nil
				}
			}
			pc.remaining = remaining
			if tip.SufficientlyHeavierThan(ts) {
				pc.heavier = true
				return pc, nil
			} else if remaining == 0 || len(headers) == 0 {
				return pc, nil
			}
			cs = tip
			if headers, tip, remaining, err = sendHeaders(cs); err != nil {
				if errors.Is(err, io.EOF) {
					return peerChain{}, errPeerReorg
				}
				return peerChain{}, err
			}
		}
	}
	return peerChain{}, errNoCommonHistory
}

// syncChain downloads the blocks of the chain pc describes, returning how much
// was actually synced. p only serves headers the walk did not retain; blocks
// come from every eligible peer via parallelSync.
func (s *Syncer) syncChain(ctx context.Context, p *Peer, pc peerChain) (peerChain, error) {
	ctx, cancel := context.WithTimeout(ctx, maxChainSync)
	defer cancel()

	synced := peerChain{fork: pc.fork}
	if pc.headersRetained() {
		for _, b := range pc.retained {
			if err := s.parallelSync(ctx, b.cs, b.headers); err != nil {
				return synced, err
			}
			synced.tip = b.headers[len(b.headers)-1]
			synced.batchTips = append(synced.batchTips, synced.tip.ID())
		}
		synced.remaining = pc.remaining
		return synced, nil
	}
	cs := pc.fork
	for _, want := range pc.batchTips {
		headers, tip, remaining, err := p.SendHeaders(cs, s.config.MaxSendHeaders, s.config.SendHeadersTimeout)
		if errors.Is(err, io.EOF) {
			return synced, errPeerReorg
		} else if err != nil {
			return synced, fmt.Errorf("%w: %w", errPeerHeaders, err)
		} else if len(headers) == 0 || headers[len(headers)-1].ID() != want {
			// they are no longer serving the chain we judged heavier
			return synced, errPeerReorg
		} else if err := s.parallelSync(ctx, cs, headers); err != nil {
			return synced, err
		}
		cs = tip
		synced.tip, synced.remaining = headers[len(headers)-1], remaining
		synced.batchTips = append(synced.batchTips, synced.tip.ID())
	}
	return synced, nil
}

func (s *Syncer) syncLoop(ctx context.Context) error {
	ticker := time.NewTicker(s.config.SyncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil // note: context cancelled is not an error
		case <-ticker.C:
		}

		// fetch headers from each unsynced peer
		hist, err := s.cm.History()
		if err != nil {
			return err // generally fatal
		}
		s.mu.Lock()
		var peers []*Peer
		for _, p := range s.peers {
			if p.noCommonHistoryAt != (types.BlockID{}) && p.noCommonHistoryAt != hist[0] {
				p.setSynced(false)
			}
			if p.Err() == nil && !p.Synced() {
				p.noCommonHistoryAt = types.BlockID{}
				peers = append(peers, p)
			}
		}
		s.mu.Unlock()
		type resp struct {
			peer  *Peer
			chain peerChain
			err   error
		}
		respChan := make(chan resp, len(peers))
		tipState := s.cm.TipState()
		for _, p := range peers {
			go func(p *Peer) {
				pc, err := s.walkPeerChain(p, hist, tipState)
				respChan <- resp{peer: p, chain: pc, err: err}
			}(p)
		}
		// sync each set of headers as they arrive
		seen := make(map[types.BlockID]bool)
		for range peers {
			if r := <-respChan; errors.Is(r.err, errNoCommonHistory) {
				// They may still be downloading from us. Wait until our tip
				// changes or they relay a new block before probing again.
				r.peer.noCommonHistoryAt = hist[0]
				r.peer.setSynced(true)
			} else if errors.Is(r.err, errWalkAbandoned) {
				s.log.Debug("abandoned header walk", zap.Stringer("peer", r.peer), zap.Error(r.err))
			} else if r.err != nil {
				r.peer.setErr(r.err)
			} else if !r.chain.heavier {
				// a later relay from them triggers a resync
				s.log.Debug("peer chain does not outweigh ours", zap.Stringer("peer", r.peer), zap.Int("batches", r.chain.batches()))
				r.peer.setSynced(true)
			} else if id := r.chain.tip.ID(); seen[id] {
				continue // already syncing these blocks from another peer
			} else {
				seen[id] = true
				s.log.Debug("syncing blocks", zap.Stringer("peer", r.peer), zap.Stringer("start", r.chain.fork.Index), zap.Int("batches", r.chain.batches()))
				synced, err := s.syncChain(ctx, r.peer, r.chain)
				if errors.Is(err, errPeerHeaders) {
					r.peer.setErr(err)
				} else if err != nil {
					s.log.Debug("sync failed", zap.Stringer("peer", r.peer), zap.Error(err))
				} else if synced.batches() > 0 && synced.remaining == 0 {
					// peer sent all their headers
					r.peer.setSynced(true)
					go s.relayV2Header(synced.tip, r.peer)
				}
			}
		}
	}
}

// Run spawns goroutines for accepting inbound connections, forming outbound
// connections, and syncing the blockchain from active peers. It blocks until an
// error occurs, upon which all connections are closed and goroutines are
// terminated.
func (s *Syncer) Run() error {
	ctx, done, err := s.tg.AddContext(context.Background())
	if err != nil {
		return err
	}
	defer done()

	errChan := make(chan error)
	for _, fn := range []func(context.Context) error{s.acceptLoop, s.peerLoop, s.syncLoop} {
		go func() {
			done, err := s.tg.Add()
			if err != nil {
				errChan <- err
				return
			}
			errChan <- fn(ctx)
			done()
		}()
	}
	err = <-errChan

	// when one goroutine exits, shutdown and wait for the others
	s.l.Close()
	s.mu.Lock()
	for _, p := range s.peers {
		p.Close()
	}
	s.mu.Unlock()
	<-errChan
	<-errChan

	// wait for all peer goroutines to exit
	s.mu.Lock()
	for len(s.peers) != 0 {
		s.peerRemoved.Wait()
	}
	s.mu.Unlock()

	if errors.Is(err, net.ErrClosed) {
		return nil // graceful shutdown
	}
	return err
}

// Close closes the Syncer's net.Listener.
func (s *Syncer) Close() error {
	err := s.l.Close()
	s.tg.Stop()
	return err
}

// Connect forms an outbound connection to a peer.
func (s *Syncer) Connect(ctx context.Context, addr string) (*Peer, error) {
	ctx, done, err := s.tg.AddContext(ctx)
	if err != nil {
		return nil, err
	}
	defer done()

	conn, err := s.d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	conn.SetDeadline(time.Now().Add(s.config.ConnectTimeout))
	defer conn.SetDeadline(time.Time{})
	t, err := gateway.Dial(conn, s.header)
	if err != nil {
		conn.Close()
		return nil, err
	}
	p := &Peer{
		t:        t,
		ConnAddr: conn.RemoteAddr().String(),
		Inbound:  false,
	}
	if err := s.addPeer(p); err != nil {
		conn.Close()
		return nil, fmt.Errorf("failed to add peer: %w", err)
	}

	go s.runPeer(p)
	return p, nil
}

// BroadcastV2Header broadcasts a v2 header to all peers.
func (s *Syncer) BroadcastV2Header(bh types.BlockHeader) error {
	return s.relayV2Header(bh, nil)
}

// BroadcastV2BlockOutline broadcasts a v2 block outline to all peers.
func (s *Syncer) BroadcastV2BlockOutline(b gateway.V2BlockOutline) error {
	return s.relayV2BlockOutline(b, nil)
}

// BroadcastV2TransactionSet broadcasts a v2 transaction set to all peers.
func (s *Syncer) BroadcastV2TransactionSet(index types.ChainIndex, txns []types.V2Transaction) error {
	return s.relayV2TransactionSet(index, txns, nil)
}

// Peers returns the set of currently-connected peers.
func (s *Syncer) Peers() []*Peer {
	s.mu.Lock()
	defer s.mu.Unlock()
	var peers []*Peer
	for _, p := range s.peers {
		peers = append(peers, p)
	}
	return peers
}

// PeerInfo returns the metadata for the specified peer or ErrPeerNotFound if
// the peer wasn't found in the store.
func (s *Syncer) PeerInfo(addr string) (PeerInfo, error) {
	return s.pm.PeerInfo(addr)
}

// Addr returns the address of the Syncer.
func (s *Syncer) Addr() string {
	return s.l.Addr().String()
}

// New returns a new Syncer.
func New(l net.Listener, cm ChainManager, pm PeerStore, header gateway.Header, opts ...Option) *Syncer {
	config := defaultConfig()
	for _, opt := range opts {
		opt(&config)
	}
	s := &Syncer{
		d:       config.Dialer,
		l:       l,
		cm:      cm,
		pm:      pm,
		header:  header,
		config:  config,
		log:     config.Logger,
		peers:   make(map[gateway.UniqueID]*Peer),
		strikes: make(map[string]int),
		tg:      threadgroup.New(),

		inflightSubnet: make(map[string]int),
	}
	s.peerRemoved = sync.Cond{L: &s.mu}
	return s
}

// RetrieveCheckpoint attempts to retrieve a checkpoint block and state from the
// specified peers. The first checkpoint that passes validation is returned.
func RetrieveCheckpoint(ctx context.Context, peers []string, index types.ChainIndex, n *consensus.Network, genesisID types.BlockID) (consensus.State, types.Block, error) {
	if len(peers) == 0 {
		return consensus.State{}, types.Block{}, errors.New("no peers provided")
	}

	type resp struct {
		state consensus.State
		block types.Block
		err   error
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	resultCh := make(chan resp, 1)
	go func() {
		sema := make(chan struct{}, 5) // limit concurrent dials
		for _, addr := range peers {
			select {
			case sema <- struct{}{}:
			case <-ctx.Done():
				return
			}
			go func(ctx context.Context, addr string) {
				defer func() { <-sema }()

				sendResult := func(r resp) {
					select {
					case <-ctx.Done():
						// another goroutine succeeded or the caller cancelled
					case resultCh <- r:
					}
				}

				// NOTE: we don't use the syncer's dialer here since this
				// operation is only performed once before creating the syncer.
				conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
				if err != nil {
					sendResult(resp{err: err})
					return
				}
				defer conn.Close()

				ctx, cancel := context.WithCancel(ctx) // cancels the cleanup goroutine if the RPC fails or completes
				defer cancel()
				go func() {
					<-ctx.Done()
					// interrupt dial or RPC by forcing the connection to close
					conn.Close()
				}()
				t, err := gateway.Dial(conn, gateway.Header{
					GenesisID:  genesisID,
					UniqueID:   gateway.GenerateUniqueID(),
					NetAddress: "ephemeral:0",
				})
				if err != nil {
					sendResult(resp{err: err})
					return
				}
				p := &Peer{
					t:        t,
					ConnAddr: conn.RemoteAddr().String(),
					Inbound:  false,
				}
				cs, b, err := p.SendCheckpoint(index, n, 30*time.Second)
				sendResult(resp{state: cs, block: b, err: err})
			}(ctx, addr)
		}
	}()

	for range peers {
		select {
		case r := <-resultCh:
			if r.err != nil {
				continue
			} else if err := consensus.ValidateBlock(r.state, r.block, consensus.V1BlockSupplement{}); err != nil {
				continue
			}
			return r.state, r.block, nil
		case <-ctx.Done():
			return consensus.State{}, types.Block{}, ctx.Err()
		}
	}
	return consensus.State{}, types.Block{}, errors.New("failed to retrieve checkpoint from any peer")
}
