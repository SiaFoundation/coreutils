package syncer_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.sia.tech/core/gateway"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils"
	"go.sia.tech/coreutils/chain"
	"go.sia.tech/coreutils/syncer"
	"go.sia.tech/coreutils/testutil"
	"go.sia.tech/coreutils/threadgroup"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
)

type syncedNode struct {
	s  *syncer.Syncer
	cm *chain.Manager
}

// helper to wait for all provided nodes to be synced. Each node re-announces
// its tip every iteration; a relay that raced an in-flight sync is otherwise
// swallowed, leaving the peer marked synced and permanently stalled.
func synced(t *testing.T, nodes ...syncedNode) {
	t.Helper()

	var heights []uint64
	for range 100 {
		heights = heights[:0]
		heights = append(heights, nodes[0].cm.Tip().Height)
		allEqual := true
		for _, n := range nodes[1:] {
			heights = append(heights, n.cm.Tip().Height)
			if n.cm.Tip() != nodes[0].cm.Tip() {
				allEqual = false
			}
		}
		if allEqual {
			return
		}
		for _, n := range nodes {
			if b, ok := n.cm.Block(n.cm.Tip().ID); ok && b.V2 != nil {
				n.s.BroadcastV2BlockOutline(gateway.OutlineBlock(b, n.cm.PoolTransactions(), n.cm.V2PoolTransactions()))
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("tips are not equal: %v", heights)
}

// helper to mine blocks on cm and broadcast to syncer s
func mineBlocks(t *testing.T, s *syncer.Syncer, cm *chain.Manager, n int) {
	t.Helper()
	for range n {
		b, ok := coreutils.MineBlock(cm, types.VoidAddress, time.Second)
		if !ok {
			t.Fatal("failed to mine block")
		} else if err := cm.AddBlocks([]types.Block{b}); err != nil {
			t.Fatal(err)
		}
		if b.V2 != nil {
			// error is ignored, best effort relay
			s.BroadcastV2BlockOutline(gateway.OutlineBlock(b, cm.PoolTransactions(), cm.V2PoolTransactions()))
		}
	}
}

func newTestSyncer(t testing.TB, opts ...syncer.Option) (*syncer.Syncer, *chain.Manager) {
	return newTestSyncerWithStore(t, testutil.NewEphemeralPeerStore(), opts...)
}

func newTestSyncerWithStore(t testing.TB, ps syncer.PeerStore, opts ...syncer.Option) (*syncer.Syncer, *chain.Manager) {
	n, genesis := testutil.Network()
	store, err := chain.NewDBStore(chain.NewMemDB(), n, genesis, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := chain.NewManager(store)
	return newTestSyncerWithManager(t, cm, ps, genesis.ID(), opts...), cm
}

func newTestSyncerWithManager(t testing.TB, cm syncer.ChainManager, ps syncer.PeerStore, genesisID types.BlockID, opts ...syncer.Option) *syncer.Syncer {
	t.Helper()
	l, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		l.Close()
	})

	opts = append([]syncer.Option{syncer.WithSyncInterval(100 * time.Millisecond)}, opts...)
	s := syncer.New(l, cm, ps, gateway.Header{
		GenesisID:  genesisID,
		UniqueID:   gateway.GenerateUniqueID(),
		NetAddress: l.Addr().String(),
	}, opts...)
	go s.Run()
	return s
}

func TestSyncer(t *testing.T) {
	log := zaptest.NewLogger(t)

	s1, cm1 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer1")))
	defer s1.Close()

	s2, cm2 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer2")))
	defer s2.Close()

	// mine enough blocks to cover both v1 and v2 regimes, and to split the
	// download into enough requests that the bad peer is not starved of work
	testutil.MineBlocks(t, cm1, types.VoidAddress, int(cm1.TipState().Network.HardforkV2.RequireHeight+1000))

	if _, err := s1.Connect(context.Background(), s2.Addr()); err != nil {
		t.Fatal(err)
	}
	b, ok := cm1.Block(cm1.Tip().ID)
	if !ok {
		t.Fatal("failed to get block")
	}
	s1.BroadcastV2Header(b.Header())

	for range 100 {
		if cm1.Tip() == cm2.Tip() {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if cm1.Tip() != cm2.Tip() {
		t.Fatalf("tips are not equal: %v != %v", cm1.Tip(), cm2.Tip())
	}
}

type evilManager struct {
	*chain.Manager
}

func (es evilManager) BlocksForHistory(history []types.BlockID, maxBlocks uint64) ([]types.Block, uint64, error) {
	blocks, rem, err := es.Manager.BlocksForHistory(history, maxBlocks)
	if len(blocks) > 0 && blocks[len(blocks)-1].V2 != nil {
		blocks[len(blocks)-1].Transactions = []types.Transaction{{ArbitraryData: [][]byte{[]byte("oops")}}}
	}
	return blocks, rem, err
}

func TestSyncWithBadPeer(t *testing.T) {
	log := zaptest.NewLogger(t)

	// s1 serves no blocks until released, so a faster good peer cannot finish
	// the download before the bad peer has served a batch and been caught
	s1, bm := newBlockingSyncer(t, log.Named("syncer1"))
	cm1 := bm.Manager

	s2, cm2 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer2")))
	defer s2.Close()

	// mine enough blocks to cover both v1 and v2 regimes
	testutil.MineBlocks(t, cm1, types.VoidAddress, int(cm1.TipState().Network.HardforkV2.RequireHeight+1000))

	// simulate another peer, one that returns invalid blocks
	_, genesis := testutil.Network()
	l, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	badID := gateway.GenerateUniqueID()
	s3 := syncer.New(l, evilManager{cm1}, testutil.NewEphemeralPeerStore(), gateway.Header{
		GenesisID:  genesis.ID(),
		UniqueID:   badID,
		NetAddress: l.Addr().String(),
	})
	go s3.Run()
	defer s3.Close()

	// connect from s2 so that both peers are registered before Connect returns
	if _, err := s2.Connect(context.Background(), s1.Addr()); err != nil {
		t.Fatal(err)
	}
	bad, err := s2.Connect(context.Background(), s3.Addr())
	if err != nil {
		t.Fatal(err)
	}

	// a peer only records its first error, so this also fails if the bad peer
	// was dropped for any reason other than the ban
	for range 100 {
		if errors.Is(bad.Err(), syncer.ErrPeerBanned) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := bad.Err(); !errors.Is(err, syncer.ErrPeerBanned) {
		t.Fatalf("expected the bad peer to be banned, got err %v", err)
	}

	// sync should complete once the good peer is released
	bm.unblock()
	for range 100 {
		if cm1.Tip() == cm2.Tip() {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if cm1.Tip() != cm2.Tip() {
		t.Fatalf("tips are not equal: %v != %v", cm1.Tip(), cm2.Tip())
	}
	if peers := s2.Peers(); len(peers) != 1 {
		t.Fatalf("expected 1 peer, got %v", peers)
	} else if peers[0].UniqueID() == badID {
		t.Fatalf("should not be connected to bad peer")
	}
}

func TestSyncerConnectAfterClose(t *testing.T) {
	log := zaptest.NewLogger(t)

	s, _ := newTestSyncer(t, syncer.WithLogger(log.Named("syncer1")))
	if err := s.Close(); err != nil {
		t.Fatal(err)
	} else if _, err := s.Connect(context.Background(), "localhost:1234"); !errors.Is(err, threadgroup.ErrClosed) {
		t.Fatal(err)
	}
}

func hashEq(a, b types.EncoderTo) bool {
	h := types.NewHasher()
	a.EncodeTo(h.E)
	h1 := h.Sum()
	h.Reset()
	b.EncodeTo(h.E)
	h2 := h.Sum()
	return h1 == h2
}

func TestSendCheckpoint(t *testing.T) {
	log := zaptest.NewLogger(t)

	s1, cm1 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer1")))
	defer s1.Close()

	s2, _ := newTestSyncer(t, syncer.WithLogger(log.Named("syncer2")))
	defer s2.Close()

	// mine above v2 hardfork height
	testutil.MineBlocks(t, cm1, types.VoidAddress, int(cm1.TipState().Network.HardforkV2.AllowHeight)+1)

	// request a checkpoint
	p, err := s2.Connect(context.Background(), s1.Addr())
	if err != nil {
		t.Fatal(err)
	}
	cs, b, err := p.SendCheckpoint(cm1.Tip(), cm1.TipState().Network, time.Second)
	if err != nil {
		t.Fatal(err)
	} else if b1, _ := cm1.Block(cm1.Tip().ID); !hashEq(types.V2Block(b), types.V2Block(b1)) {
		t.Fatalf("expected block %v, got %v", b1, b)
	} else if cs1, _ := cm1.State(cs.Index.ID); !hashEq(cs, cs1) {
		t.Fatalf("expected checkpoint %v, got %v", cs1, cs)
	}
}

func TestInstantSync(t *testing.T) {
	n, genesis := testutil.Network()
	log := zap.NewNop()

	s, cm := newTestSyncer(t, syncer.WithLogger(log.Named("syncer")))
	defer s.Close()

	// The full node's history jumps from 71 to 135 blocks behind its tip.
	// Put the checkpoint in that gap so every history probe misses it.
	testutil.MineBlocks(t, cm, types.VoidAddress, int(n.HardforkV2.AllowHeight+110))
	index, ok := cm.BestIndex(cm.Tip().Height - 105)
	if !ok {
		t.Fatal("failed to get index")
	}

	cs, b, err := syncer.RetrieveCheckpoint(context.Background(), []string{s.Addr()}, index, n, genesis.ID())
	if err != nil {
		t.Fatal(err)
	} else if cs.Index.ID != b.ParentID {
		t.Fatalf("expected checkpoint state %v, got %v", b.ParentID, cs.Index.ID)
	}
	// initialize new manager at synced checkpoint
	store, err := chain.NewDBStoreAtCheckpoint(chain.NewMemDB(), cs, b, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm2 := chain.NewManager(store)

	if cm2.Tip() != index {
		t.Fatalf("expected tip %v, got %v", index, cm2.Tip())
	} else if b2, ok := cm2.Block(b.ID()); !ok {
		t.Fatal("checkpoint block not stored")
	} else if !hashEq(types.V2Block(b2), types.V2Block(b)) {
		t.Fatalf("checkpoint block mismatch")
	} else if cs2, ok := cm2.State(cs.Index.ID); !ok {
		t.Fatal("parent state not stored")
	} else if !hashEq(cs2, cs) {
		t.Fatalf("parent state mismatch")
	}

	// sync to tip
	s2 := newTestSyncerWithManager(t, cm2, testutil.NewEphemeralPeerStore(), genesis.ID())
	defer s2.Close()
	p, err := s2.Connect(t.Context(), s.Addr())
	if err != nil {
		t.Fatal(err)
	}
	waitForTip(t, cm2, cm.Tip(), "checkpoint node did not catch up")
	if err := p.Err(); err != nil {
		t.Fatalf("lost the original connection while catching up: %v", err)
	}
}

func TestSyncWithCheckpointPeer(t *testing.T) {
	// Only the full node can serve the first part of the chain, and only
	// the checkpoint node can serve the rest.
	n, genesis := testutil.Network()
	full, src := newQuietClient(t, zap.NewNop())
	testutil.MineBlocks(t, src, types.VoidAddress, int(n.HardforkV2.RequireHeight+10))
	b, _ := src.Block(src.Tip().ID)
	cs, _ := src.State(b.ParentID)
	store, err := chain.NewDBStoreAtCheckpoint(chain.NewMemDB(), cs, b, nil)
	if err != nil {
		t.Fatal(err)
	}
	partial := chain.NewManager(store)
	testutil.MineBlocks(t, partial, types.VoidAddress, 10)
	checkpoint := newTestSyncerWithManager(t, partial, testutil.NewEphemeralPeerStore(), genesis.ID(), syncer.WithPeerDiscoveryInterval(time.Hour))
	defer checkpoint.Close()

	client, cm := newTestSyncer(t, syncer.WithPeerDiscoveryInterval(time.Hour))
	defer client.Close()
	p, err := client.Connect(t.Context(), checkpoint.Addr())
	if err != nil {
		t.Fatal(err)
	}
	// Older peers need at least one successful probe to stay connected.
	if headers, _, remaining, err := p.SendHeaders(cm.TipState(), 1, time.Second); err != nil {
		t.Fatal(err)
	} else if len(headers) != 0 || remaining != partial.Tip().Height {
		t.Fatalf("unexpected genesis response: %d headers, %d remaining", len(headers), remaining)
	}
	// Let the initial walk finish before making the early blocks available.
	for start := time.Now(); !p.Synced(); time.Sleep(10 * time.Millisecond) {
		if err := p.Err(); err != nil {
			t.Fatal(err)
		} else if time.Since(start) > 5*time.Second {
			t.Fatal("initial header walk did not finish")
		}
	}
	if _, err := client.Connect(t.Context(), full.Addr()); err != nil {
		t.Fatal(err)
	}
	waitForTip(t, cm, partial.Tip(), "failed to resume from checkpoint peer")
}

func TestSendHeaders(t *testing.T) {
	log := zaptest.NewLogger(t)

	s1, cm1 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer1")))
	defer s1.Close()

	s2, cm2 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer2")))
	defer s2.Close()
	cs := cm2.TipState()

	testutil.MineBlocks(t, cm1, types.VoidAddress, 100)

	p, err := s2.Connect(context.Background(), s1.Addr())
	if err != nil {
		t.Fatal(err)
	}
	headers, _, rem, err := p.SendHeaders(cs, 90, time.Second)
	if err != nil {
		t.Fatal(err)
	} else if len(headers) != 90 {
		t.Fatalf("expected 90 headers, got %d", len(headers))
	} else if rem != 10 {
		t.Fatalf("expected 10 remaining headers, got %d", rem)
	}
}

func TestSyncerReorg(t *testing.T) {
	log := zaptest.NewLogger(t)

	s1, cm1 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer1")))
	defer s1.Close()

	// s2 must only be able to sync from s1 to force reorg propagation
	s2, cm2 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer2")), syncer.WithSyncInterval(100*time.Millisecond), syncer.WithMaxInboundPeers(1), syncer.WithMaxOutboundPeers(0))
	defer s2.Close()

	s3, cm3 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer3")))
	defer s3.Close()

	// connect s1 and s2
	if _, err := s1.Connect(context.Background(), s2.Addr()); err != nil {
		t.Fatal(err)
	}
	log.Debug("connected s1 and s2")

	// mine above the v2 require height
	mineBlocks(t, s1, cm1, int(cm1.TipState().Network.HardforkV2.RequireHeight+10))

	// apply cm1 blocks manually to cm3 to simulate a synced node
	_, applied, err := cm1.UpdatesSince(types.ChainIndex{}, 1000)
	if err != nil {
		t.Fatalf("failed to get updates since genesis: %v", err)
	}
	for _, cau := range applied {
		if err := cm3.AddBlocks([]types.Block{cau.Block}); err != nil {
			t.Fatalf("failed to apply block at height %d: %v", cau.Block.V2.Height, err)
		}
	}

	// check that all three nodes are at the same tip
	synced(t, syncedNode{s1, cm1}, syncedNode{s2, cm2}, syncedNode{s3, cm3})

	// mine conflicting chains on cm1 and cm3
	mineBlocks(t, s1, cm1, 1)
	mineBlocks(t, s3, cm3, 5)

	// connect cm1 and cm3, triggering a reorg on cm1 and cm2
	if _, err := s1.Connect(context.Background(), s3.Addr()); err != nil {
		t.Fatal(err)
	}
	log.Debug("syncer peers", zap.Int("s1", len(s1.Peers())), zap.Int("s2", len(s2.Peers())), zap.Int("s3", len(s3.Peers())))
	synced(t, syncedNode{s1, cm1}, syncedNode{s2, cm2}, syncedNode{s3, cm3})
}

func TestParallelSyncReorgSplit(t *testing.T) {
	log := zaptest.NewLogger(t)

	s1, cm1 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer1")), syncer.WithSyncInterval(100*time.Millisecond))
	defer s1.Close()

	// s2 and s3 should not be able to connect to each other
	s2, cm2 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer2")), syncer.WithMaxInboundPeers(1), syncer.WithSyncInterval(100*time.Millisecond))
	defer s2.Close()

	s3, cm3 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer3")), syncer.WithMaxOutboundPeers(1), syncer.WithSyncInterval(100*time.Millisecond))
	defer s3.Close()

	// mine after the v2 hardfork height
	testutil.MineBlocks(t, cm2, types.VoidAddress, int(cm2.TipState().Network.HardforkV2.RequireHeight+10))

	// apply cm1 blocks manually to cm3 to simulate a synced node
	_, applied, err := cm2.UpdatesSince(types.ChainIndex{}, 1000)
	if err != nil {
		t.Fatalf("failed to get updates: %v", err)
	}
	for _, cau := range applied {
		if err := cm3.AddBlocks([]types.Block{cau.Block}); err != nil {
			t.Fatalf("failed to apply block: %v", err)
		}
	}

	// create a split on cm2 and cm3
	testutil.MineBlocks(t, cm2, types.VoidAddress, 5)
	testutil.MineBlocks(t, cm3, types.VoidAddress, 6)

	// Verify they've diverged
	if cm2.Tip() == cm3.Tip() {
		t.Fatal("chains should have diverged")
	}

	// Connect s1 to both s2 and s3
	// s1 will get headers from s2 (longer chain) and may ask s3 for blocks
	if _, err := s1.Connect(context.Background(), s2.Addr()); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Connect(context.Background(), s3.Addr()); err != nil {
		t.Fatal(err)
	}
	synced(t, syncedNode{s1, cm1}, syncedNode{s2, cm2}, syncedNode{s3, cm3})
}

func TestForkPeerSynced(t *testing.T) {
	log := zaptest.NewLogger(t)

	// s1 has a longer chain (20 blocks)
	s1, cm1 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer1")))
	defer s1.Close()
	testutil.MineBlocks(t, cm1, types.VoidAddress, 20)

	// s2 has a shorter fork chain (10 blocks) with a very long sync
	// interval so it never adopts s1's chain during the test
	n, genesis := testutil.Network()
	store2, err := chain.NewDBStore(chain.NewMemDB(), n, genesis, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm2 := chain.NewManager(store2)
	testutil.MineBlocks(t, cm2, types.VoidAddress, 10)

	l2, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l2.Close() })

	s2 := syncer.New(l2, cm2, testutil.NewEphemeralPeerStore(), gateway.Header{
		GenesisID:  genesis.ID(),
		UniqueID:   gateway.GenerateUniqueID(),
		NetAddress: l2.Addr().String(),
	}, syncer.WithSyncInterval(time.Hour)) // effectively disabled
	go s2.Run()
	defer s2.Close()

	s1Tip := cm1.Tip()

	// connect s1 to s2 - s1 should sync s2's fork blocks but stay on
	// its own longer chain, and mark s2 as synced
	if _, err := s1.Connect(context.Background(), s2.Addr()); err != nil {
		t.Fatal(err)
	}

	// wait for s2 to be marked synced in s1's peer list
	var peers []*syncer.Peer
	for range 100 {
		peers = s1.Peers()
		if len(peers) == 1 && peers[0].Synced() {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if len(peers) != 1 || !peers[0].Synced() {
		t.Fatal("fork peer should be marked as synced after downloading its chain")
	}

	// verify s1 stayed on its original chain
	if cm1.Tip() != s1Tip {
		t.Fatalf("s1 tip should not have changed: expected %v, got %v", s1Tip, cm1.Tip())
	}
}

// stallManager serves valid headers but always fails to serve blocks,
// simulating a peer that disconnects during block fetching.
type stallManager struct {
	n uint64
	*chain.Manager
}

// BlocksForHistory always returns an error, simulating a peer that fails to
// serve blocks.
func (sm *stallManager) BlocksForHistory(_ []types.BlockID, _ uint64) ([]types.Block, uint64, error) {
	atomic.AddUint64(&sm.n, 1)
	return nil, 0, errors.New("stall")
}

// TestParallelSyncStall verifies that parallelSync doesn't block indefinitely
// if all peers fail to serve blocks.
func TestParallelSyncStall(t *testing.T) {
	log := zaptest.NewLogger(t)

	// s1 starts without blocks
	s1, cm1 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer1")))
	defer s1.Close()

	// s2 has blocks but BlocksForHistory always fails, so blocks
	// can never be served despite valid headers
	n, genesis := testutil.Network()
	store2, err := chain.NewDBStore(chain.NewMemDB(), n, genesis, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm2 := chain.NewManager(store2)
	testutil.MineBlocks(t, cm2, types.VoidAddress, 10)

	l2, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l2.Close() })

	stuckCM := &stallManager{Manager: cm2}
	s2 := syncer.New(l2, stuckCM, testutil.NewEphemeralPeerStore(), gateway.Header{
		GenesisID:  genesis.ID(),
		UniqueID:   gateway.GenerateUniqueID(),
		NetAddress: l2.Addr().String(),
	}, syncer.WithSyncInterval(100*time.Millisecond))
	go s2.Run()
	defer s2.Close()

	// connect s1 to s2 - parallelSync should detect the stall and
	// return an error instead of blocking forever
	if _, err := s1.Connect(context.Background(), s2.Addr()); err != nil {
		t.Fatal(err)
	}

	// wait for a few cycles
	for range 10 {
		if n := atomic.LoadUint64(&stuckCM.n); n >= 2 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	// verify s1 hasn't synced (stallManager prevents block serving)
	if cm1.Tip().Height != 0 {
		t.Fatal("s1 should not have synced from stallManager peer")
	}

	// connect a normal peer which should be able to sync
	s3, cm3 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer3")))
	defer s3.Close()
	testutil.MineBlocks(t, cm3, types.VoidAddress, 5)

	if _, err := s1.Connect(context.Background(), s3.Addr()); err != nil {
		t.Fatal(err)
	}

	// wait for s1 and s3 to sync, verifying that parallelSync is not blocked
	// syncing with s2
	synced(t, syncedNode{s1, cm1}, syncedNode{s3, cm3})
}

func TestShareNodesMalformed(t *testing.T) {
	log := zaptest.NewLogger(t)

	// s1's peer store contains malformed addresses that should not
	// be served via ShareNodes or added to other peer stores
	malformed := map[string]bool{
		":1234":      true,
		"host:99999": true,
		"host:0":     true,
		"noport":     true,
		"":           true,
	}
	n, genesis := testutil.Network()

	ps1 := testutil.NewEphemeralPeerStore()
	for addr := range malformed {
		ps1.AddPeer(addr)
	}
	ps1.AddPeer("127.0.0.1:65535")
	store1, err := chain.NewDBStore(chain.NewMemDB(), n, genesis, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm1 := chain.NewManager(store1)

	l1, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l1.Close() })

	s1 := syncer.New(l1, cm1, ps1, gateway.Header{
		GenesisID:  genesis.ID(),
		UniqueID:   gateway.GenerateUniqueID(),
		NetAddress: l1.Addr().String(),
	}, syncer.WithLogger(log.Named("syncer1")), syncer.WithSyncInterval(100*time.Millisecond))
	go s1.Run()
	defer s1.Close()

	// s2 connects to s1 and runs peer discovery
	ps2 := testutil.NewEphemeralPeerStore()
	store2, err := chain.NewDBStore(chain.NewMemDB(), n, genesis, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm2 := chain.NewManager(store2)

	l2, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l2.Close() })

	s2 := syncer.New(l2, cm2, ps2, gateway.Header{
		GenesisID:  genesis.ID(),
		UniqueID:   gateway.GenerateUniqueID(),
		NetAddress: l2.Addr().String(),
	}, syncer.WithLogger(log.Named("syncer2")), syncer.WithSyncInterval(100*time.Millisecond), syncer.WithPeerDiscoveryInterval(100*time.Millisecond))
	go s2.Run()
	defer s2.Close()

	if _, err := s2.Connect(context.Background(), s1.Addr()); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		peers, err := ps2.Peers()
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range peers {
			if malformed[p.Address] {
				t.Fatalf("malformed address %q should not have been added to peer store", p.Address)
			}
		}
		if len(peers) > 1 {
			break
		} else if time.Now().After(deadline) {
			t.Fatal("peer discovery did not add any peers")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// blockingManager wraps a chain.Manager and blocks every BlocksForHistory call
// until unblock is called, signalling on entered each time a call begins. This
// lets a test pin inbound RPC handlers in-flight to exercise the per-subnet cap.
type blockingManager struct {
	*chain.Manager
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingManager) BlocksForHistory(history []types.BlockID, maxBlocks uint64) ([]types.Block, uint64, error) {
	select {
	case b.entered <- struct{}{}:
	default:
	}
	<-b.release
	return b.Manager.BlocksForHistory(history, maxBlocks)
}

// unblock releases all blocked (and future) BlocksForHistory calls. It is safe
// to call multiple times.
func (b *blockingManager) unblock() { b.once.Do(func() { close(b.release) }) }

// newBlockingSyncer starts a syncer backed by a blockingManager, listening on
// loopback so that every peer maps to a single subnet. Periodic sync and peer
// discovery are disabled so the only RPCs the server handles are the ones the
// test issues explicitly.
func newBlockingSyncer(t *testing.T, log *zap.Logger, opts ...syncer.Option) (*syncer.Syncer, *blockingManager) {
	t.Helper()
	n, genesis := testutil.Network()
	store, err := chain.NewDBStore(chain.NewMemDB(), n, genesis, nil)
	if err != nil {
		t.Fatal(err)
	}
	bm := &blockingManager{
		Manager: chain.NewManager(store),
		entered: make(chan struct{}, 64),
		release: make(chan struct{}),
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })

	base := []syncer.Option{
		syncer.WithLogger(log),
		syncer.WithSyncInterval(time.Hour),
		syncer.WithPeerDiscoveryInterval(time.Hour),
	}
	s := syncer.New(l, bm, testutil.NewEphemeralPeerStore(), gateway.Header{
		GenesisID:  genesis.ID(),
		UniqueID:   gateway.GenerateUniqueID(),
		NetAddress: l.Addr().String(),
	}, append(base, opts...)...)
	go s.Run()
	t.Cleanup(func() { s.Close() })
	// unblock handlers before the syncer is closed so its threadgroup can drain;
	// runs first (cleanups are LIFO) since it is registered last.
	t.Cleanup(bm.unblock)
	return s, bm
}

// newQuietClient starts a client syncer with background sync and discovery
// disabled so it does not issue RPCs to the server on its own.
func newQuietClient(t *testing.T, log *zap.Logger) (*syncer.Syncer, *chain.Manager) {
	t.Helper()
	s, cm := newTestSyncer(t, syncer.WithLogger(log),
		syncer.WithSyncInterval(time.Hour),
		syncer.WithPeerDiscoveryInterval(time.Hour))
	t.Cleanup(func() { s.Close() })
	return s, cm
}

// waitEntered blocks until n RPC handlers have entered BlocksForHistory.
func waitEntered(t *testing.T, ch <-chan struct{}, n int, d time.Duration) {
	t.Helper()
	deadline := time.After(d)
	for i := 0; i < n; i++ {
		select {
		case <-ch:
		case <-deadline:
			t.Fatalf("only %d/%d RPC handlers became in-flight", i, n)
		}
	}
}

// TestMaxInflightRPCsPerSubnetDropsOverflow verifies that once a subnet has
// filled its in-flight budget, a further RPC — even from a different peer in the
// same subnet — is dropped (the stream is closed) rather than backpressured.
func TestMaxInflightRPCsPerSubnetDropsOverflow(t *testing.T) {
	log := zaptest.NewLogger(t)
	srv, bm := newBlockingSyncer(t, log.Named("srv"),
		syncer.WithMaxInflightRPCsPerSubnet(2),
		syncer.WithMaxInflightRPCs(64))

	// two peers from the same subnet
	c1, cm1 := newQuietClient(t, log.Named("c1"))
	c2, _ := newQuietClient(t, log.Named("c2"))

	p1, err := c1.Connect(context.Background(), srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	p2, err := c2.Connect(context.Background(), srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	hist := []types.BlockID{cm1.Tip().ID}

	// fill the subnet's 2 slots with blocking RPCs from c1
	for range 2 {
		go p1.SendV2Blocks(context.Background(), hist, 10, 10*time.Second)
	}
	waitEntered(t, bm.entered, 2, 5*time.Second)

	// a 3rd RPC from a different peer in the same subnet must be dropped, so it
	// returns promptly with an error and never reaches the handler.
	errCh := make(chan error, 1)
	go func() {
		_, _, err := p2.SendV2Blocks(context.Background(), hist, 10, 10*time.Second)
		errCh <- err
	}()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("overflow RPC should have been dropped, got success")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("overflow RPC hung; it was backpressured, not dropped")
	}
	select {
	case <-bm.entered:
		t.Fatal("dropped RPC reached the handler")
	default:
	}
}

// TestMaxInflightRPCsPerSubnetDisabled verifies that a value <= 0 disables the
// per-subnet cap: many concurrent RPCs that would exceed a finite cap (see
// TestMaxInflightRPCsPerSubnetDropsOverflow) all reach the handler.
func TestMaxInflightRPCsPerSubnetDisabled(t *testing.T) {
	log := zaptest.NewLogger(t)
	srv, bm := newBlockingSyncer(t, log.Named("srv"),
		syncer.WithMaxInflightRPCsPerSubnet(0),
		syncer.WithMaxInflightRPCs(64))

	c1, cm1 := newQuietClient(t, log.Named("c1"))
	p1, err := c1.Connect(context.Background(), srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	hist := []types.BlockID{cm1.Tip().ID}

	const rpcs = 8
	for range rpcs {
		go p1.SendV2Blocks(context.Background(), hist, 10, 10*time.Second)
	}
	waitEntered(t, bm.entered, rpcs, 5*time.Second)
}

// TestMaxInflightRPCsBackpressureNotDropped verifies the per-peer limit
// backpressures rather than drops: with the subnet cap disabled and a per-peer
// limit of 1, a second RPC neither errors nor completes while the first holds
// the slot, then succeeds once the slot is freed.
func TestMaxInflightRPCsBackpressureNotDropped(t *testing.T) {
	log := zaptest.NewLogger(t)
	srv, bm := newBlockingSyncer(t, log.Named("srv"),
		syncer.WithMaxInflightRPCsPerSubnet(0),
		syncer.WithMaxInflightRPCs(1))

	c1, cm1 := newQuietClient(t, log.Named("c1"))
	p1, err := c1.Connect(context.Background(), srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	hist := []types.BlockID{cm1.Tip().ID}

	// RPC #1 occupies the single per-peer slot and blocks in the handler.
	go p1.SendV2Blocks(context.Background(), hist, 10, 30*time.Second)
	waitEntered(t, bm.entered, 1, 5*time.Second)

	// RPC #2 must be backpressured: while #1 holds the slot it neither errors
	// nor completes, and never reaches the handler.
	errCh := make(chan error, 1)
	go func() {
		_, _, err := p1.SendV2Blocks(context.Background(), hist, 10, 30*time.Second)
		errCh <- err
	}()
	select {
	case err := <-errCh:
		t.Fatalf("second RPC returned while the slot was held (err=%v); expected backpressure", err)
	case <-time.After(time.Second):
	}
	select {
	case <-bm.entered:
		t.Fatal("backpressured RPC reached the handler before the slot was freed")
	default:
	}

	// releasing #1 frees the slot; #2 then proceeds and completes successfully.
	bm.unblock()
	if err := <-errCh; err != nil {
		t.Fatalf("backpressured RPC failed after the slot was freed: %v", err)
	}
}

// forkManager serves a limited number of headers per request and counts
// requests, simulating a peer whose chain spans several sync batches.
type forkManager struct {
	headerLimit uint64
	headerReqs  atomic.Uint64
	blockReqs   atomic.Uint64
	*chain.Manager
}

func (fm *forkManager) Headers(index types.ChainIndex, maxHeaders uint64) ([]types.BlockHeader, uint64, error) {
	fm.headerReqs.Add(1)
	return fm.Manager.Headers(index, min(maxHeaders, fm.headerLimit))
}

func (fm *forkManager) BlocksForHistory(history []types.BlockID, maxBlocks uint64) ([]types.Block, uint64, error) {
	fm.blockReqs.Add(1)
	return fm.Manager.BlocksForHistory(history, maxBlocks)
}

// newForkPeer starts a syncer serving at most headerLimit headers per request
// from a chain of the given length, mined to addr. Its own sync loop is
// disabled so it never adopts our chain.
func newForkPeer(t testing.TB, headerLimit uint64, addr types.Address, blocks int) (*syncer.Syncer, *forkManager) {
	t.Helper()

	n, genesis := testutil.Network()
	store, err := chain.NewDBStore(chain.NewMemDB(), n, genesis, nil)
	if err != nil {
		t.Fatal(err)
	}
	fm := &forkManager{headerLimit: headerLimit, Manager: chain.NewManager(store)}
	testutil.MineBlocks(t, fm.Manager, addr, blocks)

	l, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })

	s := syncer.New(l, fm, testutil.NewEphemeralPeerStore(), gateway.Header{
		GenesisID:  genesis.ID(),
		UniqueID:   gateway.GenerateUniqueID(),
		NetAddress: l.Addr().String(),
	}, syncer.WithSyncInterval(time.Hour)) // effectively disabled
	go s.Run()
	t.Cleanup(func() { s.Close() })
	return s, fm
}

// waitForTip blocks until cm reaches want.
func waitForTip(t testing.TB, cm *chain.Manager, want types.ChainIndex, msg string) {
	t.Helper()
	for range 100 {
		if cm.Tip() == want {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("%s: expected tip %v, got %v", msg, want, cm.Tip())
}

// TestForkPeerNotResynced verifies that we stop syncing from a peer on a fork
// that never becomes our best chain: we walk their headers once, download no
// blocks, and don't walk them again every sync interval.
func TestForkPeerNotResynced(t *testing.T) {
	log := zaptest.NewLogger(t)

	// s1 has the longer chain
	s1, cm1 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer1")))
	defer s1.Close()
	testutil.MineBlocks(t, cm1, types.VoidAddress, 20)

	// s2 is on a shorter fork, serving 5 headers at a time so it always reports
	// headers remaining
	s2, fm := newForkPeer(t, 5, types.Address{1}, 10)

	s1Tip := cm1.Tip()

	if _, err := s1.Connect(context.Background(), s2.Addr()); err != nil {
		t.Fatal(err)
	}

	// wait for s1 to walk the fork peer's headers
	for range 100 {
		if fm.headerReqs.Load() > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if fm.headerReqs.Load() == 0 {
		t.Fatal("s1 never requested headers from the fork peer")
	}

	// allow any in-flight rounds to settle
	time.Sleep(time.Second)
	settledHeaders := fm.headerReqs.Load()
	time.Sleep(2 * time.Second) // ~20 sync intervals
	if reqs := fm.headerReqs.Load(); reqs != settledHeaders {
		t.Fatalf("s1 kept starting sync rounds with the fork peer: %v more header requests", reqs-settledHeaders)
	}

	if reqs := fm.blockReqs.Load(); reqs != 0 {
		t.Fatalf("s1 downloaded %v block batches from a chain that never outweighed ours", reqs)
	}

	peers := s1.Peers()
	if len(peers) != 1 {
		t.Fatalf("expected 1 peer, got %v", len(peers))
	} else if !peers[0].Synced() {
		t.Fatal("fork peer that did not extend our chain should be marked synced")
	}

	if cm1.Tip() != s1Tip {
		t.Fatalf("s1 tip should not have changed: expected %v, got %v", s1Tip, cm1.Tip())
	}

	// our tip moving is not a reason to ask again; only a relay from them is
	testutil.MineBlocks(t, cm1, types.VoidAddress, 1)
	time.Sleep(time.Second) // ~10 sync intervals
	if reqs := fm.headerReqs.Load(); reqs != settledHeaders {
		t.Fatalf("s1 re-synced the fork peer after its own tip moved: %v more header requests", reqs-settledHeaders)
	} else if reqs := fm.blockReqs.Load(); reqs != 0 {
		t.Fatalf("s1 downloaded %v block batches after its own tip moved", reqs)
	}
}

// TestSyncAcrossBatches verifies that we keep syncing from a peer with more
// headers than a single batch can carry.
func TestSyncAcrossBatches(t *testing.T) {
	log := zaptest.NewLogger(t)

	// s1 starts at genesis
	s1, cm1 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer1")))
	defer s1.Close()

	// s2 has 20 blocks but serves 5 headers at a time, so catching up takes
	// several batches
	s2, fm := newForkPeer(t, 5, types.VoidAddress, 20)

	if _, err := s1.Connect(context.Background(), s2.Addr()); err != nil {
		t.Fatal(err)
	}
	waitForTip(t, cm1, fm.Manager.Tip(), "s1 did not catch up")
}

// TestHeavierForkAcrossBatches verifies that we adopt a peer's chain that is
// heavier than ours overall, even though its first batch of headers is not.
func TestHeavierForkAcrossBatches(t *testing.T) {
	log := zaptest.NewLogger(t)

	// s1 has a short chain of its own
	s1, cm1 := newTestSyncer(t, syncer.WithLogger(log.Named("syncer1")))
	defer s1.Close()
	testutil.MineBlocks(t, cm1, types.VoidAddress, 10)

	// s2's fork is heavier, but its first 5-header batch is shorter than s1's
	// chain and does not trigger a reorg
	s2, fm := newForkPeer(t, 5, types.Address{1}, 30)

	if _, err := s1.Connect(context.Background(), s2.Addr()); err != nil {
		t.Fatal(err)
	}
	waitForTip(t, cm1, fm.Manager.Tip(), "s1 did not adopt the heavier chain")
}

// dialPeer connects to s and completes a handshake declaring netAddr and id.
func dialPeer(t *testing.T, s *syncer.Syncer, netAddr string, id gateway.UniqueID) (*gateway.Transport, error) {
	t.Helper()
	conn, err := net.Dial("tcp", s.Addr())
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { conn.Close() })
	return handshake(conn, netAddr, id)
}

func handshake(conn net.Conn, netAddr string, id gateway.UniqueID) (*gateway.Transport, error) {
	_, genesis := testutil.Network()
	return gateway.Dial(conn, gateway.Header{
		GenesisID:  genesis.ID(),
		UniqueID:   id,
		NetAddress: netAddr,
	})
}

func waitForPeers(t *testing.T, s *syncer.Syncer, n int) {
	t.Helper()
	for start := time.Now(); len(s.Peers()) != n; time.Sleep(10 * time.Millisecond) {
		if time.Since(start) > 5*time.Second {
			t.Fatalf("expected %d peers, got %d", n, len(s.Peers()))
		}
	}
}

// isClosed reports whether the remote end closed tr within d.
func isClosed(tr *gateway.Transport, d time.Duration) bool {
	errCh := make(chan error, 1)
	go func() {
		_, err := tr.AcceptStream()
		errCh <- err
	}()
	select {
	case err := <-errCh:
		return err != nil
	case <-time.After(d):
		return false
	}
}

func TestPeersSameAddress(t *testing.T) {
	s, _ := newTestSyncer(t, syncer.WithLogger(zaptest.NewLogger(t)))
	t.Cleanup(func() { s.Close() })

	// distinct nodes behind the same address can all connect
	ids := []gateway.UniqueID{gateway.GenerateUniqueID(), gateway.GenerateUniqueID(), gateway.GenerateUniqueID()}
	for _, id := range ids {
		if _, err := dialPeer(t, s, "127.0.0.1:9999", id); err != nil {
			t.Fatal(err)
		}
	}
	waitForPeers(t, s, len(ids))

	// a repeated unique ID is rejected
	tr, err := dialPeer(t, s, "127.0.0.1:9999", ids[0])
	if err != nil {
		t.Fatal(err)
	} else if !isClosed(tr, 5*time.Second) {
		t.Fatal("expected duplicate connection to be closed")
	} else if n := len(s.Peers()); n != len(ids) {
		t.Fatalf("expected %d peers, got %d", len(ids), n)
	}
}

// bannedCountPeerStore counts Banned calls, which allowConnect makes once per
// inbound connection.
type bannedCountPeerStore struct {
	*testutil.EphemeralPeerStore
	calls atomic.Int64
}

func (ps *bannedCountPeerStore) Banned(addr string) (bool, error) {
	ps.calls.Add(1)
	return ps.EphemeralPeerStore.Banned(addr)
}

func TestMaxInboundPeersConcurrent(t *testing.T) {
	const maxInbound, dials = 2, 10
	ps := &bannedCountPeerStore{EphemeralPeerStore: testutil.NewEphemeralPeerStore()}
	s, _ := newTestSyncerWithStore(t, ps, syncer.WithLogger(zaptest.NewLogger(t)), syncer.WithMaxInboundPeers(maxInbound))
	t.Cleanup(func() { s.Close() })

	// open every connection and let allowConnect pass for all of them before
	// any handshake, so only the recheck in addPeer can enforce the limit
	conns := make([]net.Conn, dials)
	for i := range conns {
		conn, err := net.Dial("tcp", s.Addr())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		conns[i] = conn
	}
	for start := time.Now(); ps.calls.Load() < dials; time.Sleep(10 * time.Millisecond) {
		if time.Since(start) > 5*time.Second {
			t.Fatalf("expected %d allowConnect calls, got %d", dials, ps.calls.Load())
		}
	}

	trs := make([]*gateway.Transport, dials)
	var wg sync.WaitGroup
	for i, conn := range conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var err error
			if trs[i], err = handshake(conn, "127.0.0.1:9999", gateway.GenerateUniqueID()); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	waitForPeers(t, s, maxInbound)

	var closed atomic.Int64
	for _, tr := range trs {
		if tr == nil {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if isClosed(tr, time.Second) {
				closed.Add(1)
			}
		}()
	}
	wg.Wait()
	if n := closed.Load(); n != dials-maxInbound {
		t.Fatalf("expected %d rejected connections, got %d", dials-maxInbound, n)
	} else if n := len(s.Peers()); n != maxInbound {
		t.Fatalf("expected %d peers, got %d", maxInbound, n)
	}
}

func TestParallelSyncInvalidCheckpoint(t *testing.T) {
	n, genesis := testutil.V2Network()

	newSyncer := func(cm *chain.Manager, interval time.Duration) *syncer.Syncer {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		s := syncer.New(l, cm, testutil.NewEphemeralPeerStore(), gateway.Header{
			GenesisID:  genesis.ID(),
			UniqueID:   gateway.GenerateUniqueID(),
			NetAddress: l.Addr().String(),
		}, syncer.WithSyncInterval(interval))
		t.Cleanup(func() {
			s.Close()
			l.Close()
		})
		go s.Run()
		return s
	}

	store, err := chain.NewDBStore(chain.NewMemDB(), n, genesis, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := chain.NewManager(store)
	testutil.MineBlocks(t, cm, types.VoidAddress, 5)
	parent := cm.TipState()
	testutil.MineBlocks(t, cm, types.VoidAddress, 1)
	tip := cm.Tip()

	// inflate the tip's miner payout, which doesn't change its ID
	b, _ := cm.Block(tip.ID)
	b.MinerPayouts = []types.SiacoinOutput{{
		Address: b.MinerPayouts[0].Address,
		Value:   b.MinerPayouts[0].Value.Mul64(1000),
	}}
	if b.ID() != tip.ID {
		t.Fatal("expected block ID to be unchanged")
	}

	// mine a heavier chain on top of the inflated block
	badStore, err := chain.NewDBStoreAtCheckpoint(chain.NewMemDB(), parent, b, nil)
	if err != nil {
		t.Fatal(err)
	}
	badCM := chain.NewManager(badStore)
	testutil.MineBlocks(t, badCM, types.VoidAddress, 10)

	s := newSyncer(cm, 100*time.Millisecond)
	badSyncer := newSyncer(badCM, time.Hour) // don't sync from the victim
	p, err := s.Connect(context.Background(), badSyncer.Addr())
	if err != nil {
		t.Fatal(err)
	}

	// the peer should be banned without its chain being adopted
	for range 100 {
		if p.Err() != nil || cm.Tip() != tip {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if cm.Tip() != tip {
		t.Fatalf("adopted invalid chain: expected tip %v, got %v", tip, cm.Tip())
	} else if !errors.Is(p.Err(), syncer.ErrPeerBanned) {
		t.Fatalf("expected peer to be banned, got %v", p.Err())
	}
}
