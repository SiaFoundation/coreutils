package chain

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"
	"time"

	"go.sia.tech/core/consensus"
	"go.sia.tech/core/types"
	"go.uber.org/zap"
	"lukechampine.com/frand"
)

var (
	// ErrMissingBlock is returned when we do not have a block at the given
	// index.
	ErrMissingBlock = errors.New("missing block at index")
	// ErrFutureBlock is returned when a block's timestamp is too far in the future.
	ErrFutureBlock = errors.New("block's timestamp is too far in the future")

	// ErrInvalidElementProof is returned when an element proof update fails
	ErrInvalidElementProof = errors.New("invalid element proof")
)

// An ApplyUpdate reflects the changes to the blockchain resulting from the
// addition of a block.
type ApplyUpdate struct {
	consensus.ApplyUpdate

	Block types.Block
	State consensus.State // post-application
}

// A RevertUpdate reflects the changes to the blockchain resulting from the
// removal of a block.
type RevertUpdate struct {
	consensus.RevertUpdate

	Block types.Block
	State consensus.State // post-reversion, i.e. pre-application
}

// A Store durably commits blockchain data to storage.
type Store interface {
	// Snapshot returns a read-only snapshot of the Store's data as of the most
	// recent Flush. Snapshots are unaffected by concurrent scratchpad writes
	// and Flushes. The release function must be called when the snapshot is no
	// longer needed; failure to do so may pin resources indefinitely and
	// prevent the Store from shutting down.
	Snapshot() (ss StoreSnapshot, release func())
	// Scratchpad returns a handle to the current scratchpad, which observes
	// the Store's uncommitted data.
	Scratchpad() StoreScratchpad
}

// A StoreSnapshot is a consistent view of blockchain state as of a particular
// tip.
type StoreSnapshot interface {
	TipState() consensus.State
	BestIndex(height uint64) (types.ChainIndex, bool)
	Block(id types.BlockID) (types.Block, *consensus.V1BlockSupplement, bool)
	Header(id types.BlockID) (types.BlockHeader, bool)
	State(id types.BlockID) (consensus.State, bool)

	SupplementTipTransaction(txn types.Transaction) consensus.V1TransactionSupplement
	SupplementTipBlock(b types.Block) consensus.V1BlockSupplement

	ExpiringFileContractIDs(height uint64) []types.FileContractID
	AncestorTimestamp(id types.BlockID) (time.Time, bool)
}

// A StoreScratchpad accumulates writes to a Store. Its methods observe the
// accumulated writes; in particular, ApplyBlock and RevertBlock update the
// tip state reported by TipState. It is not safe for concurrent use.
//
// Implementations are allowed to call Flush internally, so long as they do so
// in a way that preserves the consistency of the resulting snapshot. In
// general, flushing after a method is safe, while flushing mid-method is not.
type StoreScratchpad interface {
	StoreSnapshot

	AddState(cs consensus.State)
	AddBlock(b types.Block, bs *consensus.V1BlockSupplement)
	PruneBlock(id types.BlockID)

	OverwriteExpiringFileContractIDs(height uint64, ids []types.FileContractID)

	ApplyBlock(s consensus.State, cau consensus.ApplyUpdate)
	RevertBlock(s consensus.State, cru consensus.RevertUpdate)

	Flush() error
}

// blockAndParent returns the block with the specified ID, along with its parent
// state.
func blockAndParent(ss StoreSnapshot, id types.BlockID) (types.Block, *consensus.V1BlockSupplement, consensus.State, bool) {
	b, bs, ok := ss.Block(id)
	cs, ok2 := ss.State(b.ParentID)
	return b, bs, cs, ok && ok2
}

// A Manager tracks multiple blockchains and identifies the best valid
// chain.
type Manager struct {
	store                     Store
	onReorg                   map[[16]byte]func(types.ChainIndex)
	onPool                    map[[16]byte]func()
	expiringFileContractOrder map[types.BlockID][]types.FileContractID

	// configuration options
	log *zap.Logger

	txpool struct {
		txns      []types.Transaction
		v2txns    []types.V2Transaction
		indices   map[types.TransactionID]int
		ms        *consensus.MidState
		weight    uint64
		medianFee *types.Currency
	}

	// guards scratchpad and txpool
	mu sync.Mutex
}

// scratchpad is called (and its 'unlock' function deferred) at the top of all
// Manager methods that mutate state.
func (m *Manager) scratchpad() (sp StoreScratchpad, unlock func()) {
	m.mu.Lock()
	// NOTE: sync.Once makes it possible to unlock before the end of a function
	// without causing the 'defer unlock()' to panic
	var once sync.Once
	return m.store.Scratchpad(), func() { once.Do(m.mu.Unlock) }
}

// snapshot is called at the top of all Manager methods that read state.
func (m *Manager) snapshot() (ss StoreSnapshot, release func()) {
	return m.store.Snapshot()
}

// TipState returns the consensus state for the current tip.
func (m *Manager) TipState() consensus.State {
	ss, release := m.snapshot()
	defer release()
	return ss.TipState()
}

// Tip returns the tip of the best known valid chain.
func (m *Manager) Tip() types.ChainIndex {
	return m.TipState().Index
}

// Block returns the block with the specified ID.
func (m *Manager) Block(id types.BlockID) (types.Block, bool) {
	ss, release := m.snapshot()
	defer release()
	b, _, ok := ss.Block(id)
	return b, ok
}

// State returns the state with the specified ID.
func (m *Manager) State(id types.BlockID) (consensus.State, bool) {
	ss, release := m.snapshot()
	defer release()
	return ss.State(id)
}

// BestIndex returns the index of the block at the specified height within the
// best chain.
func (m *Manager) BestIndex(height uint64) (types.ChainIndex, bool) {
	ss, release := m.snapshot()
	defer release()
	return ss.BestIndex(height)
}

// MinReorgIndex returns the index on the best chain below which the manager
// cannot perform a reorg.
func (m *Manager) MinReorgIndex() types.ChainIndex {
	ss, release := m.snapshot()
	defer release()
	index := ss.TipState().Index
	for index.Height > 0 {
		prevIndex, ok := ss.BestIndex(index.Height - 1)
		_, _, ok2 := ss.Block(prevIndex.ID)
		if !ok || !ok2 {
			break
		}
		index = prevIndex
	}
	return index
}

// History returns a set of block IDs that span the best chain, beginning with
// the 10 most-recent blocks, and subsequently spaced exponentionally farther
// apart until reaching the genesis block.
func (m *Manager) History() ([32]types.BlockID, error) {
	ss, release := m.snapshot()
	defer release()

	tipHeight := ss.TipState().Index.Height
	histHeight := func(i int) uint64 {
		offset := uint64(i)
		if offset >= 10 {
			offset = 7 + 1<<(i-8) // strange, but it works
		}
		if offset > tipHeight {
			offset = tipHeight
		}
		return tipHeight - offset
	}
	var history [32]types.BlockID
	for i := range history {
		index, ok := ss.BestIndex(histHeight(i))
		if !ok {
			break
		}
		history[i] = index.ID
	}
	return history, nil
}

// Headers returns up to max consecutive headers starting from supplied index,
// which must be on the best chain. It also returns the number of headers
// between the end of the returned slice and the current tip.
func (m *Manager) Headers(index types.ChainIndex, maxHeaders uint64) ([]types.BlockHeader, uint64, error) {
	ss, release := m.snapshot()
	defer release()
	tip := ss.TipState()
	if bestIndex, ok := ss.BestIndex(index.Height); !ok || bestIndex != index {
		return nil, 0, fmt.Errorf("index %v is not on our best chain", index)
	}
	maxHeaders = min(maxHeaders, tip.Index.Height-index.Height)
	headers := make([]types.BlockHeader, maxHeaders)
	for i := range headers {
		index, _ := ss.BestIndex(index.Height + uint64(i) + 1)
		bh, ok := ss.Header(index.ID)
		if !ok {
			return nil, 0, fmt.Errorf("missing block header %v", index)
		}
		headers[i] = bh
	}
	return headers, tip.Index.Height - (index.Height + maxHeaders), nil
}

// BlocksForHistory returns up to maxBlocks consecutive blocks from the best
// chain, starting from the "attach point" -- the first ID in the history that
// is present in the best chain (or, if no match is found, genesis). It also
// returns the number of blocks between the end of the returned slice and the
// current tip.
func (m *Manager) BlocksForHistory(history []types.BlockID, maxBlocks uint64) ([]types.Block, uint64, error) {
	ss, release := m.snapshot()
	defer release()
	tip := ss.TipState()
	var attachHeight uint64
	for _, id := range history {
		if cs, ok := ss.State(id); !ok {
			continue
		} else if index, ok := ss.BestIndex(cs.Index.Height); ok && index == cs.Index {
			attachHeight = cs.Index.Height
			break
		}
	}
	if maxBlocks > tip.Index.Height-attachHeight {
		maxBlocks = tip.Index.Height - attachHeight
	}
	blocks := make([]types.Block, maxBlocks)
	for i := range blocks {
		index, ok := ss.BestIndex(attachHeight + uint64(i) + 1)
		if !ok {
			return nil, 0, fmt.Errorf("unknown block at height %v", attachHeight+uint64(i)+1)
		}
		b, _, ok := ss.Block(index.ID)
		if !ok {
			return nil, 0, fmt.Errorf("missing block %v", index)
		}
		blocks[i] = b
	}
	return blocks, tip.Index.Height - (attachHeight + maxBlocks), nil
}

// AddBlocks ingests a chain of blocks. If the blocks are valid, the chain they
// belong to may become the new best chain, triggering a reorg.
func (m *Manager) AddBlocks(blocks []types.Block) error {
	sp, unlock := m.scratchpad()
	defer unlock()
	if len(blocks) == 0 {
		return nil
	}

	log := m.log.Named("AddBlocks")

	cs := sp.TipState()
	for _, b := range blocks {
		bid := b.ID()
		var ok bool
		if _, bs, _ := sp.Block(bid); bs != nil {
			// already have this block
			cs, _ = sp.State(bid)
			continue
		} else if b.ParentID != cs.Index.ID {
			if cs, ok = sp.State(b.ParentID); !ok {
				return fmt.Errorf("missing parent state for block %v", bid)
			}
		}
		if b.Timestamp.After(cs.MaxFutureTimestamp(time.Now())) {
			return ErrFutureBlock
		} else if err := consensus.ValidateOrphan(cs, b); err != nil {
			return fmt.Errorf("block %v is invalid: %w", types.ChainIndex{Height: cs.Index.Height + 1, ID: bid}, err)
		}
		ancestorTimestamp, ok := sp.AncestorTimestamp(b.ParentID)
		if !ok {
			return fmt.Errorf("missing ancestor timestamp for block %v", b.ParentID)
		}
		cs = consensus.ApplyHeader(cs, b.Header(), ancestorTimestamp)
		sp.AddState(cs)
		sp.AddBlock(b, nil)
		log.Debug("added block", zap.Uint64("height", cs.Index.Height), zap.Stringer("id", bid))
	}

	// if this chain is now the best chain, trigger a reorg
	if cs.SufficientlyHeavierThan(sp.TipState()) {
		oldTip := sp.TipState().Index
		log.Debug("reorging to", zap.Stringer("current", oldTip), zap.Stringer("target", cs.Index))
		if err := m.reorgTo(sp, cs.Index); err != nil {
			if err := m.reorgTo(sp, oldTip); err != nil {
				return fmt.Errorf("failed to revert failed reorg: %w", err)
			}
			return fmt.Errorf("reorg failed: %w", err)
		}
		// notify listeners, without holding the write lock
		tip := sp.TipState().Index
		fns := make([]func(), 0, len(m.onReorg)+len(m.onPool))
		for _, fn := range m.onReorg {
			fns = append(fns, func() { fn(tip) })
		}
		for _, fn := range m.onPool {
			fns = append(fns, fn)
		}
		unlock()
		for _, fn := range fns {
			fn()
		}
	}
	return nil
}

// AddValidatedV2Blocks ingests a chain of v2 blocks. The blocks must already be
// validated, and the first block's parent must be known. If the chain has
// sufficient work, it may become the new best chain, triggering a reorg.
func (m *Manager) AddValidatedV2Blocks(blocks []types.Block, states []consensus.State) error {
	sp, unlock := m.scratchpad()
	defer unlock()
	if len(blocks) == 0 {
		return nil
	} else if len(states) != len(blocks) {
		return errors.New("chain: expected same number of blocks and states")
	}
	if _, ok := sp.State(blocks[0].ParentID); !ok {
		return fmt.Errorf("missing parent for block %v", blocks[0].ParentID)
	}
	for i := range blocks {
		if blocks[i].V2 == nil {
			return errors.New("only v2 blocks can be pre-validated")
		}
		sp.AddBlock(blocks[i], &consensus.V1BlockSupplement{})
		sp.AddState(states[i])
	}

	// if this chain is now the best chain, trigger a reorg
	cs := states[len(states)-1]
	if cs.SufficientlyHeavierThan(sp.TipState()) {
		oldTip := sp.TipState().Index
		m.log.Debug("reorging", zap.Stringer("current", oldTip), zap.Stringer("target", cs.Index))
		if err := m.reorgTo(sp, cs.Index); err != nil {
			if err := m.reorgTo(sp, oldTip); err != nil {
				return fmt.Errorf("failed to revert failed reorg: %w", err)
			}
			return fmt.Errorf("reorg failed: %w", err)
		}
		// release lock while notifying listeners
		tip := sp.TipState().Index
		fns := make([]func(), 0, len(m.onReorg)+len(m.onPool))
		for _, fn := range m.onReorg {
			fns = append(fns, func() { fn(tip) })
		}
		for _, fn := range m.onPool {
			fns = append(fns, fn)
		}
		unlock()
		for _, fn := range fns {
			fn()
		}
	}
	return nil
}

func (m *Manager) overwriteExpirations(b types.Block, bs *consensus.V1BlockSupplement) error {
	order, ok := m.expiringFileContractOrder[b.ID()]
	if !ok {
		return nil
	}
	if len(bs.ExpiringFileContracts) != len(order) {
		return fmt.Errorf("expiring file contract order length mismatch in block %v: expected %d, got %d", b.ID(), len(order), len(bs.ExpiringFileContracts))
	}
	elements := make(map[types.FileContractID]types.FileContractElement)
	for _, fce := range bs.ExpiringFileContracts {
		elements[fce.ID] = fce
	}
	bs.ExpiringFileContracts = bs.ExpiringFileContracts[:0]
	for _, fcID := range order {
		if fce, ok := elements[fcID]; ok {
			bs.ExpiringFileContracts = append(bs.ExpiringFileContracts, fce)
		} else {
			return fmt.Errorf("missing expiring file contract %v in block %v", fcID, b.ID())
		}
	}
	return nil
}

// revertTip reverts the current tip.
func (m *Manager) revertTip(sp StoreScratchpad) error {
	tip := sp.TipState()
	b, bs, cs, ok := blockAndParent(sp, tip.Index.ID)
	if !ok {
		return fmt.Errorf("%w %v", ErrMissingBlock, tip.Index)
	}
	cru := consensus.RevertBlock(cs, b, *bs)
	sp.RevertBlock(cs, cru)
	m.revertPoolUpdate(cru, cs)

	// re-add the block's txns so that subsequent applies update their proofs;
	// skip fee-less ones (e.g. coinbase) to prevent spam
	var txns []types.Transaction
	for _, txn := range b.Transactions {
		if len(txn.MinerFees) > 0 {
			txns = append(txns, txn)
		}
	}
	var v2txns []types.V2Transaction
	for _, txn := range b.V2Transactions() {
		if !txn.MinerFee.IsZero() {
			v2txns = append(v2txns, txn)
		}
	}
	m.txpool.txns = append(txns, m.txpool.txns...)
	m.txpool.v2txns = append(v2txns, m.txpool.v2txns...)
	return nil
}

// applyTip adds a block to the current tip.
func (m *Manager) applyTip(sp StoreScratchpad, index types.ChainIndex) error {
	tip := sp.TipState()
	var cs consensus.State
	var cau consensus.ApplyUpdate
	b, bs, ok := sp.Block(index.ID)
	if !ok {
		return fmt.Errorf("%w %v", ErrMissingBlock, index)
	} else if b.ParentID != tip.Index.ID {
		panic("applyTip called with non-attaching block")
	} else if bs == nil {
		bs = new(consensus.V1BlockSupplement)
		*bs = sp.SupplementTipBlock(b)
		if err := m.overwriteExpirations(b, bs); err != nil {
			return fmt.Errorf("failed to overwrite expiring file contract order in block %v: %w", index, err)
		} else if err := consensus.ValidateBlock(tip, b, *bs); err != nil {
			return fmt.Errorf("block %v is invalid: %w", index, err)
		}
		ancestorTimestamp, ok := sp.AncestorTimestamp(b.ParentID)
		if !ok {
			return fmt.Errorf("missing ancestor timestamp for block %v", b.ParentID)
		}
		cs, cau = consensus.ApplyBlock(tip, b, *bs, ancestorTimestamp)
		sp.AddState(cs)
		sp.AddBlock(b, bs)
	} else {
		ancestorTimestamp, ok := sp.AncestorTimestamp(b.ParentID)
		if !ok {
			return fmt.Errorf("missing ancestor timestamp for block %v", b.ParentID)
		} else if err := m.overwriteExpirations(b, bs); err != nil {
			return fmt.Errorf("failed to overwrite expiring file contract order in block %v: %w", index, err)
		}
		cs, cau = consensus.ApplyBlock(tip, b, *bs, ancestorTimestamp)
	}
	sp.ApplyBlock(cs, cau)
	m.applyPoolUpdate(cau, cs)
	return nil
}

func (m *Manager) reorgPath(ss StoreSnapshot, a, b types.ChainIndex, maxLen int) (revert, apply []types.ChainIndex, err error) {
	// helper function for "rewinding" to the parent index
	rewind := func(index *types.ChainIndex) bool {
		if len(revert)+len(apply) > maxLen {
			err = fmt.Errorf("reorg path is too long (-%d +%d, max %d)", len(revert), len(apply), maxLen)
			return false
		}
		bh, ok := ss.Header(index.ID)
		if !ok {
			err = fmt.Errorf("%w %v", ErrMissingBlock, *index)
		} else {
			*index = types.ChainIndex{Height: index.Height - 1, ID: bh.ParentID}
		}
		return ok
	}

	// rewind a or b until their heights match
	for a.Height > b.Height {
		revert = append(revert, a)
		if !rewind(&a) {
			return
		}
	}
	for b.Height > a.Height {
		apply = append(apply, b)
		if !rewind(&b) {
			return
		}
	}

	// special case: if a is uninitialized, we're starting from genesis
	if a == (types.ChainIndex{}) {
		a, _ = ss.BestIndex(0)
		apply = append(apply, a)
	}

	// now rewind both until we reach a common ancestor
	for a != b {
		revert = append(revert, a)
		apply = append(apply, b)
		if !rewind(&a) || !rewind(&b) {
			return
		}
	}

	slices.Reverse(apply)
	return
}

func (m *Manager) reorgTo(sp StoreScratchpad, index types.ChainIndex) error {
	revert, apply, err := m.reorgPath(sp, sp.TipState().Index, index, math.MaxInt)
	if err != nil {
		return err
	}
	for range revert {
		if err := m.revertTip(sp); err != nil {
			return fmt.Errorf("couldn't revert block %v: %w", sp.TipState().Index, err)
		}
	}
	for _, index := range apply {
		if err := m.applyTip(sp, index); err != nil {
			return fmt.Errorf("couldn't apply block %v: %w", index, err)
		}
	}
	if err := sp.Flush(); err != nil {
		return err
	}

	// invalidate txpool caches
	m.txpool.ms = nil
	m.txpool.medianFee = nil
	return nil
}

// PruneBlocks prunes any blocks below the specified height from the store. This
// should only be called after all subscribers have processed blocks up to the
// specified height.
//
// Once the blocks are removed, they cannot be re-added without resyncing from
// genesis.
//
// This can take a while depending on the number of blocks it is recommended to
// call this frequently to avoid a large backlog.
//
// Pruned blocks are not guaranteed to be removed immediately, only eventually.
func (m *Manager) PruneBlocks(height uint64) {
	sp, unlock := m.scratchpad()
	defer unlock()

	for h := height; h > 0; h-- {
		index, ok := sp.BestIndex(h - 1)
		if !ok {
			break // block does not exist
		} else if _, _, ok := sp.Block(index.ID); !ok {
			break // block does not exist
		}
		sp.PruneBlock(index.ID)
	}
}

// UpdatesSince returns at most max updates on the path between index and the
// Manager's current tip.
func (m *Manager) UpdatesSince(index types.ChainIndex, maxBlocks int) (rus []RevertUpdate, aus []ApplyUpdate, err error) {
	ss, release := m.snapshot()
	defer release()
	tip := ss.TipState()
	onBestChain := func(index types.ChainIndex) bool {
		bi, _ := ss.BestIndex(index.Height)
		return bi.ID == index.ID || index == types.ChainIndex{}
	}

	for index != tip.Index && len(rus)+len(aus) < maxBlocks {
		// revert until we are on the best chain, then apply
		if !onBestChain(index) {
			b, bs, cs, ok := blockAndParent(ss, index.ID)
			if !ok {
				return nil, nil, fmt.Errorf("%w %v", ErrMissingBlock, index)
			} else if bs == nil {
				return nil, nil, fmt.Errorf("missing supplement for block %v", index)
			}
			cru := consensus.RevertBlock(cs, b, *bs)
			rus = append(rus, RevertUpdate{cru, b, cs})
			index = cs.Index
		} else {
			// special case: if index is uninitialized, we're starting from genesis
			if index == (types.ChainIndex{}) {
				index, _ = ss.BestIndex(0)
			} else {
				index, _ = ss.BestIndex(index.Height + 1)
			}
			b, bs, cs, ok := blockAndParent(ss, index.ID)
			if !ok {
				return nil, nil, fmt.Errorf("%w %v", ErrMissingBlock, index)
			} else if bs == nil {
				return nil, nil, fmt.Errorf("missing supplement for block %v", index)
			}
			ancestorTimestamp, ok := ss.AncestorTimestamp(b.ParentID)
			if !ok && index.Height != 0 {
				return nil, nil, fmt.Errorf("missing ancestor timestamp for block %v", b.ParentID)
			}
			cs, cau := consensus.ApplyBlock(cs, b, *bs, ancestorTimestamp)
			aus = append(aus, ApplyUpdate{cau, b, cs})
		}
	}
	return
}

// OnReorg adds fn to the set of functions that are called whenever the best
// chain changes. The fn is called with the new tip. It returns a function that
// removes fn from the set.
func (m *Manager) OnReorg(fn func(types.ChainIndex)) (cancel func()) {
	_, unlock := m.scratchpad()
	defer unlock()
	key := frand.Entropy128()
	m.onReorg[key] = fn
	return func() {
		_, unlock := m.scratchpad()
		defer unlock()
		delete(m.onReorg, key)
	}
}

// OnPoolChange adds fn to the set of functions that are called whenever the
// transaction pool may have changed. It returns a function that removes fn from
// the set.
func (m *Manager) OnPoolChange(fn func()) (cancel func()) {
	_, unlock := m.scratchpad()
	defer unlock()
	key := frand.Entropy128()
	m.onPool[key] = fn
	return func() {
		_, unlock := m.scratchpad()
		defer unlock()
		delete(m.onPool, key)
	}
}

func (m *Manager) revalidatePool(ss StoreSnapshot) {
	log := m.log.Named("revalidatePool")
	tip := ss.TipState()
	txpoolMaxWeight := tip.MaxBlockWeight() * 10
	if m.txpool.ms != nil && m.txpool.weight < txpoolMaxWeight {
		return
	}
	// if the pool is full, remove low-fee transactions until we are below 75%
	//
	// NOTE: ideally we would consider the total fees of each *set* of dependent
	// transactions, but that's expensive; this approach should work fine in
	// practice.
	if m.txpool.weight >= txpoolMaxWeight {
		// sort txns by fee without modifying the actual pool slice
		type feeTxn struct {
			index  int
			fees   types.Currency
			weight uint64
			v2     bool
		}
		txnFees := make([]feeTxn, 0, len(m.txpool.txns)+len(m.txpool.v2txns))
		for i, txn := range m.txpool.txns {
			txnFees = append(txnFees, feeTxn{
				index:  i,
				fees:   txn.TotalFees(),
				weight: tip.TransactionWeight(txn),
			})
		}
		for i, txn := range m.txpool.v2txns {
			txnFees = append(txnFees, feeTxn{
				index:  i,
				fees:   txn.MinerFee,
				weight: tip.V2TransactionWeight(txn),
				v2:     true,
			})
		}
		sort.Slice(txnFees, func(i, j int) bool {
			return txnFees[i].fees.Div64(txnFees[i].weight).Cmp(txnFees[j].fees.Div64(txnFees[j].weight)) < 0
		})
		for m.txpool.weight >= (txpoolMaxWeight*3)/4 && len(txnFees) > 0 {
			m.txpool.weight -= txnFees[0].weight
			txnFees = txnFees[1:]
		}
		sort.Slice(txnFees, func(i, j int) bool {
			return txnFees[i].index < txnFees[j].index
		})
		rem := m.txpool.txns[:0]
		v2rem := m.txpool.v2txns[:0]
		for _, ft := range txnFees {
			if !ft.v2 {
				rem = append(rem, m.txpool.txns[ft.index])
			} else {
				v2rem = append(v2rem, m.txpool.v2txns[ft.index])
			}
		}
		m.txpool.txns = rem
		m.txpool.v2txns = v2rem
	}

	// remove and re-add all transactions
	for txid := range m.txpool.indices {
		delete(m.txpool.indices, txid)
	}
	m.txpool.ms = consensus.NewMidState(tip)
	m.txpool.weight = 0
	filtered := m.txpool.txns[:0]
	for _, txn := range m.txpool.txns {
		id := txn.ID()
		if _, ok := m.txpool.indices[id]; ok {
			// already in the pool
			continue
		}
		ts := ss.SupplementTipTransaction(txn)
		if err := consensus.ValidateTransaction(m.txpool.ms, txn, ts); err != nil {
			log.Debug("dropping invalid pool transaction", zap.Stringer("id", txn.ID()), zap.Error(err))
			continue
		}
		m.txpool.ms.ApplyTransaction(txn, ts)
		m.txpool.indices[id] = len(filtered)
		m.txpool.weight += tip.TransactionWeight(txn)
		filtered = append(filtered, txn)
	}
	m.txpool.txns = filtered

	v2filtered := m.txpool.v2txns[:0]
	for _, txn := range m.txpool.v2txns {
		id := txn.ID()
		if _, ok := m.txpool.indices[id]; ok {
			// already in the pool
			continue
		} else if err := consensus.ValidateV2Transaction(m.txpool.ms, txn); err != nil {
			log.Debug("dropping invalid pool v2 transaction", zap.Stringer("id", txn.ID()), zap.Error(err))
			continue
		}
		m.txpool.ms.ApplyV2Transaction(txn)
		m.txpool.indices[id] = len(v2filtered)
		m.txpool.weight += tip.V2TransactionWeight(txn)
		v2filtered = append(v2filtered, txn)
	}
	m.txpool.v2txns = v2filtered
}

// blockMedianFee returns the highest per-weight fee such that at least 75% of
// b's max weight paid that much or more. Unused space counts as zero-fee.
func blockMedianFee(cs consensus.State, b types.Block) types.Currency {
	type weightedFee struct {
		weight uint64
		fee    types.Currency
	}
	var fees []weightedFee
	for _, txn := range b.Transactions {
		w := cs.TransactionWeight(txn)
		fees = append(fees, weightedFee{w, txn.TotalFees().Div64(w)})
	}
	for _, txn := range b.V2Transactions() {
		w := cs.V2TransactionWeight(txn)
		fees = append(fees, weightedFee{w, txn.MinerFee.Div64(w)})
	}
	// account for the remaining space in the block, for which no fees were paid
	remaining := cs.MaxBlockWeight()
	for _, wf := range fees {
		remaining -= wf.weight
	}
	fees = append(fees, weightedFee{remaining, types.ZeroCurrency})
	sort.Slice(fees, func(i, j int) bool { return fees[i].fee.Cmp(fees[j].fee) < 0 })
	var progress uint64
	var i int
	for i = range fees {
		if progress += fees[i].weight; progress > cs.MaxBlockWeight()/4 {
			break
		}
	}
	return fees[i].fee
}

func (m *Manager) computeMedianFee(ss StoreSnapshot) types.Currency {
	if m.txpool.medianFee != nil {
		return *m.txpool.medianFee
	}

	prevFees := make([]types.Currency, 0, 10)
	for i := uint64(0); i < 10; i++ {
		index, ok1 := ss.BestIndex(ss.TipState().Index.Height - i)
		b, _, cs, ok2 := blockAndParent(ss, index.ID)
		if ok1 && ok2 {
			prevFees = append(prevFees, blockMedianFee(cs, b))
		}
	}
	sort.Slice(prevFees, func(i, j int) bool { return prevFees[i].Cmp(prevFees[j]) < 0 })
	if len(prevFees) == 0 {
		return types.ZeroCurrency
	}
	m.txpool.medianFee = &prevFees[len(prevFees)/2]
	return *m.txpool.medianFee
}

func (m *Manager) computeParentMap() map[types.Hash256]int {
	parentMap := make(map[types.Hash256]int)
	for index, txn := range m.txpool.txns {
		for i := range txn.SiacoinOutputs {
			parentMap[types.Hash256(txn.SiacoinOutputID(i))] = index
		}
		for i := range txn.SiafundInputs {
			parentMap[types.Hash256(txn.SiafundClaimOutputID(i))] = index
		}
		for i := range txn.SiafundOutputs {
			parentMap[types.Hash256(txn.SiafundOutputID(i))] = index
		}
		for i := range txn.FileContracts {
			parentMap[types.Hash256(txn.FileContractID(i))] = index
		}
	}
	for index, txn := range m.txpool.v2txns {
		txid := txn.ID()
		for i := range txn.SiacoinOutputs {
			parentMap[types.Hash256(txn.SiacoinOutputID(txid, i))] = index
		}
		for _, sfi := range txn.SiafundInputs {
			parentMap[types.Hash256(types.SiafundOutputID(sfi.Parent.ID).V2ClaimOutputID())] = index
		}
		for i := range txn.SiafundOutputs {
			parentMap[types.Hash256(txn.SiafundOutputID(txid, i))] = index
		}
		for i := range txn.FileContracts {
			parentMap[types.Hash256(txn.V2FileContractID(txid, i))] = index
		}
	}
	return parentMap
}

func updateTxnProofs(txn *types.V2Transaction, updateElementProof func(*types.StateElement), numLeaves uint64) (valid bool) {
	valid = true
	// only siacoin and siafund inputs may spend ephemeral elements; file
	// contracts and chain indices must always exist in the accumulator
	updateProof := func(e *types.StateElement, allowEphemeral bool) {
		if !valid {
			return
		} else if e.LeafIndex == types.UnassignedLeafIndex {
			valid = allowEphemeral
			return
		} else if e.LeafIndex >= numLeaves {
			valid = false
			return
		}
		*e = e.Copy()
		updateElementProof(e)
	}
	for i := range txn.SiacoinInputs {
		updateProof(&txn.SiacoinInputs[i].Parent.StateElement, true)
	}
	for i := range txn.SiafundInputs {
		updateProof(&txn.SiafundInputs[i].Parent.StateElement, true)
	}
	for i := range txn.FileContractRevisions {
		updateProof(&txn.FileContractRevisions[i].Parent.StateElement, false)
	}
	for i := range txn.FileContractResolutions {
		updateProof(&txn.FileContractResolutions[i].Parent.StateElement, false)
		if sp, ok := txn.FileContractResolutions[i].Resolution.(*types.V2StorageProof); ok {
			updateProof(&sp.ProofIndex.StateElement, false)
		}
	}
	return
}

func checkFileContractRevisions(txns []types.V2Transaction) error {
	for _, txn := range txns {
		for i, fcr := range txn.FileContractRevisions {
			if fcr.Revision.MissedHostValue.Cmp(fcr.Revision.HostOutput.Value) > 0 {
				return fmt.Errorf("transaction %v revision %v missed host value exceeds host value", txn.ID(), i)
			}
		}
		for i, fcr := range txn.FileContractResolutions {
			if _, ok := fcr.Resolution.(*types.V2FileContractExpiration); ok &&
				fcr.Parent.V2FileContract.MissedHostValue.Cmp(fcr.Parent.V2FileContract.HostOutput.Value) > 0 {
				return fmt.Errorf("transaction %v resolution %v expires a contract with missed host value exceeding host value", txn.ID(), i)
			}
		}
	}
	return nil
}

func spendsElement(txn types.V2Transaction) bool {
	return len(txn.SiacoinInputs) > 0 ||
		len(txn.SiafundInputs) > 0 ||
		len(txn.FileContractRevisions) > 0 ||
		len(txn.FileContractResolutions) > 0
}

// checkV2SetWeight rejects sets with duplicate transactions or whose new
// weight can't fit in a single block. Transactions already in the pool only
// count with the weight they add over the pooled version, since IDs don't
// cover witness data.
func checkV2SetWeight(cs consensus.State, txns []types.V2Transaction, pooled func(types.TransactionID) (types.V2Transaction, bool)) error {
	var weight uint64
	seen := make(map[types.TransactionID]bool)
	for _, txn := range txns {
		id := txn.ID()
		if seen[id] {
			return fmt.Errorf("duplicate transaction %v in set", id)
		}
		seen[id] = true
		w := cs.V2TransactionWeight(txn)
		if ptxn, ok := pooled(id); ok {
			w -= min(w, cs.V2TransactionWeight(ptxn))
		}
		if weight += w; weight > cs.MaxBlockWeight() {
			return errors.New("transaction set exceeds max block weight")
		}
	}
	return nil
}

func checkEphemeralOutputs(txns []types.V2Transaction) error {
	sces := make(map[types.SiacoinOutputID]types.SiacoinOutput)
	for _, txn := range txns {
		txid := txn.ID()
		for i, sci := range txn.SiacoinInputs {
			if sci.Parent.StateElement.LeafIndex != types.UnassignedLeafIndex {
				continue
			} else if sco, ok := sces[sci.Parent.ID]; !ok {
				return fmt.Errorf("transaction %v siacoin input %v claims unknown ephemeral output %v", txid, i, sci.Parent.ID)
			} else if sci.Parent.SiacoinOutput != sco {
				return fmt.Errorf("transaction %v siacoin input %v claims incorrect value (%v) for ephemeral output %v", txid, i, sci.Parent.SiacoinOutput.Value, sci.Parent.ID)
			}
		}
		for i, sfi := range txn.SiafundInputs {
			if sfi.Parent.StateElement.LeafIndex == types.UnassignedLeafIndex {
				return fmt.Errorf("transaction %v siafund input %v spends ephemeral output %v", txid, i, sfi.Parent.ID)
			}
		}
		for i, sco := range txn.SiacoinOutputs {
			sces[txn.SiacoinOutputID(txid, i)] = sco
		}
	}
	return nil
}

// revertEphemeral marks inputs spending elements created in the reverted block
// as ephemeral again.
func revertEphemeral(txns []types.V2Transaction, cru consensus.RevertUpdate) {
	var uncreated map[types.Hash256]bool
	replaceEphemeral := func(id types.Hash256, e *types.StateElement) {
		if e.LeafIndex == types.UnassignedLeafIndex {
			return
		} else if uncreated == nil {
			uncreated = make(map[types.Hash256]bool)
			for _, sced := range cru.SiacoinElementDiffs() {
				if sced.Created {
					uncreated[types.Hash256(sced.SiacoinElement.ID)] = true
				}
			}
			for _, sfed := range cru.SiafundElementDiffs() {
				if sfed.Created {
					uncreated[types.Hash256(sfed.SiafundElement.ID)] = true
				}
			}
			for _, fced := range cru.FileContractElementDiffs() {
				if fced.Created {
					uncreated[types.Hash256(fced.FileContractElement.ID)] = true
				}
			}
			for _, v2fced := range cru.V2FileContractElementDiffs() {
				if v2fced.Created {
					uncreated[types.Hash256(v2fced.V2FileContractElement.ID)] = true
				}
			}
		}
		if uncreated[id] {
			*e = types.StateElement{LeafIndex: types.UnassignedLeafIndex}
		}
	}
	for _, txn := range txns {
		for i, si := range txn.SiacoinInputs {
			replaceEphemeral(types.Hash256(si.Parent.ID), &txn.SiacoinInputs[i].Parent.StateElement)
		}
		for i, si := range txn.SiafundInputs {
			replaceEphemeral(types.Hash256(si.Parent.ID), &txn.SiafundInputs[i].Parent.StateElement)
		}
		for i, fcr := range txn.FileContractRevisions {
			replaceEphemeral(types.Hash256(fcr.Parent.ID), &txn.FileContractRevisions[i].Parent.StateElement)
		}
		for i, fcr := range txn.FileContractResolutions {
			replaceEphemeral(types.Hash256(fcr.Parent.ID), &txn.FileContractResolutions[i].Parent.StateElement)
		}
	}
}

func (m *Manager) revertPoolUpdate(cru consensus.RevertUpdate, cs consensus.State) {
	// applying a block can make ephemeral elements in the txpool non-ephemeral;
	// here, we undo that
	revertEphemeral(m.txpool.v2txns, cru)

	rem := m.txpool.v2txns[:0]
	for _, txn := range m.txpool.v2txns {
		if updateTxnProofs(&txn, cru.UpdateElementProof, cs.Elements.NumLeaves) {
			rem = append(rem, txn)
		}
	}
	m.txpool.v2txns = rem
}

func (m *Manager) applyPoolUpdate(cau consensus.ApplyUpdate, cs consensus.State) {
	// applying a block can make ephemeral elements in the txpool non-ephemeral
	var newElements map[types.Hash256]types.StateElement
	replaceEphemeral := func(id types.Hash256, e *types.StateElement) {
		if e.LeafIndex != types.UnassignedLeafIndex {
			return
		} else if newElements == nil {
			newElements = make(map[types.Hash256]types.StateElement)

			for _, sced := range cau.SiacoinElementDiffs() {
				if sced.Created {
					newElements[types.Hash256(sced.SiacoinElement.ID)] = sced.SiacoinElement.StateElement.Share()
				}
			}
			for _, sfed := range cau.SiafundElementDiffs() {
				if sfed.Created {
					newElements[types.Hash256(sfed.SiafundElement.ID)] = sfed.SiafundElement.StateElement.Share()
				}
			}
			for _, fced := range cau.FileContractElementDiffs() {
				if fced.Created {
					newElements[types.Hash256(fced.FileContractElement.ID)] = fced.FileContractElement.StateElement.Share()
				}
			}
			for _, v2fced := range cau.V2FileContractElementDiffs() {
				if v2fced.Created {
					newElements[types.Hash256(v2fced.V2FileContractElement.ID)] = v2fced.V2FileContractElement.StateElement.Share()
				}
			}
		}
		if se, ok := newElements[id]; ok {
			*e = se.Share()
		}
	}
	for _, txn := range m.txpool.v2txns {
		for i, si := range txn.SiacoinInputs {
			replaceEphemeral(types.Hash256(si.Parent.ID), &txn.SiacoinInputs[i].Parent.StateElement)
		}
		for i, si := range txn.SiafundInputs {
			replaceEphemeral(types.Hash256(si.Parent.ID), &txn.SiafundInputs[i].Parent.StateElement)
		}
		for i, fcr := range txn.FileContractRevisions {
			replaceEphemeral(types.Hash256(fcr.Parent.ID), &txn.FileContractRevisions[i].Parent.StateElement)
		}
		for i, fcr := range txn.FileContractResolutions {
			replaceEphemeral(types.Hash256(fcr.Parent.ID), &txn.FileContractResolutions[i].Parent.StateElement)
		}
	}

	rem := m.txpool.v2txns[:0]
	for _, txn := range m.txpool.v2txns {
		if updateTxnProofs(&txn, cau.UpdateElementProof, cs.Elements.NumLeaves) {
			rem = append(rem, txn)
		}
	}
	m.txpool.v2txns = rem
}

// PoolTransaction returns the transaction with the specified ID, if it is
// currently in the pool.
func (m *Manager) PoolTransaction(id types.TransactionID) (types.Transaction, bool) {
	sp, unlock := m.scratchpad()
	defer unlock()
	m.revalidatePool(sp)
	i, ok := m.txpool.indices[id]
	if !ok {
		return types.Transaction{}, false
	}
	return m.txpool.txns[i], ok
}

// PoolTransactions returns the transactions currently in the txpool. Any prefix
// of the returned slice constitutes a valid transaction set.
func (m *Manager) PoolTransactions() []types.Transaction {
	sp, unlock := m.scratchpad()
	defer unlock()
	m.revalidatePool(sp)
	return slices.Clone(m.txpool.txns)
}

// V2PoolTransaction returns the v2 transaction with the specified ID, if it is
// currently in the pool.
func (m *Manager) V2PoolTransaction(id types.TransactionID) (types.V2Transaction, bool) {
	sp, unlock := m.scratchpad()
	defer unlock()
	m.revalidatePool(sp)
	i, ok := m.txpool.indices[id]
	if !ok {
		return types.V2Transaction{}, false
	}
	return m.txpool.v2txns[i].DeepCopy(), ok
}

// V2PoolTransactions returns the v2 transactions currently in the txpool. Any
// prefix of the returned slice constitutes a valid transaction set.
func (m *Manager) V2PoolTransactions() []types.V2Transaction {
	sp, unlock := m.scratchpad()
	defer unlock()
	m.revalidatePool(sp)
	v2txns := make([]types.V2Transaction, len(m.txpool.v2txns))
	for i, txn := range m.txpool.v2txns {
		v2txns[i] = txn.DeepCopy()
	}
	return v2txns
}

// TransactionsForPartialBlock returns the transactions in the txpool with the
// specified hashes.
func (m *Manager) TransactionsForPartialBlock(missing []types.Hash256) (txns []types.Transaction, v2txns []types.V2Transaction) {
	sp, unlock := m.scratchpad()
	defer unlock()
	m.revalidatePool(sp)
	want := make(map[types.Hash256]bool)
	for _, h := range missing {
		want[h] = true
	}
	for _, txn := range m.txpool.txns {
		if h := txn.MerkleLeafHash(); want[h] {
			txns = append(txns, txn)
			if delete(want, h); len(want) == 0 {
				return
			}
		}
	}
	for _, txn := range m.txpool.v2txns {
		if h := txn.MerkleLeafHash(); want[h] {
			v2txns = append(v2txns, txn.DeepCopy())
			if delete(want, h); len(want) == 0 {
				return
			}
		}
	}
	return
}

// RecommendedFee returns the recommended fee (per weight unit) to ensure a high
// probability of inclusion in the next block.
func (m *Manager) RecommendedFee() types.Currency {
	sp, unlock := m.scratchpad()
	defer unlock()
	m.revalidatePool(sp)

	medianFee := m.computeMedianFee(sp)

	// calculate a fee relative to the total txpool weight
	//
	// NOTE: empirically, the average txn weight is ~1000
	estPoolWeight := m.txpool.weight + uint64(10e3)
	// the target weight of the pool is 3e6, with an average fee of 1 SC / 1e3;
	// compute targetFee * (estPoolWeight / targetWeight)^3
	//
	// NOTE: alternating the multiplications and divisions is crucial here to
	// prevent immediate values from overflowing
	const targetWeight = 3e6
	weightFee := types.Siacoins(1).Div64(1000).
		Mul64(estPoolWeight).Div64(targetWeight).Mul64(estPoolWeight).
		Div64(targetWeight).Mul64(estPoolWeight).Div64(targetWeight)

	// finally, an absolute minimum fee: 1 SC / 100 KB
	minFee := types.Siacoins(1).Div64(100e3)

	// use the largest of all calculated fees
	fee := medianFee
	if fee.Cmp(weightFee) < 0 {
		fee = weightFee
	}
	if fee.Cmp(minFee) < 0 {
		fee = minFee
	}
	return fee
}

// UnconfirmedParents returns the transactions in the txpool that are referenced
// by txn.
func (m *Manager) UnconfirmedParents(txn types.Transaction) []types.Transaction {
	sp, unlock := m.scratchpad()
	defer unlock()
	m.revalidatePool(sp)

	parentMap := m.computeParentMap()
	var parents []types.Transaction
	seen := make(map[int]bool)
	check := func(id types.Hash256) {
		if index, ok := parentMap[id]; ok && !seen[index] {
			seen[index] = true
			parents = append(parents, m.txpool.txns[index])
		}
	}
	addParents := func(txn types.Transaction) {
		for _, sci := range txn.SiacoinInputs {
			check(types.Hash256(sci.ParentID))
		}
		for _, sfi := range txn.SiafundInputs {
			check(types.Hash256(sfi.ParentID))
		}
		for _, fcr := range txn.FileContractRevisions {
			check(types.Hash256(fcr.ParentID))
		}
		for _, sp := range txn.StorageProofs {
			check(types.Hash256(sp.ParentID))
		}
	}

	// check txn, then keep checking parents until done
	addParents(txn)
	for {
		n := len(parents)
		for _, txn := range parents {
			addParents(txn)
		}
		if len(parents) == n {
			break
		}
	}
	// reverse so that parents always come before children
	for i := 0; i < len(parents)/2; i++ {
		j := len(parents) - 1 - i
		parents[i], parents[j] = parents[j], parents[i]
	}
	return parents
}

// V2TransactionSet returns the full transaction set and basis necessary for
// broadcasting a transaction. If the provided basis does not match the current
// tip, the transaction will be updated. The transaction set includes the parents
// and the transaction itself in an order valid for broadcasting.
func (m *Manager) V2TransactionSet(basis types.ChainIndex, txn types.V2Transaction) (types.ChainIndex, []types.V2Transaction, error) {
	sp, unlock := m.scratchpad()
	defer unlock()
	m.revalidatePool(sp)

	// get the transaction's parents
	parentMap := m.computeParentMap()
	var parents []types.V2Transaction
	seen := make(map[int]bool)
	check := func(id types.Hash256) {
		if index, ok := parentMap[id]; ok && !seen[index] {
			seen[index] = true
			parents = append(parents, m.txpool.v2txns[index].DeepCopy())
		}
	}
	addParents := func(txn types.V2Transaction) {
		for _, sci := range txn.SiacoinInputs {
			check(types.Hash256(sci.Parent.ID))
		}
		for _, sfi := range txn.SiafundInputs {
			check(types.Hash256(sfi.Parent.ID))
		}
		for _, fcr := range txn.FileContractRevisions {
			check(types.Hash256(fcr.Parent.ID))
		}
		for _, fcr := range txn.FileContractResolutions {
			check(types.Hash256(fcr.Parent.ID))
		}
	}

	// check txn, then keep checking parents until done
	addParents(txn)
	for {
		n := len(parents)
		for _, txn := range parents {
			addParents(txn)
		}
		if len(parents) == n {
			break
		}
	}
	// reverse so that parents always come before children
	for i := range len(parents) / 2 {
		j := len(parents) - 1 - i
		parents[i], parents[j] = parents[j], parents[i]
	}

	// update the transaction's basis to match tip
	tip := sp.TipState().Index
	txns, err := m.updateV2TransactionProofs(sp, append(parents, txn), basis, tip)
	if err != nil {
		return types.ChainIndex{}, nil, fmt.Errorf("failed to update transaction set basis: %w", err)
	}
	return tip, txns, nil
}

func (m *Manager) checkTxnSet(sp StoreScratchpad, txns []types.Transaction, v2txns []types.V2Transaction) (bool, error) {
	if err := checkEphemeralOutputs(v2txns); err != nil {
		return false, err
	} else if err := checkFileContractRevisions(v2txns); err != nil {
		return false, err
	}
	allInPool := true
	ms := consensus.NewMidState(sp.TipState())
	for _, txn := range txns {
		if _, ok := m.txpool.indices[txn.ID()]; !ok {
			allInPool = false
		}
		ts := sp.SupplementTipTransaction(txn)
		if err := consensus.ValidateTransaction(ms, txn, ts); err != nil {
			return false, fmt.Errorf("transaction %v is invalid: %w", txn.ID(), err)
		}
		ms.ApplyTransaction(txn, ts)
	}
	for _, txn := range v2txns {
		// reject any v2 transactions that don't spend any elements as they won't be removed from
		// the pool when they are confirmed
		if !spendsElement(txn) {
			return false, fmt.Errorf("v2 transaction %v does not spend any elements", txn.ID())
		}
		if _, ok := m.txpool.indices[txn.ID()]; !ok {
			allInPool = false
		}
		if err := consensus.ValidateV2Transaction(ms, txn); err != nil {
			return false, fmt.Errorf("v2 transaction %v is invalid: %w", txn.ID(), err)
		}
		ms.ApplyV2Transaction(txn)
	}
	return allInPool, nil
}

func (m *Manager) updateV2TransactionProofs(ss StoreSnapshot, txns []types.V2Transaction, from, to types.ChainIndex) (updated []types.V2Transaction, err error) {
	// first validate the transaction set against its claimed basis; attempting
	// to update an invalid proof can cause a panic
	basisState, ok := ss.State(from.ID)
	if !ok {
		return nil, fmt.Errorf("couldn't find state for basis %v", from)
	}
	for _, txn := range txns {
		if err := basisState.Elements.ValidateTransactionElements(txn); err != nil {
			return nil, fmt.Errorf("transaction %v is invalid: %w", txn.ID(), err)
		}
	}

	revert, apply, err := m.reorgPath(ss, from, to, 144)
	if err != nil {
		return nil, fmt.Errorf("couldn't determine reorg path from %v to %v: %w", from, to, err)
	}

	// work on a deep copy of the transactions; IDs don't depend on proofs, so
	// compute them once
	updated = make([]types.V2Transaction, 0, len(txns))
	ids := make([]types.TransactionID, 0, len(txns))
	for _, txn := range txns {
		updated = append(updated, txn.DeepCopy())
		ids = append(ids, txn.ID())
	}
	for _, index := range revert {
		b, bs, cs, ok := blockAndParent(ss, index.ID)
		if !ok {
			return nil, fmt.Errorf("missing reverted block at index %v", index)
		} else if bs == nil {
			return nil, fmt.Errorf("missing reverted block supplement at index %v", index)
		} else if err := m.overwriteExpirations(b, bs); err != nil {
			return nil, fmt.Errorf("failed to overwrite expirations for block %v: %w", index, err)
		}
		cru := consensus.RevertBlock(cs, b, *bs)
		revertEphemeral(updated, cru)
		for i := range updated {
			if !updateTxnProofs(&updated[i], cru.UpdateElementProof, cs.Elements.NumLeaves) {
				return nil, fmt.Errorf("transaction %v references element that does not exist in our chain", ids[i])
			}
		}
	}

	for _, index := range apply {
		b, bs, cs, ok := blockAndParent(ss, index.ID)
		if !ok {
			return nil, fmt.Errorf("missing applied block at index %v", index)
		} else if bs == nil {
			return nil, fmt.Errorf("missing applied block supplement at index %v", index)
		} else if err := m.overwriteExpirations(b, bs); err != nil {
			return nil, fmt.Errorf("failed to overwrite expirations for block %v: %w", index, err)
		}
		ancestorTimestamp, _ := ss.AncestorTimestamp(b.ParentID)
		cs, cau := consensus.ApplyBlock(cs, b, *bs, ancestorTimestamp)

		// get the transactions that were confirmed in this block
		confirmedTxns := make(map[types.TransactionID]bool)
		for _, txn := range b.V2Transactions() {
			confirmedTxns[txn.ID()] = true
		}
		confirmedStateElements := make(map[types.Hash256]types.StateElement)
		for _, sced := range cau.SiacoinElementDiffs() {
			if sced.Created {
				confirmedStateElements[types.Hash256(sced.SiacoinElement.ID)] = sced.SiacoinElement.StateElement.Share()
			}
		}
		for _, sfed := range cau.SiafundElementDiffs() {
			if sfed.Created {
				confirmedStateElements[types.Hash256(sfed.SiafundElement.ID)] = sfed.SiafundElement.StateElement.Share()
			}
		}

		rem := updated[:0]
		remIDs := ids[:0]
		for i := range updated {
			if confirmedTxns[ids[i]] {
				// remove any transactions that were confirmed in this block
				continue
			}

			// update the state elements for any confirmed ephemeral elements
			for j := range updated[i].SiacoinInputs {
				if updated[i].SiacoinInputs[j].Parent.StateElement.LeafIndex != types.UnassignedLeafIndex {
					continue
				}
				se, ok := confirmedStateElements[types.Hash256(updated[i].SiacoinInputs[j].Parent.ID)]
				if !ok {
					continue
				}
				updated[i].SiacoinInputs[j].Parent.StateElement = se.Share()
			}

			// update the state elements for any confirmed ephemeral elements
			for j := range updated[i].SiafundInputs {
				if updated[i].SiafundInputs[j].Parent.StateElement.LeafIndex != types.UnassignedLeafIndex {
					continue
				}
				se, ok := confirmedStateElements[types.Hash256(updated[i].SiafundInputs[j].Parent.ID)]
				if !ok {
					continue
				}
				updated[i].SiafundInputs[j].Parent.StateElement = se.Share()
			}

			if !updateTxnProofs(&updated[i], cau.UpdateElementProof, cs.Elements.NumLeaves) {
				return nil, fmt.Errorf("transaction %v references element that does not exist in our chain", ids[i])
			}
			rem = append(rem, updated[i])
			remIDs = append(remIDs, ids[i])
		}
		updated, ids = rem, remIDs
	}
	return
}

// AddPoolTransactions validates a transaction set and adds it to the txpool. If
// any transaction references an element (SiacoinOutput, SiafundOutput, or
// FileContract) not present in the blockchain, that element must be created by
// a previous transaction in the set.
//
// If any transaction in the set is invalid, the entire set is rejected and none
// of the transactions are added to the pool. If all of the transactions are
// already known to the pool, AddPoolTransactions returns true.
func (m *Manager) AddPoolTransactions(txns []types.Transaction) (known bool, err error) {
	sp, unlock := m.scratchpad()
	defer unlock()
	m.revalidatePool(sp)

	if known, err := m.checkTxnSet(sp, txns, nil); known || err != nil {
		return known, err
	}

	tip := sp.TipState()
	for _, txn := range txns {
		txid := txn.ID()
		if _, ok := m.txpool.indices[txid]; ok {
			continue // skip transactions already in the pool
		}
		ts := sp.SupplementTipTransaction(txn)
		if err := consensus.ValidateTransaction(m.txpool.ms, txn, ts); err != nil {
			m.txpool.ms = nil // force revalidation next time the pool is queried
			return false, fmt.Errorf("transaction %v conflicts with pool: %w", txid, err)
		}
		m.txpool.ms.ApplyTransaction(txn, ts)
		m.txpool.indices[txid] = len(m.txpool.txns)
		m.txpool.txns = append(m.txpool.txns, txn)
		m.txpool.weight += tip.TransactionWeight(txn)
	}
	// invalidate caches
	m.txpool.medianFee = nil

	// release lock while notifying listeners
	fns := make([]func(), 0, len(m.onPool))
	for _, fn := range m.onPool {
		fns = append(fns, fn)
	}
	unlock()
	for _, fn := range fns {
		fn()
	}
	return false, nil
}

// UpdateV2TransactionSet updates the basis of a transaction set from "from" to "to".
// If from and to are equal, the transaction set is returned as-is.
// Any transactions that were confirmed are removed from the set.
// Any ephemeral state elements that were created by an update are updated.
//
// If it is undesirable to modify the transaction set, deep-copy it
// before calling this method.
func (m *Manager) UpdateV2TransactionSet(txns []types.V2Transaction, from, to types.ChainIndex) ([]types.V2Transaction, error) {
	if from == to {
		return txns, nil
	}
	ss, unlock := m.snapshot()
	defer unlock()
	return m.updateV2TransactionProofs(ss, txns, from, to)
}

// AddV2PoolTransactions validates a transaction set and adds it to the txpool.
// If any transaction references an element (SiacoinOutput, SiafundOutput, or
// FileContract) not present in the blockchain, that element must be created by
// a previous transaction in the set.
//
// If any transaction in the set is invalid, the entire set is rejected and none
// of the transactions are added to the pool. If all of the transactions are
// already known to the pool, AddV2PoolTransactions returns true.
//
// Since v2 transactions include Merkle proofs, AddV2PoolTransactions takes an
// index specifying the accumulator state for which those proofs are assumed to
// be valid. If that index differs from the Manager's current tip, the Merkle
// proofs will be updated accordingly. The original transactions are not
// modified and none of their memory is retained.
func (m *Manager) AddV2PoolTransactions(basis types.ChainIndex, txns []types.V2Transaction) (known bool, _ error) {
	// stateless checks before taking the lock
	for _, txn := range txns {
		if !spendsElement(txn) {
			return false, fmt.Errorf("v2 transaction %v does not spend any elements", txn.ID())
		}
	}
	if err := checkEphemeralOutputs(txns); err != nil {
		return false, err
	} else if err := checkFileContractRevisions(txns); err != nil {
		return false, err
	}

	sp, unlock := m.scratchpad()
	defer unlock()
	m.revalidatePool(sp)

	// bound the work done by updating proofs
	pooled := func(id types.TransactionID) (types.V2Transaction, bool) {
		i, ok := m.txpool.indices[id]
		if !ok || i >= len(m.txpool.v2txns) {
			return types.V2Transaction{}, false
		}
		return m.txpool.v2txns[i], true
	}
	if err := checkV2SetWeight(sp.TipState(), txns, pooled); err != nil {
		return false, err
	}

	// update proofs to the current tip
	txns, err := m.updateV2TransactionProofs(sp, txns, basis, sp.TipState().Index)
	if err != nil {
		return false, fmt.Errorf("failed to update set basis: %w", err)
	}
	if known, err := m.checkTxnSet(sp, nil, txns); known || err != nil {
		return known, err
	}

	tip := sp.TipState()
	for _, txn := range txns {
		txid := txn.ID()
		if _, ok := m.txpool.indices[txid]; ok {
			continue // skip transactions already in the pool
		}
		if err := consensus.ValidateV2Transaction(m.txpool.ms, txn); err != nil {
			m.txpool.ms = nil // force revalidation next time the pool is queried
			return false, fmt.Errorf("transaction %v conflicts with pool: %w", txid, err)
		}
		m.txpool.ms.ApplyV2Transaction(txn)
		m.txpool.indices[txid] = len(m.txpool.v2txns)
		m.txpool.v2txns = append(m.txpool.v2txns, txn)
		m.txpool.weight += tip.V2TransactionWeight(txn)
	}
	// invalidate caches
	m.txpool.medianFee = nil

	// notify listeners, without holding the write lock
	fns := make([]func(), 0, len(m.onPool))
	for _, fn := range m.onPool {
		fns = append(fns, fn)
	}
	unlock()
	for _, fn := range fns {
		fn()
	}
	return false, nil
}

// NewManager returns a Manager initialized with the provided Store. The Store
// must not have any unflushed writes.
func NewManager(store Store, opts ...ManagerOption) *Manager {
	m := &Manager{
		log:     zap.NewNop(),
		store:   store,
		onReorg: make(map[[16]byte]func(types.ChainIndex)),
		onPool:  make(map[[16]byte]func()),

		expiringFileContractOrder: defaultExpiringFileContractOrder,
	}
	m.txpool.indices = make(map[types.TransactionID]int)
	for _, opt := range opts {
		opt(m)
	}
	return m
}
