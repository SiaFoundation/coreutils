package chain

import (
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"go.sia.tech/core/consensus"
	"go.sia.tech/core/types"
	"lukechampine.com/frand"
)

// ForceRevertTip forces the manager to revert the tip block, regardless of whether
// the tip is valid or not. This is useful for testing purposes, where we want to
// simulate a reorganization of the blockchain.
func (m *Manager) ForceRevertTip() error {
	sp, unlock := m.scratchpad()
	defer unlock()

	if err := m.revertTip(sp); err != nil {
		return err
	}
	return sp.Flush()
}

func findBlockNonce(cs consensus.State, b *types.Block) {
	for b.ID().CmpWork(cs.PoWTarget()) < 0 {
		b.Nonce += cs.NonceFactor()
		// ensure nonce meets factor requirement
		for b.Nonce%cs.NonceFactor() != 0 {
			b.Nonce++
		}
	}
}

// mineBlock mines a block containing v2txns on top of cs without adding it to
// a manager.
func mineBlock(snap StoreSnapshot, cs consensus.State, v2txns []types.V2Transaction) (types.Block, consensus.State) {
	b := types.Block{
		ParentID:  cs.Index.ID,
		Timestamp: types.CurrentTimestamp(),
		MinerPayouts: []types.SiacoinOutput{{
			Value:   cs.BlockReward(),
			Address: types.Address(frand.Entropy256()),
		}},
	}
	if v2txns != nil {
		for _, txn := range v2txns {
			b.MinerPayouts[0].Value = b.MinerPayouts[0].Value.Add(txn.MinerFee)
		}
		b.V2 = &types.V2BlockData{
			Height:       cs.Index.Height + 1,
			Transactions: v2txns,
			Commitment:   cs.Commitment(b.MinerPayouts[0].Address, b.Transactions, v2txns),
		}
	}
	findBlockNonce(cs, &b)
	ancestorTimestamp, _ := snap.AncestorTimestamp(b.ParentID)
	cs, _ = consensus.ApplyBlock(cs, b, snap.SupplementTipBlock(b), ancestorTimestamp)
	return b, cs
}

func TestSpendsElement(t *testing.T) {
	tests := []struct {
		name string
		txn  types.V2Transaction
		want bool
	}{
		{"empty", types.V2Transaction{}, false},
		{"arbitrary data only", types.V2Transaction{ArbitraryData: frand.Bytes(16)}, false},
		{"attestation only", types.V2Transaction{Attestations: []types.Attestation{{}}}, false},
		{"file contract creation only", types.V2Transaction{FileContracts: []types.V2FileContract{{}}}, false},
		{"siacoin input", types.V2Transaction{SiacoinInputs: []types.V2SiacoinInput{{}}}, true},
		{"siafund input", types.V2Transaction{SiafundInputs: []types.V2SiafundInput{{}}}, true},
		{"file contract revision", types.V2Transaction{FileContractRevisions: []types.V2FileContractRevision{{}}}, true},
		{"file contract resolution", types.V2Transaction{FileContractResolutions: []types.V2FileContractResolution{{}}}, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := spendsElement(test.txn); got != test.want {
				t.Fatalf("spendsElement = %v, want %v", got, test.want)
			}
		})
	}
}

func TestCheckV2SetWeight(t *testing.T) {
	n, _ := TestnetZen()
	cs := n.GenesisState()
	spend := func(dataLen uint64) types.V2Transaction {
		return types.V2Transaction{
			SiacoinInputs: []types.V2SiacoinInput{{SatisfiedPolicy: types.SatisfiedPolicy{Policy: types.AnyoneCanSpend()}}},
			ArbitraryData: make([]byte, dataLen),
		}
	}
	half := cs.MaxBlockWeight() / 2
	parent, child := spend(half), spend(half+1)
	// same ID as parent, but padded with witness data
	bloated := parent.DeepCopy()
	bloated.SiacoinInputs[0].SatisfiedPolicy.Preimages = [][32]byte{}
	for range half / 32 {
		bloated.SiacoinInputs[0].SatisfiedPolicy.Preimages = append(bloated.SiacoinInputs[0].SatisfiedPolicy.Preimages, [32]byte{})
	}
	if bloated.ID() != parent.ID() {
		t.Fatal("expected witness data to not affect the ID")
	}

	poolOf := func(txns ...types.V2Transaction) func(types.TransactionID) (types.V2Transaction, bool) {
		return func(id types.TransactionID) (types.V2Transaction, bool) {
			for _, txn := range txns {
				if txn.ID() == id {
					return txn, true
				}
			}
			return types.V2Transaction{}, false
		}
	}

	tests := []struct {
		name    string
		txns    []types.V2Transaction
		pool    []types.V2Transaction
		wantErr bool
	}{
		{"valid", []types.V2Transaction{spend(0), spend(1)}, nil, false},
		{"single txn too heavy", []types.V2Transaction{spend(cs.MaxBlockWeight())}, nil, true},
		{"set too heavy", []types.V2Transaction{parent, child}, nil, true},
		{"parent in pool", []types.V2Transaction{parent, child}, []types.V2Transaction{parent}, false},
		{"duplicate in pool", []types.V2Transaction{parent, parent, spend(0)}, []types.V2Transaction{parent}, true},
		{"bloated copy of pooled parent", []types.V2Transaction{bloated, child}, []types.V2Transaction{parent}, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := checkV2SetWeight(cs, test.txns, poolOf(test.pool...)); (err != nil) != test.wantErr {
				t.Fatalf("checkV2SetWeight = %v, wantErr %v", err, test.wantErr)
			}
		})
	}
}

// TestRevertedNoElementTransaction exercises the reverted-transaction re-add
// path with a v2 transaction that spends no elements. The transaction is mined
// directly into a block, bypassing pool admission, then reverted by a reorg.
// It must not re-enter the pool after the revert.
func TestRevertedNoElementTransaction(t *testing.T) {
	n, genesisBlock := TestnetZen()

	n.InitialTarget = types.BlockID{0xFF}
	n.HardforkDevAddr.Height = 0
	n.HardforkTax.Height = 0
	n.HardforkStorageProof.Height = 0
	n.HardforkOak.Height = 0
	n.HardforkOak.FixHeight = 0
	n.HardforkASIC.Height = 0
	n.HardforkFoundation.Height = 0
	n.HardforkV2.AllowHeight = 0

	store, err := NewDBStore(NewMemDB(), n, genesisBlock, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := NewManager(store)
	snap, release := store.Snapshot()
	defer release()

	txn := types.V2Transaction{ArbitraryData: frand.Bytes(16)}

	// the admission path rejects it
	if _, err := cm.AddV2PoolTransactions(cm.Tip(), []types.V2Transaction{txn}); err == nil || !strings.Contains(err.Error(), "does not spend any elements") {
		t.Fatal("unexpected", err)
	}

	// build a fork of two empty blocks off the genesis tip
	fork1, forkState := mineBlock(snap, cm.TipState(), nil)
	fork2, _ := mineBlock(snap, forkState, nil)

	// mine the transaction directly into a block; consensus accepts it
	b, _ := mineBlock(snap, cm.TipState(), []types.V2Transaction{txn})
	if err := cm.AddBlocks([]types.Block{b}); err != nil {
		t.Fatal(err)
	} else if len(cm.V2PoolTransactions()) != 0 {
		t.Fatal("unexpected pool size", len(cm.V2PoolTransactions()))
	}

	// trigger a reorg that reverts the block containing the transaction
	if err := cm.AddBlocks([]types.Block{fork1, fork2}); err != nil {
		t.Fatal(err)
	} else if cm.Tip().ID != fork2.ID() {
		t.Fatal("reorg failed")
	}

	// the reverted transaction must not re-enter the pool
	if _, ok := cm.V2PoolTransaction(txn.ID()); ok {
		t.Fatal("no-element transaction re-entered the pool after reorg")
	}
}

func TestManager(t *testing.T) {
	n, genesisBlock := TestnetZen()

	n.InitialTarget = types.BlockID{0xFF}

	store, err := NewDBStore(NewMemDB(), n, genesisBlock, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := NewManager(store)

	sp := store.Scratchpad()
	mine := func(cs consensus.State, n int) (blocks []types.Block) {
		for i := 0; i < n; i++ {
			b := types.Block{
				ParentID:  cs.Index.ID,
				Timestamp: types.CurrentTimestamp(),
				MinerPayouts: []types.SiacoinOutput{{
					Value:   cs.BlockReward(),
					Address: types.Address(frand.Entropy256()),
				}},
			}
			findBlockNonce(cs, &b)
			ancestorTimestamp, _ := sp.AncestorTimestamp(b.ParentID)
			cs, _ = consensus.ApplyBlock(cs, b, sp.SupplementTipBlock(b), ancestorTimestamp)
			blocks = append(blocks, b)
		}
		return
	}

	var reorgs []uint64
	cm.OnReorg(func(index types.ChainIndex) {
		reorgs = append(reorgs, index.Height)
	})

	// mine two chains
	chain1 := mine(cm.TipState(), 5)
	chain2 := mine(cm.TipState(), 7)

	// give the lighter chain to the manager, then the heavier chain
	if err := cm.AddBlocks(chain1); err != nil {
		t.Fatal(err)
	}
	if err := cm.AddBlocks(chain2); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(reorgs, []uint64{5, 7}) {
		t.Error("wrong reorg history:", reorgs)
	}

	// get full update history
	rus, aus, err := cm.UpdatesSince(types.ChainIndex{}, 100)
	if err != nil {
		t.Fatal(err)
	} else if len(rus) != 0 && len(aus) != 8 {
		t.Fatal("wrong number of updates:", len(rus), len(aus))
	}
	var path []uint64
	for _, au := range aus {
		path = append(path, au.State.Index.Height)
	}
	if !reflect.DeepEqual(path, []uint64{0, 1, 2, 3, 4, 5, 6, 7}) {
		t.Error("wrong update path:", path)
	}

	// get update history from the middle of the lighter chain
	rus, aus, err = cm.UpdatesSince(types.ChainIndex{Height: 3, ID: chain1[3].ParentID}, 100)
	if err != nil {
		t.Fatal(err)
	} else if len(rus) != 3 && len(aus) != 7 {
		t.Fatal("wrong number of updates:", len(rus), len(aus))
	}
	path = nil
	for _, ru := range rus {
		path = append(path, ru.State.Index.Height)
	}
	for _, au := range aus {
		path = append(path, au.State.Index.Height)
	}
	if !reflect.DeepEqual(path, []uint64{2, 1, 0, 1, 2, 3, 4, 5, 6, 7}) {
		t.Error("wrong update path:", path)
	}
}

func TestTxPool(t *testing.T) {
	n, genesisBlock := TestnetZen()

	n.InitialTarget = types.BlockID{0xFF}

	giftPrivateKey := types.GeneratePrivateKey()
	giftPublicKey := giftPrivateKey.PublicKey()
	giftAddress := types.StandardUnlockHash(giftPublicKey)
	giftAmountSC := types.Siacoins(100)
	giftTxn := types.Transaction{
		SiacoinOutputs: []types.SiacoinOutput{
			{Address: giftAddress, Value: giftAmountSC},
		},
	}
	genesisBlock.Transactions = []types.Transaction{giftTxn}

	store, err := NewDBStore(NewMemDB(), n, genesisBlock, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := NewManager(store)

	// add a listener
	var changeSets [][]types.TransactionID
	cm.OnPoolChange(func() {
		var ids []types.TransactionID
		for _, txn := range cm.PoolTransactions() {
			ids = append(ids, txn.ID())
		}
		changeSets = append(changeSets, ids)
	})

	signTxn := func(txn *types.Transaction) {
		for _, sci := range txn.SiacoinInputs {
			sig := giftPrivateKey.SignHash(cm.TipState().WholeSigHash(*txn, types.Hash256(sci.ParentID), 0, 0, nil))
			txn.Signatures = append(txn.Signatures, types.TransactionSignature{
				ParentID:       types.Hash256(sci.ParentID),
				CoveredFields:  types.CoveredFields{WholeTransaction: true},
				PublicKeyIndex: 0,
				Signature:      sig[:],
			})
		}
	}

	// add a transaction to the pool
	parentTxn := types.Transaction{
		SiacoinInputs: []types.SiacoinInput{{
			ParentID:         giftTxn.SiacoinOutputID(0),
			UnlockConditions: types.StandardUnlockConditions(giftPublicKey),
		}},
		SiacoinOutputs: []types.SiacoinOutput{{
			Address: giftAddress,
			Value:   giftAmountSC,
		}},
	}
	signTxn(&parentTxn)
	if known, err := cm.AddPoolTransactions([]types.Transaction{parentTxn}); known || err != nil {
		t.Fatal(err)
	} else if _, ok := cm.PoolTransaction(parentTxn.ID()); !ok {
		t.Fatal("pool should contain parent transaction")
	} else if len(changeSets) != 1 || len(changeSets[0]) != 1 || changeSets[0][0] != parentTxn.ID() {
		t.Fatal("wrong change set:", changeSets)
	}

	// add another transaction, dependent on the first
	childTxn := types.Transaction{
		SiacoinInputs: []types.SiacoinInput{{
			ParentID:         parentTxn.SiacoinOutputID(0),
			UnlockConditions: types.StandardUnlockConditions(giftPublicKey),
		}},
		MinerFees: []types.Currency{giftAmountSC},
	}
	signTxn(&childTxn)
	// submitted alone, it should be rejected
	if known, err := cm.AddPoolTransactions([]types.Transaction{childTxn}); known || err == nil {
		t.Fatal("child transaction without parent should be rejected")
	} else if _, ok := cm.PoolTransaction(childTxn.ID()); ok {
		t.Fatal("pool should not contain child transaction")
	} else if len(changeSets) != 1 {
		t.Fatal("wrong change set:", changeSets)
	}
	// the pool should identify the parent
	if parents := cm.UnconfirmedParents(childTxn); len(parents) != 1 || parents[0].ID() != parentTxn.ID() {
		t.Fatal("pool should identify parent of child transaction")
	}
	// submitted together, the set should be accepted
	if known, err := cm.AddPoolTransactions([]types.Transaction{parentTxn, childTxn}); known || err != nil {
		t.Fatal(err)
	} else if _, ok := cm.PoolTransaction(childTxn.ID()); !ok {
		t.Fatal("pool should contain child transaction")
	} else if len(cm.PoolTransactions()) != 2 {
		t.Fatal("pool should contain both transactions")
	} else if len(changeSets) != 2 || len(changeSets[1]) != 2 || changeSets[1][0] != parentTxn.ID() || changeSets[1][1] != childTxn.ID() {
		t.Fatal("wrong change set:", changeSets)
	}

	// mine a block containing the transactions
	b := types.Block{
		ParentID:  cm.TipState().Index.ID,
		Timestamp: types.CurrentTimestamp(),
		MinerPayouts: []types.SiacoinOutput{{
			Value:   cm.TipState().BlockReward().Add(giftAmountSC),
			Address: types.Address(frand.Entropy256()),
		}},
		Transactions: cm.PoolTransactions(),
	}
	findBlockNonce(cm.TipState(), &b)
	if err := cm.AddBlocks([]types.Block{b}); err != nil {
		t.Fatal(err)
	}

	// the pool should be empty
	if len(cm.PoolTransactions()) != 0 {
		t.Fatal("pool should be empty after mining")
	} else if len(changeSets) != 3 || len(changeSets[2]) != 0 {
		t.Fatal("wrong change set:", changeSets)
	}
}

func TestUpdateV2TransactionSet(t *testing.T) {
	n, genesisBlock := TestnetZen()

	n.InitialTarget = types.BlockID{0xFF}
	n.HardforkDevAddr.Height = 0
	n.HardforkTax.Height = 0
	n.HardforkStorageProof.Height = 0
	n.HardforkOak.Height = 0
	n.HardforkOak.FixHeight = 0
	n.HardforkASIC.Height = 0
	n.HardforkFoundation.Height = 0
	n.HardforkV2.AllowHeight = 0

	giftPrivateKey := types.GeneratePrivateKey()
	giftPublicKey := giftPrivateKey.PublicKey()
	giftAddress := types.StandardAddress(giftPublicKey)
	giftAmountSC := types.Siacoins(100)
	giftTxn := types.Transaction{
		SiacoinOutputs: []types.SiacoinOutput{
			{Address: giftAddress, Value: giftAmountSC},
		},
	}
	genesisBlock.Transactions = []types.Transaction{giftTxn}

	// construct a transaction that's valid at genesis
	bs := consensus.V1BlockSupplement{Transactions: make([]consensus.V1TransactionSupplement, 1)}
	cs, cau := consensus.ApplyBlock(n.GenesisState(), genesisBlock, bs, time.Time{})
	txn := types.V2Transaction{
		SiacoinInputs: []types.V2SiacoinInput{{
			Parent: cau.SiacoinElementDiffs()[0].SiacoinElement.Copy(),
			SatisfiedPolicy: types.SatisfiedPolicy{
				Policy:     types.PolicyPublicKey(giftPublicKey),
				Signatures: []types.Signature{},
			},
		}},
		MinerFee: giftAmountSC,
	}
	txn.SiacoinInputs[0].SatisfiedPolicy.Signatures = []types.Signature{giftPrivateKey.SignHash(cs.InputSigHash(txn))}

	ms := consensus.NewMidState(cs)
	if err := consensus.ValidateV2Transaction(ms, txn); err != nil {
		t.Fatal(err)
	}

	// initialize chain manager and mine a mix of v1 and v2 blocks
	store, err := NewDBStore(NewMemDB(), n, genesisBlock, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := NewManager(store)
	genesisState := cm.TipState()
	for range 10 {
		cs := cm.TipState()
		b := types.Block{
			ParentID:  cs.Index.ID,
			Timestamp: types.CurrentTimestamp(),
			MinerPayouts: []types.SiacoinOutput{{
				Value:   cs.BlockReward(),
				Address: frand.Entropy256(),
			}},
		}
		if cs.Index.Height%2 == 0 {
			b.V2 = &types.V2BlockData{
				Height:     cs.Index.Height + 1,
				Commitment: cs.Commitment(b.MinerPayouts[0].Address, b.Transactions, nil),
			}
		}

		findBlockNonce(cs, &b)
		if err := cm.AddBlocks([]types.Block{b}); err != nil {
			t.Fatal(err)
		}
	}

	// transaction should not be valid at tip
	ms = consensus.NewMidState(cm.TipState())
	if err := consensus.ValidateV2Transaction(ms, txn); err == nil {
		t.Fatal("transaction should not be valid at tip")
	}

	// update the transaction
	txns := []types.V2Transaction{txn}
	txns, err = cm.UpdateV2TransactionSet(txns, genesisState.Index, cm.Tip())
	if err != nil {
		t.Fatal(err)
	}
	// the transaction should now be valid
	ms = consensus.NewMidState(cm.TipState())
	if err := consensus.ValidateV2Transaction(ms, txns[0]); err != nil {
		t.Fatal(err)
	}
}

func TestFullTxPool(t *testing.T) {
	n, genesisBlock := TestnetZen()

	n.InitialTarget = types.BlockID{0xFF}

	giftPrivateKey := types.GeneratePrivateKey()
	giftPublicKey := giftPrivateKey.PublicKey()
	giftAddress := types.StandardUnlockHash(giftPublicKey)
	giftTxn := types.Transaction{
		SiacoinOutputs: make([]types.SiacoinOutput, 99),
	}
	for i := range giftTxn.SiacoinOutputs {
		giftTxn.SiacoinOutputs[i].Address = giftAddress
		giftTxn.SiacoinOutputs[i].Value = types.Siacoins(100)
	}
	genesisBlock.Transactions = []types.Transaction{giftTxn}

	store, err := NewDBStore(NewMemDB(), n, genesisBlock, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := NewManager(store)

	signTxn := func(txn *types.Transaction) {
		for _, sci := range txn.SiacoinInputs {
			sig := giftPrivateKey.SignHash(cm.TipState().WholeSigHash(*txn, types.Hash256(sci.ParentID), 0, 0, nil))
			txn.Signatures = append(txn.Signatures, types.TransactionSignature{
				ParentID:       types.Hash256(sci.ParentID),
				CoveredFields:  types.CoveredFields{WholeTransaction: true},
				PublicKeyIndex: 0,
				Signature:      sig[:],
			})
		}
	}

	// add transactions (with decreasing fees) to the pool
	var ids []types.TransactionID
	for i := range giftTxn.SiacoinOutputs {
		txn := types.Transaction{
			SiacoinInputs: []types.SiacoinInput{{
				ParentID:         giftTxn.SiacoinOutputID(i),
				UnlockConditions: types.StandardUnlockConditions(giftPublicKey),
			}},
			SiacoinOutputs: []types.SiacoinOutput{{
				Address: types.VoidAddress,
				Value:   types.Siacoins(uint32(i + 1)), // can't create zero-valued outputs
			}},
			MinerFees:     []types.Currency{types.Siacoins(uint32(100 - (i + 1)))},
			ArbitraryData: [][]byte{make([]byte, 500e3)},
		}
		signTxn(&txn)
		ids = append(ids, txn.ID())
		if known, err := cm.AddPoolTransactions([]types.Transaction{txn}); known || err != nil {
			t.Fatal(err)
		} else if _, ok := cm.PoolTransaction(txn.ID()); !ok {
			break
		}
	}
	// the highest-fee transaction should be in the pool, but not the lowest-fee
	if _, ok := cm.PoolTransaction(ids[0]); !ok {
		t.Fatal("high-fee transaction should be in the pool")
	} else if _, ok := cm.PoolTransaction(ids[len(ids)-1]); ok {
		t.Fatal("low-fee transaction should not be in the pool")
	}
}

func TestNewDBStoreAtCheckpoint(t *testing.T) {
	n, genesisBlock := TestnetZen()
	genesisBlock.Transactions = nil
	n.InitialTarget = types.BlockID{0xFF}
	n.BlockInterval = time.Second
	n.MaturityDelay = 5
	n.HardforkDevAddr.Height = 1
	n.HardforkTax.Height = 1
	n.HardforkStorageProof.Height = 1
	n.HardforkOak.Height = 1
	n.HardforkASIC.Height = 1
	n.HardforkFoundation.Height = 1
	n.HardforkV2.AllowHeight = 1
	n.HardforkV2.RequireHeight = 1
	n.HardforkV2.FinalCutHeight = 1

	// mine to checkpoint
	checkpointParent := n.GenesisState()
	checkpointBlock := genesisBlock
	for range 20 {
		checkpointParent, _ = consensus.ApplyBlock(checkpointParent, checkpointBlock, consensus.V1BlockSupplement{}, time.Time{})
		checkpointBlock = types.Block{
			ParentID:  checkpointParent.Index.ID,
			Timestamp: types.CurrentTimestamp(),
			MinerPayouts: []types.SiacoinOutput{{
				Value:   checkpointParent.BlockReward(),
				Address: types.VoidAddress,
			}},
		}
		findBlockNonce(checkpointParent, &checkpointBlock)
	}
	checkpointState, _ := consensus.ApplyBlock(checkpointParent, checkpointBlock, consensus.V1BlockSupplement{}, time.Time{})

	t.Run("DBThenCheckpoint", func(t *testing.T) {
		db := NewMemDB()
		_, _ = NewDBStore(db, n, genesisBlock, nil)
		db.Flush()
		store, err := NewDBStoreAtCheckpoint(db, checkpointParent, checkpointBlock, nil)
		if err != nil {
			t.Fatal(err)
		} else if store.Scratchpad().TipState().Index != checkpointState.Index {
			t.Fatal("DB should be initialized at checkpoint")
		}
	})

	t.Run("CheckpointThenDB", func(t *testing.T) {
		db := NewMemDB()
		_, err := NewDBStoreAtCheckpoint(db, checkpointParent, checkpointBlock, nil)
		if err != nil {
			t.Fatal(err)
		}
		db.Flush()
		store, err := NewDBStore(db, n, genesisBlock, nil)
		if err != nil {
			t.Fatal(err)
		}
		if store.Scratchpad().TipState().Index != checkpointState.Index {
			t.Fatal("DB should remain at checkpoint")
		}
	})

	t.Run("CheckpointTwice", func(t *testing.T) {
		db := NewMemDB()
		_, err := NewDBStoreAtCheckpoint(db, checkpointParent, checkpointBlock, nil)
		if err != nil {
			t.Fatal(err)
		}
		db.Flush()
		store, err := NewDBStoreAtCheckpoint(db, checkpointParent, checkpointBlock, nil)
		if err != nil {
			t.Fatal(err)
		}
		if store.Scratchpad().TipState().Index != checkpointState.Index {
			t.Fatal("DB should remain at checkpoint")
		}
	})

	t.Run("DifferentNetwork", func(t *testing.T) {
		mainnet, mainnetGenesis := Mainnet()
		db := NewMemDB()
		_, err := NewDBStore(db, mainnet, mainnetGenesis, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, err = NewDBStoreAtCheckpoint(db, checkpointParent, checkpointBlock, nil)
		if err == nil {
			t.Fatal("expected error when initializing with different network")
		}
	})
}

func TestMinReorgIndex(t *testing.T) {
	n, genesisBlock := TestnetZen()
	genesisBlock.Transactions = nil
	n.InitialTarget = types.BlockID{0xFF}
	n.BlockInterval = time.Second
	n.MaturityDelay = 5
	n.HardforkDevAddr.Height = 1
	n.HardforkTax.Height = 1
	n.HardforkStorageProof.Height = 1
	n.HardforkOak.Height = 1
	n.HardforkASIC.Height = 1
	n.HardforkFoundation.Height = 1
	n.HardforkV2.AllowHeight = 1000
	n.HardforkV2.RequireHeight = 1000
	n.HardforkV2.FinalCutHeight = 1000

	// mine to checkpoint
	cs := n.GenesisState()
	b := genesisBlock
	var blocks []types.Block
	for range 20 {
		cs, _ = consensus.ApplyBlock(cs, b, consensus.V1BlockSupplement{}, time.Time{})
		b = types.Block{
			ParentID:  cs.Index.ID,
			Timestamp: types.CurrentTimestamp(),
			MinerPayouts: []types.SiacoinOutput{{
				Value:   cs.BlockReward(),
				Address: types.VoidAddress,
			}},
		}
		findBlockNonce(cs, &b)
		blocks = append(blocks, b)
	}
	checkpointState, _ := consensus.ApplyBlock(cs, b, consensus.V1BlockSupplement{}, time.Time{})

	// initialize manager at checkpoint
	store, err := NewDBStoreAtCheckpoint(NewMemDB(), cs, b, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := NewManager(store)
	// min reorg index should be at checkpoint
	if minReorg := cm.MinReorgIndex(); minReorg != checkpointState.Index {
		t.Fatal("unexpected min reorg index:", minReorg, "expected:", checkpointState.Index)
	}

	// reinitialize at genesis
	store, err = NewDBStore(NewMemDB(), n, genesisBlock, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm = NewManager(store)
	if minReorg := cm.MinReorgIndex(); minReorg.ID != genesisBlock.ID() {
		t.Fatal("unexpected min reorg index:", minReorg, "expected:", genesisBlock.ID())
	}
	// add intervening blocks
	if err := cm.AddBlocks(blocks); err != nil {
		t.Fatal(err)
	} else if cm.Tip() != checkpointState.Index {
		t.Fatal("tip mismatch:", cm.Tip(), "expected:", checkpointState.Index)
	}
	// min reorg index should still be at genesis
	if minReorg := cm.MinReorgIndex(); minReorg.ID != genesisBlock.ID() {
		t.Fatal("unexpected min reorg index:", minReorg, "expected:", genesisBlock.ID())
	}
}

// mineEmptyBlocks mines n blocks containing only a miner payout. Returns the
// chain manager's tip after mining.
func mineEmptyBlocks(t *testing.T, cm *Manager, n int) types.ChainIndex {
	t.Helper()
	for range n {
		cs := cm.TipState()
		b := types.Block{
			ParentID:  cs.Index.ID,
			Timestamp: types.CurrentTimestamp(),
			MinerPayouts: []types.SiacoinOutput{{
				Value:   cs.BlockReward(),
				Address: types.Address(frand.Entropy256()),
			}},
		}
		findBlockNonce(cs, &b)
		if err := cm.AddBlocks([]types.Block{b}); err != nil {
			t.Fatal(err)
		}
		println("mined block at height", cs.Index.Height+1)
	}
	return cm.Tip()
}

// TestReorgPathMaxLen exercises the maxLen parameter of reorgPath: paths
// at or below the limit return cleanly, paths exceeding it return an error
// containing "too long".
func TestReorgPathMaxLen(t *testing.T) {
	n, genesisBlock := TestnetZen()
	n.InitialTarget = types.BlockID{0xFF}
	n.BlockInterval = time.Second
	n.MaturityDelay = 5
	n.HardforkDevAddr.Height = 1
	n.HardforkTax.Height = 1
	n.HardforkStorageProof.Height = 1
	n.HardforkOak.Height = 1
	n.HardforkASIC.Height = 1
	n.HardforkFoundation.Height = 1
	n.HardforkV2.AllowHeight = 1000
	n.HardforkV2.RequireHeight = 1000
	n.HardforkV2.FinalCutHeight = 1000
	store, err := NewDBStore(NewMemDB(), n, genesisBlock, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := NewManager(store)

	const chainLen = 200
	tip := mineEmptyBlocks(t, cm, chainLen)
	genesisIdx := types.ChainIndex{Height: 0, ID: genesisBlock.ID()}

	cases := []struct {
		name      string
		maxLen    int
		shouldErr bool
	}{
		{"large maxLen", chainLen * 5, false},
		{"exactly path length", chainLen, false},
		{"one below path length", chainLen - 1, true},
		{"well below path length", chainLen / 2, true},
		{"zero maxLen", 0, true},
		{"math.MaxInt", math.MaxInt, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sp, unlock := cm.scratchpad()
			defer unlock()
			_, _, err := cm.reorgPath(sp, genesisIdx, tip, tc.maxLen)
			if tc.shouldErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				if !strings.Contains(err.Error(), "too long") {
					t.Fatalf("expected 'too long' error, got %v", err)
				}
			} else if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

// TestReorgPathBogusBasisBailsFast verifies that reorgPath rejects a bogus
// basis cheaply via its in-loop maxLen guard.
func TestReorgPathBogusBasisBailsFast(t *testing.T) {
	n, genesisBlock := TestnetZen()
	n.InitialTarget = types.BlockID{0xFF}
	n.BlockInterval = time.Second
	n.MaturityDelay = 5
	n.HardforkDevAddr.Height = 1
	n.HardforkTax.Height = 1
	n.HardforkStorageProof.Height = 1
	n.HardforkOak.Height = 1
	n.HardforkASIC.Height = 1
	n.HardforkFoundation.Height = 1
	n.HardforkV2.AllowHeight = 1000
	n.HardforkV2.RequireHeight = 1000
	n.HardforkV2.FinalCutHeight = 1000
	store, err := NewDBStore(NewMemDB(), n, genesisBlock, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := NewManager(store)

	// mine enough real blocks that the in-loop cap fires before the rewind
	// reaches genesis (and would otherwise error with ErrMissingBlock).
	tip := mineEmptyBlocks(t, cm, 200)

	// real tip ID, but height far past tip
	bogus := types.ChainIndex{Height: math.MaxUint64, ID: tip.ID}

	const maxLen = 144
	sp, unlock := cm.scratchpad()
	defer unlock()
	revert, apply, err := cm.reorgPath(sp, bogus, tip, maxLen)
	if err == nil {
		t.Fatal("expected error for bogus basis, got nil")
	}
	if !strings.Contains(err.Error(), "too long") {
		t.Fatalf("expected 'too long' error, got %v", err)
	}
	// Cap should fire one iteration after exceeding maxLen, so revert+apply
	// is bounded near maxLen+1. Anything beyond that means the in-loop check
	// is missing or has regressed.
	if pathLen := len(revert) + len(apply); pathLen > maxLen+2 {
		t.Fatalf("revert+apply grew to %d, expected ≤ %d (maxLen+2)", pathLen, maxLen+2)
	}
}

func TestReadsDoNotBlockOnWriters(t *testing.T) {
	n, genesisBlock := TestnetZen()
	genesisBlock.Transactions = nil
	store, err := NewDBStore(NewMemDB(), n, genesisBlock, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := NewManager(store)
	tipState := cm.TipState()

	// simulate a long-running writer by holding the write lock; readers
	// should still be able to observe the snapshot
	_, unlock := cm.scratchpad()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if cm.TipState().Index != tipState.Index {
			t.Error("unexpected tip state")
		}
		if _, ok := cm.Block(genesisBlock.ID()); !ok {
			t.Error("missing genesis block")
		}
		if _, ok := cm.BestIndex(0); !ok {
			t.Error("missing genesis index")
		}
		if _, _, err := cm.UpdatesSince(types.ChainIndex{}, 10); err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("reads blocked while writer held the write lock")
	}
	unlock()
}

// TestManagerConcurrentReads exercises the Manager's read methods from many
// goroutines while blocks are concurrently added, verifying (particularly
// under the race detector) that readers observe consistent snapshots without
// blocking on writers.
func TestManagerConcurrentReads(t *testing.T) {
	n, genesisBlock := TestnetZen()
	genesisBlock.Transactions = nil
	n.InitialTarget = types.BlockID{0xFF}
	n.BlockInterval = time.Second
	n.MaturityDelay = 5
	n.HardforkDevAddr.Height = 1
	n.HardforkTax.Height = 1
	n.HardforkStorageProof.Height = 1
	n.HardforkOak.Height = 1
	n.HardforkASIC.Height = 1
	n.HardforkFoundation.Height = 1
	n.HardforkV2.AllowHeight = 1000
	n.HardforkV2.RequireHeight = 1000
	n.HardforkV2.FinalCutHeight = 1000
	store, err := NewDBStore(NewMemDB(), n, genesisBlock, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := NewManager(store)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 8 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				// each of these should observe a consistent snapshot; since
				// the chain is extended linearly, blocks and best indices
				// visible in one call must remain visible in the next
				tip := cm.Tip()
				if cs := cm.TipState(); cs.Index.Height < tip.Height {
					t.Error("tip height regressed:", cs.Index, tip)
				}
				if index, ok := cm.BestIndex(tip.Height); !ok || index != tip {
					t.Error("tip not on best chain:", tip, index)
				}
				if b, ok := cm.Block(tip.ID); !ok {
					t.Error("missing tip block:", tip)
				} else if b.ID() != tip.ID {
					t.Error("block ID mismatch:", b.ID(), tip.ID)
				}
				if _, ok := cm.State(tip.ID); !ok {
					t.Error("missing tip state:", tip)
				}
				if _, err := cm.History(); err != nil {
					t.Error(err)
				}
				if _, _, err := cm.UpdatesSince(tip, 10); err != nil {
					t.Error(err)
				}
				if _, _, err := cm.Headers(tip, 10); err != nil {
					t.Error(err)
				}
				if _, _, err := cm.BlocksForHistory([]types.BlockID{tip.ID}, 10); err != nil {
					t.Error(err)
				}
				cm.MinReorgIndex()
				cm.PoolTransactions()
				cm.RecommendedFee()
			}
		})
	}

	mineEmptyBlocks(t, cm, 25)
	close(stop)
	wg.Wait()

	if cm.Tip().Height != 25 {
		t.Fatal("expected tip height 25, got", cm.Tip().Height)
	}
}

// TestSnapshotDoesNotBlockWrites verifies that a long-lived snapshot neither
// stalls writers nor observes their effects.
func TestSnapshotDoesNotBlockWrites(t *testing.T) {
	n, genesisBlock := TestnetZen()
	genesisBlock.Transactions = nil
	n.InitialTarget = types.BlockID{0xFF}
	n.BlockInterval = time.Second
	n.MaturityDelay = 5
	n.HardforkDevAddr.Height = 1
	n.HardforkTax.Height = 1
	n.HardforkStorageProof.Height = 1
	n.HardforkOak.Height = 1
	n.HardforkASIC.Height = 1
	n.HardforkFoundation.Height = 1
	n.HardforkV2.AllowHeight = 1000
	n.HardforkV2.RequireHeight = 1000
	n.HardforkV2.FinalCutHeight = 1000
	store, err := NewDBStore(NewMemDB(), n, genesisBlock, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := NewManager(store)
	tipState := cm.TipState()

	// hold a snapshot across several AddBlocks calls; if snapshots excluded
	// writers, this would deadlock
	snap, release := store.Snapshot()
	defer release()
	mineEmptyBlocks(t, cm, 5)

	// the Manager should have advanced...
	if cm.Tip().Height != tipState.Index.Height+5 {
		t.Fatal("expected tip to advance to height 5, got", cm.Tip().Height)
	}
	// ...while the held snapshot still reflects the old tip
	if snap.TipState().Index != tipState.Index {
		t.Fatal("snapshot tip changed:", snap.TipState().Index)
	} else if _, ok := snap.BestIndex(tipState.Index.Height + 1); ok {
		t.Fatal("snapshot should not see new blocks")
	}

	// a snapshot taken now should see the new tip
	snap2, release2 := store.Snapshot()
	defer release2()
	if snap2.TipState().Index != cm.Tip() {
		t.Fatal("new snapshot tip mismatch:", snap2.TipState().Index, cm.Tip())
	}
}

func TestBlockMedianFee(t *testing.T) {
	n, _ := TestnetZen()
	cs := n.GenesisState()

	// a single txn filling >75% of the block determines the fee
	v1 := types.Transaction{
		MinerFees:     []types.Currency{types.Siacoins(1)},
		ArbitraryData: [][]byte{make([]byte, 1_600_000)},
	}
	b := types.Block{Transactions: []types.Transaction{v1}}
	if got, want := blockMedianFee(cs, b), types.Siacoins(1).Div64(cs.TransactionWeight(v1)); !got.Equals(want) {
		t.Fatalf("v1: expected %v, got %v", want, got)
	}

	v2 := types.V2Transaction{
		MinerFee:      types.Siacoins(1),
		ArbitraryData: make([]byte, 1_600_000),
	}
	b = types.Block{V2: &types.V2BlockData{Transactions: []types.V2Transaction{v2}}}
	if got, want := blockMedianFee(cs, b), types.Siacoins(1).Div64(cs.V2TransactionWeight(v2)); !got.Equals(want) {
		t.Fatalf("v2: expected %v, got %v", want, got)
	}

	// a mostly empty block yields zero
	v2.ArbitraryData = []byte{1}
	b = types.Block{V2: &types.V2BlockData{Transactions: []types.V2Transaction{v2}}}
	if got := blockMedianFee(cs, b); !got.IsZero() {
		t.Fatalf("expected zero fee, got %v", got)
	}
}

func TestPoolEphemeralParent(t *testing.T) {
	n, genesisBlock := TestnetZen()
	n.InitialTarget = types.BlockID{0xFF}
	n.HardforkDevAddr.Height = 0
	n.HardforkTax.Height = 0
	n.HardforkStorageProof.Height = 0
	n.HardforkOak.Height = 0
	n.HardforkOak.FixHeight = 0
	n.HardforkASIC.Height = 0
	n.HardforkFoundation.Height = 0
	n.HardforkV2.AllowHeight = 0

	pk := types.GeneratePrivateKey()
	addr := types.StandardAddress(pk.PublicKey())
	genesisBlock.Transactions = []types.Transaction{{
		SiacoinOutputs: []types.SiacoinOutput{{Address: addr, Value: types.Siacoins(100)}},
	}}
	bs := consensus.V1BlockSupplement{Transactions: make([]consensus.V1TransactionSupplement, 1)}
	_, cau := consensus.ApplyBlock(n.GenesisState(), genesisBlock, bs, time.Time{})

	store, err := NewDBStore(NewMemDB(), n, genesisBlock, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := NewManager(store)
	basis := cm.Tip()
	cs := cm.TipState()
	policy := types.SatisfiedPolicy{Policy: types.PolicyPublicKey(pk.PublicKey())}

	// parent spends the genesis output, child spends the parent's output
	parent := types.V2Transaction{
		SiacoinInputs: []types.V2SiacoinInput{{
			Parent:          cau.SiacoinElementDiffs()[0].SiacoinElement.Copy(),
			SatisfiedPolicy: policy,
		}},
		SiacoinOutputs: []types.SiacoinOutput{{Address: addr, Value: types.Siacoins(99)}},
		MinerFee:       types.Siacoins(1),
	}
	parent.SiacoinInputs[0].SatisfiedPolicy.Signatures = []types.Signature{pk.SignHash(cs.InputSigHash(parent))}
	child := types.V2Transaction{
		SiacoinInputs: []types.V2SiacoinInput{{
			Parent:          parent.EphemeralSiacoinOutput(0),
			SatisfiedPolicy: policy,
		}},
		MinerFee: types.Siacoins(99),
	}
	child.SiacoinInputs[0].SatisfiedPolicy.Signatures = []types.Signature{pk.SignHash(cs.InputSigHash(child))}
	txns := []types.V2Transaction{parent, child}

	if _, err := cm.AddV2PoolTransactions(basis, txns); err != nil {
		t.Fatal(err)
	}

	// both transactions should survive a block that doesn't confirm them
	mineEmptyBlocks(t, cm, 1)
	if len(cm.V2PoolTransactions()) != 2 {
		t.Fatal("unexpected", len(cm.V2PoolTransactions()))
	}

	// updating the set from an older basis should also work
	updated, err := cm.UpdateV2TransactionSet(txns, basis, cm.Tip())
	if err != nil {
		t.Fatal(err)
	} else if len(updated) != 2 {
		t.Fatal("unexpected", len(updated))
	} else if updated[1].SiacoinInputs[0].Parent.StateElement.LeafIndex != types.UnassignedLeafIndex {
		t.Fatal("child input should still be ephemeral")
	} else if known, err := cm.AddV2PoolTransactions(cm.Tip(), updated); err != nil {
		t.Fatal(err)
	} else if !known {
		t.Fatal("expected set to be known")
	}

	// a child without its parent passes the update and is rejected by the pool
	if orphan, err := cm.UpdateV2TransactionSet([]types.V2Transaction{child}, basis, cm.Tip()); err != nil {
		t.Fatal(err)
	} else if len(orphan) != 1 || orphan[0].ID() != child.ID() {
		t.Fatal("orphan mismatch")
	} else if orphan[0].SiacoinInputs[0].Parent.StateElement.LeafIndex != types.UnassignedLeafIndex {
		t.Fatal("orphan input should still be ephemeral")
	} else if _, err := cm.AddV2PoolTransactions(cm.Tip(), orphan); err == nil || !strings.Contains(err.Error(), "claims unknown ephemeral output") {
		t.Fatal("unexpected", err)
	}

	// confirm only the parent
	snap, release := store.Snapshot()
	defer release()
	cs = cm.TipState()
	fork1, forkState := mineBlock(snap, cs, nil)
	fork2, _ := mineBlock(snap, forkState, nil)
	b, _ := mineBlock(snap, cs, []types.V2Transaction{updated[0]})
	if err := cm.AddBlocks([]types.Block{b}); err != nil {
		t.Fatal(err)
	}
	confirmedChild, ok := cm.V2PoolTransaction(child.ID())
	if !ok {
		t.Fatal("child missing after parent confirmed")
	} else if confirmedChild.SiacoinInputs[0].Parent.StateElement.LeafIndex == types.UnassignedLeafIndex {
		t.Fatal("child input should be confirmed")
	} else if len(cm.V2PoolTransactions()) != 1 {
		t.Fatal("unexpected", len(cm.V2PoolTransactions()))
	}
	confirmedTip := cm.Tip()

	// revert the parent's block, both transactions return to the pool
	if err := cm.AddBlocks([]types.Block{fork1, fork2}); err != nil {
		t.Fatal(err)
	} else if cm.Tip().ID != fork2.ID() {
		t.Fatal("reorg failed")
	} else if _, ok := cm.V2PoolTransaction(child.ID()); !ok {
		t.Fatal("child missing after reorg")
	} else if _, ok := cm.V2PoolTransaction(parent.ID()); !ok {
		t.Fatal("parent missing after reorg")
	}

	// updating the child across the reorg makes its input ephemeral again
	if reverted, err := cm.UpdateV2TransactionSet([]types.V2Transaction{confirmedChild}, confirmedTip, cm.Tip()); err != nil {
		t.Fatal(err)
	} else if len(reverted) != 1 || reverted[0].ID() != child.ID() {
		t.Fatal("reverted mismatch")
	} else if reverted[0].SiacoinInputs[0].Parent.StateElement.LeafIndex != types.UnassignedLeafIndex {
		t.Fatal("child input should be ephemeral after reorg")
	}
}
