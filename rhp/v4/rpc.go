package rhp

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"time"

	"go.sia.tech/core/consensus"
	rhp4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"lukechampine.com/frand"
)

const defaultStreamTimeout = 2 * time.Minute

// The following constants define significant protocol versions for RHP4 with
// descriptions on changes made to the protocol to conveniently compare against.
var (
	// ProtocolVersion400 is the initial protocol version of RHP4 as introduced
	// by the v2 hardfork.
	ProtocolVersion400 = rhp4.ProtocolVersion{4, 0, 0}

	// ProtocolVersion500 added the RefreshContractPartialRollover RPC.
	ProtocolVersion500 = rhp4.ProtocolVersion{5, 0, 0}

	// ProtocolVersion501 fixed hosts not accepting a pruning request for
	// MaxSectorBatchSize.
	ProtocolVersion501 = rhp4.ProtocolVersion{5, 0, 1}

	// ProtocolVersion502 fixed hosts performing invalid MaxCollateral
	// validation on partial rollover refreshes.
	ProtocolVersion502 = rhp4.ProtocolVersion{5, 0, 2}

	// ProtocolVersion510 added RHP account pools.
	ProtocolVersion510 = rhp4.ProtocolVersion{5, 1, 0}

	// ProtocolVersion520 allows refreshing contracts when the host is not
	// accepting contracts.
	ProtocolVersion520 = rhp4.ProtocolVersion{5, 2, 0}
)

var (
	// ErrInvalidRoot is returned when RPCWrite returns a sector root that does
	// not match the expected value.
	ErrInvalidRoot = errors.New("invalid root")
	// ErrInvalidProof is returned when an RPC returns an invalid Merkle proof.
	ErrInvalidProof = errors.New("invalid proof")
	// ErrDuplicatePayout is returned by the host when a new contract's total
	// payout matches one of the renter's renewed or unresolved contracts.
	// Adjust the allowance or collateral and retry.
	ErrDuplicatePayout = rhp4.NewRPCError(rhp4.ErrorCodeBadRequest, "contract payout matches an existing contract")
)

var zeros = zeroReader{}

type zeroReader struct{}

func (r zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

type timeoutConn struct {
	net.Conn
	close chan struct{}
}

func (c *timeoutConn) Close() error {
	select {
	case <-c.close:
	default:
		close(c.close)
	}
	return c.Conn.Close()
}

// clientErr wraps an error in a client RPCError to distinguish between errors
// returned by the host, transport errors and errors that occur on the client
// side.
func clientErr(desc string, inner error) error {
	return errors.Join(rhp4.NewRPCError(rhp4.ErrorCodeClientError, desc), inner)
}

// clientErrf is similar to clientErr but doesn't wrap an existing error
func clientErrf(format string, args ...any) error {
	return rhp4.NewRPCError(rhp4.ErrorCodeClientError, fmt.Sprintf(format, args...))
}

// recoverPanic converts a panic, e.g. from a malicious host response, into an
// error.
func recoverPanic(err *error) {
	if r := recover(); r != nil {
		*err = clientErrf("panic in RPC: %v", r)
	}
}

// releaseInputsOnError recovers a panic and releases the renter's funded
// inputs if the RPC failed. Host inputs must never be released, since a host
// could list the renter's other locked UTXOs.
func releaseInputsOnError(signer FormContractSigner, renterInputs []types.V2SiacoinInput, err *error) {
	if r := recover(); r != nil {
		*err = clientErrf("panic in RPC: %v", r)
	}
	if *err != nil {
		signer.ReleaseInputs([]types.V2Transaction{{SiacoinInputs: renterInputs}})
	}
}

// hostBasisLeeway is the number of blocks the host's basis may be behind the
// tip.
const hostBasisLeeway = 6

// policyKeys calls fn with every ed25519 key in p and reports whether p
// contains an opaque policy.
func policyKeys(p types.SpendPolicy, fn func(types.PublicKey)) (opaque bool) {
	switch p := p.Type.(type) {
	case types.PolicyTypePublicKey:
		fn(types.PublicKey(p))
	case types.PolicyTypeUnlockConditions:
		for _, uk := range p.PublicKeys {
			if uk.Algorithm == types.SpecifierEd25519 {
				var pk types.PublicKey
				copy(pk[:], uk.Key)
				fn(pk)
			}
		}
	case types.PolicyTypeThreshold:
		for _, sp := range p.Of {
			opaque = policyKeys(sp, fn) || opaque
		}
	case types.PolicyTypeOpaque:
		return true
	}
	return opaque
}

// validateHostInputs returns an error if the host's inputs are not confirmed
// outputs with a policy independent of the renter's. txn must already have the
// renter's satisfied policies.
func validateHostInputs(tp TxPool, tip, basis types.ChainIndex, txn types.V2Transaction, renterInputs int) error {
	hostInputs := txn.SiacoinInputs[renterInputs:]
	if len(hostInputs) == 0 {
		return nil
	}
	// NOTE: hash preimages revealed by the renter are not checked. The single
	// address wallet doesn't use them.
	renterKeys := make(map[types.PublicKey]bool)
	for _, sci := range txn.SiacoinInputs[:renterInputs] {
		policyKeys(sci.SatisfiedPolicy.Policy, func(pk types.PublicKey) { renterKeys[pk] = true })
	}

	for i, sci := range hostInputs {
		policy := sci.SatisfiedPolicy.Policy
		var renterKey bool
		// proofs of unconfirmed elements are not validated, so this check
		// must come first
		if sci.Parent.StateElement.LeafIndex == types.UnassignedLeafIndex {
			return fmt.Errorf("host input %d is unconfirmed", i)
		} else if policy.Type == nil || policy.Address() != sci.Parent.SiacoinOutput.Address {
			return fmt.Errorf("host input %d policy does not match its address", i)
		} else if opaque := policyKeys(policy, func(pk types.PublicKey) { renterKey = renterKey || renterKeys[pk] }); opaque || renterKey {
			return fmt.Errorf("host input %d has an unexpected policy", i)
		}
	}

	// the host's basis is not known, so its proofs are checked against the
	// renter's basis and every state near the tip
	valid := func(index types.ChainIndex) bool {
		cs, ok := tp.State(index.ID)
		return ok && cs.Elements.ValidateTransactionElements(types.V2Transaction{SiacoinInputs: hostInputs}) == nil
	}
	if valid(basis) {
		return nil
	}
	for height := tip.Height - min(tip.Height, hostBasisLeeway); height <= tip.Height; height++ {
		if index, ok := tp.BestIndex(height); ok && valid(index) {
			return nil
		}
	}
	return errors.New("host input proofs are not valid near the tip")
}

// openStream dials a stream setting the default timeout if the context has no
// deadline. The stream lifetime is tied to the context.
func openStream(ctx context.Context, t TransportClient, defaultTimeout time.Duration) (net.Conn, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}

	s, err := t.DialStream(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to dial stream: %w", err)
	}

	if _, ok := ctx.Deadline(); !ok && defaultTimeout != 0 {
		if err := s.SetDeadline(time.Now().Add(defaultTimeout)); err != nil {
			_ = s.Close()
			return nil, fmt.Errorf("failed to set default timeout %q: %w", defaultTimeout, err)
		}
	}

	closeChan := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
		case <-closeChan:
		}
		s.Close()
	}()
	return &timeoutConn{Conn: s, close: closeChan}, nil
}

type (
	// A TransportClient is a generic multiplexer for outgoing streams.
	TransportClient interface {
		DialStream(ctx context.Context) (net.Conn, error)

		FrameSize() int
		PeerKey() types.PublicKey

		Close() error
	}

	// A ReaderLen is an io.Reader that also provides the length method.
	ReaderLen interface {
		io.Reader
		Len() (int, error)
	}

	// A TxPool manages the transaction pool.
	TxPool interface {
		// V2TransactionSet returns the full transaction set and basis necessary
		// for broadcasting a transaction. The transaction will be updated if
		// the provided basis does not match the current tip. The transaction set
		// includes the parents and the transaction itself in an order valid
		// for broadcasting.
		V2TransactionSet(basis types.ChainIndex, txn types.V2Transaction) (types.ChainIndex, []types.V2Transaction, error)
		// BestIndex returns the index of the block at the given height on the
		// best chain.
		BestIndex(height uint64) (types.ChainIndex, bool)
		// State returns the consensus state for the given block ID.
		State(types.BlockID) (consensus.State, bool)
	}

	// A ContractSigner is a minimal interface for contract signing.
	ContractSigner interface {
		SignHash(types.Hash256) types.Signature
	}

	// A TransactionInputSigner is an interface for signing v2 transactions using
	// a single private key.
	TransactionInputSigner interface {
		SignV2Inputs(*types.V2Transaction, []int)
	}

	// A TransactionFunder is an interface for funding v2 transactions.
	TransactionFunder interface {
		FundV2Transaction(txn *types.V2Transaction, amount types.Currency) (types.ChainIndex, []int, error)
		RecommendedFee() types.Currency
		ReleaseInputs([]types.V2Transaction)
	}

	// FormContractSigner is the minimal interface required to fund and sign a
	// contract formation transaction.
	FormContractSigner interface {
		ContractSigner
		TransactionInputSigner
		TransactionFunder
	}
)

type (
	// A TransactionSet is a set of transactions that are valid as of the
	// provided chain index.
	TransactionSet struct {
		Basis        types.ChainIndex      `json:"basis"`
		Transactions []types.V2Transaction `json:"transactions"`
	}

	// ContractRevision pairs a contract ID with a revision.
	ContractRevision struct {
		ID       types.FileContractID `json:"id"`
		Revision types.V2FileContract `json:"revision"`
	}
)

type (
	// An AccountBalance pairs an account with its current balance.
	AccountBalance struct {
		Account rhp4.Account   `json:"account"`
		Balance types.Currency `json:"balance"`
	}

	// RPCWriteSectorResult contains the result of executing the write sector RPC.
	RPCWriteSectorResult struct {
		Root  types.Hash256 `json:"root"`
		Usage rhp4.Usage    `json:"usage"`
	}

	// RPCReadSectorResult contains the result of executing the read sector RPC.
	RPCReadSectorResult struct {
		Usage rhp4.Usage `json:"usage"`
	}

	// RPCVerifySectorResult contains the result of executing the verify sector RPC.
	RPCVerifySectorResult struct {
		Usage rhp4.Usage `json:"usage"`
	}

	// RPCFreeSectorsResult contains the result of executing the remove sectors RPC.
	RPCFreeSectorsResult struct {
		Revision types.V2FileContract `json:"revision"`
		Usage    rhp4.Usage           `json:"usage"`
	}

	// RPCAppendSectorsResult contains the result of executing the append sectors
	// RPC.
	RPCAppendSectorsResult struct {
		Revision types.V2FileContract `json:"revision"`
		Usage    rhp4.Usage           `json:"usage"`
		Sectors  []types.Hash256      `json:"sectors"`
	}

	// RPCFundAccountResult contains the result of executing the fund accounts RPC.
	RPCFundAccountResult struct {
		Revision types.V2FileContract `json:"revision"`
		Balances []AccountBalance     `json:"balances"`
		Usage    rhp4.Usage           `json:"usage"`
	}

	// RPCReplenishAccountsParams contains the parameters for the replenish accounts RPC.
	RPCReplenishAccountsParams struct {
		Accounts []rhp4.Account   `json:"accounts"`
		Target   types.Currency   `json:"target"`
		Contract ContractRevision `json:"contract"`
	}

	// RPCReplenishAccountsResult contains the result of executing the replenish accounts RPC.
	RPCReplenishAccountsResult struct {
		Revision types.V2FileContract  `json:"revision"`
		Deposits []rhp4.AccountDeposit `json:"deposits"`
		Usage    rhp4.Usage            `json:"usage"`
	}

	// A PoolBalance pairs a pool key with its current balance.
	PoolBalance struct {
		Pool    rhp4.Account   `json:"pool"`
		Balance types.Currency `json:"balance"`
	}

	// RPCReplenishPoolsParams contains the parameters for the replenish pools RPC.
	RPCReplenishPoolsParams struct {
		Pools    []rhp4.Account   `json:"pools"`
		Target   types.Currency   `json:"target"`
		Contract ContractRevision `json:"contract"`
	}

	// RPCReplenishPoolsResult contains the result of executing the replenish pools RPC.
	RPCReplenishPoolsResult struct {
		Revision types.V2FileContract  `json:"revision"`
		Deposits []rhp4.AccountDeposit `json:"deposits"`
		Usage    rhp4.Usage            `json:"usage"`
	}

	// RPCSectorRootsResult contains the result of executing the sector roots RPC.
	RPCSectorRootsResult struct {
		Revision types.V2FileContract `json:"revision"`
		Roots    []types.Hash256      `json:"roots"`
		Usage    rhp4.Usage           `json:"usage"`
	}

	// RPCFormContractResult contains the result of executing the form contract RPC.
	RPCFormContractResult struct {
		Contract     ContractRevision `json:"contract"`
		FormationSet TransactionSet   `json:"formationSet"`
		Cost         types.Currency   `json:"cost"`
		Usage        rhp4.Usage       `json:"usage"`
	}

	// RPCRenewContractResult contains the result of executing the renew contract RPC.
	RPCRenewContractResult struct {
		Contract   ContractRevision `json:"contract"`
		RenewalSet TransactionSet   `json:"renewalSet"`
		Cost       types.Currency   `json:"cost"`
		Usage      rhp4.Usage       `json:"usage"`
	}

	// RPCRefreshContractResult contains the result of executing the refresh contract RPC.
	RPCRefreshContractResult struct {
		Contract   ContractRevision `json:"contract"`
		RenewalSet TransactionSet   `json:"renewalSet"`
		Cost       types.Currency   `json:"cost"`
		Usage      rhp4.Usage       `json:"usage"`
	}
)

func callSingleRoundtripRPC(ctx context.Context, t TransportClient, rpcID types.Specifier, req, resp rhp4.Object) error {
	s, err := openStream(ctx, t, defaultStreamTimeout)
	if err != nil {
		return fmt.Errorf("failed to dial stream: %w", err)
	}
	defer s.Close()

	if err := rhp4.WriteRequest(s, rpcID, req); err != nil {
		return fmt.Errorf("failed to write request: %w", err)
	} else if err := rhp4.ReadResponse(s, resp); err != nil {
		return fmt.Errorf("failed to read response: %w", err)
	}
	return nil
}

func rpcRefreshContract(ctx context.Context, t TransportClient, tp TxPool, signer FormContractSigner, cs consensus.State, p rhp4.HostPrices, hostAddress types.Address, existing types.V2FileContract, params rhp4.RPCRefreshContractParams, partialRollover bool) (_ RPCRefreshContractResult, err error) {
	defer recoverPanic(&err)

	var renewal types.V2FileContractRenewal
	var usage rhp4.Usage
	var id types.Specifier
	if partialRollover {
		renewal, usage = rhp4.RefreshContractPartialRollover(existing, p, hostAddress, params)
		id = rhp4.RPCRefreshPartialID
	} else {
		renewal, usage = rhp4.RefreshContractFullRollover(existing, p, hostAddress, params)
		id = rhp4.RPCRefreshContractID
	}

	renewalTxn := types.V2Transaction{
		MinerFee: signer.RecommendedFee().Mul64(1000),
	}

	renterCost, hostCost := rhp4.RefreshCost(cs, p, renewal, renewalTxn.MinerFee)
	req := rhp4.RPCRefreshContractRequest{
		Prices:   p,
		Refresh:  params,
		MinerFee: renewalTxn.MinerFee,
	}

	basis, toSign, err := signer.FundV2Transaction(&renewalTxn, renterCost)
	if err != nil {
		return RPCRefreshContractResult{}, clientErr("failed to fund transaction", err)
	}
	defer releaseInputsOnError(signer, slices.Clone(renewalTxn.SiacoinInputs), &err)

	req.Basis, req.RenterParents, err = tp.V2TransactionSet(basis, renewalTxn)
	if err != nil {
		return RPCRefreshContractResult{}, clientErr("failed to get transaction set", err)
	}
	// last transaction is the renewal with updated proofs
	renewalTxn, req.RenterParents = req.RenterParents[len(req.RenterParents)-1], req.RenterParents[:len(req.RenterParents)-1]
	for _, si := range renewalTxn.SiacoinInputs {
		req.RenterInputs = append(req.RenterInputs, si.Parent.Move())
	}

	sigHash := req.ChallengeSigHash(existing.RevisionNumber)
	req.ChallengeSignature = signer.SignHash(sigHash)

	s, err := openStream(ctx, t, defaultStreamTimeout)
	if err != nil {
		return RPCRefreshContractResult{}, fmt.Errorf("failed to dial stream: %w", err)
	}
	defer s.Close()

	if err := rhp4.WriteRequest(s, id, &req); err != nil {
		return RPCRefreshContractResult{}, fmt.Errorf("failed to write request: %w", err)
	}

	var hostInputsResp rhp4.RPCRefreshContractResponse
	if err := rhp4.ReadResponse(s, &hostInputsResp); err != nil {
		return RPCRefreshContractResult{}, fmt.Errorf("failed to read host inputs response: %w", err)
	}

	// add the host inputs to the transaction
	var hostInputSum types.Currency
	for _, si := range hostInputsResp.HostInputs {
		renewalTxn.SiacoinInputs = append(renewalTxn.SiacoinInputs, si)
		sum, overflow := hostInputSum.AddWithOverflow(si.Parent.SiacoinOutput.Value)
		if overflow {
			return RPCRefreshContractResult{}, clientErrf("host inputs overflow")
		}
		hostInputSum = sum
	}

	// verify the host added enough inputs
	if n := hostInputSum.Cmp(hostCost); n < 0 {
		return RPCRefreshContractResult{}, clientErrf("expected host to fund %v, got %v", hostCost, hostInputSum)
	} else if n > 0 {
		// add change output
		renewalTxn.SiacoinOutputs = append(renewalTxn.SiacoinOutputs, types.SiacoinOutput{
			Address: renewal.NewContract.HostOutput.Address,
			Value:   hostInputSum.Sub(hostCost),
		})
	}

	// sign the renter inputs after adding the host inputs
	renewalTxn.FileContractResolutions = []types.V2FileContractResolution{{
		// only the ID is needed when signing; the host's response will contain
		// the full StateElement
		Parent:     types.V2FileContractElement{ID: params.ContractID},
		Resolution: &renewal,
	}}
	signer.SignV2Inputs(&renewalTxn, toSign)
	if err := validateHostInputs(tp, cs.Index, req.Basis, renewalTxn, len(req.RenterInputs)); err != nil {
		return RPCRefreshContractResult{}, clientErr("invalid host inputs", err)
	}
	// sign the renewal
	renewalSigHash := cs.RenewalSigHash(renewal)
	renewal.RenterSignature = signer.SignHash(renewalSigHash)
	// sign the new contract
	contractSigHash := cs.ContractSigHash(renewal.NewContract)
	renewal.NewContract.RenterSignature = signer.SignHash(contractSigHash)

	// send the renter signatures
	renterPolicyResp := rhp4.RPCRefreshContractSecondResponse{
		RenterRenewalSignature:  renewal.RenterSignature,
		RenterContractSignature: renewal.NewContract.RenterSignature,
	}
	for _, si := range renewalTxn.SiacoinInputs[:len(req.RenterInputs)] {
		renterPolicyResp.RenterSatisfiedPolicies = append(renterPolicyResp.RenterSatisfiedPolicies, si.SatisfiedPolicy)
	}
	if err := rhp4.WriteResponse(s, &renterPolicyResp); err != nil {
		return RPCRefreshContractResult{}, fmt.Errorf("failed to write signature response: %w", err)
	}

	// read the finalized transaction set
	var hostTransactionSetResp rhp4.RPCRefreshContractThirdResponse
	if err := rhp4.ReadResponse(s, &hostTransactionSetResp); err != nil {
		return RPCRefreshContractResult{}, fmt.Errorf("failed to read final response: %w", err)
	}

	if len(hostTransactionSetResp.TransactionSet) == 0 {
		return RPCRefreshContractResult{}, clientErrf("expected at least one host transaction")
	}
	hostRenewalTxn := hostTransactionSetResp.TransactionSet[len(hostTransactionSetResp.TransactionSet)-1]
	if len(hostRenewalTxn.FileContractResolutions) != 1 {
		return RPCRefreshContractResult{}, clientErrf("expected exactly one resolution")
	}

	hostRenewal, ok := hostRenewalTxn.FileContractResolutions[0].Resolution.(*types.V2FileContractRenewal)
	if !ok {
		return RPCRefreshContractResult{}, clientErrf("expected renewal resolution")
	} else if hostRenewalTxn.FileContractResolutions[0].Parent.ID != params.ContractID {
		return RPCRefreshContractResult{}, clientErrf("resolution parent mismatch")
	} else if renewalTxn.ID() != hostRenewalTxn.ID() {
		return RPCRefreshContractResult{}, clientErrf("transaction ID mismatch")
	}

	// validate the host signature
	if !existing.HostPublicKey.VerifyHash(renewalSigHash, hostRenewal.HostSignature) {
		return RPCRefreshContractResult{}, clientErrf("invalid host renewal signature")
	} else if !existing.HostPublicKey.VerifyHash(contractSigHash, hostRenewal.NewContract.HostSignature) {
		return RPCRefreshContractResult{}, clientErrf("invalid host contract signature")
	}
	return RPCRefreshContractResult{
		Contract: ContractRevision{
			ID:       params.ContractID.V2RenewalID(),
			Revision: hostRenewal.NewContract,
		},
		RenewalSet: TransactionSet{
			Basis:        hostTransactionSetResp.Basis,
			Transactions: hostTransactionSetResp.TransactionSet,
		},
		Cost:  renterCost,
		Usage: usage,
	}, nil
}

// RPCSettings returns the current settings of the host.
func RPCSettings(ctx context.Context, t TransportClient) (_ rhp4.HostSettings, err error) {
	defer recoverPanic(&err)

	var resp rhp4.RPCSettingsResponse
	if err := callSingleRoundtripRPC(ctx, t, rhp4.RPCSettingsID, nil, &resp); err != nil {
		return rhp4.HostSettings{}, err
	} else if err := resp.Settings.Prices.Validate(t.PeerKey()); err != nil {
		return rhp4.HostSettings{}, clientErr("invalid prices", err)
	}
	return resp.Settings, nil
}

// RPCReadSector reads a sector from the host.
func RPCReadSector(ctx context.Context, t TransportClient, prices rhp4.HostPrices, token rhp4.AccountToken, w io.Writer, root types.Hash256, offset, length uint64) (_ RPCReadSectorResult, err error) {
	defer recoverPanic(&err)

	req := &rhp4.RPCReadSectorRequest{
		Prices: prices,
		Token:  token,
		Root:   root,
		Offset: offset,
		Length: length,
	}
	if err := req.Validate(t.PeerKey()); err != nil {
		return RPCReadSectorResult{}, clientErr("invalid request", err)
	}

	s, err := openStream(ctx, t, defaultStreamTimeout)
	if err != nil {
		return RPCReadSectorResult{}, fmt.Errorf("failed to dial stream: %w", err)
	}
	defer s.Close()

	if err := rhp4.WriteRequest(s, rhp4.RPCReadSectorID, req); err != nil {
		return RPCReadSectorResult{}, fmt.Errorf("failed to write request: %w", err)
	}

	var resp rhp4.RPCReadSectorResponse
	if err := rhp4.ReadResponse(s, &resp); err != nil {
		return RPCReadSectorResult{}, fmt.Errorf("failed to read response: %w", err)
	} else if resp.DataLength != length {
		return RPCReadSectorResult{}, clientErrf("expected %d bytes, got %d", length, resp.DataLength)
	}

	start := req.Offset / rhp4.LeafSize
	end := (req.Offset + req.Length + rhp4.LeafSize - 1) / rhp4.LeafSize
	rpv := rhp4.NewRangeProofVerifier(start, end)
	if n, err := rpv.ReadFrom(io.TeeReader(io.LimitReader(s, int64(resp.DataLength)), w)); err != nil {
		return RPCReadSectorResult{}, fmt.Errorf("failed to read data: %w", err)
	} else if n != int64(resp.DataLength) {
		return RPCReadSectorResult{}, clientErr("short read", io.ErrUnexpectedEOF)
	} else if !rpv.Verify(resp.Proof, root) {
		return RPCReadSectorResult{}, clientErr("failed to verify proof", ErrInvalidProof)
	}
	return RPCReadSectorResult{
		Usage: prices.RPCReadSectorCost(length),
	}, nil
}

// RPCWriteSector writes a sector to the host.
func RPCWriteSector(ctx context.Context, t TransportClient, prices rhp4.HostPrices, token rhp4.AccountToken, data io.Reader, length uint64) (_ RPCWriteSectorResult, err error) {
	defer recoverPanic(&err)

	if length == 0 {
		return RPCWriteSectorResult{}, clientErrf("cannot write zero-length sector")
	} else if length > rhp4.SectorSize {
		return RPCWriteSectorResult{}, clientErrf("sector length %d exceeds maximum %d", length, rhp4.SectorSize)
	}
	req := rhp4.RPCWriteSectorRequest{
		Prices:     prices,
		Token:      token,
		DataLength: length,
	}

	if err := req.Validate(t.PeerKey()); err != nil {
		return RPCWriteSectorResult{}, clientErr("invalid request", err)
	}

	s, err := openStream(ctx, t, defaultStreamTimeout)
	if err != nil {
		return RPCWriteSectorResult{}, fmt.Errorf("failed to dial stream: %w", err)
	}
	defer s.Close()

	bw := bufio.NewWriterSize(s, t.FrameSize())

	if err := rhp4.WriteRequest(bw, rhp4.RPCWriteSectorID, &req); err != nil {
		return RPCWriteSectorResult{}, fmt.Errorf("failed to write request: %w", err)
	}

	sr := io.LimitReader(data, int64(req.DataLength))
	tr := io.TeeReader(sr, bw)
	if req.DataLength < rhp4.SectorSize {
		// if the data is less than a full sector, the reader needs to be padded
		// with zeros to calculate the sector root
		tr = io.MultiReader(tr, io.LimitReader(zeros, int64(rhp4.SectorSize-req.DataLength)))
	}

	root, err := rhp4.ReadSectorRoot(tr)
	if err != nil {
		return RPCWriteSectorResult{}, fmt.Errorf("failed to calculate root: %w", err)
	} else if err := bw.Flush(); err != nil {
		return RPCWriteSectorResult{}, fmt.Errorf("failed to flush: %w", err)
	}

	var resp rhp4.RPCWriteSectorResponse
	if err := rhp4.ReadResponse(s, &resp); err != nil {
		return RPCWriteSectorResult{}, fmt.Errorf("failed to read response: %w", err)
	} else if resp.Root != root {
		return RPCWriteSectorResult{}, clientErr("root mismatch", ErrInvalidRoot)
	}

	return RPCWriteSectorResult{
		Root:  resp.Root,
		Usage: prices.RPCWriteSectorCost(uint64(length)),
	}, nil
}

// RPCVerifySector verifies that the host is properly storing a sector
func RPCVerifySector(ctx context.Context, t TransportClient, prices rhp4.HostPrices, token rhp4.AccountToken, root types.Hash256) (_ RPCVerifySectorResult, err error) {
	defer recoverPanic(&err)

	req := rhp4.RPCVerifySectorRequest{
		Prices:    prices,
		Token:     token,
		Root:      root,
		LeafIndex: frand.Uint64n(rhp4.LeavesPerSector),
	}

	var resp rhp4.RPCVerifySectorResponse
	if err := callSingleRoundtripRPC(ctx, t, rhp4.RPCVerifySectorID, &req, &resp); err != nil {
		return RPCVerifySectorResult{}, err
	} else if !rhp4.VerifyLeafProof(resp.Proof, resp.Leaf, req.LeafIndex, root) {
		return RPCVerifySectorResult{}, clientErr("failed to verify leaf proof", ErrInvalidProof)
	}

	return RPCVerifySectorResult{
		Usage: prices.RPCVerifySectorCost(),
	}, nil
}

// RPCFreeSectors removes sectors from a contract.
func RPCFreeSectors(ctx context.Context, t TransportClient, signer ContractSigner, cs consensus.State, prices rhp4.HostPrices, contract ContractRevision, indices []uint64) (_ RPCFreeSectorsResult, err error) {
	defer recoverPanic(&err)

	// sort indices descending and remove duplicates to avoid swapping a
	// root with one that should be kept or is pending deletion.
	//
	// note: we should probably add this normalization to the server as well,
	// but that would break backwards compatibility with existing hosts.
	indices = slices.Clone(indices) // copy to avoid mutating caller's slice
	slices.SortFunc(indices, func(a, b uint64) int {
		return cmp.Compare(b, a) // descending
	})
	indices = slices.Compact(indices)

	req := rhp4.RPCFreeSectorsRequest{
		ContractID: contract.ID,
		Prices:     prices,
		Indices:    indices,
	}
	req.ChallengeSignature = signer.SignHash(req.ChallengeSigHash(contract.Revision.RevisionNumber + 1))

	s, err := openStream(ctx, t, defaultStreamTimeout)
	if err != nil {
		return RPCFreeSectorsResult{}, fmt.Errorf("failed to dial stream: %w", err)
	}
	defer s.Close()

	if err := rhp4.WriteRequest(s, rhp4.RPCFreeSectorsID, &req); err != nil {
		return RPCFreeSectorsResult{}, fmt.Errorf("failed to write request: %w", err)
	}

	numSectors := contract.Revision.Filesize / rhp4.SectorSize
	var resp rhp4.RPCFreeSectorsResponse
	if err := rhp4.ReadResponse(s, &resp); err != nil {
		return RPCFreeSectorsResult{}, fmt.Errorf("failed to read response: %w", err)
	} else if !rhp4.VerifyFreeSectorsProof(resp.OldSubtreeHashes, resp.OldLeafHashes, indices, numSectors, contract.Revision.FileMerkleRoot, resp.NewMerkleRoot) {
		return RPCFreeSectorsResult{}, clientErr("failed to verify free sectors proof", ErrInvalidProof)
	}

	revision, usage, err := rhp4.ReviseForFreeSectors(contract.Revision, prices, resp.NewMerkleRoot, len(indices))
	if err != nil {
		return RPCFreeSectorsResult{}, clientErr("failed to revise contract", err)
	}

	sigHash := cs.ContractSigHash(revision)
	revision.RenterSignature = signer.SignHash(sigHash)

	signatureResp := rhp4.RPCFreeSectorsSecondResponse{
		RenterSignature: revision.RenterSignature,
	}
	if err := rhp4.WriteResponse(s, &signatureResp); err != nil {
		return RPCFreeSectorsResult{}, fmt.Errorf("failed to write signature response: %w", err)
	}

	var hostSignature rhp4.RPCFreeSectorsThirdResponse
	if err := rhp4.ReadResponse(s, &hostSignature); err != nil {
		return RPCFreeSectorsResult{}, fmt.Errorf("failed to read host signatures: %w", err)
	}
	revision.HostSignature = hostSignature.HostSignature
	// validate the host signature
	if !contract.Revision.HostPublicKey.VerifyHash(sigHash, hostSignature.HostSignature) {
		return RPCFreeSectorsResult{}, clientErr("failed to validate host signature", rhp4.ErrInvalidSignature)
	}
	// return the signed revision
	return RPCFreeSectorsResult{
		Revision: revision,
		Usage:    usage,
	}, nil
}

// RPCAppendSectors appends sectors a host is storing to a contract.
func RPCAppendSectors(ctx context.Context, t TransportClient, signer ContractSigner, cs consensus.State, prices rhp4.HostPrices, contract ContractRevision, roots []types.Hash256) (_ RPCAppendSectorsResult, err error) {
	defer recoverPanic(&err)

	req := rhp4.RPCAppendSectorsRequest{
		Prices:     prices,
		Sectors:    roots,
		ContractID: contract.ID,
	}
	req.ChallengeSignature = signer.SignHash(req.ChallengeSigHash(contract.Revision.RevisionNumber + 1))

	s, err := openStream(ctx, t, defaultStreamTimeout)
	if err != nil {
		return RPCAppendSectorsResult{}, fmt.Errorf("failed to dial stream: %w", err)
	}
	defer s.Close()

	if err := rhp4.WriteRequest(s, rhp4.RPCAppendSectorsID, &req); err != nil {
		return RPCAppendSectorsResult{}, fmt.Errorf("failed to write request: %w", err)
	}

	var resp rhp4.RPCAppendSectorsResponse
	if err := rhp4.ReadResponse(s, &resp); err != nil {
		return RPCAppendSectorsResult{}, fmt.Errorf("failed to read response: %w", err)
	} else if len(resp.Accepted) != len(roots) {
		return RPCAppendSectorsResult{}, clientErrf("host returned less roots")
	}
	appended := make([]types.Hash256, 0, len(roots))
	for i := range resp.Accepted {
		if resp.Accepted[i] {
			appended = append(appended, roots[i])
		}
	}
	numSectors := (contract.Revision.Filesize + rhp4.SectorSize - 1) / rhp4.SectorSize
	if !rhp4.VerifyAppendSectorsProof(numSectors, resp.SubtreeRoots, appended, contract.Revision.FileMerkleRoot, resp.NewMerkleRoot) {
		return RPCAppendSectorsResult{}, clientErr("failed to verify append sectors proof", ErrInvalidProof)
	}

	revision, usage, err := rhp4.ReviseForAppendSectors(contract.Revision, prices, resp.NewMerkleRoot, uint64(len(appended)))
	if err != nil {
		return RPCAppendSectorsResult{}, clientErr("failed to revise contract", err)
	}
	sigHash := cs.ContractSigHash(revision)
	revision.RenterSignature = signer.SignHash(sigHash)

	signatureResp := rhp4.RPCAppendSectorsSecondResponse{
		RenterSignature: revision.RenterSignature,
	}
	if err := rhp4.WriteResponse(s, &signatureResp); err != nil {
		return RPCAppendSectorsResult{}, fmt.Errorf("failed to write signature response: %w", err)
	}

	var hostSignature rhp4.RPCAppendSectorsThirdResponse
	if err := rhp4.ReadResponse(s, &hostSignature); err != nil {
		return RPCAppendSectorsResult{}, fmt.Errorf("failed to read host signatures: %w", err)
	} else if !contract.Revision.HostPublicKey.VerifyHash(sigHash, hostSignature.HostSignature) {
		return RPCAppendSectorsResult{}, clientErr("failed to validate host signature", rhp4.ErrInvalidSignature)
	}
	revision.HostSignature = hostSignature.HostSignature
	return RPCAppendSectorsResult{
		Revision: revision,
		Usage:    usage,
		Sectors:  appended,
	}, nil
}

// RPCFundAccounts funds accounts on the host.
func RPCFundAccounts(ctx context.Context, t TransportClient, cs consensus.State, signer ContractSigner, contract ContractRevision, deposits []rhp4.AccountDeposit) (_ RPCFundAccountResult, err error) {
	defer recoverPanic(&err)

	var total types.Currency
	for _, deposit := range deposits {
		total = total.Add(deposit.Amount)
	}
	revision, usage, err := rhp4.ReviseForFundAccounts(contract.Revision, total)
	if err != nil {
		return RPCFundAccountResult{}, clientErr("failed to revise contract", err)
	}
	sigHash := cs.ContractSigHash(revision)
	revision.RenterSignature = signer.SignHash(sigHash)

	req := rhp4.RPCFundAccountsRequest{
		ContractID:      contract.ID,
		Deposits:        deposits,
		RenterSignature: revision.RenterSignature,
	}

	if err := req.Validate(); err != nil {
		return RPCFundAccountResult{}, clientErr("invalid request", err)
	}

	var resp rhp4.RPCFundAccountsResponse
	if err := callSingleRoundtripRPC(ctx, t, rhp4.RPCFundAccountsID, &req, &resp); err != nil {
		return RPCFundAccountResult{}, err
	}

	// validate the response
	if len(resp.Balances) != len(deposits) {
		return RPCFundAccountResult{}, clientErrf("expected %v balances, got %v", len(deposits), len(resp.Balances))
	} else if !contract.Revision.HostPublicKey.VerifyHash(sigHash, resp.HostSignature) {
		return RPCFundAccountResult{}, clientErr("failed to validate host signature", rhp4.ErrInvalidSignature)
	}
	revision.HostSignature = resp.HostSignature

	balances := make([]AccountBalance, 0, len(deposits))
	for i := range deposits {
		balances = append(balances, AccountBalance{
			Account: deposits[i].Account,
			Balance: resp.Balances[i],
		})
	}

	return RPCFundAccountResult{
		Revision: revision,
		Balances: balances,
		Usage:    usage,
	}, nil
}

// RPCReplenishAccounts replenishes accounts on the host.
func RPCReplenishAccounts(ctx context.Context, t TransportClient, p RPCReplenishAccountsParams, cs consensus.State, signer ContractSigner) (_ RPCReplenishAccountsResult, err error) {
	defer recoverPanic(&err)

	req := rhp4.RPCReplenishAccountsRequest{
		Accounts:   p.Accounts,
		Target:     p.Target,
		ContractID: p.Contract.ID,
	}
	challengeSigHash := req.ChallengeSigHash(p.Contract.Revision.RevisionNumber)
	req.ChallengeSignature = signer.SignHash(challengeSigHash)

	if err := req.Validate(); err != nil {
		return RPCReplenishAccountsResult{}, clientErr("invalid request", err)
	}

	s, err := openStream(ctx, t, defaultStreamTimeout)
	if err != nil {
		return RPCReplenishAccountsResult{}, fmt.Errorf("failed to dial stream: %w", err)
	}
	defer s.Close()

	if err := rhp4.WriteRequest(s, rhp4.RPCReplenishAccountsID, &req); err != nil {
		return RPCReplenishAccountsResult{}, fmt.Errorf("failed to write request: %w", err)
	}

	maxCost := p.Target.Mul64(uint64(len(p.Accounts)))

	var resp rhp4.RPCReplenishAccountsResponse
	if err := rhp4.ReadResponse(s, &resp); err != nil {
		return RPCReplenishAccountsResult{}, fmt.Errorf("failed to read response: %w", err)
	} else if len(resp.Deposits) != len(p.Accounts) {
		return RPCReplenishAccountsResult{}, clientErrf("expected %v deposits, got %v", len(p.Accounts), len(resp.Deposits))
	}

	for i, deposit := range resp.Deposits {
		if deposit.Account != p.Accounts[i] {
			return RPCReplenishAccountsResult{}, clientErrf("expected deposit %d for account %v, got %v", i, p.Accounts[i], deposit.Account)
		} else if deposit.Amount.Cmp(p.Target) > 0 {
			return RPCReplenishAccountsResult{}, clientErrf("expected deposit <= %v, got %v", p.Target, deposit.Amount)
		}
	}

	totalCost := resp.TotalCost()
	if totalCost.IsZero() {
		// return early with the current revision if no deposits are needed
		return RPCReplenishAccountsResult{
			Revision: p.Contract.Revision,
			Deposits: resp.Deposits,
		}, nil
	} else if totalCost.Cmp(maxCost) > 0 {
		return RPCReplenishAccountsResult{}, clientErrf("expected cost <= %v, got %v", maxCost, totalCost)
	}

	revision, usage, err := rhp4.ReviseForReplenish(p.Contract.Revision, totalCost)
	if err != nil {
		return RPCReplenishAccountsResult{}, clientErr("failed to revise contract", err)
	}

	sigHash := cs.ContractSigHash(revision)
	revision.RenterSignature = signer.SignHash(sigHash)

	signatureResp := rhp4.RPCReplenishAccountsSecondResponse{
		RenterSignature: revision.RenterSignature,
	}
	if err := rhp4.WriteResponse(s, &signatureResp); err != nil {
		return RPCReplenishAccountsResult{}, fmt.Errorf("failed to write signature response: %w", err)
	}

	var hostSignature rhp4.RPCReplenishAccountsThirdResponse
	if err := rhp4.ReadResponse(s, &hostSignature); err != nil {
		return RPCReplenishAccountsResult{}, fmt.Errorf("failed to read host signatures: %w", err)
	} else if !p.Contract.Revision.HostPublicKey.VerifyHash(sigHash, hostSignature.HostSignature) {
		return RPCReplenishAccountsResult{}, clientErr("failed to validate host signature", rhp4.ErrInvalidSignature)
	}
	revision.HostSignature = hostSignature.HostSignature
	return RPCReplenishAccountsResult{
		Revision: revision,
		Deposits: resp.Deposits,
		Usage:    usage,
	}, nil
}

// RPCReplenishPools tops up pool balances to a target on the host. Reuses
// RPCReplenishAccounts wire types — the host routes deposits to its pool
// table based on the RPC ID.
func RPCReplenishPools(ctx context.Context, t TransportClient, p RPCReplenishPoolsParams, cs consensus.State, signer ContractSigner) (_ RPCReplenishPoolsResult, err error) {
	defer recoverPanic(&err)

	req := rhp4.RPCReplenishAccountsRequest{
		Accounts:   p.Pools,
		Target:     p.Target,
		ContractID: p.Contract.ID,
	}
	challengeSigHash := req.ChallengeSigHash(p.Contract.Revision.RevisionNumber)
	req.ChallengeSignature = signer.SignHash(challengeSigHash)

	if err := req.Validate(); err != nil {
		return RPCReplenishPoolsResult{}, fmt.Errorf("invalid request: %w", err)
	}

	s, err := openStream(ctx, t, defaultStreamTimeout)
	if err != nil {
		return RPCReplenishPoolsResult{}, fmt.Errorf("failed to dial stream: %w", err)
	}
	defer s.Close()

	if err := rhp4.WriteRequest(s, rhp4.RPCReplenishPoolsID, &req); err != nil {
		return RPCReplenishPoolsResult{}, fmt.Errorf("failed to write request: %w", err)
	}

	maxCost := p.Target.Mul64(uint64(len(p.Pools)))

	var resp rhp4.RPCReplenishAccountsResponse
	if err := rhp4.ReadResponse(s, &resp); err != nil {
		return RPCReplenishPoolsResult{}, fmt.Errorf("failed to read response: %w", err)
	} else if len(resp.Deposits) != len(p.Pools) {
		return RPCReplenishPoolsResult{}, fmt.Errorf("expected %v deposits, got %v", len(p.Pools), len(resp.Deposits))
	}

	for i, deposit := range resp.Deposits {
		if deposit.Account != p.Pools[i] {
			return RPCReplenishPoolsResult{}, fmt.Errorf("expected deposit %d for pool %v, got %v", i, p.Pools[i], deposit.Account)
		} else if deposit.Amount.Cmp(p.Target) > 0 {
			return RPCReplenishPoolsResult{}, fmt.Errorf("expected deposit <= %v, got %v", p.Target, deposit.Amount)
		}
	}

	totalCost := resp.TotalCost()
	if totalCost.IsZero() {
		return RPCReplenishPoolsResult{
			Revision: p.Contract.Revision,
			Deposits: resp.Deposits,
		}, nil
	} else if totalCost.Cmp(maxCost) > 0 {
		return RPCReplenishPoolsResult{}, fmt.Errorf("expected cost <= %v, got %v", maxCost, totalCost)
	}

	revision, usage, err := rhp4.ReviseForReplenish(p.Contract.Revision, totalCost)
	if err != nil {
		return RPCReplenishPoolsResult{}, fmt.Errorf("failed to revise contract: %w", err)
	}

	sigHash := cs.ContractSigHash(revision)
	revision.RenterSignature = signer.SignHash(sigHash)

	signatureResp := rhp4.RPCReplenishAccountsSecondResponse{
		RenterSignature: revision.RenterSignature,
	}
	if err := rhp4.WriteResponse(s, &signatureResp); err != nil {
		return RPCReplenishPoolsResult{}, fmt.Errorf("failed to write signature response: %w", err)
	}

	var hostSignature rhp4.RPCReplenishAccountsThirdResponse
	if err := rhp4.ReadResponse(s, &hostSignature); err != nil {
		return RPCReplenishPoolsResult{}, fmt.Errorf("failed to read host signatures: %w", err)
	} else if !p.Contract.Revision.HostPublicKey.VerifyHash(sigHash, hostSignature.HostSignature) {
		return RPCReplenishPoolsResult{}, fmt.Errorf("failed to validate host signature: %w", rhp4.ErrInvalidSignature)
	}
	revision.HostSignature = hostSignature.HostSignature
	return RPCReplenishPoolsResult{
		Revision: revision,
		Deposits: resp.Deposits,
		Usage:    usage,
	}, nil
}

// PoolAttachInput pairs an account with the pool keypair authorizing the
// attachment.
type PoolAttachInput struct {
	Account rhp4.Account
	PoolKey types.PrivateKey
}

// PoolDetachInput identifies an attachment to sever, paired with the private
// key that signs the request. The signer may be either the account's or the
// pool's key.
type PoolDetachInput struct {
	Account rhp4.Account
	Pool    rhp4.Account
	Signer  types.PrivateKey
}

// RPCAttachPools batches one or more attachments. Each entry is signed by
// its pool's private key. validity bounds the replay window for the whole
// batch.
func RPCAttachPools(ctx context.Context, t TransportClient, inputs []PoolAttachInput, validity time.Duration) (err error) {
	defer recoverPanic(&err)

	hostKey := t.PeerKey()
	deadline := time.Now().Add(validity)
	attachments := make([]rhp4.PoolAttachment, 0, len(inputs))
	for _, in := range inputs {
		a := rhp4.PoolAttachment{
			Account:    in.Account,
			Pool:       rhp4.Account(in.PoolKey.PublicKey()),
			ValidUntil: deadline,
		}
		a.Signature = in.PoolKey.SignHash(a.SigHash(hostKey))
		attachments = append(attachments, a)
	}
	req := rhp4.RPCAttachPoolsRequest{Attachments: attachments}
	if err := req.Validate(); err != nil {
		return fmt.Errorf("invalid request: %w", err)
	}
	var resp rhp4.RPCAttachPoolsResponse
	return callSingleRoundtripRPC(ctx, t, rhp4.RPCAttachPoolsID, &req, &resp)
}

// RPCDetachPools batches one or more detachments. Each entry is signed by
// either the account's or the pool's private key.
func RPCDetachPools(ctx context.Context, t TransportClient, inputs []PoolDetachInput, validity time.Duration) (err error) {
	defer recoverPanic(&err)

	hostKey := t.PeerKey()
	deadline := time.Now().Add(validity)
	detachments := make([]rhp4.PoolDetachment, 0, len(inputs))
	for _, in := range inputs {
		d := rhp4.PoolDetachment{
			Account:    in.Account,
			Pool:       in.Pool,
			ValidUntil: deadline,
		}
		d.Signature = in.Signer.SignHash(d.SigHash(hostKey))
		detachments = append(detachments, d)
	}
	req := rhp4.RPCDetachPoolsRequest{Detachments: detachments}
	if err := req.Validate(); err != nil {
		return fmt.Errorf("invalid request: %w", err)
	}
	var resp rhp4.RPCDetachPoolsResponse
	return callSingleRoundtripRPC(ctx, t, rhp4.RPCDetachPoolsID, &req, &resp)
}

// RPCLatestRevision returns the latest revision of a contract. The returned
// revision is verified against the caller's renter key and the host's peer
// key, never the keys embedded in the response.
func RPCLatestRevision(ctx context.Context, t TransportClient, cs consensus.State, renterKey types.PublicKey, contractID types.FileContractID) (_ rhp4.RPCLatestRevisionResponse, err error) {
	defer recoverPanic(&err)

	req := rhp4.RPCLatestRevisionRequest{ContractID: contractID}
	var resp rhp4.RPCLatestRevisionResponse
	if err := callSingleRoundtripRPC(ctx, t, rhp4.RPCLatestRevisionID, &req, &resp); err != nil {
		return rhp4.RPCLatestRevisionResponse{}, err
	}
	hostKey := t.PeerKey()
	if resp.Contract.RenterPublicKey != renterKey {
		return rhp4.RPCLatestRevisionResponse{}, clientErrf("renter key mismatch")
	} else if resp.Contract.HostPublicKey != hostKey {
		return rhp4.RPCLatestRevisionResponse{}, clientErr("host key mismatch", rhp4.ErrHostKeyMismatch)
	}
	sigHash := cs.ContractSigHash(resp.Contract)
	if !renterKey.VerifyHash(sigHash, resp.Contract.RenterSignature) {
		return rhp4.RPCLatestRevisionResponse{}, clientErr("failed to validate renter signature", rhp4.ErrInvalidSignature)
	} else if !hostKey.VerifyHash(sigHash, resp.Contract.HostSignature) {
		return rhp4.RPCLatestRevisionResponse{}, clientErr("failed to validate host signature", rhp4.ErrInvalidSignature)
	}
	return resp, nil
}

// RPCSectorRoots returns the sector roots for a contract.
func RPCSectorRoots(ctx context.Context, t TransportClient, cs consensus.State, prices rhp4.HostPrices, signer ContractSigner, contract ContractRevision, offset, length uint64) (_ RPCSectorRootsResult, err error) {
	defer recoverPanic(&err)

	revision, usage, err := rhp4.ReviseForSectorRoots(contract.Revision, prices, length)
	if err != nil {
		return RPCSectorRootsResult{}, clientErr("failed to revise contract", err)
	}
	sigHash := cs.ContractSigHash(revision)
	revision.RenterSignature = signer.SignHash(sigHash)

	req := rhp4.RPCSectorRootsRequest{
		Prices:          prices,
		ContractID:      contract.ID,
		Offset:          offset,
		Length:          length,
		RenterSignature: revision.RenterSignature,
	}

	if err := req.Validate(contract.Revision.HostPublicKey, revision); err != nil {
		return RPCSectorRootsResult{}, clientErr("invalid request", err)
	}

	numSectors := (contract.Revision.Filesize + rhp4.SectorSize - 1) / rhp4.SectorSize
	var resp rhp4.RPCSectorRootsResponse
	if err := callSingleRoundtripRPC(ctx, t, rhp4.RPCSectorRootsID, &req, &resp); err != nil {
		return RPCSectorRootsResult{}, err
	} else if uint64(len(resp.Roots)) != length {
		return RPCSectorRootsResult{}, clientErrf("expected %d roots, got %d", length, len(resp.Roots))
	} else if !rhp4.VerifySectorRootsProof(resp.Proof, resp.Roots, numSectors, offset, offset+length, contract.Revision.FileMerkleRoot) {
		return RPCSectorRootsResult{}, clientErr("failed to verify sector roots proof", ErrInvalidProof)
	}

	// validate host signature
	if !contract.Revision.HostPublicKey.VerifyHash(sigHash, resp.HostSignature) {
		return RPCSectorRootsResult{}, clientErr("failed to validate host signature", rhp4.ErrInvalidSignature)
	}
	revision.HostSignature = resp.HostSignature

	return RPCSectorRootsResult{
		Revision: revision,
		Roots:    resp.Roots,
		Usage:    usage,
	}, nil
}

// RPCAccountBalance returns the balance of an account.
func RPCAccountBalance(ctx context.Context, t TransportClient, account rhp4.Account) (_ types.Currency, err error) {
	defer recoverPanic(&err)

	req := &rhp4.RPCAccountBalanceRequest{Account: account}
	var resp rhp4.RPCAccountBalanceResponse
	err = callSingleRoundtripRPC(ctx, t, rhp4.RPCAccountBalanceID, req, &resp)
	return resp.Balance, err
}

// RPCFormContract forms a contract with a host
func RPCFormContract(ctx context.Context, t TransportClient, tp TxPool, signer FormContractSigner, cs consensus.State, p rhp4.HostPrices, hostKey types.PublicKey, hostAddress types.Address, params rhp4.RPCFormContractParams) (_ RPCFormContractResult, err error) {
	defer recoverPanic(&err)

	fc, usage := rhp4.NewContract(p, params, hostKey, hostAddress)
	formationTxn := types.V2Transaction{
		MinerFee:      signer.RecommendedFee().Mul64(1000),
		FileContracts: []types.V2FileContract{fc},
	}

	renterCost, _ := rhp4.ContractCost(cs, fc, formationTxn.MinerFee)
	basis, toSign, err := signer.FundV2Transaction(&formationTxn, renterCost)
	if err != nil {
		return RPCFormContractResult{}, clientErr("failed to fund transaction", err)
	}
	defer releaseInputsOnError(signer, slices.Clone(formationTxn.SiacoinInputs), &err)

	basis, formationSet, err := tp.V2TransactionSet(basis, formationTxn)
	if err != nil {
		return RPCFormContractResult{}, clientErr("failed to get transaction set", err)
	}
	formationTxn, formationSet = formationSet[len(formationSet)-1], formationSet[:len(formationSet)-1]

	renterSiacoinElements := make([]types.SiacoinElement, 0, len(formationTxn.SiacoinInputs))
	for _, i := range formationTxn.SiacoinInputs {
		renterSiacoinElements = append(renterSiacoinElements, i.Parent.Move())
	}

	s, err := openStream(ctx, t, defaultStreamTimeout)
	if err != nil {
		return RPCFormContractResult{}, fmt.Errorf("failed to dial stream: %w", err)
	}
	defer s.Close()

	req := rhp4.RPCFormContractRequest{
		Prices:        p,
		Contract:      params,
		Basis:         basis,
		MinerFee:      formationTxn.MinerFee,
		RenterInputs:  renterSiacoinElements,
		RenterParents: formationSet,
	}
	if err := rhp4.WriteRequest(s, rhp4.RPCFormContractID, &req); err != nil {
		return RPCFormContractResult{}, fmt.Errorf("failed to write request: %w", err)
	}

	var hostInputsResp rhp4.RPCFormContractResponse
	if err := rhp4.ReadResponse(s, &hostInputsResp); err != nil {
		return RPCFormContractResult{}, fmt.Errorf("failed to read host inputs response: %w", err)
	}

	// add the host inputs to the transaction
	var hostInputSum types.Currency
	for _, si := range hostInputsResp.HostInputs {
		formationTxn.SiacoinInputs = append(formationTxn.SiacoinInputs, si)
		sum, overflow := hostInputSum.AddWithOverflow(si.Parent.SiacoinOutput.Value)
		if overflow {
			return RPCFormContractResult{}, clientErrf("host inputs overflow")
		}
		hostInputSum = sum
	}

	if n := hostInputSum.Cmp(fc.TotalCollateral); n < 0 {
		return RPCFormContractResult{}, clientErrf("expected host to fund at least %v, got %v", fc.TotalCollateral, hostInputSum)
	} else if n > 0 {
		// add change output
		formationTxn.SiacoinOutputs = append(formationTxn.SiacoinOutputs, types.SiacoinOutput{
			Address: fc.HostOutput.Address,
			Value:   hostInputSum.Sub(fc.TotalCollateral),
		})
	}

	// sign the renter inputs after the host inputs have been added
	signer.SignV2Inputs(&formationTxn, toSign)
	if err := validateHostInputs(tp, cs.Index, req.Basis, formationTxn, len(renterSiacoinElements)); err != nil {
		return RPCFormContractResult{}, clientErr("invalid host inputs", err)
	}
	formationSigHash := cs.ContractSigHash(fc)
	fc.RenterSignature = signer.SignHash(formationSigHash)

	renterPolicyResp := rhp4.RPCFormContractSecondResponse{
		RenterContractSignature: fc.RenterSignature,
	}
	for _, si := range formationTxn.SiacoinInputs[:len(renterSiacoinElements)] {
		renterPolicyResp.RenterSatisfiedPolicies = append(renterPolicyResp.RenterSatisfiedPolicies, si.SatisfiedPolicy)
	}
	// send the renter signatures
	if err := rhp4.WriteResponse(s, &renterPolicyResp); err != nil {
		return RPCFormContractResult{}, fmt.Errorf("failed to write signature response: %w", err)
	}

	// read the finalized transaction set
	var hostTransactionSetResp rhp4.RPCFormContractThirdResponse
	if err := rhp4.ReadResponse(s, &hostTransactionSetResp); err != nil {
		return RPCFormContractResult{}, fmt.Errorf("failed to read final response: %w", err)
	}

	if len(hostTransactionSetResp.TransactionSet) == 0 {
		return RPCFormContractResult{}, clientErrf("expected at least one host transaction")
	}
	hostFormationTxn := hostTransactionSetResp.TransactionSet[len(hostTransactionSetResp.TransactionSet)-1]
	if len(hostFormationTxn.FileContracts) != 1 {
		return RPCFormContractResult{}, clientErrf("expected exactly one contract")
	}

	// check for no funny business
	formationTxnID := formationTxn.ID()
	hostFormationTxnID := hostFormationTxn.ID()
	if formationTxnID != hostFormationTxnID {
		return RPCFormContractResult{}, clientErrf("transaction ID mismatch")
	}

	// validate the host signature
	fc.HostSignature = hostFormationTxn.FileContracts[0].HostSignature
	if !fc.HostPublicKey.VerifyHash(formationSigHash, fc.HostSignature) {
		return RPCFormContractResult{}, clientErrf("invalid host signature")
	}

	return RPCFormContractResult{
		Contract: ContractRevision{
			ID:       formationTxn.V2FileContractID(formationTxnID, 0),
			Revision: fc,
		},
		FormationSet: TransactionSet{
			Basis:        hostTransactionSetResp.Basis,
			Transactions: hostTransactionSetResp.TransactionSet,
		},
		Cost:  renterCost,
		Usage: usage,
	}, nil
}

// RPCRenewContract renews a contract with a host.
func RPCRenewContract(ctx context.Context, t TransportClient, tp TxPool, signer FormContractSigner, cs consensus.State, p rhp4.HostPrices, hostAddress types.Address, existing types.V2FileContract, params rhp4.RPCRenewContractParams) (_ RPCRenewContractResult, err error) {
	defer recoverPanic(&err)

	renewal, usage, err := rhp4.RenewContract(existing, p, hostAddress, params)
	if err != nil {
		return RPCRenewContractResult{}, clientErr("invalid renewal", err)
	}
	renewalTxn := types.V2Transaction{
		MinerFee: signer.RecommendedFee().Mul64(1000),
	}
	renterCost, hostCost := rhp4.RenewalCost(cs, renewal, renewalTxn.MinerFee)
	req := rhp4.RPCRenewContractRequest{
		Prices:   p,
		Renewal:  params,
		MinerFee: renewalTxn.MinerFee,
	}

	basis, toSign, err := signer.FundV2Transaction(&renewalTxn, renterCost)
	if err != nil {
		return RPCRenewContractResult{}, clientErr("failed to fund transaction", err)
	}
	defer releaseInputsOnError(signer, slices.Clone(renewalTxn.SiacoinInputs), &err)

	req.Basis, req.RenterParents, err = tp.V2TransactionSet(basis, renewalTxn)
	if err != nil {
		return RPCRenewContractResult{}, clientErr("failed to get transaction set", err)
	}
	// last transaction is the renewal with updated proofs
	renewalTxn, req.RenterParents = req.RenterParents[len(req.RenterParents)-1], req.RenterParents[:len(req.RenterParents)-1]
	for _, si := range renewalTxn.SiacoinInputs {
		req.RenterInputs = append(req.RenterInputs, si.Parent.Move())
	}

	sigHash := req.ChallengeSigHash(existing.RevisionNumber)
	req.ChallengeSignature = signer.SignHash(sigHash)

	s, err := openStream(ctx, t, defaultStreamTimeout)
	if err != nil {
		return RPCRenewContractResult{}, fmt.Errorf("failed to dial stream: %w", err)
	}
	defer s.Close()

	if err := rhp4.WriteRequest(s, rhp4.RPCRenewContractID, &req); err != nil {
		return RPCRenewContractResult{}, fmt.Errorf("failed to write request: %w", err)
	}

	var hostInputsResp rhp4.RPCRenewContractResponse
	if err := rhp4.ReadResponse(s, &hostInputsResp); err != nil {
		return RPCRenewContractResult{}, fmt.Errorf("failed to read host inputs response: %w", err)
	}

	// add the host inputs to the transaction
	var hostInputSum types.Currency
	for _, si := range hostInputsResp.HostInputs {
		renewalTxn.SiacoinInputs = append(renewalTxn.SiacoinInputs, si)
		sum, overflow := hostInputSum.AddWithOverflow(si.Parent.SiacoinOutput.Value)
		if overflow {
			return RPCRenewContractResult{}, clientErrf("host inputs overflow")
		}
		hostInputSum = sum
	}

	// verify the host added enough inputs
	if n := hostInputSum.Cmp(hostCost); n < 0 {
		return RPCRenewContractResult{}, clientErrf("expected host to fund %v, got %v", hostCost, hostInputSum)
	} else if n > 0 {
		// add change output
		renewalTxn.SiacoinOutputs = append(renewalTxn.SiacoinOutputs, types.SiacoinOutput{
			Address: renewal.NewContract.HostOutput.Address,
			Value:   hostInputSum.Sub(hostCost),
		})
	}

	// sign the renter inputs after the host inputs have been added
	renewalTxn.FileContractResolutions = []types.V2FileContractResolution{{
		// only the ID is needed when signing; the host's response will contain
		// the full StateElement
		Parent:     types.V2FileContractElement{ID: params.ContractID},
		Resolution: &renewal,
	}}
	signer.SignV2Inputs(&renewalTxn, toSign)
	if err := validateHostInputs(tp, cs.Index, req.Basis, renewalTxn, len(req.RenterInputs)); err != nil {
		return RPCRenewContractResult{}, clientErr("invalid host inputs", err)
	}
	// sign the renewal
	renewalSigHash := cs.RenewalSigHash(renewal)
	renewal.RenterSignature = signer.SignHash(renewalSigHash)
	// sign the contract
	contractSigHash := cs.ContractSigHash(renewal.NewContract)
	renewal.NewContract.RenterSignature = signer.SignHash(contractSigHash)

	// send the renter signatures
	renterPolicyResp := rhp4.RPCRenewContractSecondResponse{
		RenterRenewalSignature:  renewal.RenterSignature,
		RenterContractSignature: renewal.NewContract.RenterSignature,
	}
	for _, si := range renewalTxn.SiacoinInputs[:len(req.RenterInputs)] {
		renterPolicyResp.RenterSatisfiedPolicies = append(renterPolicyResp.RenterSatisfiedPolicies, si.SatisfiedPolicy)
	}
	if err := rhp4.WriteResponse(s, &renterPolicyResp); err != nil {
		return RPCRenewContractResult{}, fmt.Errorf("failed to write signature response: %w", err)
	}

	// read the finalized transaction set
	var hostTransactionSetResp rhp4.RPCRenewContractThirdResponse
	if err := rhp4.ReadResponse(s, &hostTransactionSetResp); err != nil {
		return RPCRenewContractResult{}, fmt.Errorf("failed to read final response: %w", err)
	}

	if len(hostTransactionSetResp.TransactionSet) == 0 {
		return RPCRenewContractResult{}, clientErrf("expected at least one host transaction")
	}
	hostRenewalTxn := hostTransactionSetResp.TransactionSet[len(hostTransactionSetResp.TransactionSet)-1]
	if len(hostRenewalTxn.FileContractResolutions) != 1 {
		return RPCRenewContractResult{}, clientErrf("expected exactly one resolution")
	}

	hostRenewal, ok := hostRenewalTxn.FileContractResolutions[0].Resolution.(*types.V2FileContractRenewal)
	if !ok {
		return RPCRenewContractResult{}, clientErrf("expected renewal resolution")
	} else if hostRenewalTxn.FileContractResolutions[0].Parent.ID != params.ContractID {
		return RPCRenewContractResult{}, clientErrf("resolution parent mismatch")
	} else if renewalTxn.ID() != hostRenewalTxn.ID() {
		return RPCRenewContractResult{}, clientErrf("transaction ID mismatch")
	}

	// validate the host signature
	if !existing.HostPublicKey.VerifyHash(renewalSigHash, hostRenewal.HostSignature) {
		return RPCRenewContractResult{}, clientErrf("invalid host renewal signature")
	} else if !existing.HostPublicKey.VerifyHash(contractSigHash, hostRenewal.NewContract.HostSignature) {
		return RPCRenewContractResult{}, clientErrf("invalid host contract signature")
	}
	return RPCRenewContractResult{
		Contract: ContractRevision{
			ID:       params.ContractID.V2RenewalID(),
			Revision: hostRenewal.NewContract,
		},
		RenewalSet: TransactionSet{
			Basis:        hostTransactionSetResp.Basis,
			Transactions: hostTransactionSetResp.TransactionSet,
		},
		Cost:  renterCost,
		Usage: usage,
	}, nil
}

// RPCRefreshContractFullRollover refreshes a contract with a host.
//
// Deprecated: use RPCRefreshContractPartialRollover instead.
func RPCRefreshContractFullRollover(ctx context.Context, t TransportClient, tp TxPool, signer FormContractSigner, cs consensus.State, p rhp4.HostPrices, hostAddress types.Address, existing types.V2FileContract, params rhp4.RPCRefreshContractParams) (RPCRefreshContractResult, error) {
	return rpcRefreshContract(ctx, t, tp, signer, cs, p, hostAddress, existing, params, false)
}

// RPCRefreshContractPartialRollover refreshes a contract with a host.
//
// Only supported on hosts using protocol 5.0.0 or later.
func RPCRefreshContractPartialRollover(ctx context.Context, t TransportClient, tp TxPool, signer FormContractSigner, cs consensus.State, p rhp4.HostPrices, hostAddress types.Address, existing types.V2FileContract, params rhp4.RPCRefreshContractParams) (RPCRefreshContractResult, error) {
	return rpcRefreshContract(ctx, t, tp, signer, cs, p, hostAddress, existing, params, true)
}
