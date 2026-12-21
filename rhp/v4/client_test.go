package rhp

import (
	"errors"
	"strings"
	"testing"

	rhp4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
)

func TestClientErrWrapping(t *testing.T) {
	sentinel := errors.New("sentinel")

	// clientErr joins an outer ClientError with the inner error.
	err := clientErr("desc", sentinel)
	if code := rhp4.ErrorCode(err); code != rhp4.ErrorCodeClientError {
		t.Fatalf("expected ClientError, got %d", code)
	} else if !errors.Is(err, sentinel) {
		t.Fatal("expected inner sentinel to be in the chain")
	}

	// clientErrf produces a standalone ClientError without an inner.
	err = clientErrf("desc %d", 1)
	if code := rhp4.ErrorCode(err); code != rhp4.ErrorCodeClientError {
		t.Fatalf("expected ClientError, got %d", code)
	}
}

func TestValidateHostInputsThresholdKeys(t *testing.T) {
	key := types.GeneratePrivateKey().PublicKey()
	// the renter's key follows an opaque branch
	renterPolicy := types.PolicyThreshold(1, []types.SpendPolicy{
		types.PolicyOpaque(types.AnyoneCanSpend()),
		types.PolicyPublicKey(key),
	})
	hostPolicy := types.PolicyPublicKey(key)
	txn := types.V2Transaction{SiacoinInputs: []types.V2SiacoinInput{
		{SatisfiedPolicy: types.SatisfiedPolicy{Policy: renterPolicy}},
		{
			Parent:          types.SiacoinElement{SiacoinOutput: types.SiacoinOutput{Address: hostPolicy.Address()}},
			SatisfiedPolicy: types.SatisfiedPolicy{Policy: hostPolicy},
		},
	}}
	// the key check runs before any proofs are validated, so no pool is needed
	err := validateHostInputs(nil, types.ChainIndex{}, types.ChainIndex{}, txn, 1)
	if err == nil || !strings.Contains(err.Error(), "unexpected policy") {
		t.Fatalf("expected unexpected policy error, got %v", err)
	}
}
