package store

import (
	"context"
	"encoding/hex"
	"errors"

	"github.com/stellar/go-stellar-sdk/ingest"
	"github.com/stellar/go-stellar-sdk/xdr"
)

var ErrNoTransaction = errors.New("no transaction with this hash exists")

type Transaction struct {
	TransactionHash  string
	Result           []byte // XDR encoded xdr.TransactionResult
	Meta             []byte // XDR encoded xdr.TransactionMeta
	Envelope         []byte // XDR encoded xdr.TransactionEnvelope
	Events           []xdr.DiagnosticEventView
	FeeBump          bool
	ApplicationOrder int32
	Successful       bool
	Ledger           LedgerInfo

	// InnerTransactionHash is the hex inner hash of a fee-bump, or "" when the
	// result has no inner result pair.
	InnerTransactionHash string

	TransactionEvents []xdr.TransactionEventView
	ContractEvents    [][]xdr.ContractEventView
}

// TransactionReader provides all the public ways to read transactions from the backend.
type TransactionReader interface {
	GetTransaction(ctx context.Context, hash xdr.Hash) (Transaction, error)
}

// ParseTransactionView reshapes an SDK transaction view into a Transaction; the
// byte fields alias the view's buffer.
func ParseTransactionView(txView ingest.LedgerTransactionView) Transaction {
	tx := Transaction{
		TransactionHash:  hex.EncodeToString(txView.Hash[:]),
		Result:           txView.Result,
		Meta:             txView.Meta,
		Envelope:         txView.Envelope,
		Events:           txView.DiagnosticEvents,
		FeeBump:          txView.FeeBump,
		ApplicationOrder: txView.ApplicationOrder,
		Successful:       txView.Successful,
		Ledger: LedgerInfo{
			Sequence:  txView.LedgerSequence,
			CloseTime: txView.LedgerCloseTime,
		},
		TransactionEvents: txView.TransactionEvents,
		ContractEvents:    txView.ContractEvents,
	}
	if txView.InnerHash != ([32]byte{}) {
		tx.InnerTransactionHash = hex.EncodeToString(txView.InnerHash[:])
	}
	return tx
}
