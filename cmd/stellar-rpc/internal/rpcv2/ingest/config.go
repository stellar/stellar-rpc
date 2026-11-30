package ingest

import (
	"errors"
	"fmt"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores"
)

// Config selects which data types the ingest drivers write. At least one of
// Ledgers/Txhash/Events must be enabled.
//
// The view-based event path derives payloads from the LedgerCloseMetaView and
// needs no network passphrase, so Config carries no passphrase.
type Config struct {
	Ledgers bool
	Txhash  bool
	Events  bool

	// TxhashSecret is the resolved per-index secret that blinds the txhash .bin
	// keys — the caller derives it (txhash.ColdIndexSecret) so ingest keys match
	// the index build. Required when Txhash is set — no unkeyed fallback.
	TxhashSecret []byte

	// TxhashPayloadBase is the first ledger of the chunk's tx-hash index
	// window, which the .bin's payloads count from. Required when Txhash is
	// set.
	TxhashPayloadBase uint32

	// EventsSecret is the resolved per-chunk secret that keys the events cold
	// index's routing — the caller derives it (event.ColdIndexSecret) so the
	// build is deterministic. Required when Events is set — no unkeyed fallback.
	EventsSecret []byte
}

// validate rejects a Config with no enabled data types, a txhash/events
// config missing its cold-index secret, a txhash config missing its payload
// base, or an enabled data type whose path dirs leaves empty.
func (c Config) validate(dirs ColdDirs) error {
	if !c.Ledgers && !c.Txhash && !c.Events {
		return errors.New("ingest: Config enables no data types (set at least one of Ledgers/Txhash/Events)")
	}
	if c.Txhash && len(c.TxhashSecret) != stores.SecretLen {
		return fmt.Errorf("ingest: Txhash enabled but TxhashSecret is %d bytes, want %d (per-index secret required)",
			len(c.TxhashSecret), stores.SecretLen)
	}
	if c.Txhash && c.TxhashPayloadBase == 0 {
		return errors.New("ingest: Txhash enabled but TxhashPayloadBase is unset (the window's first ledger is required)")
	}
	if c.Events && len(c.EventsSecret) != stores.SecretLen {
		return fmt.Errorf("ingest: Events enabled but EventsSecret is %d bytes, want %d (per-index secret required)",
			len(c.EventsSecret), stores.SecretLen)
	}
	// An all-zero secret is the right length but disables blinding: an attacker
	// can reproduce every blinded key and route them into one block. Reject it
	// so a caller that forgot to derive a secret fails loudly, not silently.
	if c.Txhash && isZeroSecret(c.TxhashSecret) {
		return errors.New("ingest: TxhashSecret is all zero (blinding disabled — derive a per-index secret)")
	}
	if c.Events && isZeroSecret(c.EventsSecret) {
		return errors.New("ingest: EventsSecret is all zero (blinding disabled — derive a per-index secret)")
	}
	return dirs.check(c)
}

// check refuses a data type cfg enables whose path dirs leaves empty.
func (dirs ColdDirs) check(cfg Config) error {
	switch {
	case cfg.Ledgers && dirs.LedgerPack == "":
		return errors.New("ingest: ledgers enabled but its ColdDirs path is empty")
	case cfg.Txhash && (dirs.TxhashBin == "" || dirs.TxhashRuns == ""):
		return errors.New("ingest: txhash enabled but its ColdDirs path is empty")
	case cfg.Events && (dirs.Events.Data == "" || dirs.Events.Index == "" || dirs.Events.Scratch == ""):
		return errors.New("ingest: events enabled but its ColdDirs path is empty")
	}
	return nil
}

// isZeroSecret reports whether b is all zero.
func isZeroSecret(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}
