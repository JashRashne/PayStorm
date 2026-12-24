// Package payment defines the two messages PayStorm moves around: the
// transaction a client sends and the decision made about it.
package payment

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

// MaxRequestBytes caps one request body. The target size is about 256 bytes.
const MaxRequestBytes = 1024

const (
	maxAmountMinor = 1_000_000_000_000
	maxRuleVersion = 1000
)

// Transaction is one synthetic payment. AmountMinor is a whole number of the
// smallest unit (paise, cents), because floats cannot hold money exactly.
type Transaction struct {
	RunID         string    `json:"run_id"`
	TransactionID string    `json:"transaction_id"`
	AccountID     string    `json:"account_id"`
	MerchantID    string    `json:"merchant_id"`
	Currency      string    `json:"currency"`
	AmountMinor   int64     `json:"amount_minor"`
	EventTime     time.Time `json:"event_time"`
	RuleVersion   int       `json:"rule_version"`
}

// Accepted is the message in the transactions topic. AcceptedAt is set by the
// API, so it changes between retries and is not part of the payload hash.
type Accepted struct {
	Transaction
	AcceptedAt time.Time `json:"accepted_at"`
}

// Decision is the message in the decisions topic. It repeats the transaction
// so the writer can save a full row without looking anything up.
type Decision struct {
	Accepted
	PayloadHash string    `json:"payload_hash"`
	Outcome     Outcome   `json:"decision"`
	Reasons     []string  `json:"reasons"`
	DecidedAt   time.Time `json:"decided_at"`
}

type Outcome string

const (
	Allow  Outcome = "ALLOW"
	Review Outcome = "REVIEW"
	Block  Outcome = "BLOCK"
)

// ParseRequest reads one transaction from a request body and validates it.
// Unknown fields are rejected so that a typo is an error, not lost data.
func ParseRequest(body []byte) (Transaction, error) {
	var t Transaction
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&t); err != nil {
		return Transaction{}, fmt.Errorf("invalid JSON: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return Transaction{}, errors.New("body must hold exactly one JSON object")
	}
	t.normalize()
	return t, t.Validate()
}

// normalize gives equal transactions one spelling. PostgreSQL keeps
// microseconds, so anything finer would not survive a save.
func (t *Transaction) normalize() {
	t.TransactionID = strings.ToLower(t.TransactionID)
	t.EventTime = t.EventTime.UTC().Truncate(time.Microsecond)
}

// Validate checks the format of every field. The screening rules, not this
// function, decide whether a payment looks risky.
func (t Transaction) Validate() error {
	switch {
	case !validName(t.RunID):
		return errors.New("run_id must be 1 to 32 letters, digits, '-' or '_'")
	case !validUUID(t.TransactionID):
		return errors.New("transaction_id must be a UUID")
	case !validName(t.AccountID):
		return errors.New("account_id must be 1 to 32 letters, digits, '-' or '_'")
	case !validName(t.MerchantID):
		return errors.New("merchant_id must be 1 to 32 letters, digits, '-' or '_'")
	case !validCurrency(t.Currency):
		return errors.New("currency must be one of INR, USD, EUR, GBP")
	case t.AmountMinor <= 0 || t.AmountMinor > maxAmountMinor:
		return fmt.Errorf("amount_minor must be between 1 and %d", int64(maxAmountMinor))
	case t.EventTime.Year() < 2000 || t.EventTime.Year() > 2100:
		return errors.New("event_time must be an RFC 3339 time between 2000 and 2100")
	case t.RuleVersion <= 0 || t.RuleVersion > maxRuleVersion:
		return fmt.Errorf("rule_version must be between 1 and %d", maxRuleVersion)
	}
	return nil
}

// Hash fingerprints the content the client sent. The same ID with a different
// hash means the ID was reused for a different payment.
func (t Transaction) Hash() string {
	// No validated field can contain '|', so the joined text is unambiguous.
	sum := sha256.Sum256(fmt.Appendf(nil, "%s|%s|%s|%s|%s|%d|%d|%d",
		t.RunID, t.TransactionID, t.AccountID, t.MerchantID, t.Currency,
		t.AmountMinor, t.EventTime.UnixMicro(), t.RuleVersion))
	return hex.EncodeToString(sum[:])
}

// DecodeAccepted reads a message from the transactions topic.
func DecodeAccepted(b []byte) (Accepted, error) {
	var a Accepted
	if err := json.Unmarshal(b, &a); err != nil {
		return a, err
	}
	return a, a.Validate()
}

// DecodeDecision reads a message from the decisions topic and checks that the
// content still matches its hash.
func DecodeDecision(b []byte) (Decision, error) {
	var d Decision
	if err := json.Unmarshal(b, &d); err != nil {
		return d, err
	}
	if err := d.Validate(); err != nil {
		return d, err
	}
	if d.Outcome != Allow && d.Outcome != Review && d.Outcome != Block {
		return d, fmt.Errorf("unknown decision %q", d.Outcome)
	}
	if d.PayloadHash != d.Hash() {
		return d, errors.New("payload_hash does not match the content")
	}
	return d, nil
}

// ValidRunID reports whether a run_id is well formed.
func ValidRunID(runID string) bool { return validName(runID) }

// ValidIDs reports whether both parts of a payment's identity are well formed.
func ValidIDs(runID, transactionID string) bool {
	return validName(runID) && validUUID(transactionID)
}

// IDsIn finds the identity in a message that may be broken in other ways.
func IDsIn(message []byte) (runID, transactionID string, ok bool) {
	var ids struct {
		RunID         string `json:"run_id"`
		TransactionID string `json:"transaction_id"`
	}
	if json.Unmarshal(message, &ids) != nil || !ValidIDs(ids.RunID, ids.TransactionID) {
		return "", "", false
	}
	return ids.RunID, ids.TransactionID, true
}

func validCurrency(c string) bool {
	return c == "INR" || c == "USD" || c == "EUR" || c == "GBP"
}

func validName(s string) bool {
	if len(s) == 0 || len(s) > 32 {
		return false
	}
	for _, c := range []byte(s) {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

func validUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range []byte(s) {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
		} else if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}
