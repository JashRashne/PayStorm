// Package screening decides ALLOW, REVIEW, or BLOCK for one transaction.
//
// Rules must be deterministic: a crash can cause the same transaction to be
// screened again, and it must get the same answer. So no clocks, no random
// numbers, and never edit a released version. Add a new version instead.
package screening

import (
	"fmt"
	"strings"

	"github.com/JashRashne/PayStorm/internal/payment"
)

type limits struct{ review, block int64 }

// Version 1 limits, in the smallest unit of each currency.
var v1Limits = map[string]limits{
	"INR": {review: 5_000_000, block: 50_000_000}, // 50,000 and 5,00,000 rupees
	"USD": {review: 100_000, block: 1_000_000},    // 1,000 and 10,000 dollars
	"EUR": {review: 100_000, block: 1_000_000},
	"GBP": {review: 100_000, block: 1_000_000},
}

// Supported reports whether a rule version exists.
func Supported(version int) bool { return version == 1 }

// Screen applies the rule version named in the transaction. The strictest rule
// wins, and every rule that matched is listed as a reason.
func Screen(t payment.Transaction) (payment.Outcome, []string, error) {
	if !Supported(t.RuleVersion) {
		return "", nil, fmt.Errorf("unsupported rule version %d", t.RuleVersion)
	}
	limit, ok := v1Limits[t.Currency]
	if !ok {
		return "", nil, fmt.Errorf("no limits for currency %q", t.Currency)
	}

	outcome := payment.Allow
	reasons := []string{}
	if t.AmountMinor >= limit.block {
		outcome = payment.Block
		reasons = append(reasons, "amount_over_block_limit")
	} else if t.AmountMinor >= limit.review {
		outcome = payment.Review
		reasons = append(reasons, "amount_over_review_limit")
	}
	// Synthetic data marks known-bad merchants with this prefix.
	if strings.HasPrefix(t.MerchantID, "mer_blocked") {
		outcome = payment.Block
		reasons = append(reasons, "merchant_blocked")
	}
	return outcome, reasons, nil
}
