package screening

import (
	"slices"
	"testing"

	"github.com/JashRashne/PayStorm/internal/payment"
)

func TestScreen(t *testing.T) {
	for _, tc := range []struct {
		name, merchant, currency string
		amount                   int64
		want                     payment.Outcome
		reasons                  []string
	}{
		{"small", "mer_1", "INR", 100, payment.Allow, nil},
		{"just under review", "mer_1", "INR", 4_999_999, payment.Allow, nil},
		{"at review", "mer_1", "INR", 5_000_000, payment.Review, []string{"amount_over_review_limit"}},
		{"at block", "mer_1", "INR", 50_000_000, payment.Block, []string{"amount_over_block_limit"}},
		{"limits differ by currency", "mer_1", "USD", 5_000_000, payment.Block, []string{"amount_over_block_limit"}},
		{"bad merchant beats review", "mer_blocked_7", "INR", 5_000_000, payment.Block, []string{"amount_over_review_limit", "merchant_blocked"}},
	} {
		got, reasons, err := Screen(payment.Transaction{MerchantID: tc.merchant, Currency: tc.currency, AmountMinor: tc.amount, RuleVersion: 1})
		if err != nil || got != tc.want || !slices.Equal(reasons, tc.reasons) {
			t.Errorf("%s: got %s %v %v, want %s %v", tc.name, got, reasons, err, tc.want, tc.reasons)
		}
	}
	if _, _, err := Screen(payment.Transaction{Currency: "INR", AmountMinor: 1, RuleVersion: 99}); err == nil {
		t.Error("unknown rule version was accepted")
	}
}
