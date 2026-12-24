package checker

import (
	"strings"
	"testing"
)

// healthy is a run of three payments. The third was stored, but its reply was
// lost. The first was screened twice after a crash.
func healthy() Input {
	in := Input{
		Started:      map[string]string{"a": "h1", "b": "h2", "c": "h3"},
		Confirmed:    map[string]string{"a": "h1", "b": "h2"},
		Transactions: NewFacts(), Decisions: NewFacts(), Saved: NewFacts(),
	}
	for id, hash := range in.Started {
		for _, f := range []*Facts{in.Transactions, in.Decisions, in.Saved} {
			f.Add(id, Fact{hash, "ALLOW"})
		}
	}
	in.Decisions.Add("a", Fact{"h1", "ALLOW"})
	return in
}

func TestHealthyRunPasses(t *testing.T) {
	if p := Check(healthy()); len(p) > 0 {
		t.Fatalf("problems in a healthy run: %v", p)
	}
}

func TestEveryKindOfDamageIsFound(t *testing.T) {
	for want, damage := range map[string]func(*Input){
		"confirmed but not in Kafka":                      func(in *Input) { delete(in.Transactions.ByID, "a") },
		"confirmed but not saved":                         func(in *Input) { delete(in.Saved.ByID, "a") },
		"confirmed with different content than Kafka has": func(in *Input) { in.Confirmed["a"] = "other" },
		"in Kafka but never sent":                         func(in *Input) { delete(in.Started, "c") },
		"accepted but never decided":                      func(in *Input) { delete(in.Decisions.ByID, "c") },
		"decided but never accepted":                      func(in *Input) { in.Decisions.Add("z", Fact{"h", "ALLOW"}) },
		// Not confirmed, so only the step-by-step comparison can see it.
		"decided but not saved":                func(in *Input) { delete(in.Saved.ByID, "c") },
		"saved but never decided":              func(in *Input) { in.Saved.Add("z", Fact{"h", "ALLOW"}) },
		"content changed before the decision":  func(in *Input) { in.Decisions.ByID["b"] = Fact{"x", "ALLOW"} },
		"content changed before saving":        func(in *Input) { in.Saved.ByID["b"] = Fact{"x", "ALLOW"} },
		"wrong decision":                       func(in *Input) { in.Decisions.ByID["b"] = Fact{"h2", "BLOCK"} },
		"saved with a wrong decision":          func(in *Input) { in.Saved.ByID["b"] = Fact{"h2", "BLOCK"} },
		"ID reused with different content":     func(in *Input) { in.Transactions.Add("a", Fact{"x", "ALLOW"}) },
		"decided twice with different answers": func(in *Input) { in.Decisions.Add("a", Fact{"h1", "BLOCK"}) },
		"saved more than once":                 func(in *Input) { in.Saved.Add("a", Fact{"h1", "ALLOW"}) },
		"conflicts recorded":                   func(in *Input) { in.Conflicts = 1 },
		"messages in quarantine":               func(in *Input) { in.Quarantined = 1 },
	} {
		in := healthy()
		damage(&in)
		found := false
		for _, p := range Check(in) {
			found = found || strings.HasPrefix(p.String(), want+": 1")
		}
		if !found {
			t.Errorf("did not report %q, only %v", want, Check(in))
		}
	}
}

// Swapping one payment for another keeps every total the same.
func TestMatchingTotalsAreNotEnough(t *testing.T) {
	in := healthy()
	delete(in.Saved.ByID, "a")
	in.Saved.ByID["z"] = Fact{"h1", "ALLOW"}
	if len(in.Saved.ByID) != len(in.Transactions.ByID) {
		t.Fatal("the test should keep the totals equal")
	}
	if len(Check(in)) == 0 {
		t.Error("a swapped payment went unnoticed")
	}
}

func TestVerdict(t *testing.T) {
	nothing := func() Input {
		return Input{Started: map[string]string{"a": "h1"}, Transactions: NewFacts(), Decisions: NewFacts(), Saved: NewFacts()}
	}
	damaged := healthy()
	delete(damaged.Saved.ByID, "a")
	// No reply arrived, but a payment was accepted and then lost.
	unconfirmedLoss := nothing()
	unconfirmedLoss.Transactions.Add("a", Fact{"h1", "ALLOW"})

	for name, c := range map[string]struct {
		in   Input
		want Verdict
	}{
		"healthy":                       {healthy(), Pass},
		"damaged":                       {damaged, Fail},
		"nothing confirmed":             {nothing(), Inconclusive},
		"nothing confirmed, but damage": {unconfirmedLoss, Fail},
	} {
		if got, problems := Judge(c.in); got != c.want {
			t.Errorf("%s: got %s %v, want %s", name, got, problems, c.want)
		}
	}
}
