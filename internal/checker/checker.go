// Package checker decides whether a run lost, repeated, or changed any payment.
//
// It compares every ID, not totals. Two totals can match while one payment is
// missing and another was saved twice.
package checker

import (
	"fmt"
	"slices"
	"strings"
)

// Fact is what one place says about one payment.
type Fact struct {
	Hash     string // fingerprint of the payment's content
	Decision string // outcome and reasons; empty where there is none
}

// Facts collects one place's view of a run, by transaction ID.
type Facts struct {
	ByID     map[string]Fact
	Messages int      // includes repeats
	Changed  []string // IDs seen again with a different content or decision
}

func NewFacts() *Facts { return &Facts{ByID: map[string]Fact{}} }

func (f *Facts) Add(id string, fact Fact) {
	f.Messages++
	if old, ok := f.ByID[id]; !ok {
		f.ByID[id] = fact
	} else if old != fact {
		f.Changed = append(f.Changed, id)
	}
}

// Input is everything the checker compares.
type Input struct {
	Started      map[string]string // ID to hash, from the sender
	Confirmed    map[string]string // the ones that got a 202
	Transactions *Facts            // Kafka, with the decision that the rules give now
	Decisions    *Facts            // Kafka
	Saved        *Facts            // PostgreSQL, with the hash worked out from the row
	Quarantined  int
	Conflicts    int
}

type Problem struct {
	What     string
	Count    int
	Examples []string
}

func (p Problem) String() string {
	s := fmt.Sprintf("%s: %d", p.What, p.Count)
	if len(p.Examples) > 0 {
		s += " (such as " + strings.Join(p.Examples, ", ") + ")"
	}
	return s
}

// Verdict is the checker's answer. Only Pass is good news.
type Verdict string

const (
	Pass         Verdict = "PASS"
	Fail         Verdict = "FAIL"
	Inconclusive Verdict = "INCONCLUSIVE"
)

// Judge turns the comparison into a verdict. A run where nothing was confirmed
// has nothing to compare, so finding no problem there proves nothing. Damage
// that was found still counts as a failure.
func Judge(in Input) (Verdict, []Problem) {
	if problems := Check(in); len(problems) > 0 {
		return Fail, problems
	}
	if len(in.Confirmed) == 0 {
		return Inconclusive, nil
	}
	return Pass, nil
}

// Check returns every broken rule. An empty list is not a pass on its own; ask
// Judge for the verdict.
func Check(in Input) []Problem {
	var problems []Problem
	report := func(what string, ids []string) {
		if len(ids) > 0 {
			slices.Sort(ids)
			problems = append(problems, Problem{what, len(ids), ids[:min(3, len(ids))]})
		}
	}
	// missing finds the IDs in a that b does not have.
	missing := func(a, b map[string]Fact) (ids []string) {
		for id := range a {
			if _, ok := b[id]; !ok {
				ids = append(ids, id)
			}
		}
		return ids
	}
	differ := func(a, b map[string]Fact, same func(x, y Fact) bool) (ids []string) {
		for id, x := range a {
			if y, ok := b[id]; ok && !same(x, y) {
				ids = append(ids, id)
			}
		}
		return ids
	}
	sameHash := func(x, y Fact) bool { return x.Hash == y.Hash }
	sameDecision := func(x, y Fact) bool { return x.Decision == y.Decision }

	kafka, decided, saved := in.Transactions.ByID, in.Decisions.ByID, in.Saved.ByID

	// The promise: a 202 means the payment is safe.
	confirmed := make(map[string]Fact, len(in.Confirmed))
	for id, hash := range in.Confirmed {
		confirmed[id] = Fact{Hash: hash}
	}
	report("confirmed but not in Kafka", missing(confirmed, kafka))
	report("confirmed but not saved", missing(confirmed, saved))
	report("confirmed with different content than Kafka has", differ(confirmed, kafka, sameHash))

	// Kafka may hold more than was confirmed, when a reply was lost. It must
	// never hold a payment that nobody sent.
	started := make(map[string]Fact, len(in.Started))
	for id, hash := range in.Started {
		started[id] = Fact{Hash: hash}
	}
	report("in Kafka but never sent", missing(kafka, started))

	// Each step must have exactly the payments of the step before.
	report("accepted but never decided", missing(kafka, decided))
	report("decided but never accepted", missing(decided, kafka))
	report("decided but not saved", missing(decided, saved))
	report("saved but never decided", missing(saved, decided))
	report("content changed before the decision", differ(kafka, decided, sameHash))
	report("content changed before saving", differ(kafka, saved, sameHash))
	report("wrong decision", differ(kafka, decided, sameDecision))
	report("saved with a wrong decision", differ(kafka, saved, sameDecision))

	report("ID reused with different content", in.Transactions.Changed)
	report("decided twice with different answers", in.Decisions.Changed)
	if n := in.Saved.Messages - len(saved); n > 0 {
		problems = append(problems, Problem{What: "saved more than once", Count: n})
	}
	if in.Conflicts > 0 {
		problems = append(problems, Problem{What: "conflicts recorded", Count: in.Conflicts})
	}
	if in.Quarantined > 0 {
		problems = append(problems, Problem{What: "messages in quarantine", Count: in.Quarantined})
	}
	return problems
}
