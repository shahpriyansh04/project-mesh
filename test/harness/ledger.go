package harness

import (
	"fmt"
	"slices"
	"sync"
	"time"
)

// Execution is one side effect, such as a charged card.
type Execution struct {
	ID     string
	Key    string
	Copy   string
	Status int
	At     time.Time
}

// Verdict is the answer of the status check, in the words of the hook contract.
type Verdict string

// Verdicts.
const (
	VerdictCompleted Verdict = "completed"
	VerdictNotDone   Verdict = "not_done"
	VerdictUnsure    Verdict = "unsure"
)

// Ledger counts executions per key. It stands for the payment provider: it is
// shared by all copies of a service and survives their crashes.
//
// Its verdicts are truthful. "Not done" promises that the attempt can no longer
// complete, so it is given only if an attempt arrived since the last such
// verdict, and it fences that attempt first. An attempt that never arrived may
// still be on its way, which makes the answer "unsure". With such a service, a
// correct mesh never causes a second execution, not even after "not done".
type Ledger struct {
	mu   sync.Mutex
	seq  int
	keys map[string]*keyLog
}

type keyLog struct {
	script     []Behavior
	executions []Execution
	arrivals   int
	unsettled  int // arrivals since the last "not done"
	pending    map[*Arrival]struct{}
	notDone    int
	checks     []time.Time
}

// NewLedger returns an empty ledger.
func NewLedger() *Ledger { return &Ledger{keys: map[string]*keyLog{}} }

func (l *Ledger) log(key string) *keyLog {
	k, ok := l.keys[key]
	if !ok {
		k = &keyLog{pending: map[*Arrival]struct{}{}}
		l.keys[key] = k
	}
	return k
}

// Script sets the behavior of the next requests for key, one each, at whichever
// copy they arrive.
func (l *Ledger) Script(key string, b ...Behavior) {
	l.mu.Lock()
	defer l.mu.Unlock()
	k := l.log(key)
	k.script = append(k.script, b...)
}

func (l *Ledger) nextScripted(key string) (Behavior, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	k := l.log(key)
	if len(k.script) == 0 {
		return Behavior{}, false
	}
	b := k.script[0]
	k.script = k.script[1:]
	return b, true
}

// Arrival is one request that reached a service and may still act.
type Arrival struct {
	ledger *Ledger
	key    string
	copied string
}

// Arrive records that a request for key reached the copy.
func (l *Ledger) Arrive(key, copyName string) *Arrival {
	l.mu.Lock()
	defer l.mu.Unlock()
	a := &Arrival{ledger: l, key: key, copied: copyName}
	k := l.log(key)
	k.arrivals++
	k.unsettled++
	k.pending[a] = struct{}{}
	return a
}

// Act performs the side effect. It reports false if the arrival was fenced or
// has ended, in which case nothing happened.
func (a *Arrival) Act(status int) (Execution, bool) {
	l := a.ledger
	l.mu.Lock()
	defer l.mu.Unlock()
	k := l.log(a.key)
	if _, ok := k.pending[a]; !ok {
		return Execution{}, false
	}
	delete(k.pending, a)
	l.seq++
	e := Execution{ID: fmt.Sprintf("x%d", l.seq), Key: a.key, Copy: a.copied, Status: status, At: time.Now()}
	k.executions = append(k.executions, e)
	return e, true
}

// End states that the arrival will not act any more.
func (a *Arrival) End() {
	a.ledger.mu.Lock()
	defer a.ledger.mu.Unlock()
	delete(a.ledger.log(a.key).pending, a)
}

// Check answers the status hook for key. The execution is set for "completed".
func (l *Ledger) Check(key string) (Verdict, Execution) {
	l.mu.Lock()
	defer l.mu.Unlock()
	k := l.log(key)
	k.checks = append(k.checks, time.Now())
	if n := len(k.executions); n > 0 {
		return VerdictCompleted, k.executions[n-1]
	}
	if k.unsettled == 0 {
		return VerdictUnsure, Execution{}
	}
	clear(k.pending)
	k.unsettled = 0
	k.notDone++
	return VerdictNotDone, Execution{}
}

// NoteCheck records a status check that is answered without the ledger.
func (l *Ledger) NoteCheck(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	k := l.log(key)
	k.checks = append(k.checks, time.Now())
}

// Executions returns the side effects of key.
func (l *Ledger) Executions(key string) []Execution {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Execution(nil), l.log(key).executions...)
}

// Keys returns the keys that ran at least once, sorted.
func (l *Ledger) Keys() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for key, k := range l.keys {
		if len(k.executions) > 0 {
			out = append(out, key)
		}
	}
	slices.Sort(out)
	return out
}

// Arrivals returns how many requests for key reached a service.
func (l *Ledger) Arrivals(key string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.log(key).arrivals
}

// Checks returns when the status of key was asked for.
func (l *Ledger) Checks(key string) []time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]time.Time(nil), l.log(key).checks...)
}

// NotDone returns how many "not done" verdicts each key received.
func (l *Ledger) NotDone() map[string]int {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := map[string]int{}
	for key, k := range l.keys {
		if k.notDone > 0 {
			out[key] = k.notDone
		}
	}
	return out
}

// Totals sums up the ledger. Duplicates lists the keys that ran more than once.
func (l *Ledger) Totals() (executions int, duplicates map[string][]Execution) {
	l.mu.Lock()
	defer l.mu.Unlock()
	duplicates = map[string][]Execution{}
	for key, k := range l.keys {
		executions += len(k.executions)
		if len(k.executions) > 1 {
			duplicates[key] = append([]Execution(nil), k.executions...)
		}
	}
	return executions, duplicates
}
