package idempotency

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// ledger is a service that keeps the promise behind "not_done": it says so only
// when the key was not executed and no request for it is on its way.
type ledger struct {
	mu      sync.Mutex
	rng     *rand.Rand
	runs    map[string]int // executions by key
	onWay   map[string]int // requests that may still execute, by key
	calm    bool
	notDone int
	answers map[string]string // body of the one execution
}

func (l *ledger) intn(n int) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.rng.IntN(n)
}

func (l *ledger) execute(key string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.runs[key]++
	l.onWay[key]--
	l.answers[key] = fmt.Sprintf("%s run %d", key, l.runs[key])
	return l.answers[key]
}

func (l *ledger) check(key string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch {
	case !l.calm && l.rng.IntN(4) == 0:
		return `garbage`
	case l.onWay[key] > 0:
		return `{"outcome":"unsure"}`
	case l.runs[key] > 0:
		return fmt.Sprintf(`{"outcome":"completed","response":{"status_code":201,"content_type":"text/plain","body":%q}}`, l.answers[key])
	}
	l.notDone++
	return `{"outcome":"not_done"}`
}

func (l *ledger) dispatch(ctx context.Context, req core.DispatchRequest) (*http.Response, error) {
	if req.Request.Method == http.MethodGet {
		time.Sleep(time.Duration(l.intn(300)) * time.Millisecond)
		return response(200, l.check(req.Request.URL.Query().Get("key"))), nil
	}
	key := req.Request.Header.Get("Idempotency-Key")
	l.mu.Lock()
	dial := time.Duration(l.rng.IntN(100)) * time.Millisecond
	if l.rng.IntN(3) == 0 && !l.calm {
		dial = time.Duration(l.rng.IntN(5000)) * time.Millisecond
	}
	l.mu.Unlock()
	time.Sleep(dial) // the service cannot know about the request yet
	if !req.StartBy.IsZero() && !time.Now().Before(req.StartBy) {
		return nil, core.ErrNotSent
	}
	l.mu.Lock()
	what, delay := l.rng.IntN(11), time.Duration(l.rng.IntN(3000))*time.Millisecond
	if l.calm {
		what = 9
	}
	if what > 1 && what < 10 {
		l.onWay[key]++
	}
	l.mu.Unlock()
	switch what {
	case 0:
		return nil, core.ErrNotSent
	case 1: // lost on the way
		return nil, errors.New("connection lost")
	case 2: // runs, but the answer is lost
		time.Sleep(delay)
		l.execute(key)
		return nil, errors.New("connection lost")
	case 3: // runs after the sender gave up
		time.AfterFunc(testTimeout+delay, func() { l.execute(key) })
		<-ctx.Done()
		return nil, ctx.Err()
	case 4: // the answer breaks off
		resp := response(201, l.execute(key))
		resp.ContentLength++
		return resp, nil
	case 10: // the stream to a remote node breaks, which starts the request yet
		time.AfterFunc(time.Until(req.StartBy)-time.Millisecond, func() {
			l.mu.Lock()
			l.onWay[key]++
			l.mu.Unlock()
			l.execute(key)
		})
		return nil, errors.New("connection lost")
	case 5: // slow enough for a dead-looking owner to be given up
		time.Sleep(3 * delay)
	default:
		time.Sleep(delay / 10)
	}
	return response(201, l.execute(key)), nil
}

func randomFault(rng *rand.Rand) fault {
	kinds := []faultKind{noLeader, lost, applied, late, twice, slowReply}
	if rng.IntN(3) > 0 {
		return fault{}
	}
	limit := 20_000
	if rng.IntN(2) == 0 {
		limit = 4_000 // within beginWindow
	}
	return fault{kinds[rng.IntN(len(kinds))], time.Duration(rng.IntN(limit)) * time.Millisecond}
}

// TestNeverRunsTwice sends duplicates of a few keys to three nodes while
// proposals, services, nodes and leaders fail at random and replicas lag. The service answers
// checks truthfully, so no key may ever be executed twice.
// MESH_FAULT_SEEDS sets the number of runs.
func TestNeverRunsTwice(t *testing.T) {
	seeds := 100
	if n, err := strconv.Atoi(os.Getenv("MESH_FAULT_SEEDS")); err == nil {
		seeds = n
	}
	verdicts, runs := 0, 0
	for seed := range seeds {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			bubble(t, func(t *testing.T, c *cluster) {
				l := runRandom(t, c, uint64(seed))
				verdicts += l.notDone
				runs += len(l.runs)
			})
		})
	}
	if verdicts == 0 || runs == 0 {
		t.Errorf("the faults no longer lead anywhere: %d not_done verdicts, %d executed keys", verdicts, runs)
	}
}

func runRandom(t *testing.T, c *cluster, seed uint64) *ledger {
	rng := rand.New(rand.NewPCG(seed, 1))
	l := &ledger{rng: rand.New(rand.NewPCG(seed, 2)), runs: map[string]int{}, onWay: map[string]int{}, answers: map[string]string{}}
	c.dispatch = l.dispatch
	lags := rand.New(rand.NewPCG(seed, 4))
	c.lag = func() time.Duration { // called with c.logMu held
		if lags.IntN(2) == 0 {
			return time.Duration(lags.IntN(50)) * time.Millisecond
		}
		return time.Duration(lags.IntN(5000)) * time.Millisecond
	}
	c.rule(checkHook, "")
	ids := []core.NodeID{"n1", "n2", "n3"}
	c.setMember("n3", core.Alive, "s1")
	var ps []*Protector
	for _, id := range ids {
		ps = append(ps, c.protector(id, "s1"))
		c.lead(id, nil)
	}
	faults := rand.New(rand.NewPCG(seed, 3))
	c.setFault(func(string) fault { return randomFault(faults) }) // called with c.mu held

	keys := []string{"a", "b", "c"}
	request := func(p *Protector, key string) {
		r := charge("b")
		r.Header.Set("Idempotency-Key", key)
		w := httptest.NewRecorder()
		p.ServeProtected(w, r, core.ProtectedRequest{Service: "payments", Path: "/charge", Key: key})
		if body := w.Body.String(); w.Code == 201 && !strings.HasPrefix(body, key+" run 1") {
			t.Errorf("answer for key %s is %q", key, body)
		} else if w.Code != 201 && w.Header().Get(headerError) == "" {
			t.Errorf("unexpected answer %d %s", w.Code, body)
		}
	}
	var clients sync.WaitGroup
	for range 60 {
		time.Sleep(time.Duration(rng.IntN(2000)) * time.Millisecond)
		p, key := ps[rng.IntN(len(ps))], keys[rng.IntN(len(keys))]
		clients.Go(func() { request(p, key) })
		switch rng.IntN(12) {
		case 0:
			c.elect(ids[rng.IntN(len(ids))])
		case 1, 2, 3: // gossip loses a node that goes on working
			c.setMember(ids[rng.IntN(len(ids))], core.Dead, "s1")
		case 4, 5:
			c.setMember(ids[rng.IntN(len(ids))], core.Alive, "s1")
		}
	}
	clients.Wait()

	c.setFault(failOp("", fault{}))
	l.mu.Lock()
	l.calm = true
	l.mu.Unlock()
	for _, id := range ids {
		c.setMember(id, core.Alive, "s1")
	}
	pass(5 * time.Minute)
	for _, rec := range c.store.OpenRecords() {
		if rec.State == core.RecordInProgress {
			t.Errorf("record of key %s is stuck: %+v", rec.Key.Key, rec)
		}
	}
	for _, p := range ps {
		if err := p.Close(context.Background()); err != nil {
			t.Error(err)
		}
	}
	for key, n := range l.runs {
		if n > 1 {
			t.Errorf("key %s was executed %d times", key, n)
		}
	}
	return l
}
