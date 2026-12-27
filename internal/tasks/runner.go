package tasks

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

const (
	agentDialTimeout = 3 * time.Second
	// closeGrace is how long an agent keeps its connection after its turn, so
	// that the answer to the step that ended the turn reaches it first.
	closeGrace = 500 * time.Millisecond
	// handBackTime limits how long a stopping node tries to give its tasks back.
	handBackTime = 3 * time.Second
	// maxAgentReply limits what is read of an agent's answer. It leaves room
	// for white space around the largest result.
	maxAgentReply = 1 << 20
)

// newAgentClient returns a client for agent copies. A connection serves one
// run, so that net/http has no reason to repeat a request on its own.
func newAgentClient() *http.Client {
	dialer := &net.Dialer{Timeout: agentDialTimeout, KeepAlive: 30 * time.Second}
	return &http.Client{
		Transport: &http.Transport{
			Proxy: nil, DialContext: dialer.DialContext, DisableKeepAlives: true, DisableCompression: true,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// stepsBase returns the URL at which an agent on this machine reaches the proxy.
func stepsBase(proxyAddr string) string {
	host, port, err := net.SplitHostPort(proxyAddr)
	if err != nil {
		return "http://" + proxyAddr
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port)
}

// run is one turn that this process works on.
type run struct {
	turn uint64
	over context.CancelFunc // called when the state shows that the turn is over
}

// runAgents starts a run for every turn that belongs to this process and stops
// it when the turn is over. A run whose turn still looks open stays in runs
// although it has ended, so a local state that lags does not start it again.
func (m *Manager) runAgents(ctx context.Context, base string) {
	changed, unwatch := m.opts.Store.Watch()
	defer unwatch()
	runs := map[string]run{}
	var wg sync.WaitGroup
	defer wg.Wait()
	for ctx.Err() == nil {
		owned := map[string]uint64{}
		for _, t := range m.opts.Store.RunningTasks(m.opts.NodeID, m.opts.Session) {
			owned[t.ID] = t.Turn
			if r, ok := runs[t.ID]; ok {
				if r.turn == t.Turn {
					continue
				}
				r.over()
			}
			over, cancel := context.WithCancel(context.WithoutCancel(ctx))
			runs[t.ID] = run{t.Turn, cancel}
			wg.Go(func() {
				defer cancel()
				m.runTurn(ctx, over, t, base)
			})
		}
		for id, r := range runs {
			if _, ok := owned[id]; !ok {
				r.over()
				delete(runs, id)
			}
		}
		select {
		case <-ctx.Done():
		case <-changed:
		}
	}
}

// runTurn calls the agent and reports how the turn ended. ctx ends when the
// node stops, over when the turn does.
func (m *Manager) runTurn(ctx, over context.Context, t state.TaskStatus, base string) {
	callCtx, cancelCall := context.WithCancel(context.WithoutCancel(over))
	defer cancelCall()
	defer context.AfterFunc(over, func() {
		sleep(callCtx, closeGrace)
		cancelCall()
	})()
	defer context.AfterFunc(ctx, cancelCall)()

	// The local state may show a turn that ended long ago, while it catches up.
	for try := 0; ; try++ {
		if err := m.barrier(callCtx); err == nil {
			break
		}
		if !sleep(callCtx, backoff(try, retryMin, retryMax)) {
			break
		}
	}
	if now, ok := m.opts.Store.TaskStatus(t.ID); !ok || now.Turn != t.Turn || now.State != core.TaskRunning {
		return
	}
	end := state.TurnEnd{Outcome: state.TurnIncomplete}
	if sc, ok := m.opts.Store.Copy(t.OwnerCopy); !ok {
		end.Excused = true
	} else if callCtx.Err() == nil {
		var err error
		if end, err = m.callAgent(callCtx, sc, t, base); err != nil && callCtx.Err() == nil && over.Err() == nil {
			m.opts.Logger.Warn("agent run ended without a result", "task", t.ID, "turn", t.Turn, "copy", sc.ID, "err", err)
		}
	}
	if over.Err() != nil {
		return
	}
	if ctx.Err() != nil && end.Outcome == state.TurnIncomplete {
		end.Excused = true
	}
	m.endTurn(ctx, over, t, end)
}

// endTurn proposes until the turn is over. Once the node stops it does not try
// for long: the leader notices that the node is gone.
func (m *Manager) endTurn(ctx, over context.Context, t state.TaskStatus, end state.TurnEnd) {
	over, cancel := context.WithCancel(over)
	defer cancel()
	defer context.AfterFunc(ctx, func() {
		sleep(over, handBackTime)
		cancel()
	})()
	for try := 0; ; try++ {
		pctx, pcancel := context.WithTimeout(over, proposeTimeout)
		err := m.opts.Client.EndTurn(pctx, t.ID, t.Turn, end)
		pcancel()
		switch {
		case err == nil:
			if now, ok := m.opts.Store.TaskStatus(t.ID); ok && now.Turn == t.Turn {
				m.publish(&t.Task, fmt.Sprintf("turn %d ended, the task is %s", t.Turn, now.State))
			}
			return
		case errors.Is(err, core.ErrNotFound):
			return
		case !undecided(err) && end.Outcome == state.TurnCompleted:
			m.opts.Logger.Error("result of a task was refused", "task", t.ID, "err", err)
			end = state.TurnEnd{Outcome: state.TurnFailed, Reason: "the result could not be saved"}
		}
		if !sleep(over, backoff(try, retryMin, retryMax)) {
			return
		}
	}
}

// callAgent runs the agent for one turn. An error explains an incomplete end.
func (m *Manager) callAgent(ctx context.Context, sc core.ServiceCopy, t state.TaskStatus, base string) (state.TurnEnd, error) {
	incomplete := state.TurnEnd{Outcome: state.TurnIncomplete}
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	enc.SetEscapeHTML(false) // the escapes make an input up to six times as large
	err := enc.Encode(struct {
		TaskID   string          `json:"task_id"`
		Turn     uint64          `json:"turn"`
		Input    json.RawMessage `json:"input"`
		Token    string          `json:"token"`
		StepsURL string          `json:"steps_url"`
	}{t.ID, t.Turn, t.Input, t.Token, base + "/_mesh/tasks/" + t.ID + "/steps"})
	if err != nil {
		return incomplete, fmt.Errorf("encode run request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+sc.HostPort()+"/run", &body)
	if err != nil {
		return incomplete, fmt.Errorf("build run request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.http.Do(req)
	if err != nil {
		return incomplete, fmt.Errorf("call agent: %w", err)
	}
	defer func() { _ = resp.Body.Close() }() // the answer is already read
	if resp.StatusCode != http.StatusOK {
		return incomplete, fmt.Errorf("agent answered with status %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxAgentReply+1))
	if err != nil {
		return incomplete, fmt.Errorf("read the agent's answer: %w", err)
	}
	return parseReply(raw)
}

func parseReply(raw []byte) (state.TurnEnd, error) {
	tooLarge := state.TurnEnd{
		Outcome: state.TurnFailed, Reason: fmt.Sprintf("the result is over %d KB", core.MaxStepResult>>10),
	}
	incomplete := state.TurnEnd{Outcome: state.TurnIncomplete}
	if len(raw) > maxAgentReply {
		return tooLarge, nil
	}
	var reply struct {
		Result json.RawMessage `json:"result"`
		Error  *string         `json:"error"`
		Paused bool            `json:"paused"`
	}
	if err := json.Unmarshal(raw, &reply); err != nil {
		return incomplete, errors.New("the agent's answer is not the expected JSON") // err may quote it
	}
	switch {
	case reply.Error != nil:
		reason := *reply.Error
		if reason == "" {
			reason = "the agent gave no reason"
		}
		return state.TurnEnd{Outcome: state.TurnFailed, Reason: reason}, nil
	case reply.Paused:
		return incomplete, nil
	case reply.Result == nil:
		return incomplete, errors.New("the agent's answer has neither a result nor an error")
	}
	result, err := compact(reply.Result)
	if err != nil {
		return incomplete, err
	}
	if len(result) > core.MaxStepResult {
		return tooLarge, nil
	}
	return state.TurnEnd{Outcome: state.TurnCompleted, Result: result}, nil
}
