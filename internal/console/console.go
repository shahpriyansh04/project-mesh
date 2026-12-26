package console

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"charm.land/huh/v2"
	"charm.land/lipgloss/v2"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
)

const (
	pollInterval   = time.Second
	unixProgram    = "./mesh"
	windowsProgram = `.\mesh.exe`
)

type tab int

const (
	tabMachines tab = iota
	tabServices
	tabRequests
	tabEvents
	tabCount
)

// Options describes one run of the live view.
type Options struct {
	Client *Client
	In     io.Reader
	Out    io.Writer
	// Exited delivers the result of a node that runs in this process, so that
	// quitting stops it. It is nil for a node that runs elsewhere.
	Exited <-chan error
}

// Run shows the live view until the person quits, ctx ends or the node exits.
func Run(ctx context.Context, o Options) error {
	m := newModel(ctx, o)
	final, err := tea.NewProgram(m, tea.WithContext(ctx), tea.WithInput(o.In), tea.WithOutput(o.Out), tea.WithoutSignalHandler()).Run()
	// A signal ends the view like any other quit.
	if err != nil && ctx.Err() == nil {
		return fmt.Errorf("show the live view: %w", err)
	}
	if m, ok := final.(*model); ok {
		return m.err
	}
	return nil
}

type (
	snapshotMsg struct {
		snapshot Snapshot
		err      error
	}
	pollMsg   struct{}
	exitedMsg struct{ err error }
	inviteMsg struct {
		invite Invite
		err    error
	}
	// removalMsg says whether a machine may be removed.
	removalMsg struct {
		node    Node
		refusal string
		err     error
	}
	// doneMsg reports the end of an action.
	doneMsg struct {
		text string
		err  error
	}
)

type notice struct {
	text string
	bad  bool
}

// panel is a question or a message that takes the place of the lists.
type panel struct {
	title string
	form  *huh.Form
	yesNo bool // the form is a single question
	// submit runs after the form is completed. It may return nil.
	submit func() tea.Cmd
	invite *Invite
	known  map[core.NodeID]bool // the machines before the invitation
}

type model struct {
	client *Client
	// call turns work that needs a context into a command. Bubble Tea has none
	// to pass on.
	call   func(func(context.Context) tea.Msg) tea.Cmd
	exited <-chan error
	now    func() time.Time

	dark          bool
	theme         theme
	width, height int

	snapshot *Snapshot
	health   health
	traffic  traffic
	lost     error // why the last poll failed

	tab    tab
	cursor [tabCount]int
	panel  *panel
	notice notice
	busy   bool
	err    error
}

func newModel(ctx context.Context, o Options) *model {
	return &model{
		client: o.Client, exited: o.Exited, now: time.Now, dark: true, theme: newTheme(true), width: 80, height: 24,
		call: func(do func(context.Context) tea.Msg) tea.Cmd { return func() tea.Msg { return do(ctx) } },
	}
}

func (m *model) Init() tea.Cmd {
	return tea.Batch(tea.RequestBackgroundColor, m.call(m.poll), m.waitForExit())
}

func (m *model) poll(ctx context.Context) tea.Msg {
	s, err := m.client.Snapshot(ctx)
	return snapshotMsg{s, err}
}

func (m *model) waitForExit() tea.Cmd {
	if m.exited == nil {
		return nil
	}
	return func() tea.Msg { return exitedMsg{<-m.exited} }
}

func (m *model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width, m.height = msg.Width, msg.Height
		m.fit()
	case tea.BackgroundColorMsg:
		m.dark, m.theme = msg.IsDark(), newTheme(msg.IsDark())
	case pollMsg:
		return m, m.call(m.poll)
	case snapshotMsg:
		return m, m.received(msg)
	case exitedMsg:
		m.err = msg.err
		if m.err == nil {
			m.err = errors.New("the node has stopped")
		}
		return m, tea.Quit
	case inviteMsg:
		m.showInvite(msg)
		return m, nil
	case removalMsg:
		return m, m.confirmRemoval(msg)
	case doneMsg:
		m.busy = false
		m.notice = notice{text: msg.text}
		if msg.err != nil {
			m.notice = notice{sentence(msg.err), true}
		}
		return m, nil
	case tea.KeyPressMsg:
		if cmd, handled := m.key(msg); handled {
			return m, cmd
		}
	}
	return m, m.updateForm(msg)
}

func (m *model) received(msg snapshotMsg) tea.Cmd {
	next := tea.Tick(pollInterval, func(time.Time) tea.Msg { return pollMsg{} })
	if errors.Is(msg.err, ErrLoginRequired) {
		m.err = errors.New("the session has ended; start again to log in")
		return tea.Quit
	}
	m.lost = msg.err
	if msg.err != nil {
		return next
	}
	m.snapshot = &msg.snapshot
	m.health = assess(msg.snapshot)
	m.traffic.add(msg.snapshot.Requests, m.now())
	for t := range m.cursor {
		m.cursor[t] = max(0, min(m.cursor[t], m.rows(tab(t))-1))
	}
	return next
}

// key handles a key press. What it leaves goes to the open form.
func (m *model) key(msg tea.KeyPressMsg) (cmd tea.Cmd, handled bool) {
	key := msg.String()
	if key == "ctrl+c" {
		return tea.Quit, true
	}
	if m.panel != nil {
		return m.panelKey(key)
	}
	m.notice = notice{}
	switch key {
	case "q":
		return m.quit(), true
	case "tab", "right", "l":
		m.tab = (m.tab + 1) % tabCount
	case "shift+tab", "left", "h":
		m.tab = (m.tab + tabCount - 1) % tabCount
	case "1", "2", "3", "4":
		m.tab = tab(key[0] - '1')
	case "up", "k":
		m.move(-1)
	case "down", "j":
		m.move(1)
	case "pgup":
		m.move(-10)
	case "pgdown", "space":
		m.move(10)
	case "home", "g":
		m.cursor[m.tab] = 0
	case "end", "G":
		m.move(m.rows(m.tab))
	case "a", "s", "x":
		return m.act(key), true
	}
	return nil, true
}

func (m *model) panelKey(key string) (cmd tea.Cmd, handled bool) {
	if key == "esc" {
		m.panel = nil
		return nil, true
	}
	if m.panel.invite == nil {
		return nil, false
	}
	switch key {
	case "c", "w":
		program := map[string]string{"c": unixProgram, "w": windowsProgram}[key]
		m.notice = notice{text: "Copied, if your terminal allows it. Otherwise select the text."}
		return tea.SetClipboard(m.panel.invite.command(program)), true
	case "enter", "q":
		m.panel, m.notice = nil, notice{}
	}
	return nil, true
}

func (m *model) move(by int) {
	m.cursor[m.tab] = max(0, min(m.cursor[m.tab]+by, m.rows(m.tab)-1))
}

func (m *model) rows(t tab) int {
	if m.snapshot == nil {
		return 0
	}
	switch t {
	case tabMachines:
		return len(m.snapshot.Nodes)
	case tabServices:
		return len(m.copies())
	case tabRequests:
		return len(m.snapshot.Requests)
	case tabEvents:
		return len(m.snapshot.Events)
	case tabCount:
	}
	return 0
}

// copies lists all copies in the order of the services.
func (m *model) copies() []Copy {
	var out []Copy
	for _, s := range m.snapshot.Services {
		out = append(out, s.Copies...)
	}
	return out
}

func (m *model) act(key string) tea.Cmd {
	if m.snapshot == nil || m.busy {
		return nil
	}
	switch {
	case key == "a":
		m.busy = true
		return m.call(func(ctx context.Context) tea.Msg {
			invite, err := m.client.Invite(ctx)
			return inviteMsg{invite, err}
		})
	case key == "s":
		return m.askService()
	case m.tab == tabMachines && m.rows(tabMachines) > 0:
		m.busy = true
		node := m.snapshot.Nodes[m.cursor[tabMachines]]
		return m.call(func(ctx context.Context) tea.Msg {
			refusal, err := m.client.CheckRemoval(ctx, node.ID)
			return removalMsg{node, refusal, err}
		})
	case m.tab == tabServices && m.rows(tabServices) > 0:
		return m.askRemoveCopy(m.copies()[m.cursor[tabServices]])
	}
	return nil
}

func (m *model) showInvite(msg inviteMsg) {
	m.busy = false
	if msg.err != nil {
		m.notice = notice{sentence(msg.err), true}
		return
	}
	known := map[core.NodeID]bool{}
	for _, n := range m.snapshot.Nodes {
		known[n.ID] = true
	}
	m.panel = &panel{title: "Add a machine", invite: &msg.invite, known: known}
}

func (m *model) confirmRemoval(msg removalMsg) tea.Cmd {
	m.busy = false
	switch {
	case msg.err != nil:
		m.notice = notice{sentence(msg.err), true}
		return nil
	case msg.refusal != "":
		m.notice = notice{msg.node.Name + " cannot be removed now: " + clean(msg.refusal) + ".", true}
		return nil
	}
	detail := "It finishes its requests and leaves the cluster with its copies. To come back, it has to join as a new machine."
	if msg.node.Self {
		detail = "You are connected to this machine. " + detail
	}
	return m.confirm("Remove "+msg.node.Name+"?", detail, "Remove it", msg.node.Name+" was removed.",
		func(ctx context.Context) error { return m.client.RemoveNode(ctx, msg.node.ID) })
}

// quit asks first if this process runs the node.
func (m *model) quit() tea.Cmd {
	if m.exited == nil || m.snapshot == nil {
		return tea.Quit
	}
	return m.question("Quit and stop "+m.snapshot.Status.Name+"?",
		"This window runs the node. Its services get no requests from the mesh until it runs again.",
		"Quit", true, func() tea.Cmd { return tea.Quit })
}

func (m *model) askRemoveCopy(c Copy) tea.Cmd {
	where := c.Service + " on " + c.NodeName
	return m.confirm("Remove "+where+"?", "The mesh stops sending requests to "+address(c)+". The service itself keeps running.",
		"Remove it", where+" was removed.", func(ctx context.Context) error { return m.client.RemoveCopy(ctx, c.ID) })
}

func (m *model) confirm(title, detail, yes, done string, do func(context.Context) error) tea.Cmd {
	return m.question(title, detail, yes, false, func() tea.Cmd { return m.run(done, do) })
}

// question opens a yes-or-no question. sure is the answer that is preselected.
func (m *model) question(title, detail, yes string, sure bool, then func() tea.Cmd) tea.Cmd {
	form := m.newForm(huh.NewGroup(huh.NewConfirm().Title(title).Description(detail).
		Affirmative(yes).Negative("Cancel").WithButtonAlignment(lipgloss.Left).Value(&sure)))
	return m.open(&panel{form: form, yesNo: true, submit: func() tea.Cmd {
		if !sure {
			return nil
		}
		return then()
	}})
}

// run does the work of an action outside of the update loop.
func (m *model) run(done string, do func(context.Context) error) tea.Cmd {
	m.busy = true
	m.notice = notice{text: "Working…"}
	return m.call(func(ctx context.Context) tea.Msg {
		if err := do(ctx); err != nil {
			return doneMsg{err: err}
		}
		return doneMsg{text: done}
	})
}

func (m *model) askService() tea.Cmd {
	c := core.ServiceCopy{Address: loopback, HealthPath: "/health"}
	port := ""
	options := make([]huh.Option[core.NodeID], 0, len(m.snapshot.Nodes))
	for _, n := range m.snapshot.Nodes {
		options = append(options, huh.NewOption(n.Name, n.ID))
		if n.Self {
			c.NodeID = n.ID
		}
	}
	form := m.newForm(huh.NewGroup(
		huh.NewInput().Title("Service name").Placeholder("payments").Validate(func(s string) error {
			if core.ValidateName(s) != nil {
				return errors.New("use lower-case letters, digits and inner hyphens")
			}
			return nil
		}).Value(&c.Service),
		huh.NewSelect[core.NodeID]().Title("Runs on").Options(options...).Inline(true).Value(&c.NodeID),
		huh.NewInput().Title("Port").Placeholder("9001").Validate(func(s string) error {
			if n, err := strconv.Atoi(s); err != nil || n < 1 || n > 65535 {
				return errors.New("use a number from 1 to 65535")
			}
			return nil
		}).Value(&port),
		huh.NewInput().Title("Address, as seen from that machine").Validate(validateHost).Value(&c.Address),
		huh.NewInput().Title("Health path").Validate(func(s string) error {
			if !strings.HasPrefix(s, "/") {
				return errors.New("start with /")
			}
			return nil
		}).Value(&c.HealthPath),
	))
	return m.open(&panel{title: "Add a service that already runs", form: form, submit: func() tea.Cmd {
		c.Port, _ = strconv.Atoi(port) // the form has checked it
		return m.run(c.Service+" was added.", func(ctx context.Context) error { return m.client.AddCopy(ctx, c) })
	}})
}

func (m *model) open(p *panel) tea.Cmd {
	m.panel, m.notice = p, notice{}
	m.fit()
	return p.form.Init()
}

// newForm makes a form for the live view, which knows the background already.
func (m *model) newForm(group *huh.Group) *huh.Form {
	dark := m.dark
	return huh.NewForm(group).WithShowHelp(false).
		WithTheme(huh.ThemeFunc(func(bool) *huh.Styles { return formTheme(dark) }))
}

// fit sizes the open form to the screen. A form that is too tall scrolls.
func (m *model) fit() {
	if m.panel != nil && m.panel.form != nil {
		m.panel.form.WithWidth(min(72, m.lineWidth())).WithHeight(max(3, m.height-panelFrame))
	}
}

func (m *model) updateForm(msg tea.Msg) tea.Cmd {
	if m.panel == nil || m.panel.form == nil {
		return nil
	}
	p := m.panel
	_, cmd := p.form.Update(msg) // the form updates itself in place
	if p.form.State != huh.StateCompleted {
		return cmd
	}
	m.panel = nil
	return p.submit()
}

// joined names the machines that came in since the invitation.
func (m *model) joined(p *panel) []string {
	var names []string
	for _, n := range m.snapshot.Nodes {
		if !p.known[n.ID] {
			names = append(names, n.Name)
		}
	}
	return names
}

func (m *model) node(id core.NodeID) Node {
	i := slices.IndexFunc(m.snapshot.Nodes, func(n Node) bool { return n.ID == id })
	if i < 0 {
		return Node{}
	}
	return m.snapshot.Nodes[i]
}

func (m *model) requestsOf(id core.NodeID) []events.Event {
	return m.traffic.where(func(r events.Request) bool { return nodeOf(r) == id })
}

func sentence(err error) string {
	s := clean(err.Error())
	return strings.ToUpper(s[:min(1, len(s))]) + s[min(1, len(s)):] + "."
}
