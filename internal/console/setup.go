package console

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"regexp"
	"strings"

	"charm.land/bubbles/v2/key"
	"charm.land/huh/v2"
	"charm.land/lipgloss/v2"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// ErrCanceled means that the person left a question without an answer.
var ErrCanceled = errors.New("canceled")

const (
	loopback     = "127.0.0.1"
	otherAddress = ""
	minPassword  = 8
)

// Terminal is where questions are asked.
type Terminal struct {
	In   io.Reader
	Out  io.Writer
	Dark bool // the background is dark
}

// Machine is what a new config file needs.
type Machine struct{ Name, Advertise string }

// Ticket admits this machine to a cluster.
type Ticket struct{ Server, Token string }

func (t Terminal) ask(ctx context.Context, fields ...huh.Field) error {
	return t.askGroups(ctx, huh.NewGroup(fields...))
}

func (t Terminal) askGroups(ctx context.Context, groups ...*huh.Group) error {
	keys := huh.NewDefaultKeyMap()
	keys.Quit = key.NewBinding(key.WithKeys("esc", "ctrl+c"))
	keys.Select.Filter.SetEnabled(false) // the lists are short
	err := huh.NewForm(groups...).WithTheme(huh.ThemeFunc(func(bool) *huh.Styles { return formTheme(t.Dark) })).
		WithKeyMap(keys).WithInput(t.In).WithOutput(t.Out).RunWithContext(ctx)
	if errors.Is(err, huh.ErrUserAborted) || ctx.Err() != nil {
		return ErrCanceled
	}
	if err != nil {
		return fmt.Errorf("ask: %w", err)
	}
	return nil
}

// AskJoin asks how a machine without a cluster gets one.
func (t Terminal) AskJoin(ctx context.Context) (join bool, err error) {
	err = t.ask(ctx, huh.NewSelect[bool]().
		Title("This machine is not in a cluster yet").
		Description("A cluster is a group of machines that run your services together.").
		Options(
			huh.NewOption("Create a new cluster, with this as its first machine", false),
			huh.NewOption("Join a cluster that already runs on another machine", true),
		).Value(&join))
	return join, err
}

// AskMachine asks for what is missing in m.
func (t Terminal) AskMachine(ctx context.Context, m Machine) (Machine, error) {
	var groups []*huh.Group
	if m.Name == "" {
		m.Name = suggestedName()
		groups = append(groups, huh.NewGroup(huh.NewInput().
			Title("Name of this machine").
			Description("Lower-case letters, digits and hyphens.").
			Validate(func(s string) error {
				if core.ValidateName(s) != nil {
					return errors.New("use lower-case letters, digits and inner hyphens")
				}
				return nil
			}).Value(&m.Name)))
	}
	if m.Advertise != "" {
		return m, t.askMachine(ctx, groups)
	}
	options, typed := addressOptions(localAddresses()), ""
	choice := options[0].Value
	groups = append(groups,
		huh.NewGroup(huh.NewSelect[string]().
			Title("Address at which other machines reach this one").
			Description("Use the address in the network that the machines share.").
			Options(options...).Value(&choice)),
		huh.NewGroup(huh.NewInput().
			Title("Address of this machine").
			Description("An IP address or host name, without a port.").
			Placeholder("192.168.1.10").
			Validate(validateHost).Value(&typed)).
			WithHideFunc(func() bool { return choice != otherAddress }))
	if err := t.askMachine(ctx, groups); err != nil {
		return m, err
	}
	m.Advertise = choice
	if choice == otherAddress {
		m.Advertise = strings.TrimSpace(typed)
	}
	return m, nil
}

func (t Terminal) askMachine(ctx context.Context, groups []*huh.Group) error {
	if len(groups) == 0 {
		return nil
	}
	return t.askGroups(ctx, groups...)
}

// AskTicket asks for the join command that another machine shows.
func (t Terminal) AskTicket(ctx context.Context) (Ticket, error) {
	var text string
	err := t.ask(ctx, huh.NewInput().
		Title("Paste the join command").
		Description("On a machine of the cluster, choose \"Add a machine\" in the dashboard, or press a in \"mesh\".").
		Placeholder("mesh join --server … --token …").
		Validate(func(s string) error { _, err := ParseTicket(s); return err }).Value(&text))
	if err != nil {
		return Ticket{}, err
	}
	return ParseTicket(text)
}

// AskStart asks whether to start a node that has a cluster but does not run.
func (t Terminal) AskStart(ctx context.Context, name string) (start bool, err error) {
	start = true
	err = t.ask(ctx, huh.NewConfirm().
		Title(name+" is not running").
		Description("It runs until you quit. To run it without this view, use \"mesh run\".").
		Affirmative("Start it").Negative("Not now").WithButtonAlignment(lipgloss.Left).Value(&start))
	return start, err
}

// AskPassword asks for the dashboard password of a node.
func (t Terminal) AskPassword(ctx context.Context, hint string) (password string, err error) {
	err = t.ask(ctx, huh.NewInput().Title("Dashboard password").Description(hint).
		EchoMode(huh.EchoModePassword).Value(&password))
	return password, err
}

// AskNewPassword asks for a new dashboard password, twice.
func (t Terminal) AskNewPassword(ctx context.Context) (password string, err error) {
	var again string
	err = t.askGroups(ctx, huh.NewGroup(
		huh.NewInput().Title("New dashboard password").Description(fmt.Sprintf("At least %d characters.", minPassword)).
			EchoMode(huh.EchoModePassword).Validate(func(s string) error {
			if len(s) < minPassword {
				return fmt.Errorf("use at least %d characters", minPassword)
			}
			return nil
		}).Value(&password)),
		huh.NewGroup(huh.NewInput().Title("The same password again").
			EchoMode(huh.EchoModePassword).Validate(func(s string) error {
			if s != password {
				return errors.New("the passwords differ; press shift+tab to change the first one")
			}
			return nil
		}).Value(&again)))
	return password, err
}

// ParseTicket reads the server and the token from a join command.
func ParseTicket(command string) (Ticket, error) {
	var t Ticket
	words := strings.Fields(command)
	for i, word := range words {
		name, value, inline := strings.Cut(word, "=")
		if !inline && i+1 < len(words) {
			value = words[i+1]
		}
		switch strings.TrimLeft(name, "-") {
		case "server":
			t.Server = value
		case "token":
			t.Token = value
		}
	}
	if t.Server == "" || t.Token == "" || strings.HasPrefix(t.Server, "-") || strings.HasPrefix(t.Token, "-") {
		return Ticket{}, errors.New("paste the whole command, with --server and --token")
	}
	return t, nil
}

var notInNames = regexp.MustCompile(`[^a-z0-9]+`)

// suggestedName turns the host name into a valid node name.
func suggestedName() string {
	host, err := os.Hostname()
	if err != nil {
		return ""
	}
	return nameFrom(host)
}

func nameFrom(host string) string {
	host, _, _ = strings.Cut(strings.ToLower(host), ".")
	name := notInNames.ReplaceAllString(host, "-")
	return strings.Trim(name[:min(len(name), 63)], "-")
}

func validateHost(s string) error {
	s = strings.TrimSpace(s)
	if s == "" || strings.ContainsAny(s, " /") || (strings.Contains(s, ":") && net.ParseIP(s) == nil) {
		return errors.New("use an IP address or host name, without a port")
	}
	if ip := net.ParseIP(s); ip != nil && ip.IsUnspecified() {
		return errors.New("use an address that other machines can reach")
	}
	return nil
}

func addressOptions(local []string) []huh.Option[string] {
	options := make([]huh.Option[string], 0, len(local)+2)
	for _, a := range local {
		options = append(options, huh.NewOption(a, a))
	}
	return append(options,
		huh.NewOption("Another address…", otherAddress),
		huh.NewOption("Only this machine ("+loopback+"), to try it out", loopback))
}

// localAddresses lists the IPv4 addresses of this machine, private ones first.
func localAddresses() []string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil // the person can type the address
	}
	var private, public []string
	for _, a := range addrs {
		ipNet, ok := a.(*net.IPNet)
		if !ok || ipNet.IP.To4() == nil || !ipNet.IP.IsGlobalUnicast() {
			continue
		}
		if ipNet.IP.IsPrivate() {
			private = append(private, ipNet.IP.String())
		} else {
			public = append(public, ipNet.IP.String())
		}
	}
	return append(private, public...)
}
