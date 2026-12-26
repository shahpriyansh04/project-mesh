package console

import (
	"image/color"

	"charm.land/huh/v2"
	"charm.land/lipgloss/v2"
)

// theme holds the colors of DESIGN.md. Blue is a request and what is selected,
// violet a protected request, red a failure.
type theme struct {
	ink, soft, strong, accent   lipgloss.Style
	ok, warn, bad               lipgloss.Style
	request, protected          lipgloss.Style
	selected, tab, rule, button lipgloss.Style
}

func newTheme(dark bool) theme {
	pick := lipgloss.LightDark(dark)
	style := func(light, darker string) lipgloss.Style {
		return lipgloss.NewStyle().Foreground(pick(lipgloss.Color(light), lipgloss.Color(darker)))
	}
	accent := style("#2457e6", "#8fb0ff")
	return theme{
		ink: lipgloss.NewStyle(), strong: lipgloss.NewStyle().Bold(true),
		soft: style("#56627f", "#a3aec8"), accent: accent,
		ok: style("#0f8a5f", "#45cf97"), warn: style("#a85a05", "#f3b45a"), bad: style("#cf2740", "#ff7583"),
		request: style("#2457e6", "#6f9bff"), protected: style("#8b46e8", "#c194ff"),
		selected: accent.Bold(true), tab: accent.Bold(true).Underline(true),
		rule:   style("#c9d1e0", "#33405f"),
		button: lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("#ffffff")).Background(lipgloss.Color("#3565ea")),
	}
}

func (t theme) marks(m mark) lipgloss.Style {
	switch m {
	case markFailed:
		return t.bad
	case markProtected:
		return t.protected
	case markRequest, markNone:
	}
	return t.request
}

func (t theme) tone(of tone) lipgloss.Style {
	return [...]lipgloss.Style{toneOK: t.ok, toneWarn: t.warn, toneBad: t.bad, toneIdle: t.soft}[of]
}

// symbol differs per tone in shape, not only in color.
func (t theme) symbol(of tone) string {
	return t.tone(of).Render([...]string{toneOK: "●", toneWarn: "▲", toneBad: "✕", toneIdle: "○"}[of])
}

// formTheme gives the questions the same colors.
func formTheme(dark bool) *huh.Styles {
	t, s := newTheme(dark), huh.ThemeBase(dark)
	border := func(style lipgloss.Style) color.Color { return style.GetForeground() }
	for _, f := range []*huh.FieldStyles{&s.Focused, &s.Blurred} {
		f.Title, f.NoteTitle = t.strong, t.strong
		f.Description = t.soft
		f.ErrorIndicator, f.ErrorMessage = t.bad.SetString(" ✕"), t.bad.SetString(" ✕")
		f.SelectSelector = t.accent.SetString("› ")
		f.SelectedOption = t.accent
		f.TextInput.Prompt, f.TextInput.Cursor = t.accent, t.accent
		f.TextInput.Placeholder = t.soft
		f.FocusedButton = t.button.Padding(0, 2).MarginRight(1)
		f.BlurredButton = t.soft.Padding(0, 2).MarginRight(1)
	}
	s.Focused.Base = s.Focused.Base.BorderForeground(border(t.accent))
	s.Blurred.Title = t.soft
	s.Help.ShortKey, s.Help.ShortDesc, s.Help.ShortSeparator = t.accent, t.soft, t.rule
	s.Group.Title, s.Group.Description = t.strong, t.soft
	return s
}
