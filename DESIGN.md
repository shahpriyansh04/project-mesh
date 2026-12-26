---
name: Project Mesh dashboard
description: A dark, precise operator tool that says first whether all is well.
colors:
  ground: "#0c1120"
  panel: "#141b2d"
  raised: "#1e2740"
  ink: "#e8ecf7"
  soft: "#a3aec8"
  line: "#242e47"
  accent: "#8fb0ff"
  action: "#3565ea"
  request: "#6f9bff"
  protected: "#c194ff"
  ok: "#45cf97"
  warn: "#f3b45a"
  bad: "#ff7583"
typography:
  verdict: { fontFamily: Geist, fontSize: 28px, fontWeight: 600, letterSpacing: -0.025em }
  heading: { fontFamily: Geist, fontSize: 15px, fontWeight: 600 }
  body: { fontFamily: Geist, fontSize: 14px, fontWeight: 400, lineHeight: 1.45 }
  figure: { fontFamily: Geist Mono, fontSize: 14px, fontWeight: 500 }
rounded: { control: 7px, card: 11px, dialog: 13px }
spacing: { card-gap: 18px, card-inset: 18px, page: 36px }
---

# Design

The tokens live in `web/src/styles.css`, each as a `light-dark()` pair. Values above are the dark theme, which is the default. Light and system are options.

## Overview

The page opens with one plain sentence about the cluster, then what to do about it, then the proof. `web/src/health.ts` writes that sentence. Change the order of its cases with care: the worst problem must win, and one cause must not be listed as many.

## Colors

- **Blue** is a request, a link or the main action. **Violet** is a protected request. **Red** is a failure or something that is down. **Amber** needs attention. **Green** answers.
- State is never color alone: `Mark` gives every tone its own shape, always beside a word.
- The light at the top edge of the page is the health of the cluster: teal when all is well, amber, or red. Nothing else on the page glows.

## Typography

Geist for words, Geist Mono for addresses, times and measured figures. Both are bundled, since the dashboard makes no outside requests. Labels are sentence case at 13px, above or beside their value.

## Elevation

Three steps: ground, panel, raised control. Panels have a hairline edge and a soft shadow. A panel never sits in another panel; rows inside one are parted by a line.

## Components

- **Rail:** five sections. An amber number is what waits for a person there. Further pages of a section are tabs. Below 860px it becomes a top bar.
- **Request chart (`RequestField`):** one dot per request over the last 60 seconds, response time on a logarithmic scale from 0.1 ms to 1 s. A dashed line and a tint mark when a machine stopped answering.
- **What runs where:** services against machines as columns up to five machines, as a list of copies beyond that. A row opens to its copies and their actions.
- **Map:** each machine with its copies, and the counted requests between them. Up to five machines stand in fixed places with a line for each direction: thicker for more, dots that move only where requests can still go, red with a count once most fail. The lines go around the machines, never through them. More machines become tiles without lines. Beside it, a bar per service shows the share of its requests that each copy got; a striped part went to a copy that is down. A machine that does not report shows "No figures", and the page names it. One that has counted for less than the window, as after a restart, is named beside the switch in quiet text. Without current numbers there is a dash, never the last ones.
- **Tasks:** those that wait for a person stand first, in a card with an amber edge. On the page of a task a dashed amber line parts the turns of its owners. Text from an agent or a tool goes through `Exact`: never as markup or a link, with hidden characters named in an amber box. It is cut in lists and opens on demand. The dialog that asks for approval shows all of it, above the buttons.
- **Buttons:** one filled blue button per view at most. Destructive actions are red only in the dialog that confirms them.

## Terminal

`mesh` in a terminal follows the same order: health sentence, problems, figures, then lists. It uses the same colors and state shapes (● ▲ ✕ ○). The request chart is drawn in Braille dots, 8 to a character. It keeps the terminal's own background, picks the light or dark colors to match it, and must stay usable at 80 by 24.

## Do's and Don'ts

- Say "machine", "answering" and "down". Keep protocol words such as term or snapshot for the details.
- Say what a figure covers. On the overview the requests are those that entered through one machine, and are sampled under load. On the map they are counted, on all machines that report. A share of requests is not CPU load.
- Motion only shows state: the chart slides with time, dots on the map follow the requests, a chevron turns. All of it stops for reduced motion.
- No smoothed area charts, no grid of equal metric cards, no gradient text.
