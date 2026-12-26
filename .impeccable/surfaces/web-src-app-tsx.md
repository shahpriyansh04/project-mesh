---
version: 1
slug: "web-src-app-tsx"
primary_target: "web/src/App.tsx"
related_targets: []
---

# Dashboard (web/src)

Scope: the whole dashboard, all views. Mode: Operate. Audience: a developer with a few laptops running one small cluster, at a desk, often in the evening. Dark is the default by the owner's choice; light and system are options.
Job: say in one glance whether all is well, and what to fix if not. The owner found the old one plain, hard to understand, spread over too many pages and static. Rejected on the way: signal flags, traffic streams and flat saturated ink (loud or flat color, big plain shapes, not technical enough).
Constraints: the API contract, every existing action, WCAG AA, any number of machines and services, no external requests, strict CSP.

## Direction contract

- **THESIS:** A precise operator tool that opens with a plain sentence about the cluster's health and proves it with every single request. Refuses the grid of equal metric cards and the smoothed area chart.
- **OWN-WORLD:** Deep navy ground, slightly raised panels with hairline edges and soft shadows, Geist with Geist Mono for figures. Blue is a request and an action, violet a protected request, red a failure. A soft light at the top edge takes the color of the cluster's health: teal, amber or red.
- **STORY:** The visitor reads the verdict, acts on the listed problem, sees in the dots when a machine stopped and that the others carry on, then finds which copy runs where.
- **FIRST VIEWPORT:** Quiet rail left with four sections. Verdict at 28px with its remedy and "Add a machine" at the right; one strip of five readings; one row per machine with name, state, a live 60 second dot chart on a logarithmic scale and three figures; "What runs where" begins below.
- **FORM:** Owner-directed at the finish level of Stripe's product UI, on the layout approved earlier; chosen as sketch 6 after a taste interview. Signature move: one dot per request, sliding with time, that stops at a dashed line when a machine dies.
- **FINISH:** "unreviewed and undocumented is unfinished; this build ends with the finish review, the verdict, DESIGN.md, and every shipping raster carrying its provenance"
