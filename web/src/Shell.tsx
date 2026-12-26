import { useCallback, useEffect, useRef, useState, type ComponentType, type MouseEvent } from "react";
import { api, type Idempotency, type Snapshot } from "./api.ts";
import { Feed, useFeed, type FeedState } from "./feed.ts";
import { formatClock, needsOperator, plural, quorumOf, routableCount } from "./format.ts";
import { useNow, useResource } from "./hooks.ts";
import { MeshContext } from "./mesh.ts";
import { navigate, useRoute } from "./router.ts";
import { useTheme, type Theme } from "./theme.ts";
import { Mark, type Tone } from "./ui/Mark.tsx";
import { NoticeContext } from "./ui/Notice.tsx";
import { Loading } from "./ui/States.tsx";
import { Wordmark } from "./ui/Wordmark.tsx";
import { ConfigView } from "./views/Config.tsx";
import { EndpointCheckView } from "./views/EndpointCheck.tsx";
import { EventsView } from "./views/Events.tsx";
import { FaultsView } from "./views/Faults.tsx";
import { IdempotencyView } from "./views/Idempotency.tsx";
import { NodesView } from "./views/Nodes.tsx";
import { RequestsView } from "./views/Requests.tsx";
import { RulesView } from "./views/Rules.tsx";
import { ServicesView } from "./views/Services.tsx";

interface Route {
  path: string;
  title: string;
  view: ComponentType;
}

const routes: Route[] = [
  { path: "nodes", title: "Nodes", view: NodesView },
  { path: "services", title: "Services", view: ServicesView },
  { path: "requests", title: "Requests", view: RequestsView },
  { path: "events", title: "Events", view: EventsView },
  { path: "idempotency", title: "Idempotency", view: IdempotencyView },
  { path: "rules", title: "Rules", view: RulesView },
  { path: "check", title: "Endpoint check", view: EndpointCheckView },
  { path: "config", title: "Config file", view: ConfigView },
];
const faultsRoute: Route = { path: "faults", title: "Faults", view: FaultsView };
const idempotencyInterval = 5000;

export function Shell({ onLogout }: { onLogout?: () => void }) {
  const [feed] = useState(() => new Feed());
  const state = useFeed(feed);
  const idempotency = useResource(api.idempotency, idempotencyInterval);
  const [notice, notify] = useTimedNotice();

  useEffect(() => {
    feed.connect();
    return () => feed.close();
  }, [feed]);

  const { snapshot } = state;
  const available = snapshot?.status.faults_enabled ? [...routes, faultsRoute] : routes;
  const wanted = useRoute();
  const route = available.find((r) => r.path === wanted) ?? routes[0];

  useEffect(() => {
    document.title = `${route?.title ?? "Nodes"} · ${snapshot?.status.name ?? "Mesh"}`;
  }, [route, snapshot?.status.name]);

  if (!route) return null;
  return (
    <NoticeContext value={notify}>
      <a className="skip" href="#content">
        Skip to content
      </a>
      <Faceplate state={state} />
      <Banner state={state} onReconnect={feed.connect} />
      <div className="frame">
        <Sidebar
          routes={available}
          current={route}
          issues={snapshot ? findIssues(snapshot, idempotency.data) : {}}
          {...(onLogout && { onLogout })}
        />
        <main id="content" tabIndex={-1}>
          {snapshot ? (
            <MeshContext value={{ ...snapshot, feed: state, idempotency }}>
              <route.view />
            </MeshContext>
          ) : (
            <Loading what="the cluster state" />
          )}
        </main>
      </div>
      <div className="notice" role="status">
        {notice && <p>{notice}</p>}
      </div>
    </NoticeContext>
  );
}

function useTimedNotice(): [string, (text: string) => void] {
  const [text, setText] = useState("");
  const timer = useRef(0);
  const notify = useCallback((next: string) => {
    clearTimeout(timer.current);
    setText(next);
    timer.current = window.setTimeout(() => setText(""), 6000);
  }, []);
  return [text, notify];
}

/** Short texts for the menu that say where attention is needed. */
function findIssues({ nodes, services }: Snapshot, idempotency: Idempotency | null): Record<string, string> {
  const notAlive = nodes.filter((n) => n.liveness !== "alive").length;
  const unreachable = services.filter((s) => routableCount(s) === 0).length;
  const unknown = idempotency?.open.filter(needsOperator).length ?? 0;
  return {
    ...(notAlive > 0 && { nodes: `${notAlive} down` }),
    ...(unreachable > 0 && { services: `${unreachable} down` }),
    ...(unknown > 0 && { idempotency: `${unknown} unknown` }),
  };
}

function Faceplate({ state }: { state: FeedState }) {
  const { snapshot, connection } = state;
  const readings: { label: string; value: string; tone: Tone; state: string }[] = [];
  if (snapshot) {
    const { status, nodes } = snapshot;
    const quorum = quorumOf(status, nodes);
    const leader = nodes.find((n) => n.id === status.leader_id);
    readings.push(
      {
        label: "Leader",
        value: status.has_leader ? (leader?.name ?? status.leader_id) : "none",
        tone: status.has_leader ? "ok" : "bad",
        state: status.has_leader ? `term ${status.term}` : `electing, term ${status.term}`,
      },
      {
        label: "Voters up",
        value: `${quorum.up} of ${quorum.voters}`,
        tone: quorum.spare < 0 ? "bad" : quorum.spare === 0 ? "warn" : "ok",
        state: quorum.spare < 0 ? "majority lost" : quorum.spare === 0 ? "no spare" : `can lose ${quorum.spare}`,
      },
    );
  }
  const live = connection === "live";
  const stale = connection === "lost";
  readings.push({
    label: "Live feed",
    value: live ? "live" : connection,
    tone: live ? "ok" : connection === "lost" ? "bad" : "idle",
    state: snapshot ? `from ${snapshot.status.name}` : "waiting",
  });

  return (
    <header className="faceplate">
      <Wordmark />
      <dl>
        {readings.map((reading) => (
          <div key={reading.label}>
            <dt>{reading.label}</dt>
            <dd>
              <strong>{reading.value}</strong>
              <Mark tone={stale && reading.tone !== "bad" ? "idle" : reading.tone}>{reading.state}</Mark>
            </dd>
          </div>
        ))}
      </dl>
    </header>
  );
}

function Banner({ state, onReconnect }: { state: FeedState; onReconnect: () => void }) {
  const now = useNow();
  if (state.connection === "lost") {
    const seconds = Math.max(0, Math.ceil((state.retryAt - now) / 1000));
    return (
      <div className="banner" role="alert">
        <p>
          <strong>The live feed is lost.</strong>{" "}
          {state.snapshot && `You see the state from ${formatClock(state.updatedAt)}. `}
          <span aria-hidden="true">{seconds > 0 ? `Next try in ${seconds} s.` : "Trying now…"}</span>
        </p>
        <button type="button" onClick={onReconnect}>
          Reconnect now
        </button>
      </div>
    );
  }
  if (state.snapshot && !state.snapshot.status.has_leader) {
    const { needed } = quorumOf(state.snapshot.status, state.snapshot.nodes);
    return (
      <div className="banner" role="alert">
        <p>
          <strong>The cluster has no leader.</strong> Protected requests and changes are refused until{" "}
          {plural(needed, "voter")} can reach each other and elect one.
        </p>
      </div>
    );
  }
  return null;
}

interface SidebarProps {
  routes: Route[];
  current: Route;
  issues: Record<string, string>;
  onLogout?: () => void;
}

function Sidebar({ routes, current, issues, onLogout }: SidebarProps) {
  const [open, setOpen] = useState(false);
  const [theme, setTheme] = useTheme();
  const alerts = Object.keys(issues).length;

  const follow = (event: MouseEvent, path: string) => {
    setOpen(false);
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    navigate(path);
    document.getElementById("content")?.focus({ preventScroll: true });
  };

  return (
    <div className="sidebar">
      <button type="button" className="menu" aria-expanded={open} aria-controls="views" onClick={() => setOpen(!open)}>
        <span>{current.title}</span>
        <span>{open ? "Close menu" : alerts > 0 ? `${plural(alerts, "alert")} · Menu` : "Menu"}</span>
      </button>
      <div id="views" className={open ? "views open" : "views"}>
        <nav aria-label="Views">
          <ul>
            {routes.map((route) => (
              <li key={route.path}>
                <a
                  href={`/${route.path}`}
                  aria-current={route === current ? "page" : undefined}
                  onClick={(event) => follow(event, route.path)}
                >
                  {route.title}
                  {issues[route.path] && <small>{issues[route.path]}</small>}
                </a>
              </li>
            ))}
          </ul>
        </nav>
        <div className="prefs">
          <label>
            Theme
            <select value={theme} onChange={(event) => setTheme(event.target.value as Theme)}>
              <option value="system">System</option>
              <option value="light">Light</option>
              <option value="dark">Dark</option>
            </select>
          </label>
          {onLogout && (
            <button type="button" onClick={() => void api.logout().finally(onLogout)}>
              Log out
            </button>
          )}
        </div>
      </div>
    </div>
  );
}
