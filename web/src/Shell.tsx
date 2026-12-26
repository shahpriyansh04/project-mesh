import { useCallback, useEffect, useRef, useState, type ComponentType } from "react";
import { api, type Session } from "./api.ts";
import { Feed, useFeed, type FeedState } from "./feed.ts";
import { formatClock, needsOperator, plural, quorumOf } from "./format.ts";
import { assess } from "./health.ts";
import { useNow, useResource } from "./hooks.ts";
import { MeshContext } from "./mesh.ts";
import { waitingCount } from "./tasks.ts";
import { useRoute } from "./router.ts";
import { useTheme, type Theme } from "./theme.ts";
import { Go } from "./ui/Go.tsx";
import { Icon, type IconName } from "./ui/Icon.tsx";
import { Mark } from "./ui/Mark.tsx";
import { NoticeContext } from "./ui/Notice.tsx";
import { Loading } from "./ui/States.tsx";
import { Wordmark } from "./ui/Wordmark.tsx";
import { ConfigView } from "./views/Config.tsx";
import { EndpointCheckView } from "./views/EndpointCheck.tsx";
import { EventsView } from "./views/Events.tsx";
import { FaultsView } from "./views/Faults.tsx";
import { IdempotencyView } from "./views/Idempotency.tsx";
import { MapView } from "./views/Map.tsx";
import { OverviewView } from "./views/Overview.tsx";
import { RequestsView } from "./views/Requests.tsx";
import { RulesView } from "./views/Rules.tsx";
import { TasksView } from "./views/Tasks.tsx";

interface Route {
  path: string;
  title: string;
  view: ComponentType;
}

interface Section {
  title: string;
  icon: IconName;
  /** The first one opens with the section; several are shown as tabs. */
  routes: [Route, ...Route[]];
}

const overview: Section = {
  title: "Overview",
  icon: "overview",
  routes: [
    { path: "", title: "Overview", view: OverviewView },
    { path: "map", title: "Map", view: MapView },
  ],
};
const sections: Section[] = [
  overview,
  { title: "Tasks", icon: "tasks", routes: [{ path: "tasks", title: "Agent tasks", view: TasksView }] },
  {
    title: "Traffic",
    icon: "traffic",
    routes: [
      { path: "requests", title: "Requests", view: RequestsView },
      { path: "events", title: "Events", view: EventsView },
    ],
  },
  {
    title: "Protection",
    icon: "protection",
    routes: [
      { path: "idempotency", title: "Unclear outcomes", view: IdempotencyView },
      { path: "rules", title: "Rules", view: RulesView },
      { path: "check", title: "Endpoint check", view: EndpointCheckView },
    ],
  },
  { title: "Settings", icon: "settings", routes: [{ path: "config", title: "Config file", view: ConfigView }] },
];
const faultsRoute: Route = { path: "faults", title: "Faults", view: FaultsView };
const idempotencyInterval = 5000;

function sectionsFor(faults: boolean): Section[] {
  if (!faults) return sections;
  return sections.map((s) => (s.title === "Settings" ? { ...s, routes: [...s.routes, faultsRoute] } : s));
}

interface ShellProps {
  session: Session;
  reloadSession: () => Promise<void>;
  onLogout?: () => void;
}

export function Shell({ session, reloadSession, onLogout }: ShellProps) {
  const [feed] = useState(() => new Feed());
  const state = useFeed(feed);
  const idempotency = useResource(api.idempotency, idempotencyInterval);
  const [notice, notify] = useTimedNotice();

  useEffect(() => {
    feed.connect();
    return () => feed.close();
  }, [feed]);

  const { snapshot } = state;
  const wanted = useRoute();
  const available = sectionsFor(snapshot?.status.faults_enabled ?? false);
  // Unknown paths, and those of the former Nodes and Services views, open the overview.
  const section = available.find((s) => s.routes.some((r) => r.path === wanted)) ?? overview;
  const route = section.routes.find((r) => r.path === wanted) ?? section.routes[0];

  useEffect(() => {
    document.title = `${route.title} · ${snapshot?.status.name ?? "Project Mesh"}`;
  }, [route.title, snapshot?.status.name]);

  const tone = snapshot && state.connection === "live" ? assess(snapshot, idempotency.data?.open ?? []).tone : "idle";
  const unclear = idempotency.data?.open.filter(needsOperator).length ?? 0;
  /** What each section has for a person to decide. */
  const todo: Record<string, number> = { Protection: unclear, Tasks: snapshot ? waitingCount(snapshot.task_counts) : 0 };

  return (
    <NoticeContext value={notify}>
      <a className="skip" href="#content">
        Skip to content
      </a>
      <div className={`shell light-${tone}`}>
        <header className="rail">
          <Wordmark />
          <nav aria-label="Sections">
            <ul>
              {available.map((s) => (
                <li key={s.title}>
                  <Go to={s.routes[0].path} current={s === section ? "page" : undefined}>
                    <Icon name={s.icon} />
                    <span>{s.title}</span>
                    {(todo[s.title] ?? 0) > 0 && (
                      <small>
                        {todo[s.title]} <span className="hidden">to decide</span>
                      </small>
                    )}
                  </Go>
                </li>
              ))}
            </ul>
          </nav>
          <Preferences state={state} {...(onLogout && { onLogout })} />
        </header>
        <div className="page">
          <Banner state={state} onReconnect={feed.connect} overview={section === overview} />
          {section.routes.length > 1 && (
            <nav className="tabs" aria-label={section.title}>
              {section.routes.map((r) => (
                <Go key={r.path} to={r.path} current={r === route ? "page" : undefined}>
                  {r.title}
                </Go>
              ))}
            </nav>
          )}
          <main id="content" tabIndex={-1}>
            {snapshot ? (
              <MeshContext value={{ ...snapshot, feed: state, idempotency, session, reloadSession }}>
                <route.view />
              </MeshContext>
            ) : (
              <Loading what="the cluster state" />
            )}
          </main>
        </div>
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

interface BannerProps {
  state: FeedState;
  onReconnect: () => void;
  /** The pages of the overview say in their headline that there is no leader. */
  overview: boolean;
}

function Banner({ state, onReconnect, overview }: BannerProps) {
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
  if (!overview && state.snapshot && !state.snapshot.status.has_leader) {
    const { needed } = quorumOf(state.snapshot.status, state.snapshot.nodes);
    return (
      <div className="banner" role="alert">
        <p>
          <strong>The cluster has no leader.</strong> Protected requests and changes are refused until{" "}
          {plural(needed, "voting machine")} can reach each other and elect one.
        </p>
      </div>
    );
  }
  return null;
}

function Preferences({ state, onLogout }: { state: FeedState; onLogout?: () => void }) {
  const [theme, setTheme] = useTheme();
  const { connection, snapshot } = state;
  const link = { live: "Live", connecting: "Connecting", lost: "Not live" }[connection];
  return (
    <div className="prefs">
      <p>
        <Mark tone={connection === "live" ? "ok" : connection === "lost" ? "bad" : "idle"}>{link}</Mark>
        {snapshot && <span className="soft">Seen from {snapshot.status.name}</span>}
      </p>
      <label>
        <span>Theme</span>
        <select value={theme} onChange={(event) => setTheme(event.target.value as Theme)}>
          <option value="dark">Dark</option>
          <option value="light">Light</option>
          <option value="system">System</option>
        </select>
      </label>
      {onLogout && (
        <button type="button" onClick={() => void api.logout().finally(onLogout)}>
          Log out
        </button>
      )}
    </div>
  );
}
