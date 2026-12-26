import { useCallback, useEffect, useState } from "react";
import { api, setLoginRequiredHandler, type Session } from "./api.ts";
import { Login } from "./Login.tsx";
import { Shell } from "./Shell.tsx";
import { Failure, Loading } from "./ui/States.tsx";

export function App() {
  const [session, setSession] = useState<Session | null>(null);
  const [error, setError] = useState<unknown>(null);

  const load = useCallback(async () => {
    try {
      setSession(await api.session());
      setError(null);
    } catch (failure) {
      setError(failure);
    }
  }, []);

  useEffect(() => {
    // The node knows whether the whole dashboard needs a login or only decisions.
    setLoginRequiredHandler(() => void load());
    void (async () => load())();
  }, [load]);

  if (session?.authenticated) {
    return (
      <Shell
        session={session}
        reloadSession={load}
        {...((session.login_required || session.logged_in) && {
          onLogout: () => (session.login_required ? setSession({ ...session, authenticated: false }) : void load()),
        })}
      />
    );
  }
  if (session) return <Login onLogin={() => void load()} />;
  return (
    <main className="alone">
      {error ? <Failure error={error} onRetry={() => void load()} /> : <Loading what="the dashboard" />}
    </main>
  );
}
