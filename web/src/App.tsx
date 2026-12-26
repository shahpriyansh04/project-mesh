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
    setLoginRequiredHandler(() => setSession({ login_required: true, authenticated: false }));
    void (async () => load())();
  }, [load]);

  if (session?.authenticated) {
    return (
      <Shell
        {...(session.login_required && {
          onLogout: () => setSession({ login_required: true, authenticated: false }),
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
