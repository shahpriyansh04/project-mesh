import { useState, type SubmitEvent } from "react";
import { api } from "./api.ts";
import { useAction } from "./hooks.ts";
import { Failure } from "./ui/States.tsx";
import { Wordmark } from "./ui/Wordmark.tsx";

export function Login({ onLogin }: { onLogin: () => void }) {
  const [password, setPassword] = useState("");
  const { busy, error, run } = useAction();

  const submit = (event: SubmitEvent) => {
    event.preventDefault();
    run(async () => {
      await api.login(password);
      onLogin();
    });
  };

  return (
    <main className="alone">
      <form className="login" onSubmit={submit}>
        <Wordmark />
        <h1>Log in to {location.hostname}</h1>
        <p className="hint">Use the dashboard password from this node&rsquo;s config file.</p>
        <div className="field">
          <label htmlFor="password">Password</label>
          <input
            id="password"
            type="password"
            autoComplete="current-password"
            autoFocus
            required
            value={password}
            onChange={(event) => setPassword(event.target.value)}
          />
        </div>
        <Failure error={error} />
        <button type="submit" className="primary" disabled={busy}>
          {busy ? "Checking…" : "Log in"}
        </button>
      </form>
    </main>
  );
}
