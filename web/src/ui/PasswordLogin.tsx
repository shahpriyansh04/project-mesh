import { useId, useState, type ReactNode } from "react";
import { api } from "../api.ts";
import { useMesh } from "../mesh.ts";

interface PasswordLogin {
  /** True while the action needs a password first. */
  asked: boolean;
  /** False while the password is still missing. */
  ready: boolean;
  field: ReactNode;
  /** Call this before the action. It does nothing if no login is needed. */
  login: () => Promise<void>;
}

/** Asks for the dashboard password inside a dialog whose action needs it. */
export function usePasswordLogin(needed: boolean, what: string, autoFocus = false): PasswordLogin {
  const { session, reloadSession } = useMesh();
  const [password, setPassword] = useState("");
  const id = useId();
  const asked = needed && !session.logged_in;
  return {
    asked,
    ready: !asked || password !== "",
    field: asked && (
      <div className="field">
        <label htmlFor={id}>Dashboard password, needed {what}</label>
        <input
          id={id}
          type="password"
          autoComplete="current-password"
          autoFocus={autoFocus}
          value={password}
          onChange={(e) => setPassword(e.target.value)}
        />
      </div>
    ),
    login: async () => {
      if (!asked) return;
      await api.login(password);
      setPassword("");
      await reloadSession();
    },
  };
}
