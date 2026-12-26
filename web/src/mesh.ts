import { createContext, useContext } from "react";
import type { Idempotency, Session, Snapshot } from "./api.ts";
import type { FeedState } from "./feed.ts";
import type { Resource } from "./hooks.ts";

export interface Mesh extends Snapshot {
  feed: FeedState;
  idempotency: Resource<Idempotency>;
  session: Session;
  /** Asks the node again, for example after a login. */
  reloadSession: () => Promise<void>;
}

export const MeshContext = createContext<Mesh | null>(null);

/** The current cluster state. Views are rendered only once it is known. */
export function useMesh(): Mesh {
  const mesh = useContext(MeshContext);
  if (!mesh) throw new Error("useMesh is used outside of the shell");
  return mesh;
}
