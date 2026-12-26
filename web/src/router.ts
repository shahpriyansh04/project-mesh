import { useSyncExternalStore } from "react";

function subscribe(listener: () => void): () => void {
  window.addEventListener("popstate", listener);
  return () => window.removeEventListener("popstate", listener);
}

/** The first path segment names the view. */
export function useRoute(): string {
  return useSyncExternalStore(subscribe, () => location.pathname.split("/")[1] ?? "");
}

export function navigate(route: string): void {
  history.pushState(null, "", `/${route}`);
  window.dispatchEvent(new PopStateEvent("popstate"));
  window.scrollTo(0, 0);
}
