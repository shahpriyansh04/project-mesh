import { useSyncExternalStore } from "react";

function subscribe(listener: () => void): () => void {
  window.addEventListener("popstate", listener);
  return () => window.removeEventListener("popstate", listener);
}

/** The first path segment names the view. */
export function useRoute(): string {
  return useSyncExternalStore(subscribe, () => location.pathname.split("/")[1] ?? "");
}

/** What follows the view in the path, such as the ID of a task. */
export function useRouteDetail(): string {
  return useSyncExternalStore(subscribe, () => decode(location.pathname.split("/")[2] ?? ""));
}

function decode(segment: string): string {
  try {
    return decodeURIComponent(segment);
  } catch {
    return segment;
  }
}

/** Opens a view like a link does, with the focus on its content. */
export function visit(route: string): void {
  navigate(route);
  document.getElementById("content")?.focus({ preventScroll: true });
}

export function navigate(route: string): void {
  history.pushState(null, "", `/${route}`);
  window.dispatchEvent(new PopStateEvent("popstate"));
  window.scrollTo(0, 0);
}
