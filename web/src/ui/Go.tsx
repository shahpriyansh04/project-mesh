import type { AriaAttributes, MouseEvent, ReactNode } from "react";
import { visit } from "../router.ts";

interface Props {
  to: string;
  className?: string;
  current?: AriaAttributes["aria-current"];
  children: ReactNode;
}

/** A link to a view. Modified clicks keep the browser's own meaning. */
export function Go({ to, className, current, children }: Props) {
  const follow = (event: MouseEvent) => {
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    visit(to);
  };
  return (
    <a href={`/${to}`} className={className} aria-current={current} onClick={follow}>
      {children}
    </a>
  );
}
