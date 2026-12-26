import type { ReactNode } from "react";

const shapes = {
  overview: (
    <>
      <rect x="3.5" y="3.5" width="7" height="7" rx="1.5" />
      <rect x="13.5" y="3.5" width="7" height="7" rx="1.5" />
      <rect x="3.5" y="13.5" width="7" height="7" rx="1.5" />
      <rect x="13.5" y="13.5" width="7" height="7" rx="1.5" />
    </>
  ),
  traffic: <path d="M4 8h14l-3.5-3.5M20 16H6l3.5 3.5" />,
  tasks: (
    <>
      <path d="M4 6.5l1.7 1.7L8.8 5M4 16.5l1.7 1.7 3.1-3.2" />
      <path d="M12.5 7H20M12.5 17H20" />
    </>
  ),
  protection: (
    <>
      <path d="M12 3.2l7.5 2.6v6c0 4.6-3.2 7.8-7.5 9-4.3-1.2-7.5-4.4-7.5-9v-6z" />
      <path d="M8.8 12l2.3 2.3 4.2-4.6" />
    </>
  ),
  settings: (
    <>
      <path d="M4 7h8.5M18.5 7H20M4 17h1.5M11.5 17H20" />
      <circle cx="15.5" cy="7" r="2.6" />
      <circle cx="8.5" cy="17" r="2.6" />
    </>
  ),
  chevron: <path d="M9 6l6 6-6 6" />,
} satisfies Record<string, ReactNode>;

export type IconName = keyof typeof shapes;

export function Icon({ name }: { name: IconName }) {
  return (
    <svg className="icon" viewBox="0 0 24 24" aria-hidden="true">
      {shapes[name]}
    </svg>
  );
}
