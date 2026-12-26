import { createContext, useContext } from "react";

/** Announces the result of an action, visibly and to screen readers. */
export const NoticeContext = createContext<(text: string) => void>(() => undefined);

export const useNotice = (): ((text: string) => void) => useContext(NoticeContext);
