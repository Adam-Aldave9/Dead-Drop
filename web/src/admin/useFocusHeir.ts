import { type RefObject, useLayoutEffect } from "react";

/**
 * If an element goes away with the focus in it, another one gets the focus. Otherwise, whoever uses
 * the keyboard would start again at the top of the page. `findHeir` must stay the same function.
 */
export function useFocusHeir(
  element: RefObject<HTMLElement | null>,
  findHeir: (leaving: HTMLElement) => HTMLElement | null | undefined,
) {
  useLayoutEffect(() => {
    const leaving = element.current;
    return () => {
      if (leaving?.contains(document.activeElement)) findHeir(leaving)?.focus();
    };
  }, [element, findHeir]);
}
