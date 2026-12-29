import { type KeyboardEvent, useEffect, useId, useRef, useState } from "react";

import { Icon } from "./Icons";
import { type Choice, type Entry, nameQuality } from "./qualities";

type Props = {
  entries: Entry[];
  choice: Choice;
  /** The size on the screen, or `undefined` if nobody knows it. */
  shown: number | undefined;
  onChoose: (choice: Choice) => void;
};

export function QualityMenu({ entries, choice, shown, onChoose }: Props) {
  const [isOpen, setIsOpen] = useState(false);
  const root = useRef<HTMLDivElement>(null);
  const button = useRef<HTMLButtonElement>(null);
  const id = useId();

  useEffect(() => {
    if (!isOpen) return;
    root.current?.querySelector<HTMLElement>("[aria-checked=true]")?.focus();
    const listening = new AbortController();
    const closeFromOutside = (event: MouseEvent) => {
      if (event.target instanceof Node && root.current?.contains(event.target)) return;
      setIsOpen(false);
      // It was only meant to close the menu, not to pause the video.
      if (event.target instanceof HTMLVideoElement) event.stopPropagation();
    };
    document.addEventListener("click", closeFromOutside, {
      capture: true,
      signal: listening.signal,
    });
    return () => listening.abort();
  }, [isOpen]);

  function close() {
    setIsOpen(false);
    button.current?.focus();
  }

  function onKeyDown(event: KeyboardEvent<HTMLElement>) {
    const items = [...event.currentTarget.querySelectorAll<HTMLElement>("[role=menuitemradio]")];
    const current = items.findIndex((item) => item === document.activeElement);
    const last = items.length - 1;
    const next = {
      ArrowUp: current > 0 ? current - 1 : last,
      ArrowDown: current < last ? current + 1 : 0,
      Home: 0,
      End: last,
    }[event.key];
    if (next !== undefined) {
      items[next]?.focus();
    } else if (event.key === "Escape") {
      close();
    } else if (event.key === "Tab") {
      setIsOpen(false);
      return;
    } else if (!event.key.startsWith("Arrow")) {
      return;
    }
    event.preventDefault();
  }

  const name =
    choice === "auto" && shown !== undefined
      ? `${nameQuality(choice)} · ${nameQuality(shown)}`
      : nameQuality(choice);
  const isComing = typeof choice === "number" && shown !== choice;
  return (
    <div className="quality" ref={root}>
      <button
        ref={button}
        type="button"
        aria-label={`Quality: ${name}`}
        aria-haspopup="menu"
        aria-expanded={isOpen}
        aria-controls={isOpen ? id : undefined}
        onClick={() => setIsOpen(!isOpen)}
      >
        <span className={isComing ? "coming" : undefined}>{name}</span>
        <Icon name="quality" />
      </button>
      {isOpen && (
        <div id={id} role="menu" aria-label="Quality" onKeyDown={onKeyDown}>
          {entries.map(({ choice: offered, hint, isReady }) => (
            <button
              key={offered}
              type="button"
              role="menuitemradio"
              aria-checked={offered === choice}
              aria-disabled={!isReady}
              tabIndex={-1}
              onClick={() => {
                if (!isReady) return;
                onChoose(offered);
                close();
              }}
            >
              <Icon name="check" />
              {nameQuality(offered)}
              {hint && <span>{hint}</span>}
            </button>
          ))}
        </div>
      )}
    </div>
  );
}
