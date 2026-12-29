import { type KeyboardEvent, type ReactNode, type Ref, useId, useRef } from "react";

type Props = {
  /** What the tabs are about, for people who cannot see them. */
  label: string;
  tabs: { name: string; content: ReactNode }[];
  /** The name of the open tab. If it is gone, the first one is open. */
  open: string;
  onOpen: (name: string) => void;
  /** The content of the open tab. */
  ref?: Ref<HTMLDivElement>;
};

/** A closed tab stays on the page, so that it keeps what was typed or went wrong in it. */
export function Tabs({ label, tabs, open, onOpen, ref }: Props) {
  const current = Math.max(
    0,
    tabs.findIndex(({ name }) => name === open),
  );
  const buttons = useRef<(HTMLButtonElement | null)[]>([]);
  const id = useId();

  function move({ key }: KeyboardEvent) {
    const step = { ArrowLeft: -1, ArrowRight: 1 }[key];
    if (step === undefined) return;
    const next = (current + step + tabs.length) % tabs.length;
    onOpen(tabs[next]?.name ?? open);
    buttons.current[next]?.focus();
  }

  return (
    <div className="tabs">
      <div role="tablist" aria-label={label} onKeyDown={move}>
        {tabs.map(({ name }, number) => (
          <button
            key={name}
            ref={(button) => {
              buttons.current[number] = button;
            }}
            type="button"
            role="tab"
            id={`${id}-tab-${number}`}
            aria-controls={`${id}-panel-${number}`}
            aria-selected={number === current}
            tabIndex={number === current ? 0 : -1}
            onClick={() => onOpen(name)}
          >
            {name}
          </button>
        ))}
      </div>
      {tabs.map(({ name, content }, number) => (
        <div
          key={name}
          ref={number === current ? ref : undefined}
          role="tabpanel"
          id={`${id}-panel-${number}`}
          aria-labelledby={`${id}-tab-${number}`}
          tabIndex={0}
          hidden={number !== current}
        >
          {content}
        </div>
      ))}
    </div>
  );
}
