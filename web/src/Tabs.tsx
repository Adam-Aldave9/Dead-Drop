import { type KeyboardEvent, type ReactNode, useId, useRef, useState } from "react";

type Props = {
  /** What the tabs are about, for people who cannot see them. */
  label: string;
  tabs: { name: string; content: ReactNode }[];
};

export function Tabs({ label, tabs }: Props) {
  const [chosen, setChosen] = useState(0);
  // The chosen tab can be gone by now.
  const open = chosen < tabs.length ? chosen : 0;
  const buttons = useRef<(HTMLButtonElement | null)[]>([]);
  const id = useId();

  function move({ key }: KeyboardEvent) {
    const step = { ArrowLeft: -1, ArrowRight: 1 }[key];
    if (step === undefined) return;
    const next = (open + step + tabs.length) % tabs.length;
    setChosen(next);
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
            aria-controls={`${id}-panel`}
            aria-selected={number === open}
            tabIndex={number === open ? 0 : -1}
            onClick={() => setChosen(number)}
          >
            {name}
          </button>
        ))}
      </div>
      <div role="tabpanel" id={`${id}-panel`} aria-labelledby={`${id}-tab-${open}`}>
        {tabs[open]?.content}
      </div>
    </div>
  );
}
