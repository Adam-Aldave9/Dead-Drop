import { useEffect, useRef, useState } from "react";

import { Icon, type IconName } from "./Icons";

const SAY_COPIED_FOR = 2_000;

type Props = {
  /** What the button says, such as "Copy link". */
  label: string;
  link: string;
  /** What the link belongs to, for people who cannot see where the button is. */
  title?: string;
  icon?: IconName;
};

/** Without HTTPS a page cannot copy, except on the machine itself. The link is then shown instead. */
export function CopyLink({ label, link, title, icon }: Props) {
  const [state, setState] = useState<"idle" | "copied" | "shown">("idle");

  useEffect(() => {
    if (state !== "copied") return;
    const timer = window.setTimeout(() => setState("idle"), SAY_COPIED_FOR);
    return () => window.clearTimeout(timer);
  }, [state]);

  async function copy() {
    try {
      await navigator.clipboard.writeText(link);
      setState("copied");
    } catch {
      setState("shown");
    }
  }

  if (state === "shown") return <LinkField label={label} link={link} />;
  return (
    <button
      type="button"
      aria-label={title && state === "idle" ? `${label} of ${title}` : undefined}
      onClick={() => void copy()}
    >
      {icon && <Icon name={state === "copied" ? "check" : icon} />}
      {state === "copied" ? "Copied" : label}
    </button>
  );
}

/** Selected already, so that it can be copied by hand. */
export function LinkField({ label, link }: { label: string; link: string }) {
  const field = useRef<HTMLInputElement>(null);

  useEffect(() => field.current?.select(), []);

  return (
    <input
      ref={field}
      className="link"
      type="text"
      readOnly
      aria-label={label}
      value={link}
      onFocus={({ target }) => target.select()}
    />
  );
}
