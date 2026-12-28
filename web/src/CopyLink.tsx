import { useEffect, useRef, useState } from "react";

type Props = {
  /** What the button says, such as "Copy link". */
  label: string;
  link: string;
  /** What the link belongs to, for people who cannot see where the button is. */
  title?: string;
};

/** Without HTTPS a page cannot copy, except on the machine itself. The link is then shown instead. */
export function CopyLink({ label, link, title }: Props) {
  const [state, setState] = useState<"idle" | "copied" | "shown">("idle");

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
      onBlur={() => setState("idle")}
    >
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
