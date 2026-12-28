import { useEffect, useRef, useState } from "react";

type Props = {
  label: string;
  hint: string;
  onChoose: (files: File[]) => void;
};

/** A file can be dropped anywhere on the page, because one that misses would replace the page. */
export function DropField({ label, hint, onChoose }: Props) {
  const [isOver, setIsOver] = useState(false);
  const choose = useRef(onChoose);
  choose.current = onChoose;

  useEffect(() => {
    const listening = new AbortController();
    const { signal } = listening;
    const over = (event: DragEvent) => {
      if (!event.dataTransfer?.types.includes("Files")) return;
      event.preventDefault();
      setIsOver(true);
    };
    window.addEventListener("dragover", over, { signal });
    window.addEventListener(
      "dragleave",
      ({ relatedTarget }) => {
        if (relatedTarget === null) setIsOver(false);
      },
      { signal },
    );
    window.addEventListener(
      "drop",
      (event) => {
        event.preventDefault();
        setIsOver(false);
        const files = [...(event.dataTransfer?.files ?? [])];
        if (files.length > 0) choose.current(files);
      },
      { signal },
    );
    return () => listening.abort();
  }, []);

  return (
    <label className={isOver ? "drop over" : "drop"}>
      <strong>{label}</strong>
      <span>{hint}</span>
      <input
        type="file"
        accept="video/*,.mkv,.avi,.ts,.mov,.m4v,.ogv"
        onChange={({ target }) => {
          if (target.files) choose.current([...target.files]);
          // Otherwise choosing the same file again would do nothing.
          target.value = "";
        }}
      />
    </label>
  );
}
