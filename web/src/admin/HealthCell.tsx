import type { Health } from "./api";

const HEALTH = {
  responding: { mark: "●", text: "Responding" },
  not_responding: { mark: "✕", text: "Not responding" },
  down: { mark: "✕", text: "Down" },
  unknown: { mark: "○", text: "Unknown" },
} as const;

export function HealthCell({ health }: { health: Health }) {
  const { mark, text } = HEALTH[health];
  return (
    <td className={`health ${health}`}>
      <span aria-hidden="true">{mark}</span> {text}
    </td>
  );
}
