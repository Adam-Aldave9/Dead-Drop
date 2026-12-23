type Props = { reason: string; onRetry: () => void };

export function Problem({ reason, onRetry }: Props) {
  return (
    <div className="message" role="alert">
      <p>{reason}</p>
      <button type="button" onClick={onRetry}>
        Try again
      </button>
    </div>
  );
}
