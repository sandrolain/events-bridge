export function Sparkline({ values }: { values: number[] }) {
  const max = Math.max(1, ...values);
  const points = values
    .map(
      (value, index) =>
        `${values.length < 2 ? 0 : (index / (values.length - 1)) * 100},${30 - (value / max) * 26}`,
    )
    .join(" ");
  return (
    <svg className="sparkline" viewBox="0 0 100 32" role="img" aria-label="Recent metric samples">
      <polyline points={points} />
    </svg>
  );
}
