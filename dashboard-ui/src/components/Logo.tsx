/** The brand mark: several sources flowing into one runner. */
export function Logo({ size = 34 }: { size?: number }) {
  // The same drawing is in assets/logo-light.svg and assets/logo-dark.svg.
  return (
    <svg viewBox="0 0 32 32" width={size} height={size} aria-hidden="true">
      <g fill="none" stroke="var(--eb-logo-flow)" strokeWidth="3.6" strokeLinecap="round">
        <path d="M5 7C15 7 13 16 22 16" />
        <path d="M5 16H22" />
        <path d="M5 25C15 25 13 16 22 16" />
      </g>
      <rect x="21.5" y="11.5" width="9" height="9" rx="2" fill="var(--eb-logo-runner)" />
    </svg>
  );
}
