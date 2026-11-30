/** DataSync mark — source → flow → target on accent tile. */
export function BrandMark({
  size = 28,
  className = "",
  title = "DataSync",
}: {
  size?: number;
  className?: string;
  title?: string;
}) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 64 64"
      fill="none"
      xmlns="http://www.w3.org/2000/svg"
      className={`text-accent ${className}`.trim()}
      role="img"
      aria-label={title}
    >
      <title>{title}</title>
      <rect width="64" height="64" rx="14" fill="currentColor" />
      <rect x="10" y="22" width="14" height="20" rx="3" fill="#ffffff" fillOpacity="0.95" />
      <rect x="13" y="26" width="8" height="2.5" rx="1" fill="currentColor" />
      <rect x="13" y="31" width="8" height="2.5" rx="1" fill="currentColor" />
      <rect x="13" y="36" width="5" height="2.5" rx="1" fill="currentColor" />
      <path
        d="M28 24 L36 32 L28 40"
        stroke="#ffffff"
        strokeWidth="3.2"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
      <path
        d="M35 24 L43 32 L35 40"
        stroke="#ffffff"
        strokeWidth="3.2"
        strokeLinecap="round"
        strokeLinejoin="round"
        opacity="0.55"
      />
      <rect x="44" y="22" width="10" height="20" rx="3" fill="#ffffff" fillOpacity="0.95" />
      <circle cx="49" cy="32" r="2.4" fill="currentColor" />
    </svg>
  );
}
