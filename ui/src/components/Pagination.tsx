import { totalPages } from "@/lib/pagination";

export function Pagination({
  page,
  total,
  pageSize,
  onPageChange,
}: {
  page: number;
  total: number;
  pageSize: number;
  onPageChange: (page: number) => void;
}) {
  const pages = totalPages(total, pageSize);
  const start = total === 0 ? 0 : (page - 1) * pageSize + 1;
  const end = Math.min(page * pageSize, total);

  return (
    <div className="flex flex-wrap items-center justify-between gap-3 px-5 py-3.5">
      <span className="text-[12px] text-foreground-muted">
        {total === 0 ? "0 sources" : `${start}–${end} of ${total}`}
      </span>
      <div className="flex items-center gap-2">
        <button
          type="button"
          className="btn-secondary"
          disabled={page <= 1}
          onClick={() => onPageChange(page - 1)}
        >
          Prev
        </button>
        <span className="min-w-12 text-center font-mono text-[11px] text-foreground-muted">
          {page} / {pages}
        </span>
        <button
          type="button"
          className="btn-secondary"
          disabled={page >= pages}
          onClick={() => onPageChange(page + 1)}
        >
          Next
        </button>
      </div>
    </div>
  );
}
