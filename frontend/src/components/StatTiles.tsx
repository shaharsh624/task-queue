import { STATUS_LABEL } from "../format";
import { JOB_STATUSES, type JobStats, type JobStatus } from "../types";

// Status counts that double as the list filter: clicking a tile
// filters the table to that status, clicking it again (or "All")
// clears the filter.
export function StatTiles({
  stats,
  selected,
  onSelect,
}: {
  stats: JobStats | null;
  selected: JobStatus | undefined;
  onSelect: (s: JobStatus | undefined) => void;
}) {
  const total = stats ? JOB_STATUSES.reduce((sum, s) => sum + stats[s], 0) : null;

  return (
    <div className="tiles" role="tablist" aria-label="Filter by status">
      <button
        role="tab"
        aria-selected={selected === undefined}
        className={`tile tile-all ${selected === undefined ? "is-selected" : ""}`}
        onClick={() => onSelect(undefined)}
      >
        <span className="tile-label">All jobs</span>
        <span className="tile-count">{total ?? "–"}</span>
      </button>
      {JOB_STATUSES.map((s) => (
        <button
          key={s}
          role="tab"
          aria-selected={selected === s}
          className={`tile ${selected === s ? "is-selected" : ""}`}
          data-status={s}
          onClick={() => onSelect(selected === s ? undefined : s)}
        >
          <span className="tile-label">
            <span className="dot" data-status={s} />
            {STATUS_LABEL[s]}
          </span>
          <span className="tile-count">{stats ? stats[s] : "–"}</span>
        </button>
      ))}
    </div>
  );
}
