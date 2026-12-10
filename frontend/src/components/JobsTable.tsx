import { Fragment, useState } from "react";
import { useCan } from "../auth";
import { STATUS_LABEL, relative, shortId } from "../format";
import type { Job } from "../types";
import { JobHistory } from "./JobHistory";

export function JobsTable({
  jobs,
  now,
  busyIds,
  onCancel,
  onRetry,
}: {
  jobs: Job[];
  now: number;
  busyIds: Set<string>;
  onCancel: (id: string) => void;
  onRetry: (id: string) => void;
}) {
  const [expanded, setExpanded] = useState<string | null>(null);
  const canAct = useCan()("operator");

  if (jobs.length === 0) {
    return <div className="empty">No jobs match this filter.</div>;
  }

  return (
    <div className="table-wrap">
      <table className="jobs">
        <thead>
          <tr>
            <th>ID</th>
            <th>Type</th>
            <th>Status</th>
            <th className="num">Priority</th>
            <th className="num">Attempts</th>
            <th>Run at</th>
            <th>Created</th>
            <th className="actions-col" aria-label="Actions" />
          </tr>
        </thead>
        <tbody>
          {jobs.map((job) => {
            const isOpen = expanded === job.id;
            const busy = busyIds.has(job.id);
            return (
              <Fragment key={job.id}>
                <tr
                  className={`row ${isOpen ? "is-open" : ""}`}
                  onClick={() => setExpanded(isOpen ? null : job.id)}
                >
                  <td className="mono" title={job.id}>
                    {shortId(job.id)}
                  </td>
                  <td className="type">
                    {job.jobType}
                    {job.partitionKey && (
                      <span className="partition" title={`partition ${job.partitionKey}, #${job.partitionSeq}`}>
                        {job.partitionKey}
                      </span>
                    )}
                  </td>
                  <td>
                    <span className="badge" data-status={job.status}>
                      {STATUS_LABEL[job.status]}
                    </span>
                  </td>
                  <td className="num">{job.priority}</td>
                  <td className="num">
                    {job.attempts}/{job.maxAttempts}
                  </td>
                  <td title={job.runAt}>{relative(job.runAt, now)}</td>
                  <td title={job.createdAt}>{relative(job.createdAt, now)}</td>
                  <td className="actions-col" onClick={(e) => e.stopPropagation()}>
                    {canAct && job.status === "pending" && (
                      <button className="btn btn-small" disabled={busy} onClick={() => onCancel(job.id)}>
                        Cancel
                      </button>
                    )}
                    {canAct && job.status === "dead_letter" && (
                      <button className="btn btn-small btn-primary" disabled={busy} onClick={() => onRetry(job.id)}>
                        Retry
                      </button>
                    )}
                  </td>
                </tr>
                {isOpen && (
                  <tr className="detail-row">
                    <td colSpan={8}>
                      <JobDetail job={job} now={now} />
                    </td>
                  </tr>
                )}
              </Fragment>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

function JobDetail({ job, now }: { job: Job; now: number }) {
  return (
    <div className="detail">
      <dl>
        <dt>ID</dt>
        <dd className="mono">{job.id}</dd>
        <dt>Idempotency key</dt>
        <dd className="mono">{job.idempotencyKey ?? "—"}</dd>
        <dt>Partition</dt>
        <dd className="mono">{job.partitionKey ? `${job.partitionKey} · #${job.partitionSeq}` : "—"}</dd>
        <dt>Claimed by</dt>
        <dd className="mono">{job.claimedBy ?? "—"}</dd>
        {/* Only meaningful while a worker holds it; a finished job may still carry the last lease. */}
        {job.status === "claimed" && (
          <>
            <dt>Lease expires</dt>
            <dd>{relative(job.leaseExpiresAt, now)}</dd>
          </>
        )}
        <dt>Updated</dt>
        <dd>{relative(job.updatedAt, now)}</dd>
        {job.parentJobId && (
          <>
            <dt>Created by</dt>
            <dd className="mono" title={job.parentJobId}>
              job {shortId(job.parentJobId)} (fanout)
            </dd>
          </>
        )}
        {job.lastError && (
          <>
            <dt>Last error</dt>
            <dd className="error-text">{job.lastError}</dd>
          </>
        )}
      </dl>
      <div>
        <div className="detail-label">Payload</div>
        <pre className="payload">{JSON.stringify(job.payload, null, 2)}</pre>
        {job.result !== null && job.result !== undefined && (
          <>
            <div className="detail-label result-label">Result</div>
            <pre className="payload result">{JSON.stringify(job.result, null, 2)}</pre>
          </>
        )}
      </div>
      <div className="detail-history">
        <div className="detail-label">History</div>
        <JobHistory jobId={job.id} version={job.updatedAt} />
      </div>
    </div>
  );
}
