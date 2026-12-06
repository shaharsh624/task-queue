import { useState, type FormEvent } from "react";
import { api } from "../api";

// Enqueue one job or a batch. The batch count exists for demos: drop
// 50 jobs in, then watch workers drain them. With an idempotency key
// set, a batch collapses to a single job, which is the idempotency
// contract visible in the UI.
export function EnqueueForm({ onEnqueued }: { onEnqueued: (msg: string) => void }) {
  const [jobType, setJobType] = useState("email.send");
  const [payload, setPayload] = useState('{\n  "to": "user@example.com"\n}');
  const [priority, setPriority] = useState(0);
  const [maxAttempts, setMaxAttempts] = useState(5);
  const [idempotencyKey, setIdempotencyKey] = useState("");
  const [partitionKey, setPartitionKey] = useState("");
  const [count, setCount] = useState(1);
  const [delaySec, setDelaySec] = useState(0);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  let payloadError: string | null = null;
  let parsedPayload: unknown;
  try {
    parsedPayload = JSON.parse(payload);
  } catch (e) {
    payloadError = (e as Error).message;
  }

  async function submit(e: FormEvent) {
    e.preventDefault();
    if (payloadError) return;
    setSubmitting(true);
    setError(null);
    try {
      const jobs = await Promise.all(
        Array.from({ length: count }, () =>
          api.enqueue({
            jobType,
            payload: parsedPayload,
            priority,
            maxAttempts,
            idempotencyKey: idempotencyKey || undefined,
            partitionKey: partitionKey || undefined,
            delayMs: delaySec > 0 ? Math.round(delaySec * 1000) : undefined,
          })
        )
      );
      const unique = new Set(jobs.map((j) => j.id)).size;
      const when = delaySec > 0 ? ` (runs in ${delaySec}s)` : "";
      const serial = partitionKey && unique > 1 ? `, one at a time in partition ${partitionKey}` : "";
      onEnqueued(
        unique === jobs.length
          ? `Enqueued ${unique} job${unique === 1 ? "" : "s"}${when}${serial}`
          : `Sent ${jobs.length} requests → ${unique} job (idempotency key deduplicated)`
      );
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <form className="card enqueue" onSubmit={submit}>
      <h2>Enqueue</h2>
      <label>
        Job type
        <input value={jobType} onChange={(e) => setJobType(e.target.value)} required maxLength={200} />
      </label>
      <label>
        Payload (JSON)
        <textarea
          value={payload}
          onChange={(e) => setPayload(e.target.value)}
          rows={5}
          spellCheck={false}
          aria-invalid={payloadError !== null}
          className="mono"
        />
        {payloadError && <span className="field-error">{payloadError}</span>}
      </label>
      <div className="row-fields two">
        <label>
          Priority
          <input type="number" step={1} value={priority} onChange={(e) => setPriority(Number(e.target.value))} />
        </label>
        <label>
          Max attempts
          <input
            type="number"
            min={1}
            max={100}
            step={1}
            value={maxAttempts}
            onChange={(e) => setMaxAttempts(Number(e.target.value))}
          />
        </label>
        <label>
          Count
          <input
            type="number"
            min={1}
            max={100}
            step={1}
            value={count}
            onChange={(e) => setCount(Math.max(1, Math.min(100, Number(e.target.value) || 1)))}
          />
        </label>
        <label>
          Delay (s)
          <input
            type="number"
            min={0}
            step={1}
            value={delaySec}
            onChange={(e) => setDelaySec(Math.max(0, Number(e.target.value) || 0))}
          />
        </label>
      </div>
      <label>
        Idempotency key <span className="hint">(optional)</span>
        <input value={idempotencyKey} onChange={(e) => setIdempotencyKey(e.target.value)} maxLength={200} />
      </label>
      <label>
        Partition key <span className="hint">(optional: same key = one at a time, in order)</span>
        <input
          value={partitionKey}
          onChange={(e) => setPartitionKey(e.target.value)}
          maxLength={200}
          placeholder="e.g. account:42"
        />
      </label>
      {error && <div className="field-error">{error}</div>}
      <button className="btn btn-primary" type="submit" disabled={submitting || payloadError !== null}>
        {submitting ? "Enqueuing…" : count > 1 ? `Enqueue ${count} jobs` : "Enqueue job"}
      </button>
    </form>
  );
}
