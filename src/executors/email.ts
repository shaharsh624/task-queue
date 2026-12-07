import { createTransport, type Transporter } from "nodemailer";
import { TerminalError } from "../handlers/errors";
import { ExecRun } from "./context";
import { render } from "./template";
import { EmailConfig } from "./validate";

// kind 'email': sends one message over SMTP.
//
// Server: SMTP_URL (default smtp://localhost:1025, the Mailpit container
// in docker-compose) and SMTP_FROM for the default sender. Credentials go
// in the URL (smtps://user:pass@host:465) on the worker, never in a type.
//
// Duplicates. SMTP has no idempotency key, so the ledger does the work:
// the send runs inside ctx.once("email", ...). The ledger row is taken
// BEFORE sending and committed right after, so
//   * two deliveries running at once: the second blocks on the row, then
//     sees it committed and skips the send (no duplicate);
//   * a delivery after a committed send: skipped, same result returned;
//   * a crash in the gap between "server accepted" and "ledger committed"
//     (milliseconds): the row rolls back and the next delivery sends
//     again. That gap can't be closed without the server's help, so email
//     is at-least-once with a very small duplicate window. The stable
//     Message-ID lets a receiving system dedupe even that.
//
// Outcome policy: a permanent SMTP rejection (5xx reply, e.g. "550 no
// such mailbox") is terminal; connection problems and 4xx (try later)
// are retryable.

export interface EmailResult {
  messageId: string;
  accepted: string[];
  rejected: string[];
  response: string;
  replayed: boolean; // true = an earlier delivery already sent it
}

const SMTP_URL = process.env.SMTP_URL ?? "smtp://localhost:1025";
const SMTP_FROM = process.env.SMTP_FROM ?? "Task Queue <taskqueue@localhost>";
let transport: Transporter | null = null;

function getTransport(): Transporter {
  // SMTP options accept `url` alongside explicit settings (the second
  // createTransport argument would be message defaults, not timeouts).
  transport ??= createTransport({
    url: SMTP_URL,
    connectionTimeout: 10_000,
    greetingTimeout: 10_000,
    socketTimeout: 20_000,
  } as never);
  return transport;
}

export async function runEmail(run: ExecRun, config: Record<string, unknown>): Promise<EmailResult> {
  const c = render(config, run.scope) as unknown as EmailConfig;
  // Stable across deliveries, so the receiving side can dedupe too.
  const messageId = `<${run.job.id}.email@taskqueue.local>`;

  const { result, replayed } = await run.ctx.once("email", async () => {
    if (run.ctx.signal.aborted) throw run.ctx.signal.reason;
    try {
      const info = await getTransport().sendMail({
        from: c.from ?? SMTP_FROM,
        to: c.to,
        cc: c.cc,
        bcc: c.bcc,
        replyTo: c.replyTo,
        subject: c.subject,
        text: c.text,
        html: c.html,
        messageId,
      });
      return {
        messageId: info.messageId ?? messageId,
        accepted: (info.accepted ?? []).map(String),
        rejected: (info.rejected ?? []).map(String),
        response: String(info.response ?? ""),
      };
    } catch (err) {
      throw classify(err);
    }
  });
  return { ...result, replayed };
}

function classify(err: unknown): Error {
  const e = err as { responseCode?: number; code?: string; message?: string };
  const msg = `email: ${e.message ?? String(err)}`;
  if (typeof e.responseCode === "number" && e.responseCode >= 500 && e.responseCode < 600) {
    return new TerminalError(msg);
  }
  return new Error(msg);
}
