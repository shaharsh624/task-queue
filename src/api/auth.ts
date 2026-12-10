import { createHash, randomBytes } from "crypto";
import type { NextFunction, Request, RequestHandler, Response } from "express";
import { ApiKey, ApiRole, roleAtLeast } from "../job/types";
import { Store } from "../store/store";

// Authentication for the API (Phase 10).
//
// Every request except GET /api/health must carry
//   Authorization: Bearer tq_<43 base64url chars>
// The key is looked up by its SHA-256 (the store never holds a plaintext
// key) on every request, so revoking takes effect immediately. One
// indexed lookup per request is cheap next to what each route does.
//
// Not accepted anywhere else (no ?key= query parameter, no cookie): URLs
// end up in logs and browser history, and a cookie would need CSRF
// protection. A bearer header can only be sent by code that holds the
// key, so cross-site requests can't ride on it.
//
// Authorization is per route: each one declares the least role it needs
// (see app.ts), and requireRole() turns a too-weak key into a 403.

const KEY_PREFIX = "tq_";
const KEY_RE = /^tq_[A-Za-z0-9_-]{43}$/;

export function generateApiKey(): { key: string; keyHash: string; keyPrefix: string } {
  const key = KEY_PREFIX + randomBytes(32).toString("base64url");
  return { key, keyHash: hashApiKey(key), keyPrefix: key.slice(0, 10) };
}

export function hashApiKey(key: string): string {
  return createHash("sha256").update(key, "utf8").digest("hex");
}

// What a route handler can see about the caller.
export interface Caller {
  keyId: string;
  name: string;
  role: ApiRole;
}

export function callerOf(res: Response): Caller {
  const caller = res.locals.caller as Caller | undefined;
  if (!caller) throw new Error("route reached without authentication (missing authenticate middleware?)");
  return caller;
}

// 401 = "who are you?" (no key, malformed, unknown, revoked). Same
// message for all of them: telling an unknown key apart from a revoked
// one only helps someone holding a stolen key.
export function authenticate(store: Store): RequestHandler {
  return (req: Request, res: Response, next: NextFunction) => {
    const header = req.headers.authorization ?? "";
    const match = /^Bearer (\S+)$/i.exec(header); // the scheme is case-insensitive (RFC 7235)
    if (!match || !KEY_RE.test(match[1])) {
      unauthorized(res);
      return;
    }
    store
      .authenticateApiKey(hashApiKey(match[1]))
      .then((key: ApiKey | null) => {
        if (!key) {
          unauthorized(res);
          return;
        }
        res.locals.caller = { keyId: key.id, name: key.name, role: key.role } satisfies Caller;
        next();
      })
      .catch(next);
  };
}

// 403 = "I know who you are, and you may not do this".
export function requireRole(need: ApiRole): RequestHandler {
  return (_req, res, next) => {
    const caller = callerOf(res);
    if (!roleAtLeast(caller.role, need)) {
      res.status(403).json({ error: `this action needs the '${need}' role (your key '${caller.name}' is '${caller.role}')` });
      return;
    }
    next();
  };
}

function unauthorized(res: Response) {
  res
    .status(401)
    .set("WWW-Authenticate", 'Bearer realm="task-queue"')
    .json({ error: "missing or invalid API key: send 'Authorization: Bearer <key>'" });
}
