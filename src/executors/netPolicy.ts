import dns from "dns";
import net from "net";
import { TerminalError } from "../handlers/errors";

// Where an `http` job type may send requests (Phase 10, SSRF guard).
//
// The threat: anyone who can edit a job type (or fill a templated URL
// from a payload) could point the worker at things only the worker can
// reach: the cloud metadata service (169.254.169.254, which hands out
// credentials), the database, Mailpit, other containers, localhost admin
// ports. So:
//
//   1. Private, loopback, link-local and other non-public addresses are
//      refused, unless the host is listed EXACTLY in HTTP_ALLOWED_HOSTS
//      ("127.0.0.1", "billing.internal"). A wildcard never unlocks a
//      private address.
//   2. If HTTP_ALLOWED_HOSTS is set, the host must match an entry
//      (exact, or "*.example.com" for its subdomains). Unset = any
//      public host.
//
// Where it's enforced, and why there:
//   * checkUrl() before every request AND every redirect hop: catches IP
//     literals (which never go through DNS) and allowlist misses.
//   * guardedLookup() as the socket's DNS resolver: every address a name
//     resolves to is checked, and the socket connects to the address
//     that was checked. Resolving once to validate and letting the
//     socket resolve again would lose to DNS rebinding (public answer
//     for the check, 127.0.0.1 for the connect).
// The API runs checkUrl() on literal URLs when a type is saved, for a
// clear error up front; the worker's checks are the ones that count.

export interface NetPolicy {
  allowedHosts: string[] | null; // lowercased; null = no allowlist
}

export function netPolicyFromEnv(env: NodeJS.ProcessEnv = process.env): NetPolicy {
  const raw = env.HTTP_ALLOWED_HOSTS?.trim();
  if (!raw) return { allowedHosts: null };
  return {
    allowedHosts: raw
      .split(",")
      .map((s) => s.trim().toLowerCase())
      .filter((s) => s !== ""),
  };
}

// Terminal: the same destination will be refused every time.
export class BlockedDestinationError extends TerminalError {
  constructor(message: string) {
    super(message);
    this.name = "BlockedDestinationError";
  }
}

// ---- address classification ----

const blocked = new net.BlockList();
for (const [net4, prefix] of [
  ["0.0.0.0", 8], // "this network"; 0.0.0.0 reaches localhost on Linux
  ["10.0.0.0", 8], // private
  ["100.64.0.0", 10], // carrier-grade NAT
  ["127.0.0.0", 8], // loopback
  ["169.254.0.0", 16], // link-local, incl. cloud metadata 169.254.169.254
  ["172.16.0.0", 12], // private (Docker's default bridge lives here)
  ["192.0.0.0", 24], // IETF protocol assignments
  ["192.0.2.0", 24], // documentation
  ["192.88.99.0", 24], // 6to4 relay
  ["192.168.0.0", 16], // private
  ["198.18.0.0", 15], // benchmarking
  ["198.51.100.0", 24], // documentation
  ["203.0.113.0", 24], // documentation
  ["224.0.0.0", 4], // multicast
  ["240.0.0.0", 4], // reserved, incl. 255.255.255.255
] as const) {
  blocked.addSubnet(net4, prefix, "ipv4");
}
for (const [net6, prefix] of [
  ["::", 128], // unspecified
  ["::1", 128], // loopback
  ["100::", 64], // discard
  ["2001:db8::", 32], // documentation
  ["fc00::", 7], // unique local (private)
  ["fe80::", 10], // link-local
  ["fec0::", 10], // site-local (deprecated)
  ["ff00::", 8], // multicast
] as const) {
  blocked.addSubnet(net6, prefix, "ipv6");
}

// True for any address a job type must not reach without an explicit
// allowlist entry. Anything that isn't a valid IP counts as unsafe.
export function isPrivateAddress(ip: string): boolean {
  const addr = ip.replace(/^\[|\]$/g, "").replace(/%.*$/, ""); // brackets, zone id
  const family = net.isIP(addr);
  if (family === 4) return blocked.check(addr, "ipv4");
  if (family === 6) {
    // IPv6 forms that carry an IPv4 address are judged by that address:
    // ::ffff:127.0.0.1 IS 127.0.0.1 to a dual-stack socket.
    const v4 = embeddedIPv4(addr);
    if (v4 !== null) return blocked.check(v4, "ipv4");
    return blocked.check(addr, "ipv6");
  }
  return true;
}

// The IPv4 address inside an IPv4-mapped (::ffff:a.b.c.d), IPv4-compatible
// (::a.b.c.d) or NAT64 (64:ff9b::a.b.c.d) IPv6 address, else null.
function embeddedIPv4(v6: string): string | null {
  const h = expandIPv6(v6);
  if (!h) return null;
  const zeros = (from: number, to: number) => h.slice(from, to).every((x) => x === 0);
  const mapped = zeros(0, 5) && h[5] === 0xffff;
  const nat64 = h[0] === 0x64 && h[1] === 0xff9b && zeros(2, 6);
  const compat = zeros(0, 6) && !(h[6] === 0 && h[7] <= 1); // not :: or ::1
  if (!mapped && !nat64 && !compat) return null;
  return [h[6] >> 8, h[6] & 0xff, h[7] >> 8, h[7] & 0xff].join(".");
}

// "::ffff:7f00:1" -> [0,0,0,0,0,0xffff,0x7f00,1]; null if not parseable.
function expandIPv6(v6: string): number[] | null {
  let s = v6.toLowerCase();
  const dotted = /(\d+\.\d+\.\d+\.\d+)$/.exec(s);
  if (dotted) {
    const o = dotted[1].split(".").map(Number);
    s = s.slice(0, -dotted[1].length) + `${((o[0] << 8) | o[1]).toString(16)}:${((o[2] << 8) | o[3]).toString(16)}`;
  }
  const [head, tail, extra] = s.split("::");
  if (extra !== undefined) return null;
  const left = head ? head.split(":") : [];
  const right = tail !== undefined && tail !== "" ? tail.split(":") : [];
  const fill = tail === undefined ? 0 : 8 - left.length - right.length;
  if (fill < 0) return null;
  const parts = [...left, ...Array(fill).fill("0"), ...right].map((x) => parseInt(x, 16));
  return parts.length === 8 && parts.every((x) => Number.isInteger(x) && x >= 0 && x <= 0xffff) ? parts : null;
}

// ---- host rules ----

export function normalizeHost(hostname: string): string {
  return hostname.toLowerCase().replace(/^\[|\]$/g, "").replace(/\.$/, "");
}

function matchesAllowlist(host: string, policy: NetPolicy): boolean {
  if (policy.allowedHosts === null) return true;
  return policy.allowedHosts.some((entry) =>
    entry.startsWith("*.") ? host.endsWith(entry.slice(1)) && host.length > entry.length - 1 : host === entry
  );
}

// Only an exact entry may unlock a private address.
function explicitlyAllowed(host: string, policy: NetPolicy): boolean {
  return policy.allowedHosts?.includes(host) ?? false;
}

// Names that always mean "this machine", whatever DNS says.
function isLocalName(host: string): boolean {
  return host === "localhost" || host.endsWith(".localhost");
}

// Throws BlockedDestinationError if `url` may not be requested. Covers
// everything knowable without DNS; names are checked again, by address,
// in guardedLookup().
export function checkUrl(url: URL, policy: NetPolicy): void {
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new BlockedDestinationError(`only http and https URLs are allowed, got ${url.protocol}`);
  }
  const host = normalizeHost(url.hostname);
  if (!matchesAllowlist(host, policy)) {
    throw new BlockedDestinationError(`host '${host}' is not in HTTP_ALLOWED_HOSTS`);
  }
  const internal = net.isIP(host) ? isPrivateAddress(host) : isLocalName(host);
  if (internal && !explicitlyAllowed(host, policy)) {
    throw new BlockedDestinationError(
      `'${host}' is a private or internal address; list it exactly in HTTP_ALLOWED_HOSTS to allow it`
    );
  }
}

type LookupCallback = (err: NodeJS.ErrnoException | null, address: string | dns.LookupAddress[], family?: number) => void;
type Resolver = (hostname: string, options: dns.LookupAllOptions, cb: (err: NodeJS.ErrnoException | null, addresses: dns.LookupAddress[]) => void) => void;

// A drop-in for the socket's `lookup` option. Resolves every address,
// refuses the connection if ANY of them is private (a name that mixes
// public and private answers is not one to trust), and hands the socket
// exactly the addresses it checked.
export function guardedLookup(policy: NetPolicy, resolve: Resolver = dns.lookup as unknown as Resolver) {
  return (hostname: string, options: dns.LookupOptions, callback: LookupCallback): void => {
    resolve(hostname, { ...options, all: true }, (err, addresses) => {
      if (err) {
        callback(err, "", 0);
        return;
      }
      const host = normalizeHost(hostname);
      const bad = addresses.find((a) => isPrivateAddress(a.address));
      if (bad && !explicitlyAllowed(host, policy)) {
        callback(
          new BlockedDestinationError(
            `'${host}' resolves to private or internal address ${bad.address}; list it exactly in HTTP_ALLOWED_HOSTS to allow it`
          ),
          "",
          0
        );
        return;
      }
      if (options.all) callback(null, addresses);
      else callback(null, addresses[0].address, addresses[0].family);
    });
  };
}
