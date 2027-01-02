import { createRemoteJWKSet, jwtVerify } from "jose";

export type Bindings = Env & {
  GITHUB_TOKEN: string;
  ACTIONS_SIGNING_KEY: string;
  CSRF_KEY: string;
  VIEW_KEY: string;
  ADMINS: string;
  NODES_JSON: string;
  PROBE_KEY: string;
};
export const HOST = "https://admin.avianjay.sbs";
export const REPO = "YetAnotherBusDeveloper/busapiserver";
export const SHA = /^[0-9a-f]{40}$/;
export const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
export const now = () => Math.floor(Date.now() / 1000);
export type NodeConfig = {
  id: string;
  name: string;
  provider: "pterodactyl" | "calagopus";
  panel: string;
  server: string;
  origin: string;
  role: "primary" | "replica";
  priority: number;
  secret: string;
  timeout: number;
};
export class Denied extends Error {}
export function check(
  condition: unknown,
  message = "invalid request",
): asserts condition {
  if (!condition) throw new Denied(message);
}
export function matches(value: unknown, re: RegExp): value is string {
  return typeof value === "string" && re.test(value);
}
export function inventory(env: Bindings): NodeConfig[] {
  // Only provisioned operator configuration, never a URL from a request.
  const list: NodeConfig[] = JSON.parse(env.NODES_JSON);
  check(
    Array.isArray(list) && list.length > 0 && list.length <= 16,
    "invalid inventory",
  );
  for (const n of list) {
    check(
      matches(n.id, /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/) &&
        matches(n.name, /^[^\x00-\x1f]{1,60}$/u),
    );
    check(n.role === "primary" || n.role === "replica");
    check(
      (n.provider === "pterodactyl" && matches(n.server, /^[a-f0-9]{8}$/)) ||
        (n.provider === "calagopus" && matches(n.server, UUID)),
    );
    check(
      Number.isInteger(n.priority) &&
        n.priority >= 0 &&
        n.priority <= 999 &&
        Number.isInteger(n.timeout) &&
        n.timeout >= 30 &&
        n.timeout <= 600,
    );
    check(matches(n.secret, /^[A-Z][A-Z0-9_]{0,31}$/));
    for (const url of [n.origin, n.panel]) {
      check(
        matches(url, /^https:\/\/(?:[a-z0-9][a-z0-9-]*\.)+[a-z]{2,}$/) &&
          new URL(url).origin === url &&
          url !== HOST &&
          url !== "https://bus.avianjay.sbs" &&
          !/\.(local|internal|localhost|invalid)$/.test(url),
      );
    }
  }
  for (const field of ["id", "origin", "secret"] as const)
    check(new Set(list.map((n) => n[field])).size === list.length);
  check(
    new Set(list.map((n) => n.panel + "/" + n.server)).size === list.length &&
      list.filter((n) => n.role === "primary").length === 1,
  );
  return list;
}
const enc = new TextEncoder();
const hex = (buf: ArrayBuffer) =>
  Array.from(new Uint8Array(buf), (b) => b.toString(16).padStart(2, "0")).join(
    "",
  );
export async function digest(value: string) {
  return hex(await crypto.subtle.digest("SHA-256", enc.encode(value)));
}
async function key(value: string) {
  check(value?.length >= 32, "configuration missing");
  return crypto.subtle.importKey(
    "raw",
    enc.encode(value),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign", "verify"],
  );
}
export async function sign(secret: string, value: string) {
  return hex(
    await crypto.subtle.sign("HMAC", await key(secret), enc.encode(value)),
  );
}
async function verify(secret: string, value: string, sig: string | null) {
  check(matches(sig, /^[a-f0-9]{64}$/), "unauthorized");
  const bytes = Uint8Array.from(sig.match(/../g)!, (s) => parseInt(s, 16));
  check(
    await crypto.subtle.verify(
      "HMAC",
      await key(secret),
      bytes,
      enc.encode(value),
    ),
    "unauthorized",
  );
}
export async function access(req: Request, env: Bindings, audience: string) {
  check(
    /^https:\/\/[a-z0-9-]+\.cloudflareaccess\.com$/.test(env.ISSUER) &&
      new Set<string>([env.ADMIN_AUD, env.VIEW_AUD, env.ENGINE_AUD]).size ===
        3 &&
      !!audience,
    "configuration missing",
  );
  const token = req.headers.get("cf-access-jwt-assertion");
  check(token, "unauthorized");
  const keys = createRemoteJWKSet(
    new URL(env.ISSUER + "/cdn-cgi/access/certs"),
    { timeoutDuration: 4000 },
  );
  try {
    const { payload } = await jwtVerify(token, keys, {
      algorithms: ["RS256"],
      issuer: env.ISSUER,
      audience,
      requiredClaims: ["exp", "iat"],
    });
    check(typeof payload.iat === "number" && payload.iat <= now() + 30);
    return payload;
  } catch {
    throw new Denied("unauthorized");
  }
}
export async function admin(req: Request, env: Bindings) {
  const p = await access(req, env, env.ADMIN_AUD);
  check(
    typeof p.sub === "string" &&
      p.sub &&
      typeof p.email === "string" &&
      p.email &&
      env.ADMINS.split(",")
        .map((x) => x.trim().toLowerCase())
        .includes(p.email.toLowerCase()),
    "unauthorized",
  );
  const session = [p.email, p.sub, p.exp].join(":");
  if (req.method !== "GET") {
    check(
      req.method === "POST" &&
        req.headers.get("origin") === HOST &&
        req.headers.get("content-type") === "application/json",
      "csrf",
    );
    await verify(env.CSRF_KEY, session, req.headers.get("x-csrf"));
  }
  return { actor: p.email, session };
}
export async function bodyText(r: Request | Response, limit = 16384) {
  const reader = r.body?.getReader();
  check(reader);
  let length = 0,
    text = "";
  const decoder = new TextDecoder("utf-8", { fatal: true });
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return text + decoder.decode();
    length += value.length;
    if (length > limit) {
      await reader.cancel();
      throw new Denied("too large");
    }
    text += decoder.decode(value, { stream: true });
  }
}
export async function machine(req: Request, env: Bindings, engine: boolean) {
  check(req.method === (engine ? "POST" : "GET"));
  await access(req, env, engine ? env.ENGINE_AUD : env.VIEW_AUD);
  const ts = req.headers.get("x-time"),
    nonce = req.headers.get("x-nonce");
  check(
    matches(ts, /^\d{10}$/) &&
      Math.abs(now() - Number(ts)) <= 120 &&
      matches(nonce, UUID),
    "expired",
  );
  const body = engine ? await bodyText(req) : "";
  await verify(
    engine ? env.ACTIONS_SIGNING_KEY : env.VIEW_KEY,
    [ts, nonce, req.method, new URL(req.url).pathname, body].join("\n"),
    req.headers.get("x-signature"),
  );
  const r = await env.DB.prepare("INSERT OR IGNORE INTO nonces VALUES (?,?)")
    .bind(nonce, now() + 300)
    .run();
  check(r.meta.changes === 1, "replay");
  return body;
}
