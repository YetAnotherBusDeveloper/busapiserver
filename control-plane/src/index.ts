import {
  admin,
  bodyText,
  check,
  Denied,
  HOST,
  inventory,
  machine,
  now,
  sign,
} from "./security.ts";
import type { Bindings } from "./security.ts";
import { advance, callback, mutate, snapshot } from "./queue.ts";
import { probe } from "./external.ts";

async function handle(req: Request, env: Bindings) {
  const url = new URL(req.url),
    path = url.pathname;
  check(url.origin === HOST, "unauthorized");
  if (path === "/api/engine")
    return Response.json(
      await callback(env, JSON.parse(await machine(req, env, true))),
    );
  if (path === "/api/view") {
    await machine(req, env, false);
    return Response.json(await snapshot(env, true));
  }
  const { actor, session } = await admin(req, env);
  if (req.method === "GET") {
    if (path === "/api/state") {
      const before = Number(
        url.searchParams.get("before") ?? Number.MAX_SAFE_INTEGER,
      );
      check(Number.isSafeInteger(before) && before > 0);
      return Response.json({
        ...(await snapshot(env, false, before)),
        actor,
        csrf: await sign(env.CSRF_KEY, session),
      });
    }
    if (["/", "/app.js", "/app.css"].includes(path))
      return env.ASSETS.fetch(new Request(HOST + path));
  } else if (path === "/api/request") {
    try {
      return Response.json(
        await mutate(env, actor, JSON.parse(await bodyText(req))),
        { status: 202 },
      );
    } catch (e) {
      await env.DB.prepare(
        "INSERT INTO audit(actor,action,subject) VALUES(?,'rejected','request')",
      )
        .bind(actor)
        .run();
      throw e;
    }
  }
  return new Response(null, { status: 404 });
}
export default {
  async fetch(req: Request, env: Bindings) {
    let res: Response;
    try {
      res = await handle(req, env);
    } catch (e) {
      res =
        e instanceof Denied
          ? Response.json({ error: e.message }, { status: 403 })
          : Response.json({ error: "service unavailable" }, { status: 503 });
    }
    const out = new Response(res.body, res);
    out.headers.set("Cache-Control", "no-store");
    out.headers.set(
      "Content-Security-Policy",
      "default-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'",
    );
    out.headers.set("X-Content-Type-Options", "nosniff");
    out.headers.set("Referrer-Policy", "no-referrer");
    return out;
  },
  async scheduled(_event: ScheduledController, env: Bindings) {
    // Monitoring failures never gate dispatch. No HTTP caller owns this work.
    const results = await Promise.allSettled([
      advance(env),
      (async () => {
        const probes = await Promise.all(
          inventory(env).map((n) => probe(n, env)),
        );
        await env.DB.batch([
          ...probes,
          env.DB.prepare("DELETE FROM nonces WHERE expires<?").bind(now()),
        ]);
      })(),
    ]);
    if (results.some((r) => r.status === "rejected"))
      throw new Error("control tick failed; will reconcile");
  },
} satisfies ExportedHandler<Bindings>;
