import test, { after, before, beforeEach } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { generateKeyPair, exportJWK, SignJWT } from "jose";
import { getPlatformProxy } from "wrangler";
import worker from "../src/index.ts";
import { sign, HOST, now, inventory } from "../src/security.ts";
import { advance, callback, enqueue, mutate, snapshot } from "../src/queue.ts";
import { probe, resolve } from "../src/external.ts";

const realFetch = globalThis.fetch;
const sha = "a".repeat(40),
  nodes = readFileSync("nodes.example.json", "utf8");
const env = {
  NODES_JSON: nodes,
  ISSUER: "https://test.cloudflareaccess.com",
  ADMIN_AUD: "admin",
  ENGINE_AUD: "engine",
  VIEW_AUD: "view",
  ADMINS: "ops@example.org",
  GITHUB_TOKEN: "not-a-credential",
  PROBE_KEY: crypto.randomUUID(),
  CSRF_KEY: crypto.randomUUID(),
  ACTIONS_SIGNING_KEY: crypto.randomUUID(),
  VIEW_KEY: crypto.randomUUID(),
  ASSETS: { fetch: async () => new Response("page") },
};
const plan = { action: "deploy", target: "main", nodes: [] };
const keys = await generateKeyPair("RS256");
const jwk = {
  ...(await exportJWK(keys.publicKey)),
  kid: "local",
  alg: "RS256",
};
const jwt = (aud = "admin", claims = {}, key = keys.privateKey) =>
  new SignJWT({
    email: "ops@example.org",
    sub: "ops",
    iss: env.ISSUER,
    aud,
    iat: now(),
    exp: now() + 600,
    ...claims,
  })
    .setProtectedHeader({ alg: "RS256", kid: "local" })
    .sign(key);
let mf, dispatches, run, offline, timeout, badRef, admin;
function fakeRun(id) {
  return {
    head_branch: "main",
    event: "workflow_dispatch",
    id: 123,
    run_attempt: 1,
    path: ".github/workflows/deploy.yml",
    display_title: "YABus " + id,
    status: "in_progress",
  };
}
const call = (path, token = admin, headers = {}, body) =>
  worker.fetch(
    new Request(path.startsWith("https:") ? path : HOST + path, {
      headers: { "cf-access-jwt-assertion": token, ...headers },
      method: body ? "POST" : "GET",
      body,
    }),
    env,
  );
before(async () => {
  mf = await getPlatformProxy({ persist: false, remoteBindings: false });
  const db = (env.DB = mf.env.DB);
  const sql = readFileSync("migrations/0001_control.sql", "utf8")
    .replace(/^--.*$/gm, "")
    .trim();
  await db.batch(
    sql
      .split(/;\s*(?=CREATE |$)/)
      .filter(Boolean)
      .map((s) => db.prepare(s.trim())),
  );
  admin = await jwt();
  globalThis.fetch = async (url, init) => {
    const path = new URL(url).pathname;
    if (path === "/cdn-cgi/access/certs") return Response.json({ keys: [jwk] });
    if (path === "/health/deployment") {
      if (offline) throw Error("unreachable");
      return Response.json({
        node_id: "cx-example",
        role: "replica",
        ready: true,
        sha,
        mode: "normal",
        static: { generation: "a".repeat(24) },
        tunnel: { state: "serving", connector_running: true },
        token: "DO_NOT_STORE",
      });
    }
    if (
      !String(url).startsWith(
        "https://api.github.com/repos/YetAnotherBusDeveloper/busapiserver/",
      )
    )
      throw Error("not allowed");
    if (path.endsWith("/dispatches")) {
      dispatches++;
      run = fakeRun(JSON.parse(init.body).inputs.deployment_id);
      if (timeout) throw Error("timeout");
      return Response.json({ workflow_run_id: 122 + dispatches });
    }
    if (path.endsWith("deploy.yml/runs"))
      return Response.json({ workflow_runs: run ? [run] : [] });
    if (path.endsWith("/runs/123")) return Response.json(run);
    if (path.includes("/compare/"))
      return Response.json({
        status: badRef ? "diverged" : "ahead",
        merge_base_commit: { sha },
      });
    if (path.includes("/releases/tags/"))
      return Response.json({
        tag_name: "v1",
        published_at: "yesterday",
        draft: false,
      });
    if (path.includes("/git/ref/"))
      return Response.json({ object: { type: "commit", sha } });
    throw Error("unexpected");
  };
});
after(async () => {
  globalThis.fetch = realFetch;
  await mf?.dispose();
});
beforeEach(async () => {
  timeout = badRef = false;
  dispatches = 0;
  run = null;
  offline = true;
  await env.DB.batch(
    ["events", "jobs", "probes", "settings", "audit", "nonces"].map((table) =>
      env.DB.prepare("DELETE FROM " + table),
    ),
  );
});
test("Access gates assets and API, requires correct host, admin, signature, expiry, issuer and AUD", async () => {
  assert.equal((await call("/")).status, 200);
  for (const token of [
    "",
    await jwt("view"),
    await jwt("admin", { iss: "https://bad.example.org" }),
    await jwt("admin", { email: "x@example.org" }),
    await jwt("admin", { exp: 1 }),
    await jwt("admin", {}, (await generateKeyPair("RS256")).privateKey),
  ]) {
    assert.equal((await call("/", token)).status, 403);
  }
  assert.equal((await call("https://test.workers.dev/api/state")).status, 403);
});
test("CSRF, confirmation, keyed replay and input allowlist", async () => {
  const { csrf } = await (await call("/api/state")).json();
  const headers = {
    origin: HOST,
    "x-csrf": csrf,
    "content-type": "application/json",
  };
  const post = (extra = {}, header = {}) =>
    call(
      "/api/request",
      admin,
      { ...headers, ...header },
      JSON.stringify({ ...plan, key, confirm: true, ...extra }),
    );
  const key = crypto.randomUUID();
  assert.equal(
    (await post({}, { origin: "https://bus.avianjay.sbs" })).status,
    403,
  );
  assert.equal((await post({}, { "x-csrf": "fake" })).status, 403);
  for (const input of [
    { confirm: false },
    { nodes: ["unknown"] },
    { action: "shell" },
    { target: "../../other" },
    { action: "stop", target: "" },
  ])
    assert.equal((await post(input)).status, 403);
  const a = await post();
  assert.equal(a.status, 202);
  assert.deepEqual(await a.json(), await (await post()).json());
  assert.equal((await post({ key: crypto.randomUUID() })).status, 403);
});
test("signed callback and view have separate audiences, signatures, nonces and read scopes", async () => {
  const stamp = String(now()),
    nonce = crypto.randomUUID(),
    token = await jwt("view");
  const sig = await sign(
    env.VIEW_KEY,
    [stamp, nonce, "GET", "/api/view", ""].join("\n"),
  );
  const headers = { "x-time": stamp, "x-nonce": nonce, "x-signature": sig };
  assert.equal((await call("/api/view", admin, headers)).status, 403);
  assert.equal(
    (
      await call("/api/view", token, {
        ...headers,
        "x-signature": "0".repeat(64),
      })
    ).status,
    403,
  );
  const view = await (await call("/api/view", token, headers)).json();
  assert.ok(view.nodes && !view.csrf && !view.nodes[0].panel);
  assert.equal((await call("/api/view", token, headers)).status, 403);
  const body = JSON.stringify({
      ...plan,
      type: "manual",
      run: "42",
      actor: "ops",
    }),
    engine = await jwt("engine");
  const n = crypto.randomUUID(),
    h = {
      "x-time": stamp,
      "x-nonce": n,
      "x-signature": await sign(
        env.ACTIONS_SIGNING_KEY,
        [stamp, n, "POST", "/api/engine", body].join("\n"),
      ),
    };
  assert.equal((await call("/api/engine", engine, h, body + " ")).status, 403);
  assert.equal((await call("/api/engine", engine, h, body)).status, 200);
  assert.equal((await call("/api/engine", engine, h, body)).status, 403);
  assert.equal((await snapshot(env, false)).jobs[0].state, "queued");
});
test("no arbitrary origins, shared hostname, second primary or branch escape", async () => {
  for (const origin of [
    "https://127.0.0.1",
    "https://api.local",
    "https://bus.avianjay.sbs",
    "https://api.org@other.org",
    "https://x.org/z",
    "http://x.org",
    "https://[::1]",
  ]) {
    const list = JSON.parse(nodes);
    list[0].origin = origin;
    assert.throws(() =>
      inventory({ ...env, NODES_JSON: JSON.stringify(list) }),
    );
  }
  assert.throws(() =>
    inventory({ ...env, NODES_JSON: nodes.replace("replica", "primary") }),
  );
  assert.equal(await resolve(env, "release:v1"), sha);
  badRef = true;
  await assert.rejects(resolve(env, sha));
  await assert.rejects(resolve(env, "dev"));
});
test("offline, concurrent ticks and duplicate manual dispatch cannot bypass FIFO", async () => {
  const first = await enqueue(env, "ops", "a", plan),
    second = await enqueue(env, "ops", "b", { ...plan, action: "dry-run" });
  await Promise.all([worker.scheduled({}, env), advance(env), advance(env)]);
  assert.equal(dispatches, 1);
  const state = await snapshot(env, false);
  assert.equal(state.nodes.filter((n) => n.problem === "offline").length, 2);
  assert.equal(state.jobs[0].id, first.id);
  assert.equal(state.jobs[1].id, second.id);
  await assert.rejects(
    callback(env, { type: "claim", id: second.id, run: "123" }),
  );
  const claim = { type: "claim", id: first.id, run: "123" };
  const p = await callback(env, claim);
  assert.deepEqual(p.nodes, ["cx-example", "nh-example"]);
  await assert.rejects(callback(env, claim));
  await callback(env, {
    ...claim,
    type: "event",
    node: p.nodes[0],
    phase: "healthy",
    sha,
  });
  await assert.rejects(
    callback(env, {
      ...claim,
      type: "event",
      node: p.nodes[0],
      phase: "token=DO_NOT_STORE",
      sha,
    }),
  );
  await callback(env, {
    ...claim,
    type: "finish",
    outcome: "success",
    error: "",
  });
  await advance(env);
  assert.equal(dispatches, 1);
  run.status = "completed";
  run.conclusion = "success";
  await advance({ ...env });
  assert.equal((await snapshot(env, false)).jobs[1].state, "success");
  await advance(env);
  assert.equal(dispatches, 2);
});
test("ambiguous dispatch: recover by run name on cold start, hold missing completion until acknowledged", async () => {
  timeout = true;
  const { id } = await enqueue(env, "ops", "a", plan);
  await assert.rejects(advance(env));
  timeout = false;
  const cold = await import("../src/queue.ts?restart");
  await cold.advance({ ...env });
  assert.equal(dispatches, 1);
  assert.ok((await snapshot(env, false)).jobs[0].link.endsWith("123"));
  await callback(env, { type: "claim", run: "123", id });
  run.status = "completed";
  run.conclusion = "cancelled";
  await advance(env);
  assert.equal((await snapshot(env, false)).jobs[0].state, "attention");
  await mutate(env, "ops", {
    action: "acknowledge",
    id,
    verification: id,
    key: crypto.randomUUID(),
    confirm: true,
  });
  assert.equal((await snapshot(env, false)).jobs[0].state, "failed");
});
test("never started dispatch expires and cannot claim later", async () => {
  timeout = true;
  const { id } = await enqueue(env, "ops", "a", plan);
  await assert.rejects(advance(env));
  run = null;
  await env.DB.prepare("UPDATE jobs SET started=0").run();
  await advance(env);
  assert.equal((await snapshot(env, false)).jobs[0].error, "dispatch_timeout");
  run = fakeRun(id);
  await assert.rejects(callback(env, { type: "claim", run: "123", id }));
});
test("node-specific probes redact untrusted fields and reject wrong identity", async () => {
  offline = false;
  await env.DB.batch(
    await Promise.all(inventory(env).map((n) => probe(n, env))),
  );
  const state = await snapshot(env, false);
  assert.equal(state.nodes[0].problem, "");
  assert.equal(state.nodes[1].problem, "identity");
  assert.ok(!JSON.stringify(state).includes("DO_NOT_STORE"));
});

test("Retry and redeploy pin the original per-node LKG targets, including on later retries", async () => {
  const ids = inventory(env).map((n) => n.id);
  const { id } = await enqueue(env, "ops", "lkg", {
    ...plan,
    action: "rollback",
    target: "lkg",
  });
  const pins = {};
  for (const [i, node] of ids.entries()) {
    pins[node] = String(i + 1).repeat(40);
    await env.DB.prepare(
      "INSERT INTO events(job,node,phase,sha,at) VALUES(?,?,'checked',?,?)",
    )
      .bind(id, node, pins[node], now())
      .run();
  }
  await env.DB.prepare("UPDATE jobs SET state='failed' WHERE id=?")
    .bind(id)
    .run();
  const request = (action, id) =>
    mutate(env, "ops", { action, id, key: crypto.randomUUID(), confirm: true });
  const retry = await request("retry", id);
  await env.DB.prepare("UPDATE jobs SET state='success' WHERE id=?")
    .bind(retry.id)
    .run();
  const again = await request("redeploy", retry.id);
  await advance(env);
  const claimed = await callback(env, {
    type: "claim",
    run: "123",
    id: again.id,
  });
  assert.deepEqual(claimed.pins, pins);
});

test("a partial LKG preflight cannot be replayed against new node state", async () => {
  const { id } = await enqueue(env, "ops", "partial", {
    ...plan,
    action: "rollback",
    target: "lkg",
  });
  await env.DB.prepare("UPDATE jobs SET state='failed' WHERE id=?")
    .bind(id)
    .run();
  await assert.rejects(
    mutate(env, "ops", {
      action: "retry",
      id,
      key: crypto.randomUUID(),
      confirm: true,
    }),
    /incomplete LKG/,
  );
});

test("offline polling retains last observation, never reports it as live", async () => {
  const n = inventory(env)[0];
  offline = false;
  await (await probe(n, env)).run();
  offline = true;
  await (await probe(n, env)).run();
  await (await probe(n, env)).run();
  const state = await snapshot(env, false);
  assert.equal(state.nodes[0].problem, "offline");
  assert.equal(state.nodes[0].lastSha, sha);
  assert.ok(
    !state.nodes[0].tunnel && !state.nodes[0].sha && state.nodes[0].observed,
  );
});
test("last change summary updates only for committed or reverted nodes", async () => {
  const { id } = await enqueue(env, "ops", "last", plan);
  const node = inventory(env)[0].id;
  for (const [phase, t] of [
    ["staging", 201],
    ["confirmed", 202],
    ["rolled_back", 203],
    ["healthy", 204],
  ]) {
    await env.DB.prepare(
      "INSERT INTO events(job,node,phase,sha,at) VALUES(?,?,?,?,?)",
    )
      .bind(id, node, phase, sha, t)
      .run();
  }
  assert.equal((await snapshot(env, false)).nodes[0].last, 203);
});
