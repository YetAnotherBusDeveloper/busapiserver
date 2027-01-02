import {
  check,
  digest,
  inventory,
  matches,
  now,
  REPO,
  SHA,
  UUID,
} from "./security.ts";
import type { Bindings } from "./security.ts";
import { github, resolve, workflow } from "./external.ts";

const active = "state IN ('dispatching','running','attention')";
const pending = `(${active} OR state='queued')`;
const command = ["start", "stop", "restart"];
const actions = ["deploy", "rollback", "dry-run", ...command];
type Job = {
  seq: number;
  id: string;
  actor: string;
  action: string;
  sha: string;
  target: string;
  state: string;
  nodes: string;
  inventory: string;
  pins: string;
  created: number;
  started: number;
  ended: number | null;
  run: string | null;
  claimed: number | null;
  outcome: string | null;
  error: string | null;
};
type Payload = Record<string, unknown>;
const runId = (v: unknown) =>
  matches(v, /^[1-9]\d{0,16}$/) && Number.isSafeInteger(Number(v));
export async function configured(env: Bindings) {
  const overrides = await env.DB.prepare(
    "SELECT id,name,priority FROM settings",
  ).all<{ id: string; name: string; priority: number }>();
  return inventory(env)
    .map((n) => ({ ...n, ...overrides.results.find((o) => o.id === n.id) }))
    .sort(
      (a, b) =>
        Number(a.role === "primary") - Number(b.role === "primary") ||
        a.priority - b.priority ||
        a.id.localeCompare(b.id),
    );
}
export async function enqueue(
  env: Bindings,
  actor: string,
  key: string,
  input: Payload,
  pins: Record<string, string> = {},
) {
  const db = env.DB;
  const find = () =>
    db.prepare("SELECT id FROM jobs WHERE request_key=?").bind(key).first();
  const existing = await find();
  if (existing) return existing;
  const nodes = await configured(env);
  const { action, target } = input;
  check(
    typeof action === "string" &&
      actions.includes(action) &&
      typeof target === "string" &&
      target.length <= 90,
  );
  const ids = input.nodes;
  check(
    Array.isArray(ids) &&
      ids.length <= nodes.length &&
      new Set(ids).size === ids.length,
    "invalid nodes",
  );
  const selected = nodes
    .filter((n) => !ids.length || ids.includes(n.id))
    .map((n) => n.id);
  check(!ids.length || ids.length === selected.length, "unknown node");
  const power = command.includes(action);
  check(!power || selected.length === 1, "one power target only");
  const lkg = action === "rollback" && target === "lkg";
  check(!power || target === "", "invalid power target");
  const sha = power || lkg ? "" : await resolve(env, target);
  const id = crypto.randomUUID(),
    fingerprint = await digest(env.NODES_JSON.trim());
  const insert = await db
    .prepare(
      `INSERT OR IGNORE INTO jobs(id,actor,request_key,action,sha,target,nodes,inventory,pins,created)
    VALUES(?,?,?,?,?,?,?,?,?,?)`,
    )
    .bind(
      id,
      actor,
      key,
      action,
      sha,
      target,
      JSON.stringify(selected),
      fingerprint,
      JSON.stringify(pins),
      now(),
    )
    .run();
  if (insert.meta.changes > 0) return { id };
  const duplicate = await find();
  check(duplicate, "identical deployment pending");
  return duplicate;
}
export async function mutate(env: Bindings, actor: string, p: Payload) {
  check(matches(p.key, UUID) && p.confirm === true, "confirmation required");
  const db = env.DB,
    key = actor + ":" + p.key;
  if (p.action === "settings" || p.action === "acknowledge") {
    const settings = p.action === "settings";
    check(typeof p.id === "string");
    let change: D1PreparedStatement;
    if (settings) {
      check(
        inventory(env).some((n) => n.id === p.id) &&
          matches(p.name, /^[^\x00-\x1f]{1,60}$/u) &&
          typeof p.priority === "number" &&
          Number.isInteger(p.priority) &&
          p.priority >= 0 &&
          p.priority <= 999,
      );
      change = db
        .prepare("INSERT OR REPLACE INTO settings VALUES(?,?,?)")
        .bind(p.id, p.name, p.priority);
    } else {
      check(matches(p.id, UUID) && p.verification === p.id);
      // attention is entered ONLY after GitHub confirms the run is terminal.
      change = db
        .prepare(
          "UPDATE jobs SET state='failed' WHERE id=? AND state='attention' AND ended IS NOT NULL",
        )
        .bind(p.id);
    }
    const results = await db.batch([
      db
        .prepare("INSERT INTO nonces VALUES(?,?)")
        .bind(key, Number.MAX_SAFE_INTEGER),
      change,
      db
        .prepare("INSERT INTO audit(actor,action,subject) VALUES(?,?,?)")
        .bind(actor, p.action, p.id),
    ]);
    check(results[1].meta.changes > 0, "not awaiting acknowledgement");
    return { id: p.id };
  }
  if (p.action === "retry" || p.action === "redeploy") {
    check(matches(p.id, UUID));
    const job = await db
      .prepare("SELECT * FROM jobs WHERE id=?")
      .bind(p.id)
      .first<Job>();
    check(
      job &&
        (p.action === "retry"
          ? job.state === "failed"
          : job.state === "success") &&
        !command.includes(job.action),
      "not retryable",
    );
    check(
      job.inventory === (await digest(env.NODES_JSON.trim())),
      "inventory changed",
    );
    const nodes: string[] = JSON.parse(job.nodes);
    const pins: Record<string, string> = JSON.parse(job.pins);
    if (
      job.action === "rollback" &&
      job.target === "lkg" &&
      !Object.keys(pins).length
    ) {
      // Every target is durably recorded before the runner is allowed to stage
      // anything. Never read a changed `previous` pointer on retry/redeploy.
      const checked = await db
        .prepare("SELECT node,sha FROM events WHERE job=? AND phase='checked'")
        .bind(job.id)
        .all<{ node: string; sha: string }>();
      check(
        checked.results.length === nodes.length,
        "incomplete LKG plan; submit a new rollback",
      );
      for (const node of nodes) {
        const sha = checked.results.find((e) => e.node === node)?.sha;
        check(matches(sha, SHA), "missing LKG target");
        pins[node] = sha;
      }
    }
    return enqueue(
      env,
      actor,
      key,
      {
        action: job.action,
        nodes,
        target: job.sha || job.target,
      },
      pins,
    );
  }
  return enqueue(env, actor, key, p);
}
const phases = [
  "checked",
  "staging",
  "staged",
  "draining",
  "checking",
  "healthy",
  "rollback",
  "rolled_back",
  "rollback_failed",
  "failed",
  "start",
  "stop",
  "restart",
  "verified",
  "confirmed",
];
const failures = [
  "preflight",
  "health",
  "compatibility",
  "backup",
  "staging",
  "provider",
  "rollback_failed",
  "cluster",
  "engine",
  "interrupted",
  "unconfirmed",
  "config",
];
export async function callback(env: Bindings, p: Payload) {
  const db = env.DB;
  check(runId(p.run) && typeof p.run === "string");
  if (p.type === "manual") {
    check(matches(p.actor, /^[a-zA-Z0-9-]{1,39}(\[bot\])?$/));
    return enqueue(env, "github:" + p.actor, "github:" + p.run, p);
  }
  check(matches(p.id, UUID));
  const job = await db
    .prepare("SELECT * FROM jobs WHERE id=?")
    .bind(p.id)
    .first<Job>();
  check(job, "unknown deployment");
  if (p.type === "claim") {
    check(
      job.inventory === (await digest(env.NODES_JSON.trim())),
      "inventory changed",
    );
    const run = await github(env, "actions/runs/" + p.run);
    check(
      validRun(run, job) &&
        String(run.id) === p.run &&
        run.status === "in_progress" &&
        run.run_attempt === 1,
      "wrong workflow",
    );
    const claimed = await db
      .prepare(
        `UPDATE jobs SET run=?,state='running',claimed=? WHERE id=? AND state='dispatching' AND (run IS NULL OR run=?)`,
      )
      .bind(p.run, now(), job.id, p.run)
      .run();
    check(claimed.meta.changes > 0, "not lock owner");
    return {
      action: job.action,
      nodes: JSON.parse(job.nodes),
      sha: job.sha,
      inventory: job.inventory,
      pins: JSON.parse(job.pins),
    };
  }
  const owner = "id=? AND state='running' AND run=? AND outcome IS NULL";
  if (p.type === "event") {
    check(
      typeof p.node === "string" &&
        JSON.parse(job.nodes).includes(p.node) &&
        typeof p.phase === "string" &&
        phases.includes(p.phase) &&
        (p.sha === "" || matches(p.sha, SHA)),
    );
    const r = await db
      .prepare(
        `INSERT INTO events(job,node,phase,sha,at) SELECT id,?,?,?,? FROM jobs WHERE ${owner}`,
      )
      .bind(p.node, p.phase, p.sha, now(), job.id, p.run)
      .run();
    check(r.meta.changes > 0, "not lock owner");
  } else {
    check(
      p.type === "finish" &&
        ["success", "failed", "attention"].some((x) => x === p.outcome) &&
        (p.error === "" || failures.some((x) => x === p.error)),
    );
    const r = await db
      .prepare(`UPDATE jobs SET outcome=?,error=? WHERE ${owner}`)
      .bind(p.outcome, p.error, job.id, p.run)
      .run();
    check(r.meta.changes > 0, "not lock owner");
  }
  return { ok: true };
}
type Run = {
  id: number;
  head_branch: string;
  path: string;
  event: string;
  display_title: string;
  status: string;
  conclusion: string;
  run_attempt: number;
};
function validRun(r: Run, j: Job) {
  return (
    r.head_branch === "main" &&
    r.event === "workflow_dispatch" &&
    r.path === ".github/workflows/deploy.yml" &&
    r.display_title === "YABus " + j.id &&
    runId(String(r.id))
  );
}
async function reconcile(env: Bindings, j: Job) {
  const db = env.DB;
  if (j.state === "attention") return;
  let run: Run | undefined;
  if (j.run) run = await github(env, "actions/runs/" + j.run);
  else {
    const list = await github(
      env,
      workflow + "/runs?branch=main&event=workflow_dispatch&per_page=30",
    );
    run = list.workflow_runs.find((r: Run) => validRun(r, j));
    if (!run) {
      // Never redispatch an ambiguous POST. A delayed workflow cannot claim a terminal row.
      if (now() - j.started > 900)
        await db
          .prepare(
            "UPDATE jobs SET state='failed',error='dispatch_timeout',ended=? WHERE id=? AND state='dispatching' AND run IS NULL",
          )
          .bind(now(), j.id)
          .run();
      return;
    }
    await db
      .prepare(
        "UPDATE jobs SET run=? WHERE id=? AND state='dispatching' AND run IS NULL",
      )
      .bind(String(run.id), j.id)
      .run();
  }
  if (!run || !validRun(run, j) || String(run.id) !== (j.run || String(run.id)))
    return;
  if (run.status !== "completed") return;
  // Missing callback after claim is ambiguous, even on cancellation. Operator must
  // check the node journal before releasing this lock. No timeout for live runs.
  const state = !j.claimed
    ? "failed"
    : j.outcome === "success" && run.conclusion === "success"
      ? "success"
      : j.outcome === "failed"
        ? "failed"
        : "attention";
  await db
    .prepare(
      `UPDATE jobs SET state=?,ended=?,error=coalesce(nullif(error,''),?) WHERE id=? AND run=? AND state=? AND outcome IS ?`,
    )
    .bind(
      state,
      now(),
      state === "success" ? null : j.claimed ? "interrupted" : "launch_failed",
      j.id,
      String(run.id),
      j.state,
      j.outcome,
    )
    .run();
}
export async function advance(env: Bindings) {
  const db = env.DB;
  const current = await db
    .prepare(`SELECT * FROM jobs WHERE ${active}`)
    .first<Job>();
  if (current) return reconcile(env, current);
  const job = await db
    .prepare(
      `UPDATE jobs SET state='dispatching',started=? WHERE seq=(SELECT seq FROM jobs WHERE state='queued' ORDER BY seq LIMIT 1) AND NOT EXISTS(SELECT 1 FROM jobs WHERE ${active}) RETURNING *`,
    )
    .bind(now())
    .first<Job>();
  if (!job) return;
  const result = await github(env, workflow + "/dispatches", {
    ref: "main",
    inputs: { deployment_id: job.id },
  });
  if (runId(String(result.workflow_run_id)))
    await db
      .prepare(
        "UPDATE jobs SET run=? WHERE id=? AND state='dispatching' AND run IS NULL",
      )
      .bind(String(result.workflow_run_id), job.id)
      .run();
}
export async function snapshot(
  env: Bindings,
  summary: boolean,
  before = Number.MAX_SAFE_INTEGER,
) {
  const db = env.DB;
  const nodes = await configured(env);
  const [probes, history, live, audit, dates] = await db.batch<
    Record<string, unknown>
  >([
    db.prepare("SELECT * FROM probes"),
    db
      .prepare(
        `SELECT * FROM jobs WHERE seq<? AND NOT ${pending} ORDER BY seq DESC LIMIT ?`,
      )
      .bind(before, summary ? 5 : 20),
    db.prepare(`SELECT * FROM jobs WHERE ${pending} ORDER BY seq LIMIT 50`),
    db
      .prepare("SELECT * FROM audit ORDER BY seq DESC LIMIT ?")
      .bind(summary ? 0 : 60),
    db.prepare(
      "SELECT node,max(at) AS last FROM events WHERE phase IN ('confirmed','rolled_back') GROUP BY node",
    ),
  ]);
  const jobs = [...live.results, ...history.results].map((row) => row as Job);
  const timeline = jobs.length
    ? (
        await db
          .prepare(
            `SELECT job,node,phase,sha,at FROM events WHERE job IN (${jobs.map(() => "?").join(",")}) ORDER BY seq`,
          )
          .bind(...jobs.map((j) => j.id))
          .all()
      ).results
    : [];
  return {
    nodes: nodes.map((n) => {
      const row = probes.results.find((x) => x.id === n.id);
      const status = row && JSON.parse(String(row.data));
      const base = {
        id: n.id,
        name: n.name,
        role: n.role,
        checked: row?.checked,
        problem:
          !row || now() - Number(row.checked) > 180 ? "stale" : row.problem,
        sha: status?.sha,
        tunnel: status?.tunnel,
      };
      return summary
        ? base
        : {
            ...base,
            ...status,
            provider: n.provider,
            panel: n.panel + "/server/" + n.server.slice(0, 8),
            priority: n.priority,
            last: dates.results.find((d) => d.node === n.id)?.last,
          };
    }),
    jobs: jobs.map((j) => {
      const { id, seq, action, state, sha, started, ended, error } = j;
      const base = {
        id,
        seq,
        action,
        state,
        sha,
        started,
        ended,
        error,
        nodes: JSON.parse(j.nodes),
        events: timeline.filter((t) => t.job === id),
      };
      return summary
        ? base
        : {
            ...base,
            created: j.created,
            actor: j.actor,
            target: j.target,
            link: j.run
              ? `https://github.com/${REPO}/actions/runs/${j.run}`
              : null,
          };
    }),
    audit: audit.results,
    next: history.results.length === 20 ? history.results.at(-1)?.seq : null,
  };
}
