import { bodyText, check, now, REPO, SHA, matches } from "./security.ts";
import type { Bindings, NodeConfig } from "./security.ts";

export async function github(env: Bindings, path: string, post?: unknown) {
  const response = await fetch(`https://api.github.com/repos/${REPO}/${path}`, {
    method: post ? "POST" : "GET",
    redirect: "error",
    signal: AbortSignal.timeout(6000),
    headers: {
      "User-Agent": "YABus-Control",
      "X-GitHub-Api-Version": "2026-03-10",
      Authorization: `Bearer ${env.GITHUB_TOKEN}`,
      Accept: "application/vnd.github+json",
      "Content-Type": "application/json",
    },
    body: post ? JSON.stringify(post) : undefined,
  });
  if (!response.ok) {
    await response.body?.cancel();
    throw new Error("github unavailable");
  }
  return response.status === 204
    ? {}
    : JSON.parse(await bodyText(response, 2_000_000));
}
export async function resolve(env: Bindings, target: string) {
  // Resolve only in the fixed repository. The runner separately checks ancestry
  // against its protected checkout. A release must be published, never a draft.
  let ref = target;
  if (target.startsWith("release:")) {
    const tag = target.slice(8);
    check(matches(tag, /^[\w][\w.-]{0,79}$/));
    const release = await github(
      env,
      "releases/tags/" + encodeURIComponent(tag),
    );
    check(
      release.tag_name === tag && !release.draft && release.published_at,
      "unpublished release",
    );
    ref = "refs/tags/" + tag;
  } else
    check(
      target === "main" || SHA.test(target),
      "expected SHA, main or release:tag",
    );
  if (!SHA.test(ref)) {
    const item = await github(
      env,
      "git/ref/" + (ref === "main" ? "heads/main" : ref.slice(5)),
    );
    let object = item.object;
    if (object.type === "tag" && matches(object.sha, SHA))
      object = (await github(env, "git/tags/" + object.sha)).object;
    check(object.type === "commit" && matches(object.sha, SHA));
    ref = object.sha;
  }
  if (target !== "main") {
    // Use the compare endpoint without downloading the files array on page 1.
    const result = await github(env, `compare/${ref}...main?per_page=1&page=2`);
    check(
      ["ahead", "identical"].includes(result.status) &&
        result.merge_base_commit?.sha === ref,
      "commit outside main",
    );
  }
  return ref;
}
export const workflow = "actions/workflows/deploy.yml";
export async function probe(n: NodeConfig, env: Bindings) {
  let data: Record<string, unknown> = {},
    problem = "offline";
  const checked = now();
  try {
    check(env.PROBE_KEY?.length >= 32);
    const r = await fetch(n.origin + "/health/deployment", {
      redirect: "error",
      signal: AbortSignal.timeout(6000),
      headers: { "X-Control-Probe": env.PROBE_KEY },
      cache: "no-store",
    });
    if (!r.ok) throw new Error();
    const p = JSON.parse(await bodyText(r));
    problem = "identity";
    check(p.node_id === n.id && p.role === n.role && matches(p.sha, SHA));
    const metric = (v: unknown) =>
      typeof v === "number" && Number.isFinite(v) && v >= 0 ? v : null;
    const tunnel =
      p.tunnel?.state === "serving" && p.tunnel?.connector_running === true;
    const sync =
      matches(p.static?.generation, /^[0-9a-f]{24}$/) && !p.static.last_error;
    problem =
      p.ready !== true
        ? "not_ready"
        : !tunnel
          ? "tunnel"
          : !sync
            ? "sync"
            : p.mode !== "normal"
              ? "guest"
              : "";
    data = {
      sha: p.sha,
      observed: checked,
      ready: p.ready === true,
      tunnel,
      guest: p.mode === "guest",
      generation: sync ? p.static.generation : null,
      uptime: metric(p.uptime_seconds),
      cpu: metric(p.metrics?.cpu),
      ram: metric(p.metrics?.ram),
      disk: metric(p.metrics?.disk),
      good: matches(p.good, SHA) ? p.good : null,
      previous: matches(p.previous, SHA) ? p.previous : null,
    };
  } catch {
    /* Never persist a remote error body or a thrown request. */
  }
  return env.DB.prepare(
    `INSERT INTO probes VALUES(?,?,?,?) ON CONFLICT(id) DO UPDATE SET
      checked=excluded.checked,problem=excluded.problem,
      data=CASE WHEN excluded.data='{}' THEN json_object(
        'lastSha',coalesce(json_extract(probes.data,'$.sha'),json_extract(probes.data,'$.lastSha')),
        'observed',json_extract(probes.data,'$.observed'),
        'good',json_extract(probes.data,'$.good'), 'previous',json_extract(probes.data,'$.previous'))
        ELSE excluded.data END
      WHERE excluded.checked>=checked`,
  ).bind(n.id, checked, JSON.stringify(data), problem);
}
