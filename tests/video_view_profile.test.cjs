const test = require("node:test");
const assert = require("node:assert/strict");
const { proxyRequest } = require("../service/workers/video_view_profile/gcp_cloud_run");

function view() {
  return {
    code: 0, message: "ok", ttl: 1,
    data: {
      aid: 123, bvid: "BV123", videos: 2, title: "歌曲 🎵", desc: "pages, ugc_season",
      tid: 1, tname: "music", copyright: 1, pic: "", pubdate: 1, ctime: 1, state: 0, duration: 90,
      owner: { mid: 55, name: "x", face: "" },
      stat: { aid: 123, view: "--", vv: null, danmaku: 2, reply: 0, favorite: 3, coin: 0,
        share: 1, now_rank: 0, his_rank: 0, like: 4, dislike: 0 },
      staff: [{ mid: 88, name: "y", title: "producer", face: "" }],
      forward: null, other: { pages: [1], ugc_season: false },
      pages: [{ page: 1 }, { page: 2 }],
      ugc_season: { sections: [{ episodes: Array(700).fill({ text: "x".repeat(1500) }) }] },
    },
  };
}

async function google(query, headers) {
  const res = {
    status(code) { this.statusCode = code; return this; },
    type() { return this; },
    send(body) { this.body = body; },
  };
  await proxyRequest({ query, headers }, res);
  return { statusCode: res.statusCode, body: res.body };
}

async function amazon(query, headers) {
  const { handler } = await import("../service/workers/video_view_profile/aws_lambda.mjs");
  return handler({ queryStringParameters: query, headers });
}

for (const invoke of [amazon, google]) {
  test(invoke.name + " removes only the two top-level lists, no extra fetch", async (t) => {
    const original = view();
    const upstream = JSON.stringify(original);
    const fetch = t.mock.method(global, "fetch", async () => new Response(upstream));
    const result = await invoke({ aid: "123" }, { "user-agent": "test-agent", cookie: "unused" });
    assert.equal(fetch.mock.callCount(), 1);
    assert.deepEqual(fetch.mock.calls[0].arguments, [
      "http://api.bilibili.com/x/web-interface/view?aid=123", { headers: { "User-Agent": "test-agent" } },
    ]);
    delete original.data.pages;
    delete original.data.ugc_season;
    assert.equal(result.statusCode, 200);
    assert.deepEqual(JSON.parse(result.body), original);
    assert.ok(Buffer.byteLength(result.body) < Buffer.byteLength(upstream) / 100);
  });

  test(invoke.name + " retains upstream errors, unexpected shapes and exact large IDs", async (t) => {
    const normal = view();
    delete normal.data.ugc_season;
    const json = JSON.stringify(normal);
    const cases = [
      [412, json], [429, "slow down"], [503, "unavailable"], [200, "<html>check</html>"],
      [200, "null"], [200, '{"code":0,"data":{}}'], [200, '{"code":-404,"message":"","ttl":1}'],
      [200, json.replace('"code":0', '"code":-352')], [200, json.replace('"mid":55', '"mid":9007199254740993')],
      [200, JSON.stringify({ ...normal, data: { ...normal.data, pages: "unknown" } })],
      [200, JSON.stringify({ ...normal, data: { ...normal.data, staff: null } })],
      [200, json.replace('"title":', '"missing":')],
    ];
    let reply;
    const fetch = t.mock.method(global, "fetch", async () => reply);
    for (const [statusCode, body] of cases) {
      reply = new Response(body, { status: statusCode });
      assert.deepEqual(await invoke({ aid: "123" }), { statusCode, body });
    }
    assert.equal(fetch.mock.callCount(), cases.length);
    assert.equal(fetch.mock.calls[0].arguments[1], undefined);
  });

  test(invoke.name + " handles multi-part and single-part independently", async (t) => {
    let body;
    t.mock.method(global, "fetch", async () => new Response(body));
    for (const field of ["pages", "ugc_season"]) {
      const sample = view();
      delete sample.data[field];
      body = JSON.stringify(sample);
      delete sample.data.pages;
      delete sample.data.ugc_season;
      const result = await invoke({ aid: "123" }, { "User-Agent": "test-agent" });
      assert.deepEqual(JSON.parse(result.body), sample);
    }
  });

  test(invoke.name + " preserves query, agent and successful bodies without lists", async (t) => {
    const sample = view();
    delete sample.data.pages;
    delete sample.data.ugc_season;
    const body = JSON.stringify(sample, null, 2);
    const fetch = t.mock.method(global, "fetch", async () => new Response(body));
    const result = await invoke({ bvid: "BV123", extra: "a&b" }, { "User-Agent": "test-agent" });
    assert.deepEqual(fetch.mock.calls[0].arguments, [
      "http://api.bilibili.com/x/web-interface/view?bvid=BV123&extra=a%26b",
      { headers: { "User-Agent": "test-agent" } },
    ]);
    assert.deepEqual(result, { statusCode: 200, body });
  });

  test(invoke.name + " preserves absent, null and empty fields", async (t) => {
    let body;
    t.mock.method(global, "fetch", async () => new Response(body));
    for (const attrs of [{}, { staff: [], forward: null }, { attribute: null, forward: 0 }]) {
      const sample = view();
      delete sample.data.ugc_season;
      delete sample.data.staff;
      delete sample.data.forward;
      Object.assign(sample.data, attrs);
      body = JSON.stringify(sample);
      delete sample.data.pages;
      assert.deepEqual(JSON.parse((await invoke({ aid: "123" })).body), sample);
    }
  });

  test(invoke.name + " reports a failed transport without retrying", async (t) => {
    const fetch = t.mock.method(global, "fetch", async () => { throw new Error("internal"); });
    const result = await invoke({ aid: "123" });
    assert.equal(result.statusCode, 500);
    assert.ok(!result.body.includes("internal"));
    assert.equal(fetch.mock.callCount(), 1);
  });
}

test("profile and statistics workers project the same multi-part collection", async (t) => {
  const upstream = require("./fixtures/video_view.json");
  const { handler: stats } = await import("../service/workers/video_view_stats/aws_lambda.mjs");
  t.mock.method(global, "fetch", async () => Response.json(upstream));
  const { pages, ugc_season, ...profile } = upstream.data;
  const { aid, bvid, stat } = profile;
  for (const invoke of [amazon, google]) {
    const result = await invoke({ aid: String(aid) }, {});
    assert.deepEqual(JSON.parse(result.body), { ...upstream, data: profile });
  }
  const result = await stats({ queryStringParameters: { aid: String(aid) } });
  assert.deepEqual(JSON.parse(result.body), { ...upstream, data: { aid, bvid, stat } });
});
