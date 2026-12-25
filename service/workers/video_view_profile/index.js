// get_video_view returns profile data for creation and refresh. This worker
// can omit data.ugc_season and data.pages. It is not a raw response archive.
const isObject = (value) => value !== null && typeof value === "object" && !Array.isArray(value);

// Mirror the parser's required keys. Let it handle malformed responses with
// the original body, even if the server reports success.
function hasKeys(value, keys) {
  return isObject(value) && keys.every((key) => Object.hasOwn(value, key));
}

function isView(data) {
  return hasKeys(data, ["bvid", "aid", "videos", "tid", "tname", "copyright", "pic", "title",
    "pubdate", "ctime", "desc", "state", "duration"])
    && hasKeys(data.owner, ["mid", "name", "face"])
    && hasKeys(data.stat, ["aid", "view", "danmaku", "reply", "favorite", "coin", "share",
      "now_rank", "his_rank", "like", "dislike"])
    && (!Object.hasOwn(data, "staff") || (Array.isArray(data.staff)
      && data.staff.every((item) => hasKeys(item, ["mid", "title", "name", "face"]))));
}

function compact(body) {
  try {
    const parsed = JSON.parse(body);
    const data = parsed?.data;
    if (parsed?.code !== 0 || !Object.hasOwn(parsed, "message") || !Object.hasOwn(parsed, "ttl")
        || !isView(data)
        || (data.ugc_season != null && !isObject(data.ugc_season))
        || (data.pages != null && !Array.isArray(data.pages))
        || (data.ugc_season == null && data.pages == null)) {
      return body;
    }
    delete data.ugc_season;
    delete data.pages;
    // An upstream ID may exceed JavaScript's precise integer range. In that
    // case pass the original text back to the Python parser without rounding.
    return JSON.stringify(parsed, (key, value) => {
      if (typeof value === "number" && (!Number.isFinite(value)
          || (Number.isInteger(value) && !Number.isSafeInteger(value)))) {
        throw new RangeError("Unsafe JSON number");
      }
      return value;
    });
  } catch {
    return body;
  }
}

async function view(query, headers) {
  const url = new URL("http://api.bilibili.com/x/web-interface/view");
  for (const [key, value] of Object.entries(query || {})) {
    url.searchParams.append(key, value);
  }
  const agent = headers?.["user-agent"] || headers?.["User-Agent"];
  try {
    const response = await fetch(url.href, agent ? { headers: { "User-Agent": agent } } : undefined);
    const body = await response.text();
    return { statusCode: response.status, body: response.status === 200 ? compact(body) : body };
  } catch {
    return { statusCode: 500, body: JSON.stringify({ message: "Upstream request failed" }) };
  }
}

exports.handler = async (event) => view(event.queryStringParameters, event.headers);

exports.proxyRequest = async (req, res) => {
  const { statusCode, body } = await view(req.query, req.headers);
  res.status(statusCode).type("text/plain").send(body);
};
