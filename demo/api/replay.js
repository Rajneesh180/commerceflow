// Same-origin gateway. Broker and database credentials reside on the Java host.
module.exports = async function replay(req, res) {
  res.setHeader("Cache-Control", "no-store");
  const origin = process.env.COMMERCEFLOW_API_ORIGIN;
  const action = req.query.action;
  const methods = { health: "GET", session: "GET", batch: "POST", reset: "POST", metrics: "GET" };
  if (!Object.hasOwn(methods, action) || req.method !== methods[action]) {
    return res.status(405).json({ error: "Unsupported operation" });
  }
  if (!origin) {
    return action === "health" ? res.status(200).json({ runtime: "browser" })
      : res.status(503).json({ error: "Java host is not configured" });
  }
  try {
    const url = new URL("/" + action, origin);
    if (url.protocol !== "https:") throw Error("HTTPS required");
    if (action === "batch") {
      for (const key of ["offset", "count", "mode", "fault"]) url.searchParams.set(key, req.query[key] ?? "");
    }
    const upstream = await fetch(url, { method: req.method, redirect: "error", signal: AbortSignal.timeout(25000),
      headers: { Authorization: req.headers.authorization || "" } });
    res.setHeader("Content-Type", upstream.headers.get("content-type") || "application/json");
    return res.status(upstream.status).send(await upstream.text());
  } catch {
    return res.status(503).json({ error: "Java service is unreachable" });
  }
};
