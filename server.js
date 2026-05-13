import http from "node:http";
import fs from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { WebSocket, WebSocketServer } from "ws";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const TARGET_DOMAIN = (process.env.TARGET_DOMAIN || "https://your-target-domain.com").replace(/\/$/, "");
const INDEX_URL = process.env.INDEX_URL || "";
const PORT = Number(process.env.PORT || "8080");

const HOP_BY_HOP_HEADERS = new Set([
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
  "forwarded",
  "x-forwarded-host",
  "x-forwarded-proto",
  "x-forwarded-port"
]);

function isTargetConfigured() {
  return TARGET_DOMAIN && TARGET_DOMAIN !== "https://your-target-domain.com";
}

function buildTargetUrl(req) {
  return new URL(req.url || "/", TARGET_DOMAIN).toString();
}

function buildForwardHeaders(req) {
  const headers = {};
  let realClientIp = null;

  for (const [rawName, value] of Object.entries(req.headers)) {
    const name = rawName.toLowerCase();
    if (HOP_BY_HOP_HEADERS.has(name)) continue;
    if (name.startsWith("x-nf-") || name.startsWith("x-netlify-")) continue;

    if (name === "x-real-ip" || name === "x-forwarded-for") {
      realClientIp ??= Array.isArray(value) ? value.join(", ") : value;
      continue;
    }

    headers[rawName] = Array.isArray(value) ? value.join(", ") : value;
  }

  if (realClientIp) headers["x-forwarded-for"] = realClientIp;
  return headers;
}

function buildResponseHeaders(upstreamHeaders) {
  const headers = {};
  upstreamHeaders.forEach((value, name) => {
    const key = name.toLowerCase();
    if (key === "transfer-encoding") return;
    headers[name] = value;
  });
  return headers;
}

async function getIndexHtml(res) {
  try {
    if (INDEX_URL) {
      const upstream = await fetch(INDEX_URL);
      const text = await upstream.text();
      res.writeHead(upstream.status, { "content-type": "text/html; charset=UTF-8" });
      res.end(text);
      return;
    }

    const html = await fs.readFile(path.join(__dirname, "public", "index.html"), "utf8");
    res.writeHead(200, { "content-type": "text/html; charset=UTF-8" });
    res.end(html);
  } catch {
    res.writeHead(404, { "content-type": "text/plain; charset=UTF-8" });
    res.end("Index file not found");
  }
}

async function handleHttp(req, res) {
  try {
    const requestUrl = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);

    if (requestUrl.pathname === "/") {
      await getIndexHtml(res);
      return;
    }

    if (!isTargetConfigured()) {
      res.writeHead(500, { "content-type": "text/plain; charset=UTF-8" });
      res.end("TARGET_DOMAIN is not configured");
      return;
    }

    const method = (req.method || "GET").toUpperCase();
    const hasBody = method !== "GET" && method !== "HEAD";

    const upstreamResponse = await fetch(buildTargetUrl(req), {
      method,
      headers: buildForwardHeaders(req),
      body: hasBody ? req : undefined,
      redirect: "manual",
      duplex: hasBody ? "half" : undefined
    });

    res.writeHead(upstreamResponse.status, upstreamResponse.statusText, buildResponseHeaders(upstreamResponse.headers));

    if (!upstreamResponse.body) {
      res.end();
      return;
    }

    const reader = upstreamResponse.body.getReader();
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      res.write(Buffer.from(value));
    }
    res.end();
  } catch (error) {
    console.error(error);
    if (!res.headersSent) res.writeHead(502, { "content-type": "text/plain; charset=UTF-8" });
    res.end("Bad Gateway: Relay Failed");
  }
}

const server = http.createServer(handleHttp);
const wss = new WebSocketServer({ noServer: true });

server.on("upgrade", (req, socket, head) => {
  if (!isTargetConfigured()) {
    socket.write("HTTP/1.1 500 TARGET_DOMAIN is not configured\r\n\r\n");
    socket.destroy();
    return;
  }

  wss.handleUpgrade(req, socket, head, (clientWs) => {
    const target = new URL(buildTargetUrl(req));
    target.protocol = target.protocol === "https:" ? "wss:" : "ws:";

    const upstreamWs = new WebSocket(target.toString(), {
      headers: buildForwardHeaders(req)
    });

    clientWs.on("message", (data, isBinary) => {
      if (upstreamWs.readyState === WebSocket.OPEN) upstreamWs.send(data, { binary: isBinary });
    });

    upstreamWs.on("message", (data, isBinary) => {
      if (clientWs.readyState === WebSocket.OPEN) clientWs.send(data, { binary: isBinary });
    });

    const closeBoth = () => {
      try { clientWs.close(); } catch {}
      try { upstreamWs.close(); } catch {}
    };

    clientWs.on("close", closeBoth);
    clientWs.on("error", closeBoth);
    upstreamWs.on("close", closeBoth);
    upstreamWs.on("error", closeBoth);
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Server listening on 0.0.0.0:${PORT}`);
});
