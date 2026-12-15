#!/usr/bin/env node
// Standalone Node host for the Radiant Cosmos worker.
//
// src/index.js is unmodified Workers code: it speaks the standard Request /
// Response / fetch APIs, which Node has natively, so this is an adapter rather
// than a port. It supplies the four things the Workers runtime used to:
//
//   env.COSMOS_KV   -> SQLite (src/kv.js)
//   env.ASSETS      -> static files from ./public
//   ctx.waitUntil   -> tracked background promises
//   the cron trigger-> a setInterval calling worker.scheduled()
//
// Behind nginx this binds to loopback only; nginx terminates TLS and serves
// ./public directly, so the asset path here is just a standalone fallback.
import { createServer } from "node:http";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { stat, mkdir } from "node:fs/promises";
import { createReadStream } from "node:fs";
import { join, normalize, resolve, extname, sep, dirname } from "node:path";
import { fileURLToPath } from "node:url";

import worker from "./src/index.js";
import { createKV } from "./src/kv.js";

const ROOT = dirname(fileURLToPath(import.meta.url));

const PORT = Number(process.env.PORT || 8787);
const HOST = process.env.HOST || "127.0.0.1";
const PUBLIC_DIR = resolve(process.env.PUBLIC_DIR || join(ROOT, "public"));
const KV_PATH = resolve(process.env.KV_PATH || join(ROOT, "data", "cosmos-kv.sqlite"));
// Matches the wrangler.toml cron ("*/5 * * * *"). 0 disables the scheduler.
const CRON_INTERVAL_MS = Number(process.env.CRON_INTERVAL_MS ?? 300000);
// Only honour X-Forwarded-* when something in front is known to set them.
const TRUST_PROXY = process.env.TRUST_PROXY !== "0";
const SHUTDOWN_GRACE_MS = Number(process.env.SHUTDOWN_GRACE_MS || 10000);

const CONTENT_TYPES = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".mjs": "text/javascript; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".map": "application/json; charset=utf-8",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".webp": "image/webp",
  ".avif": "image/avif",
  ".gif": "image/gif",
  ".ico": "image/x-icon",
  ".woff": "font/woff",
  ".woff2": "font/woff2",
  ".ttf": "font/ttf",
  ".txt": "text/plain; charset=utf-8",
  ".webmanifest": "application/manifest+json"
};

// Hop-by-hop headers must not be forwarded into the Request.
const HOP_BY_HOP = new Set([
  "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
  "te", "trailer", "transfer-encoding", "upgrade"
]);

const kv = createKV(await ensureKvDir());

async function ensureKvDir() {
  await mkdir(dirname(KV_PATH), { recursive: true });
  return KV_PATH;
}

// --- env + ctx -------------------------------------------------------------

const env = {
  COSMOS_KV: kv,
  ASSETS: { fetch: serveAsset },
  UPSTREAM_API_BASE: process.env.UPSTREAM_API_BASE,
  EXPLORER_API_BASE: process.env.EXPLORER_API_BASE,
  COINGECKO_DEMO_API_KEY: process.env.COINGECKO_DEMO_API_KEY
};

const pending = new Set();

function createContext() {
  return {
    waitUntil(promise) {
      if (!promise || typeof promise.then !== "function") return;
      const tracked = Promise.resolve(promise).catch((err) => {
        console.error("[waitUntil]", err?.stack || err);
      });
      pending.add(tracked);
      tracked.finally(() => pending.delete(tracked));
    },
    passThroughOnException() { /* no-op outside Workers */ }
  };
}

// --- static assets ---------------------------------------------------------

async function serveAsset(request) {
  const url = new URL(request.url);

  let pathname;
  try {
    pathname = decodeURIComponent(url.pathname);
  } catch (_) {
    return new Response("Bad request", { status: 400 });
  }
  if (pathname.includes("\0")) return new Response("Bad request", { status: 400 });
  if (pathname.endsWith("/")) pathname += "index.html";

  const filePath = join(PUBLIC_DIR, normalize(pathname));
  // normalize() collapses "..", but a leading "../" survives it, so verify the
  // resolved path is still inside PUBLIC_DIR before touching the filesystem.
  if (filePath !== PUBLIC_DIR && !filePath.startsWith(PUBLIC_DIR + sep)) {
    return new Response("Forbidden", { status: 403 });
  }

  let info;
  try {
    info = await stat(filePath);
  } catch (_) {
    return new Response("Not found", { status: 404 });
  }
  if (!info.isFile()) return new Response("Not found", { status: 404 });

  const ext = extname(filePath).toLowerCase();
  const etag = `W/"${info.size.toString(16)}-${Math.floor(info.mtimeMs).toString(16)}"`;

  const headers = {
    "content-type": CONTENT_TYPES[ext] || "application/octet-stream",
    etag,
    "last-modified": info.mtime.toUTCString(),
    // The HTML is the deploy unit, so it always revalidates; everything else
    // may sit in Cloudflare's cache, with the ETag making refreshes cheap.
    "cache-control": ext === ".html"
      ? "public, max-age=0, must-revalidate"
      : "public, max-age=3600"
  };

  if (request.headers.get("if-none-match") === etag) {
    return new Response(null, { status: 304, headers });
  }
  if (request.method === "HEAD") {
    return new Response(null, { status: 200, headers: { ...headers, "content-length": String(info.size) } });
  }

  return new Response(Readable.toWeb(createReadStream(filePath)), {
    status: 200,
    headers: { ...headers, "content-length": String(info.size) }
  });
}

// --- node <-> web bridging -------------------------------------------------

function toRequest(req) {
  const forwardedProto = TRUST_PROXY ? req.headers["x-forwarded-proto"] : null;
  const forwardedHost = TRUST_PROXY ? req.headers["x-forwarded-host"] : null;
  const proto = String(forwardedProto || "http").split(",")[0].trim() || "http";
  const host = String(forwardedHost || req.headers.host || `${HOST}:${PORT}`).split(",")[0].trim();

  const headers = new Headers();
  for (const [name, value] of Object.entries(req.headers)) {
    if (HOP_BY_HOP.has(name) || name.startsWith(":")) continue;
    for (const v of Array.isArray(value) ? value : [value]) headers.append(name, v);
  }

  const hasBody = req.method !== "GET" && req.method !== "HEAD";
  return new Request(new URL(req.url, `${proto}://${host}`), {
    method: req.method,
    headers,
    body: hasBody ? Readable.toWeb(req) : undefined,
    duplex: hasBody ? "half" : undefined
  });
}

async function writeResponse(res, response, isHead) {
  const headers = {};
  for (const [name, value] of response.headers) headers[name] = value;
  const setCookie = response.headers.getSetCookie?.() ?? [];
  if (setCookie.length) headers["set-cookie"] = setCookie;

  res.writeHead(response.status, headers);
  if (isHead || !response.body) {
    res.end();
    return;
  }
  await pipeline(Readable.fromWeb(response.body), res);
}

// A client navigating away mid-response is normal traffic, not a fault, so it
// must not fill the journal with stack traces.
const CLIENT_DISCONNECT = new Set([
  "ERR_STREAM_PREMATURE_CLOSE", "ERR_STREAM_DESTROYED",
  "EPIPE", "ECONNRESET", "ABORT_ERR"
]);

const server = createServer(async (req, res) => {
  const isHead = req.method === "HEAD";
  try {
    const response = await worker.fetch(toRequest(req), env, createContext());
    await writeResponse(res, response, isHead);
  } catch (err) {
    if (CLIENT_DISCONNECT.has(err?.code) || CLIENT_DISCONNECT.has(err?.name)) {
      res.destroy();
      return;
    }
    console.error("[request]", req.method, req.url, "-", err?.stack || err);
    if (!res.headersSent) {
      res.writeHead(500, { "content-type": "application/json; charset=utf-8" });
      res.end(JSON.stringify({ error: "Internal error" }));
    } else {
      res.destroy();
    }
  }
});

// --- scheduler -------------------------------------------------------------

let cronTimer = null;
let cronRunning = false;

async function runScheduled(reason) {
  // Skip rather than stack: a slow upstream must not pile runs on top of each other.
  if (cronRunning) {
    console.warn("[cron] previous run still in flight, skipping", reason);
    return;
  }
  cronRunning = true;
  const startedAt = Date.now();
  const ctx = createContext();
  try {
    await worker.scheduled({ cron: "*/5 * * * *", scheduledTime: startedAt }, env, ctx);
    await Promise.allSettled([...pending]);
    console.log(`[cron] ${reason} finished in ${Date.now() - startedAt}ms`);
  } catch (err) {
    console.error("[cron]", err?.stack || err);
  } finally {
    cronRunning = false;
  }
}

// --- lifecycle -------------------------------------------------------------

let shuttingDown = false;

async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`[server] ${signal} received, draining...`);

  if (cronTimer) clearInterval(cronTimer);
  await new Promise((done) => server.close(done));
  await Promise.race([
    Promise.allSettled([...pending]),
    new Promise((done) => setTimeout(done, SHUTDOWN_GRACE_MS))
  ]);
  kv.close();
  console.log("[server] stopped");
  process.exit(0);
}

for (const signal of ["SIGTERM", "SIGINT"]) {
  process.on(signal, () => { shutdown(signal); });
}

server.listen(PORT, HOST, () => {
  console.log(`[server] listening on http://${HOST}:${PORT}`);
  console.log(`[server] assets   ${PUBLIC_DIR}`);
  console.log(`[server] kv       ${KV_PATH}`);
  console.log(`[server] upstream ${env.UPSTREAM_API_BASE || "(default)"}`);

  if (CRON_INTERVAL_MS > 0) {
    console.log(`[server] cron     every ${CRON_INTERVAL_MS}ms`);
    cronTimer = setInterval(() => { runScheduled("tick"); }, CRON_INTERVAL_MS);
    runScheduled("startup"); // warm the caches rather than wait a full interval
  } else {
    console.log("[server] cron     disabled");
  }
});
