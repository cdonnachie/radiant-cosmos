const PHOTONS_PER_RXD = 1e8;
const DAY_NAMES = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];
const DEFAULT_CORE_BASE = "https://radiantcore.org/api";
const DEFAULT_EXPLORER_BASE = "https://radiantexplorer.com";
const MAX_RECENT_TXS = 15;
const TX_BATCH_SIZE = 5;

function decodeHeaderTimestamp(headerHex) {
  if (typeof headerHex !== "string" || headerHex.length < 144) return null;
  const b0 = parseInt(headerHex.slice(136, 138), 16);
  const b1 = parseInt(headerHex.slice(138, 140), 16);
  const b2 = parseInt(headerHex.slice(140, 142), 16);
  const b3 = parseInt(headerHex.slice(142, 144), 16);
  const unixSec = (b0 | (b1 << 8) | (b2 << 16) | (b3 << 24)) >>> 0;
  return Number.isFinite(unixSec) && unixSec > 0 ? unixSec : null;
}

async function safeFetchUpstream(url, timeoutMs = 6000, extraHeaders = {}) {
  const start = Date.now();
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(url, {
      signal: controller.signal,
      headers: {
        Accept: "application/json, text/plain;q=0.9",
        "User-Agent": "RadiantCosmos/1.0",
        ...extraHeaders
      }
    });
    const text = await res.text();
    let body = text;
    try {
      body = JSON.parse(text);
      if (typeof body === "string") {
        try { body = JSON.parse(body); } catch (_) { /* keep plain string */ }
      }
    } catch (_) {
      /* keep raw text */
    }
    return { status: res.status, ok: res.ok, ms: Date.now() - start, body };
  } catch (err) {
    const timedOut = err && err.name === "AbortError";
    return {
      status: timedOut ? 504 : 0,
      ok: false,
      ms: Date.now() - start,
      error: timedOut ? `Timed out after ${timeoutMs}ms` : String(err)
    };
  } finally {
    clearTimeout(timer);
  }
}

// UPSTREAM_API_BASE may point at a self-hosted RXinDexer instance: radiantcore.org/api
// runs the same software, so /blocks/recent, /mempool/info, /glyphs/recent and
// /analytics/* are shape-identical. If the self-hosted box is unreachable we retry
// against the public instance, so a node reboot cannot take the site down with it.
async function fetchCore(coreBase, path, timeoutMs = 6000) {
  const primary = await safeFetchUpstream(`${coreBase}${path}`, timeoutMs);
  if (primary.ok || coreBase === DEFAULT_CORE_BASE) return primary;
  const fallback = await safeFetchUpstream(`${DEFAULT_CORE_BASE}${path}`, timeoutMs);
  return fallback.ok ? { ...fallback, usedFallback: true } : primary;
}

async function mapInBatches(items, batchSize, workerFn) {
  const results = [];
  for (let i = 0; i < items.length; i += batchSize) {
    const slice = items.slice(i, i + batchSize);
    const batchOut = await Promise.all(slice.map(workerFn));
    results.push(...batchOut);
  }
  return results;
}

async function getCached(env, key) {
  if (!env.COSMOS_KV) return null;
  try {
    return await env.COSMOS_KV.get(key, "json");
  } catch (_) {
    return null;
  }
}

async function putCached(env, key, data, ttlSec = 86400) {
  if (!env.COSMOS_KV) return;
  try {
    await env.COSMOS_KV.put(key, JSON.stringify({ updatedAt: Date.now(), data }), {
      expirationTtl: Math.max(60, ttlSec)
    });
  } catch (_) {
    /* ignore KV write errors in dev */
  }
}

function jsonResponse(data, status = 200, cacheSec = 0) {
  return new Response(JSON.stringify(data, null, 2), {
    status,
    headers: {
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": cacheSec > 0 ? `public, max-age=${cacheSec}` : "no-store"
    }
  });
}

function formatCompactRxd(amount) {
  const v = Number(amount || 0);
  if (!Number.isFinite(v) || v <= 0) return "0 RXD";
  if (v >= 1e6) return `${(v / 1e6).toFixed(2)}M RXD`;
  if (v >= 1e3) return `${(v / 1e3).toFixed(1)}k RXD`;
  if (v >= 10)  return `${Math.round(v).toLocaleString("en-US")} RXD`;
  return `${v.toFixed(2)} RXD`;
}

function normalizeGlyphItem(t) {
  const typeId = Number(t.type);
  let assetType = "nft";
  if (typeId === 1) assetType = "ft";
  else if (typeId === 4) assetType = "dmint";

  return {
    type: assetType,
    typeName: t.type_name || assetType.toUpperCase(),
    txid: t.deploy_txid || t.ref || "",
    ref: t.ref || "",
    label: t.ticker || t.name || (t.ref ? `${t.ref.slice(0, 8)}…` : "GLYPH"),
    height: t.deploy_height || null,
    supply: Number(t.current_supply || t.total_supply || 0)
  };
}

function decodeExplorerTx(raw, blockMeta, glyphMap, explorerBase) {
  if (!raw || typeof raw !== "object" || !raw.txid) return null;

  const txid = String(raw.txid);
  const vin = Array.isArray(raw.vin) ? raw.vin : [];
  const vout = Array.isArray(raw.vout) ? raw.vout : [];
  const isCoinbase = vin.some((v) => v && typeof v.coinbase === "string" && v.coinbase.length > 0);

  // 1. Resolve sender input addresses & total input RXD
  const inputTotals = new Map();
  let totalInputRxd = 0;

  if (!isCoinbase) {
    for (const inp of vin) {
      if (!inp || typeof inp !== "object") continue;
      const val = typeof inp.value === "number"
        ? inp.value
        : (typeof inp.valueSat === "number" ? inp.valueSat / PHOTONS_PER_RXD : 0);
      if (Number.isFinite(val) && val > 0) totalInputRxd += val;

      const addr = Array.isArray(inp.addresses) && inp.addresses[0]
        ? String(inp.addresses[0])
        : (typeof inp.address === "string" && inp.address ? inp.address : null);
      if (addr) {
        inputTotals.set(addr, (inputTotals.get(addr) || 0) + (Number.isFinite(val) && val > 0 ? val : 0));
      }
    }
  }

  const sortedInputs = [...inputTotals.entries()].sort((a, b) => b[1] - a[1]);
  const inputAddresses = sortedInputs.slice(0, 12).map(([a]) => a);
  const fromAddress = inputAddresses[0] || null;

  // 2. Resolve recipient outputs, separate change back to sender, and detect Glyph scripts
  const recipientTotals = new Map();
  let totalRxd = 0;
  let changeRxd = 0;
  let firstVoutAddress = null;
  let detectedType = null;

  for (const out of vout) {
    if (!out || typeof out !== "object") continue;
    const val = typeof out.value === "number"
      ? out.value
      : (typeof out.valueSat === "number" ? out.valueSat / PHOTONS_PER_RXD : 0);
    const safeVal = Number.isFinite(val) && val > 0 ? val : 0;
    totalRxd += safeVal;

    const spk = out.scriptPubKey || {};
    const addr = Array.isArray(spk.addresses) && spk.addresses[0]
      ? String(spk.addresses[0])
      : (typeof spk.address === "string" && spk.address ? spk.address : null);

    if (addr) {
      if (!firstVoutAddress) firstVoutAddress = addr;
      if (!isCoinbase && inputTotals.has(addr)) {
        changeRxd += safeVal;
      } else {
        recipientTotals.set(addr, (recipientTotals.get(addr) || 0) + safeVal);
      }
    }

    const asm = typeof spk.asm === "string" ? spk.asm : "";
    if (!detectedType && asm) {
      if (asm.includes("OP_PUSHINPUTREFSINGLETON")) detectedType = "nft";
      else if (asm.includes("OP_PUSHINPUTREF") || asm.includes("OP_STATESEPARATOR")) detectedType = "ft";
    }
  }

  // Self-transfer / consolidation: keep sender as recipient if no external outputs exist
  let sortedRecipients = [...recipientTotals.entries()].sort((a, b) => b[1] - a[1]);
  let spendRxd = sortedRecipients.reduce((sum, [, v]) => sum + v, 0);
  if (sortedRecipients.length === 0 && firstVoutAddress) {
    sortedRecipients = [[firstVoutAddress, totalRxd]];
    spendRxd = totalRxd;
    changeRxd = 0;
  }

  const toAddresses = sortedRecipients.slice(0, 12).map(([a]) => a);
  const toAddress = toAddresses[0] || firstVoutAddress;

  const roundRxd = (n) => Math.round(n * PHOTONS_PER_RXD) / PHOTONS_PER_RXD;
  totalRxd = roundRxd(totalRxd);
  spendRxd = roundRxd(spendRxd);
  changeRxd = roundRxd(changeRxd);
  const feeRxd = !isCoinbase && totalInputRxd > totalRxd
    ? roundRxd(totalInputRxd - totalRxd)
    : 0;

  const glyphMatch = glyphMap ? glyphMap.get(txid) : null;
  const assetType = glyphMatch ? glyphMatch.type : (detectedType || "rxd");
  const typeName = glyphMatch
    ? glyphMatch.typeName
    : (isCoinbase ? "COINBASE" : assetType.toUpperCase());

  const unixSec = Number(raw.time || raw.blocktime || (blockMeta && blockMeta.timestamp) || 0) || null;

  return {
    txid,
    type: assetType,
    typeName,
    isCoinbase,
    amountRxd: spendRxd > 0 ? spendRxd : totalRxd,
    totalOutRxd: totalRxd,
    spendRxd,
    changeRxd,
    feeRxd,
    amountLabel: glyphMatch ? glyphMatch.label : formatCompactRxd(spendRxd > 0 ? spendRxd : totalRxd),
    height: blockMeta ? blockMeta.height : null,
    time: unixSec,
    isoTime: unixSec ? new Date(unixSec * 1000).toISOString() : null,
    vinCount: vin.length,
    voutCount: vout.length,
    fromAddress,
    inputAddresses,
    toAddress,
    toAddresses,
    explorerUrl: `${explorerBase}/tx/${txid}`
  };
}

async function buildRecentTxs(env, explorerBase, recentBlocks, glyphMap = null, limit = MAX_RECENT_TXS, force = false) {
  const blocks = Array.isArray(recentBlocks) ? recentBlocks.slice(0, 3) : [];
  const tipHeight = blocks[0] ? blocks[0].height : null;

  if (!force && tipHeight) {
    const perBlockCached = await getCached(env, `cosmos:txs:height:${tipHeight}`);
    if (perBlockCached && perBlockCached.data && Array.isArray(perBlockCached.data.txs)) {
      return { ...perBlockCached.data, cached: true, stale: false };
    }
  }

  const candidates = [];
  const seenTxids = new Set();

  for (const blk of blocks) {
    if (!blk || !blk.height || candidates.length >= limit) break;

    const hashRes = await safeFetchUpstream(`${explorerBase}/api/getblockhash?index=${blk.height}`, 5000);
    const rawHash = hashRes.ok ? String(hashRes.body || "").replace(/^"|"$/g, "").trim() : "";
    if (!/^[0-9a-f]{64}$/i.test(rawHash)) continue;

    const blockRes = await safeFetchUpstream(`${explorerBase}/api/getblock?hash=${rawHash}`, 6000);
    const txList = blockRes.ok && blockRes.body && Array.isArray(blockRes.body.tx)
      ? blockRes.body.tx
      : [];
    if (!txList.length) continue;

    const blockMeta = {
      height: blk.height,
      timestamp: Number(blockRes.body.time || blk.timestamp || 0) || null
    };

    // Prioritize user transfers (indices 1..N in reverse) ahead of the block's coinbase (index 0)
    const ordered = txList.length > 1
      ? [...txList.slice(1).reverse(), txList[0]]
      : [txList[0]];

    for (const entry of ordered) {
      if (candidates.length >= limit) break;
      const txid = typeof entry === "string" ? entry : (entry && entry.txid ? String(entry.txid) : "");
      if (!/^[0-9a-f]{64}$/i.test(txid) || seenTxids.has(txid)) continue;
      seenTxids.add(txid);
      candidates.push({ txid, blockMeta });
    }
  }

  const decoded = await mapInBatches(candidates, TX_BATCH_SIZE, async ({ txid, blockMeta }) => {
    const res = await safeFetchUpstream(
      `${explorerBase}/api/getrawtransaction?txid=${txid}&decrypt=1`,
      6000
    );
    if (!res.ok || !res.body || typeof res.body !== "object") return null;
    return decodeExplorerTx(res.body, blockMeta, glyphMap, explorerBase);
  });

  const txs = decoded.filter(Boolean);

  if (txs.length > 0) {
    const payload = {
      tipHeight,
      source: "radiantexplorer",
      count: txs.length,
      txs
    };
    if (tipHeight) {
      await putCached(env, `cosmos:txs:height:${tipHeight}`, payload, 3600);
    }
    await putCached(env, "cosmos:txs:latest", payload, 86400);
    return { ...payload, cached: false, stale: false };
  }

  // Stale-if-error fallback
  const fallback = await getCached(env, "cosmos:txs:latest");
  if (fallback && fallback.data && Array.isArray(fallback.data.txs)) {
    return { ...fallback.data, cached: true, stale: true };
  }

  return { tipHeight, source: "radiantexplorer", count: 0, txs: [], cached: false, stale: false };
}

const TRAFFIC_LEDGER_KEY = "cosmos:traffic:ledger";
const MAX_TRAFFIC_BLOCKS_PER_CALL = 12;
const MAX_TRAFFIC_LOOKBACK_BLOCKS = 320;

async function buildTrafficStats(env, coreBase, explorerBase, maxFetch = MAX_TRAFFIC_BLOCKS_PER_CALL) {
  let tipHeight = null;
  let mempoolCount = 0;

  const snap = await getCached(env, "cosmos:snapshot");
  const snapFresh = snap && snap.data && (Date.now() - snap.updatedAt) < 20000;

  if (snapFresh) {
    tipHeight = snap.data.tipHeight;
    mempoolCount = snap.data.mempool ? Number(snap.data.mempool.txCount || 0) : 0;
  } else {
    const [blkRes, memRes] = await Promise.all([
      fetchCore(coreBase, "/blocks/recent?limit=1", 5000),
      fetchCore(coreBase, "/mempool/info", 5000)
    ]);
    const latest = blkRes.ok && blkRes.body && Array.isArray(blkRes.body.blocks)
      ? blkRes.body.blocks[0]
      : null;
    tipHeight = latest ? Number(latest.height) : (snap && snap.data ? snap.data.tipHeight : null);
    mempoolCount = memRes.ok && memRes.body
      ? Number(memRes.body.size || 0)
      : (snap && snap.data && snap.data.mempool ? Number(snap.data.mempool.txCount || 0) : 0);
  }

  if (!tipHeight) return null;

  const stored = await getCached(env, TRAFFIC_LEDGER_KEY);
  const blocks = stored && stored.data && stored.data.blocks && typeof stored.data.blocks === "object"
    ? { ...stored.data.blocks }
    : {};

  const now = new Date();
  const nowSec = Math.floor(now.getTime() / 1000);
  const utcDayStartSec = Math.floor(
    Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()) / 1000
  );
  const window24hStartSec = nowSec - 86400;
  const window1hStartSec = nowSec - 3600;

  // Walk downward from tipHeight to collect missing heights up to 24h back (+10m drift buffer)
  const missingHeights = [];
  const minHeight = Math.max(1, tipHeight - MAX_TRAFFIC_LOOKBACK_BLOCKS);

  for (let h = tipHeight; h >= minHeight; h--) {
    const existing = blocks[String(h)];
    if (existing && typeof existing.t === "number") {
      if (existing.t < window24hStartSec - 600) break;
      continue;
    }
    missingHeights.push(h);
    if (missingHeights.length >= maxFetch) break;
  }

  let fetchedCount = 0;
  if (missingHeights.length > 0) {
    const fetched = await mapInBatches(missingHeights, 4, async (h) => {
      const hashRes = await safeFetchUpstream(`${explorerBase}/api/getblockhash?index=${h}`, 4500);
      const rawHash = hashRes.ok ? String(hashRes.body || "").replace(/^"|"$/g, "").trim() : "";
      if (!/^[0-9a-f]{64}$/i.test(rawHash)) return null;

      const blkRes = await safeFetchUpstream(`${explorerBase}/api/getblock?hash=${rawHash}`, 5000);
      if (!blkRes.ok || !blkRes.body || typeof blkRes.body !== "object") return null;

      const b = blkRes.body;
      const t = Number(b.time || 0);
      const n = typeof b.nTx === "number"
        ? b.nTx
        : (typeof b.txCount === "number"
            ? b.txCount
            : (Array.isArray(b.tx) ? b.tx.length : 0));

      return t > 0 ? { h, t, n } : null;
    });

    for (const item of fetched) {
      if (!item) continue;
      blocks[String(item.h)] = { t: item.t, n: item.n };
      fetchedCount++;
    }
  }

  // Prune entries older than tipHeight - 360 to keep KV payload tiny
  const pruneBelow = tipHeight - 360;
  for (const key of Object.keys(blocks)) {
    if (Number(key) < pruneBelow) delete blocks[key];
  }

  if (fetchedCount > 0) {
    await putCached(env, TRAFFIC_LEDGER_KEY, { tipHeight, blocks }, 86400);
  }

  // Sum contiguous history from tipHeight downward
  let utcDayConfirmed = 0;
  let utcDayBlocks = 0;
  let rolling24hConfirmed = 0;
  let rolling24hBlocks = 0;
  let rolling1hConfirmed = 0;
  let rolling1hBlocks = 0;
  let contiguousOldestTime = null;
  let hitGap = false;

  for (let h = tipHeight; h >= minHeight; h--) {
    const entry = blocks[String(h)];
    if (!entry || typeof entry.t !== "number") {
      hitGap = true;
      continue;
    }
    if (!hitGap) contiguousOldestTime = entry.t;

    if (entry.t >= window1hStartSec) {
      rolling1hConfirmed += entry.n;
      rolling1hBlocks++;
    }
    if (entry.t >= utcDayStartSec) {
      utcDayConfirmed += entry.n;
      utcDayBlocks++;
    }
    if (entry.t >= window24hStartSec) {
      rolling24hConfirmed += entry.n;
      rolling24hBlocks++;
    } else if (!hitGap && entry.t < window24hStartSec - 600) {
      break;
    }
  }

  const syncCompleteUtcDay = contiguousOldestTime !== null && contiguousOldestTime <= utcDayStartSec;
  const syncComplete24h = contiguousOldestTime !== null && contiguousOldestTime <= window24hStartSec;
  const rolling1hTotal = rolling1hConfirmed + mempoolCount;

  return {
    tipHeight,
    mempoolCount,
    fetchedThisCall: fetchedCount,
    blocksCached: Object.keys(blocks).length,
    oldestContiguousIso: contiguousOldestTime ? new Date(contiguousOldestTime * 1000).toISOString() : null,
    syncCompleteUtcDay,
    syncComplete24h,
    utcDay: {
      confirmed: utcDayConfirmed,
      pending: mempoolCount,
      total: utcDayConfirmed + mempoolCount,
      blocks: utcDayBlocks
    },
    rolling1h: {
      confirmed: rolling1hConfirmed,
      pending: mempoolCount,
      total: rolling1hTotal,
      blocks: rolling1hBlocks
    },
    rolling24h: {
      confirmed: rolling24hConfirmed,
      pending: mempoolCount,
      total: rolling24hConfirmed + mempoolCount,
      blocks: rolling24hBlocks
    },
    avgPerMin: Math.max(0, Math.round(rolling1hTotal / 60))
  };
}

async function buildSnapshot(coreBase, explorerBase, env) {
  const [blocksRes, mempoolRes, nftRes, ftRes, dmintRes] = await Promise.all([
    fetchCore(coreBase, "/blocks/recent?limit=6", 6000),
    fetchCore(coreBase, "/mempool/info", 6000),
    fetchCore(coreBase, "/glyphs/recent?limit=6", 6000),
    fetchCore(coreBase, "/glyphs/recent?type_id=1&limit=3", 6000),
    fetchCore(coreBase, "/glyphs/recent?type_id=4&limit=3", 6000)
  ]);

  const rawBlocks = blocksRes.ok && blocksRes.body && Array.isArray(blocksRes.body.blocks)
    ? blocksRes.body.blocks
    : [];

  const recentBlocks = rawBlocks.map((b, i) => {
    const ts = decodeHeaderTimestamp(b.header_hex);
    const prevTs = rawBlocks[i + 1] ? decodeHeaderTimestamp(rawBlocks[i + 1].header_hex) : null;
    return {
      height: b.height,
      timestamp: ts,
      isoTime: ts ? new Date(ts * 1000).toISOString() : null,
      intervalSec: ts && prevTs ? ts - prevTs : null
    };
  });

  const tip = recentBlocks[0] || null;
  if (!tip) return null;

  const mempoolBody = mempoolRes.ok && mempoolRes.body ? mempoolRes.body : null;
  const seenRefs = new Set();
  const stream = [];
  const glyphByTxid = new Map();

  for (const res of [nftRes, ftRes, dmintRes]) {
    const tokens = res.ok && res.body && Array.isArray(res.body.tokens) ? res.body.tokens : [];
    for (const token of tokens) {
      if (!token.ref || seenRefs.has(token.ref)) continue;
      seenRefs.add(token.ref);
      const item = normalizeGlyphItem(token);
      stream.push(item);
      if (item.txid) glyphByTxid.set(item.txid, item);
    }
  }
  stream.sort((a, b) => (b.height || 0) - (a.height || 0));

  const txResult = await buildRecentTxs(env, explorerBase, recentBlocks, glyphByTxid, MAX_RECENT_TXS, false);

  return {
    tipHeight: tip.height,
    tipTimestamp: tip.timestamp,
    tipIso: tip.isoTime,
    recentBlocks,
    mempool: mempoolBody
      ? {
          txCount: Number(mempoolBody.size || 0),
          bytes: Number(mempoolBody.bytes || 0),
          usage: Number(mempoolBody.usage || 0),
          minFee: Number(mempoolBody.mempoolminfee || 0)
        }
      : null,
    txs: txResult.txs,
    stream: stream.slice(0, 12)
  };
}

async function buildActivity7d(coreBase, tipHeight) {
  const res = await fetchCore(coreBase, "/analytics/movement", 12000);
  if (!res.ok || !res.body || !Array.isArray(res.body.series) || res.body.series.length === 0) {
    return null;
  }

  const series = [...res.body.series].sort((a, b) => Number(a.day) - Number(b.day));
  const lastBucketDay = Number(series[series.length - 1].day || 0);
  const blocksPerBucket = tipHeight && lastBucketDay ? Math.round(tipHeight / lastBucketDay) : 144;
  const pairBuckets = blocksPerBucket <= 180;

  const rawDays = [];
  if (pairBuckets) {
    const tail = series.slice(-14);
    for (let i = tail.length - 1; i >= 0; i -= 2) {
      const b = tail[i];
      const a = tail[i - 1];
      rawDays.unshift({
        activeAddresses: Number(b.active_addresses || 0) + (a ? Number(a.active_addresses || 0) : 0),
        newAddresses: Number(b.new_addresses || 0) + (a ? Number(a.new_addresses || 0) : 0),
        coinsMovedRxd: Math.round(
          (Number(b.coins_moved || 0) + (a ? Number(a.coins_moved || 0) : 0)) / PHOTONS_PER_RXD
        )
      });
    }
  } else {
    for (const item of series.slice(-7)) {
      rawDays.push({
        activeAddresses: Number(item.active_addresses || 0),
        newAddresses: Number(item.new_addresses || 0),
        coinsMovedRxd: Math.round(Number(item.coins_moved || 0) / PHOTONS_PER_RXD)
      });
    }
  }

  const now = new Date();
  const todayUtcMs = Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate());
  const days = rawDays.slice(-7).map((d, idx, arr) => {
    const offsetDays = arr.length - 1 - idx;
    const dt = new Date(todayUtcMs - offsetDays * 86400000);
    const yyyy = dt.getUTCFullYear();
    const mm = String(dt.getUTCMonth() + 1).padStart(2, "0");
    const dd = String(dt.getUTCDate()).padStart(2, "0");
    return {
      date: `${yyyy}-${mm}-${dd}`,
      dayLabel: DAY_NAMES[dt.getUTCDay()],
      isToday: offsetDays === 0,
      count: d.activeAddresses,
      activeAddresses: d.activeAddresses,
      newAddresses: d.newAddresses,
      coinsMovedRxd: d.coinsMovedRxd
    };
  });

  const latest = days[days.length - 1] || null;
  const avg7d = days.length
    ? Math.round(days.reduce((sum, d) => sum + d.count, 0) / days.length)
    : 0;

  return {
    bucketMode: pairBuckets ? "paired-144-blocks" : "single-bucket",
    blocksPerBucket,
    avg7d,
    latest24h: latest,
    days
  };
}

// The rich list now comes from the configured RXinDexer instance.
// /analytics/top-addresses scans the AB balance keyspace, which the index
// derives from the UTXO set, so it is as accurate as the node itself.
//
// Two shape differences from the explorer's /api/richlist:
//   * `balance` is in photons, not RXD;
//   * `address` is null when the holder's scriptPubKey is neither P2PKH nor
//     P2SH. That is not an edge case here -- a full repair pass found ~17% of
//     this chain's addresses hold contract-style scripts with no address form,
//     and the index reports null rather than a hashX string that reads like an
//     address but cannot be paid to or looked up.
//
// Deliberately NOT routed through fetchCore(): that helper falls back to
// radiantcore.org/api, which runs the same software and therefore carries the
// same balance-accounting bug this visualizer used to display -- a fallback to
// knowingly wrong figures is worse than no fallback. The explorer's rich list
// is a separate implementation, so the route below uses that as second source.
async function buildRichlist(coreBase, limit) {
  // Over-fetch so holders with no address form can be dropped and the caller
  // still receives `limit` usable rows. The index caps `limit` at 500.
  const want = Math.min(500, limit + 25);
  const res = await safeFetchUpstream(
    `${coreBase}/analytics/top-addresses?limit=${want}`,
    20000
  );
  if (!res.ok || !res.body || !Array.isArray(res.body.rows)) return null;

  const entries = [];
  for (let i = 0; i < res.body.rows.length && entries.length < limit; i++) {
    const row = res.body.rows[i];
    if (!row || !row.address) continue;
    entries.push({
      // The row's true position in the rich list, so dropping a holder with no
      // address form leaves a visible gap instead of silently promoting
      // everyone beneath it.
      rank: i + 1,
      address: String(row.address),
      balance: Number(row.balance || 0) / PHOTONS_PER_RXD,
      // The index tracks balances, not lifetime flows. Null rather than 0 so a
      // caller can tell "not available" from "genuinely zero".
      totalReceived: null,
      totalSent: null,
      txCount: null
    });
  }

  if (entries.length === 0) return null;
  return {
    count: entries.length,
    entries,
    source: "indexer",
    totalAddresses: Number(res.body.total || 0)
  };
}

async function buildMarket(env) {
  const params = new URLSearchParams({
    ids: "radiant",
    vs_currencies: "usd,btc",
    include_market_cap: "true",
    include_24hr_vol: "true",
    include_24hr_change: "true",
    include_last_updated_at: "true"
  });

  const headers = {};
  if (env.COINGECKO_DEMO_API_KEY) {
    headers["x-cg-demo-api-key"] = env.COINGECKO_DEMO_API_KEY;
  }

  const res = await safeFetchUpstream(
    `https://api.coingecko.com/api/v3/simple/price?${params.toString()}`,
    6000,
    headers
  );

  const rxd = res.ok && res.body && res.body.radiant ? res.body.radiant : null;
  if (!rxd || typeof rxd.usd !== "number") {
    return {
      ok: false,
      status: res.status || 502,
      error: res.error || (res.status === 429 ? "CoinGecko rate limited" : "Invalid CoinGecko response")
    };
  }

  const updatedSec = typeof rxd.last_updated_at === "number" ? rxd.last_updated_at : null;
  return {
    ok: true,
    data: {
      symbol: "RXD",
      coinId: "radiant",
      source: "coingecko",
      priceUsd: rxd.usd,
      priceBtc: typeof rxd.btc === "number" ? rxd.btc : null,
      change24h: typeof rxd.usd_24h_change === "number" ? rxd.usd_24h_change : null,
      volume24hUsd: typeof rxd.usd_24h_vol === "number" ? rxd.usd_24h_vol : null,
      marketCapUsd: typeof rxd.usd_market_cap === "number" ? rxd.usd_market_cap : null,
      lastUpdatedAt: updatedSec,
      lastUpdatedIso: updatedSec ? new Date(updatedSec * 1000).toISOString() : null
    }
  };
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const coreBase = (env.UPSTREAM_API_BASE || DEFAULT_CORE_BASE).replace(/\/+$/, "");
    const explorerBase = (env.EXPLORER_API_BASE || DEFAULT_EXPLORER_BASE).replace(/\/+$/, "");

    if (url.pathname === "/api/health") {
      const now = new Date().toISOString();
      const deep = url.searchParams.get("deep") === "1";

      // Probe the CONFIGURED upstream. fetchCore() is deliberately not used
      // here: it falls back to DEFAULT_CORE_BASE, so a dead self-hosted indexer
      // would be reported healthy on the strength of the public one answering
      // in its place -- which is exactly the failure this endpoint must catch.
      const probe = await safeFetchUpstream(`${coreBase}/blocks/recent?limit=1`, 5000);
      const latest = probe.ok && probe.body && Array.isArray(probe.body.blocks)
        ? probe.body.blocks[0]
        : null;
      const tipHeight = latest ? Number(latest.height) : null;
      // A 200 carrying junk is not health, so the tip has to parse as a height.
      const upstreamOk = Number.isFinite(tipHeight) && tipHeight > 0;

      // The read path is exercised on every call; the write path only on
      // ?deep=1. /api/health is unauthenticated, and on Workers an unbounded
      // write per request is a free-tier quota drain.
      let kvOk = false;
      let kvWriteOk = null;
      if (env.COSMOS_KV) {
        try {
          if (deep) {
            await env.COSMOS_KV.put("health:last_check", now, { expirationTtl: 300 });
            kvWriteOk = (await env.COSMOS_KV.get("health:last_check")) === now;
            kvOk = kvWriteOk;
          } else {
            await env.COSMOS_KV.get("health:last_check");
            kvOk = true;
          }
        } catch (_) {
          kvOk = false;
        }
      }

      const ok = upstreamOk && kvOk;
      // 503 when unhealthy, so `curl -f`, uptime monitors and container probes
      // register a failure instead of a 200 that merely contains "ok": false.
      return jsonResponse({
        ok,
        timestamp: now,
        upstream: {
          base: coreBase,
          ok: upstreamOk,
          status: probe.status,
          latencyMs: probe.ms,
          tipHeight: upstreamOk ? tipHeight : null,
          error: upstreamOk ? null : (probe.error || `unexpected response from ${coreBase}`)
        },
        explorer: explorerBase,
        kv: { ok: kvOk, writeOk: kvWriteOk }
      }, ok ? 200 : 503);
    }

    // 1. Live Snapshot (Block Capacitor + Mempool + Individual Decoded TXs + Glyph Stream)
    if (url.pathname === "/api/cosmos/snapshot") {
      const nowMs = Date.now();
      const force = url.searchParams.get("refresh") === "1";
      const cached = await getCached(env, "cosmos:snapshot");
      const fresh = !force && Boolean(cached && cached.data && (nowMs - cached.updatedAt) < 15000);

      let data = fresh ? cached.data : null;
      let servedFromCache = fresh;
      let stale = false;

      if (!fresh) {
        const built = await buildSnapshot(coreBase, explorerBase, env);
        const cachedHeight = cached && cached.data ? Number(cached.data.tipHeight || 0) : 0;
        const builtHeight = built ? Number(built.tipHeight || 0) : 0;

        // Prevent an out-of-sync upstream node from rolling tipHeight backward
        if (built && builtHeight >= cachedHeight) {
          data = built;
          ctx.waitUntil(putCached(env, "cosmos:snapshot", data, 3600));
        } else if (cached && cached.data) {
          data = cached.data;
          servedFromCache = true;
          stale = true;
        }
      }

      if (!data) {
        return jsonResponse({ ok: false, error: "Upstream unavailable" }, 502, 0);
      }

      // Compute after buildSnapshot() settles so network latency does not skew the clock
      const nowSec = Math.floor(Date.now() / 1000);
      const secondsSinceTip = typeof data.tipTimestamp === "number" && data.tipTimestamp > 0
        ? Math.max(0, nowSec - data.tipTimestamp)
        : (typeof data.secondsSinceTip === "number" ? data.secondsSinceTip : null);

      // Spread ...data FIRST so freshly computed secondsSinceTip always wins
      return jsonResponse({
        ...data,
        ok: true,
        cached: servedFromCache,
        stale,
        secondsSinceTip
      }, 200, 0);
    }

    // 2. Individual Decoded Mainnet Transactions (radiantexplorer.com getrawtransaction?decrypt=1)
    if (url.pathname === "/api/cosmos/txs") {
      const force = url.searchParams.get("refresh") === "1";
      let snap = await getCached(env, "cosmos:snapshot");
      let recentBlocks = snap && snap.data && Array.isArray(snap.data.recentBlocks)
        ? snap.data.recentBlocks
        : null;

      if (!recentBlocks || !recentBlocks.length) {
        const blocksRes = await fetchCore(coreBase, "/blocks/recent?limit=3", 6000);
        const rawBlocks = blocksRes.ok && blocksRes.body && Array.isArray(blocksRes.body.blocks)
          ? blocksRes.body.blocks
          : [];
        recentBlocks = rawBlocks.map((b) => ({
          height: b.height,
          timestamp: decodeHeaderTimestamp(b.header_hex)
        }));
      }

      const txResult = await buildRecentTxs(env, explorerBase, recentBlocks, null, MAX_RECENT_TXS, force);
      return jsonResponse({ ok: txResult.count > 0, ...txResult }, txResult.count > 0 ? 200 : 502, 15);
    }

    // 3. 7-Day Activity Chart + 24H Totals
    if (url.pathname === "/api/cosmos/activity-7d") {
      const force = url.searchParams.get("refresh") === "1";
      const cached = await getCached(env, "cosmos:activity7d");
      const fresh = !force && cached && (Date.now() - cached.updatedAt) < 300000;
      let data = fresh ? cached.data : null;

      if (!data) {
        const snap = await getCached(env, "cosmos:snapshot");
        const tipHeight = snap && snap.data ? snap.data.tipHeight : 488841;
        data = await buildActivity7d(coreBase, tipHeight);
        if (data) {
          ctx.waitUntil(putCached(env, "cosmos:activity7d", data, 86400));
        } else if (cached) {
          data = cached.data;
        }
      }

      if (!data) return jsonResponse({ ok: false, error: "Activity data unavailable" }, 502);
      return jsonResponse({ ok: true, cached: Boolean(fresh), ...data }, 200, 60);
    }

    // 4. Live RXD Market Data (CoinGecko, 60s soft KV cache + stale-if-error)
    if (url.pathname === "/api/cosmos/market") {
      const force = url.searchParams.get("refresh") === "1";
      const cached = await getCached(env, "cosmos:market");
      const fresh = !force && cached && (Date.now() - cached.updatedAt) < 60000;

      if (fresh) {
        return jsonResponse({ ok: true, cached: true, stale: false, ...cached.data }, 200, 30);
      }

      const result = await buildMarket(env);
      if (result.ok) {
        ctx.waitUntil(putCached(env, "cosmos:market", result.data, 86400));
        return jsonResponse({ ok: true, cached: false, stale: false, ...result.data }, 200, 30);
      }

      if (cached && cached.data) {
        return jsonResponse({
          ok: true,
          cached: true,
          stale: true,
          upstreamStatus: result.status,
          ...cached.data
        }, 200, 15);
      }

      return jsonResponse({
        ok: false,
        upstreamStatus: result.status,
        error: result.error || "Market data unavailable"
      }, result.status === 429 ? 429 : 502);
    }

    // 5. Live Mainnet Top-100 Richlist (15-min fresh, 24h stale fallback)
    if (url.pathname === "/api/cosmos/richlist") {
      const force = url.searchParams.get("refresh") === "1";
      const limit = Math.min(100, Math.max(10, Number(url.searchParams.get("limit") || 100)));
      // v2: balances now come from the indexer in photons and are converted
      // here, so a v1 payload cached from the explorer must not be reused.
      const cacheKey = `cosmos:richlist:v2:${limit}`;
      const cached = await getCached(env, cacheKey);
      const fresh = !force && Boolean(cached && cached.data && (Date.now() - cached.updatedAt) < 900000);

      let data = fresh ? cached.data : null;
      let servedFromCache = fresh;
      let stale = false;

      if (!fresh) {
        data = await buildRichlist(coreBase, limit);

        if (!data) {
          // Second source: the explorer's own rich list, a separate
          // implementation that also carries lifetime totals the index does
          // not track.
          const res = await safeFetchUpstream(`${explorerBase}/api/richlist?limit=${limit}`, 6000);
          if (res.ok && Array.isArray(res.body) && res.body.length > 0) {
            const entries = res.body
              .filter((item) => item && item.address)
              .slice(0, limit)
              .map((item, idx) => ({
                rank: idx + 1,
                address: String(item.address),
                balance: Number(parseFloat(item.balance) || 0),
                totalReceived: Number(parseFloat(item.total_received) || 0),
                totalSent: Number(parseFloat(item.total_sent) || 0),
                txCount: Number(item.tx_count || 0)
              }));
            data = { count: entries.length, entries, source: "explorer" };
          }
        }

        if (data) {
          ctx.waitUntil(putCached(env, cacheKey, data, 86400));
        } else if (cached && cached.data) {
          data = cached.data;
          servedFromCache = true;
          stale = true;
        }
      }

      if (!data) return jsonResponse({ ok: false, error: "Richlist unavailable" }, 502, 0);
      return jsonResponse({ ok: true, cached: servedFromCache, stale, ...data }, 200, 60);
    }
    // 6. Live Mainnet 24H / UTC-Day / 1H Transaction Volume (KV Rolling Block Ledger)
    if (url.pathname === "/api/cosmos/traffic") {
      const data = await buildTrafficStats(env, coreBase, explorerBase, MAX_TRAFFIC_BLOCKS_PER_CALL);
      if (!data) return jsonResponse({ ok: false, error: "Traffic ledger unavailable" }, 502);
      return jsonResponse({ ok: true, ...data }, 200, 0);
    }

    // 6. Live Address Probe for Crosshair Hover (Balance + Last TX Date, 2-min fresh)
    if (url.pathname === "/api/cosmos/address") {
      const addr = String(url.searchParams.get("addr") || "").trim();
      if (!/^[13][a-km-zA-HJ-NP-Z1-9]{25,34}$/.test(addr)) {
        return jsonResponse({ ok: false, error: "Invalid Radiant address" }, 400, 0);
      }

      const force = url.searchParams.get("refresh") === "1";
      const cacheKey = `cosmos:addr:v1:${addr}`;
      const cached = await getCached(env, cacheKey);
      const fresh = !force && Boolean(cached && cached.data && (Date.now() - cached.updatedAt) < 120000);

      let data = fresh ? cached.data : null;
      let servedFromCache = fresh;
      let stale = false;

      if (!fresh) {
        const res = await safeFetchUpstream(`${explorerBase}/api/address/${addr}`, 12000);
        if (res.ok && res.body && typeof res.body === "object") {
          const b = res.body;
          const txs = Array.isArray(b.transactions) ? b.transactions : [];
          let lastTxTimestamp = null;
          let lastTxid = null;

          for (const tx of txs) {
            if (!tx || typeof tx !== "object") continue;
            const ts = Number(tx.blocktime || tx.time || 0);
            if (ts > 0 && (lastTxTimestamp === null || ts > lastTxTimestamp)) {
              lastTxTimestamp = ts;
              lastTxid = tx.txid ? String(tx.txid) : lastTxid;
            }
          }

          data = {
            address: String(b.address || addr),
            balance: Number(parseFloat(b.balance) || 0),
            totalReceived: Number(parseFloat(b.totalReceived ?? b.total_received) || 0),
            totalSent: Number(parseFloat(b.totalSent ?? b.total_sent) || 0),
            txCount: Number(b.txs ?? b.tx_count ?? 0),
            lastTxTimestamp,
            lastTxIso: lastTxTimestamp ? new Date(lastTxTimestamp * 1000).toISOString() : null,
            lastTxid,
            explorerUrl: `${explorerBase}/address/${addr}`
          };
          ctx.waitUntil(putCached(env, cacheKey, data, 3600));
        } else if (cached && cached.data) {
          data = cached.data;
          servedFromCache = true;
          stale = true;
        }
      }

      if (!data) return jsonResponse({ ok: false, error: "Address lookup unavailable" }, 502, 0);
      return jsonResponse({ ok: true, cached: servedFromCache, stale, ...data }, 200, 30);
    }

    if (url.pathname.startsWith("/api/")) {
      return jsonResponse({ error: "Route not found" }, 404);
    }

    return env.ASSETS.fetch(request);
  },

  async scheduled(controller, env, ctx) {
    const coreBase = (env.UPSTREAM_API_BASE || DEFAULT_CORE_BASE).replace(/\/+$/, "");
    const explorerBase = (env.EXPLORER_API_BASE || DEFAULT_EXPLORER_BASE).replace(/\/+$/, "");

    ctx.waitUntil((async () => {
      // 1. Fetch snapshot, market & check activity cache in parallel (isolated from each other)
      const [snapRes, marketRes, actCachedRes] = await Promise.allSettled([
        buildSnapshot(coreBase, explorerBase, env),
        buildMarket(env),
        getCached(env, "cosmos:activity7d")
      ]);

      const snap = snapRes.status === "fulfilled" ? snapRes.value : null;
      const market = marketRes.status === "fulfilled" ? marketRes.value : null;
      const actEntry = actCachedRes.status === "fulfilled" ? actCachedRes.value : null;

      // 2. Write snapshot BEFORE buildTrafficStats so it reuses the fresh KV snapshot
      //    instead of issuing 2 redundant /blocks/recent & /mempool/info requests
      const writes = [];
      if (snap) writes.push(putCached(env, "cosmos:snapshot", snap, 3600));
      if (market && market.ok) writes.push(putCached(env, "cosmos:market", market.data, 86400));
      if (writes.length) await Promise.all(writes);

      // 3. Backfill traffic ledger (8 blocks = 16 subrequests max) & refresh 7D activity only every 10m
      const actStale = !actEntry || (Date.now() - actEntry.updatedAt) >= 600000;
      const tipHeight = snap ? snap.tipHeight : 488841;

      const stage2 = [
        buildTrafficStats(env, coreBase, explorerBase, 8)
      ];
      if (actStale) {
        stage2.push(
          buildActivity7d(coreBase, tipHeight).then((act) =>
            act ? putCached(env, "cosmos:activity7d", act, 86400) : null
          )
        );
      }

      await Promise.allSettled(stage2);
    })());
  }
};