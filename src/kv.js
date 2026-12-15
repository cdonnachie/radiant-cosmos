// SQLite-backed stand-in for the Cloudflare Workers KV binding.
//
// Only the surface src/index.js actually uses is implemented:
//   get(key)          -> string | null
//   get(key, "json")  -> parsed value | null
//   put(key, value, { expirationTtl })
//
// Why SQLite rather than a JSON file: most cache keys are a fixed, tiny set,
// but "cosmos:addr:v1:<address>" is one key per address a visitor looks up, so
// the key space is unbounded. Rewriting a whole JSON file on every lookup would
// degrade as that set grows; a row upsert does not.
import { DatabaseSync } from "node:sqlite";

const SWEEP_INTERVAL_MS = 600000; // purge expired rows every 10 minutes

export function createKV(path) {
  const db = new DatabaseSync(path);

  // WAL so a read during the cron's write batch doesn't block.
  db.exec("PRAGMA journal_mode = WAL");
  db.exec("PRAGMA synchronous = NORMAL");
  db.exec(`
    CREATE TABLE IF NOT EXISTS kv (
      key        TEXT PRIMARY KEY,
      value      TEXT NOT NULL,
      expires_at INTEGER
    )
  `);
  db.exec("CREATE INDEX IF NOT EXISTS kv_expires_at ON kv (expires_at)");

  const selectRow = db.prepare("SELECT value, expires_at FROM kv WHERE key = ?");
  const upsertRow = db.prepare(
    `INSERT INTO kv (key, value, expires_at) VALUES (?, ?, ?)
     ON CONFLICT(key) DO UPDATE SET value = excluded.value, expires_at = excluded.expires_at`
  );
  const deleteRow = db.prepare("DELETE FROM kv WHERE key = ?");
  const sweepRows = db.prepare("DELETE FROM kv WHERE expires_at IS NOT NULL AND expires_at <= ?");

  function sweep() {
    try {
      return sweepRows.run(Date.now()).changes;
    } catch (err) {
      console.error("[kv] sweep failed:", err.message);
      return 0;
    }
  }

  sweep();
  const sweepTimer = setInterval(sweep, SWEEP_INTERVAL_MS);
  sweepTimer.unref(); // never hold the process open

  return {
    // Async to match the KV binding's contract, even though SQLite is sync here.
    async get(key, type) {
      let row;
      try {
        row = selectRow.get(key);
      } catch (err) {
        console.error("[kv] get failed:", key, err.message);
        return null;
      }
      if (!row) return null;

      // Expired rows are treated as absent, exactly as KV does, and dropped
      // eagerly so a key read often doesn't wait for the next sweep.
      if (row.expires_at != null && row.expires_at <= Date.now()) {
        try { deleteRow.run(key); } catch (_) { /* best effort */ }
        return null;
      }

      if (type !== "json") return row.value;
      try {
        return JSON.parse(row.value);
      } catch (_) {
        return null; // matches KV: unparseable JSON reads as null
      }
    },

    async put(key, value, options = {}) {
      const ttl = options.expirationTtl;
      const expiresAt = Number.isFinite(ttl) ? Date.now() + Math.max(60, ttl) * 1000 : null;
      try {
        upsertRow.run(key, String(value), expiresAt);
      } catch (err) {
        console.error("[kv] put failed:", key, err.message);
      }
    },

    async delete(key) {
      try { deleteRow.run(key); } catch (err) { console.error("[kv] delete failed:", key, err.message); }
    },

    close() {
      clearInterval(sweepTimer);
      try { db.close(); } catch (_) { /* already closed */ }
    }
  };
}
