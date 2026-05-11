#!/usr/bin/env node
'use strict';

/**
 * Email Queue API — Stress Test
 *
 * Benchmarks the email queue pipeline from 100 to 1,000,000 emails,
 * isolating bottlenecks at each layer.
 *
 * Usage:
 *   node --expose-gc --max-old-space-size=4096 smtp/tests/stress-test.js
 *
 * CLI flags:
 *   --http-only      Run only the HTTP end-to-end phase
 *   --direct-only    Run only the direct (non-HTTP) phases
 *   --no-db          Skip database tests
 *   --levels=100,1000  Override test levels
 *   --cleanup        Delete test data after finishing
 */

const crypto = require('crypto');
const http = require('http');
const { performance } = require('perf_hooks');

// ---------------------------------------------------------------------------
// CLI flag parsing
// ---------------------------------------------------------------------------
const args = process.argv.slice(2);
const flags = {
  httpOnly: args.includes('--http-only'),
  directOnly: args.includes('--direct-only'),
  noDb: args.includes('--no-db'),
  cleanup: args.includes('--cleanup'),
};

const levelsArg = args.find((a) => a.startsWith('--levels='));
const DEFAULT_LEVELS = [100, 1_000, 10_000, 100_000, 500_000, 1_000_000];
const LEVELS = levelsArg
  ? levelsArg.split('=')[1].split(',').map(Number)
  : DEFAULT_LEVELS;

// ---------------------------------------------------------------------------
// Lazy-loaded external dependencies (only when needed)
// ---------------------------------------------------------------------------
let xss, mysql, dotenv;

function loadXss() {
  if (!xss) xss = require('xss');
  return xss;
}

function loadMysql() {
  if (!mysql) mysql = require('mysql2/promise');
  return mysql;
}

function loadDotenv() {
  if (!dotenv) {
    dotenv = require('dotenv');
    dotenv.config({ path: require('path').resolve(__dirname, '..', '.env') });
  }
}

// ---------------------------------------------------------------------------
// Constants matching the application code
// ---------------------------------------------------------------------------
const EMAIL_REGEX = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const BATCH_SIZE = 5_000;
const CHUNK_SIZE = 10_000;
const SERVER_PORT = 8000;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Force a garbage collection if --expose-gc was used. */
function tryGc() {
  if (typeof global.gc === 'function') global.gc();
}

/** Return current memory snapshot. */
function memSnapshot() {
  const m = process.memoryUsage();
  return { rss: m.rss, heapUsed: m.heapUsed, heapTotal: m.heapTotal };
}

/** Human-readable byte size. */
function fmtBytes(b) {
  if (b < 1024) return `${b} B`;
  if (b < 1024 * 1024) return `${(b / 1024).toFixed(1)} KB`;
  if (b < 1024 * 1024 * 1024) return `${(b / (1024 * 1024)).toFixed(1)} MB`;
  return `${(b / (1024 * 1024 * 1024)).toFixed(2)} GB`;
}

/** Human-readable time in ms or s. */
function fmtTime(ms) {
  if (ms < 1000) return `${ms.toFixed(1)} ms`;
  return `${(ms / 1000).toFixed(2)} s`;
}

/** Format a number with commas. */
function fmtNum(n) {
  return n.toLocaleString('en-US');
}

/** Generate test email addresses. */
function generateEmails(count) {
  const emails = new Array(count);
  for (let i = 0; i < count; i++) {
    emails[i] = `stresstest${i}@benchmark-domain.test`;
  }
  return emails;
}

/** Generate the idempotency key exactly as the controller does. */
function generateIdempotencyKey(email, subject, message) {
  const timeWindow = Math.floor(Date.now() / (5 * 60 * 1000));
  const raw = `${email}:${subject}:${message}:${timeWindow}`;
  return crypto.createHash('sha256').update(raw).digest('hex');
}

// ---------------------------------------------------------------------------
// Event-loop lag monitor
// ---------------------------------------------------------------------------
class EventLoopMonitor {
  constructor(intervalMs = 50) {
    this.intervalMs = intervalMs;
    this.samples = [];
    this._timer = null;
    this._last = 0;
  }

  start() {
    this.samples = [];
    this._last = performance.now();
    this._tick = () => {
      const now = performance.now();
      const lag = now - this._last - this.intervalMs;
      if (lag > 0) this.samples.push(lag);
      this._last = now;
      this._timer = setTimeout(this._tick, this.intervalMs);
    };
    this._timer = setTimeout(this._tick, this.intervalMs);
  }

  stop() {
    if (this._timer) clearTimeout(this._timer);
    this._timer = null;
  }

  stats() {
    if (this.samples.length === 0) {
      return { min: 0, avg: 0, max: 0, p99: 0, count: 0 };
    }
    const sorted = [...this.samples].sort((a, b) => a - b);
    const sum = sorted.reduce((a, b) => a + b, 0);
    return {
      min: sorted[0],
      avg: sum / sorted.length,
      max: sorted[sorted.length - 1],
      p99: sorted[Math.floor(sorted.length * 0.99)],
      count: sorted.length,
    };
  }
}

// ---------------------------------------------------------------------------
// ASCII table helpers
// ---------------------------------------------------------------------------
function printTable(headers, rows) {
  const widths = headers.map((h, i) =>
    Math.max(h.length, ...rows.map((r) => String(r[i]).length))
  );
  const sep = widths.map((w) => '-'.repeat(w + 2)).join('+');
  const fmtRow = (r) =>
    r.map((c, i) => ` ${String(c).padStart(widths[i])} `).join('|');

  console.log(sep);
  console.log(fmtRow(headers));
  console.log(sep);
  rows.forEach((r) => console.log(fmtRow(r)));
  console.log(sep);
}

function sectionHeader(title) {
  const line = '='.repeat(70);
  console.log(`\n${line}`);
  console.log(`  ${title}`);
  console.log(line);
}

// ---------------------------------------------------------------------------
// Phase 1: JSON Serialize / Parse Benchmark
// ---------------------------------------------------------------------------
async function phase1(levels) {
  sectionHeader('Phase 1: JSON Serialize / Parse Benchmark');
  const rows = [];

  for (const count of levels) {
    const emails = generateEmails(count);
    const payload = {
      subject: 'Stress Test Subject',
      message: '<p>Stress test message body</p>',
      email: emails.join(','),
    };

    tryGc();
    const memBefore = memSnapshot();
    const monitor = new EventLoopMonitor();
    monitor.start();

    const t0 = performance.now();
    const jsonStr = JSON.stringify(payload);
    const tStringify = performance.now() - t0;

    const payloadBytes = Buffer.byteLength(jsonStr, 'utf-8');

    const t1 = performance.now();
    JSON.parse(jsonStr);
    const tParse = performance.now() - t1;

    monitor.stop();
    const memAfter = memSnapshot();
    const lag = monitor.stats();

    rows.push([
      fmtNum(count),
      fmtBytes(payloadBytes),
      fmtTime(tStringify),
      fmtTime(tParse),
      fmtTime(tStringify + tParse),
      fmtBytes(memAfter.rss - memBefore.rss),
      fmtBytes(memAfter.heapUsed - memBefore.heapUsed),
      `${lag.avg.toFixed(1)}/${lag.max.toFixed(1)}/${lag.p99.toFixed(1)}`,
    ]);
  }

  printTable(
    ['Emails', 'Payload', 'Stringify', 'Parse', 'Total', 'RSS Δ', 'Heap Δ', 'Lag avg/max/p99 ms'],
    rows
  );

  return rows;
}

// ---------------------------------------------------------------------------
// Phase 2: Validator Benchmark (XSS + Regex)
// ---------------------------------------------------------------------------
async function phase2(levels) {
  sectionHeader('Phase 2: Validator Benchmark (XSS + Regex)');
  const sanitize = loadXss();
  const rows = [];

  for (const count of levels) {
    const emails = generateEmails(count);
    const commaString = emails.join(',');

    tryGc();
    const memBefore = memSnapshot();
    const monitor = new EventLoopMonitor();
    monitor.start();

    // Split phase
    const tSplit0 = performance.now();
    const rawEmails = commaString.split(',');
    const tSplit = performance.now() - tSplit0;

    // Sanitize + validate phase (chunked, matching validator logic)
    const validEmails = [];
    const invalidEmails = [];

    const tSanitize0 = performance.now();
    for (let i = 0; i < rawEmails.length; i += CHUNK_SIZE) {
      const chunk = rawEmails.slice(i, i + CHUNK_SIZE);
      await new Promise((resolve) => setImmediate(resolve));

      for (const raw of chunk) {
        const cleaned = typeof raw === 'string' ? sanitize(raw.trim()) : raw;
        if (EMAIL_REGEX.test(cleaned)) {
          validEmails.push(cleaned);
        } else {
          invalidEmails.push(cleaned);
        }
      }
    }
    const tSanitize = performance.now() - tSanitize0;

    monitor.stop();
    const memAfter = memSnapshot();
    const lag = monitor.stats();

    rows.push([
      fmtNum(count),
      fmtTime(tSplit),
      fmtTime(tSanitize),
      fmtTime(tSplit + tSanitize),
      `${fmtNum(validEmails.length)}/${fmtNum(invalidEmails.length)}`,
      fmtNum(Math.round((count / ((tSplit + tSanitize) / 1000)))),
      fmtBytes(memAfter.heapUsed - memBefore.heapUsed),
      `${lag.avg.toFixed(1)}/${lag.max.toFixed(1)}/${lag.p99.toFixed(1)}`,
    ]);
  }

  printTable(
    ['Emails', 'Split', 'Sanitize+Validate', 'Total', 'Valid/Invalid', 'Throughput/s', 'Heap Δ', 'Lag avg/max/p99 ms'],
    rows
  );

  return rows;
}

// ---------------------------------------------------------------------------
// Phase 3: SHA-256 Idempotency Key Benchmark
// ---------------------------------------------------------------------------
async function phase3(levels) {
  sectionHeader('Phase 3: SHA-256 Idempotency Key Benchmark');
  const rows = [];
  const subject = 'Stress Test Subject';
  const message = '<p>Stress test message body</p>';

  for (const count of levels) {
    const emails = generateEmails(count);

    tryGc();
    const memBefore = memSnapshot();
    const monitor = new EventLoopMonitor();
    monitor.start();

    const t0 = performance.now();
    const keys = new Array(count);
    for (let i = 0; i < count; i++) {
      keys[i] = generateIdempotencyKey(emails[i], subject, message);
    }
    const elapsed = performance.now() - t0;

    monitor.stop();
    const memAfter = memSnapshot();
    const lag = monitor.stats();

    rows.push([
      fmtNum(count),
      fmtTime(elapsed),
      fmtNum(Math.round(count / (elapsed / 1000))),
      fmtBytes(memAfter.heapUsed - memBefore.heapUsed),
      `${lag.avg.toFixed(1)}/${lag.max.toFixed(1)}/${lag.p99.toFixed(1)}`,
    ]);
  }

  printTable(
    ['Emails', 'Total Time', 'Hashes/sec', 'Heap Δ', 'Lag avg/max/p99 ms'],
    rows
  );

  return rows;
}

// ---------------------------------------------------------------------------
// Phase 4: Database Insert Benchmark
// ---------------------------------------------------------------------------
async function phase4(levels) {
  sectionHeader('Phase 4: Database Insert Benchmark');
  loadDotenv();
  const mysqlMod = loadMysql();

  let pool;
  try {
    pool = mysqlMod.createPool({
      host: process.env.DB_HOST,
      user: process.env.DB_USER,
      password: process.env.DB_PASSWORD,
      database: process.env.DB_NAME,
      waitForConnections: true,
      connectionLimit: 20,
      queueLimit: 0,
    });
    // Quick connectivity test
    const conn = await pool.getConnection();
    conn.release();
  } catch (err) {
    console.log(`  ⚠ Cannot connect to database: ${err.message}`);
    console.log('  Skipping Phase 4. Use --no-db to suppress this.');
    return null;
  }

  const rows = [];
  const subject = 'Stress Test Subject';
  const message = '<p>Stress test message body</p>';

  // Commit every TXN_BATCH_COUNT batches to avoid exceeding InnoDB lock table size.
  // Each batch is BATCH_SIZE rows, so this commits every TXN_BATCH_COUNT * 5,000 rows.
  const TXN_BATCH_COUNT = 10; // commit every 50,000 rows

  for (const count of levels) {
    const emails = generateEmails(count);
    const connection = await pool.getConnection();

    tryGc();
    const memBefore = memSnapshot();
    const monitor = new EventLoopMonitor();
    monitor.start();

    let totalQueued = 0;
    let totalDuplicates = 0;
    let insertTime = 0;
    let commitTime = 0;
    let batchesSinceCommit = 0;

    const tTotal0 = performance.now();
    await connection.beginTransaction();

    for (let i = 0; i < emails.length; i += BATCH_SIZE) {
      const batch = emails.slice(i, i + BATCH_SIZE);
      const placeholders = batch.map(() => '(?, ?, ?, ?, ?)').join(', ');
      const sql = `INSERT IGNORE INTO email_queue (email_address, subject, message, idempotency_key, status) VALUES ${placeholders}`;

      const values = [];
      for (const email of batch) {
        values.push(email, subject, message, generateIdempotencyKey(email, subject, message), 'pending');
      }

      const tInsert0 = performance.now();
      const [result] = await connection.query(sql, values);
      insertTime += performance.now() - tInsert0;

      totalQueued += result.affectedRows;
      totalDuplicates += batch.length - result.affectedRows;

      batchesSinceCommit++;

      // Intermediate commit to avoid exceeding InnoDB lock table size
      if (batchesSinceCommit >= TXN_BATCH_COUNT && i + BATCH_SIZE < emails.length) {
        const tc0 = performance.now();
        await connection.commit();
        commitTime += performance.now() - tc0;
        await connection.beginTransaction();
        batchesSinceCommit = 0;
      }

      await new Promise((resolve) => setImmediate(resolve));
    }

    const tCommit0 = performance.now();
    await connection.commit();
    commitTime += performance.now() - tCommit0;

    const tTotal = performance.now() - tTotal0;

    monitor.stop();
    const memAfter = memSnapshot();
    const lag = monitor.stats();

    // Cleanup test data for this run
    if (flags.cleanup) {
      await connection.query(
        `DELETE FROM email_queue WHERE email_address LIKE 'stresstest%@benchmark-domain.test'`
      );
    }

    connection.release();

    rows.push([
      fmtNum(count),
      fmtTime(insertTime),
      fmtTime(commitTime),
      fmtTime(tTotal),
      fmtNum(Math.round(count / (tTotal / 1000))),
      `${fmtNum(totalQueued)}/${fmtNum(totalDuplicates)}`,
      fmtBytes(memAfter.heapUsed - memBefore.heapUsed),
      `${lag.avg.toFixed(1)}/${lag.max.toFixed(1)}/${lag.p99.toFixed(1)}`,
    ]);
  }

  // Final cleanup if requested
  if (flags.cleanup) {
    const conn = await pool.getConnection();
    await conn.query(
      `DELETE FROM email_queue WHERE email_address LIKE 'stresstest%@benchmark-domain.test'`
    );
    conn.release();
    console.log('  Test data cleaned up.');
  }

  await pool.end();

  printTable(
    ['Emails', 'Insert Time', 'Commit Time', 'Total', 'Inserts/sec', 'Queued/Dup', 'Heap Δ', 'Lag avg/max/p99 ms'],
    rows
  );

  return rows;
}

// ---------------------------------------------------------------------------
// Phase 5: Full HTTP End-to-End Test
// ---------------------------------------------------------------------------
async function phase5(levels) {
  sectionHeader('Phase 5: Full HTTP End-to-End Test');

  // Check if server is running
  const serverUp = await new Promise((resolve) => {
    const req = http.get(`http://localhost:${SERVER_PORT}/`, (res) => {
      let body = '';
      res.on('data', (d) => (body += d));
      res.on('end', () => resolve(true));
    });
    req.on('error', () => resolve(false));
    req.setTimeout(3000, () => {
      req.destroy();
      resolve(false);
    });
  });

  if (!serverUp) {
    console.log(`  Server not running on port ${SERVER_PORT}. Skipping Phase 5.`);
    console.log(`  Start the server first: node smtp/server.js`);
    return null;
  }

  const rows = [];
  const subject = 'Stress Test Subject';
  const message = '<p>Stress test message body</p>';

  for (const count of levels) {
    const emails = generateEmails(count);
    const payload = JSON.stringify({
      subject,
      message,
      email: emails.join(','),
    });

    tryGc();
    const memBefore = memSnapshot();
    const monitor = new EventLoopMonitor();
    monitor.start();

    const result = await new Promise((resolve) => {
      const t0 = performance.now();
      let ttfb = 0;

      const req = http.request(
        {
          hostname: 'localhost',
          port: SERVER_PORT,
          path: '/create-email-queue',
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'Content-Length': Buffer.byteLength(payload),
          },
          timeout: 600_000, // 10-minute timeout for large payloads
        },
        (res) => {
          ttfb = performance.now() - t0;
          let body = '';
          res.on('data', (d) => (body += d));
          res.on('end', () => {
            const totalTime = performance.now() - t0;
            let parsed = {};
            try {
              parsed = JSON.parse(body);
            } catch (e) {
              parsed = { error: body.substring(0, 200) };
            }
            resolve({ ttfb, totalTime, statusCode: res.statusCode, body: parsed });
          });
        }
      );

      req.on('error', (err) => {
        resolve({ ttfb: 0, totalTime: performance.now() - t0, statusCode: 0, body: { error: err.message } });
      });

      req.write(payload);
      req.end();
    });

    monitor.stop();
    const memAfter = memSnapshot();
    const lag = monitor.stats();

    const b = result.body;
    const queued = b.totalQueued ?? '-';
    const dups = b.totalDuplicates ?? '-';
    const invalid = b.totalInvalid ?? 0;

    rows.push([
      fmtNum(count),
      result.statusCode,
      fmtTime(result.ttfb),
      fmtTime(result.totalTime),
      fmtNum(Math.round(count / (result.totalTime / 1000))),
      `${fmtNum(queued)}/${fmtNum(dups)}/${fmtNum(invalid)}`,
      fmtBytes(memAfter.rss - memBefore.rss),
      `${lag.avg.toFixed(1)}/${lag.max.toFixed(1)}/${lag.p99.toFixed(1)}`,
    ]);
  }

  printTable(
    ['Emails', 'Status', 'TTFB', 'Total', 'Throughput/s', 'Queued/Dup/Invalid', 'RSS Δ', 'Lag avg/max/p99 ms'],
    rows
  );

  return rows;
}

// ---------------------------------------------------------------------------
// Bottleneck Analysis
// ---------------------------------------------------------------------------
function bottleneckAnalysis(results) {
  sectionHeader('Bottleneck Analysis');

  const phaseData = [results.phase1, results.phase2, results.phase3, results.phase4, results.phase5];

  // Use the largest common level for comparison
  const availablePhases = phaseData.filter((p) => p !== null && p !== undefined);
  if (availablePhases.length === 0) {
    console.log('  No phase data available for analysis.');
    return;
  }

  // Find the last row index (largest test level) with data across direct phases
  const directPhases = [results.phase1, results.phase2, results.phase3, results.phase4].filter(Boolean);
  if (directPhases.length === 0) {
    console.log('  No direct-phase data available for breakdown.');
    return;
  }

  const minRows = Math.min(...directPhases.map((p) => p.length));
  const lastIdx = minRows - 1;

  console.log(`\n  Per-layer time breakdown at largest common test level:\n`);

  // Extract total time from each phase's last row
  // Phase 1: col 4 (Total), Phase 2: col 3 (Total), Phase 3: col 1 (Total Time), Phase 4: col 3 (Total)
  const extractMs = (str) => {
    if (!str) return 0;
    const s = String(str).trim();
    if (s.endsWith(' s')) return parseFloat(s) * 1000;
    if (s.endsWith(' ms')) return parseFloat(s);
    return parseFloat(s) || 0;
  };

  const timings = {};
  if (results.phase1) timings['JSON Parse'] = extractMs(results.phase1[lastIdx]?.[4]);
  if (results.phase2) timings['Validator (XSS+Regex)'] = extractMs(results.phase2[lastIdx]?.[3]);
  if (results.phase3) timings['SHA-256 Hashing'] = extractMs(results.phase3[lastIdx]?.[1]);
  if (results.phase4) timings['DB Insert'] = extractMs(results.phase4[lastIdx]?.[3]);

  const totalDirect = Object.values(timings).reduce((a, b) => a + b, 0);

  if (totalDirect === 0) {
    console.log('  Could not extract timing data for analysis.');
    return;
  }

  const breakdownRows = [];
  for (const [name, ms] of Object.entries(timings)) {
    const pct = ((ms / totalDirect) * 100).toFixed(1);
    const bar = '#'.repeat(Math.round(pct / 2));
    breakdownRows.push([name, fmtTime(ms), `${pct}%`, bar]);
  }

  printTable(['Layer', 'Time', '% of Total', 'Distribution'], breakdownRows);

  // Recommendations
  console.log('\n  Recommendations:\n');
  const sorted = Object.entries(timings).sort((a, b) => b[1] - a[1]);

  for (const [name, ms] of sorted) {
    const pct = (ms / totalDirect) * 100;
    if (pct < 5) continue;

    switch (name) {
      case 'JSON Parse':
        if (pct > 20) {
          console.log(`  - JSON Parse (${pct.toFixed(0)}%): Consider streaming JSON parser (e.g. JSONStream)`);
          console.log(`    or sending emails as a file upload instead of a JSON array.`);
        }
        break;
      case 'Validator (XSS+Regex)':
        if (pct > 30) {
          console.log(`  - Validator (${pct.toFixed(0)}%): XSS sanitization dominates. Consider:`);
          console.log(`    * Skipping XSS on email addresses (regex-only validation)`);
          console.log(`    * Using a faster sanitizer or validating only subject/message with XSS`);
          console.log(`    * Moving validation to a worker thread for large batches`);
        }
        break;
      case 'SHA-256 Hashing':
        if (pct > 15) {
          console.log(`  - SHA-256 (${pct.toFixed(0)}%): Hashing is significant. Consider:`);
          console.log(`    * Batching hash computation or using a faster hash (e.g. xxhash)`);
          console.log(`    * Computing hashes in the DB via a UNIQUE constraint instead`);
        } else {
          console.log(`  - SHA-256 (${pct.toFixed(0)}%): Hashing cost is acceptable.`);
        }
        break;
      case 'DB Insert':
        if (pct > 40) {
          console.log(`  - DB Insert (${pct.toFixed(0)}%): Database is the primary bottleneck. Consider:`);
          console.log(`    * Using LOAD DATA INFILE for bulk imports`);
          console.log(`    * Increasing innodb_buffer_pool_size`);
          console.log(`    * Using multiple parallel connections for inserts`);
          console.log(`    * Splitting into multiple smaller transactions`);
        }
        break;
    }
  }

  if (results.phase5) {
    const httpTotal = extractMs(results.phase5[results.phase5.length - 1]?.[3]);
    if (httpTotal > 0 && totalDirect > 0) {
      const overhead = httpTotal - totalDirect;
      const overheadPct = ((overhead / httpTotal) * 100).toFixed(1);
      console.log(`\n  HTTP overhead (network + Express middleware): ${fmtTime(Math.max(0, overhead))} (${Math.max(0, parseFloat(overheadPct)).toFixed(1)}% of E2E time)`);
    }
  }
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------
async function main() {
  console.log('Email Queue API — Stress Test');
  console.log(`Levels: ${LEVELS.map(fmtNum).join(', ')}`);
  console.log(`Flags: ${Object.entries(flags).filter(([,v]) => v).map(([k]) => k).join(', ') || 'none'}`);
  console.log(`GC available: ${typeof global.gc === 'function' ? 'yes' : 'no (run with --expose-gc for accurate memory stats)'}`);
  console.log(`Date: ${new Date().toISOString()}`);

  const results = {
    phase1: null,
    phase2: null,
    phase3: null,
    phase4: null,
    phase5: null,
  };

  try {
    if (!flags.httpOnly) {
      // Phase 1: JSON
      results.phase1 = await phase1(LEVELS);

      // Phase 2: Validator
      results.phase2 = await phase2(LEVELS);

      // Phase 3: SHA-256
      results.phase3 = await phase3(LEVELS);

      // Phase 4: Database
      if (!flags.noDb) {
        results.phase4 = await phase4(LEVELS);
      } else {
        sectionHeader('Phase 4: Database Insert Benchmark');
        console.log('  Skipped (--no-db flag).');
      }
    }

    if (!flags.directOnly) {
      // Phase 5: HTTP E2E
      results.phase5 = await phase5(LEVELS);
    }

    // Summary
    bottleneckAnalysis(results);
  } catch (err) {
    console.error(`\nFatal error: ${err.message}`);
    console.error(err.stack);
    process.exit(1);
  }

  console.log('\nDone.');
  process.exit(0);
}

main();
