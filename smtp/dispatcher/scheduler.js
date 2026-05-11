const pool = require('../config/db');
const { emailQueue } = require('./queue');
const config = require('./config');
const { createLogger } = require('./logger');

const log = createLogger('scheduler');

let pollTimer = null;
let isPolling = false;

async function recoverStaleJobs() {
  const [result] = await pool.execute(
    `UPDATE email_queue
     SET status = 'pending'
     WHERE status = 'processing'
       AND updated_at < DATE_SUB(NOW(), INTERVAL 10 MINUTE)`,
  );

  if (result.affectedRows > 0) {
    log.warn(`Recovered ${result.affectedRows} stale processing job(s) back to pending`);
  }
}

async function claimBatch(batchSize) {
  const conn = await pool.getConnection();
  try {
    await conn.beginTransaction();

    const [rows] = await conn.query(
      `SELECT id, email_address, subject, message
       FROM email_queue
       WHERE status = 'pending'
       ORDER BY id ASC
       LIMIT ?
       FOR UPDATE SKIP LOCKED`,
      [parseInt(batchSize, 10)],
    );

    if (rows.length === 0) {
      await conn.commit();
      return [];
    }

    const ids = rows.map(r => r.id);
    await conn.query(
      `UPDATE email_queue SET status = 'processing' WHERE id IN (?)`,
      [ids],
    );

    await conn.commit();
    return rows;
  } catch (err) {
    await conn.rollback();
    throw err;
  } finally {
    conn.release();
  }
}

async function poll() {
  if (isPolling) {
    log.debug('Poll cycle skipped (previous still running)');
    return;
  }

  isPolling = true;
  try {
    const rows = await claimBatch(config.dispatch.batchSize);

    if (rows.length === 0) {
      log.debug('No pending emails to dispatch');
      return;
    }

    log.info(`Claimed ${rows.length} email(s) for dispatch`);

    const jobs = rows.map(row => ({
      name: 'send-email',
      data: {
        emailId: row.id,
        to: row.email_address,
        subject: row.subject,
        html: row.message,
      },
      opts: {
        jobId: `email-${row.id}-${Date.now()}`,
      },
    }));

    await emailQueue.addBulk(jobs);
    log.info(`Added ${jobs.length} job(s) to queue`);
  } catch (err) {
    log.error('Poll cycle error', err);
  } finally {
    isPolling = false;
  }
}

function start() {
  log.info(`Scheduler starting (interval: ${config.dispatch.pollIntervalMs}ms, batch: ${config.dispatch.batchSize})`);
  poll(); // Immediately run first poll
  pollTimer = setInterval(poll, config.dispatch.pollIntervalMs);
}

function stop() {
  if (pollTimer) {
    clearInterval(pollTimer);
    pollTimer = null;
    log.info('Scheduler stopped');
  }
}

module.exports = { start, stop, recoverStaleJobs, poll };
