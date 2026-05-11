const { Worker } = require('bullmq');
const pool = require('../config/db');
const config = require('./config');
const { connection, QUEUE_NAME } = require('./queue');
const { pickAccount, getOrCreateTransporter, acquire, release } = require('./transporter');
const { redis: redisClient, incrementSendCount } = require('./ratelimiter');
const { createLogger } = require('./logger');

const log = createLogger('worker');

let worker = null;

async function processJob(job) {
  const { emailId, to, subject, html } = job.data;

  log.info(`Processing job ${job.id} (emailId: ${emailId}, to: ${to})`);

  const account = await pickAccount();
  if (!account) {
    throw new Error('ALL_ACCOUNTS_EXHAUSTED');
  }

  if (!acquire(account)) {
    throw new Error(`MAX_CONNECTIONS_REACHED:${account.name}`);
  }

  const dedupKey = `sent:${emailId}`;

  try {
    // Check if this email was already sent (dedup guard for DB-crash retries)
    // const alreadySent = await redisClient.get(dedupKey);
    const alreadySent = false;
    if (alreadySent) {
      log.warn(`Duplicate skipped: emailId=${emailId} was already sent (messageId=${alreadySent})`);
      try {
        await pool.execute(
          `UPDATE email_queue
           SET status = 'sent', sent_at = NOW(), smtp_account = ?, smtp_response = ?
           WHERE id = ? AND status != 'sent'`,
          [account.name, `dedup:${alreadySent}`, emailId],
        );
      } catch (_dbErr) {
        // DB may still be down — that's fine, next retry will hit this branch again
      }
      return;
    }

    await incrementSendCount(account.name);

    const transporter = getOrCreateTransporter(account);

    const info = await transporter.sendMail({
      from: account.auth.user,
      to,
      subject,
      html,
    });

    const smtpResponse = info.response || null;
    const messageId = info.messageId || 'unknown';

    // Mark as sent in Redis BEFORE updating DB — survives DB crash
    await redisClient.set(dedupKey, messageId, 'EX', 86400); // 24h TTL

    await pool.execute(
      `UPDATE email_queue
       SET status = 'sent', sent_at = NOW(), smtp_account = ?, smtp_response = ?
       WHERE id = ?`,
      [account.name, smtpResponse, emailId],
    );

    log.info(`Email sent: emailId=${emailId}, to=${to}, account=${account.name}, messageId=${messageId}, response=${smtpResponse}`);
  } catch (err) {
    try {
      await pool.execute(
        `UPDATE email_queue
         SET last_error = ?, retry_count = retry_count + 1
         WHERE id = ?`,
        [err.message.slice(0, 1000), emailId],
      );
    } catch (_dbErr) {
      log.error(`DB update failed during error handling: emailId=${emailId}`, _dbErr);
    }

    log.error(`Send failed: emailId=${emailId}, to=${to}, account=${account.name}`, err);
    throw err;
  } finally {
    release(account);
  }
}

async function handleFailed(job, err) {
  const { emailId, to } = job.data;

  log.error(`Job permanently failed after ${job.attemptsMade} attempts: emailId=${emailId}, to=${to}`, err);

  try {
    await pool.execute(
      `UPDATE email_queue
       SET status = 'failed', failed_at = NOW(), last_error = ?
       WHERE id = ?`,
      [err.message.slice(0, 1000), emailId],
    );
  } catch (dbErr) {
    log.error(`Failed to mark email as failed in DB: emailId=${emailId}`, dbErr);
  }
}

function backoffStrategy(attemptsMade) {
  const delays = config.retry.backoffDelays;
  const index = Math.min(attemptsMade - 1, delays.length - 1);
  const delay = delays[index];
  log.debug(`Backoff: attempt ${attemptsMade}, delay ${delay}ms`);
  return delay;
}

function start() {
  worker = new Worker(QUEUE_NAME, processJob, {
    connection,
    concurrency: config.dispatch.concurrency,
    settings: {
      backoffStrategy,
    },
  });

  worker.on('completed', (job) => {
    log.debug(`Job completed: ${job.id}`);
  });

  worker.on('failed', (job, err) => {
    if (job.attemptsMade >= config.retry.maxRetries) {
      handleFailed(job, err);
    } else {
      log.warn(`Job ${job.id} failed (attempt ${job.attemptsMade}/${config.retry.maxRetries}): ${err.message}`);
    }
  });

  worker.on('error', (err) => {
    log.error('Worker error', err);
  });

  log.info(`Worker started (concurrency: ${config.dispatch.concurrency})`);
  return worker;
}

async function stop() {
  if (worker) {
    await worker.close();
    worker = null;
    log.info('Worker stopped');
  }
}

module.exports = { start, stop };
