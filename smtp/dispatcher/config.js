require('dotenv').config({ path: require('path').resolve(__dirname, '..', '.env') });

const { createLogger } = require('./logger');
const log = createLogger('config');

function parseSmtpAccounts() {
  const raw = process.env.SMTP_ACCOUNTS;
  if (!raw) {
    throw new Error('SMTP_ACCOUNTS env var is required (JSON array of SMTP account objects)');
  }

  let accounts;
  try {
    accounts = JSON.parse(raw);
  } catch (e) {
    throw new Error(`SMTP_ACCOUNTS is not valid JSON: ${e.message}`);
  }

  if (!Array.isArray(accounts) || accounts.length === 0) {
    throw new Error('SMTP_ACCOUNTS must be a non-empty JSON array');
  }

  for (const [i, acct] of accounts.entries()) {
    const required = ['name', 'host', 'port', 'dailyLimit'];
    for (const field of required) {
      if (acct[field] == null) {
        throw new Error(`SMTP_ACCOUNTS[${i}] is missing required field: ${field}`);
      }
    }
    if (!acct.auth?.user || !acct.auth?.pass) {
      throw new Error(`SMTP_ACCOUNTS[${i}] is missing auth.user or auth.pass`);
    }
    acct.maxConnections = acct.maxConnections ?? 3;
    acct.secure = acct.secure ?? (acct.port === 465);
  }

  return accounts;
}

const smtpAccounts = parseSmtpAccounts();

const config = {
  redis: {
    host: process.env.REDIS_HOST || '127.0.0.1',
    port: parseInt(process.env.REDIS_PORT, 10) || 6379,
    password: process.env.REDIS_PASSWORD || undefined,
  },
  smtpAccounts,
  dispatch: {
    concurrency: parseInt(process.env.DISPATCH_CONCURRENCY, 10) || 5,
    pollIntervalMs: parseInt(process.env.DISPATCH_POLL_INTERVAL_MS, 10) || 30000,
    batchSize: parseInt(process.env.DISPATCH_BATCH_SIZE, 10) || 100,
  },
  retry: {
    maxRetries: 5,
    backoffDelays: [30_000, 120_000, 600_000, 1_800_000, 3_600_000],
  },
};

log.info('Configuration loaded', {
  redisHost: config.redis.host,
  redisPort: config.redis.port,
  smtpAccountCount: config.smtpAccounts.length,
  smtpAccountNames: config.smtpAccounts.map(a => a.name),
  concurrency: config.dispatch.concurrency,
  pollIntervalMs: config.dispatch.pollIntervalMs,
  batchSize: config.dispatch.batchSize,
});

module.exports = config;
