const Redis = require('ioredis');
const config = require('./config');
const { createLogger } = require('./logger');

const log = createLogger('ratelimiter');

const redis = new Redis({
  host: config.redis.host,
  port: config.redis.port,
  password: config.redis.password,
});

redis.on('error', (err) => log.error('Rate-limiter Redis error', err));

function todayKey(accountName) {
  const date = new Date().toISOString().slice(0, 10); // YYYY-MM-DD
  return `ratelimit:${accountName}:${date}`;
}

const TTL_24H = 24 * 60 * 60; // 24 hours in seconds

async function incrementSendCount(accountName) {
  const key = todayKey(accountName);
  const count = await redis.incr(key);
  if (count === 1) {
    await redis.expire(key, TTL_24H);
  }
  return count;
}

async function isUnderLimit(account) {
  const key = todayKey(account.name);
  const count = parseInt(await redis.get(key) || '0', 10);
  return count < account.dailyLimit;
}

async function getAvailableAccounts(accounts) {
  const results = await Promise.all(
    accounts.map(async (acct) => ({
      account: acct,
      available: await isUnderLimit(acct),
    }))
  );
  return results.filter(r => r.available).map(r => r.account);
}

async function close() {
  await redis.quit();
}

module.exports = { redis, incrementSendCount, isUnderLimit, getAvailableAccounts, close };
