const nodemailer = require('nodemailer');
const config = require('./config');
const { getAvailableAccounts } = require('./ratelimiter');
const { createLogger } = require('./logger');

const log = createLogger('transporter');

const transporters = new Map(); // name -> nodemailer transporter
const connectionCounts = new Map(); // name -> current active connections
let roundRobinIndex = 0;

function getOrCreateTransporter(account) {
  if (transporters.has(account.name)) {
    return transporters.get(account.name);
  }

  const transporter = nodemailer.createTransport({
    host: account.host,
    port: account.port,
    secure: account.secure,
    auth: {
      user: account.auth.user,
      pass: account.auth.pass,
    },
    pool: true,
    maxConnections: account.maxConnections,
    maxMessages: 100,
    connectionTimeout: 30_000,
    greetingTimeout: 30_000,
    socketTimeout: 120_000,
  });

  transporters.set(account.name, transporter);
  connectionCounts.set(account.name, 0);
  log.info(`Transporter created for account: ${account.name}`);

  return transporter;
}

function acquire(account) {
  const current = connectionCounts.get(account.name) || 0;
  if (current >= account.maxConnections) {
    return false;
  }
  connectionCounts.set(account.name, current + 1);
  return true;
}

function release(account) {
  const current = connectionCounts.get(account.name) || 0;
  connectionCounts.set(account.name, Math.max(0, current - 1));
}

async function pickAccount() {
  const available = await getAvailableAccounts(config.smtpAccounts);

  if (available.length === 0) {
    return null;
  }

  // Round-robin among available accounts that have connection slots
  const startIndex = roundRobinIndex;
  for (let i = 0; i < available.length; i++) {
    const idx = (startIndex + i) % available.length;
    const account = available[idx];
    const currentConns = connectionCounts.get(account.name) || 0;

    if (currentConns < account.maxConnections) {
      roundRobinIndex = (idx + 1) % available.length;
      return account;
    }
  }

  // All available accounts are at max connections
  return null;
}

async function verifyAll() {
  for (const account of config.smtpAccounts) {
    const transporter = getOrCreateTransporter(account);
    try {
      await transporter.verify();
      log.info(`SMTP verified: ${account.name} (${account.auth.user})`);
    } catch (err) {
      log.error(`SMTP verification failed for ${account.name}`, err);
      throw err;
    }
  }
}

async function closeAll() {
  for (const [name, transporter] of transporters) {
    try {
      transporter.close();
      log.info(`Transporter closed: ${name}`);
    } catch (err) {
      log.warn(`Error closing transporter ${name}`, err);
    }
  }
  transporters.clear();
  connectionCounts.clear();
}

module.exports = {
  getOrCreateTransporter,
  acquire,
  release,
  pickAccount,
  verifyAll,
  closeAll,
};
