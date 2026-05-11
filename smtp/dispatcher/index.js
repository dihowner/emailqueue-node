const { createLogger } = require('./logger');
const { verifyAll, closeAll } = require('./transporter');
const { connection, emailQueue } = require('./queue');
const { close: closeRateLimiter } = require('./ratelimiter');
const scheduler = require('./scheduler');
const worker = require('./worker');

const log = createLogger('main');

let isShuttingDown = false;

async function shutdown(signal) {
  if (isShuttingDown) return;
  isShuttingDown = true;

  log.info(`Shutdown initiated (${signal})`);

  try {
    scheduler.stop();
    log.info('Scheduler stopped');

    await worker.stop();
    log.info('Worker drained and stopped');

    await emailQueue.close();
    log.info('Queue closed');

    closeAll();
    log.info('Transporters closed');

    await closeRateLimiter();
    log.info('Rate-limiter Redis closed');

    await connection.quit();
    log.info('Queue Redis closed');
  } catch (err) {
    log.error('Error during shutdown', err);
  }

  log.info('Shutdown complete');
  process.exit(0);
}

async function main() {
  log.info('Email dispatcher starting...');

  try {
    // 1. Verify SMTP connections
    await verifyAll();
    log.info('All SMTP accounts verified');

    // 2. Recover stale jobs
    await scheduler.recoverStaleJobs();
    log.info('Stale job recovery complete');

    // 3. Start BullMQ worker
    worker.start();

    // 4. Start scheduler (MySQL poller)
    scheduler.start();

    log.info('Email dispatcher is running');
  } catch (err) {
    log.error('Fatal startup error', err);
    process.exit(1);
  }
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

process.on('uncaughtException', (err) => {
  log.error('Uncaught exception — initiating shutdown', err);
  shutdown('uncaughtException');
});

process.on('unhandledRejection', (reason) => {
  log.error('Unhandled rejection (non-fatal)', reason);
});

main();
