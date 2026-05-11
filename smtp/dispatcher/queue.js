const { Queue } = require('bullmq');
const Redis = require('ioredis');
const config = require('./config');
const { createLogger } = require('./logger');

const log = createLogger('queue');

const QUEUE_NAME = 'email-dispatch';

const connection = new Redis({
  host: config.redis.host,
  port: config.redis.port,
  password: config.redis.password,
  maxRetriesPerRequest: null, // Required by BullMQ
});

connection.on('connect', () => log.info('Redis connected'));
connection.on('error', (err) => log.error('Redis connection error', err));

const emailQueue = new Queue(QUEUE_NAME, {
  connection,
  defaultJobOptions: {
    attempts: config.retry.maxRetries,
    backoff: { type: 'custom' },
    removeOnComplete: { count: 1000 },
    removeOnFail: { count: 5000 },
  },
});

module.exports = { emailQueue, connection, QUEUE_NAME };
