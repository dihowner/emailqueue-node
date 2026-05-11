const crypto = require('crypto');
const db = require('../config/db');

const BATCH_SIZE = 5000;

const generateIdempotencyKey = (email, subject, message) => {
  const timeWindow = Math.floor(Date.now() / (5 * 60 * 1000));
  const raw = `${email}:${subject}:${message}:${timeWindow}`;
  return crypto.createHash('sha256').update(raw).digest('hex');
};

const getDefaultQueueRoute = async (_req, res) => {
  try {
    res.status(200).json({ status: true, message: "Server works fine" });
  } catch (error) {
    res.status(400).json({ status: false, message: error.message });
  }
};

const createEmailQueue = async (req, res) => {
  const connection = await db.getConnection();

  try {
    const { subject, message, validEmails, invalidEmails } = req.body;

    let totalQueued = 0;
    let totalDuplicates = 0;

    await connection.beginTransaction();

    for (let i = 0; i < validEmails.length; i += BATCH_SIZE) {
      const batch = validEmails.slice(i, i + BATCH_SIZE);

      const placeholders = batch.map(() => '(?, ?, ?, ?, ?)').join(', ');
      const sql = `INSERT IGNORE INTO email_queue (email_address, subject, message, idempotency_key, status) VALUES ${placeholders}`;

      const values = [];
      for (const email of batch) {
        values.push(email, subject, message, generateIdempotencyKey(email, subject, message), 'pending');
      }

      const [result] = await connection.query(sql, values);
      totalQueued += result.affectedRows;
      totalDuplicates += batch.length - result.affectedRows;

      // Yield to the event loop between batches
      await new Promise((resolve) => setImmediate(resolve));
    }

    await connection.commit();

    const response = {
      status: true,
      message: `${totalQueued} email(s) queued successfully`,
      totalQueued,
      totalDuplicates
    };

    if (invalidEmails.length > 0) {
      response.totalInvalid = invalidEmails.length;
      response.invalidEmails = invalidEmails.slice(0, 100);
    }

    res.status(201).json(response);
  } catch (error) {
    await connection.rollback();
    res.status(400).json({ status: false, message: error.message });
  } finally {
    connection.release();
  }
};

module.exports = {
  getDefaultQueueRoute,
  createEmailQueue
};
