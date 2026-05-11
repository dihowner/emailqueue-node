const xss = require('xss');

const EMAIL_REGEX = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;

const sanitize = (value) => {
  if (typeof value !== 'string') return value;
  return xss(value.trim());
};

const isValidEmail = (email) => EMAIL_REGEX.test(email);

const validateCreateEmailQueue = async (req, res, next) => {
  if (!req.body || Object.keys(req.body).length === 0) {
    return res.status(400).json({
      status: false,
      message: 'Request body is required'
    });
  }

  const { subject, message, email } = req.body;

  const missingFields = [];
  if (!subject) missingFields.push('subject');
  if (!message) missingFields.push('message');
  if (!email) missingFields.push('email');

  if (missingFields.length > 0) {
    return res.status(400).json({
      status: false,
      message: `Missing required field(s): ${missingFields.join(', ')}`
    });
  }

  req.body.subject = sanitize(subject);
  req.body.message = message.trim();

  // Split and process emails in chunks to avoid blocking the event loop
  const rawEmails = email.split(',');
  const validEmails = [];
  const invalidEmails = [];
  const CHUNK_SIZE = 10000;

  for (let i = 0; i < rawEmails.length; i += CHUNK_SIZE) {
    const chunk = rawEmails.slice(i, i + CHUNK_SIZE);

    // Yield to the event loop between chunks
    await new Promise((resolve) => setImmediate(resolve));

    for (const raw of chunk) {
      const cleaned = sanitize(raw);
      if (isValidEmail(cleaned)) {
        validEmails.push(cleaned);
      } else {
        invalidEmails.push(cleaned);
      }
    }
  }

  if (validEmails.length === 0) {
    return res.status(400).json({
      status: false,
      message: 'No valid email addresses provided',
      totalInvalid: invalidEmails.length,
      invalidEmails: invalidEmails.slice(0, 100)
    });
  }

  req.body.validEmails = validEmails;
  req.body.invalidEmails = invalidEmails;

  next();
};

module.exports = {
  validateCreateEmailQueue
};
