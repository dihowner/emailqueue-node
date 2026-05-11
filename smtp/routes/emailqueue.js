const express = require('express');
const { createEmailQueue, getDefaultQueueRoute } = require('../controller/emailqueue');
const { validateCreateEmailQueue } = require('../validator/emailqueue');
const { methodNotAllowed } = require('../middleware/allow_method');

const router = express.Router();

router.route('/')
  .get(getDefaultQueueRoute)
  .all(methodNotAllowed);

router.route('/create-email-queue')
  .post(validateCreateEmailQueue, createEmailQueue)
  .all(methodNotAllowed);

module.exports = router;