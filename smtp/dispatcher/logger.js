const LOG_LEVELS = { debug: 0, info: 1, warn: 2, error: 3 };
const currentLevel = LOG_LEVELS[process.env.LOG_LEVEL] ?? LOG_LEVELS.info;

function timestamp() {
  return new Date().toISOString();
}

function log(level, component, message, data) {
  if (LOG_LEVELS[level] < currentLevel) return;

  const entry = `${timestamp()} [${level.toUpperCase().padEnd(5)}] [${component}] ${message}`;

  if (data !== undefined) {
    const serialized = data instanceof Error
      ? { message: data.message, stack: data.stack }
      : data;
    console[level === 'debug' ? 'log' : level](entry, serialized);
  } else {
    console[level === 'debug' ? 'log' : level](entry);
  }
}

function createLogger(component) {
  return {
    debug: (msg, data) => log('debug', component, msg, data),
    info:  (msg, data) => log('info',  component, msg, data),
    warn:  (msg, data) => log('warn',  component, msg, data),
    error: (msg, data) => log('error', component, msg, data),
  };
}

module.exports = { createLogger };
