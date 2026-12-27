'use strict';

function createLogger(service) {
  function write(level, msg, fields = {}) {
    const entry = {
      ts: new Date().toISOString(),
      level,
      service,
      msg,
      ...fields,
    };
    const line = JSON.stringify(entry);
    if (level === 'error' || level === 'warn') {
      process.stderr.write(line + '\n');
    } else if (process.env.LOG_SILENT !== 'true') {
      process.stdout.write(line + '\n');
    }
  }

  return {
    info: (msg, fields) => write('info', msg, fields),
    warn: (msg, fields) => write('warn', msg, fields),
    error: (msg, fields) => write('error', msg, fields),
    debug: (msg, fields) => {
      if (process.env.LOG_LEVEL === 'debug') write('debug', msg, fields);
    },
  };
}

module.exports = { createLogger };
