'use strict';

const path = require('path');
const { spawn } = require('child_process');

const SERVICES = [
  { name: 'broker', script: path.join(__dirname, '..', 'src', 'broker', 'server.js') },
  { name: 'inventory', script: path.join(__dirname, '..', 'src', 'inventory', 'server.js') },
  { name: 'catalog', script: path.join(__dirname, '..', 'src', 'catalog', 'server.js') },
  { name: 'checkout', script: path.join(__dirname, '..', 'src', 'checkout', 'server.js') },
  { name: 'notification', script: path.join(__dirname, '..', 'src', 'notification', 'worker.js') },
  { name: 'gateway', script: path.join(__dirname, '..', 'src', 'gateway', 'server.js') },
];

const children = [];
for (const svc of SERVICES) {
  const child = spawn(process.execPath, [svc.script], {
    stdio: 'inherit',
    env: { ...process.env },
  });
  child.on('exit', (code, signal) => {
    console.log(`[start-all] ${svc.name} exited (code=${code}, signal=${signal})`);
  });
  children.push(child);
}

function shutdown() {
  for (const c of children) {
    try {
      c.kill('SIGTERM');
    } catch {
      // ignore
    }
  }
  setTimeout(() => process.exit(0), 500);
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
