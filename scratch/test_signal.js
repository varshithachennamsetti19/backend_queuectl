const { spawn } = require('child_process');

const code = `
process.on('SIGTERM', () => {
  console.log('RECEIVED_SIGTERM');
  setTimeout(() => {
    console.log('FINISHED_GRACEFUL_CLEANUP');
    process.exit(0);
  }, 1000);
});

process.on('SIGINT', () => {
  console.log('RECEIVED_SIGINT');
  setTimeout(() => {
    console.log('FINISHED_GRACEFUL_CLEANUP');
    process.exit(0);
  }, 1000);
});

setInterval(() => {}, 500);
`;

const p = spawn('node', ['-e', code], { stdio: 'inherit' });
setTimeout(() => {
  console.log('Sending SIGINT to child process...');
  try {
    process.kill(p.pid, 'SIGINT');
  } catch (err) {
    console.error('Error sending signal:', err.message);
  }
}, 1000);
