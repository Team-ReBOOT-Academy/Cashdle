const { createServer } = require('node:http');
const { name, version } = require('../package.json');

const host = process.env.HOST ?? '127.0.0.1';
const port = Number(process.env.PORT ?? '8080');
const shutdownTimeoutMs = 10_000;

if (!Number.isInteger(port) || port < 1 || port > 65535) {
  console.error('PORT must be an integer between 1 and 65535');
  process.exit(1);
}

function sendJson(response, statusCode, body) {
  response.writeHead(statusCode, { 'Content-Type': 'application/json' });
  response.end(JSON.stringify(body));
}

const server = createServer((request, response) => {
  if (request.url.split('?', 1)[0] !== '/health') {
    sendJson(response, 404, { error: 'Not Found' });
    return;
  }

  if (request.method !== 'GET') {
    response.setHeader('Allow', 'GET');
    sendJson(response, 405, { error: 'Method Not Allowed' });
    return;
  }

  sendJson(response, 200, {
    status: 'UP',
    service: name,
    version,
    components: {},
  });
});

server.on('error', (error) => {
  console.error('HTTP server error:', error.message);
  process.exitCode = 1;
});

function shutdown() {
  const deadline = setTimeout(() => {
    console.error('HTTP shutdown timed out');
    process.exitCode = 1;
    server.closeAllConnections();
  }, shutdownTimeoutMs).unref();

  server.close((error) => {
    clearTimeout(deadline);
    if (error) {
      console.error('HTTP shutdown failed:', error.message);
      process.exitCode = 1;
    }
  });
}

process.once('SIGINT', shutdown);
process.once('SIGTERM', shutdown);

server.listen(port, host, () => {
  console.log(`${name} ${version} listening at http://${host}:${port}`);
});
