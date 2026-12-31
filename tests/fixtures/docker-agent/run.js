const { readFileSync, writeFileSync } = require('fs');

const { AGENT_TYPE, FORGE_API_URL, RUN_ID, TICKET_ID } = process.env;

function writeError(path) {
  try {
    writeFileSync(path, 'x');

    return 'none';
  } catch (err) {
    return err.code;
  }
}

async function send(method, path, body) {
  const headers = { 'content-type': 'application/json', 'x-request-id': RUN_ID };
  const response = await fetch(`${FORGE_API_URL}${path}`, {
    method,
    headers,
    body: JSON.stringify(body),
  });

  if (!response.ok) throw new Error(`${method} ${path}: ${response.status}`);
}

async function main() {
  // NOTE: as process 1, node ends on SIGTERM only with a handler.
  process.on('SIGTERM', () => process.exit(143));

  await send('POST', `/starts/${RUN_ID}`, {
    user: process.getuid(),
    workspace: readFileSync('/workspace/from-prepare', 'utf8'),
    meta: readFileSync('/meta/from-prepare', 'utf8'),
    token: readFileSync('/secrets/github/token', 'utf8'),
    writeErrors: ['/workspace/x', '/out/x', '/meta/x', '/secrets/github/x'].map(writeError),
  });

  if (AGENT_TYPE === 'dies') process.exit(3);

  if (AGENT_TYPE === 'hangs') return void setInterval(() => {}, 1000);

  await send('PATCH', `/v1/tickets/${TICKET_ID}/runs/${RUN_ID}`, { status: 'succeeded' });
}

void main();
