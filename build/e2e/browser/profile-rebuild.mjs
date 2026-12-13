// Run outside the sandbox with Node 22+, playwright-core and a dedicated test volume.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { chromium } from 'playwright-core';

function required(name) {
  const value = process.env[name];
  if (!value) throw new Error(`missing ${name}`);
  return value;
}

const api = new URL(required('ADX_BROWSER_API_URL'));
assert.equal(api.protocol, 'https:');
const key = (await readFile(required('ADX_BROWSER_API_KEY_FILE'), 'utf8')).trim();
const profile = required('ADX_BROWSER_TEST_PROFILE');
const origin = new URL(required('ADX_BROWSER_TEST_ORIGIN'));
const create = { timeout: 180, adxBrowser: { version: 1, authMode: 'Token', profile } };

async function request(method, path, expected, body) {
  const response = await fetch(new URL(path, api), {
    method, redirect: 'error', signal: AbortSignal.timeout(150000),
    headers: { 'X-API-Key': key, 'Content-Type': 'application/json', 'X-Request-Id': randomUUID() },
    body: body === undefined ? undefined : JSON.stringify(body)
  });
  assert.equal(response.status, expected, `${method} ${path} returned ${response.status}`);
  if (expected !== 204) return response.json();
}

async function connect(sandbox) {
  assert.equal(sandbox.envdAccessToken, undefined);
  assert.equal(sandbox.trafficAccessToken, undefined);
  assert.equal(new URL(sandbox.adxBrowser.cdpUrl).protocol, 'wss:');
  assert.ok(sandbox.adxBrowser.headers['e2b-traffic-access-token']);
  return chromium.connectOverCDP(sandbox.adxBrowser.cdpUrl, {
    headers: sandbox.adxBrowser.headers, timeout: 15000
  });
}

async function identity(page, path) {
  const response = await page.goto(new URL(path, origin).href, { timeout: 10000 });
  assert.equal(response.status(), 200);
  return (await response.json()).user;
}

let id;
let client;
try {
  const first = await request('POST', '/sandboxes', 201, create);
  id = first.sandboxID;
  client = await connect(first);
  const page = await client.contexts()[0].newPage();
  // Change the value even when the profile already contains an old test cookie.
  const user = (await identity(page, '/me')) === 'alice' ? 'bob' : 'alice';
  assert.equal(await identity(page, `/login?as=${user}`), user);
  await request('POST', `/sandboxes/${id}/pause`, 204, {});
  await request('DELETE', `/sandboxes/${id}`, 204);
  id = undefined;
  await client.close();
  client = undefined;

  const next = await request('POST', '/sandboxes', 201, create);
  id = next.sandboxID;
  assert.notEqual(id, first.sandboxID);
  client = await connect(next);
  const freshPage = await client.contexts()[0].newPage();
  assert.equal(await identity(freshPage, '/me'), user);
  console.log(JSON.stringify({ passed: true, previous: first.sandboxID, rebuilt: id, user }));
} finally {
  try {
    if (client) await client.close();
  } finally {
    if (id) await request('DELETE', `/sandboxes/${id}`, 204);
  }
}
