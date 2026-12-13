// Disposable login origin for profile-rebuild.mjs, reachable from the test sandbox.
import http from 'node:http';

const host = process.env.ADX_FIXTURE_HOST || '127.0.0.1';
const port = Number(process.env.ADX_FIXTURE_PORT || '18881');
const users = ['alice', 'bob'];
http.createServer((request, response) => {
  const url = new URL(request.url, 'http://fixture.test');
  const cookie = (request.headers.cookie || '').split(';')
    .map(part => part.trim()).find(part => part.startsWith('m0_user='));
  let user = users.find(value => cookie === `m0_user=${value}`) ?? null;
  if (request.method !== 'GET' || !['/me', '/login'].includes(url.pathname)) {
    response.writeHead(404).end();
    return;
  }
  if (url.pathname === '/login') {
    user = url.searchParams.get('as');
    if (!users.includes(user)) {
      response.writeHead(400).end();
      return;
    }
    response.setHeader('Set-Cookie', `m0_user=${user}; Path=/; HttpOnly; SameSite=Lax; Max-Age=3600`);
  }
  response.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
  response.end(JSON.stringify({ user }));
}).listen(port, host);
