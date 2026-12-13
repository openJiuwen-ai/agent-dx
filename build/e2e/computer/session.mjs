// External desktop client for release checks. Node 22+ with ws and playwright-core.
// Never derive a host, use the management key on a service or retry an input blindly.
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {once} from 'node:events';
import WebSocket from 'ws';

export async function open(endpoint) {
  assert.equal(new URL(endpoint.url).protocol, 'wss:');
  const socket = new WebSocket(endpoint.url, {
    headers: endpoint.headers, handshakeTimeout: 10000, maxPayload: 8 << 20
  });
  await once(socket, 'open');
  return socket;
}

async function receive(socket) {
  const abort = new AbortController();
  const timer = setTimeout(() => abort.abort(), 12000);
  const onClose = () => abort.abort();
  socket.once('close', onClose);
  try {
    const [payload, binary] = await once(socket, 'message', {signal: abort.signal});
    return binary ? payload : JSON.parse(payload.toString());
  } finally {
    clearTimeout(timer);
    socket.off('close', onClose);
  }
}

export async function send(socket, request) {
  const pending = receive(socket);
  socket.send(JSON.stringify(request));
  const reply = await pending;
  assert.equal(reply.id, request.id);
  return reply;
}

export async function observe(socket, options = {}) {
  // Metadata and PNG can arrive in a single TCP read. Register for both in advance.
  const id = randomUUID();
  return new Promise((resolve, reject) => {
    let meta;
    const timer = setTimeout(() => finish(new Error('screenshot timeout')), 12000);
    const onClose = () => finish(new Error('frame connection closed'));
    const finish = (error, value) => {
      clearTimeout(timer);
      socket.off('message', onMessage);
      socket.off('close', onClose);
      if (error) reject(error);
      else resolve(value);
    };
    const onMessage = (data, binary) => {
      try {
        if (binary) {
          assert.equal(data.length, meta.bytes);
          assert.equal(data.readUInt32BE(0), 0x89504e47);
          assert.deepEqual([data.readUInt32BE(16), data.readUInt32BE(20)], meta.size);
          finish(null, {meta, image: data});
        } else {
          meta = JSON.parse(data);
          assert.equal(meta.id, id);
          if (meta.error) throw new Error(meta.error);
        }
      } catch (error) {
        finish(error);
      }
    };
    socket.on('message', onMessage);
    socket.once('close', onClose);
    socket.send(JSON.stringify({id, type: 'screenshot', ...options}));
  });
}

export function act(socket, meta, actions, id = randomUUID()) {
  return send(socket, {id, frameId: meta.frameId, actions});
}
