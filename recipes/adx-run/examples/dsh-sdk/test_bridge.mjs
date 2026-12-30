// Stub-SDK tests for the sandbox DSH SDK bridge HTTP/SSE API.

import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { chmod, mkdtemp, rm, writeFile } from 'node:fs/promises'
import { createServer } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { after, before, test } from 'node:test'

const BRIDGE = join(fileURLToPath(new URL('.', import.meta.url)), 'dsh_sdk_bridge.mjs')

const STUB_DSH = `#!/usr/bin/env node
import { createInterface } from 'node:readline'

const input = createInterface({ input: process.stdin })
const write = (frame) => process.stdout.write(\`\${JSON.stringify(frame)}\\n\`)

input.on('line', (line) => {
  if (!line.trim()) return
  const message = JSON.parse(line)
  if (message.method === 'initialize') {
    write({
      jsonrpc: '2.0',
      id: message.id,
      result: { serverInfo: { name: 'deepseek-harness-sdk-runtime', version: '0.0.1' } },
    })
    return
  }
  if (message.method === 'session/prompt') {
    write({ jsonrpc: '2.0', id: message.id, result: { messageId: 'msg-1' } })
    const sessionId = message.params.sessionId
    const text = (message.params.contentBlocks ?? []).map((block) => block.text || '').join('')
    setTimeout(() => {
      write({
        jsonrpc: '2.0',
        method: 'session.event',
        params: {
          sessionId,
          event: {
            type: 'assistant/message',
            data: { message: { role: 'assistant', content: [{ type: 'text', text: \`echo: \${text}\` }] } },
          },
        },
      })
      write({
        jsonrpc: '2.0',
        method: 'session.event',
        params: { sessionId, event: { type: 'tool/call', data: { callId: 'call-1', name: 'bash', arguments: '{}' } } },
      })
      write({
        jsonrpc: '2.0',
        method: 'session.event',
        params: { sessionId, event: { type: 'tool/result', data: { callId: 'call-1', isError: false } } },
      })
      write({
        jsonrpc: '2.0',
        method: 'session.event',
        params: { sessionId, event: { type: 'turn/end', data: { turn: 1, reason: { kind: 'completed' } } } },
      })
    }, 5)
    return
  }
  if (message.method === 'session/wait') {
    setTimeout(() => write({ jsonrpc: '2.0', id: message.id, result: {} }), 30)
    return
  }
  write({ jsonrpc: '2.0', id: message.id, error: { code: -32601, message: 'unsupported' } })
})
`

function freePort() {
  return new Promise((resolve, reject) => {
    const server = createServer()
    server.on('error', reject)
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address()
      server.close(() => resolve(port))
    })
  })
}

function parseSse(body) {
  const events = []
  for (const frame of body.split('\n\n')) {
    const line = frame.split('\n').find((entry) => entry.startsWith('data: '))
    if (line) {
      events.push(JSON.parse(line.slice(6)))
    }
  }
  return events
}

async function chat(port, payload) {
  const response = await fetch(`http://127.0.0.1:${port}/api/chat`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  })
  if (!response.ok) {
    return { status: response.status, body: await response.json() }
  }
  return { status: response.status, events: parseSse(await response.text()) }
}

async function startFixture() {
  const port = await freePort()
  const directory = await mkdtemp(join(tmpdir(), 'dsh-bridge-test-'))
  const stubPath = join(directory, 'stub-dsh.mjs')
  await writeFile(stubPath, STUB_DSH, { mode: 0o755 })
  await chmod(stubPath, 0o755)
  const stderr = []
  const child = spawn(process.execPath, [BRIDGE], {
    cwd: directory,
    env: {
      ...process.env,
      PORT: String(port),
      DSH_HOME: join(directory, 'home'),
      DSH_WORKSPACE: join(directory, 'workspace'),
      DSH_BIN: stubPath,
      DSH_PROFILE: 'sdk',
      DSH_MODEL: 'deepseek-flash',
      DSH_LLM_PROTOCOL: 'deepseek-messages',
    },
    stdio: ['ignore', 'ignore', 'pipe'],
  })
  child.stderr.setEncoding('utf8')
  child.stderr.on('data', (chunk) => stderr.push(chunk))
  const deadline = Date.now() + 5000
  let healthy = false
  while (Date.now() < deadline) {
    try {
      const response = await fetch(`http://127.0.0.1:${port}/health`)
      if (response.status === 200) {
        healthy = true
        break
      }
    } catch {
      // bridge is still starting
    }
    await new Promise((resolve) => setTimeout(resolve, 50))
  }
  if (!healthy) {
    child.kill('SIGKILL')
    throw new Error(`bridge did not become healthy: ${stderr.join('')}`)
  }
  return {
    port,
    async stop() {
      child.kill('SIGTERM')
      await Promise.race([
        new Promise((resolve) => child.once('exit', resolve)),
        new Promise((resolve) => setTimeout(resolve, 3000)),
      ])
      if (child.exitCode === null) {
        child.kill('SIGKILL')
      }
      await rm(directory, { recursive: true, force: true })
    },
  }
}

let fixture

before(async () => {
  fixture = await startFixture()
})

after(async () => {
  await fixture?.stop()
})

test('bridge streams SSE events for a chat turn', async () => {
  const result = await chat(fixture.port, { message: 'hello' })
  assert.equal(result.status, 200)
  const types = result.events.map((event) => event.type)
  assert.ok(types.includes('session'))
  assert.ok(types.includes('text'), JSON.stringify(result.events))
  assert.ok(types.includes('tool'))
  assert.equal(types.at(-1), 'done')
  const text = result.events.filter((event) => event.type === 'text').map((event) => event.text).join('')
  assert.equal(text, 'echo: hello')
  const toolStatuses = result.events.filter((event) => event.type === 'tool').map((event) => event.status)
  assert.deepEqual(toolStatuses, ['call', 'done'])
  const sessionId = result.events.find((event) => event.type === 'session').sessionId
  assert.match(sessionId, /^session-/)
  const second = await chat(fixture.port, { sessionId, message: 'again' })
  assert.equal(second.status, 200)
  assert.equal(second.events.find((event) => event.type === 'session').sessionId, sessionId)
  const secondText = second.events
    .filter((event) => event.type === 'text')
    .map((event) => event.text)
    .join('')
  assert.equal(secondText, 'echo: again')
})

test('bridge rejects invalid chat requests', async () => {
  const result = await chat(fixture.port, { message: '   ' })
  assert.equal(result.status, 400)
  assert.ok(result.body.error)
})
