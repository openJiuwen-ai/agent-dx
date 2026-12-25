// Sandbox-side SDK bridge for the DSH lightweight business gateway example.
//
// Spawns `dsh --profile sdk` (or DSH_PROFILE), speaks newline-delimited
// JSON-RPC over stdio, and exposes a small HTTP/SSE API on 0.0.0.0:8080 for
// the gateway. No DSH browser frontend is served.

import { spawn } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { mkdir, writeFile } from 'node:fs/promises'
import { createServer } from 'node:http'
import { join } from 'node:path'

const listenPort = Number(process.env.PORT ?? 8080)
const dshHome = process.env.DSH_HOME ?? '/home/dsh/.dsh'
const workspace = process.env.DSH_WORKSPACE ?? process.cwd()
const dshBin = process.env.DSH_BIN ?? 'dsh'
const profile = process.env.DSH_PROFILE ?? 'sdk'
const protocol = process.env.DSH_LLM_PROTOCOL ?? 'deepseek-messages'
const model = process.env.DSH_MODEL ?? 'deepseek-flash'
const provider = protocol === 'openai-completions' ? 'adx-gateway' : 'deepseek-official'
const approvalOutcome = process.env.DSH_APPROVAL_OUTCOME ?? 'allowed-once'
const approvalOutcomes = new Set(['allowed-once', 'rejected', 'cancelled', 'none'])

const sessionHandlers = new Map()
const activeSessions = new Set()
const pendingRequests = new Map()
let child
let ready = false
let shuttingDown = false
let nextRequestId = 1
let stdoutBuffer = ''

function sendJson(response, status, payload) {
  const body = JSON.stringify(payload)
  response.writeHead(status, {
    'Content-Type': 'application/json',
    'Content-Length': Buffer.byteLength(body),
  })
  response.end(body)
}

function writeSse(response, payload) {
  if (response.writableEnded || response.destroyed) {
    return
  }
  response.write(`data: ${JSON.stringify(payload)}\n\n`)
}

function sendFrame(frame) {
  if (!child?.stdin?.writable) {
    throw new Error('DSH SDK process is not running')
  }
  child.stdin.write(`${JSON.stringify(frame)}\n`)
}

function rpcRequest(method, params) {
  return new Promise((resolve, reject) => {
    const id = nextRequestId
    nextRequestId += 1
    pendingRequests.set(id, { resolve, reject, method })
    try {
      sendFrame({ jsonrpc: '2.0', id, method, params })
    } catch (error) {
      pendingRequests.delete(id)
      reject(error)
    }
  })
}

function respond(id, result) {
  try {
    sendFrame({ jsonrpc: '2.0', id, result })
  } catch (error) {
    console.error(`[dsh-sdk] failed to answer request ${id}: ${error.message}`)
  }
}

function respondError(id, code, message) {
  try {
    sendFrame({ jsonrpc: '2.0', id, error: { code, message } })
  } catch (error) {
    console.error(`[dsh-sdk] failed to answer request ${id}: ${error.message}`)
  }
}

function handleServerRequest(message) {
  if (message.method === 'approval/request') {
    const outcome = approvalOutcome === 'none' ? 'rejected' : approvalOutcome
    respond(message.id, { outcome })
    return
  }
  if (message.method === 'user-question/ask') {
    respond(message.id, { cancelled: true })
    return
  }
  respondError(message.id, -32601, `method not supported: ${message.method}`)
}

function handleSessionEvent(sessionId, event) {
  const handler = sessionHandlers.get(sessionId)
  if (!handler) {
    return
  }
  if (event.type === 'assistant/message') {
    const blocks = event.data?.message?.content ?? []
    for (const block of blocks) {
      if (block.type === 'text' && block.text) {
        handler.send({ type: 'text', text: block.text })
      }
    }
    return
  }
  if (event.type === 'tool/call') {
    const name = event.data?.name ?? 'tool'
    handler.toolNames.set(event.data?.callId, name)
    handler.send({ type: 'tool', status: 'call', name })
    return
  }
  if (event.type === 'tool/result') {
    const name = handler.toolNames.get(event.data?.callId) ?? 'tool'
    handler.send({ type: 'tool', status: 'done', name, error: Boolean(event.data?.isError) })
    return
  }
  if (event.type === 'turn/end') {
    const reason = event.data?.reason ?? { kind: 'completed' }
    handler.finishReason = reason.kind ?? 'completed'
    if (reason.kind === 'error') {
      handler.error = reason.error?.message ?? 'agent turn failed'
    } else if (reason.kind === 'aborted') {
      handler.error = 'agent turn aborted'
    }
  }
}

function handleNotification(method, params) {
  if (method === 'session.event') {
    handleSessionEvent(params.sessionId, params.event ?? {})
    return
  }
  if (method === 'subagent.started' || method === 'subagent.finished') {
    const handler = sessionHandlers.get(params.parentSessionId)
    if (handler) {
      handler.send({ type: 'subagent', status: method === 'subagent.started' ? 'started' : 'finished' })
    }
  }
}

function handleLine(line) {
  if (!line.trim()) {
    return
  }
  let message
  try {
    message = JSON.parse(line)
  } catch {
    console.error('[dsh-sdk] ignored non-JSON stdout line from DSH SDK')
    return
  }
  if (message.id !== undefined && message.method === undefined) {
    const pending = pendingRequests.get(message.id)
    if (!pending) {
      return
    }
    pendingRequests.delete(message.id)
    if (message.error) {
      const detail = message.error.message ?? 'JSON-RPC error'
      pending.reject(new Error(`${pending.method}: ${detail}`))
    } else {
      pending.resolve(message.result ?? {})
    }
    return
  }
  if (message.id !== undefined && message.method !== undefined) {
    handleServerRequest(message)
    return
  }
  if (message.method !== undefined) {
    handleNotification(message.method, message.params ?? {})
  }
}

async function writeModelPatch() {
  if (protocol !== 'openai-completions' && protocol !== 'deepseek-messages') {
    throw new Error(`unsupported DSH_LLM_PROTOCOL: ${protocol}`)
  }
  const baseURL = process.env.DSH_LLM_BASE_URL ?? process.env.DEEPSEEK_BASE_URL ?? ''
  const lines = []
  if (protocol === 'openai-completions') {
    if (!baseURL) {
      throw new Error('DSH_LLM_PROTOCOL=openai-completions requires DEEPSEEK_BASE_URL or DSH_LLM_BASE_URL')
    }
    lines.push(
      '- id: llm-pi-ai',
      "  name: '@deepseek-ai/dsh-llm-pi-ai'",
      '  config:',
      '    providers:',
      '      adx-gateway:',
      '        apiKeyEnv: DEEPSEEK_API_KEY',
      '        api: openai-completions',
      `        baseURL: ${JSON.stringify(baseURL)}`,
      '        models:',
      `          - id: ${JSON.stringify(model)}`,
      `            name: ${JSON.stringify(model)}`,
    )
  } else if (model !== 'deepseek-flash') {
    lines.push(
      '- id: llm-deepseek',
      "  name: '@deepseek-ai/dsh-llm-deepseek-api-key'",
      '  config:',
      '    models:',
      `      - id: ${JSON.stringify(model)}`,
      `        name: ${JSON.stringify(model)}`,
    )
  }
  if (lines.length === 0) {
    return undefined
  }
  const path = join(dshHome, 'model.patch.yml')
  await writeFile(path, `${lines.join('\n')}\n`, { mode: 0o600 })
  return path
}

async function handleChat(request, response) {
  if (!ready) {
    sendJson(response, 503, { error: 'DSH runtime is starting' })
    return
  }
  const chunks = []
  let size = 0
  try {
    for await (const chunk of request) {
      size += chunk.length
      if (size > 65536) {
        sendJson(response, 413, { error: 'request body is too large' })
        return
      }
      chunks.push(chunk)
    }
  } catch (error) {
    sendJson(response, 400, { error: `failed to read request: ${error.message}` })
    return
  }
  let payload
  try {
    payload = JSON.parse(Buffer.concat(chunks).toString('utf8'))
  } catch {
    sendJson(response, 400, { error: 'request body must be JSON' })
    return
  }
  const message = payload?.message
  if (typeof message !== 'string' || !message.trim()) {
    sendJson(response, 400, { error: 'message must be a non-empty string' })
    return
  }
  const requestedSession = payload?.sessionId
  const sessionId = typeof requestedSession === 'string' && requestedSession.trim()
    ? requestedSession.trim()
    : `session-${randomUUID()}`
  if (sessionId.length > 128 || !/^[A-Za-z0-9._-]+$/.test(sessionId)) {
    sendJson(response, 400, { error: 'invalid sessionId' })
    return
  }
  if (activeSessions.has(sessionId)) {
    sendJson(response, 409, { error: 'session is busy' })
    return
  }
  activeSessions.add(sessionId)

  response.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-transform',
    Connection: 'keep-alive',
    'X-Accel-Buffering': 'no',
  })
  response.flushHeaders?.()

  const handler = {
    toolNames: new Map(),
    finishReason: 'completed',
    error: null,
    send: (event) => writeSse(response, event),
  }
  let finished = false
  const finish = (event) => {
    if (finished) {
      return
    }
    finished = true
    if (event) {
      writeSse(response, event)
    }
    sessionHandlers.delete(sessionId)
    if (!response.writableEnded) {
      response.end()
    }
  }
  sessionHandlers.set(sessionId, handler)
  writeSse(response, { type: 'session', sessionId })
  try {
    await rpcRequest('session/prompt', {
      sessionId,
      contentBlocks: [{ type: 'text', text: message }],
    })
    await rpcRequest('session/wait', { sessionId })
    if (handler.error) {
      finish({ type: 'error', message: handler.error })
    } else {
      finish({ type: 'done', sessionId, finishReason: handler.finishReason })
    }
  } catch (error) {
    console.error(`[dsh-sdk] chat failed: ${error.message}`)
    finish({ type: 'error', message: error.message })
  } finally {
    activeSessions.delete(sessionId)
    sessionHandlers.delete(sessionId)
  }
}

const server = createServer((request, response) => {
  const path = new URL(request.url ?? '/', 'http://bridge.invalid').pathname
  if (request.method === 'GET' && path === '/health') {
    if (ready) {
      sendJson(response, 200, { status: 'ok', profile, provider, model })
    } else {
      sendJson(response, 503, { status: 'starting' })
    }
    return
  }
  if (request.method === 'POST' && path === '/api/chat') {
    handleChat(request, response).catch((error) => {
      console.error(`[dsh-sdk] unexpected chat error: ${error.message}`)
      if (!response.headersSent) {
        sendJson(response, 500, { error: 'internal bridge error' })
      } else if (!response.writableEnded) {
        finishSafely(response, { type: 'error', message: 'internal bridge error' })
      }
    })
    return
  }
  sendJson(response, 404, { error: 'not found' })
})

function finishSafely(response, event) {
  try {
    writeSse(response, event)
    response.end()
  } catch {
    response.destroy()
  }
}

function shutdown(code) {
  if (shuttingDown) {
    return
  }
  shuttingDown = true
  process.exitCode = code
  for (const pending of pendingRequests.values()) {
    pending.reject(new Error('DSH runtime is shutting down'))
  }
  pendingRequests.clear()
  child?.kill('SIGTERM')
  server.close()
  setTimeout(() => {
    child?.kill('SIGKILL')
    process.exit(code)
  }, 3000).unref()
}

process.on('SIGTERM', () => shutdown(0))
process.on('SIGINT', () => shutdown(0))

if (!approvalOutcomes.has(approvalOutcome)) {
  console.error(`[dsh-sdk] unsupported DSH_APPROVAL_OUTCOME: ${approvalOutcome}`)
  process.exit(1)
}

await mkdir(dshHome, { recursive: true })
await mkdir(workspace, { recursive: true })
let patchPath
try {
  patchPath = await writeModelPatch()
} catch (error) {
  console.error(`[dsh-sdk] ${error.message}`)
  process.exit(1)
}

server.listen(listenPort, '0.0.0.0', () => {
  console.error(`[dsh-sdk] bridge listening on 0.0.0.0:${listenPort}`)
})

const dshArgs = ['--profile', profile]
if (patchPath) {
  dshArgs.push('--patch', patchPath)
}
child = spawn(dshBin, dshArgs, {
  cwd: workspace,
  env: { ...process.env, DSH_HOME: dshHome },
  stdio: ['pipe', 'pipe', 'pipe'],
})

child.stdout.setEncoding('utf8')
child.stdout.on('data', (chunk) => {
  stdoutBuffer += chunk
  let newline = stdoutBuffer.indexOf('\n')
  while (newline >= 0) {
    handleLine(stdoutBuffer.slice(0, newline).replace(/\r$/, ''))
    stdoutBuffer = stdoutBuffer.slice(newline + 1)
    newline = stdoutBuffer.indexOf('\n')
  }
})
child.stderr.setEncoding('utf8')
child.stderr.on('data', (chunk) => {
  process.stderr.write(chunk)
})
child.on('error', (error) => {
  console.error(`[dsh-sdk] failed to start DSH SDK process: ${error.message}`)
  shutdown(1)
})
child.on('exit', (code, signal) => {
  ready = false
  if (!shuttingDown) {
    console.error(`[dsh-sdk] DSH SDK process exited code=${code} signal=${signal}`)
    shutdown(1)
  }
})

try {
  await rpcRequest('initialize', {
    cwd: workspace,
    provider,
    model,
    approvalRequests: approvalOutcome !== 'none',
  })
  ready = true
  console.error(`[dsh-sdk] DSH SDK ready profile=${profile} provider=${provider} model=${model}`)
} catch (error) {
  console.error(`[dsh-sdk] initialize failed: ${error.message}`)
  shutdown(1)
}
