import { createHash } from 'node:crypto'
import { AsyncLocalStorage } from 'node:async_hooks'
import { mkdir, readFile, readdir, writeFile } from 'node:fs/promises'
import { join, dirname, resolve } from 'node:path'

export const name = 'dsh-require-log'
export const inject = ['llm', 'sessions', 'agents', 'webServer']

const SCHEMA_VERSION = 1
const LOG_DIR = '.dsh-require-log'
const FILE_DIGITS = 6
const SELF_NAME = 'dsh-require-log'
const AUTH_HEADERS = new Set([
  'authorization',
  'proxy-authorization',
  'cookie',
  'set-cookie',
])
const SECRET_KEY = /(^|[-_])(api[-_]?key|token|secret|password|credential)([-_]|$)/i

const counters = new Map()
const turnCounters = new Map()
const als = new AsyncLocalStorage()
const stateCache = new Map()
let lastSessionCwd = null

export function apply(ctx) {
  const logger = ctx.logger
  const previousFetch = globalThis.fetch

  if (typeof previousFetch === 'function') {
    const wrappedFetch = async function (input, init) {
      const store = als.getStore()
      if (!store || !store.captureHttp) {
        return Reflect.apply(previousFetch, this, [input, init])
      }
      try {
        const request = await captureHttpRequest(input, init)
        store.httpState.requests.push(request)
        scheduleHttpWrite(store)
      } catch (error) {
        store.httpState.errors.push(jsonSafe(error))
        scheduleHttpWrite(store)
      }
      return Reflect.apply(previousFetch, this, [input, init])
    }

    ctx.effect(() => {
      globalThis.fetch = wrappedFetch
      return () => {
        if (globalThis.fetch === wrappedFetch) globalThis.fetch = previousFetch
      }
    })
  }

  ctx.on('llm/stream', (options, next) => captureStream(ctx, options, next, logger))

  ctx.effect(() => ctx.webServer.register({
    kind: 'exact',
    path: '/dsh-require-log/state',
    auth: 'anonymous',
    handler: (request, response) => handleStateRoute(ctx, request, response),
  }))
}

async function* captureStream(ctx, options, next, logger) {
  let target
  try {
    target = captureSession(ctx, options)
    if (target === null) {
      yield* next()
      return
    }
    if (!await isSessionEnabled(target)) {
      yield* next()
      return
    }
  } catch (error) {
    logCaptureError(logger, 'state', error)
    yield* next()
    return
  }
  let store
  try {
    store = await prepareCapture(ctx, options, logger)
  } catch (error) {
    logCaptureError(logger, 'prepare', error)
    yield* next()
    return
  }
  yield* runCapture(store, next)
}

async function prepareCapture(ctx, options, logger) {
  const startedAt = Date.now()
  const resolved = resolveMeta(ctx, options)
  const sessionDir = join(
    resolved.cwd,
    LOG_DIR,
    'sessions',
    ...resolved.dirIds.map(safeSegment),
  )
  const callIndex = await allocateIndex(sessionDir)
  const fileBase = String(callIndex).padStart(FILE_DIGITS, '0')
  const mainFile = join(sessionDir, `${fileBase}.json`)
  const httpFile = join(sessionDir, `${fileBase}.http.json`)
  const captureHttp = resolved.rootTurn !== null
    && resolved.rootTurn >= 1
    && resolved.rootTurn <= 3
  const recordId = `${resolved.dirIds.map(safeSegment).join('/')}:${fileBase}`
  const callIndexInTurn = nextCallIndexInTurn(resolved.sessionId, resolved.turn)
  const meta = {
    ...resolved.meta,
    record_id: recordId,
    call_index: callIndex,
    call_index_in_turn: callIndexInTurn,
    started_at: new Date(startedAt).toISOString(),
    finished_at: null,
    duration_ms: null,
    ttft_ms: null,
    system_prompt_hash: hashText(systemPromptText(options)),
    message_count: options.messages?.length ?? 0,
    tool_count: options.tools?.length ?? 0,
    http_captured: false,
  }
  const record = {
    schema_version: SCHEMA_VERSION,
    meta,
    dsh_request: buildDshRequest(options),
    response: null,
    stream_chunks: [],
  }
  const httpState = {
    requests: [],
    errors: [],
  }
  const store = {
    startedAt,
    mainFile,
    captureHttp,
    recordId,
    meta,
    record,
    httpFile,
    httpState,
    httpWrite: Promise.resolve(),
    logger,
  }

  await writeJson(mainFile, record, logger)
  if (captureHttp) await writeHttp(store)
  return store
}

async function* runCapture(store, next) {
  const chunks = []
  let firstChunkAt = null
  let finishReason = null
  let replayState = null
  let usage = null
  let thrown = null
  let iterator
  let completed = false

  try {
    const stream = store.captureHttp ? als.run(store, () => next()) : next()
    iterator = stream[Symbol.asyncIterator]()
    while (true) {
      const item = store.captureHttp
        ? await als.run(store, () => iterator.next())
        : await iterator.next()
      if (item.done) {
        completed = true
        break
      }
      const chunk = item.value
      if (firstChunkAt === null) firstChunkAt = Date.now()
      chunks.push(chunk)
      if (chunk.type === 'usage') usage = chunk.usage
      if (chunk.type === 'finish') {
        finishReason = chunk.reason
        replayState = chunk.replayState ?? null
      }
      yield chunk
    }
  } catch (error) {
    thrown = error
    throw error
  } finally {
    if (!completed && iterator?.return !== undefined) {
      try {
        await iterator.return()
      } catch (error) {
        logCaptureError(store.logger, 'close', error)
      }
    }
    try {
      const finishedAt = Date.now()
      store.record.meta.finished_at = new Date(finishedAt).toISOString()
      store.record.meta.duration_ms = finishedAt - store.startedAt
      store.record.meta.ttft_ms = firstChunkAt === null ? null : firstChunkAt - store.startedAt
      store.record.meta.http_captured = store.httpState.requests.length > 0
      store.record.response = buildResponse({
        chunks,
        finishReason,
        replayState,
        usage,
        thrown,
      })
      store.record.stream_chunks = jsonSafe(chunks)
      await writeJson(store.mainFile, store.record, store.logger)
      if (store.captureHttp) {
        await store.httpWrite
        await writeHttp(store)
      }
    } catch (error) {
      logCaptureError(store.logger, 'finalize', error)
    }
  }
}

function resolveMeta(ctx, options) {
  const sessionId = options.sessionId == null ? null : String(options.sessionId)
  const session = sessionId === null ? undefined : ctx.sessions.get(options.sessionId)
  const chain = session === undefined ? [] : sessionChain(ctx, session)
  const root = chain.length > 0 ? chain[0] : session
  const rootTurn = root === undefined ? null : safeTurn(ctx, root)
  const turn = session === undefined ? null : safeTurn(ctx, session)
  const initiator = session === undefined ? initiatorSession(ctx) : undefined
  const caller = session === undefined ? detectCaller() : undefined
  const plugin = caller?.plugin ?? null
  const cwd = resolve(
    session?.header?.cwd
      ?? (session === undefined ? undefined : ctx.get('workingDirectory')?.get(session))
      ?? initiator?.cwd
      ?? lastSessionCwd
      ?? ctx.get('workingDirectory')?.defaultDirectory
      ?? process.cwd(),
  )
  if (session !== undefined) lastSessionCwd = cwd
  const dirIds = chain.length > 0
    ? chain.map(item => String(item.id))
    : sessionId === null
      ? [pluginDirName(plugin)]
      : [sessionId]
  const parentSessionId = session?.header?.parentSession == null
    ? null
    : String(session.header.parentSession)
  const agent = session === undefined
    ? (plugin === null ? 'agentless' : 'plugin')
    : parentSessionId !== null || session.header?.origin === 'subagent'
      ? 'subagent'
      : 'main'

  return {
    cwd,
    dirIds,
    sessionId,
    rootTurn,
    turn,
    plugin,
    caller,
    initiator,
    meta: {
      session_id: sessionId,
      root_session_id: root === undefined ? sessionId : String(root.id),
      parent_session_id: parentSessionId,
      agent,
      plugin,
      initiator_session_id: initiator?.id ?? null,
      turn_index: turn,
      root_turn_index: rootTurn,
      purpose: options.purpose ?? null,
      provider: options.provider,
      model: options.model,
      reasoning_effort: options.reasoningEffort ?? null,
      temperature: options.temperature ?? null,
      max_tokens: options.maxTokens ?? null,
      stream: true,
      caller: caller?.frames ?? null,
    },
  }
}

function initiatorSession(ctx) {
  try {
    const agent = ctx.agents.currentInitiator?.()
    if (agent === undefined) return undefined
    const session = ctx.sessions.get(agent.id)
    if (session === undefined) return undefined
    return {
      id: String(session.id),
      cwd: session.header?.cwd ?? ctx.get('workingDirectory')?.get(session),
    }
  } catch {
    return undefined
  }
}

function captureSession(ctx, options) {
  if (options.sessionId != null) {
    const session = ctx.sessions.get(options.sessionId)
    const root = session === undefined ? undefined : (sessionChain(ctx, session)[0] ?? session)
    return {
      sessionId: String(options.sessionId),
      stateSessionId: root === undefined ? String(options.sessionId) : String(root.id),
      cwd: resolve(
        root?.header?.cwd
          ?? (root === undefined ? undefined : ctx.get('workingDirectory')?.get(root))
          ?? ctx.get('workingDirectory')?.defaultDirectory
          ?? process.cwd(),
      ),
    }
  }
  const initiator = initiatorSession(ctx)
  if (initiator?.id == null) return null
  const session = ctx.sessions.get(initiator.id)
  const root = session === undefined ? undefined : (sessionChain(ctx, session)[0] ?? session)
  return {
    sessionId: initiator.id,
    stateSessionId: root === undefined ? initiator.id : String(root.id),
    cwd: resolve(
      root?.header?.cwd
        ?? (root === undefined ? undefined : ctx.get('workingDirectory')?.get(root))
        ?? ctx.get('workingDirectory')?.defaultDirectory
        ?? process.cwd(),
    ),
  }
}

async function isSessionEnabled(target) {
  const state = await loadSessionState(target.cwd)
  return state.sessions[target.stateSessionId] === true
}

async function loadSessionState(cwd) {
  const workspace = resolve(cwd)
  const cached = stateCache.get(workspace)
  if (cached !== undefined) return cached
  const state = { version: 1, sessions: {} }
  try {
    const text = await readFile(join(workspace, LOG_DIR, 'session-state.json'), 'utf8')
    const parsed = JSON.parse(text)
    if (parsed !== null
      && typeof parsed === 'object'
      && parsed.sessions !== null
      && typeof parsed.sessions === 'object') {
      state.sessions = { ...parsed.sessions }
    }
  } catch {
    // Missing or malformed state means every session starts disabled.
  }
  stateCache.set(workspace, state)
  return state
}

async function saveSessionState(cwd, state) {
  const workspace = resolve(cwd)
  const file = join(workspace, LOG_DIR, 'session-state.json')
  await mkdir(dirname(file), { recursive: true })
  await writeFile(file, `${JSON.stringify(state, null, 2)}\n`, 'utf8')
}

function sessionCwd(ctx, sessionId) {
  const session = ctx.sessions.get(sessionId)
  return resolve(
    session?.header?.cwd
      ?? (session === undefined ? undefined : ctx.get('workingDirectory')?.get(session))
      ?? ctx.get('workingDirectory')?.defaultDirectory
      ?? process.cwd(),
  )
}

function rootSessionId(ctx, sessionId) {
  const session = ctx.sessions.get(sessionId)
  if (session === undefined) return sessionId
  return String((sessionChain(ctx, session)[0] ?? session).id)
}

async function handleStateRoute(ctx, request, response) {
  try {
    const url = new URL(request.url ?? '/', `http://${request.headers.host ?? 'localhost'}`)
    const sessionId = url.searchParams.get('sessionId') ?? ''
    if (sessionId.length === 0) {
      return sendJson(response, { error: 'sessionId required' }, 400)
    }
    if (!isSameOriginHeaders(request.headers)) {
      return sendJson(response, { error: 'forbidden' }, 403)
    }
    if (request.method === 'POST' && request.headers['x-dsh-require-log'] !== '1') {
      return sendJson(response, { error: 'forbidden' }, 403)
    }
    const stateSessionId = rootSessionId(ctx, sessionId)
    const cwd = sessionCwd(ctx, stateSessionId)
    if (request.method === 'GET') {
      const state = await loadSessionState(cwd)
      return sendJson(response, { enabled: state.sessions[stateSessionId] === true })
    }
    if (request.method !== 'POST') {
      return sendJson(response, { error: 'method not allowed' }, 405)
    }
    const body = await readRequestBody(request)
    let parsed
    try {
      parsed = JSON.parse(body)
    } catch {
      return sendJson(response, { error: 'invalid json' }, 400)
    }
    if (parsed === null || typeof parsed.enabled !== 'boolean') {
      return sendJson(response, { error: 'enabled boolean required' }, 400)
    }
    const state = await loadSessionState(cwd)
    state.sessions[stateSessionId] = parsed.enabled
    await saveSessionState(cwd, state)
    return sendJson(response, { enabled: parsed.enabled })
  } catch (error) {
    logCaptureError(ctx.logger, 'state route', error)
    return sendJson(response, { error: 'state request failed' }, 500)
  }
}

async function readRequestBody(request) {
  let body = ''
  for await (const chunk of request) {
    body += typeof chunk === 'string' ? chunk : Buffer.from(chunk).toString('utf8')
  }
  return body
}

function sendJson(response, value, status = 200) {
  response.statusCode = status
  response.setHeader('content-type', 'application/json; charset=utf-8')
  response.setHeader('cache-control', 'no-store')
  response.end(JSON.stringify(value))
}

function isSameOriginHeaders(headers) {
  if (headers['sec-fetch-site'] === 'cross-site') return false
  const origin = headers.origin
  if (origin === undefined) return true
  const host = headers.host
  if (host === undefined) return false
  try {
    return new URL(origin).host === host
  } catch {
    return false
  }
}

function detectCaller() {
  const limit = Error.stackTraceLimit
  Error.stackTraceLimit = 50
  const stack = new Error().stack ?? ''
  Error.stackTraceLimit = limit
  const frames = stack
    .split('\n')
    .slice(1)
    .map(line => line.trim())
    .filter(Boolean)
  return {
    plugin: pluginFromFrames(frames),
    frames: frames.slice(0, 20),
  }
}

function pluginFromFrames(frames) {
  for (const frame of frames) {
    const match = frame.match(/(?:file:\/\/\/)?([A-Za-z]:[\\/][^():]+|\/[^():]+)/)
    if (match === null) continue
    const normalized = match[1].replace(/\\/g, '/')
    const marker = '/node_modules/'
    const index = normalized.lastIndexOf(marker)
    if (index !== -1) {
      const rest = normalized.slice(index + marker.length)
      const parts = rest.split('/')
      const name = parts[0]?.startsWith('@')
        ? `${parts[0]}/${parts[1]}`
        : parts[0]
      if (name !== undefined
        && name.length > 0
        && name !== SELF_NAME
        && !name.startsWith('@deepseek-ai/')) {
        return name
      }
    }
    const source = normalized.match(/\/([^/]+)\/(?:index|lib\/[^/]+|dist\/[^/]+)\.js$/)
    if (source !== null && source[1] !== 'node_modules' && source[1] !== SELF_NAME) {
      return source[1]
    }
  }
  return null
}

function pluginDirName(plugin) {
  if (plugin === null) return '_unknown'
  const parts = plugin.split('/')
  return parts[parts.length - 1] || '_unknown'
}

function sessionChain(ctx, session) {
  const chain = [session]
  const seen = new Set([String(session.id)])
  let current = session
  while (current.header.parentSession != null) {
    const parentId = String(current.header.parentSession)
    if (seen.has(parentId)) break
    const parent = ctx.sessions.get(current.header.parentSession)
    if (parent === undefined) break
    seen.add(parentId)
    chain.unshift(parent)
    current = parent
  }
  return chain
}

function safeTurn(ctx, session) {
  try {
    const turn = ctx.agents.turnBoundaryOf(session).lastTurn
    return Number.isFinite(turn) && turn > 0 ? turn : null
  } catch {
    return null
  }
}

async function allocateIndex(directory) {
  let state = counters.get(directory)
  if (state === undefined) {
    state = { next: 1, ready: null }
    counters.set(directory, state)
  }
  if (state.ready === null) {
    state.ready = (async () => {
      try {
        const names = await readdir(directory)
        let max = 0
        for (const name of names) {
          const match = /^(\d{6})\.json$/.exec(name)
          if (match !== null) max = Math.max(max, Number(match[1]))
        }
        state.next = max + 1
      } catch {
        // Directory does not exist yet; mkdir below creates it.
      }
    })()
  }
  await state.ready
  const index = state.next
  state.next += 1
  return index
}

function nextCallIndexInTurn(sessionId, turn) {
  if (turn === null) return null
  const key = `${sessionId ?? '_agentless'}:${turn}`
  const next = (turnCounters.get(key) ?? 0) + 1
  turnCounters.set(key, next)
  return next
}

function buildDshRequest(options) {
  return {
    layer: 'dsh',
    provider: options.provider,
    model: options.model,
    reasoning_effort: options.reasoningEffort ?? null,
    temperature: options.temperature ?? null,
    max_tokens: options.maxTokens ?? null,
    stop: options.stop ?? null,
    purpose: options.purpose ?? null,
    session_id: options.sessionId == null ? null : String(options.sessionId),
    stream: true,
    system: options.system ?? null,
    messages: options.messages,
    tools: options.tools ?? null,
    tool_history: options.toolHistory ?? null,
  }
}

function buildResponse({ chunks, finishReason, replayState, usage, thrown }) {
  const blocks = []
  for (const chunk of chunks) {
    if (chunk.type === 'block-end' && chunk.block !== undefined) {
      blocks[chunk.index] = chunk.block
    }
  }
  const content = blocks.filter(Boolean)

  if (content.length === 0) {
    const text = chunks
      .filter(chunk => chunk.type === 'text-delta')
      .map(chunk => chunk.text)
      .join('')
    const reasoning = chunks
      .filter(chunk => chunk.type === 'reasoning-delta')
      .map(chunk => chunk.text)
      .join('')
    if (text.length > 0) content.push({ type: 'text', text })
    if (reasoning.length > 0) content.push({ type: 'reasoning', text: reasoning })
  }

  let status = 'incomplete'
  if (finishReason?.kind === 'stop'
    || finishReason?.kind === 'tool-calls'
    || finishReason?.kind === 'max-tokens') {
    status = 'completed'
  } else if (finishReason?.kind === 'aborted') {
    status = 'aborted'
  } else if (finishReason?.kind === 'error' || thrown !== null) {
    status = 'error'
  }

  return {
    status,
    finish_reason: finishReason,
    usage: usage ?? null,
    content,
    text: content.filter(block => block.type === 'text').map(block => block.text).join(''),
    reasoning: content
      .filter(block => block.type === 'reasoning')
      .map(block => block.text)
      .join(''),
    tool_calls: content.filter(block => block.type === 'tool-call'),
    replay_state: replayState,
    error: thrown === null ? (finishReason?.failure ?? null) : jsonSafe(thrown),
  }
}

async function captureHttpRequest(input, init) {
  const request = typeof Request !== 'undefined' && input instanceof Request ? input : null
  const url = request === null ? String(input) : request.url
  const method = String(init?.method ?? request?.method ?? 'GET').toUpperCase()
  const headers = headersToObject(init?.headers ?? request?.headers)
  let body = init?.body ?? null

  if (body == null && request !== null) {
    try {
      body = await request.clone().text()
    } catch {
      body = null
    }
  }

  const bodyText = await bodyToText(body)
  let bodyJson = null
  if (bodyText !== null) {
    try {
      bodyJson = JSON.parse(bodyText)
    } catch {
      bodyJson = null
    }
  }

  return {
    captured_at: new Date().toISOString(),
    method,
    url,
    headers: maskHeaders(headers),
    body: bodyJson ?? bodyText,
  }
}

function headersToObject(headers) {
  if (headers == null) return {}
  if (typeof Headers !== 'undefined' && headers instanceof Headers) {
    return Object.fromEntries(headers.entries())
  }
  if (Array.isArray(headers)) return Object.fromEntries(headers)
  if (typeof headers === 'object') return { ...headers }
  return {}
}

async function bodyToText(body) {
  if (body == null) return null
  if (typeof body === 'string') return body
  if (body instanceof Uint8Array) return new TextDecoder().decode(body)
  if (body instanceof ArrayBuffer) return new TextDecoder().decode(new Uint8Array(body))
  if (ArrayBuffer.isView(body)) {
    return new TextDecoder().decode(new Uint8Array(body.buffer, body.byteOffset, body.byteLength))
  }
  if (typeof URLSearchParams !== 'undefined' && body instanceof URLSearchParams) {
    return body.toString()
  }
  if (typeof FormData !== 'undefined' && body instanceof FormData) {
    return '[FormData]'
  }
  if (typeof ReadableStream !== 'undefined' && body instanceof ReadableStream) {
    return '[ReadableStream]'
  }
  return String(body)
}

function maskHeaders(headers) {
  const output = {}
  for (const [key, value] of Object.entries(headers)) {
    output[key] = isSecretHeader(key) ? maskValue(value) : value
  }
  return output
}

function isSecretHeader(key) {
  const lower = key.toLowerCase()
  return AUTH_HEADERS.has(lower) || SECRET_KEY.test(lower)
}

function maskValue(value) {
  if (Array.isArray(value)) return value.map(maskValue)
  const text = typeof value === 'string' ? value : JSON.stringify(value) ?? String(value)
  return '*'.repeat(text.length)
}

function scheduleHttpWrite(store) {
  store.httpWrite = store.httpWrite
    .then(() => writeHttp(store))
    .catch(() => {})
}

async function writeHttp(store) {
  const document = {
    schema_version: SCHEMA_VERSION,
    record_id: store.recordId,
    layer: 'provider-http',
    available: store.httpState.requests.length > 0,
    reason: store.httpState.requests.length > 0
      ? null
      : 'provider HTTP request was not captured; the adapter may not use global fetch',
    meta: store.meta,
    requests: jsonSafe(store.httpState.requests),
    errors: jsonSafe(store.httpState.errors),
  }
  await writeJson(store.httpFile, document, store.logger)
}

async function writeJson(file, data, logger) {
  try {
    await mkdir(dirname(file), { recursive: true })
    await writeFile(file, `${JSON.stringify(data, null, 2)}\n`, 'utf8')
  } catch (error) {
    logCaptureError(logger, `write ${file}`, error)
  }
}

function logCaptureError(logger, phase, error) {
  try {
    const detail = error instanceof Error
      ? (error.stack ?? error.message)
      : String(error)
    logger?.error(`[dsh-require-log] ${phase} failed: ${detail}`)
  } catch {
    // Logging must never change the model call.
  }
}

function hashText(text) {
  return createHash('sha256').update(String(text ?? ''), 'utf8').digest('hex')
}

function systemPromptText(options) {
  const parts = []
  if (typeof options.system === 'string' && options.system.length > 0) {
    parts.push(options.system)
  }
  for (const message of options.messages ?? []) {
    if (message.role !== 'system' && message.role !== 'developer') continue
    const text = messageText(message.content)
    if (text.length > 0) parts.push(text)
  }
  return parts.join('\n\n')
}

function messageText(content) {
  if (typeof content === 'string') return content
  if (!Array.isArray(content)) return ''
  return content
    .map(block => block?.type === 'text' ? block.text : '')
    .join('')
}

function safeSegment(value) {
  const text = String(value ?? '')
  return text.replace(/[^A-Za-z0-9._-]/g, '_') || '_'
}

function jsonSafe(value, seen = new WeakSet()) {
  if (value === null) return null
  if (typeof value === 'string' || typeof value === 'boolean') return value
  if (typeof value === 'number') return Number.isFinite(value) ? value : String(value)
  if (typeof value === 'bigint') return value.toString()
  if (typeof value === 'undefined' || typeof value === 'function' || typeof value === 'symbol') {
    return undefined
  }
  if (value instanceof Error) {
    return {
      name: value.name,
      message: value.message,
      stack: value.stack ?? null,
      code: value.code ?? null,
      status: value.status ?? null,
      request_id: value.requestId ?? null,
    }
  }
  if (typeof value !== 'object') return String(value)
  if (seen.has(value)) return '[Circular]'
  seen.add(value)

  let output
  if (Array.isArray(value)) {
    output = value.map(item => jsonSafe(item, seen))
  } else if (typeof Map !== 'undefined' && value instanceof Map) {
    output = Object.fromEntries([...value].map(([key, item]) => [String(key), jsonSafe(item, seen)]))
  } else if (typeof Set !== 'undefined' && value instanceof Set) {
    output = [...value].map(item => jsonSafe(item, seen))
  } else if (typeof AbortSignal !== 'undefined' && value instanceof AbortSignal) {
    output = '[AbortSignal]'
  } else if (typeof Headers !== 'undefined' && value instanceof Headers) {
    output = maskHeaders(Object.fromEntries(value.entries()))
  } else if (typeof Request !== 'undefined' && value instanceof Request) {
    output = { url: value.url, method: value.method }
  } else if (typeof Response !== 'undefined' && value instanceof Response) {
    output = { url: value.url, status: value.status }
  } else {
    output = {}
    for (const [key, item] of Object.entries(value)) {
      if (key === 'signal') {
        output[key] = '[AbortSignal]'
        continue
      }
      const safe = jsonSafe(item, seen)
      if (safe !== undefined) output[key] = safe
    }
  }

  seen.delete(value)
  return output
}
