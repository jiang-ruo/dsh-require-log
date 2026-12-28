import { createHash } from 'node:crypto'
import { AsyncLocalStorage } from 'node:async_hooks'
import { mkdir, readFile, readdir, writeFile } from 'node:fs/promises'
import { join, dirname, resolve } from 'node:path'

/**
 * dsh-require-log 的业务边界：
 * - 每个会话由用户决定是否记录，默认关闭。
 * - 开启后同时保存 DSH 内部请求单和 provider 实际 HTTP 请求，方便对比两者差异。
 * - HTTP 抓不到时保留“不可用”标记，不伪造报文。
 * - 鉴权字段只保留字段名，值用等长星号替换。
 * - 日志写入失败不得影响模型调用。
 */
export const name = 'dsh-require-log'
export const inject = ['llm', 'sessions', 'agents', 'webServer']

const SCHEMA_VERSION = 1
const LOG_DIR = '.dsh-require-log'
const FILE_DIGITS = 6
const SELF_NAME = 'dsh-require-log'
// 业务上只掩码鉴权相关字段；正文内容按用户要求原样保留。
const AUTH_HEADERS = new Set([
  'authorization',
  'proxy-authorization',
  'cookie',
  'set-cookie',
])
const SECRET_KEY = /(^|[-_])(api[-_]?key|token|secret|password|credential)([-_]|$)/i

// 编号与回合计数的内存缓存；只在当前进程内使用，落盘后以文件为准。
const counters = new Map()
const turnCounters = new Map()
const als = new AsyncLocalStorage()
const stateCache = new Map()
let lastSessionCwd = null

/**
 * 插件入口：接管每次模型调用、provider HTTP 请求，并提供会话开关的读写接口。
 * 任何日志或开关异常都只影响记录本身，不改变模型调用结果。
 */
export function apply(ctx) {
  const logger = ctx.logger
  const previousFetch = globalThis.fetch

  if (typeof previousFetch === 'function') {
    const wrappedFetch = async function (input, init) {
      const store = als.getStore()
      if (!store) {
        return Reflect.apply(previousFetch, this, [input, init])
      }
      // 这条 fetch 属于当前正在记录的模型调用，保存 provider 实际发出的请求。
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

  // 对话工具栏的“请求日志”开关通过这个同源接口读写。
  ctx.effect(() => ctx.webServer.register({
    kind: 'exact',
    path: '/dsh-require-log/state',
    auth: 'anonymous',
    handler: (request, response) => handleStateRoute(ctx, request, response),
  }))
}

/**
 * 每次模型调用先判断该会话是否由用户开启。
 * 关闭、无法归属会话或开关读取失败时直接透传模型流，不产生日志。
 */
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

/**
 * 为一次调用建立两条记录：
 * - .dsh.json：DSH 自己组装的请求单和完整响应。
 * - .http.json：provider 实际 HTTP 请求，用于和 DSH 请求单对照。
 * 主记录先落盘，保证调用中途崩溃也能留下请求现场。
 */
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
  const mainFile = join(sessionDir, `${fileBase}.dsh.json`)
  const httpFile = join(sessionDir, `${fileBase}.http.json`)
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
    recordId,
    meta,
    record,
    httpFile,
    httpState,
    httpWrite: Promise.resolve(),
    logger,
  }

  await writeJson(mainFile, record, logger)
  await writeHttp(store)
  return store
}

/**
 * 把模型流原样交给调用方，同时收集原始 chunk、usage、结束原因和错误。
 * 正常结束、报错、取消都会补写最终响应；提前断开也会留下“未完成”状态。
 */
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
    const stream = als.run(store, () => next())
    iterator = stream[Symbol.asyncIterator]()
    while (true) {
      const item = await als.run(store, () => iterator.next())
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
      await store.httpWrite
      await writeHttp(store)
    } catch (error) {
      logCaptureError(store.logger, 'finalize', error)
    }
  }
}

/**
 * 解析一条模型调用的业务归属：属于哪个会话、哪个根会话、哪个子 agent，
 * 或者没有会话时由哪个插件发起。
 * 目录、开关归属和父子关系都由这里决定。
 */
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
    ? chain.map(dirSegment)
    : [pluginDirName(plugin)]
  const parentSessionId = session?.header?.parentSession == null
    ? null
    : String(session.header.parentSession)
  const origin = session?.header?.origin ?? null
  const agent = session === undefined
    ? (plugin === null ? 'agentless' : 'plugin')
    : origin ?? (parentSessionId === null ? 'main' : 'unknown')

  return {
    cwd,
    dirIds,
    sessionId,
    turn,
    meta: {
      session_id: sessionId,
      root_session_id: root === undefined ? sessionId : String(root.id),
      parent_session_id: parentSessionId,
      agent,
      origin,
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

/**
 * 审批判断等没有 sessionId 的调用，靠“发起会话”找到归属。
 * 找不到发起会话时返回空，让调用方跳过记录。
 */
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

/**
 * 决定这次调用应该检查哪个会话的开关、日志写到哪个工作区。
 * 会话开关按根会话生效，子 agent 跟随根会话。
 */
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

/**
 * 开关默认关闭：没有状态文件、没有该会话记录或读取失败都按关闭处理。
 */
async function isSessionEnabled(target) {
  const state = await loadSessionState(target.cwd)
  return state.sessions[target.stateSessionId] === true
}

/**
 * 开关状态按工作区保存，跟随项目目录而不是全局 profile。
 * 文件损坏时回到“全部关闭”，避免误记录。
 */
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

/**
 * 只保存会话开关，不保存任何模型内容。
 */
async function saveSessionState(cwd, state) {
  const workspace = resolve(cwd)
  const file = join(workspace, LOG_DIR, 'session-state.json')
  await mkdir(dirname(file), { recursive: true })
  await writeFile(file, `${JSON.stringify(state, null, 2)}\n`, 'utf8')
}

/**
 * 找到会话所在工作区，开关文件和日志目录都写在这里。
 */
function sessionCwd(ctx, sessionId) {
  const session = ctx.sessions.get(sessionId)
  return resolve(
    session?.header?.cwd
      ?? (session === undefined ? undefined : ctx.get('workingDirectory')?.get(session))
      ?? ctx.get('workingDirectory')?.defaultDirectory
      ?? process.cwd(),
  )
}

/**
 * 子 agent 的开关由根会话决定，目录仍保留子 agent 自己的层级。
 */
function rootSessionId(ctx, sessionId) {
  const session = ctx.sessions.get(sessionId)
  if (session === undefined) return sessionId
  return String((sessionChain(ctx, session)[0] ?? session).id)
}

/**
 * “请求日志”开关的读写接口：
 * GET 返回当前会话是否开启，POST 修改并持久化。
 * 只接受当前页面的同源请求，避免其他本地页面误改。
 */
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

/**
 * 读取前端提交的开关值。
 */
async function readRequestBody(request) {
  let body = ''
  for await (const chunk of request) {
    body += typeof chunk === 'string' ? chunk : Buffer.from(chunk).toString('utf8')
  }
  return body
}

/**
 * 开关状态不缓存，页面每次读取都拿到最新结果。
 */
function sendJson(response, value, status = 200) {
  response.statusCode = status
  response.setHeader('content-type', 'application/json; charset=utf-8')
  response.setHeader('cache-control', 'no-store')
  response.end(JSON.stringify(value))
}

/**
 * 开关接口只服务当前 DSH 页面；跨站请求直接拒绝。
 */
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

/**
 * 没有 sessionId 的调用（例如审批判断）从调用栈识别发起插件。
 * 识别不到时保留原始栈帧，日志里写 _unknown。
 */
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

/**
 * 从调用栈里找插件包名；跳过 DSH 自身和本插件，避免把日志算到自己头上。
 */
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

/**
 * 目录只取插件短名，完整包名仍保留在 meta.plugin。
 */
function pluginDirName(plugin) {
  if (plugin === null) return '_unknown'
  const parts = plugin.split('/')
  return parts[parts.length - 1] || '_unknown'
}

/**
 * 子会话目录统一加来源前缀，不再按 origin 分支写多套规则：
 * 没有父会话的是根会话，用裸会话 ID；有父会话的用 `<来源>-<会话 ID>`。
 * 来源取 header.origin（subagent / side / rewind），缺失记 unknown，
 * 覆盖历史遗留的 fork 和其它没有写 origin 的插件建的子会话。
 */
function dirSegment(session) {
  const id = String(session.id)
  if (session.header?.parentSession == null) return id
  return `${session.header?.origin ?? 'unknown'}-${id}`
}

/**
 * 从当前会话一路向上找到根会话，用于目录层级和开关归属。
 */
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

/**
 * 回合号只用于记录上下文；拿不到时标记为空，不影响日志写入。
 */
function safeTurn(ctx, session) {
  try {
    const turn = ctx.agents.turnBoundaryOf(session).lastTurn
    return Number.isFinite(turn) && turn > 0 ? turn : null
  } catch {
    return null
  }
}

/**
 * 每次调用占一个递增编号；进程重启后从已有文件继续，避免覆盖旧日志。
 * 兼容用户手动改成的 .dsh.json 以及旧的 .json 编号。
 */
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
          const match = /^(\d{6})(?:\.dsh)?\.json$/.exec(name)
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

/**
 * 同一回合内的调用序号，方便看一条用户消息里实际发生了几次模型调用。
 */
function nextCallIndexInTurn(sessionId, turn) {
  if (turn === null) return null
  const key = `${sessionId ?? '_agentless'}:${turn}`
  const next = (turnCounters.get(key) ?? 0) + 1
  turnCounters.set(key, next)
  return next
}

/**
 * 保存 DSH 自己组装的请求单；它与 provider HTTP 报文分开保存。
 */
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

/**
 * 把流式 chunk 还原成可读响应，同时保留原始 chunk 供逐段排查。
 * 没有 block-end 的异常流也尽量从增量里恢复文本和推理内容。
 */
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

/**
 * 抓 provider 实际发出的 HTTP 请求；这是与 DSH 请求单对照的另一半。
 * 请求体尽量还原为 JSON，读取不了的流只记录类型标记。
 */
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

/**
 * 请求头统一成普通对象；鉴权值稍后会做等长掩码。
 */
function headersToObject(headers) {
  if (headers == null) return {}
  if (typeof Headers !== 'undefined' && headers instanceof Headers) {
    return Object.fromEntries(headers.entries())
  }
  if (Array.isArray(headers)) return Object.fromEntries(headers)
  if (typeof headers === 'object') return { ...headers }
  return {}
}

/**
 * 尽量把请求体还原成文本；无法读取的流不强行消费。
 */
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

/**
 * 鉴权字段保留字段名，值替换为等长星号，避免日志泄露凭证。
 */
function maskHeaders(headers) {
  const output = {}
  for (const [key, value] of Object.entries(headers)) {
    output[key] = isSecretHeader(key) ? maskValue(value) : value
  }
  return output
}

/**
 * 识别常见的鉴权头和密钥类字段。
 */
function isSecretHeader(key) {
  const lower = key.toLowerCase()
  return AUTH_HEADERS.has(lower) || SECRET_KEY.test(lower)
}

/**
 * 掩码长度与原值一致，便于对照字段结构但不暴露内容。
 */
function maskValue(value) {
  if (Array.isArray(value)) return value.map(maskValue)
  const text = typeof value === 'string' ? value : JSON.stringify(value) ?? String(value)
  return '*'.repeat(text.length)
}

/**
 * 一个模型调用可能产生多次 HTTP 请求，按顺序补写 .http.json。
 */
function scheduleHttpWrite(store) {
  store.httpWrite = store.httpWrite
    .then(() => writeHttp(store))
    .catch(() => {})
}

/**
 * HTTP 附件只负责 provider 请求；抓不到时明确标记为不可用，不伪造。
 */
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

/**
 * 日志写入失败只记录插件错误，不影响模型调用。
 */
async function writeJson(file, data, logger) {
  try {
    await mkdir(dirname(file), { recursive: true })
    await writeFile(file, `${JSON.stringify(data, null, 2)}\n`, 'utf8')
  } catch (error) {
    logCaptureError(logger, `write ${file}`, error)
  }
}

/**
 * 任何日志错误都不能冒泡到模型调用链。
 */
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

/**
 * 用哈希快速比较多次请求的 system prompt 是否变化。
 */
function hashText(text) {
  return createHash('sha256').update(String(text ?? ''), 'utf8').digest('hex')
}

/**
 * DSH 会把 system prompt 放进 system/developer 消息里，
 * 这里按业务语义合并后再计算哈希。
 */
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

/**
 * 会话 ID 和插件名可能带路径字符，转换成安全目录名。
 */
function safeSegment(value) {
  const text = String(value ?? '')
  return text.replace(/[^A-Za-z0-9._-]/g, '_') || '_'
}

/**
 * 日志必须可读且可序列化；循环引用和特殊对象转成明确标记。
 */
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
