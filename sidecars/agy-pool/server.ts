import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process';
import { mkdir, rm, writeFile } from 'node:fs/promises';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

export type PoolConfig = {
  host: string;
  port: number;
  bin: string;
  profilesDir: string;
  accounts: Map<string, string>;
};

type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
type JsonObject = { [key: string]: Json };
type Block = { type: 'text'; text: string } | { type: 'image'; mimeType: string; data: string };
type Turn = { model: string; blocks: Block[]; json: boolean; schema?: Json };
type Usage = { inputTokens: number; outputTokens: number; thoughtTokens: number; totalTokens: number };
type PromptResult = { stopReason: string; usage: Usage };

const agentDefinition = `---
name: wandermuse
description: Answers one request.
mainAgent: true
subagent: false
tools: [finish]
---

# Wandermuse

Answer the request.
`;

const families: Record<string, { levels: string[]; fallback: string }> = {
  'gemini-4-hydrogen': { levels: ['low', 'medium', 'high', 'xhigh'], fallback: 'low' },
  'gemini-4-neon': { levels: ['low', 'medium', 'high', 'xhigh'], fallback: 'medium' },
  'gemini-4-carbon': { levels: ['low', 'medium', 'high'], fallback: 'high' },
};

export const modelIds = Object.entries(families).flatMap(([base, { levels }]) => [
  base,
  ...levels.map((level) => `${base}-${level}`),
]);

const sessionIdPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;

const isRecord = (value: unknown): value is JsonObject =>
  typeof value === 'object' && value !== null && !Array.isArray(value);

class HttpError extends Error {
  status: number;
  retryAfter?: number;
  constructor(status: number, message: string, retryAfter?: number) {
    super(message);
    this.status = status;
    this.retryAfter = retryAfter;
  }
}

class AcpError extends Error {
  detail: string;
  constructor(error: JsonObject) {
    super(typeof error.message === 'string' ? error.message : 'agy acp error');
    this.detail = JSON.stringify(error);
  }
}

const retryUnits: Record<string, number> = {
  ms: 0.001,
  millisecond: 0.001,
  s: 1,
  sec: 1,
  second: 1,
  m: 60,
  min: 60,
  minute: 60,
  h: 3600,
  hr: 3600,
  hour: 3600,
};

export function retryAfterSeconds(text: string): number | undefined {
  const delay = /retryDelay\W+(\d+(?:\.\d+)?)s/iu.exec(text);
  if (delay) return Math.ceil(Number(delay[1]));
  const at = /(?:reset|retry)\w*\s+(?:at|on)\s+(\d{4}-\d{2}-\d{2}T[0-9:.]+(?:Z|[+-]\d{2}:\d{2})?)/iu.exec(
    text,
  );
  if (at) {
    const wait = Date.parse(at[1] ?? '') - Date.now();
    if (Number.isFinite(wait)) return Math.max(0, Math.ceil(wait / 1000));
  }
  const after = /(?:reset|retry)\w*\s+(?:in|after)\s+((?:\d+(?:\.\d+)?\s*[a-z]+\s*)+)/iu.exec(text);
  if (!after) return undefined;
  let seconds = 0;
  for (const [, amount, unit] of (after[1] ?? '').matchAll(/(\d+(?:\.\d+)?)\s*([a-z]+)/giu)) {
    const key = (unit ?? '').toLowerCase();
    const factor = retryUnits[key] ?? retryUnits[key.replace(/s$/u, '')];
    if (factor === undefined) break;
    seconds += Number(amount) * factor;
  }
  return seconds > 0 ? Math.ceil(seconds) : undefined;
}

function httpError(error: unknown): HttpError {
  if (error instanceof HttpError) return error;
  if (error instanceof AcpError) {
    if (/RESOURCE_EXHAUSTED|\b429\b|quota/iu.test(error.detail)) {
      return new HttpError(429, error.message, retryAfterSeconds(error.detail));
    }
    if (/authentication required|unauthenticated|not logged in/iu.test(error.detail)) {
      return new HttpError(401, error.message);
    }
    return new HttpError(502, error.message);
  }
  return new HttpError(502, error instanceof Error ? error.message : String(error));
}

class Worker {
  readonly email: string;
  readonly home: string;
  readonly workspace: string;
  readonly bin: string;
  ready: Promise<void> = Promise.resolve();
  isReady = false;
  restarts = 0;
  private child?: ChildProcessWithoutNullStreams;
  private nextId = 0;
  private pending = new Map<number, { resolve: (value: Json) => void; reject: (error: Error) => void }>();
  private listeners = new Map<string, (update: JsonObject) => void>();
  private stopped = false;

  constructor(bin: string, email: string, home: string) {
    this.bin = bin;
    this.email = email;
    this.home = home;
    this.workspace = join(home, 'workspace');
  }

  start() {
    const child = spawn(
      this.bin,
      [
        'acp',
        '--sandbox',
        '--agent',
        'wandermuse',
        '--include-default-customizations=false',
        '--disable-telemetry',
      ],
      {
        cwd: this.workspace,
        env: {
          HOME: this.home,
          PATH: process.env.PATH,
          AGY_CLI_FORCE_FILE_TOKEN_STORAGE: '1',
          AGY_ACP_FORCE_FILE_STORAGE: '1',
        },
        stdio: ['pipe', 'pipe', 'pipe'],
      },
    );
    this.child = child;
    let buffered = '';
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', (chunk: string) => {
      buffered += chunk;
      for (let end = buffered.indexOf('\n'); end >= 0; end = buffered.indexOf('\n')) {
        const line = buffered.slice(0, end).trim();
        buffered = buffered.slice(end + 1);
        if (line !== '') this.receive(child, line);
      }
    });
    child.stderr.on('data', (chunk: Buffer) => process.stderr.write(chunk));
    child.stdin.on('error', (error) => this.fail(child, error));
    child.on('error', (error) => this.fail(child, error));
    child.on('exit', (code, signal) =>
      this.fail(child, new Error(`agy acp for ${this.email} exited with ${signal ?? code}`)),
    );
    this.ready = this.call('initialize', {
      protocolVersion: 1,
      clientCapabilities: { fs: { readTextFile: false, writeTextFile: false }, terminal: false },
    }).then(() => {
      this.isReady = true;
    });
    this.ready.catch((error: unknown) => console.error(`agy acp for ${this.email} did not start`, error));
  }

  stop() {
    this.stopped = true;
    this.child?.kill();
  }

  call(method: string, params: JsonObject): Promise<Json> {
    const child = this.child;
    if (child === undefined) {
      return Promise.reject(new HttpError(503, `agy acp for ${this.email} is restarting`));
    }
    const id = ++this.nextId;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      child.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`);
    });
  }

  notify(method: string, params: JsonObject) {
    this.child?.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', method, params })}\n`);
  }

  async prompt(sessionId: string, prompt: Block[], onText: (text: string) => void) {
    this.listeners.set(sessionId, (update) => {
      const content = update.content;
      if (
        update.sessionUpdate === 'agent_message_chunk' &&
        isRecord(content) &&
        content.type === 'text' &&
        typeof content.text === 'string'
      ) {
        onText(content.text);
      }
    });
    try {
      return promptResult(await this.call('session/prompt', { sessionId, prompt }));
    } finally {
      this.listeners.delete(sessionId);
    }
  }

  private receive(child: ChildProcessWithoutNullStreams, line: string) {
    let message: unknown;
    try {
      message = JSON.parse(line);
    } catch {
      this.fail(child, new Error(`agy acp for ${this.email} wrote a non-JSON line`));
      return;
    }
    if (!isRecord(message)) {
      this.fail(child, new Error(`agy acp for ${this.email} wrote a non-object message`));
      return;
    }
    if (typeof message.method === 'string') {
      if (message.id !== undefined) this.answerAgentRequest(child, message);
      else if (message.method === 'session/update' && isRecord(message.params)) {
        const update = message.params.update;
        if (isRecord(update)) this.listeners.get(String(message.params.sessionId))?.(update);
      }
      return;
    }
    if (typeof message.id !== 'number') return;
    const waiter = this.pending.get(message.id);
    if (waiter === undefined) return;
    this.pending.delete(message.id);
    if (isRecord(message.error)) waiter.reject(new AcpError(message.error));
    else waiter.resolve(message.result ?? null);
  }

  private answerAgentRequest(child: ChildProcessWithoutNullStreams, message: JsonObject) {
    const reply: JsonObject = { jsonrpc: '2.0', id: message.id ?? null };
    if (message.method === 'session/request_permission') {
      const options = isRecord(message.params) && Array.isArray(message.params.options) ? message.params.options : [];
      const reject = options.find(
        (option) => isRecord(option) && typeof option.kind === 'string' && option.kind.startsWith('reject'),
      );
      reply.result = {
        outcome:
          isRecord(reject) && typeof reject.optionId === 'string'
            ? { outcome: 'selected', optionId: reject.optionId }
            : { outcome: 'cancelled' },
      };
    } else {
      reply.error = { code: -32601, message: `${String(message.method)} is not supported` };
    }
    child.stdin.write(`${JSON.stringify(reply)}\n`);
  }

  private fail(child: ChildProcessWithoutNullStreams, error: Error) {
    if (this.child !== child) return;
    this.child = undefined;
    this.isReady = false;
    child.kill();
    for (const waiter of this.pending.values()) waiter.reject(error);
    this.pending.clear();
    this.listeners.clear();
    console.error(error.message);
    if (this.stopped) return;
    this.restarts += 1;
    this.ready = Promise.reject(new HttpError(503, `agy acp for ${this.email} is restarting`));
    this.ready.catch(() => undefined);
    setTimeout(() => {
      if (!this.stopped) this.start();
    }, 1000).unref();
  }
}

function promptResult(result: Json): PromptResult {
  const record = isRecord(result) ? result : {};
  const usage = isRecord(record.usage) ? record.usage : {};
  const count = (key: string) => (typeof usage[key] === 'number' ? usage[key] : 0);
  return {
    stopReason: typeof record.stopReason === 'string' ? record.stopReason : 'end_turn',
    usage: {
      inputTokens: count('inputTokens'),
      outputTokens: count('outputTokens'),
      thoughtTokens: count('thoughtTokens'),
      totalTokens: count('totalTokens'),
    },
  };
}

function agyModel(model: string, level: Json | undefined) {
  const family = families[model];
  if (family === undefined) return modelIds.includes(model) ? model : undefined;
  const chosen = typeof level === 'string' && level !== '' ? level.toLowerCase() : family.fallback;
  return family.levels.includes(chosen) ? `${model}-${chosen}` : undefined;
}

export function normalizeSchema(schema: Json): Json {
  if (Array.isArray(schema)) return schema.map(normalizeSchema);
  if (!isRecord(schema)) return schema;
  const out: JsonObject = {};
  for (const [key, value] of Object.entries(schema)) {
    if (key === 'nullable' || key === 'propertyOrdering') continue;
    if (key === 'type' && typeof value === 'string') out.type = value.toLowerCase();
    else if (key === 'type' && Array.isArray(value)) {
      out.type = value.map((each) => (typeof each === 'string' ? each.toLowerCase() : each));
    } else if (key === 'properties' || key === '$defs' || key === 'definitions') {
      out[key] = isRecord(value)
        ? Object.fromEntries(Object.entries(value).map(([name, each]) => [name, normalizeSchema(each)]))
        : value;
    } else if (
      ['items', 'additionalProperties', 'anyOf', 'oneOf', 'allOf', 'prefixItems', 'not'].includes(key)
    ) {
      out[key] = normalizeSchema(value);
    } else out[key] = value;
  }
  if (schema.nullable === true) {
    if (typeof out.type === 'string') out.type = [out.type, 'null'];
    else if (Array.isArray(out.type) && !out.type.includes('null')) out.type = [...out.type, 'null'];
    if (Array.isArray(out.enum) && !out.enum.includes(null)) out.enum = [...out.enum, null];
  }
  return out;
}

function matchesType(value: Json, type: Json) {
  switch (type) {
    case 'null':
      return value === null;
    case 'boolean':
      return typeof value === 'boolean';
    case 'string':
      return typeof value === 'string';
    case 'integer':
      return Number.isInteger(value);
    case 'number':
      return typeof value === 'number' && Number.isFinite(value);
    case 'array':
      return Array.isArray(value);
    case 'object':
      return isRecord(value);
    default:
      return true;
  }
}

const same = (left: Json | undefined, right: Json) => JSON.stringify(left) === JSON.stringify(right);

function resolveRef(root: Json, ref: string): Json | undefined {
  if (!ref.startsWith('#')) return undefined;
  let node: Json | undefined = root;
  for (const part of ref.slice(1).split('/').filter(Boolean)) {
    const key = decodeURIComponent(part).replaceAll('~1', '/').replaceAll('~0', '~');
    node = isRecord(node) ? node[key] : Array.isArray(node) ? node[Number(key)] : undefined;
  }
  return node;
}

export function validate(value: Json, schema: Json, root: Json = schema, path = '$'): string | undefined {
  if (schema === false) return `${path} is not allowed`;
  if (!isRecord(schema)) return undefined;
  if (typeof schema.$ref === 'string') {
    const target = resolveRef(root, schema.$ref);
    if (target === undefined) return `${path} uses an unresolvable $ref ${schema.$ref}`;
    const error = validate(value, target, root, path);
    if (error !== undefined) return error;
  }
  if (schema.type !== undefined) {
    const types = Array.isArray(schema.type) ? schema.type : [schema.type];
    if (!types.some((type) => matchesType(value, type))) return `${path} must be ${types.join(' or ')}`;
  }
  if (Array.isArray(schema.enum) && !schema.enum.some((each) => same(each, value))) {
    return `${path} must be one of ${JSON.stringify(schema.enum)}`;
  }
  if ('const' in schema && !same(schema.const, value)) return `${path} must be ${JSON.stringify(schema.const)}`;
  for (const each of Array.isArray(schema.allOf) ? schema.allOf : []) {
    const error = validate(value, each, root, path);
    if (error !== undefined) return error;
  }
  if (Array.isArray(schema.anyOf) && !schema.anyOf.some((each) => validate(value, each, root, path) === undefined)) {
    return `${path} matches no anyOf branch`;
  }
  if (
    Array.isArray(schema.oneOf) &&
    schema.oneOf.filter((each) => validate(value, each, root, path) === undefined).length !== 1
  ) {
    return `${path} must match exactly one oneOf branch`;
  }
  if (typeof value === 'string') {
    if (typeof schema.minLength === 'number' && value.length < schema.minLength) {
      return `${path} must be at least ${schema.minLength} characters`;
    }
    if (typeof schema.maxLength === 'number' && value.length > schema.maxLength) {
      return `${path} must be at most ${schema.maxLength} characters`;
    }
    if (typeof schema.pattern === 'string' && !new RegExp(schema.pattern, 'u').test(value)) {
      return `${path} must match ${schema.pattern}`;
    }
  }
  if (typeof value === 'number') {
    if (typeof schema.minimum === 'number' && value < schema.minimum) return `${path} must be >= ${schema.minimum}`;
    if (typeof schema.maximum === 'number' && value > schema.maximum) return `${path} must be <= ${schema.maximum}`;
  }
  if (Array.isArray(value)) {
    if (typeof schema.minItems === 'number' && value.length < schema.minItems) {
      return `${path} must have at least ${schema.minItems} items`;
    }
    if (typeof schema.maxItems === 'number' && value.length > schema.maxItems) {
      return `${path} must have at most ${schema.maxItems} items`;
    }
    if (schema.items !== undefined) {
      for (const [index, item] of value.entries()) {
        const error = validate(item, schema.items, root, `${path}[${index}]`);
        if (error !== undefined) return error;
      }
    }
  }
  if (isRecord(value)) {
    for (const key of Array.isArray(schema.required) ? schema.required : []) {
      if (typeof key === 'string' && !(key in value)) return `${path}.${key} is required`;
    }
    const properties = isRecord(schema.properties) ? schema.properties : {};
    for (const [key, item] of Object.entries(value)) {
      const property = properties[key];
      if (property !== undefined) {
        const error = validate(item, property, root, `${path}.${key}`);
        if (error !== undefined) return error;
      } else if (schema.additionalProperties !== undefined) {
        const error = validate(item, schema.additionalProperties, root, `${path}.${key}`);
        if (error !== undefined) return error;
      }
    }
  }
  return undefined;
}

function checkReply(text: string, schema: Json | undefined): { value: Json } | { error: string } {
  const fenced = /^```(?:json)?\s*([\s\S]*?)\s*```$/u.exec(text.trim());
  let value: Json;
  try {
    value = JSON.parse(fenced?.[1] ?? text);
  } catch (error) {
    return { error: `the reply is not JSON (${error instanceof Error ? error.message : String(error)})` };
  }
  const error = schema === undefined ? undefined : validate(value, schema);
  return error === undefined ? { value } : { error };
}

function partsOf(content: Json | undefined): Json[] {
  return isRecord(content) && Array.isArray(content.parts) ? content.parts : [];
}

export function translate(body: unknown, urlModel: string): Turn {
  if (!isRecord(body)) throw new HttpError(400, 'the request body is not a JSON object');
  if (Array.isArray(body.tools) && body.tools.length > 0) {
    throw new HttpError(400, 'agy-pool does not support tool declarations');
  }
  const config = isRecord(body.generationConfig) ? body.generationConfig : {};
  const modalities = config.responseModalities;
  if (Array.isArray(modalities) && modalities.some((each) => String(each).toUpperCase() !== 'TEXT')) {
    throw new HttpError(400, 'agy-pool returns text only');
  }
  const thinking = isRecord(config.thinkingConfig) ? config.thinkingConfig.thinkingLevel : undefined;
  const model = agyModel(urlModel, thinking);
  if (model === undefined) throw new HttpError(400, `agy-pool does not serve ${urlModel} at ${String(thinking)}`);
  const blocks: Block[] = [];
  const system = partsOf(body.systemInstruction ?? body.system_instruction)
    .map((part) => (isRecord(part) && typeof part.text === 'string' ? part.text : ''))
    .join('\n')
    .trim();
  if (system !== '') blocks.push({ type: 'text', text: system });
  const contents = Array.isArray(body.contents) ? body.contents : [];
  if (contents.length === 0) throw new HttpError(400, 'the request has no contents');
  for (const content of contents) {
    const role = isRecord(content) && typeof content.role === 'string' ? content.role : 'user';
    if (role !== 'user' && role !== 'model') throw new HttpError(400, `agy-pool does not support role ${role}`);
    if (contents.length > 1) blocks.push({ type: 'text', text: role === 'model' ? 'Assistant:' : 'User:' });
    for (const part of partsOf(content)) {
      if (!isRecord(part)) throw new HttpError(400, 'a content part is not an object');
      const inline = part.inlineData ?? part.inline_data;
      if (typeof part.text === 'string') {
        if (part.thought !== true) blocks.push({ type: 'text', text: part.text });
      } else if (isRecord(inline)) {
        const mimeType = inline.mimeType ?? inline.mime_type;
        if (typeof mimeType !== 'string' || !mimeType.startsWith('image/') || typeof inline.data !== 'string') {
          throw new HttpError(400, 'agy-pool accepts only base64 image inline data');
        }
        blocks.push({ type: 'image', mimeType, data: inline.data });
      } else {
        throw new HttpError(400, `agy-pool does not support part ${Object.keys(part).join(', ')}`);
      }
    }
  }
  const rawSchema =
    config.responseJsonSchema ?? config.response_json_schema ?? config.responseSchema ?? config.response_schema;
  const schema = rawSchema === undefined ? undefined : normalizeSchema(rawSchema);
  const json = schema !== undefined || config.responseMimeType === 'application/json';
  if (json) {
    blocks.push({
      type: 'text',
      text:
        schema === undefined
          ? 'Reply with only one JSON value and no other text.'
          : `Reply with only one JSON value and no other text. It must validate against this JSON Schema:\n${JSON.stringify(schema)}`,
    });
  }
  return { model, blocks, json, schema };
}

const finishReasons: Record<string, string> = {
  end_turn: 'STOP',
  max_tokens: 'MAX_TOKENS',
  max_turn_requests: 'MAX_TOKENS',
  refusal: 'SAFETY',
};

function geminiResponse(model: string, text: string | undefined, result?: PromptResult): JsonObject {
  const candidate: JsonObject = {
    content: { role: 'model', parts: text === undefined ? [] : [{ text }] },
    index: 0,
  };
  const out: JsonObject = { candidates: [candidate], modelVersion: model };
  if (result !== undefined) {
    candidate.finishReason = finishReasons[result.stopReason] ?? 'STOP';
    const { inputTokens, outputTokens, thoughtTokens, totalTokens } = result.usage;
    out.usageMetadata = {
      promptTokenCount: inputTokens,
      candidatesTokenCount: Math.max(0, outputTokens - thoughtTokens),
      thoughtsTokenCount: thoughtTokens,
      totalTokenCount: totalTokens,
    };
  }
  return out;
}

const statusNames: Record<number, string> = {
  400: 'INVALID_ARGUMENT',
  401: 'UNAUTHENTICATED',
  404: 'NOT_FOUND',
  422: 'INVALID_ARGUMENT',
  429: 'RESOURCE_EXHAUSTED',
  503: 'UNAVAILABLE',
};

function send(response: ServerResponse, status: number, body: JsonObject, headers: Record<string, string> = {}) {
  response.writeHead(status, { 'content-type': 'application/json', ...headers });
  response.end(JSON.stringify(body));
}

function sendError(response: ServerResponse, error: HttpError) {
  const headers: Record<string, string> = {};
  if (error.retryAfter !== undefined) headers['retry-after'] = String(error.retryAfter);
  send(
    response,
    error.status,
    { error: { code: error.status, message: error.message, status: statusNames[error.status] ?? 'INTERNAL' } },
    headers,
  );
}

const sse = (body: JsonObject) => `data: ${JSON.stringify(body)}\n\n`;

async function readJson(request: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) chunks.push(chunk as Buffer);
  try {
    return JSON.parse(Buffer.concat(chunks).toString('utf8'));
  } catch {
    throw new HttpError(400, 'the request body is not JSON');
  }
}

async function forget(home: string, sessionId: string) {
  const appData = join(home, '.gemini', 'antigravity-cli');
  await Promise.all(
    [
      `conversations/${sessionId}.db`,
      `conversations/${sessionId}.db-wal`,
      `conversations/${sessionId}.db-shm`,
      `brain/${sessionId}`,
      `annotations/${sessionId}.pbtxt`,
      `presence/${sessionId}.lock`,
    ].map((path) => rm(join(appData, path), { recursive: true, force: true })),
  );
}

async function generate(
  worker: Worker,
  request: IncomingMessage,
  response: ServerResponse,
  urlModel: string,
  stream: boolean,
) {
  const turn = translate(await readJson(request), urlModel);
  await worker.ready;
  let sessionId: string | undefined;
  let cancelled = false;
  response.on('close', () => {
    if (response.writableFinished) return;
    cancelled = true;
    if (sessionId !== undefined) worker.notify('session/cancel', { sessionId });
  });
  try {
    const session = await worker.call('session/new', { cwd: worker.workspace, mcpServers: [] });
    const id = isRecord(session) ? session.sessionId : undefined;
    if (typeof id !== 'string' || !sessionIdPattern.test(id)) throw new Error('agy acp returned no session ID');
    sessionId = id;
    if (cancelled) return;
    await worker.call('session/set_model', { sessionId, modelId: turn.model });
    if (turn.json) await structured(worker, response, sessionId, turn, stream, () => cancelled);
    else await plain(worker, response, sessionId, turn, stream, () => cancelled);
  } catch (error) {
    if (cancelled) return;
    if (!response.headersSent) sendError(response, httpError(error));
    else response.end();
  } finally {
    if (sessionId !== undefined) {
      const closed = sessionId;
      worker
        .call('session/close', { sessionId: closed })
        .catch((error: unknown) => console.error(`session/close ${closed} failed`, error))
        .finally(() => forget(worker.home, closed).catch((error: unknown) => console.error(error)));
    }
  }
}

async function plain(
  worker: Worker,
  response: ServerResponse,
  sessionId: string,
  turn: Turn,
  stream: boolean,
  cancelled: () => boolean,
) {
  let text = '';
  const result = await worker.prompt(sessionId, turn.blocks, (chunk) => {
    text += chunk;
    if (!stream || cancelled()) return;
    if (!response.headersSent) response.writeHead(200, { 'content-type': 'text/event-stream' });
    response.write(sse(geminiResponse(turn.model, chunk)));
  });
  if (cancelled()) return;
  if (!stream) {
    send(response, 200, geminiResponse(turn.model, text, result));
    return;
  }
  if (!response.headersSent) response.writeHead(200, { 'content-type': 'text/event-stream' });
  response.end(sse(geminiResponse(turn.model, undefined, result)));
}

async function structured(
  worker: Worker,
  response: ServerResponse,
  sessionId: string,
  turn: Turn,
  stream: boolean,
  cancelled: () => boolean,
) {
  const ask = async (blocks: Block[]) => {
    let text = '';
    const result = await worker.prompt(sessionId, blocks, (chunk) => {
      text += chunk;
    });
    return { result, verdict: checkReply(text, turn.schema) };
  };
  const first = await ask(turn.blocks);
  let { result, verdict } = first;
  if ('error' in verdict && !cancelled()) {
    const repair = await ask([
      {
        type: 'text',
        text: `Your reply was invalid: ${verdict.error}. Reply again with only the corrected JSON value.`,
      },
    ]);
    verdict = repair.verdict;
    const sum = (key: keyof Usage) => first.result.usage[key] + repair.result.usage[key];
    result = {
      stopReason: repair.result.stopReason,
      usage: {
        inputTokens: sum('inputTokens'),
        outputTokens: sum('outputTokens'),
        thoughtTokens: sum('thoughtTokens'),
        totalTokens: sum('totalTokens'),
      },
    };
  }
  if (cancelled()) return;
  if ('error' in verdict) throw new HttpError(422, `the reply failed the response schema after one repair: ${verdict.error}`);
  const body = geminiResponse(turn.model, JSON.stringify(verdict.value), result);
  if (!stream) {
    send(response, 200, body);
    return;
  }
  response.writeHead(200, { 'content-type': 'text/event-stream' });
  response.end(sse(body));
}

export async function startPool(config: PoolConfig) {
  const workers = new Map<string, Worker>();
  for (const [email, profile] of config.accounts) {
    const home = join(config.profilesDir, profile);
    const agents = join(home, '.gemini', 'config', 'agents');
    await mkdir(agents, { recursive: true });
    await mkdir(join(home, 'workspace'), { recursive: true });
    await writeFile(join(agents, 'wandermuse.md'), agentDefinition);
    const worker = new Worker(config.bin, email, home);
    worker.start();
    workers.set(email.toLowerCase(), worker);
  }

  const route = async (request: IncomingMessage, response: ServerResponse) => {
    const url = new URL(request.url ?? '/', 'http://agy-pool');
    if (request.method === 'GET' && url.pathname === '/health') {
      const accounts = [...workers.values()].map((worker) => ({
        email: worker.email,
        ready: worker.isReady,
        restarts: worker.restarts,
      }));
      send(response, accounts.some((account) => account.ready) ? 200 : 503, { accounts });
      return;
    }
    if (request.method === 'GET' && url.pathname === '/v1/models') {
      send(response, 200, {
        object: 'list',
        data: modelIds.map((id) => ({ id, object: 'model', owned_by: 'google' })),
      });
      return;
    }
    const action = /^\/v1beta\/models\/([^/:]+):(generateContent|streamGenerateContent)$/u.exec(url.pathname);
    if (request.method !== 'POST' || action === null) {
      throw new HttpError(404, `${request.method} ${url.pathname} is not served`);
    }
    const account = request.headers['x-agy-account'];
    const worker = typeof account === 'string' ? workers.get(account.trim().toLowerCase()) : undefined;
    if (worker === undefined) throw new HttpError(400, 'X-Agy-Account must name a configured account');
    await generate(worker, request, response, decodeURIComponent(action[1] ?? ''), action[2] === 'streamGenerateContent');
  };

  const server = createServer((request, response) => {
    route(request, response).catch((error: unknown) => {
      if (!response.headersSent) sendError(response, httpError(error));
      else response.end();
    });
  });
  await new Promise<void>((resolve) => server.listen(config.port, config.host, resolve));
  return {
    port: (server.address() as AddressInfo).port,
    workers,
    async close() {
      for (const worker of workers.values()) worker.stop();
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

function required(name: string) {
  const value = process.env[name]?.trim();
  if (value === undefined || value === '') throw new Error(`${name} is not set`);
  return value;
}

export function configFromEnvironment(): PoolConfig {
  const accounts = new Map<string, string>();
  for (const entry of required('AGY_POOL_ACCOUNTS').split(',')) {
    const [profile, email] = entry.split('=').map((each) => each.trim());
    if (!profile || !email) throw new Error(`AGY_POOL_ACCOUNTS entry "${entry}" is not profile=email`);
    accounts.set(email, profile);
  }
  return {
    host: process.env.AGY_POOL_HOST?.trim() || '127.0.0.1',
    port: Number(process.env.AGY_POOL_PORT?.trim() || '8321'),
    bin: required('AGY_BIN'),
    profilesDir: required('AGY_POOL_PROFILES_DIR'),
    accounts,
  };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const config = configFromEnvironment();
  const pool = await startPool(config);
  console.log(`agy-pool on ${config.host}:${pool.port} for ${[...config.accounts.keys()].join(', ')}`);
  const shutdown = () => {
    void pool.close().then(() => process.exit(0));
  };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}
