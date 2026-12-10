import { spawn, type ChildProcess, type ChildProcessWithoutNullStreams } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdir, readFile, readdir, realpath, rm, stat, writeFile } from 'node:fs/promises';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { extname, join, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

export type PoolConfig = {
  port: number;
  bin: string;
  profilesDir: string;
  accounts: Map<string, string>;
};

type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
type JsonObject = { [key: string]: Json };
type Block = { type: 'text'; text: string } | { type: 'image'; mimeType: string; data: string };
type Turn = { model: string; blocks: Block[]; json: boolean; schema?: Json; stops: string[] };
type Usage = { inputTokens: number; outputTokens: number; thoughtTokens: number; totalTokens: number };
type PromptResult = { stopReason: string; usage: Usage };
type ImageTurn = { prompt: string; aspectRatio: string; images: { mimeType: string; data: string }[] };
type UsageBucket = {
  bucketId?: string;
  displayName?: string;
  window?: string;
  remainingFraction?: number;
  resetTime?: string;
  description?: string;
  disabled?: true;
};
type UsageGroup = { displayName?: string; description?: string; buckets: UsageBucket[] };
type AccountUsage = { groups: UsageGroup[] };
type RawUsageBucket = {
  bucketId?: string;
  displayName?: string;
  window?: string;
  remainingFraction: Json | undefined;
  resetTime?: string;
  description?: string;
  disabled: boolean;
};
type RawUsageGroup = { displayName?: string; description?: string; buckets: RawUsageBucket[] };
type RawAccountUsage = { groups: RawUsageGroup[] };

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

const imageAgentDefinition = `---
name: wandermuse-image
description: Generates one image.
mainAgent: true
subagent: false
tools: [generate_image, finish]
---

# Wandermuse image

Call generate_image once with exactly the prompt, image_name, aspect_ratio and image_paths in the request.
Then call finish. Do not rewrite the prompt and do not retry.
`;

const imageModelIds = ['gemini-3.1-flash-image', 'gemini-nano-banana-2.1', 'gemini-3-pro-image-preview', 'gemini-nano-banana-3'];

const imageOrchestratorModel = 'gemini-4-hydrogen-low';

const aspectRatios = ['1:1', '2:3', '3:2', '3:4', '4:3', '9:16', '16:9'];

const families: Record<string, { levels: string[]; fallback: string }> = {
  'gemini-4-hydrogen': { levels: ['low', 'medium', 'high', 'xhigh'], fallback: 'low' },
  'gemini-4-neon': { levels: ['low', 'medium', 'high', 'xhigh'], fallback: 'medium' },
  'gemini-4-carbon': { levels: ['low', 'medium', 'high'], fallback: 'high' },
};

const modelIds = Object.entries(families).flatMap(([base, { levels }]) => [
  base,
  ...levels.map((level) => `${base}-${level}`),
]);

const sessionIdPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;

const isRecord = (value: unknown): value is JsonObject =>
  typeof value === 'object' && value !== null && !Array.isArray(value);

const snakeCase = (name: string) => name.replace(/[A-Z]/gu, (letter) => `_${letter.toLowerCase()}`);

const field = (record: JsonObject, name: string): Json | undefined => record[name] ?? record[snakeCase(name)];

export type RetryHint = { retryDelay: string; retryAfter: number };

class HttpError extends Error {
  status: number;
  retry?: RetryHint;
  details: JsonObject[];
  constructor(status: number, message: string, retry?: RetryHint, details: JsonObject[] = []) {
    super(message);
    this.status = status;
    this.retry = retry;
    this.details = details;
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

const durationUnits: Record<string, number> = { h: 3600, m: 60, s: 1, ms: 0.001, us: 1e-6, 'µs': 1e-6, ns: 1e-9 };

const durationPart = '(\\d+(?:\\.\\d+)?)(h|ms|us|µs|ns|m|s)';

const secondsHint = (seconds: number): RetryHint => ({
  retryDelay: `${seconds}s`,
  retryAfter: Math.ceil(seconds),
});

function structuredRetry(text: string, key: string): RetryHint | undefined {
  const match = new RegExp(`${key}\\W+((?:${durationPart})+)(?![a-z])`, 'iu').exec(text);
  if (!match) return undefined;
  const retryDelay = (match[1] ?? '').toLowerCase();
  let seconds = 0;
  for (const [, amount, unit] of retryDelay.matchAll(new RegExp(durationPart, 'gu'))) {
    seconds += Number(amount) * (durationUnits[unit ?? ''] ?? 0);
  }
  return { retryDelay, retryAfter: Math.ceil(seconds) };
}

export function retryHint(text: string): RetryHint | undefined {
  const structured = structuredRetry(text, 'retryDelay') ?? structuredRetry(text, 'quotaResetDelay');
  if (structured) return structured;
  const at = /(?:reset|retry)\w*\s+(?:at|on)\s+(\d{4}-\d{2}-\d{2}T[0-9:.]+(?:Z|[+-]\d{2}:\d{2})?)/iu.exec(
    text,
  );
  if (at) {
    const wait = Date.parse(at[1] ?? '') - Date.now();
    if (Number.isFinite(wait)) return secondsHint(Math.max(0, wait / 1000));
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
  return seconds > 0 ? secondsHint(seconds) : undefined;
}

export const restartDelay = (startupFailures: number) => Math.min(1000 * 2 ** startupFailures, 30_000);

const usageTtl = 30_000;

const childEnvironment = (home: string) => ({
  HOME: home,
  PATH: process.env.PATH,
  AGY_CLI_FORCE_FILE_TOKEN_STORAGE: '1',
  AGY_ACP_FORCE_FILE_STORAGE: '1',
});

function httpError(error: unknown): HttpError {
  if (error instanceof HttpError) return error;
  if (error instanceof AcpError) {
    if (/RESOURCE_EXHAUSTED|\b429\b|quota/iu.test(error.detail)) {
      return new HttpError(429, error.message, retryHint(error.detail));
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
  readonly agent: string;
  readonly allowPermission: (params: JsonObject) => boolean;
  ready: Promise<void> = Promise.resolve();
  isReady = false;
  restarts = 0;
  private child?: ChildProcessWithoutNullStreams;
  private nextId = 0;
  private pending = new Map<number, { resolve: (value: Json) => void; reject: (error: Error) => void }>();
  private listeners = new Map<string, (update: JsonObject) => void>();
  private stopped = false;
  private startupFailures = 0;

  constructor(
    bin: string,
    email: string,
    home: string,
    agent: string,
    allowPermission: (params: JsonObject) => boolean = () => false,
  ) {
    this.bin = bin;
    this.email = email;
    this.home = home;
    this.agent = agent;
    this.allowPermission = allowPermission;
    this.workspace = join(home, 'workspace');
  }

  start() {
    const child = spawn(
      this.bin,
      [
        'acp',
        '--sandbox',
        '--agent',
        this.agent,
        '--include-default-customizations=false',
        '--disable-telemetry',
      ],
      {
        cwd: this.workspace,
        env: childEnvironment(this.home),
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
      this.startupFailures = 0;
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

  async prompt(
    sessionId: string,
    prompt: Block[],
    onText: (text: string) => void,
    onUpdate: (update: JsonObject) => void = () => undefined,
  ) {
    this.listeners.set(sessionId, (update) => {
      onUpdate(update);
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
      const params = isRecord(message.params) ? message.params : {};
      const options = Array.isArray(params.options) ? params.options : [];
      const kind = this.allowPermission(params) ? 'allow' : 'reject';
      const choice =
        options.find((option) => isRecord(option) && option.kind === `${kind}_once`) ??
        options.find(
          (option) => isRecord(option) && typeof option.kind === 'string' && option.kind.startsWith(kind),
        );
      reply.result = {
        outcome:
          isRecord(choice) && typeof choice.optionId === 'string'
            ? { outcome: 'selected', optionId: choice.optionId }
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
    const delay = restartDelay(this.startupFailures);
    if (!this.isReady) this.startupFailures += 1;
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
    }, delay).unref();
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
    const prefixItems = Array.isArray(schema.prefixItems) ? schema.prefixItems : [];
    for (const [index, item] of value.entries()) {
      const itemSchema = index < prefixItems.length ? prefixItems[index] : schema.items;
      if (itemSchema === undefined) continue;
      const error = validate(item, itemSchema, root, `${path}[${index}]`);
      if (error !== undefined) return error;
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
  const generationConfig = field(body, 'generationConfig');
  const config = isRecord(generationConfig) ? generationConfig : {};
  const modalities = field(config, 'responseModalities');
  if (Array.isArray(modalities) && modalities.some((each) => String(each).toUpperCase() !== 'TEXT')) {
    throw new HttpError(400, 'agy-pool returns text only');
  }
  const candidateCount = field(config, 'candidateCount');
  if (typeof candidateCount === 'number' && candidateCount > 1) {
    throw new HttpError(400, 'agy-pool returns one candidate');
  }
  const stopSequences = field(config, 'stopSequences');
  const stops = Array.isArray(stopSequences)
    ? stopSequences.filter((each): each is string => typeof each === 'string' && each !== '')
    : [];
  const thinkingConfig = field(config, 'thinkingConfig');
  const thinking = isRecord(thinkingConfig) ? field(thinkingConfig, 'thinkingLevel') : undefined;
  const model = agyModel(urlModel, thinking);
  if (model === undefined) throw new HttpError(400, `agy-pool does not serve ${urlModel} at ${String(thinking)}`);
  const blocks: Block[] = [];
  const system = partsOf(field(body, 'systemInstruction'))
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
      const inline = field(part, 'inlineData');
      if (typeof part.text === 'string') {
        if (part.thought !== true) blocks.push({ type: 'text', text: part.text });
      } else if (isRecord(inline)) {
        const mimeType = field(inline, 'mimeType');
        if (typeof mimeType !== 'string' || !mimeType.startsWith('image/') || typeof inline.data !== 'string') {
          throw new HttpError(400, 'agy-pool accepts only base64 image inline data');
        }
        blocks.push({ type: 'image', mimeType, data: inline.data });
      } else {
        throw new HttpError(400, `agy-pool does not support part ${Object.keys(part).join(', ')}`);
      }
    }
  }
  const rawSchema = field(config, 'responseJsonSchema') ?? field(config, 'responseSchema');
  const schema = rawSchema === undefined ? undefined : normalizeSchema(rawSchema);
  const json = schema !== undefined || field(config, 'responseMimeType') === 'application/json';
  if (json) {
    blocks.push({
      type: 'text',
      text:
        schema === undefined
          ? 'Reply with only one JSON value and no other text.'
          : `Reply with only one JSON value and no other text. It must validate against this JSON Schema:\n${JSON.stringify(schema)}`,
    });
  }
  return { model, blocks, json, schema, stops };
}

export function snapAspectRatio(value: Json | undefined): string {
  if (value === undefined) return '1:1';
  const match = typeof value === 'string' ? /^(\d+):(\d+)$/u.exec(value) : null;
  const ratio = Number(match?.[1]) / Number(match?.[2]);
  if (typeof value !== 'string' || !(ratio > 0 && Number.isFinite(ratio))) {
    throw new HttpError(400, `aspectRatio ${JSON.stringify(value)} is not two positive integers W:H`);
  }
  if (aspectRatios.includes(value)) return value;
  const distance = (each: string) => {
    const [width, height] = each.split(':').map(Number);
    return Math.abs(Math.log((width ?? 1) / (height ?? 1) / ratio));
  };
  return aspectRatios.reduce((best, each) => (distance(each) < distance(best) ? each : best));
}

export function translateImage(body: unknown): ImageTurn {
  if (!isRecord(body)) throw new HttpError(400, 'the request body is not a JSON object');
  if (Array.isArray(body.tools) && body.tools.length > 0) {
    throw new HttpError(400, 'agy-pool does not support tool declarations');
  }
  const generationConfig = field(body, 'generationConfig');
  const config = isRecord(generationConfig) ? generationConfig : {};
  const modalities = field(config, 'responseModalities');
  if (modalities !== undefined) {
    const names = Array.isArray(modalities) ? modalities.map((each) => String(each).toUpperCase()) : [];
    if (!names.includes('IMAGE') || names.some((name) => name !== 'IMAGE' && name !== 'TEXT')) {
      throw new HttpError(400, 'image models need responseModalities with IMAGE and optionally TEXT');
    }
  }
  const candidateCount = field(config, 'candidateCount');
  if (typeof candidateCount === 'number' && candidateCount > 1) {
    throw new HttpError(400, 'agy-pool returns one candidate');
  }
  if (
    (field(config, 'responseJsonSchema') ?? field(config, 'responseSchema')) !== undefined ||
    field(config, 'responseMimeType') === 'application/json'
  ) {
    throw new HttpError(400, 'image models do not return JSON');
  }
  const imageConfig = field(config, 'imageConfig');
  const aspectRatio = snapAspectRatio(isRecord(imageConfig) ? field(imageConfig, 'aspectRatio') : undefined);
  const texts = partsOf(field(body, 'systemInstruction')).map((part) =>
    isRecord(part) && typeof part.text === 'string' ? part.text : '',
  );
  const images: ImageTurn['images'] = [];
  const contents = Array.isArray(body.contents) ? body.contents : [];
  for (const content of contents) {
    const role = isRecord(content) && typeof content.role === 'string' ? content.role : 'user';
    if (role !== 'user' && role !== 'model') throw new HttpError(400, `agy-pool does not support role ${role}`);
    for (const part of partsOf(content)) {
      if (!isRecord(part)) throw new HttpError(400, 'a content part is not an object');
      const inline = field(part, 'inlineData');
      if (typeof part.text === 'string') {
        if (part.thought !== true) texts.push(part.text);
      } else if (isRecord(inline)) {
        const mimeType = field(inline, 'mimeType');
        if (
          typeof mimeType !== 'string' ||
          !mimeType.startsWith('image/') ||
          typeof inline.data !== 'string' ||
          !/^[A-Za-z0-9+/]+={0,2}$/u.test(inline.data)
        ) {
          throw new HttpError(400, 'agy-pool accepts only base64 image inline data');
        }
        images.push({ mimeType, data: inline.data });
      } else {
        throw new HttpError(400, `agy-pool does not support part ${Object.keys(part).join(', ')}`);
      }
    }
  }
  const prompt = texts.join('\n').trim();
  if (prompt === '') throw new HttpError(400, 'the request has no prompt text');
  if (images.length > 3) throw new HttpError(400, 'generate_image takes at most 3 reference images');
  return { prompt, aspectRatio, images };
}

export class StopFilter {
  stopped = false;
  private held = '';
  private readonly stops: string[];
  private readonly holdback: number;

  constructor(stops: string[]) {
    this.stops = stops;
    this.holdback = Math.max(0, ...stops.map((stop) => stop.length - 1));
  }

  push(chunk: string): string {
    if (this.stopped) return '';
    const text = this.held + chunk;
    const indexes = this.stops.map((stop) => text.indexOf(stop)).filter((index) => index >= 0);
    if (indexes.length > 0) {
      this.stopped = true;
      this.held = '';
      return text.slice(0, Math.min(...indexes));
    }
    const cut = Math.max(0, text.length - this.holdback);
    this.held = text.slice(cut);
    return text.slice(0, cut);
  }

  flush(): string {
    const rest = this.held;
    this.held = '';
    return rest;
  }
}

function applyStops(text: string, stops: string[]) {
  const filter = new StopFilter(stops);
  return filter.push(text) + filter.flush();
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

function imageResponse(model: string, parts: Json[], finishReason: string, result: PromptResult): JsonObject {
  return {
    ...geminiResponse(model, undefined, result),
    candidates: [{ content: { role: 'model', parts }, index: 0, finishReason }],
  };
}

const statusNames: Record<number, string> = {
  400: 'INVALID_ARGUMENT',
  401: 'UNAUTHENTICATED',
  404: 'NOT_FOUND',
  422: 'INVALID_ARGUMENT',
  429: 'RESOURCE_EXHAUSTED',
  503: 'UNAVAILABLE',
};

function send(response: ServerResponse, status: number, body: object, headers: Record<string, string> = {}) {
  response.writeHead(status, { 'content-type': 'application/json', ...headers });
  response.end(JSON.stringify(body));
}

function sendError(response: ServerResponse, error: HttpError) {
  const headers: Record<string, string> = {};
  const body: JsonObject = {
    code: error.status,
    message: error.message,
    status: statusNames[error.status] ?? 'INTERNAL',
  };
  const details: JsonObject[] = [];
  if (error.retry !== undefined) {
    headers['retry-after'] = String(error.retry.retryAfter);
    details.push({ '@type': 'type.googleapis.com/google.rpc.RetryInfo', retryDelay: error.retry.retryDelay });
  }
  details.push(...error.details);
  if (details.length > 0) body.details = details;
  send(response, error.status, { error: body }, headers);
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
  usage: () => Promise<RawAccountUsage>,
  now: () => number,
) {
  const body = await readJson(request);
  const turn = imageModelIds.includes(urlModel) ? translateImage(body) : translate(body, urlModel);
  let sessionId: string | undefined;
  let cancelled = response.destroyed;
  response.on('close', () => {
    if (response.writableFinished) return;
    cancelled = true;
    if (sessionId !== undefined) worker.notify('session/cancel', { sessionId });
  });
  await worker.ready;
  if (cancelled) return;
  try {
    const session = await worker.call('session/new', { cwd: worker.workspace, mcpServers: [] });
    const id = isRecord(session) ? session.sessionId : undefined;
    if (typeof id !== 'string' || !sessionIdPattern.test(id)) throw new Error('agy acp returned no session ID');
    sessionId = id;
    if (cancelled) return;
    const modelId = 'aspectRatio' in turn ? imageOrchestratorModel : turn.model;
    await worker.call('session/set_model', { sessionId, modelId });
    if (cancelled) return;
    if ('aspectRatio' in turn) {
      await generateImage(worker, response, sessionId, turn, urlModel, stream, () => cancelled, usage, now);
    } else if (turn.json) await structured(worker, response, sessionId, turn, stream, () => cancelled, usage, now);
    else await plain(worker, response, sessionId, turn, stream, () => cancelled, usage, now);
  } catch (error) {
    if (cancelled) return;
    if (!response.headersSent) sendError(response, httpError(error));
    else response.destroy(error instanceof Error ? error : new Error(String(error)));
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

const unmetered = ({ inputTokens, outputTokens, thoughtTokens, totalTokens }: Usage) =>
  inputTokens === 0 && outputTokens === 0 && thoughtTokens === 0 && totalTokens === 0;

async function promptText(
  worker: Worker,
  sessionId: string,
  blocks: Block[],
  onChunk: (chunk: string) => void,
  usage: () => Promise<RawAccountUsage>,
  now: () => number,
) {
  let held = '';
  let released = false;
  let quota: { message: string; text: string } | undefined;
  const failures = new Map<string, JsonObject>();
  const result = await worker.prompt(
    sessionId,
    blocks,
    (chunk) => {
      if (quota !== undefined) return;
      if (released) {
        onChunk(chunk);
        return;
      }
      held += chunk;
      const start = held.trimStart();
      if (start === '' || start.startsWith('⚠')) return;
      released = true;
      onChunk(held);
      held = '';
    },
    (update) => {
      const { sessionUpdate, ...rest } = update;
      if (sessionUpdate !== 'error') return;
      const said = stringLeaves(rest).join('\n');
      const text = `${said}\n${JSON.stringify(rest)}`;
      if (quota !== undefined || !quotaPattern.test(text)) return;
      quota = { message: said.trim() || 'agy hit a quota limit', text };
      for (const failure of quotaFailures(rest)) failures.set(JSON.stringify(failure), failure);
    },
  );
  if (
    quota === undefined &&
    !released &&
    unmetered(result.usage) &&
    held.trimStart().startsWith('⚠') &&
    quotaPattern.test(held)
  ) {
    quota = { message: held.trim(), text: held };
    for (const failure of quotaFailures(held)) failures.set(JSON.stringify(failure), failure);
  }
  if (quota !== undefined) {
    const retry = retryHint(quota.text);
    const exhausted = retry === undefined ? await exhaustedGemini(usage, now()) : undefined;
    throw new HttpError(429, quota.message, retry ?? exhausted?.retry, [...failures.values()]);
  }
  return { result, rest: released ? '' : held };
}

async function plain(
  worker: Worker,
  response: ServerResponse,
  sessionId: string,
  turn: Turn,
  stream: boolean,
  cancelled: () => boolean,
  usage: () => Promise<RawAccountUsage>,
  now: () => number,
) {
  let text = '';
  const filter = new StopFilter(turn.stops);
  const emit = (piece: string) => {
    if (piece === '') return;
    text += piece;
    if (!stream || cancelled()) return;
    if (!response.headersSent) response.writeHead(200, { 'content-type': 'text/event-stream' });
    response.write(sse(geminiResponse(turn.model, piece)));
  };
  const { result, rest } = await promptText(
    worker,
    sessionId,
    turn.blocks,
    (chunk) => {
      const wasStopped = filter.stopped;
      emit(filter.push(chunk));
      if (!wasStopped && filter.stopped) worker.notify('session/cancel', { sessionId });
    },
    usage,
    now,
  );
  emit(filter.push(rest));
  emit(filter.flush());
  if (filter.stopped) result.stopReason = 'end_turn';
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
  usage: () => Promise<RawAccountUsage>,
  now: () => number,
) {
  const ask = async (blocks: Block[]) => {
    let text = '';
    const { result, rest } = await promptText(
      worker,
      sessionId,
      blocks,
      (chunk) => {
        text += chunk;
      },
      usage,
      now,
    );
    return { result, verdict: checkReply(applyStops(text + rest, turn.stops), turn.schema) };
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

const stringLeaves = (value: Json | undefined): string[] => {
  if (typeof value === 'string') return [value];
  if (Array.isArray(value)) return value.flatMap(stringLeaves);
  return isRecord(value) ? Object.values(value).flatMap(stringLeaves) : [];
};

const quotaFailureType = 'type.googleapis.com/google.rpc.QuotaFailure';

function embeddedJson(text: string): Json | undefined {
  const start = text.search(/[[{]/u);
  const end = Math.max(text.lastIndexOf('}'), text.lastIndexOf(']'));
  if (start < 0 || end < start) return undefined;
  try {
    return JSON.parse(text.slice(start, end + 1)) as Json;
  } catch {
    return undefined;
  }
}

function quotaFailures(value: Json | undefined): JsonObject[] {
  if (typeof value === 'string') {
    const parsed = embeddedJson(value);
    return parsed === undefined ? [] : quotaFailures(parsed);
  }
  if (Array.isArray(value)) return value.flatMap(quotaFailures);
  if (!isRecord(value)) return [];
  if (value['@type'] === quotaFailureType) return [value];
  return Object.values(value).flatMap(quotaFailures);
}

const quotaPattern = /RESOURCE_EXHAUSTED|\b429\b|quota/iu;

const metadataUpdates = new Set<Json | undefined>([
  'available_commands_update',
  'config_option_update',
  'current_mode_update',
  'session_info_update',
  'usage_update',
  'user_message_chunk',
  'agent_thought_chunk',
]);

async function exhaustedGemini(usage: () => Promise<RawAccountUsage>, now: number) {
  let read: RawAccountUsage;
  try {
    read = await usage();
  } catch {
    return undefined;
  }
  const exhausted = read.groups.flatMap((group) =>
    group.buckets.filter(
      (bucket) =>
        !bucket.disabled &&
        typeof bucket.remainingFraction === 'number' &&
        bucket.remainingFraction <= 0 &&
        (/^gemini/iu.test(bucket.bucketId ?? '') ||
          /gemini/iu.test(`${group.displayName ?? ''} ${group.description ?? ''}`)),
    ),
  );
  if (exhausted.length === 0) return undefined;
  const resetMs = Math.max(...exhausted.map((bucket) => Date.parse(bucket.resetTime ?? '')).filter((ms) => ms > now));
  const names = exhausted.map((bucket) => bucket.description ?? bucket.displayName ?? bucket.bucketId ?? 'unnamed');
  return {
    message: `agy account quota exhausted: ${names.join(', ')}`,
    retry: resetMs > now ? secondsHint((resetMs - now) / 1000) : undefined,
  };
}

const imageRefusal =
  /IMAGE_SAFETY|content safety|safety (?:polic(?:y|ies)|filters?)|content polic(?:y|ies)|prohibited content|violates?\b.*\b(?:safety|content)\b.*\bpolic(?:y|ies)|refused? to generate|blocked by\b.*\b(?:safety|content)\b/iu;

const imageFile = /\.(jpe?g|png|webp)$/iu;

async function generatedImage(home: string, sessionId: string, saved: string[], imageName: string) {
  const brain = join(home, '.gemini', 'antigravity-cli', 'brain');
  const brainRoot = await realpath(brain).catch(() => undefined);
  const root = await realpath(join(brain, sessionId)).catch(() => undefined);
  if (brainRoot === undefined || root === undefined || root !== join(brainRoot, sessionId)) return undefined;
  const inside = async (path: string) => {
    const real = await realpath(path).catch(() => undefined);
    if (real === undefined || !real.startsWith(root + sep) || !imageFile.test(real)) return undefined;
    const info = await stat(real);
    return info.isFile() ? { real, mtime: info.mtimeMs } : undefined;
  };
  for (const path of saved) {
    const found = await inside(path);
    if (found !== undefined) return found.real;
  }
  const found = [];
  for (const name of await readdir(root)) {
    const image = await inside(join(root, name));
    if (image !== undefined) found.push({ ...image, named: name.startsWith(imageName) });
  }
  found.sort((left, right) => Number(right.named) - Number(left.named) || right.mtime - left.mtime);
  return found[0]?.real;
}

function imageMimeType(data: Buffer, path: string) {
  if (data.subarray(0, 4).equals(Buffer.from([0x89, 0x50, 0x4e, 0x47]))) return 'image/png';
  if (data.subarray(0, 3).equals(Buffer.from([0xff, 0xd8, 0xff]))) return 'image/jpeg';
  if (data.toString('latin1', 0, 4) === 'RIFF' && data.toString('latin1', 8, 12) === 'WEBP') return 'image/webp';
  const extension = extname(path).slice(1).toLowerCase();
  return `image/${extension === 'jpg' ? 'jpeg' : extension}`;
}

async function generateImage(
  worker: Worker,
  response: ServerResponse,
  sessionId: string,
  turn: ImageTurn,
  urlModel: string,
  stream: boolean,
  cancelled: () => boolean,
  usage: () => Promise<RawAccountUsage>,
  now: () => number,
) {
  const requestId = randomUUID();
  const imageName = `out_${requestId.slice(0, 8)}`;
  const inputDir = join(worker.workspace, '.agy-pool-inputs', requestId);
  let body: JsonObject;
  try {
    const imagePaths = turn.images.map((image, index) => {
      const extension = image.mimeType.slice('image/'.length).toLowerCase().replace(/[^a-z0-9]/gu, '');
      return join(inputDir, `input_${index + 1}.${extension === 'jpeg' ? 'jpg' : extension}`);
    });
    if (imagePaths.length > 0) await mkdir(inputDir, { recursive: true });
    await Promise.all(
      turn.images.map((image, index) => writeFile(imagePaths[index] ?? '', Buffer.from(image.data, 'base64'))),
    );
    if (cancelled()) return;
    const args = {
      prompt: turn.prompt,
      image_name: imageName,
      aspect_ratio: turn.aspectRatio,
      ...(imagePaths.length > 0 ? { image_paths: imagePaths } : {}),
    };
    let agentText = '';
    const notes: string[] = [];
    const said: string[] = [];
    const saidRaw: string[] = [];
    const saved: string[] = [];
    let quota: { message: string; text: string } | undefined;
    const failures = new Map<string, JsonObject>();
    const result = await worker.prompt(
      sessionId,
      [{ type: 'text', text: `Call generate_image once with these arguments, then call finish:\n${JSON.stringify(args)}` }],
      (text) => {
        agentText += text;
      },
      (update) => {
        const { sessionUpdate, ...rest } = update;
        if (sessionUpdate !== 'tool_call' && sessionUpdate !== 'tool_call_update') {
          if (metadataUpdates.has(sessionUpdate)) return;
          if (sessionUpdate !== 'agent_message_chunk') {
            const text = stringLeaves(rest).join('\n');
            notes.push(text);
            said.push(text);
            saidRaw.push(JSON.stringify(rest));
          }
          for (const failure of quotaFailures(rest)) failures.set(JSON.stringify(failure), failure);
          return;
        }
        const output = [...stringLeaves(update.content), ...stringLeaves(update.rawOutput)].join('\n');
        notes.push(output);
        const text = [output, JSON.stringify(update.rawOutput ?? null), JSON.stringify(update.content ?? null)].join('\n');
        if (update.status === 'failed' && quotaPattern.test(text)) {
          quota = { message: output.trim() === '' ? 'generate_image hit a quota limit' : output, text };
          for (const failure of [...quotaFailures(update.rawOutput), ...quotaFailures(update.content)]) {
            failures.set(JSON.stringify(failure), failure);
          }
        }
        for (const [, path] of output.matchAll(/saved at (\S+\.(?:jpe?g|png|webp))/giu)) saved.push(path ?? '');
        for (const location of Array.isArray(update.locations) ? update.locations : []) {
          if (isRecord(location) && typeof location.path === 'string') saved.push(location.path);
        }
      },
    );
    const path = await generatedImage(worker.home, sessionId, saved, imageName);
    if (path !== undefined) {
      const data = await readFile(path);
      const part = { inlineData: { mimeType: imageMimeType(data, path), data: data.toString('base64') } };
      body = imageResponse(urlModel, [part], 'STOP', result);
    } else {
      if (agentText !== '') {
        notes.push(agentText);
        said.push(agentText);
        for (const failure of quotaFailures(agentText)) failures.set(JSON.stringify(failure), failure);
      }
      const refused = result.stopReason === 'refusal' || imageRefusal.test(notes.join('\n'));
      const saidText = [...said, ...saidRaw].join('\n');
      if (quota === undefined && !refused && quotaPattern.test(saidText)) {
        quota = { message: said.join('\n').trim() || 'agy hit a quota limit', text: saidText };
      }
      if (quota === undefined && refused) {
        body = imageResponse(urlModel, [], 'IMAGE_SAFETY', result);
      } else {
        const retry = quota === undefined ? undefined : retryHint(quota.text);
        const exhausted = retry === undefined ? await exhaustedGemini(usage, now()) : undefined;
        const message = quota?.message ?? exhausted?.message;
        if (message !== undefined) {
          throw new HttpError(429, message, retry ?? exhausted?.retry, [...failures.values()]);
        }
        const trimmed = notes.map((each) => each.trim()).filter(Boolean).join('\n');
        console.error(
          `generate_image for ${worker.email} produced no image: stopReason=${result.stopReason} notes=${JSON.stringify(trimmed)}`,
        );
        throw new HttpError(
          502,
          `generate_image produced no image: stopReason=${result.stopReason}${trimmed === '' ? '' : `\n${trimmed}`}`,
        );
      }
    }
  } finally {
    await rm(inputDir, { recursive: true, force: true });
  }
  if (cancelled()) return;
  if (!stream) {
    send(response, 200, body);
    return;
  }
  response.writeHead(200, { 'content-type': 'text/event-stream' });
  response.end(sse(body));
}

const nonEmpty = (value: Json | undefined) => (typeof value === 'string' && value !== '' ? value : undefined);

function errorText(value: Json | undefined) {
  if (typeof value === 'string') return value;
  return isRecord(value) ? nonEmpty(value.message) : undefined;
}

function remainingFractionOf(bucket: RawUsageBucket) {
  const { remainingFraction } = bucket;
  if (typeof remainingFraction !== 'number' || !Number.isFinite(remainingFraction)) {
    throw new HttpError(502, `agy usage bucket ${bucket.bucketId ?? ''} has no numeric remaining_fraction`);
  }
  return remainingFraction;
}

function rawUsageBucket(bucket: Json): RawUsageBucket {
  if (!isRecord(bucket)) throw new HttpError(502, 'agy usage printed a bucket that is not an object');
  const raw = {
    bucketId: nonEmpty(bucket.id ?? field(bucket, 'bucketId')),
    displayName: nonEmpty(bucket.name ?? field(bucket, 'displayName')),
    window: nonEmpty(bucket.window),
    remainingFraction: field(bucket, 'remainingFraction'),
    resetTime: nonEmpty(field(bucket, 'resetTime')),
    description: nonEmpty(bucket.description),
    disabled: bucket.disabled === true,
  };
  if (!raw.disabled) remainingFractionOf(raw);
  return raw;
}

function parseUsage(stdout: string): RawAccountUsage {
  let parsed: Json;
  try {
    parsed = JSON.parse(stdout);
  } catch {
    throw new HttpError(502, `agy usage --json printed no JSON: ${stdout.trim()}`);
  }
  const root = isRecord(parsed) ? parsed : {};
  const command = isRecord(root.command) ? root.command : {};
  if (root.status === 'ERROR' || command.status === 'ERROR') {
    const message = errorText(command.error) ?? errorText(root.error) ?? 'no error message';
    throw new HttpError(502, `agy usage failed: ${message}`);
  }
  const data = isRecord(command.data) ? command.data : {};
  if (!Array.isArray(data.groups)) throw new HttpError(502, 'agy usage --json printed no command.data.groups');
  return {
    groups: data.groups.map((group) => {
      if (!isRecord(group)) throw new HttpError(502, 'agy usage printed a group that is not an object');
      return {
        displayName: nonEmpty(group.name ?? field(group, 'displayName')),
        description: nonEmpty(group.description),
        buckets: (Array.isArray(group.buckets) ? group.buckets : []).map(rawUsageBucket),
      };
    }),
  };
}

function projectBucket(bucket: RawUsageBucket): UsageBucket {
  const { resetTime } = bucket;
  const remainingFraction = bucket.disabled
    ? typeof bucket.remainingFraction === 'number' && Number.isFinite(bucket.remainingFraction)
      ? bucket.remainingFraction
      : undefined
    : remainingFractionOf(bucket);
  return {
    bucketId: bucket.bucketId,
    displayName: bucket.displayName,
    window: bucket.window,
    remainingFraction,
    resetTime: resetTime !== undefined && Date.parse(resetTime) > 0 ? resetTime : undefined,
    description: bucket.description,
    disabled: bucket.disabled ? true : undefined,
  };
}

function projectUsage(raw: RawAccountUsage, includeDisabled: boolean): AccountUsage {
  const groups: UsageGroup[] = [];
  for (const group of raw.groups) {
    const buckets = group.buckets.filter((bucket) => includeDisabled || !bucket.disabled).map(projectBucket);
    if (buckets.length === 0) continue;
    groups.push({ displayName: group.displayName, description: group.description, buckets });
  }
  return { groups };
}

function readUsage(worker: Worker, activeChildren: Set<ChildProcess>): Promise<RawAccountUsage> {
  return new Promise((resolve, reject) => {
    const child = spawn(worker.bin, ['usage', '--json'], {
      cwd: worker.workspace,
      env: childEnvironment(worker.home),
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    activeChildren.add(child);
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8');
    child.stderr.setEncoding('utf8');
    child.stdout.on('data', (chunk: string) => {
      stdout += chunk;
    });
    child.stderr.on('data', (chunk: string) => {
      stderr += chunk;
    });
    child.on('error', (error) => {
      activeChildren.delete(child);
      reject(new HttpError(502, `agy usage for ${worker.email} failed: ${error.message}`));
    });
    child.on('close', (code, signal) => {
      activeChildren.delete(child);
      if (code !== 0) {
        const output = stderr.trim() || stdout.trim();
        reject(new HttpError(502, `agy usage for ${worker.email} exited with ${signal ?? code}: ${output}`));
        return;
      }
      try {
        resolve(parseUsage(stdout));
      } catch (error) {
        reject(error);
      }
    });
  });
}

function accountOf(request: IncomingMessage) {
  const header = request.headers['x-agy-account'];
  const account = typeof header === 'string' ? header.trim().toLowerCase() : '';
  if (account === '') throw new HttpError(400, 'X-Agy-Account is required');
  return account;
}

const allowsImageTool = (params: JsonObject) => {
  const toolCall = isRecord(params.toolCall) ? params.toolCall : {};
  if (typeof toolCall.name === 'string') return toolCall.name === 'generate_image';
  return toolCall.name === undefined && typeof toolCall.title === 'string' && /\bgenerate_image\b/u.test(toolCall.title);
};

export async function startPool(config: PoolConfig, now: () => number = Date.now) {
  const workers = new Map<string, Worker>();
  const imageWorkers = new Map<string, Worker>();
  const usageCache = new Map<string, { usage: RawAccountUsage; expires: number }>();
  const usageReads = new Map<string, Promise<RawAccountUsage>>();
  const usageChildren = new Set<ChildProcess>();
  for (const [email, profile] of config.accounts) {
    const home = join(config.profilesDir, profile);
    const agents = join(home, '.gemini', 'config', 'agents');
    await mkdir(agents, { recursive: true });
    await mkdir(join(home, 'workspace'), { recursive: true });
    await rm(join(home, 'workspace', '.agy-pool-inputs'), { recursive: true, force: true });
    await writeFile(join(agents, 'wandermuse.md'), agentDefinition);
    await writeFile(join(agents, 'wandermuse-image.md'), imageAgentDefinition);
    const worker = new Worker(config.bin, email, home, 'wandermuse');
    const imageWorker = new Worker(config.bin, email, home, 'wandermuse-image', allowsImageTool);
    worker.start();
    imageWorker.start();
    workers.set(email.toLowerCase(), worker);
    imageWorkers.set(email.toLowerCase(), imageWorker);
  }

  const usage = (account: string, worker: Worker) => {
    const cached = usageCache.get(account);
    if (cached !== undefined && now() < cached.expires) return Promise.resolve(cached.usage);
    let pending = usageReads.get(account);
    if (pending === undefined) {
      pending = readUsage(worker, usageChildren)
        .then((read) => {
          usageCache.set(account, { usage: read, expires: now() + usageTtl });
          return read;
        })
        .finally(() => usageReads.delete(account));
      usageReads.set(account, pending);
    }
    return pending;
  };

  const route = async (request: IncomingMessage, response: ServerResponse) => {
    const url = new URL(request.url ?? '/', 'http://agy-pool');
    if (request.method === 'GET' && url.pathname === '/health') {
      const accounts = [...workers].map(([account, worker]) => ({
        email: worker.email,
        ready: worker.isReady,
        restarts: worker.restarts,
        imageReady: imageWorkers.get(account)?.isReady === true,
        imageRestarts: imageWorkers.get(account)?.restarts ?? 0,
      }));
      send(response, accounts.some((account) => account.ready) ? 200 : 503, { accounts });
      return;
    }
    if (request.method === 'GET' && url.pathname === '/usage') {
      const account = accountOf(request);
      const worker = workers.get(account);
      if (worker === undefined) throw new HttpError(503, `agy-pool has no account ${account}`);
      const includeDisabled = ['1', 'true'].includes(url.searchParams.get('includeDisabled') ?? '');
      send(response, 200, projectUsage(await usage(account, worker), includeDisabled));
      return;
    }
    const action = /^\/v1beta\/models\/([^/:]+):(generateContent|streamGenerateContent)$/u.exec(url.pathname);
    if (request.method !== 'POST' || action === null) {
      throw new HttpError(404, `${request.method} ${url.pathname} is not served`);
    }
    const account = accountOf(request);
    const model = decodeURIComponent(action[1] ?? '');
    const worker = (imageModelIds.includes(model) ? imageWorkers : workers).get(account);
    if (worker === undefined) throw new HttpError(503, `agy-pool has no account ${account}`);
    const stream = action[2] === 'streamGenerateContent';
    await generate(worker, request, response, model, stream, () => usage(account, worker), now);
  };

  const server = createServer((request, response) => {
    route(request, response).catch((error: unknown) => {
      if (!response.headersSent) sendError(response, httpError(error));
      else response.end();
    });
  });
  await new Promise<void>((resolve) => server.listen(config.port, '127.0.0.1', resolve));
  return {
    port: (server.address() as AddressInfo).port,
    workers,
    imageWorkers,
    async close() {
      for (const worker of [...workers.values(), ...imageWorkers.values()]) worker.stop();
      for (const child of usageChildren) child.kill();
      usageChildren.clear();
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
    port: Number(process.env.AGY_POOL_PORT?.trim() || '8321'),
    bin: required('AGY_BIN'),
    profilesDir: required('AGY_POOL_PROFILES_DIR'),
    accounts,
  };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const config = configFromEnvironment();
  const pool = await startPool(config);
  console.log(`agy-pool on 127.0.0.1:${pool.port} for ${[...config.accounts.keys()].join(', ')}`);
  const shutdown = () => {
    void pool.close().then(() => process.exit(0));
  };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}
