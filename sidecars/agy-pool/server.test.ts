import assert from 'node:assert/strict';
import { subscribe, unsubscribe } from 'node:diagnostics_channel';
import { existsSync } from 'node:fs';
import { createRequire, syncBuiltinESMExports } from 'node:module';
import { mkdtemp, readFile, readdir, realpath, rm, writeFile } from 'node:fs/promises';
import { type IncomingMessage, request } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, describe, test } from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  StopFilter,
  normalizeSchema,
  restartDelay,
  retryHint,
  snapAspectRatio,
  startPool,
  validate,
} from './server.ts';

const email = 'elitman@example.com';
let profilesDir = '';
let pool: Awaited<ReturnType<typeof startPool>>;

type Call = { method: string; sessionId?: string; settled: Promise<unknown> };
const calls: Call[] = [];
const callWaiters: (() => void)[] = [];
let setModelGate: Promise<void> | undefined;

before(async () => {
  profilesDir = await mkdtemp(join(tmpdir(), 'agy-pool-'));
  pool = await startPool({
    port: 0,
    bin: fileURLToPath(new URL('./fake-acp.mjs', import.meta.url)),
    profilesDir,
    accounts: new Map([[email, 'elitman']]),
  });
  const record = (method: string, params: Record<string, unknown>, settled: Promise<unknown>) => {
    const sessionId = typeof params.sessionId === 'string' ? params.sessionId : undefined;
    calls.push({ method, sessionId, settled: settled.catch(() => undefined) });
    for (const wake of callWaiters.splice(0)) wake();
  };
  for (const worker of [pool.workers.get(email), pool.imageWorkers.get(email)]) {
    assert.ok(worker);
    const call = worker.call.bind(worker);
    worker.call = (method, params) => {
      const gate = method === 'session/set_model' ? setModelGate : undefined;
      const pending = gate === undefined ? call(method, params) : gate.then(() => call(method, params));
      record(method, params, pending);
      return pending;
    };
    const notify = worker.notify.bind(worker);
    worker.notify = (method, params) => {
      notify(method, params);
      record(method, params, Promise.resolve());
    };
    await worker.ready;
  }
});

after(() => pool.close());

async function called(method: string, since: number, count = 1): Promise<Call[]> {
  for (;;) {
    const matching = calls.slice(since).filter((each) => each.method === method);
    if (matching.length >= count) return matching;
    await new Promise<void>((resolve) => callWaiters.push(resolve));
  }
}

async function acknowledged(method: string, since: number, count = 1): Promise<Call[]> {
  const matching = await called(method, since, count);
  await Promise.all(matching.map((each) => each.settled));
  return matching;
}

type Logged = {
  pid: number;
  id?: unknown;
  method?: string;
  params?: { sessionId?: string; modelId?: string; prompt?: { text?: string }[] };
  result?: { outcome?: { optionId?: string } };
};

async function logged(): Promise<Logged[]> {
  const text = await readFile(join(profilesDir, 'elitman', 'acp.log'), 'utf8');
  return text
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line) as Logged);
}

function post(model: string, action: string, body: object, account: string | null = email) {
  const headers: Record<string, string> = { 'content-type': 'application/json' };
  if (account !== null) headers['x-agy-account'] = account;
  return fetch(`http://127.0.0.1:${pool.port}/v1beta/models/${model}:${action}`, {
    method: 'POST',
    headers,
    body: JSON.stringify(body),
  });
}

async function streamedText(response: Response) {
  const events = (await response.text())
    .split('\n\n')
    .filter((each) => each.startsWith('data: '))
    .map((each) => JSON.parse(each.slice('data: '.length)));
  const text = events.map((event) => event.candidates[0].content.parts[0]?.text ?? '').join('');
  return { text, finishReason: events.at(-1)?.candidates[0].finishReason };
}

const user = (...parts: object[]) => ({ contents: [{ role: 'user', parts }] });

test('reuses one warm ACP process across sessions', async () => {
  const since = calls.length;
  for (let index = 0; index < 2; index += 1) {
    const response = await post('gemini-4-hydrogen', 'generateContent', user({ text: 'hi' }));
    assert.equal(response.status, 200);
    const body = await response.json();
    assert.equal(body.candidates[0].content.parts[0].text, 'Hello world');
    assert.equal(body.modelVersion, 'gemini-4-hydrogen-low');
  }
  await acknowledged('session/close', since, 2);
  const entries = await logged();
  const pids = new Set(entries.filter((entry) => entry.method === 'session/new').map((entry) => entry.pid));
  assert.equal(pids.size, 1);
  assert.equal(entries.filter((entry) => entry.method === 'initialize' && pids.has(entry.pid)).length, 1);
  assert.equal(entries.filter((entry) => entry.method === 'session/new').length, 2);
  assert.equal(entries.filter((entry) => entry.method === 'session/close').length, 2);
});

test('forwards inline images as ACP image blocks', async () => {
  const response = await post(
    'gemini-4-neon-high',
    'generateContent',
    user({ text: 'describe' }, { inline_data: { mime_type: 'image/png', data: 'iVBORw0KGgo=' } }),
  );
  assert.equal(response.status, 200);
  const body = await response.json();
  assert.equal(body.candidates[0].content.parts[0].text, 'image image/png iVBORw0KGgo=');
  const entries = await logged();
  const sent = entries.findLast((entry) => entry.method === 'session/prompt')?.params?.prompt;
  assert.deepEqual(sent?.at(-1), { type: 'image', mimeType: 'image/png', data: 'iVBORw0KGgo=' });
});

test('reads snake_case generation_config for JSON mode and thinking level', async () => {
  const response = await post('gemini-4-hydrogen', 'generateContent', {
    ...user({ text: 'JSON' }),
    generation_config: { response_mime_type: 'application/json', thinking_config: { thinking_level: 'high' } },
  });
  assert.equal(response.status, 200);
  const body = await response.json();
  assert.equal(body.modelVersion, 'gemini-4-hydrogen-high');
  assert.deepEqual(JSON.parse(body.candidates[0].content.parts[0].text), { name: 'ok', note: null });
});

const schema = {
  type: 'OBJECT',
  properties: { name: { type: 'STRING' }, note: { type: 'STRING', nullable: true } },
  required: ['name'],
};

test('normalizes the schema and repairs one invalid reply in the same session', async () => {
  const response = await post(
    'gemini-4-carbon',
    'generateContent',
    { ...user({ text: 'BADONCE' }), generationConfig: { responseSchema: schema } },
  );
  assert.equal(response.status, 200);
  const body = await response.json();
  assert.deepEqual(JSON.parse(body.candidates[0].content.parts[0].text), { name: 'ok', note: null });
  const entries = await logged();
  const prompts = entries.filter((entry) => entry.method === 'session/prompt').slice(-2);
  assert.equal(prompts[0]?.params?.sessionId, prompts[1]?.params?.sessionId);
  assert.match(JSON.stringify(prompts[0]?.params?.prompt), /\\"type\\":\[\\"string\\",\\"null\\"\]/u);
  assert.match(JSON.stringify(prompts[1]?.params?.prompt), /\$\.name must be string/u);
});

test('returns 422 when the repaired reply still fails the schema', async () => {
  const response = await post(
    'gemini-4-carbon',
    'streamGenerateContent',
    { ...user({ text: 'BADALWAYS' }), generationConfig: { responseJsonSchema: schema } },
  );
  assert.equal(response.status, 422);
  assert.match((await response.json()).error.message, /\$\.name must be string/u);
});

const tuple = { type: 'ARRAY', prefixItems: [{ type: 'STRING' }, { type: 'INTEGER' }], items: false };

test('validates prefixItems against their index and items: false against the rest', () => {
  const normalized = normalizeSchema(tuple);
  assert.equal(validate(['a', 1], normalized), undefined);
  assert.equal(validate(['a'], normalized), undefined);
  assert.equal(validate(['a', 'b'], normalized), '$[1] must be integer');
  assert.equal(validate(['a', 1, 2], normalized), '$[2] is not allowed');
  const rest = normalizeSchema({ type: 'ARRAY', prefixItems: [{ type: 'STRING' }], items: { type: 'INTEGER' } });
  assert.equal(validate(['a', 1, 2], rest), undefined);
  assert.equal(validate(['a', 1, 'b'], rest), '$[2] must be integer');
  assert.equal(validate([1, 2], normalizeSchema({ type: 'ARRAY', items: { type: 'INTEGER' } })), undefined);
});

test('accepts a valid tuple reply', async () => {
  const response = await post('gemini-4-carbon', 'generateContent', {
    ...user({ text: 'TUPLE' }),
    generationConfig: { responseJsonSchema: tuple },
  });
  assert.equal(response.status, 200);
  assert.deepEqual(JSON.parse((await response.json()).candidates[0].content.parts[0].text), ['a', 1]);
});

test('repairs a tuple reply with an element past prefixItems', async () => {
  const response = await post('gemini-4-carbon', 'generateContent', {
    ...user({ text: 'TUPLEBAD' }),
    generationConfig: { responseJsonSchema: tuple },
  });
  assert.equal(response.status, 200);
  assert.deepEqual(JSON.parse((await response.json()).candidates[0].content.parts[0].text), ['a', 1]);
  const entries = await logged();
  const repair = entries.filter((entry) => entry.method === 'session/prompt').at(-1);
  assert.match(JSON.stringify(repair?.params?.prompt), /\$\[2\] is not allowed/u);
});

test('maps an ACP quota error to 429 with Retry-After and RetryInfo', async () => {
  const response = await post('gemini-4-hydrogen-medium', 'generateContent', user({ text: 'QUOTA' }));
  assert.equal(response.status, 429);
  assert.equal(response.headers.get('retry-after'), '42');
  const { error } = await response.json();
  assert.equal(error.status, 'RESOURCE_EXHAUSTED');
  assert.deepEqual(error.details, [{ '@type': 'type.googleapis.com/google.rpc.RetryInfo', retryDelay: '42s' }]);
});

test('keeps the exact quotaResetDelay of an ACP quota error', async () => {
  const response = await post('gemini-4-hydrogen-medium', 'generateContent', user({ text: 'QUOTARESET' }));
  assert.equal(response.status, 429);
  assert.equal(response.headers.get('retry-after'), '1');
  const { error } = await response.json();
  assert.deepEqual(error.details, [
    { '@type': 'type.googleapis.com/google.rpc.RetryInfo', retryDelay: '479.417207ms' },
  ]);
});

const notice = '⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 72h45m33s.';

const retryInfo = (retryDelay: string) => ({ '@type': 'type.googleapis.com/google.rpc.RetryInfo', retryDelay });

async function quotaReply(response: Response, retryAfter: string | null, details: object[]) {
  assert.equal(response.status, 429);
  assert.match(response.headers.get('content-type') ?? '', /^application\/json/u);
  assert.equal(response.headers.get('retry-after'), retryAfter);
  const { error } = await response.json();
  assert.equal(error.status, 'RESOURCE_EXHAUSTED');
  assert.deepEqual(error.details, details.length === 0 ? undefined : details);
  return error.message as string;
}

const prompted = (since: number) => calls.slice(since).filter((each) => each.method === 'session/prompt').length;

const textActions = ['generateContent', 'streamGenerateContent'];

test('maps an in-band quota notice to 429 on text and structured calls without a repair prompt', async () => {
  for (const action of textActions) {
    for (const generationConfig of [{}, { responseJsonSchema: schema }]) {
      const since = calls.length;
      const response = await post('gemini-4-hydrogen', action, { ...user({ text: 'INBAND' }), generationConfig });
      assert.equal(await quotaReply(response, '261933', [retryInfo('261933s')]), notice);
      assert.equal(prompted(since), 1);
    }
  }
});

test('maps an in-band quota notice split across streamed chunks to 429', async () => {
  const response = await post('gemini-4-neon', 'streamGenerateContent', user({ text: 'INBANDSPLIT' }));
  assert.equal(await quotaReply(response, '261933', [retryInfo('261933s')]), notice);
});

test('maps an in-band quota notice to 429 when a stop sequence matches inside it', async () => {
  for (const action of textActions) {
    for (const stopSequences of [['\n'], ['quota'], ['Resets']]) {
      const response = await post('gemini-4-neon', action, {
        ...user({ text: 'INBAND' }),
        generationConfig: { stopSequences },
      });
      assert.equal(await quotaReply(response, '261933', [retryInfo('261933s')]), notice);
    }
  }
});

test('maps a quota error session update to 429 with QuotaFailure despite token usage', async () => {
  for (const generationConfig of [{}, { responseJsonSchema: schema }]) {
    const response = await post('gemini-4-neon', 'generateContent', { ...user({ text: 'ERRORUPDATE' }), generationConfig });
    await quotaReply(response, '9', [retryInfo('9s'), quotaFailure]);
  }
  const late = await post('gemini-4-neon', 'generateContent', user({ text: 'LATEERROR' }));
  await quotaReply(late, '9', [retryInfo('9s'), quotaFailure]);
});

test('aborts the stream when a quota error session update follows streamed text', async () => {
  const response = await post('gemini-4-neon', 'streamGenerateContent', user({ text: 'LATEERROR' }));
  assert.equal(response.status, 200);
  await assert.rejects(response.text());
});

test('maps an in-band quota notice on the repair prompt to 429 instead of 422', async () => {
  const since = calls.length;
  const response = await post('gemini-4-carbon', 'generateContent', {
    ...user({ text: 'INBANDREPAIR' }),
    generationConfig: { responseJsonSchema: schema },
  });
  assert.equal(await quotaReply(response, '261933', [retryInfo('261933s')]), notice);
  assert.equal(prompted(since), 2);
});

test('returns 200 for replies that only mention quota or start with an unrelated warning', async () => {
  for (const action of textActions) {
    for (const [text, reply] of [
      ['MENTIONS', 'Your quota is fine: no 429 or RESOURCE_EXHAUSTED here.'],
      ['WARNONLY', '⚠ Be careful'],
      ['WARNMETERED', '⚠ Individual quota reached.'],
    ] as const) {
      const response = await post('gemini-4-neon', action, user({ text }));
      assert.equal(response.status, 200, text);
      const got = action === 'generateContent'
        ? (await response.json()).candidates[0].content.parts[0].text
        : (await streamedText(response)).text;
      assert.equal(got, reply, text);
    }
    const json = await post('gemini-4-neon', action, {
      ...user({ text: 'MENTIONJSON' }),
      generationConfig: { responseJsonSchema: schema },
    });
    assert.equal(json.status, 200);
    const got = action === 'generateContent'
      ? (await json.json()).candidates[0].content.parts[0].text
      : (await streamedText(json)).text;
    assert.deepEqual(JSON.parse(got), { name: 'quota 429 RESOURCE_EXHAUSTED' });
  }
});

test('parses structured and prose retry delays', () => {
  assert.deepEqual(retryHint('{"retryDelay":"12s"}'), { retryDelay: '12s', retryAfter: 12 });
  assert.deepEqual(retryHint('{"quotaResetDelay":"1m30.5s"}'), { retryDelay: '1m30.5s', retryAfter: 91 });
  assert.deepEqual(retryHint('{"retryDelay":"2s","quotaResetDelay":"9s"}'), { retryDelay: '2s', retryAfter: 2 });
  assert.deepEqual(retryHint('quota exhausted, reset after 1 minute'), { retryDelay: '60s', retryAfter: 60 });
  assert.equal(retryHint('quota exhausted'), undefined);
});

test('rejects candidateCount above 1', async () => {
  const response = await post('gemini-4-neon', 'generateContent', {
    ...user({ text: 'hi' }),
    generationConfig: { candidateCount: 2 },
  });
  assert.equal(response.status, 400);
  assert.match((await response.json()).error.message, /one candidate/u);
});

test('accepts maxOutputTokens, temperature and candidateCount 1', async () => {
  const response = await post('gemini-4-neon', 'generateContent', {
    ...user({ text: 'hi' }),
    generationConfig: { maxOutputTokens: 100, temperature: 0.2, candidateCount: 1 },
  });
  assert.equal(response.status, 200);
  assert.equal((await response.json()).candidates[0].content.parts[0].text, 'Hello world');
});

test('truncates the reply at the earliest stop sequence', async () => {
  const response = await post('gemini-4-neon', 'generateContent', {
    ...user({ text: 'hi' }),
    generationConfig: { stopSequences: ['rld', ' wo'] },
  });
  assert.equal(response.status, 200);
  const candidate = (await response.json()).candidates[0];
  assert.equal(candidate.content.parts[0].text, 'Hello');
  assert.equal(candidate.finishReason, 'STOP');
});

test('applies a stop sequence that spans streamed chunks', async () => {
  const response = await post('gemini-4-neon', 'streamGenerateContent', {
    ...user({ text: 'hi' }),
    generation_config: { stop_sequences: ['lo w'] },
  });
  assert.equal(response.status, 200);
  assert.deepEqual(await streamedText(response), { text: 'Hel', finishReason: 'STOP' });
});

test('StopFilter holds back only a possible stop prefix', () => {
  const filter = new StopFilter(['END']);
  assert.equal(filter.push('abcE'), 'ab');
  assert.equal(filter.push('Nx'), 'cE');
  assert.equal(filter.push('yEND tail'), 'Nxy');
  assert.equal(filter.stopped, true);
  assert.equal(filter.push('more'), '');
  assert.equal(new StopFilter([]).push('free'), 'free');
});

test('rejects a missing X-Agy-Account with 400', async () => {
  const response = await post('gemini-4-neon', 'generateContent', user({ text: 'hi' }), null);
  assert.equal(response.status, 400);
  const blank = await post('gemini-4-neon', 'generateContent', user({ text: 'hi' }), '  ');
  assert.equal(blank.status, 400);
});

test('returns 503 for an X-Agy-Account the pool does not have', async () => {
  const response = await post('gemini-4-neon', 'generateContent', user({ text: 'hi' }), 'helium@example.com');
  assert.equal(response.status, 503);
  assert.equal((await response.json()).error.status, 'UNAVAILABLE');
});

test('serves no model list', async () => {
  const response = await fetch(`http://127.0.0.1:${pool.port}/v1/models`);
  assert.equal(response.status, 404);
});

test('backs off restarts after consecutive startup failures', () => {
  assert.deepEqual([0, 1, 2, 3, 4, 5, 6].map(restartDelay), [1000, 2000, 4000, 8000, 16000, 30000, 30000]);
});

test('sends session/cancel when the client disconnects mid-stream', async () => {
  const since = calls.length;
  const first = await new Promise<string>((resolve, reject) => {
    const outgoing = request(
      {
        host: '127.0.0.1',
        port: pool.port,
        method: 'POST',
        path: '/v1beta/models/gemini-4-neon:streamGenerateContent?alt=sse',
        headers: { 'content-type': 'application/json', 'x-agy-account': email },
      },
      (incoming) => {
        assert.equal(incoming.statusCode, 200);
        incoming.once('data', (data: Buffer) => {
          outgoing.destroy();
          resolve(data.toString('utf8'));
        });
      },
    );
    outgoing.on('error', reject);
    outgoing.end(JSON.stringify(user({ text: 'SLOW' })));
  });
  assert.match(first, /^data: .*"partial"/u);
  const [closed] = await acknowledged('session/close', since);
  const entries = await logged();
  const cancelled = entries.findLast((entry) => entry.method === 'session/cancel')?.params?.sessionId;
  assert.equal(cancelled, closed?.sessionId);
});

test('aborts the stream when ACP fails after the first chunk', async () => {
  const response = await post('gemini-4-neon', 'streamGenerateContent', user({ text: 'MIDFAIL' }));
  assert.equal(response.status, 200);
  await assert.rejects(response.text());
});

test('sends no prompt when the client disconnects before the model is set', async () => {
  const since = calls.length;
  let open = () => {};
  setModelGate = new Promise<void>((resolve) => {
    open = resolve;
  });
  const outgoing = request({
    host: '127.0.0.1',
    port: pool.port,
    method: 'POST',
    path: '/v1beta/models/gemini-4-neon:streamGenerateContent?alt=sse',
    headers: { 'content-type': 'application/json', 'x-agy-account': email },
  });
  outgoing.on('error', () => undefined);
  outgoing.end(JSON.stringify(user({ text: 'hi' })));
  const [created] = await called('session/set_model', since);
  outgoing.destroy();
  await called('session/cancel', since);
  setModelGate = undefined;
  open();
  const [closed] = await acknowledged('session/close', since);
  assert.equal(closed?.sessionId, created?.sessionId);
  assert.equal(calls.slice(since).filter((each) => each.method === 'session/prompt').length, 0);
});

const png = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==';

async function imageArgs() {
  const entries = await logged();
  const text = entries.findLast((entry) => entry.method === 'session/prompt')?.params?.prompt?.[0]?.text ?? '';
  return JSON.parse(text.slice(text.indexOf('{'))) as {
    prompt: string;
    image_name: string;
    aspect_ratio: string;
    image_paths?: string[];
  };
}

test('generates an image on the image worker with the orchestrator model', async () => {
  const response = await post('gemini-nano-banana-2.1', 'generateContent', {
    systemInstruction: { parts: [{ text: 'Watercolor.' }] },
    ...user({ text: 'a lighthouse' }),
  });
  assert.equal(response.status, 200);
  const body = await response.json();
  assert.deepEqual(body.candidates[0].content.parts, [{ inlineData: { mimeType: 'image/png', data: png } }]);
  assert.equal(body.candidates[0].finishReason, 'STOP');
  assert.equal(body.modelVersion, 'gemini-nano-banana-2.1');
  const entries = await logged();
  assert.equal(entries.findLast((entry) => entry.method === 'session/set_model')?.params?.modelId, 'gemini-4-hydrogen-low');
  const { image_name: imageName, ...args } = await imageArgs();
  assert.match(imageName, /^out_[0-9a-f]{8}$/u);
  assert.deepEqual(args, { prompt: 'Watercolor.\na lighthouse', aspect_ratio: '1:1' });
});

test('streams an image found by scanning the session brain directory', async () => {
  const response = await post('gemini-3.1-flash-image', 'streamGenerateContent', user({ text: 'JPEG NOPATH' }));
  assert.equal(response.status, 200);
  const events = (await response.text()).split('\n\n').filter((each) => each.startsWith('data: '));
  assert.equal(events.length, 1);
  const candidate = JSON.parse(events[0]?.slice('data: '.length) ?? '').candidates[0];
  assert.equal(candidate.content.parts[0].inlineData.mimeType, 'image/jpeg');
  assert.equal(candidate.finishReason, 'STOP');
});

test('routes gemini-nano-banana-3 to the image worker for both methods', async () => {
  for (const method of ['generateContent', 'streamGenerateContent']) {
    const response = await post('gemini-nano-banana-3', method, user({ text: 'a lighthouse' }));
    assert.equal(response.status, 200);
    const text = await response.text();
    const body = method === 'generateContent' ? JSON.parse(text) : JSON.parse(text.split('\n\n')[0]?.slice('data: '.length) ?? '');
    assert.deepEqual(body.candidates[0].content.parts, [{ inlineData: { mimeType: 'image/png', data: png } }]);
    assert.equal(body.modelVersion, 'gemini-nano-banana-3');
  }
});

test('writes reference images for generate_image and deletes them afterwards', async () => {
  const response = await post('gemini-3-pro-image-preview', 'generateContent', {
    contents: [
      {
        role: 'user',
        parts: [
          { text: 'blend these' },
          { inline_data: { mime_type: 'image/png', data: png } },
          { inlineData: { mimeType: 'image/jpeg', data: '/9j/4AAQ' } },
        ],
      },
    ],
    generation_config: { response_modalities: ['text', 'image'], image_config: { aspect_ratio: '4:5', image_size: '2K' } },
  });
  assert.equal(response.status, 200);
  const args = await imageArgs();
  assert.equal(args.aspect_ratio, '3:4');
  const inputs = join(profilesDir, 'elitman', 'workspace', '.agy-pool-inputs');
  assert.deepEqual(
    args.image_paths?.map((path) => path.slice(inputs.length).replace(/^\/[^/]+\//u, '')),
    ['input_1.png', 'input_2.jpg'],
  );
  assert.ok(args.image_paths?.every((path) => path.startsWith(`${inputs}/`) && !existsSync(path)));
  assert.deepEqual(await readdir(inputs), []);
});

test('rejects more than 3 reference images and an invalid aspect ratio with 400', async () => {
  const image = { inlineData: { mimeType: 'image/png', data: png } };
  const many = await post('gemini-nano-banana-2.1', 'generateContent', user({ text: 'x' }, image, image, image, image));
  assert.equal(many.status, 400);
  const zero = await post('gemini-nano-banana-2.1', 'generateContent', {
    ...user({ text: 'x' }),
    generationConfig: { imageConfig: { aspectRatio: '0:1' } },
  });
  assert.equal(zero.status, 400);
});

test('passes supported aspect ratios through and snaps others to the nearest', () => {
  assert.deepEqual(
    [undefined, '9:16', '4:5', '5:4', '21:9', '2:2'].map(snapAspectRatio),
    ['1:1', '9:16', '3:4', '4:3', '16:9', '1:1'],
  );
  for (const bad of ['0:1', '1:0', '3', 'a:b', 4]) assert.throws(() => snapAspectRatio(bad), /W:H/u);
});

test('returns IMAGE_SAFETY with HTTP 200 when generate_image is refused', async () => {
  const response = await post('gemini-nano-banana-2.1', 'generateContent', user({ text: 'REFUSE' }));
  assert.equal(response.status, 200);
  const candidate = (await response.json()).candidates[0];
  assert.deepEqual(candidate.content.parts, []);
  assert.equal(candidate.finishReason, 'IMAGE_SAFETY');
});

test('returns 502 when generate_image fails with a sandbox error that mentions blocked', async () => {
  const response = await post('gemini-nano-banana-2.1', 'generateContent', user({ text: 'SANDBOX' }));
  assert.equal(response.status, 502);
});

test('returns 502 when generate_image fails without explicit safety refusal wording', async () => {
  for (const text of ['CANTGEN', 'SANDBOXPOLICY']) {
    const response = await post('gemini-nano-banana-2.1', 'generateContent', user({ text }));
    assert.equal(response.status, 502, text);
  }
});

test('returns IMAGE_SAFETY with HTTP 200 when the prompt stops with a refusal', async () => {
  const response = await post('gemini-nano-banana-2.1', 'generateContent', user({ text: 'STOPREFUSAL' }));
  assert.equal(response.status, 200);
  assert.equal((await response.json()).candidates[0].finishReason, 'IMAGE_SAFETY');
});

const quotaFailure = {
  '@type': 'type.googleapis.com/google.rpc.QuotaFailure',
  violations: [
    {
      quotaMetric: 'generativelanguage.googleapis.com/generate_content_requests',
      quotaId: 'GenerateRequestsPerDayPerProjectPerModel',
    },
  ],
};

test('keeps RetryInfo and QuotaFailure from a structured generate_image rawOutput', async () => {
  const response = await post('gemini-nano-banana-2.1', 'generateContent', user({ text: 'RAWQUOTA' }));
  assert.equal(response.status, 429);
  assert.equal(response.headers.get('retry-after'), '42');
  const { error } = await response.json();
  assert.equal(error.status, 'RESOURCE_EXHAUSTED');
  assert.deepEqual(error.details, [
    { '@type': 'type.googleapis.com/google.rpc.RetryInfo', retryDelay: '42s' },
    quotaFailure,
  ]);
});

test('keeps RetryInfo and QuotaFailure from JSON inside generate_image text output', async () => {
  const response = await post('gemini-nano-banana-2.1', 'generateContent', user({ text: 'TEXTQUOTA' }));
  assert.equal(response.status, 429);
  assert.equal(response.headers.get('retry-after'), '7');
  const { error } = await response.json();
  assert.deepEqual(error.details, [
    { '@type': 'type.googleapis.com/google.rpc.RetryInfo', retryDelay: '7s' },
    quotaFailure,
  ]);
});

test('maps a generate_image quota failure to 429 with Retry-After', async () => {
  const response = await post('gemini-nano-banana-2.1', 'generateContent', user({ text: 'IMAGEQUOTA' }));
  assert.equal(response.status, 429);
  assert.equal(response.headers.get('retry-after'), '42');
});

test('maps the orchestrator quota notice in agent text to 429 with Retry-After', async () => {
  const response = await post('gemini-nano-banana-2.1', 'generateContent', user({ text: 'NOTEQUOTA' }));
  assert.equal(response.status, 429);
  assert.equal(response.headers.get('retry-after'), '204824');
  const { error } = await response.json();
  assert.equal(error.status, 'RESOURCE_EXHAUSTED');
  assert.equal(
    error.message,
    '⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 56h53m44s.',
  );
  assert.deepEqual(error.details, [{ '@type': 'type.googleapis.com/google.rpc.RetryInfo', retryDelay: '204824s' }]);
});

test('maps a quota error in a non-tool session update to 429 with RetryInfo and QuotaFailure', async () => {
  const response = await post('gemini-nano-banana-2.1', 'generateContent', user({ text: 'UPDATEQUOTA' }));
  assert.equal(response.status, 429);
  assert.equal(response.headers.get('retry-after'), '9');
  const { error } = await response.json();
  assert.equal(error.status, 'RESOURCE_EXHAUSTED');
  assert.deepEqual(error.details, [
    { '@type': 'type.googleapis.com/google.rpc.RetryInfo', retryDelay: '9s' },
    quotaFailure,
  ]);
});

test('returns 502 with stopReason and trimmed notes, ignoring quota in prompt echoes and titles', async () => {
  const response = await post('gemini-nano-banana-2.1', 'generateContent', user({ text: 'NOTESONLY quota' }));
  assert.equal(response.status, 502);
  assert.equal(
    (await response.json()).error.message,
    'generate_image produced no image: stopReason=end_turn\nI could not make the image.',
  );
});

test('ignores a generated path outside the session brain directory', async () => {
  const response = await post('gemini-nano-banana-2.1', 'generateContent', user({ text: 'ESCAPE' }));
  assert.equal(response.status, 502);
});

test('ignores an image when the session brain directory is a symlink', async () => {
  const response = await post('gemini-nano-banana-2.1', 'generateContent', user({ text: 'LINKEDSESSION' }));
  assert.equal(response.status, 502);
});

test('skips a directory that is named like the generated image', async () => {
  const response = await post('gemini-nano-banana-2.1', 'generateContent', user({ text: 'DIRIMAGE' }));
  assert.equal(response.status, 200);
  const body = await response.json();
  assert.deepEqual(body.candidates[0].content.parts, [{ inlineData: { mimeType: 'image/png', data: png } }]);
});

test('sends no image prompt when the client disconnects while reference images are written', async () => {
  const since = calls.length;
  const fs = createRequire(import.meta.url)('node:fs/promises') as typeof import('node:fs/promises');
  const original = fs.writeFile;
  let release = () => {};
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  let entered = () => {};
  const writing = new Promise<void>((resolve) => {
    entered = resolve;
  });
  fs.writeFile = (async (...args: Parameters<typeof original>) => {
    if (String(args[0]).includes('.agy-pool-inputs')) {
      entered();
      await gate;
    }
    return original(...args);
  }) as typeof original;
  syncBuiltinESMExports();
  try {
    const outgoing = request({
      host: '127.0.0.1',
      port: pool.port,
      method: 'POST',
      path: '/v1beta/models/gemini-nano-banana-2.1:generateContent',
      headers: { 'content-type': 'application/json', 'x-agy-account': email },
    });
    outgoing.on('error', () => undefined);
    outgoing.end(JSON.stringify(user({ text: 'x' }, { inlineData: { mimeType: 'image/png', data: png } })));
    await writing;
    outgoing.destroy();
    await called('session/cancel', since);
  } finally {
    fs.writeFile = original;
    syncBuiltinESMExports();
    release();
  }
  await acknowledged('session/close', since);
  assert.equal(calls.slice(since).filter((each) => each.method === 'session/prompt').length, 0);
});

test('the image worker allows only generate_image permission requests', async () => {
  const response = await post('gemini-nano-banana-2.1', 'generateContent', user({ text: 'PERMIT' }));
  assert.equal(response.status, 200);
  const entries = await logged();
  const sessionId = entries.findLast((entry) => entry.method === 'session/prompt')?.params?.sessionId;
  const choice = (name: string) => entries.find((entry) => entry.id === `${sessionId}:${name}`)?.result?.outcome?.optionId;
  assert.equal(choice('run_command'), 'reject-once');
  assert.equal(choice('generate_image'), 'allow-once');
});

test('the image worker rejects a non-generate_image tool whose title names generate_image', async () => {
  const response = await post('gemini-nano-banana-2.1', 'generateContent', user({ text: 'MISNAMED' }));
  assert.equal(response.status, 200);
  const entries = await logged();
  const sessionId = entries.findLast((entry) => entry.method === 'session/prompt')?.params?.sessionId;
  const choice = (name: string) => entries.find((entry) => entry.id === `${sessionId}:${name}`)?.result?.outcome?.optionId;
  assert.equal(choice('misnamed'), 'reject-once');
  assert.equal(choice('generate_image'), 'allow-once');
});

test('the image worker allows a title-only generate_image permission request', async () => {
  const response = await post('gemini-nano-banana-2.1', 'generateContent', user({ text: 'TITLEONLY' }));
  assert.equal(response.status, 200);
  const body = await response.json();
  assert.deepEqual(body.candidates[0].content.parts, [{ inlineData: { mimeType: 'image/png', data: png } }]);
});

describe('GET /usage', () => {
  const other = 'helium@example.com';
  const bin = fileURLToPath(new URL('./fake-acp.mjs', import.meta.url));
  let usageDir = '';
  let clock = 0;
  let usagePool: Awaited<ReturnType<typeof startPool>>;

  before(async () => {
    usageDir = await mkdtemp(join(tmpdir(), 'agy-pool-usage-'));
    usagePool = await startPool(
      { port: 0, bin, profilesDir: usageDir, accounts: new Map([[email, 'elitman'], [other, 'helium']]) },
      () => clock,
    );
  });

  after(() => usagePool.close());

  const expireCache = () => {
    clock += 30_000;
  };

  const envelope = (groups: object[]) => JSON.stringify({ status: 'SUCCESS', command: { data: { groups } } });

  const fixture = (profile: string, value: { stdout?: string; stderr?: string; code?: number }) =>
    writeFile(join(usageDir, profile, 'usage.json'), JSON.stringify(value));

  const bucketGroups = (remainingFraction: number) => [
    { name: 'Gemini', buckets: [{ id: 'daily', name: 'Daily', window: 'daily', remaining_fraction: remainingFraction }] },
  ];

  const usageLog = async (profile: string) => {
    const text = await readFile(join(usageDir, profile, 'usage.log'), 'utf8').catch(() => '');
    return text
      .split('\n')
      .filter((line) => line !== '')
      .map((line) => JSON.parse(line) as Record<string, unknown>);
  };

  const getUsage = (account: string | null = email, signal?: AbortSignal, path = '/usage') =>
    fetch(`http://127.0.0.1:${usagePool.port}${path}`, {
      headers: account === null ? {} : { 'x-agy-account': account },
      signal,
    });

  const usageRequestsArrive = (count: number) =>
    new Promise<void>((resolve) => {
      let seen = 0;
      const onStart = (message: unknown) => {
        if (!(message as { request: IncomingMessage }).request.url?.startsWith('/usage')) return;
        seen += 1;
        if (seen < count) return;
        unsubscribe('http.server.request.start', onStart);
        setImmediate(resolve);
      };
      subscribe('http.server.request.start', onStart);
    });

  test('runs agy usage --json in each account HOME with file token storage', async () => {
    expireCache();
    await fixture('elitman', { stdout: envelope(bucketGroups(0.25)) });
    await fixture('helium', { stdout: envelope(bucketGroups(0.75)) });
    const mine = await getUsage(' ELITMAN@example.com ');
    const theirs = await getUsage(other);
    assert.equal(mine.status, 200);
    assert.equal(theirs.status, 200);
    assert.equal((await mine.json()).groups[0].buckets[0].remainingFraction, 0.25);
    assert.equal((await theirs.json()).groups[0].buckets[0].remainingFraction, 0.75);
    for (const profile of ['elitman', 'helium']) {
      const home = join(usageDir, profile);
      assert.deepEqual((await usageLog(profile)).at(-1), {
        args: ['usage', '--json'],
        cwd: await realpath(join(home, 'workspace')),
        home,
        tokenStorage: '1',
        acpStorage: '1',
      });
    }
  });

  test('rejects a missing X-Agy-Account with 400 and an unknown account with 503', async () => {
    assert.equal((await getUsage(null)).status, 400);
    const unknown = await getUsage('nobody@example.com');
    assert.equal(unknown.status, 503);
    assert.match((await unknown.json()).error.message, /no account nobody@example\.com/u);
  });

  test('keeps zero remaining fractions, drops disabled buckets and omits epoch reset times', async () => {
    expireCache();
    await fixture('elitman', {
      stdout: envelope([
        {
          name: 'Gemini',
          description: 'Gemini models',
          buckets: [
            {
              id: 'daily',
              name: 'Daily',
              window: 'daily',
              remaining_fraction: 0,
              reset_time: '2026-12-05T00:00:00Z',
              description: 'Requests',
            },
            { id: 'weekly', name: 'Weekly', window: 'weekly', remaining_fraction: 0.5, reset_time: '1970-01-01T00:00:00Z' },
            { id: 'off', name: 'Off', remaining_fraction: 1, disabled: true },
          ],
        },
        { name: 'Retired', buckets: [{ id: 'retired', remaining_fraction: 1, disabled: true }] },
      ]),
    });
    const response = await getUsage();
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), {
      groups: [
        {
          displayName: 'Gemini',
          description: 'Gemini models',
          buckets: [
            {
              bucketId: 'daily',
              displayName: 'Daily',
              window: 'daily',
              remainingFraction: 0,
              resetTime: '2026-12-05T00:00:00Z',
              description: 'Requests',
            },
            { bucketId: 'weekly', displayName: 'Weekly', window: 'weekly', remainingFraction: 0.5 },
          ],
        },
      ],
    });
  });

  test('returns an empty group list when every bucket is disabled', async () => {
    expireCache();
    await fixture('elitman', {
      stdout: envelope([{ name: 'Retired', buckets: [{ id: 'retired', remaining_fraction: 1, disabled: true }] }]),
    });
    const response = await getUsage();
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), { groups: [] });
  });

  test('returns 502 for a failing or malformed read and reads again on the next request', async () => {
    expireCache();
    const failures: [{ stdout?: string; stderr?: string; code?: number }, RegExp][] = [
      [{ code: 1, stderr: 'Error: Please sign in to view account usage.\n' }, /exited with 1: Error: Please sign in/u],
      [{ stdout: 'not json' }, /printed no JSON: not json/u],
      [
        { stdout: JSON.stringify({ status: 'ERROR', command: { error: { message: 'backend down' } } }) },
        /agy usage failed: backend down/u,
      ],
      [{ stdout: JSON.stringify({ command: {} }) }, /no command\.data\.groups/u],
      [{ stdout: envelope([{ name: 'Gemini', buckets: [{ id: 'daily' }] }]) }, /daily has no numeric remaining_fraction/u],
    ];
    const before = (await usageLog('elitman')).length;
    for (const [value, message] of failures) {
      await fixture('elitman', value);
      const response = await getUsage();
      assert.equal(response.status, 502);
      assert.match((await response.json()).error.message, message);
    }
    await fixture('elitman', { stdout: envelope(bucketGroups(0.4)) });
    const response = await getUsage();
    assert.equal(response.status, 200);
    assert.equal((await response.json()).groups[0].buckets[0].remainingFraction, 0.4);
    assert.equal((await usageLog('elitman')).length, before + failures.length + 1);
  });

  test('shares one in-flight read across callers and survives a caller disconnecting', async () => {
    expireCache();
    await fixture('elitman', { stdout: envelope(bucketGroups(0.6)) });
    const hold = join(usageDir, 'elitman', 'usage.hold');
    await writeFile(hold, '');
    const before = (await usageLog('elitman')).length;
    const arrived = usageRequestsArrive(3);
    const abort = new AbortController();
    const leaving = getUsage(email, abort.signal);
    const staying = [getUsage(), getUsage()];
    await arrived;
    abort.abort();
    await assert.rejects(leaving);
    await rm(hold);
    for (const response of await Promise.all(staying)) {
      assert.equal(response.status, 200);
      assert.equal((await response.json()).groups[0].buckets[0].remainingFraction, 0.6);
    }
    assert.equal((await usageLog('elitman')).length, before + 1);
  });

  test('caches a successful read for 30 seconds from completion', async () => {
    expireCache();
    const before = (await usageLog('elitman')).length;
    await fixture('elitman', { stdout: envelope(bucketGroups(0.1)) });
    const remaining = async () => (await (await getUsage()).json()).groups[0].buckets[0].remainingFraction;
    assert.equal(await remaining(), 0.1);
    await fixture('elitman', { stdout: envelope(bucketGroups(0.9)) });
    clock += 29_999;
    assert.equal(await remaining(), 0.1);
    assert.equal((await usageLog('elitman')).length, before + 1);
    clock += 1;
    assert.equal(await remaining(), 0.9);
    assert.equal((await usageLog('elitman')).length, before + 2);
  });

  const allBuckets = '/usage?includeDisabled=1';

  const mixedGroups = [
    {
      name: 'Gemini',
      buckets: [
        { id: 'daily', remaining_fraction: 0, reset_time: '1970-01-01T00:00:00Z' },
        { id: 'off', remaining_fraction: 0.5, reset_time: '2026-12-05T00:00:00Z', disabled: true },
        { id: 'truthy', remaining_fraction: 1, disabled: 'true' },
      ],
    },
    { name: 'Retired', buckets: [{ id: 'retired', remaining_fraction: 0, disabled: true }] },
  ];

  const defaultView = {
    groups: [
      {
        displayName: 'Gemini',
        buckets: [
          { bucketId: 'daily', remainingFraction: 0 },
          { bucketId: 'truthy', remainingFraction: 1 },
        ],
      },
    ],
  };

  const allBucketsView = {
    groups: [
      {
        displayName: 'Gemini',
        buckets: [
          { bucketId: 'daily', remainingFraction: 0 },
          { bucketId: 'off', remainingFraction: 0.5, resetTime: '2026-12-05T00:00:00Z', disabled: true },
          { bucketId: 'truthy', remainingFraction: 1 },
        ],
      },
      { displayName: 'Retired', buckets: [{ bucketId: 'retired', remainingFraction: 0, disabled: true }] },
    ],
  };

  const readView = async (path: string) => {
    const response = await getUsage(email, undefined, path);
    assert.equal(response.status, 200);
    return response.json();
  };

  test('includeDisabled=1 keeps disabled buckets and both views share one cached read', async () => {
    for (const order of [
      ['/usage', allBuckets, '/usage?includeDisabled=true', '/usage'],
      [allBuckets, '/usage', allBuckets],
    ]) {
      expireCache();
      await fixture('elitman', { stdout: envelope(mixedGroups) });
      const before = (await usageLog('elitman')).length;
      for (const path of order) {
        assert.deepEqual(await readView(path), path === '/usage' ? defaultView : allBucketsView);
      }
      assert.equal((await usageLog('elitman')).length, before + 1);
    }
  });

  test('concurrent default and includeDisabled requests share one in-flight read', async () => {
    expireCache();
    await fixture('elitman', { stdout: envelope(mixedGroups) });
    const hold = join(usageDir, 'elitman', 'usage.hold');
    await writeFile(hold, '');
    const before = (await usageLog('elitman')).length;
    const arrived = usageRequestsArrive(2);
    const views = Promise.all([readView('/usage'), readView(allBuckets)]);
    await arrived;
    await rm(hold);
    assert.deepEqual(await views, [defaultView, allBucketsView]);
    assert.equal((await usageLog('elitman')).length, before + 1);
  });

  test('a disabled bucket without remaining_fraction does not break either usage view', async () => {
    expireCache();
    await fixture('elitman', {
      stdout: envelope([
        { name: 'Gemini', buckets: [{ id: 'daily', remaining_fraction: 0.3 }, { id: 'off', disabled: true }] },
      ]),
    });
    assert.deepEqual(await readView('/usage'), {
      groups: [{ displayName: 'Gemini', buckets: [{ bucketId: 'daily', remainingFraction: 0.3 }] }],
    });
    assert.deepEqual(await readView(allBuckets), {
      groups: [
        {
          displayName: 'Gemini',
          buckets: [
            { bucketId: 'daily', remainingFraction: 0.3 },
            { bucketId: 'off', disabled: true },
          ],
        },
      ],
    });
  });

  const postImage = (text: string) =>
    fetch(`http://127.0.0.1:${usagePool.port}/v1beta/models/gemini-nano-banana-2.1:generateContent`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-agy-account': other },
      body: JSON.stringify(user({ text })),
    });

  const weeklyGroups = (gemini: number, thirdParty: number) => [
    {
      name: 'Gemini',
      buckets: [
        { id: 'gemini-weekly', remaining_fraction: gemini, reset_time: '2026-12-08T06:04:26Z' },
        { id: 'gemini-5h', remaining_fraction: 1, disabled: true },
      ],
    },
    { name: 'Third party', buckets: [{ id: '3p-weekly', remaining_fraction: thirdParty, reset_time: '2026-12-06T00:00:00Z' }] },
  ];

  test('maps an image with no output to 429 when a Gemini usage bucket is exhausted', async () => {
    clock = Date.parse('2026-12-05T09:10:42Z');
    await fixture('helium', { stdout: envelope(weeklyGroups(0, 1)) });
    const response = await postImage('CANTGEN');
    assert.equal(response.status, 429);
    assert.equal(response.headers.get('retry-after'), '248024');
    const { error } = await response.json();
    assert.equal(error.status, 'RESOURCE_EXHAUSTED');
    assert.deepEqual(error.details, [{ '@type': 'type.googleapis.com/google.rpc.RetryInfo', retryDelay: '248024s' }]);
  });

  test('keeps 502 when only a non-Gemini usage bucket is exhausted', async () => {
    expireCache();
    await fixture('helium', { stdout: envelope(weeklyGroups(0.5, 0)) });
    const response = await postImage('CANTGEN');
    assert.equal(response.status, 502);
    assert.match((await response.json()).error.message, /^generate_image produced no image: stopReason=end_turn\n/u);
  });

  const postText = (text: string) =>
    fetch(`http://127.0.0.1:${usagePool.port}/v1beta/models/gemini-4-neon:generateContent`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-agy-account': other },
      body: JSON.stringify(user({ text })),
    });

  test('takes the retry delay of a delay-free in-band quota notice from an exhausted Gemini bucket', async () => {
    clock = Date.parse('2026-12-06T09:10:42Z');
    await fixture('helium', { stdout: envelope(weeklyGroups(0, 1)) });
    const response = await postText('INBANDBARE');
    assert.equal(await quotaReply(response, '161624', [retryInfo('161624s')]), '⚠ Individual quota reached.');
  });

  test('returns 429 without a retry delay for a delay-free in-band quota notice when usage gives none', async () => {
    for (const value of [{ stdout: envelope(weeklyGroups(0.5, 0)) }, { code: 1, stderr: 'down' }]) {
      expireCache();
      await fixture('helium', value);
      await quotaReply(await postText('INBANDBARE'), null, []);
    }
  });

  test('keeps IMAGE_SAFETY with HTTP 200 when a Gemini usage bucket is exhausted', async () => {
    expireCache();
    await fixture('helium', { stdout: envelope(weeklyGroups(0, 1)) });
    const response = await postImage('REFUSE');
    assert.equal(response.status, 200);
    assert.equal((await response.json()).candidates[0].finishReason, 'IMAGE_SAFETY');
  });
});
