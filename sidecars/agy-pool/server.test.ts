import assert from 'node:assert/strict';
import { mkdtemp, readFile } from 'node:fs/promises';
import { request } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { startPool } from './server.ts';

const email = 'elitman@example.com';
let profilesDir = '';
let pool: Awaited<ReturnType<typeof startPool>>;

before(async () => {
  profilesDir = await mkdtemp(join(tmpdir(), 'agy-pool-'));
  pool = await startPool({
    host: '127.0.0.1',
    port: 0,
    bin: fileURLToPath(new URL('./fake-acp.mjs', import.meta.url)),
    profilesDir,
    accounts: new Map([[email, 'elitman']]),
  });
  await pool.workers.get(email)?.ready;
});

after(() => pool.close());

type Logged = { pid: number; method?: string; params?: { sessionId?: string; prompt?: unknown[] } };

async function logged(): Promise<Logged[]> {
  const text = await readFile(join(profilesDir, 'elitman', 'acp.log'), 'utf8');
  return text
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line) as Logged);
}

async function eventually(check: (entries: Logged[]) => boolean) {
  for (let attempt = 0; attempt < 100; attempt += 1) {
    const entries = await logged();
    if (check(entries)) return entries;
    await new Promise((resolve) => setImmediate(resolve));
  }
  assert.fail('the fake ACP log never reached the expected state');
}

function post(model: string, action: string, body: object) {
  return fetch(`http://127.0.0.1:${pool.port}/v1beta/models/${model}:${action}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'x-agy-account': email },
    body: JSON.stringify(body),
  });
}

const user = (...parts: object[]) => ({ contents: [{ role: 'user', parts }] });

test('reuses one warm ACP process across sessions', async () => {
  for (let index = 0; index < 2; index += 1) {
    const response = await post('gemini-4-hydrogen', 'generateContent', user({ text: 'hi' }));
    assert.equal(response.status, 200);
    const body = await response.json();
    assert.equal(body.candidates[0].content.parts[0].text, 'Hello world');
    assert.equal(body.modelVersion, 'gemini-4-hydrogen-low');
  }
  const entries = await eventually(
    (all) => all.filter((entry) => entry.method === 'session/close').length >= 2,
  );
  assert.equal(entries.filter((entry) => entry.method === 'initialize').length, 1);
  assert.equal(new Set(entries.map((entry) => entry.pid)).size, 1);
  assert.equal(entries.filter((entry) => entry.method === 'session/new').length, 2);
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

test('maps an ACP quota error to 429 with Retry-After', async () => {
  const response = await post('gemini-4-hydrogen-medium', 'generateContent', user({ text: 'QUOTA' }));
  assert.equal(response.status, 429);
  assert.equal(response.headers.get('retry-after'), '42');
  assert.equal((await response.json()).error.status, 'RESOURCE_EXHAUSTED');
});

test('sends session/cancel when the client disconnects mid-stream', async () => {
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
  const entries = await eventually((all) => all.some((entry) => entry.method === 'session/cancel'));
  const cancelled = entries.find((entry) => entry.method === 'session/cancel')?.params?.sessionId;
  await eventually((all) =>
    all.some((entry) => entry.method === 'session/close' && entry.params?.sessionId === cancelled),
  );
});
