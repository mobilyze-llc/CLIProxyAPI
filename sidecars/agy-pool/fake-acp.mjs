#!/usr/bin/env node
import { randomUUID } from 'node:crypto';
import { appendFileSync, mkdirSync, writeFileSync } from 'node:fs';
import { basename, join } from 'node:path';
import { createInterface } from 'node:readline';

const log = join(process.env.HOME, 'acp.log');
const profile = basename(process.env.HOME);
const prompts = new Map();
const alwaysBad = new Set();
const tuples = new Map();
const waiting = new Map();
const usage = { inputTokens: 10, outputTokens: 5, thoughtTokens: 1, totalTokens: 15 };

const write = (message) => process.stdout.write(`${JSON.stringify({ jsonrpc: '2.0', ...message })}\n`);
const chunk = (sessionId, text) =>
  write({
    method: 'session/update',
    params: { sessionId, update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } } },
  });

function prompt(id, { sessionId, prompt: blocks }) {
  const count = (prompts.get(sessionId) ?? 0) + 1;
  prompts.set(sessionId, count);
  const text = blocks.filter((block) => block.type === 'text').map((block) => block.text).join('\n');
  const image = blocks.find((block) => block.type === 'image');
  if (text.includes('BADALWAYS')) alwaysBad.add(sessionId);
  if (text.includes('TUPLE')) tuples.set(sessionId, text.includes('TUPLEBAD'));
  const done = () => write({ id, result: { stopReason: 'end_turn', usage } });
  if (text.includes('QUOTARESET')) {
    write({
      id,
      error: {
        code: -32000,
        message: 'RESOURCE_EXHAUSTED: quota exhausted',
        data: {
          details: [
            {
              '@type': 'type.googleapis.com/google.rpc.ErrorInfo',
              reason: 'RATE_LIMIT_EXCEEDED',
              metadata: { quotaResetDelay: '479.417207ms' },
            },
          ],
        },
      },
    });
  } else if (text.includes('QUOTA') && (!text.includes('QUOTA:') || text.includes(`QUOTA:${profile}`))) {
    write({ id, error: { code: -32000, message: 'RESOURCE_EXHAUSTED: quota exhausted, retry in 42s' } });
  } else if (text.includes('MIDFAIL')) {
    chunk(sessionId, 'partial');
    write({ id, error: { code: -32603, message: 'agent crashed' } });
  } else if (text.includes('SLOW')) {
    chunk(sessionId, 'partial');
    waiting.set(sessionId, id);
  } else if (image) {
    chunk(sessionId, `image ${image.mimeType} ${image.data}`);
    done();
  } else if (tuples.has(sessionId)) {
    chunk(sessionId, tuples.get(sessionId) && count === 1 ? '["a", 1, 2]' : '["a", 1]');
    done();
  } else if (alwaysBad.has(sessionId) || (text.includes('BADONCE') && count === 1)) {
    chunk(sessionId, '{"name": 1}');
    done();
  } else if (text.includes('JSON')) {
    chunk(sessionId, '```json\n{"name": "ok", "note": null}\n```');
    done();
  } else {
    chunk(sessionId, 'Hello');
    chunk(sessionId, ' world');
    done();
  }
}

createInterface({ input: process.stdin }).on('line', (line) => {
  const message = JSON.parse(line);
  appendFileSync(log, `${JSON.stringify({ pid: process.pid, ...message })}\n`);
  const { id, method, params } = message;
  if (method === 'initialize') write({ id, result: { protocolVersion: 1 } });
  else if (method === 'session/new') {
    const sessionId = randomUUID();
    const appData = join(process.env.HOME, '.gemini', 'antigravity-cli');
    mkdirSync(join(appData, 'conversations'), { recursive: true });
    mkdirSync(join(appData, 'brain', sessionId), { recursive: true });
    writeFileSync(join(appData, 'conversations', `${sessionId}.db`), '');
    write({ id, result: { sessionId } });
  }
  else if (method === 'session/set_model' || method === 'session/close') write({ id, result: {} });
  else if (method === 'session/prompt') prompt(id, params);
  else if (method === 'session/cancel' && waiting.has(params.sessionId)) {
    write({ id: waiting.get(params.sessionId), result: { stopReason: 'cancelled', usage } });
    waiting.delete(params.sessionId);
  }
});
