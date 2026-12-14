#!/usr/bin/env node
import { randomUUID } from 'node:crypto';
import { appendFileSync, existsSync, mkdirSync, readFileSync, rmSync, symlinkSync, watch, writeFileSync } from 'node:fs';
import { basename, join } from 'node:path';
import { createInterface } from 'node:readline';

const log = join(process.env.HOME, 'acp.log');
const profile = basename(process.env.HOME);
const prompts = new Map();
const alwaysBad = new Set();
const quotaOnRepair = new Set();
const tuples = new Map();
const waiting = new Map();
const usage = { inputTokens: 10, outputTokens: 5, thoughtTokens: 1, totalTokens: 15 };
const agent = process.argv[process.argv.indexOf('--agent') + 1];
const permissions = new Map();
const png = Buffer.from(
  'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==',
  'base64',
);
const jpeg = Buffer.from([0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, 0x4a, 0x46, 0x49, 0x46, 0xff, 0xd9]);

const quotaFailure = {
  '@type': 'type.googleapis.com/google.rpc.QuotaFailure',
  violations: [
    {
      quotaMetric: 'generativelanguage.googleapis.com/generate_content_requests',
      quotaId: 'GenerateRequestsPerDayPerProjectPerModel',
    },
  ],
};

const write = (message) => process.stdout.write(`${JSON.stringify({ jsonrpc: '2.0', ...message })}\n`);
const update = (sessionId, value) => write({ method: 'session/update', params: { sessionId, update: value } });
const chunk = (sessionId, text) => update(sessionId, { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } });

function permission(sessionId, name, toolCall = { title: name, name }, once = true) {
  const id = `${sessionId}:${name}`;
  write({
    id,
    method: 'session/request_permission',
    params: {
      sessionId,
      toolCall: { toolCallId: id, ...toolCall },
      options: [
        { optionId: 'allow-always', kind: 'allow_always', name: 'Always allow' },
        ...(once ? [{ optionId: 'allow-once', kind: 'allow_once', name: 'Allow' }] : []),
        { optionId: 'reject-always', kind: 'reject_always', name: 'Always reject' },
        { optionId: 'reject-once', kind: 'reject_once', name: 'Reject' },
      ],
    },
  });
  return new Promise((resolve) => permissions.set(id, resolve)).then(
    (result) => result?.outcome?.optionId === 'allow-once',
  );
}

const tool = (sessionId, status, text, extra = {}) =>
  write({
    method: 'session/update',
    params: {
      sessionId,
      update: {
        sessionUpdate: status === 'pending' ? 'tool_call' : 'tool_call_update',
        toolCallId: `${sessionId}:generate_image`,
        name: 'generate_image',
        status,
        content: text === undefined ? [] : [{ type: 'content', content: { type: 'text', text } }],
        ...extra,
      },
    },
  });

async function imageTurn(id, sessionId, text) {
  const done = (stopReason = 'end_turn') => write({ id, result: { stopReason, usage } });
  const args = JSON.parse(text.slice(text.indexOf('{')));
  if (text.includes('NOTEQUOTA')) {
    update(sessionId, { sessionUpdate: 'usage_update', used: 0, size: 1048576 });
    chunk(
      sessionId,
      '\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 56h53m44s.\n',
    );
    return done();
  }
  if (text.includes('UPDATEQUOTA')) {
    update(sessionId, {
      sessionUpdate: 'error',
      error: {
        code: 429,
        status: 'RESOURCE_EXHAUSTED',
        details: [quotaFailure, { '@type': 'type.googleapis.com/google.rpc.RetryInfo', retryDelay: '9s' }],
      },
    });
    return done();
  }
  if (text.includes('NOTESONLY')) {
    update(sessionId, { sessionUpdate: 'session_info_update', title: 'Quota exhausted lighthouse' });
    update(sessionId, { sessionUpdate: 'user_message_chunk', content: { type: 'text', text } });
    chunk(sessionId, '  I could not make the image.  ');
    return done();
  }
  if (text.includes('PERMIT')) await permission(sessionId, 'run_command');
  if (text.includes('MISNAMED')) {
    await permission(sessionId, 'misnamed', { name: 'run_command', title: 'Call generate_image' });
  }
  const imageCall = text.includes('TITLEONLY') ? { title: 'Call generate_image' } : undefined;
  if (!(await permission(sessionId, 'generate_image', imageCall))) {
    tool(sessionId, 'failed', 'permission denied');
    return done();
  }
  tool(sessionId, 'pending', undefined, { rawInput: args });
  const brain = join(process.env.HOME, '.gemini', 'antigravity-cli', 'brain', sessionId);
  if (text.includes('REFUSE')) {
    tool(sessionId, 'failed', 'The image was blocked by the safety policy.');
    return done();
  }
  if (text.includes('SANDBOXPOLICY')) {
    tool(sessionId, 'failed', 'blocked by sandbox policy');
    return done();
  }
  if (text.includes('SANDBOX')) {
    tool(sessionId, 'failed', 'workspace access blocked by the sandbox: permission denied');
    return done();
  }
  if (text.includes('CANTGEN')) {
    tool(sessionId, 'failed', 'I cannot generate the image right now');
    return done();
  }
  if (text.includes('STOPREFUSAL')) {
    tool(sessionId, 'failed', 'generate_image failed');
    return done('refusal');
  }
  if (text.includes('RAWQUOTA')) {
    tool(sessionId, 'failed', 'generate_image failed', {
      rawOutput: {
        error: {
          code: 429,
          status: 'RESOURCE_EXHAUSTED',
          details: [quotaFailure, { '@type': 'type.googleapis.com/google.rpc.RetryInfo', retryDelay: '42s' }],
        },
      },
    });
    return done();
  }
  if (text.includes('TEXTQUOTA')) {
    const payload = { error: { details: [quotaFailure, { '@type': 'type.googleapis.com/google.rpc.RetryInfo', retryDelay: '7s' }] } };
    tool(sessionId, 'failed', `generate_image failed: ${JSON.stringify(payload)} (see logs)`);
    return done();
  }
  if (text.includes('IMAGEQUOTA')) {
    tool(sessionId, 'failed', 'RESOURCE_EXHAUSTED: quota exhausted, retry in 42s');
    return done();
  }
  if ((args.image_paths ?? []).some((path) => !existsSync(path))) {
    tool(sessionId, 'failed', 'image_paths not found');
    return done();
  }
  if (text.includes('ESCAPE')) {
    const outside = join(process.env.HOME, 'outside.png');
    writeFileSync(outside, png);
    symlinkSync(outside, join(brain, `${args.image_name}_1.png`));
    tool(sessionId, 'completed', `Generated image is saved at ${join(brain, '..', '..', '..', '..', 'outside.png')}`);
    return done();
  }
  if (text.includes('LINKEDSESSION')) {
    const outside = join(process.env.HOME, `outside-${sessionId}`);
    mkdirSync(outside, { recursive: true });
    const path = join(outside, `${args.image_name}_1.png`);
    writeFileSync(path, png);
    rmSync(brain, { recursive: true, force: true });
    symlinkSync(outside, brain);
    tool(sessionId, 'completed', `Generated image is saved at ${join(brain, `${args.image_name}_1.png`)}`);
    return done();
  }
  if (text.includes('DIRIMAGE')) {
    mkdirSync(join(brain, `${args.image_name}_0.png`));
    writeFileSync(join(brain, 'other.png'), png);
    tool(sessionId, 'completed', 'done');
    return done();
  }
  const extension = text.includes('JPEG') ? 'jpg' : 'png';
  const path = join(brain, `${args.image_name}_${Date.now()}.${extension}`);
  writeFileSync(path, extension === 'jpg' ? jpeg : png);
  tool(sessionId, 'completed', text.includes('NOPATH') ? 'done' : `Generated image is saved at ${path}`);
  chunk(sessionId, 'Done.');
  done();
}

const sessions = new Map();

async function mcp(server, method, params = {}) {
  const id = method.startsWith('notifications/') ? undefined : randomUUID();
  const response = await fetch(server.url, {
    method: 'POST',
    headers: { 'content-type': 'application/json', accept: 'application/json, text/event-stream' },
    body: JSON.stringify({ jsonrpc: '2.0', id, method, params }),
  });
  if (response.status === 202 && id === undefined) return;
  if (!response.ok) throw new Error('MCP HTTP ' + response.status);
  const reply = await response.json();
  if (reply.error) appendFileSync(log, JSON.stringify({ mcpError: reply.error }) + '\n');
  if (reply.id !== id || reply.error) throw new Error(reply.error?.message ?? 'wrong MCP id');
  return reply.result;
}

async function connect({ cwd, mcpServers }, sessionId) {
  const [server] = mcpServers;
  if (!server) return;
  const info = await mcp(server, 'initialize', { protocolVersion: '2025-03-26' });
  if (info.serverInfo.name !== server.name || !info.capabilities.tools) throw new Error('invalid MCP server');
  await mcp(server, 'notifications/initialized');
  await mcp(server, 'ping');
  const { tools } = await mcp(server, 'tools/list');
  const hooks = JSON.parse(readFileSync(join(cwd, '.agents', 'hooks.json'), 'utf8'));
  const terminate = hooks.stop.PostInvocation.some(({ command }) =>
    command.includes('"terminationBehavior":"terminate"'),
  );
  sessions.set(sessionId, { server, tools, terminate });
  appendFileSync(log, JSON.stringify({ sessionId, tools }) + '\n');
}

async function toolTurn(id, sessionId, plan) {
  const { server, tools, terminate } = sessions.get(sessionId);
  const fullName = (index) => 'mcp_' + server.name + '_' + tools[index].name;
  if (plan.probePermissions) {
    const name = fullName(0);
    for (const other of ['manage_task', 'list_resources', 'read_resource', 'run_command', name + '_extra']) {
      await permission(sessionId, other, { name: other, title: name });
    }
    await permission(sessionId, 'title', { title: name });
    await permission(randomUUID(), 'unknown', { name });
    await permission(sessionId, 'persistent', { name }, false);
    for (const [otherId] of sessions) {
      if (otherId !== sessionId) await permission(otherId, 'foreign', { name });
    }
  }
  if (plan.text) chunk(sessionId, plan.text);
  const pending = [];
  for (const [i, [index, args]] of (plan.calls ?? []).entries()) {
    const name = fullName(index);
    const toolCallId = sessionId + ':' + i;
    const toolCall = { name, toolCallId, rawInput: args, title: name };
    update(sessionId, { sessionUpdate: 'tool_call', status: 'pending', ...toolCall });
    if (await permission(sessionId, String(i), toolCall)) pending.push({ toolCallId, index, args });
  }
  if (plan.reverse) pending.reverse();
  for (const { toolCallId, index, args } of pending) {
    const result = await mcp(server, 'tools/call', { name: tools[index].name, arguments: args });
    if (result.content[0].text !== 'OK') throw new Error('unexpected MCP result');
    update(sessionId, { sessionUpdate: 'tool_call_update', toolCallId, status: 'completed' });
  }
  if (!terminate) chunk(sessionId, 'unexpected second invocation');
  write({ id, result: { stopReason: plan.stopReason ?? 'end_turn', usage } });
}

function prompt(id, { sessionId, prompt: blocks }) {
  const count = (prompts.get(sessionId) ?? 0) + 1;
  prompts.set(sessionId, count);
  const text = blocks.filter((block) => block.type === 'text').map((block) => block.text).join('\n');
  const image = blocks.find((block) => block.type === 'image');
  if (agent === 'wandermuse-image') return void imageTurn(id, sessionId, text);
  if (text.includes('THINK') || text.startsWith('MCP ')) {
    update(sessionId, { sessionUpdate: 'agent_thought_chunk', content: { type: 'text', text: 'thinking STOP' } });
  }
  if (text.startsWith('MCP ')) {
    toolTurn(id, sessionId, JSON.parse(text.slice(4))).catch((error) => write({ id, error: { message: error.message } }));
    return;
  }
  if (text.includes('BADALWAYS')) alwaysBad.add(sessionId);
  if (text.includes('INBANDREPAIR')) quotaOnRepair.add(sessionId);
  if (text.includes('TUPLE')) tuples.set(sessionId, text.includes('TUPLEBAD'));
  const done = () => write({ id, result: { stopReason: 'end_turn', usage } });
  const unmetered = () => write({ id, result: { stopReason: 'end_turn' } });
  const notice = '⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 72h45m33s.\n';
  const quotaError = {
    sessionUpdate: 'error',
    error: {
      code: 429,
      status: 'RESOURCE_EXHAUSTED',
      details: [quotaFailure, { '@type': 'type.googleapis.com/google.rpc.RetryInfo', retryDelay: '9s' }],
    },
  };
  if (text.includes('TOOLBOX')) {
    chunk(sessionId, '⚠ agent executor error: toolbox ' + sessions.get(sessionId)?.server.url);
    unmetered();
  } else if (text.includes('SESSIONERROR')) {
    update(sessionId, { sessionUpdate: 'error', error: { message: 'toolbox construction failed' } });
    done();
  } else if (text.includes('INBANDSPLIT')) {
    update(sessionId, { sessionUpdate: 'usage_update', used: 0, size: 1048576 });
    chunk(sessionId, '\n');
    chunk(sessionId, notice.slice(0, 16));
    chunk(sessionId, notice.slice(16));
    unmetered();
  } else if (text.includes('INBANDBARE')) {
    chunk(sessionId, '\n⚠ Individual quota reached.\n');
    unmetered();
  } else if (quotaOnRepair.has(sessionId)) {
    chunk(sessionId, count === 1 ? 'not json' : `\n${notice}`);
    if (count === 1) done();
    else unmetered();
  } else if (text.includes('INBAND')) {
    update(sessionId, { sessionUpdate: 'usage_update', used: 0, size: 1048576 });
    chunk(sessionId, `\n${notice}`);
    unmetered();
  } else if (text.includes('ERRORUPDATE')) {
    update(sessionId, quotaError);
    done();
  } else if (text.includes('LATEERROR')) {
    chunk(sessionId, 'Hello');
    update(sessionId, quotaError);
    chunk(sessionId, ' world');
    done();
  } else if (text.includes('WARNONLY')) {
    chunk(sessionId, '⚠ Be careful');
    unmetered();
  } else if (text.includes('WARNMETERED')) {
    chunk(sessionId, '⚠ Individual quota reached.');
    done();
  } else if (text.includes('MENTIONJSON')) {
    chunk(sessionId, '{"name": "quota 429 RESOURCE_EXHAUSTED"}');
    unmetered();
  } else if (text.includes('MENTIONS')) {
    chunk(sessionId, 'Your quota is fine: no 429 or RESOURCE_EXHAUSTED here.');
    unmetered();
  } else if (text.includes('QUOTARESET')) {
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

async function usageCommand() {
  const hold = join(process.env.HOME, 'usage.hold');
  appendFileSync(
    join(process.env.HOME, 'usage.log'),
    `${JSON.stringify({
      args: process.argv.slice(2),
      cwd: process.cwd(),
      home: process.env.HOME,
      tokenStorage: process.env.AGY_CLI_FORCE_FILE_TOKEN_STORAGE,
      acpStorage: process.env.AGY_ACP_FORCE_FILE_STORAGE,
    })}\n`,
  );
  await new Promise((resolve) => {
    const release = () => {
      if (existsSync(hold)) return;
      watcher.close();
      resolve();
    };
    const watcher = watch(process.env.HOME, release);
    release();
  });
  const fixture = JSON.parse(readFileSync(join(process.env.HOME, 'usage.json'), 'utf8'));
  process.stdout.write(fixture.stdout ?? '');
  process.stderr.write(fixture.stderr ?? '');
  process.exitCode = fixture.code ?? 0;
}

if (process.argv[2] === 'usage') await usageCommand();
else createInterface({ input: process.stdin }).on('line', (line) => {
  const message = JSON.parse(line);
  appendFileSync(log, `${JSON.stringify({ pid: process.pid, ...message }, (key, value) => key === 'url' ? '[redacted]' : value)}\n`);
  const { id, method, params } = message;
  if (method === undefined && permissions.has(id)) {
    permissions.get(id)(message.result);
    permissions.delete(id);
  } else if (method === 'initialize') write({ id, result: { protocolVersion: 1 } });
  else if (method === 'session/new') {
    const sessionId = randomUUID();
    const appData = join(process.env.HOME, '.gemini', 'antigravity-cli');
    mkdirSync(join(appData, 'conversations'), { recursive: true });
    mkdirSync(join(appData, 'brain', sessionId), { recursive: true });
    writeFileSync(join(appData, 'conversations', `${sessionId}.db`), '');
    connect(params, sessionId).then(
      () => write({ id, result: { sessionId } }),
      (error) => write({ id, error: { message: error.message } }),
    );
  }
  else if (method === 'session/set_model' || method === 'session/close') {
    if (method === 'session/close') sessions.delete(params.sessionId);
    write({ id, result: {} });
  }
  else if (method === 'session/prompt') prompt(id, params);
  else if (method === 'session/cancel' && waiting.has(params.sessionId)) {
    write({ id: waiting.get(params.sessionId), result: { stopReason: 'cancelled', usage } });
    waiting.delete(params.sessionId);
  }
});
