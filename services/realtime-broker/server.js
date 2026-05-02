const http = require('node:http');
const { randomUUID } = require('node:crypto');
const { AccessToken } = require('livekit-server-sdk');

const PORT = parseInt(process.env.PORT || '8091', 10);
const DEFAULT_WORKER_MODE = process.env.REALTIME_WORKER_MODE || 'livekit';
const DEFAULT_ALLOW_VIDEO = String(process.env.REALTIME_ALLOW_VIDEO || 'true') === 'true';
const LIVEKIT_API_KEY = process.env.LIVEKIT_API_KEY || 'devkey';
const LIVEKIT_API_SECRET = process.env.LIVEKIT_API_SECRET || 'secret';
const LIVEKIT_WS_URL = process.env.LIVEKIT_WS_URL || 'ws://livekit:7880';
const LIVEKIT_PUBLIC_WS_URL =
  process.env.LIVEKIT_PUBLIC_WS_URL || 'ws://127.0.0.1:7880';
const WORKER_URL = process.env.REALTIME_WORKER_URL || 'http://realtime-worker:8092';

function log(event, fields = {}) {
  console.log(JSON.stringify({ ts: now(), service: 'realtime-broker', event, ...fields }));
}

async function notifyWorker(session) {
  if (!WORKER_URL) {
    return;
  }
  try {
    log('worker.notify.start', {
      sessionId: session.sessionId,
      attemptId: session.attemptId,
      roomName: session.roomName,
    });
    const res = await fetch(`${WORKER_URL}/sessions/join`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        sessionId: session.sessionId,
        livekitWsUrl: session.livekitWsUrl,
        roomName: session.roomName,
      }),
    });
    if (res.ok) {
      log('worker.notify.success', {
        sessionId: session.sessionId,
        attemptId: session.attemptId,
        roomName: session.roomName,
        status: res.status,
      });
    } else {
      log('worker.notify.failed', {
        sessionId: session.sessionId,
        attemptId: session.attemptId,
        roomName: session.roomName,
        status: res.status,
      });
    }
  } catch (e) {
    log('worker.notify.error', {
      sessionId: session.sessionId,
      attemptId: session.attemptId,
      roomName: session.roomName,
      error: e.message,
    });
  }
}

/** @type {Map<string, any>} */
const sessions = new Map();
/** @type {Map<string, Set<import('node:http').ServerResponse>>} */
const listeners = new Map();

function now() {
  return new Date().toISOString();
}

function makeSessionId() {
  return `rvv_${randomUUID().slice(0, 12)}`;
}

function makeEvent(type, fields = {}) {
  return {
    id: randomUUID(),
    type,
    createdAt: now(),
    ...fields,
  };
}

async function buildJoinToken({ roomName, identity, metadata, grants }) {
  const token = new AccessToken(LIVEKIT_API_KEY, LIVEKIT_API_SECRET, {
    identity,
    ttl: '30m',
  });
  token.addGrant({
    roomJoin: true,
    room: roomName,
    ...grants,
  });
  if (metadata) {
    token.metadata = JSON.stringify(metadata);
  }
  return await token.toJwt();
}

function emit(session, event) {
  session.events.push(event);
  session.updatedAt = now();

  const set = listeners.get(session.sessionId);
  if (!set) {
    return;
  }

  const payload = `event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`;
  for (const res of set) {
    res.write(payload);
  }
}

function toPublicSession(session) {
  return {
    sessionId: session.sessionId,
    attemptId: session.attemptId,
    conversationId: session.conversationId,
    agentId: session.agentId ?? null,
    status: session.status,
    roomName: session.roomName,
    joinUrl: session.joinUrl,
    token: session.token,
    livekitUrl: session.livekitUrl,
    allowVideo: session.allowVideo,
    workerMode: session.workerMode,
    metadata: session.metadata,
    events: session.events,
    createdAt: session.createdAt,
    updatedAt: session.updatedAt,
    lastHeartbeatAt: session.lastHeartbeatAt,
  };
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on('data', (chunk) => chunks.push(chunk));
    req.on('end', () => {
      if (!chunks.length) {
        resolve({});
        return;
      }
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString('utf8')));
      } catch (error) {
        reject(error);
      }
    });
    req.on('error', reject);
  });
}

function sendJson(res, status, body) {
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(JSON.stringify(body));
}

function ensureSession(sessionId) {
  const session = sessions.get(sessionId);
  return session || null;
}

function scheduleDemoEvents(session) {
  session.timers = [];
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
  const { pathname } = url;
  const method = req.method || 'GET';

  if (method === 'GET' && pathname === '/healthz') {
    return sendJson(res, 200, { status: 'ok', service: 'realtime-broker' });
  }

  if (method === 'GET' && pathname === '/config') {
    return sendJson(res, 200, {
      enabled: true,
      workerMode: DEFAULT_WORKER_MODE,
      allowVideo: DEFAULT_ALLOW_VIDEO,
      brokerUrl: `http://realtime-broker:${PORT}`,
      livekitUrl: LIVEKIT_PUBLIC_WS_URL,
    });
  }

  if (method === 'GET' && pathname === '/sessions/active') {
    const activeSessions = [];
    for (const session of sessions.values()) {
      if (session.status === 'active') {
        activeSessions.push(toPublicSession(session));
      }
    }
    return sendJson(res, 200, activeSessions);
  }

  if (method === 'POST' && pathname === '/sessions') {
    try {
      const body = await readBody(req);
      const sessionId = makeSessionId();
      const roomName = body.roomName || `room_${sessionId}`;
      const metadata = body.metadata || {};
      const attemptId = body.attemptId || metadata.attemptId || sessionId;
      const agentId = body.agentId || metadata.agentId || metadata.agent_id || null;
      log('session.create.start', {
        sessionId,
        attemptId,
        roomName,
        conversationId: body.conversationId || null,
        agentId,
        allowVideo: body.allowVideo ?? DEFAULT_ALLOW_VIDEO,
        mode: body.mode || DEFAULT_WORKER_MODE,
      });

      const browserToken = await buildJoinToken({
        roomName,
        identity: body.identity || `participant_${sessionId}`,
        metadata: { ...metadata, attemptId },
        grants: {
          canPublish: true,
          canSubscribe: true,
          canPublishData: true,
        },
      });

      const workerToken = await buildJoinToken({
        roomName,
        identity: `worker_${sessionId}`,
        metadata: { role: 'worker', attemptId },
        grants: {
          canPublish: true,
          canSubscribe: true,
          canPublishData: true,
        },
      });

      const session = {
        sessionId,
        attemptId,
        conversationId: body.conversationId,
        agentId,
        metadata,
        accessToken: body.accessToken || null,
        status: 'created',
        roomName,
        joinUrl: LIVEKIT_PUBLIC_WS_URL,
        token: body.token || browserToken,
        workerToken,
        allowVideo: body.allowVideo ?? DEFAULT_ALLOW_VIDEO,
        workerMode: body.mode || DEFAULT_WORKER_MODE,
        livekitUrl: LIVEKIT_PUBLIC_WS_URL,
        livekitWsUrl: LIVEKIT_WS_URL,
        events: [
          makeEvent('session_created', {
            role: 'system',
            message: 'Realtime session created.',
          }),
        ],
        createdAt: now(),
        updatedAt: now(),
        lastHeartbeatAt: null,
        timers: [],
      };
      session.status = 'active';
      sessions.set(sessionId, session);
      log('session.create.success', {
        sessionId,
        attemptId,
        roomName,
        conversationId: session.conversationId || null,
        agentId: session.agentId ?? null,
      });
      void notifyWorker(session);
      return sendJson(res, 201, toPublicSession(session));
    } catch (error) {
      return sendJson(res, 400, { message: error.message });
    }
  }

  const sessionMatch = pathname.match(/^\/sessions\/([^/]+)(?:\/(events|heartbeat|end|messages|worker-token|worker-config|worker-events|persist))?$/);
  if (sessionMatch) {
    const sessionId = sessionMatch[1];
    const action = sessionMatch[2];
    const session = ensureSession(sessionId);

    if (!session) {
      return sendJson(res, 404, { message: 'session_not_found' });
    }

    if (method === 'GET' && !action) {
      return sendJson(res, 200, toPublicSession(session));
    }

    if (method === 'GET' && action === 'events') {
      res.writeHead(200, {
        'content-type': 'text/event-stream',
        'cache-control': 'no-cache, no-transform',
        connection: 'keep-alive',
      });
      res.write(`event: snapshot\ndata: ${JSON.stringify({ events: session.events })}\n\n`);

      const set = listeners.get(sessionId) || new Set();
      set.add(res);
      listeners.set(sessionId, set);

      req.on('close', () => {
        const nextSet = listeners.get(sessionId);
        if (nextSet) {
          nextSet.delete(res);
          if (!nextSet.size) {
            listeners.delete(sessionId);
          }
        }
      });
      return;
    }

    if (method === 'GET' && action === 'worker-token') {
      return sendJson(res, 200, { token: session.workerToken });
    }

    if (method === 'GET' && action === 'worker-config') {
      log('worker.config', {
        sessionId,
        attemptId: session.attemptId,
        roomName: session.roomName,
        agentId: session.agentId ?? null,
      });
      return sendJson(res, 200, {
        accessToken: session.accessToken,
        conversationId: session.conversationId,
        apiUrl: process.env.LIBRECHAT_API_URL || 'http://LibreChat:3080',
        sessionId: session.sessionId,
        roomName: session.roomName,
        livekitWsUrl: session.livekitWsUrl,
        attemptId: session.attemptId,
        agentId: session.agentId ?? null,
      });
    }

    if (method === 'POST' && action === 'heartbeat') {
      const body = await readBody(req);
      const nextAgentId = body.agentId || body.metadata?.agentId || body.metadata?.agent_id || null;
      if (nextAgentId && nextAgentId !== session.agentId) {
        session.agentId = nextAgentId;
        session.metadata = { ...(session.metadata || {}), agentId: nextAgentId };
        log('session.agent.change', {
          sessionId,
          attemptId: session.attemptId,
          roomName: session.roomName,
          agentId: nextAgentId,
        });
      }
      session.lastHeartbeatAt = now();
      log('session.heartbeat', {
        sessionId,
        attemptId: session.attemptId,
        roomName: session.roomName,
        agentId: session.agentId ?? null,
      });
      // Don't emit heartbeat events to avoid transcript noise
      return sendJson(res, 200, toPublicSession(session));
    }

    if (method === 'POST' && action === 'end') {
      try {
        const body = await readBody(req);
        session.status = 'ended';
        session.endedAt = now();
        log('session.end', {
          sessionId,
          attemptId: session.attemptId,
          roomName: session.roomName,
          reason: body.reason || 'Realtime session ended.',
        });
        emit(
          session,
          makeEvent('session_ended', {
            role: 'system',
            message: body.reason || 'Realtime session ended.',
          }),
        );
        for (const timer of session.timers ?? []) {
          clearTimeout(timer);
        }
        return sendJson(res, 200, toPublicSession(session));
      } catch (error) {
        return sendJson(res, 400, { message: error.message });
      }
    }

    if (method === 'POST' && action === 'messages') {
      try {
        const body = await readBody(req);
        const text = typeof body.text === 'string' ? body.text.trim() : '';
        if (!text) {
          return sendJson(res, 400, { message: 'text is required' });
        }
        log('session.message', {
          sessionId,
          attemptId: session.attemptId,
          textLength: text.length,
        });
        emit(session, makeEvent('user_message', { role: 'user', text }));
        setTimeout(() => {
          if (session.status === 'ended') return;
          emit(
            session,
            makeEvent('assistant_message', {
              role: 'assistant',
              text: `Received: "${text}"`,
            }),
          );
        }, 1500);
        return sendJson(res, 201, toPublicSession(session));
      } catch (error) {
        return sendJson(res, 400, { message: error.message });
      }
    }

    if (method === 'POST' && action === 'notify-worker') {
      try {
        void notifyWorker(session);
        return sendJson(res, 200, { notified: true });
      } catch (error) {
        return sendJson(res, 500, { message: error.message });
      }
    }

    if (method === 'POST' && action === 'worker-events') {
      try {
        const body = await readBody(req);
        const { event } = body;
        if (!event) {
          return sendJson(res, 400, { message: 'event is required' });
        }
        if (event.type === 'conversation_created' && typeof event.conversationId === 'string') {
          session.conversationId = event.conversationId;
          session.metadata = {
            ...(session.metadata || {}),
            conversationId: event.conversationId,
          };
        }
        log('worker.event', {
          sessionId,
          attemptId: session.attemptId,
          roomName: session.roomName,
          eventType: event.type || 'unknown',
          conversationId: session.conversationId || null,
        });
        emit(session, event);
        return sendJson(res, 202, { status: 'ok' });
      } catch (error) {
        return sendJson(res, 400, { message: error.message });
      }
    }

    if (method === 'POST' && action === 'persist') {
      try {
        const body = await readBody(req);
        const LIBRECHAT_API_URL = process.env.LIBRECHAT_API_URL || 'http://LibreChat:3080';
        const results = [];
        log('session.persist.start', {
          sessionId,
          attemptId: session.attemptId,
          conversationId: session.conversationId,
        });

        for (const evt of session.events) {
          if (evt.type === 'user_message' || evt.type === 'assistant_message') {
            try {
              const response = await fetch(
                `${LIBRECHAT_API_URL}/api/messages/${session.conversationId}`,
                {
                  method: 'POST',
                  headers: {
                    'content-type': 'application/json',
                    authorization: session.accessToken,
                  },
                  body: JSON.stringify({
                    role: evt.role,
                    content: evt.text,
                    sender: evt.role,
                  }),
                },
              );
              results.push({ eventId: evt.id, status: response.status });
            } catch (err) {
              results.push({ eventId: evt.id, error: err.message });
            }
          }
        }

        session.status = 'persisted';
        log('session.persist.success', {
          sessionId,
          attemptId: session.attemptId,
          conversationId: session.conversationId,
          persistedCount: results.length,
        });
        return sendJson(res, 200, {
          status: 'ok',
          conversationId: session.conversationId,
          results,
        });
      } catch (error) {
        return sendJson(res, 400, { message: error.message });
      }
    }
  }

  return sendJson(res, 404, { message: 'not_found' });
});

server.listen(PORT, '0.0.0.0', () => {
  // eslint-disable-next-line no-console
  console.log(`realtime-broker listening on ${PORT}`);
});
