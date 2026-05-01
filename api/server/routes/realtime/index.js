const express = require('express');
const fetch = require('node-fetch');
const { isEnabled } = require('@librechat/api');
const { logger } = require('@librechat/data-schemas');
const requireJwtAuth = require('~/server/middleware/requireJwtAuth');

const router = express.Router();

const realtimeEnabled = () => isEnabled(process.env.ENABLE_REALTIME_VOICE_VIDEO);

const brokerBaseUrl = () => process.env.REALTIME_BROKER_URL || 'http://realtime-broker:8091';

function brokerHeaders(req) {
  return {
    'content-type': 'application/json',
    'x-librechat-user-id': req.user?.id ? String(req.user.id) : '',
    'x-librechat-user-role': req.user?.role ? String(req.user.role) : '',
    'x-librechat-conversation-id': req.body?.conversationId ? String(req.body.conversationId) : '',
  };
}

async function proxyJson(req, res, method, path, body) {
  if (!realtimeEnabled()) {
    return res.status(404).json({ message: 'realtime_voice_video_disabled' });
  }

  const response = await fetch(`${brokerBaseUrl()}${path}`, {
    method,
    headers: {
      'content-type': 'application/json',
      'x-librechat-user-id': req.user?.id ? String(req.user.id) : '',
      'x-librechat-user-role': req.user?.role ? String(req.user.role) : '',
      'x-librechat-conversation-id': req.body?.conversationId
        ? String(req.body.conversationId)
        : '',
    },
    body: body ? JSON.stringify(body) : undefined,
  });

  const payload = await response.json();
  return res.status(response.status).json(payload);
}

router.use(requireJwtAuth);

router.get('/config', (_req, res) => {
  return res.status(200).json({
    enabled: realtimeEnabled(),
    brokerUrl: brokerBaseUrl(),
    livekitUrl: process.env.LIVEKIT_PUBLIC_WS_URL || 'ws://127.0.0.1:7880',
    workerMode: process.env.REALTIME_WORKER_MODE || 'livekit',
    allowVideo: isEnabled(process.env.REALTIME_ALLOW_VIDEO),
  });
});

router.post('/sessions', async (req, res) => {
  try {
    return await proxyJson(req, res, 'POST', '/sessions', {
      ...req.body ?? {},
      accessToken: req.headers.authorization,
    });
  } catch (error) {
    logger.error('[realtime] failed to create session:', error);
    return res.status(500).json({ message: error.message });
  }
});

router.get('/sessions/:sessionId', async (req, res) => {
  try {
    if (!realtimeEnabled()) {
      return res.status(404).json({ message: 'realtime_voice_video_disabled' });
    }
    const response = await fetch(`${brokerBaseUrl()}/sessions/${req.params.sessionId}`, {
      headers: brokerHeaders(req),
    });
    const payload = await response.json();
    return res.status(response.status).json(payload);
  } catch (error) {
    logger.error('[realtime] failed to fetch session:', error);
    return res.status(500).json({ message: error.message });
  }
});

router.get('/sessions/:sessionId/events', async (req, res) => {
  try {
    if (!realtimeEnabled()) {
      return res.status(404).json({ message: 'realtime_voice_video_disabled' });
    }

    const response = await fetch(`${brokerBaseUrl()}/sessions/${req.params.sessionId}/events`, {
      headers: {
        accept: 'text/event-stream',
        'x-librechat-user-id': req.user?.id ? String(req.user.id) : '',
        'x-librechat-user-role': req.user?.role ? String(req.user.role) : '',
      },
    });

    if (!response.ok || !response.body) {
      const payload = await response.json();
      return res.status(response.status).json(payload);
    }

    res.status(response.status);
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache, no-transform');
    res.setHeader('Connection', 'keep-alive');
    response.body.pipe(res);
  } catch (error) {
    logger.error('[realtime] failed to stream events:', error);
    return res.status(500).json({ message: error.message });
  }
});

router.post('/sessions/:sessionId/heartbeat', async (req, res) => {
  try {
    return await proxyJson(req, res, 'POST', `/sessions/${req.params.sessionId}/heartbeat`, {
      ...req.body,
    });
  } catch (error) {
    logger.error('[realtime] failed heartbeat:', error);
    return res.status(500).json({ message: error.message });
  }
});

router.post('/sessions/:sessionId/end', async (req, res) => {
  try {
    return await proxyJson(req, res, 'POST', `/sessions/${req.params.sessionId}/end`, {
      ...req.body,
    });
  } catch (error) {
    logger.error('[realtime] failed to end session:', error);
    return res.status(500).json({ message: error.message });
  }
});

router.post('/sessions/:sessionId/persist', async (req, res) => {
  try {
    return await proxyJson(req, res, 'POST', `/sessions/${req.params.sessionId}/persist`, {});
  } catch (error) {
    logger.error('[realtime] failed to persist session:', error);
    return res.status(500).json({ message: error.message });
  }
});

module.exports = router;
