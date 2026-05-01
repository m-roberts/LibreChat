import { createServer } from 'node:http';
import crypto from 'node:crypto';

let Room, RoomEvent, Track, TrackKind, AudioStream, AudioSource, LocalAudioTrack, TrackPublishOptions, TrackSource, dispose;
let rtcConnected = false;

try {
  const rtcNode = await import('@livekit/rtc-node');
  Room = rtcNode.Room;
  RoomEvent = rtcNode.RoomEvent;
  Track = rtcNode.Track;
  TrackKind = rtcNode.TrackKind;
  AudioStream = rtcNode.AudioStream;
  AudioSource = rtcNode.AudioSource;
  LocalAudioTrack = rtcNode.LocalAudioTrack;
  TrackPublishOptions = rtcNode.TrackPublishOptions;
  TrackSource = rtcNode.TrackSource;
  dispose = rtcNode.dispose;
  rtcConnected = true;
  console.log('[worker] @livekit/rtc-node loaded successfully');
} catch (e) {
  console.log('[worker] @livekit/rtc-node not available:', e.message);
  console.log('[worker] Running in no-op mode');
}

const PORT = parseInt(process.env.PORT || '8092', 10);
const BROKER_URL = process.env.REALTIME_BROKER_URL || 'http://realtime-broker:8091';
const DEEPGRAM_API_KEY = process.env.DEEPGRAM_API_KEY || '';
const DEEPGRAM_STT_MODEL = process.env.DEEPGRAM_STT_MODEL || 'enhanced';
const DEEPGRAM_TTS_VOICE = process.env.DEEPGRAM_TTS_VOICE || 'aura-2-halo-en';

const activeRooms = new Map();

async function brokerFetch(path, options = {}) {
  const url = `${BROKER_URL}${path}`;
  const res = await fetch(url, {
    headers: { 'content-type': 'application/json', ...(options.headers || {}) },
    ...options,
  });
  if (!res.ok) {
    throw new Error(`Broker ${path} returned ${res.status}`);
  }
  return res;
}

async function getWorkerConfig(sessionId) {
  const res = await brokerFetch(`/sessions/${sessionId}/worker-config`);
  return res.json();
}

async function sendEventToBroker(sessionId, event) {
  try {
    await brokerFetch(`/sessions/${sessionId}/worker-events`, {
      method: 'POST',
      body: JSON.stringify({ event }),
    });
  } catch (e) {
    console.log(`[worker] sendEventToBroker failed: ${e.message}`);
  }
}

function parseSSEEvent(text) {
  let eventType = 'message';
  let data = '';
  const lines = text.split('\n');
  for (const line of lines) {
    if (line.startsWith('event:')) {
      eventType = line.slice(6).trim();
    } else if (line.startsWith('data:')) {
      data = line.slice(5).trim();
    } else if (line === '' && data) {
      try {
        return { eventType, data: JSON.parse(data) };
      } catch {
        return { eventType, data };
      }
    }
  }
  return null;
}

async function* streamSSE(url, accessToken) {
  const res = await fetch(url, {
    headers: {
      authorization: accessToken,
      accept: 'text/event-stream',
    },
  });

  if (!res.ok) {
    throw new Error(`SSE stream failed: ${res.status} ${await res.text()}`);
  }

  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';

  while (true) {
    const { done, value } = await reader.read();
    if (done) break;

    buffer += decoder.decode(value, { stream: true });
    const lines = buffer.split('\n');
    buffer = lines.pop() || '';

    for (const line of lines) {
      if (line.trim()) {
        const parsed = parseSSEEvent(line + '\n');
        if (parsed) {
          yield parsed;
        }
      }
    }
  }
}

async function startDeepgramSTT(onFinal, onInterim, onVad) {
  if (!DEEPGRAM_API_KEY) {
    return null;
  }

  return new Promise((resolve, reject) => {
    const ws = new WebSocket(
      `wss://api.deepgram.com/v1/listen?model=${DEEPGRAM_STT_MODEL}&encoding=linear16&sample_rate=16000&channels=1&interim_results=true&vad_events=true`,
      [],
      {
        headers: {
          Authorization: `Token ${DEEPGRAM_API_KEY}`,
        },
      }
    );

    let resolved = false;
    const resolveOnce = (val) => {
      if (!resolved) {
        resolved = true;
        resolve(val);
      }
    };

    ws.onopen = () => {
      console.log('[worker] Deepgram STT WebSocket connected');
      resolveOnce(ws);
    };

    ws.onmessage = (msg) => {
      try {
        const data = JSON.parse(msg.data);

        if (data.vad) {
          if (data.vad.start === true) { onVad(true, false); }
          if (data.vad.end === true) { onVad(false, true); }
        }

        const transcript = data.channel?.alternatives?.[0]?.transcript;
        const isFinal = data.is_final === true;

        if (transcript && transcript.trim()) {
          if (isFinal) {
            onFinal(transcript.trim());
          } else {
            onInterim(transcript);
          }
        }
      } catch (e) {
        // ignore parse errors
      }
    };

    ws.onerror = (e) => {
      console.log('[worker] Deepgram STT error:', e.message || e);
      resolveOnce(null);
    };

    ws.onclose = () => {
      if (!resolved) {
        resolved = true;
        resolve(null);
      }
    };
  });
}

async function generateTTS(text) {
  if (!DEEPGRAM_API_KEY) {
    return null;
  }

  return new Promise((resolve, reject) => {
    const ws = new WebSocket(
      `wss://api.deepgram.com/v1/speak?model=${DEEPGRAM_TTS_VOICE}&encoding=linear16&sample_rate=16000&channels=1`,
      [],
      {
        headers: {
          Authorization: `Token ${DEEPGRAM_API_KEY}`,
        },
      }
    );

    const chunks = [];
    let resolved = false;

    const resolveOnce = () => {
      if (!resolved) {
        resolved = true;
        ws.close();
        resolve(Buffer.concat(chunks));
      }
    };

    ws.onopen = () => {
      console.log('[worker] Deepgram TTS WebSocket connected');
      ws.send(JSON.stringify({ type: 'Speak', text }));
    };

    ws.onmessage = (msg) => {
      try {
        const data = JSON.parse(msg.data);
        if (data.type === 'Audio' && data.audio) {
          const raw = Buffer.from(data.audio, 'base64');
          chunks.push(raw);
        } else if (data.type === 'Done') {
          resolveOnce();
        }
      } catch (e) {
        resolveOnce();
      }
    };

    ws.onerror = (e) => {
      console.log('[worker] Deepgram TTS error:', e.message || e);
      resolveOnce();
    };

    ws.onclose = () => {
      resolveOnce();
    };

    setTimeout(resolveOnce, 15000);
  });
}

async function callLibreChatAgent(apiUrl, accessToken, conversationId, text) {
  const res = await fetch(`${apiUrl}/api/agents/chat`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      authorization: accessToken,
    },
    body: JSON.stringify({
      text,
      conversationId,
      streamId: conversationId,
    }),
  });

  if (!res.ok) {
    const body = await res.text();
    throw new Error(`LibreChat /api/agents/chat failed: ${res.status} ${body}`);
  }

  return res.json();
}

async function handleSession(sessionId, livekitWsUrl, roomName) {
  console.log(`[worker] Starting session ${sessionId} in room ${roomName}`);

  if (!rtcConnected || !Room) {
    console.log('[worker] rtc-node unavailable, session will run in no-op mode');
    sendEventToBroker(sessionId, {
      id: crypto.randomUUID(),
      type: 'assistant_message',
      createdAt: new Date().toISOString(),
      role: 'assistant',
      text: 'Voice processing is unavailable in this environment.',
    });
    return null;
  }

  const config = await getWorkerConfig(sessionId);
  const { accessToken, conversationId, apiUrl } = config;

  const room = new Room();
  const state = {
    active: true,
    vadActive: false,
    audioBuffer: [],
    bufferLock: false,
    deepgramWs: null,
    audioSource: null,
    audioTrack: null,
    pendingText: '',
    currentResponse: '',
  };

  const emitText = (text, role = 'assistant') => {
    sendEventToBroker(sessionId, {
      id: crypto.randomUUID(),
      type: role === 'user' ? 'user_message' : 'assistant_message',
      createdAt: new Date().toISOString(),
      role,
      text,
    });
  };

  const emitInterim = (text) => {
    sendEventToBroker(sessionId, {
      id: crypto.randomUUID(),
      type: 'transcript_interim',
      createdAt: new Date().toISOString(),
      role: 'user',
      text,
    });
  };

  try {
    const { token } = await (await brokerFetch(`/sessions/${sessionId}/worker-token`)).json();
    
    console.log(`[worker] Token received for room ${roomName}, token length: ${token.length}`);
    console.log(`[worker] Connecting to ${livekitWsUrl}`);
    
    const room = new Room({
      adaptiveStream: true,
      dynacast: true,
    });
    
    room.on(RoomEvent.ConnectionStateChanged, (state) => {
      console.log(`[worker] Connection state: ${state}`);
    });
    
    room.on(RoomEvent.Disconnected, (reason) => {
      console.log(`[worker] Disconnected: ${reason}`);
    });
    
    room.on(RoomEvent.Reconnecting, () => {
      console.log(`[worker] Reconnecting...`);
    });
    
    room.on(RoomEvent.Error, (error) => {
      console.log(`[worker] Room error: ${error}`);
    });
    
    setTimeout(() => {
      if (state.active) {
        console.log('[worker] Session timeout, disconnecting');
        room.disconnect();
      }
    }, 30000);
    
    console.log('[worker] Calling room.connect()...');
    const connectPromise = room.connect(livekitWsUrl, token);
    const timeoutPromise = new Promise((_, reject) => 
      setTimeout(() => reject(new Error('connect timeout after 15s')), 15000)
    );
    
    await Promise.race([connectPromise, timeoutPromise]);
    console.log('[worker] Connected to LiveKit room: ' + roomName);
  } catch (e) {
    console.log(`[worker] LiveKit connect failed: ${e.message}`);
    return null;
  }

  state.deepgramWs = await startDeepgramSTT(
    async (finalText) => {
      console.log(`[worker] Final transcript: "${finalText}"`);
      emitText(finalText, 'user');

      try {
        const result = await callLibreChatAgent(apiUrl, accessToken, conversationId, finalText);
        const streamId = result.streamId;
        state.currentResponse = '';
        let responseText = '';

        for await (const { eventType, data } of streamSSE(
          `${apiUrl}/api/agents/chat/stream/${streamId}`,
          accessToken
        )) {
          if (eventType === 'message' || eventType === 'text') {
            const delta = typeof data === 'string' ? data : (data.text || data.content || '');
            if (delta) {
              responseText += delta;
              state.currentResponse = responseText;
              emitText(delta, 'assistant');
            }
          } else if (eventType === 'edge' || eventType === 'handoff') {
            const target = typeof data === 'object' ? (data.to || data.targetAgent) : data;
            console.log(`[worker] Agent handoff to: ${target}`);
          } else if (eventType === 'final') {
            console.log(`[worker] Response complete: "${responseText}"`);

            if (responseText.trim() && state.active) {
              try {
                const pcmAudio = await generateTTS(responseText);
                if (pcmAudio && pcmAudio.length > 0) {
                  console.log(`[worker] TTS generated ${pcmAudio.length} bytes`);
                  if (state.audioSource) {
                    const samples = new Int16Array(pcmAudio.buffer);
                    const frame = new (await import('@livekit/rtc-node')).AudioFrame(
                      samples, 16000, 1, samples.length
                    );
                    await state.audioSource.captureFrame(frame);
                  }
                }
              } catch (e) {
                console.log(`[worker] TTS failed: ${e.message}`);
              }
            }
            break;
          } else if (eventType === 'error') {
            console.log(`[worker] SSE error:`, data);
            break;
          }
        }
      } catch (e) {
        console.log(`[worker] LibreChat error: ${e.message}`);
        emitText(`Error: ${e.message}`, 'assistant');
      }
    },
    (interimText) => {
      emitInterim(interimText);
    },
    (vadStart, vadEnd) => {
      if (vadStart) { state.vadActive = true; }
      if (vadEnd) {
        state.vadActive = false;
        const flush = async () => {
          while (state.bufferLock) { await new Promise(r => setTimeout(r, 5)); }
          state.bufferLock = true;
          const buf = state.audioBuffer.splice(0);
          state.bufferLock = false;

          if (buf.length > 0 && state.deepgramWs && state.deepgramWs.readyState === WebSocket.OPEN) {
            const uint8 = new Uint8Array(buf.length * 2);
            const view = new DataView(uint8.buffer);
            for (let i = 0; i < buf.length; i++) {
              view.setInt16(i * 2, buf[i], true);
            }
            state.deepgramWs.send(uint8);
          }
        };
        flush();
      }
    }
  );

  if (state.deepgramWs && AudioSource && LocalAudioTrack) {
    try {
      state.audioSource = new AudioSource(16000, 1);
      const track = LocalAudioTrack.createAudioTrack('tts_audio', state.audioSource);
      const opts = new TrackPublishOptions();
      opts.source = TrackSource.SOURCE_MICROPHONE;
      await room.localParticipant.publishTrack(track, opts);
      state.audioTrack = track;
      console.log('[worker] TTS audio track published');
    } catch (e) {
      console.log(`[worker] Failed to publish TTS track: ${e.message}`);
    }
  }

  room.on(RoomEvent.TrackSubscribed, (track, publication, participant) => {
    console.log(`[worker] TrackSubscribed: ${track.sid}, kind=${track.kind}, from ${participant.identity}`);
    if (track.kind !== TrackKind.Audio) return;
    console.log(`[worker] Subscribed to audio from ${participant.identity}`);

    const audioStream = new AudioStream(track, { sampleRate: 16000, numChannels: 1 });
    const reader = audioStream.getReader();

    (async () => {
      while (state.active) {
        try {
          const { value: frame, done } = await reader.read();
          if (done || !state.active) break;

          const samples = Array.from(frame.data);
          while (state.bufferLock) { await new Promise(r => setTimeout(r, 5)); }
          state.audioBuffer.push(...samples);
        } catch (e) {
          break;
        }
      }
    })();
  });

  activeRooms.set(sessionId, { room, state });

  return { room, state };
}

const server = createServer(async (req, res) => {
  const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
  const { pathname } = url;

  if (req.method === 'GET' && pathname === '/healthz') {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({
      status: 'ok',
      service: 'realtime-worker',
      rtc: rtcConnected ? 'available' : 'unavailable',
    }));
    return;
  }

  if (req.method === 'GET' && pathname === '/runtime') {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({
      runtime: rtcConnected ? 'livekit-rtc-node' : 'no-op',
      capabilities: rtcConnected && DEEPGRAM_API_KEY
        ? ['stt', 'tts', 'turn-taking', 'agent']
        : rtcConnected ? ['stt', 'turn-taking', 'agent'] : ['noop'],
      stt: DEEPGRAM_API_KEY ? 'deepgram' : 'unavailable',
      sttModel: DEEPGRAM_STT_MODEL,
      tts: DEEPGRAM_API_KEY ? 'deepgram' : 'unavailable',
      ttsVoice: DEEPGRAM_TTS_VOICE,
    }));
    return;
  }

  const readBody = () =>
    new Promise((resolve) => {
      const chunks = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => resolve(JSON.parse(Buffer.concat(chunks).toString('utf8'))));
    });

  if (req.method === 'POST' && pathname === '/sessions/join') {
    try {
      const { sessionId, livekitWsUrl, roomName } = await readBody();
      if (!sessionId || !livekitWsUrl || !roomName) {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: 'sessionId, livekitWsUrl, roomName required' }));
        return;
      }
      const result = await handleSession(sessionId, livekitWsUrl, roomName);
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        status: result ? 'joined' : 'unavailable',
        sessionId,
        rtc: rtcConnected,
      }));
    } catch (e) {
      res.writeHead(500, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  if (req.method === 'POST' && pathname === '/sessions/leave') {
    try {
      const { sessionId } = await readBody();
      const entry = activeRooms.get(sessionId);
      if (entry) {
        entry.state.active = false;
        if (entry.state.deepgramWs) { entry.state.deepgramWs.close(); }
        entry.room.disconnect();
        activeRooms.delete(sessionId);
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ status: 'left', sessionId }));
    } catch (e) {
      res.writeHead(500, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  res.writeHead(404, { 'content-type': 'application/json' });
  res.end(JSON.stringify({ message: 'not_found' }));
});

async function start() {
  server.listen(PORT, '0.0.0.0', () => {
    console.log(`realtime-worker listening on ${PORT}`);
    console.log(`LiveKit RTC: ${rtcConnected ? '@livekit/rtc-node ready' : 'unavailable (no-op mode)'}`);
    console.log(`Deepgram STT: ${DEEPGRAM_API_KEY ? 'ready' : 'unavailable (add DEEPGRAM_API_KEY)'}`);
    console.log(`Deepgram TTS: ${DEEPGRAM_API_KEY ? 'ready' : 'unavailable (add DEEPGRAM_API_KEY)'}`);
  });
}

start().catch(console.error);
