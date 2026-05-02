import { createServer } from 'node:http';
import { WebSocketServer, WebSocket } from 'ws';
import crypto from 'node:crypto';

const ts = () => new Date().toISOString();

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
  console.log(`[${ts()}] ${'[worker] @livekit/rtc-node loaded successfully'}`);
} catch (e) {
  console.log(`[${ts()}] ${'[worker] @livekit/rtc-node not available:', e.message}`);
  console.log(`[${ts()}] ${'[worker] Running in no-op mode'}`);
}

const PORT = parseInt(process.env.PORT || '8092', 10);
const BROKER_URL = process.env.REALTIME_BROKER_URL || 'http://realtime-broker:8091';
const DEEPGRAM_API_KEY = process.env.DEEPGRAM_API_KEY || '';
const DEEPGRAM_STT_MODEL = process.env.DEEPGRAM_STT_MODEL || 'enhanced';
const DEEPGRAM_TTS_VOICE = process.env.DEEPGRAM_TTS_VOICE || 'aura-2-halo-en';

const activeRooms = new Map();

function workerLog(event, fields = {}) {
  console.log(JSON.stringify({ ts: ts(), service: 'realtime-worker', event, ...fields }));
}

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
    console.log(`[${ts()}] ${`[worker] sendEventToBroker failed: ${e.message}`}`);
  }
}

function parseSSEEvent(text) {
  const rawText = text.trim();
  let eventType = 'message';
  let data = '';
  const lines = rawText.split(/\r?\n/);
  for (const line of lines) {
    if (line.startsWith('event:')) {
      eventType = line.slice(6).trim();
    } else if (line.startsWith('data:')) {
      data += `${data ? '\n' : ''}${line.slice(5).trim()}`;
    }
  }

  if (!data) {
    return { eventType, data: null, rawText };
  }

  try {
    const parsed = JSON.parse(data);
    return { eventType, data: parsed };
  } catch (e) {
    return { eventType, data, rawText };
  }
}

async function* streamSSE(url, accessToken, attemptId) {
  const res = await fetch(url, {
    headers: {
      authorization: accessToken,
      accept: 'text/event-stream',
      'x-realtime-attempt-id': attemptId || '',
      'user-agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    },
  });
  
  if (!res.ok) {
    const errText = await res.text();
    throw new Error(`SSE stream failed: ${res.status} ${errText}`);
  }

  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  let chunkCount = 0;

  while (true) {
    const { done, value } = await reader.read();
    if (done) {
      console.log(`[${ts()}] [DEBUG-SSE] stream complete, ${chunkCount} chunks`);
      // Process any remaining data in buffer
      if (buffer.trim()) {
        const parsed = parseSSEEvent(buffer);
        if (parsed?.rawText || parsed?.data != null) {
          yield parsed;
        }
      }
      break;
    }
    chunkCount++;
    
    const decoded = decoder.decode(value, { stream: true });
    buffer += decoded;
    // SSE events are separated by blank lines.
    const events = buffer.split(/\r?\n\r?\n/);
    buffer = events.pop() || '';

    for (const eventText of events) {
      if (eventText.trim()) {
        const parsed = parseSSEEvent(eventText);
        if (parsed?.rawText || parsed?.data != null) {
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
      console.log(`[${ts()}] ${'[worker] Deepgram STT WebSocket connected'}`);
      resolveOnce(ws);
    };

    ws.onmessage = (msg) => {
      console.log(`[${ts()}] [DEBUG] Deepgram MSG type: ${typeof msg.data}, len: ${msg.data?.length}`);
      try {
        const data = JSON.parse(msg.data);
        
        // Log FULL Deepgram response
        console.log(`[${ts()}] [DEBUG] Deepgram RAW: ${JSON.stringify(data)}`);

        if (data.vad) {
          if (data.vad.start === true) { onVad(true, false); }
          if (data.vad.end === true) { onVad(false, true); }
        }

        const transcript = data.channel?.alternatives?.[0]?.transcript || '';
        const isFinal = data.is_final === true;

        if (transcript && transcript.trim()) {
          console.log(`[${ts()}] [DEBUG] TRANSCRIPT: "${transcript}"`);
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
      console.log(`[${ts()}] ${'[worker] Deepgram STT error:', e.message || e}`);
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
      console.log(`[${ts()}] ${'[worker] Deepgram TTS WebSocket connected'}`);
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
      console.log(`[${ts()}] ${'[worker] Deepgram TTS error:', e.message || e}`);
      resolveOnce();
    };

    ws.onclose = () => {
      resolveOnce();
    };

    setTimeout(resolveOnce, 15000);
  });
}

async function callLibreChatAgent(apiUrl, accessToken, conversationId, text, attemptId, agentId) {
  const url = `${apiUrl}/api/agents/chat`;

  const res = await fetch(url, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      authorization: accessToken,
      'x-realtime-attempt-id': attemptId || '',
      'x-realtime-voice': 'true',
      ...(agentId ? { 'x-realtime-agent-id': agentId } : {}),
      'user-agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    },
    body: JSON.stringify({
      text,
      conversationId,
      streamId: conversationId,
      endpoint: 'agents',
      endpointType: 'agents',
      realtimeVoice: true,
      ...(agentId ? { agent_id: agentId } : {}),
    }),
  });

  const body = await res.text();

  if (!res.ok) {
    throw new Error(`LibreChat /api/agents/chat failed: ${res.status} ${body}`);
  }

  const trimmed = body.trim();
  if (!trimmed) {
    throw new Error('LibreChat /api/agents/chat returned an empty response');
  }

  if (trimmed.startsWith('event:')) {
    const parsed = parseSSEEvent(trimmed);
    const message =
      (parsed?.data && typeof parsed.data === 'object' && (parsed.data.error || parsed.data.message)) ||
      (typeof parsed?.data === 'string' ? parsed.data : '') ||
      (typeof parsed?.rawText === 'string' ? parsed.rawText : '') ||
      'LibreChat returned an SSE error response';
    const error = new Error(message);
    error.responseType = 'sse';
    error.sseEvent = parsed;
    throw error;
  }

  try {
    return JSON.parse(trimmed);
  } catch (error) {
    throw new Error(
      `LibreChat /api/agents/chat returned non-JSON response: ${error.message}. Body: ${trimmed.slice(0, 500)}`,
    );
  }
}

async function handleSession(sessionId, livekitWsUrl, roomName) {
  workerLog('session.start', { sessionId, roomName, livekitWsUrl });

  if (!rtcConnected || !Room) {
    workerLog('session.noop', { sessionId, roomName, reason: 'rtc-node unavailable' });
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
  const { accessToken, conversationId, apiUrl, attemptId, agentId } = config;
  workerLog('session.config', { sessionId, attemptId, roomName, conversationId, agentId: agentId ?? null });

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
    workerLog('broker.worker_token.start', { sessionId, attemptId, roomName });
    const { token } = await (await brokerFetch(`/sessions/${sessionId}/worker-token`)).json();
    workerLog('broker.worker_token.success', { sessionId, attemptId, roomName, tokenLength: token.length });
    workerLog('livekit.connect.start', { sessionId, attemptId, roomName, livekitWsUrl });
    
    const room = new Room({
      adaptiveStream: true,
      dynacast: true,
    });
    
    room.on(RoomEvent.ConnectionStateChanged, (state) => {
      workerLog('livekit.connection_state', { sessionId, attemptId, roomName, state });
      sendEventToBroker(sessionId, {
        id: crypto.randomUUID(),
        type: 'status_change',
        createdAt: new Date().toISOString(),
        role: 'system',
        text: `Connection state: ${state}`,
      });
    });
    
    room.on(RoomEvent.Disconnected, (reason) => {
      workerLog('livekit.disconnected', { sessionId, attemptId, roomName, reason: String(reason) });
    });
    
    room.on(RoomEvent.Reconnecting, () => {
      workerLog('livekit.reconnecting', { sessionId, attemptId, roomName });
    });
    
    room.on(RoomEvent.Error, (error) => {
      workerLog('livekit.error', { sessionId, attemptId, roomName, error: String(error) });
    });
    
    room.on(RoomEvent.TrackPublished, (publication, participant) => {
      workerLog('livekit.track_published', {
        sessionId,
        attemptId,
        roomName,
        trackSid: publication.trackSid,
        kind: publication.kind,
        identity: participant.identity,
      });
    });

    room.on(RoomEvent.LocalTrackSubscribed, (publication, room) => {
      workerLog('livekit.local_track_subscribed', {
        sessionId,
        attemptId,
        roomName,
        trackSid: publication.trackSid,
        kind: publication.kind,
      });
    });

    room.on(RoomEvent.TrackSubscribed, (track, publication, participant) => {
      workerLog('livekit.track_subscribed', {
        sessionId,
        attemptId,
        roomName,
        trackSid: track?.sid,
        kind: track?.kind,
        identity: participant?.identity,
      });
      if (track?.kind !== TrackKind.KIND_AUDIO) {
        workerLog('livekit.track_skipped', { sessionId, attemptId, roomName, trackSid: track?.sid, kind: track?.kind });
        return;
      }
      workerLog('audio.stream.start', { sessionId, attemptId, roomName, trackSid: track?.sid });
      try {
        const audioStream = new AudioStream(track, { sampleRate: 16000, numChannels: 1 });
        const reader = audioStream.getReader();
        workerLog('audio.stream.ready', { sessionId, attemptId, roomName, trackSid: track?.sid });
        (async () => {
          let frames = 0;
          let lastLog = Date.now();
          while (state.active) {
            try {
              const { value: frame, done } = await reader.read();
              if (done) break;
              frames++;
              
              if (!frame) {
                workerLog('audio.frame.null', { sessionId, attemptId, roomName, frames });
                continue;
              }
              if (!frame.data) {
                workerLog('audio.frame.no_data', { sessionId, attemptId, roomName, frames, keys: Object.keys(frame) });
                continue;
              }
              
              // Debug audio content on first frame
              if (frames === 1) {
                const arr = frame.data;
                let min = Infinity, max = -Infinity, sum = 0;
                for (let i = 0; i < Math.min(arr.length, 100); i++) {
                  if (arr[i] < min) min = arr[i];
                  if (arr[i] > max) max = arr[i];
                  sum += Math.abs(arr[i]);
                }
                const avg = sum / 100;
                workerLog('audio.frame.check', {
                  sessionId,
                  attemptId,
                  roomName,
                  min,
                  max,
                  avg: avg.toFixed(2),
                  ctor: arr.constructor.name,
                });
              }
              
              if (state.deepgramWs) {
                workerLog('deepgram.ws_state', { sessionId, attemptId, roomName, readyState: state.deepgramWs.readyState });
              } else {
                workerLog('deepgram.ws_missing', { sessionId, attemptId, roomName });
                continue;
              }
              
              if (state.deepgramWs.readyState === 1) {
                const uint8 = new Uint8Array(frame.data.buffer);
                state.deepgramWs.send(uint8);
              }
            } catch (e) {
              workerLog('audio.read.error', { sessionId, attemptId, roomName, error: e.message });
              break;
            }
          }
          workerLog('audio.stream.end', { sessionId, attemptId, roomName, frames });
        })();
      } catch (e) {
        workerLog('audio.stream.error', { sessionId, attemptId, roomName, error: e.message });
      }
    });
    
    room.on(RoomEvent.ParticipantConnected, (participant) => {
      workerLog('livekit.participant_connected', { sessionId, attemptId, roomName, identity: participant.identity });
    });
    
    setTimeout(() => {
      if (state.active) {
        workerLog('session.timeout', { sessionId, attemptId, roomName });
        room.disconnect();
      }
    }, 600000); // 10 minutes
    
    workerLog('livekit.connect.attempt', { sessionId, attemptId, roomName, tokenPreview: token.substring(0, 20) + '...' });
    const connectPromise = room.connect(livekitWsUrl, token, { autoSubscribe: true });
    const timeoutMs = 60000;
    const timeoutPromise = new Promise((_, reject) =>
      setTimeout(() => reject(new Error(`connect timeout after ${timeoutMs / 1000}s`)), timeoutMs),
    );

    workerLog('livekit.connect.wait', { sessionId, attemptId, roomName });
    await Promise.race([connectPromise, timeoutPromise]);
  } catch (e) {
    workerLog('livekit.connect.error', { sessionId, attemptId, roomName, error: e.message });
    return null;
  }

  workerLog('livekit.connect.success', { sessionId, attemptId, roomName });

  // Without Deepgram, run in mock mode
  if (!DEEPGRAM_API_KEY) {
    workerLog('deepgram.mock_mode', { sessionId, attemptId, roomName });
    activeRooms.set(sessionId, { room, state });
    return { room, state };
  }

  workerLog('deepgram.stt.start', { sessionId, attemptId, roomName });
  try {
    state.deepgramWs = await startDeepgramSTT(
    async (finalText) => {
      workerLog('deepgram.final_transcript', { sessionId, attemptId, roomName, textLength: finalText.length });
      emitText(finalText, 'user');

      try {
        const nextConfig = await getWorkerConfig(sessionId);
        const nextAgentId = nextConfig.agentId ?? agentId ?? null;
        const nextApiUrl = nextConfig.apiUrl || apiUrl;
        const nextAccessToken = nextConfig.accessToken || accessToken;
        const nextConversationId = nextConfig.conversationId || conversationId;
        workerLog('librechat.agent.start', {
          sessionId,
          attemptId,
          roomName,
          conversationId: nextConversationId,
          agentId: nextAgentId,
          textLength: finalText.length,
        });
        workerLog('librechat.agent.config', {
          sessionId,
          attemptId,
          roomName,
          conversationId: nextConversationId,
          agentId: nextAgentId,
        });
        const result = await callLibreChatAgent(
          nextApiUrl,
          nextAccessToken,
          nextConversationId,
          finalText,
          attemptId,
          nextAgentId,
        );
        workerLog('librechat.agent.success', {
          sessionId,
          attemptId,
          roomName,
          conversationId: nextConversationId,
          agentId: nextAgentId,
          keys: Object.keys(result || {}),
        });

        const createdConversationId = result?.conversationId || nextConversationId;
        if (createdConversationId && createdConversationId !== conversationId) {
          workerLog('librechat.conversation.created', {
            sessionId,
            attemptId,
            roomName,
            previousConversationId: conversationId,
            conversationId: createdConversationId,
            agentId: nextAgentId,
          });
          await sendEventToBroker(sessionId, {
            id: crypto.randomUUID(),
            type: 'conversation_created',
            createdAt: new Date().toISOString(),
            role: 'system',
            text: 'Conversation created.',
            conversationId: createdConversationId,
          });
        }

        const streamId = result.streamId;
        workerLog('librechat.stream.start', { sessionId, attemptId, roomName, streamId });
        state.currentResponse = '';
        let responseText = '';

        workerLog('librechat.stream.connect', { sessionId, attemptId, roomName, streamId });
        for await (const { eventType, data } of streamSSE(
          `${apiUrl}/api/agents/chat/stream/${streamId}`,
          accessToken,
          attemptId,
        )) {
          workerLog('librechat.stream.event', { sessionId, attemptId, roomName, streamId, eventType, dataType: typeof data });
          
          // LibreChat wraps events in { event, data } structure
          const innerEvent = data?.event || eventType;
          const innerData = data?.data || data;
          
          workerLog('librechat.stream.inner_event', { sessionId, attemptId, roomName, streamId, innerEvent, innerDataType: typeof innerData });
          
          if (innerEvent === 'on_message_delta' || innerEvent === 'on_reasoning_delta') {
            // Extract text from delta content
            let deltaText = '';
            if (innerData?.delta?.content) {
              for (const part of innerData.delta.content) {
                if (part.type === 'text' && part.text?.value) {
                  deltaText += part.text.value;
                } else if (typeof part === 'string') {
                  deltaText += part;
                }
              }
            } else if (typeof innerData === 'string') {
              deltaText = innerData;
            }
            
            if (deltaText) {
              responseText += deltaText;
              state.currentResponse = responseText;
              emitText(deltaText, 'assistant');
            }
          } else if (innerEvent === 'on_run_step') {
            // Show tool call status
            if (innerData?.stepDetails?.type === 'tool_calls') {
              const toolCall = innerData.stepDetails?.tool_calls?.[0] || {};
              const toolName =
                toolCall?.function?.name ||
                toolCall?.name ||
                toolCall?.tool_name ||
                'tool';
              workerLog('librechat.tool_call', {
                sessionId,
                attemptId,
                roomName,
                streamId,
                toolName,
                toolCall,
                stepDetails: innerData.stepDetails,
              });
              if (toolName !== 'tool') {
                emitText(`Using ${toolName}...`, 'assistant');
              } else {
                emitText('Working on a tool call...', 'assistant');
              }
            }
          } else if (innerEvent === 'on_agent_update') {
            const msg = innerData?.message || '';
            if (msg) {
              workerLog('librechat.agent_update', { sessionId, attemptId, roomName, streamId, message: msg });
            }
          } else if (eventType === 'error') {
            workerLog('librechat.stream.error_event', { sessionId, attemptId, roomName, streamId, data });
            break;
          }
        }
        
        // Stream ended - speak the full response
        workerLog('librechat.response.complete', { sessionId, attemptId, roomName, streamId, textLength: responseText.length });
        if (responseText.trim() && state.active) {
          try {
            workerLog('deepgram.tts.start', { sessionId, attemptId, roomName, chars: responseText.length });
            const pcmAudio = await generateTTS(responseText);
            if (pcmAudio && pcmAudio.length > 0) {
              workerLog('deepgram.tts.success', { sessionId, attemptId, roomName, bytes: pcmAudio.length });
              if (state.audioSource) {
                const samples = new Int16Array(pcmAudio.buffer);
                const AudioFrame = (await import('@livekit/rtc-node')).AudioFrame;
                const frame = new AudioFrame(samples, 16000);
                await state.audioSource.captureFrame(frame);
                workerLog('livekit.tts_publish.success', { sessionId, attemptId, roomName, bytes: pcmAudio.length });
              }
            }
          } catch (e) {
            workerLog('deepgram.tts.error', { sessionId, attemptId, roomName, error: e.message });
          }
        }
      } catch (e) {
        workerLog('librechat.error', { sessionId, attemptId, roomName, error: e.message });
        emitText(`Error: ${e.message}`, 'assistant');
      }
    },
    (interimText) => {
      workerLog('deepgram.interim_transcript', { sessionId, attemptId, roomName, textLength: interimText.length });
      emitInterim(interimText);
    },
    (vadStart, vadEnd) => {
      if (vadStart) { 
        workerLog('deepgram.vad_start', { sessionId, attemptId, roomName });
        state.vadActive = true; 
      }
      if (vadEnd) {
        workerLog('deepgram.vad_end', { sessionId, attemptId, roomName });
        state.vadActive = false;
        const flush = async () => {
          while (state.bufferLock) { await new Promise(r => setTimeout(r, 5)); }
          state.bufferLock = true;
          const buf = state.audioBuffer.splice(0);
          state.bufferLock = false;

          workerLog('deepgram.flush', {
            sessionId,
            attemptId,
            roomName,
            samples: buf.length,
            hasWs: Boolean(state.deepgramWs),
          });
          if (state.deepgramWs) {
            workerLog('deepgram.ws_state', { sessionId, attemptId, roomName, readyState: state.deepgramWs.readyState });
          }
          if (buf.length > 0 && state.deepgramWs && state.deepgramWs.readyState === 1) {
            const uint8 = new Uint8Array(buf.length * 2);
            const view = new DataView(uint8.buffer);
            for (let i = 0; i < buf.length; i++) {
              view.setInt16(i * 2, buf[i], true);
            }
            workerLog('deepgram.send', { sessionId, attemptId, roomName, bytes: uint8.length });
            state.deepgramWs.send(uint8);
          }
        };
        flush();
      }
    }
  );
  } catch (e) {
    workerLog('deepgram.stt.error', { sessionId, attemptId, roomName, error: e.message });
  }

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
    console.log(`[${ts()}] ${`realtime-worker listening on ${PORT}`}`);
    console.log(`[${ts()}] ${`LiveKit RTC: ${rtcConnected ? '@livekit/rtc-node ready' : 'unavailable (no-op mode)'}`}`);
    console.log(`[${ts()}] ${`Deepgram STT: ${DEEPGRAM_API_KEY ? 'ready' : 'unavailable (add DEEPGRAM_API_KEY)'}`}`);
    console.log(`[${ts()}] ${`Deepgram TTS: ${DEEPGRAM_API_KEY ? 'ready' : 'unavailable (add DEEPGRAM_API_KEY)'}`}`);
  });
}

start().catch(console.error);
