import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import {
  Room,
  RoomEvent,
  createLocalAudioTrack,
  createLocalVideoTrack,
} from 'livekit-client';
import { useQueryClient } from '@tanstack/react-query';
import { dataService } from 'librechat-data-provider';
import { Constants, QueryKeys } from 'librechat-data-provider';
import type { TMessage } from 'librechat-data-provider';
import type {
  RealtimeSession,
  RealtimeSessionCreateRequest,
  RealtimeVoiceVideoConfig,
} from 'librechat-data-provider';
import { useChatContext } from '~/Providers/ChatContext';

type TUseRealtimeVoiceVideoArgs = {
  enabled: boolean;
  allowVideo?: boolean;
  conversationId?: string;
  config?: RealtimeVoiceVideoConfig;
};

const POLL_INTERVAL_MS = 2000;

export default function useRealtimeVoiceVideo({
  enabled,
  allowVideo = false,
  conversationId,
  config,
}: TUseRealtimeVoiceVideoArgs) {
  const [session, setSession] = useState<RealtimeSession | null>(null);
  const [isStarting, setIsStarting] = useState(false);
  const [isStopping, setIsStopping] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [errorClass, setErrorClass] = useState<string | null>(null);
  const [lastFailedHop, setLastFailedHop] = useState<string | null>(null);
  const [connectionState, setConnectionState] = useState<'disconnected' | 'connecting' | 'connected'>(
    'disconnected',
  );
  const [participantCount, setParticipantCount] = useState(0);
  const [mediaState, setMediaState] = useState<'idle' | 'publishing' | 'published'>('idle');
  const [mediaIssue, setMediaIssue] = useState<{
    hop: string;
    message: string;
    classification: string;
    severity: 'warning' | 'error';
  } | null>(null);
  const activeSessionId = session?.sessionId;
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const pollRef = useRef<number | null>(null);
  const eventsRef = useRef<Set<string>>(new Set());
  const roomRef = useRef<Room | null>(null);
  const attemptIdRef = useRef<string | null>(null);
  const draftUserMessageIdRef = useRef<string | null>(null);
  const draftAssistantMessageIdRef = useRef<string | null>(null);
  const promotedConversationIdRef = useRef<string | null>(null);
  const { conversation, getMessages, setMessages, setConversation } = useChatContext();
  const currentAgentId = conversation?.agent_id ?? null;

  const log = useCallback((message: string, meta: Record<string, unknown> = {}) => {
    const attemptId = attemptIdRef.current ?? 'none';
    const metaSessionId = typeof meta.sessionId === 'string' ? meta.sessionId : null;
    console.info(
      '[realtime]',
      JSON.stringify({
        attemptId,
        sessionId: metaSessionId ?? activeSessionId ?? 'none',
        agentId: currentAgentId ?? 'none',
        message,
        ...meta,
      }),
    );
  }, [activeSessionId, currentAgentId]);

  const setFailure = useCallback((hop: string, message: string, classification: string) => {
    setLastFailedHop(hop);
    setError(message);
    setErrorClass(classification);
  }, []);

  const setMediaWarning = useCallback((hop: string, message: string, classification: string) => {
    setMediaIssue({
      hop,
      message,
      classification,
      severity: 'warning',
    });
    log('media.warning', { hop, classification, message });
  }, [log]);

  const clearMediaIssue = useCallback(() => {
    setMediaIssue(null);
  }, []);

  const upsertConversationMessage = useCallback(
    (event: RealtimeSession['events'][number]) => {
      const targetConversationId = conversationId ?? null;
      if (!targetConversationId) {
        return;
      }

      const text = (event.text || event.message || '').trim();
      if (!text) {
        return;
      }

      const currentMessages = getMessages() ?? [];
      const createdAt = event.createdAt || new Date().toISOString();
      const updatedAt = createdAt;

      const updateMessages = (messages: TMessage[]) => {
        const nextMessages = [...messages];
        const replaceMessage = (messageId: string, nextMessage: TMessage) => {
          const index = nextMessages.findIndex((message) => message.messageId === messageId);
          if (index >= 0) {
            nextMessages[index] = nextMessage;
            return true;
          }
          return false;
        };

        if (event.type === 'transcript_interim') {
          const messageId =
            draftUserMessageIdRef.current ??
            `rvv_${attemptIdRef.current ?? targetConversationId}_user_${Date.now()}`;
          draftUserMessageIdRef.current = messageId;

          const existing = nextMessages.find((message) => message.messageId === messageId);
          const nextMessage: TMessage = {
            ...(existing ?? {}),
            messageId,
            conversationId: targetConversationId,
            parentMessageId: existing?.parentMessageId ?? null,
            sender: event.role || 'user',
            text,
            isCreatedByUser: true,
            unfinished: false,
            createdAt: existing?.createdAt ?? createdAt,
            updatedAt,
            clientTimestamp: existing?.clientTimestamp ?? createdAt,
          };

          if (!replaceMessage(messageId, nextMessage)) {
            nextMessages.push(nextMessage);
          }
          return nextMessages;
        }

        if (event.type === 'user_message') {
          const messageId =
            draftUserMessageIdRef.current ??
            `rvv_${attemptIdRef.current ?? targetConversationId}_user_${Date.now()}`;
          draftUserMessageIdRef.current = messageId;
          draftAssistantMessageIdRef.current = null;

          const existing = nextMessages.find((message) => message.messageId === messageId);
          const nextMessage: TMessage = {
            ...(existing ?? {}),
            messageId,
            conversationId: targetConversationId,
            parentMessageId: existing?.parentMessageId ?? null,
            sender: event.role || 'user',
            text,
            isCreatedByUser: true,
            unfinished: false,
            createdAt: existing?.createdAt ?? createdAt,
            updatedAt,
            clientTimestamp: existing?.clientTimestamp ?? createdAt,
          };

          if (!replaceMessage(messageId, nextMessage)) {
            nextMessages.push(nextMessage);
          }
          return nextMessages;
        }

        if (event.type === 'assistant_message') {
          const messageId =
            draftAssistantMessageIdRef.current ??
            `rvv_${attemptIdRef.current ?? targetConversationId}_assistant_${Date.now()}`;
          draftAssistantMessageIdRef.current = messageId;

          const parentMessageId = draftUserMessageIdRef.current ?? null;
          const existing = nextMessages.find((message) => message.messageId === messageId);
          const nextMessage: TMessage = {
            ...(existing ?? {}),
            messageId,
            conversationId: targetConversationId,
            parentMessageId: existing?.parentMessageId ?? parentMessageId,
            sender: event.role || 'assistant',
            text,
            isCreatedByUser: false,
            unfinished: false,
            createdAt: existing?.createdAt ?? createdAt,
            updatedAt,
            clientTimestamp: existing?.clientTimestamp ?? createdAt,
          };

          if (!replaceMessage(messageId, nextMessage)) {
            nextMessages.push(nextMessage);
          }

          if (parentMessageId) {
            const parentIndex = nextMessages.findIndex((message) => message.messageId === parentMessageId);
            if (parentIndex >= 0) {
              nextMessages[parentIndex] = {
                ...nextMessages[parentIndex],
                responseMessageId: messageId,
                updatedAt,
              };
            }
          }

          return nextMessages;
        }

        return messages;
      };

      const nextMessages = updateMessages(currentMessages);
      if (nextMessages !== currentMessages) {
        setMessages(nextMessages);
        log('conversation.message.upsert', {
          sessionId: activeSessionId ?? 'none',
          eventType: event.type,
          conversationId: targetConversationId,
          messageId:
            event.type === 'assistant_message'
              ? draftAssistantMessageIdRef.current
              : draftUserMessageIdRef.current,
        });
      }
    },
    [activeSessionId, conversationId, getMessages, log, setMessages],
  );

  const promoteConversation = useCallback(
    (nextConversationId: string) => {
      if (!nextConversationId || nextConversationId === promotedConversationIdRef.current) {
        return;
      }
      promotedConversationIdRef.current = nextConversationId;

      const currentMessages = getMessages() ?? [];
      if (currentMessages.length > 0) {
        queryClient.setQueryData<TMessage[]>([QueryKeys.messages, nextConversationId], currentMessages);
      }

      setConversation((prev) => ({
        ...(prev ?? {}),
        conversationId: nextConversationId,
      }));

      if (conversationId === Constants.NEW_CONVO || !conversationId) {
        navigate(`/c/${nextConversationId}`, { replace: true, state: { focusChat: true } });
      }
    },
    [conversationId, getMessages, navigate, queryClient, setConversation],
  );

  const classifyCaptureError = useCallback((
    kind: 'microphone' | 'camera',
    err: unknown,
  ) => {
    const error = err instanceof Error ? err : new Error(String(err));
    const name = error.name || 'Error';
    const message = error.message || `Failed to access ${kind}`;
    const lower = `${name} ${message}`.toLowerCase();

    if (lower.includes('notallowed') || lower.includes('permissiondenied')) {
      return {
        classification: `browser_${kind}_permission_denied`,
        message:
          kind === 'camera'
            ? 'Camera permission denied. Microphone audio can still work if video is disabled.'
            : 'Microphone permission denied. Allow microphone access for this site and try again.',
      };
    }

    if (lower.includes('notfound')) {
      return {
        classification: `browser_${kind}_device_not_found`,
        message:
          kind === 'camera'
            ? 'No camera device was found. Disable video or connect a camera.'
            : 'No microphone device was found. Check that an input device is available.',
      };
    }

    if (lower.includes('notreadable')) {
      return {
        classification: `browser_${kind}_device_unavailable`,
        message:
          kind === 'camera'
            ? 'The camera is already in use or unavailable to the browser.'
            : 'The microphone is already in use or unavailable to the browser.',
      };
    }

    return {
      classification: `browser_${kind}_capture_failed`,
      message: error.message || `Failed to capture ${kind}`,
    };
  }, []);

  const refreshSession = useCallback(async () => {
    if (!activeSessionId || !enabled) {
      return;
    }

    try {
      const nextSession = await dataService.getRealtimeSession(activeSessionId);
      setSession(nextSession);
    } catch (err) {
      const message = err instanceof Error ? err.message : 'Failed to refresh realtime session';
      setFailure('session.refresh', message, 'session_refresh_failed');
    }
  }, [activeSessionId, enabled, setFailure]);

  const disconnectRoom = useCallback(async () => {
    const room = roomRef.current;
    roomRef.current = null;
    setParticipantCount(0);
    setMediaState('idle');
    setConnectionState('disconnected');

    log('disconnect_room.start');
    draftUserMessageIdRef.current = null;
    draftAssistantMessageIdRef.current = null;

    if (!room) {
      log('disconnect_room.skip', { reason: 'no_room' });
      return;
    }

    try {
      room.removeAllListeners();
      room.disconnect();
      log('disconnect_room.success');
    } catch (err) {
      const message = err instanceof Error ? err.message : 'Failed to disconnect LiveKit room';
      setFailure('room.disconnect', message, 'room_disconnect_failed');
      log('disconnect_room.error', { error: message });
    }
  }, [log, setFailure]);

  const connectRoom = useCallback(
    async (nextSession: RealtimeSession, nextAttemptId: string) => {
      attemptIdRef.current = nextAttemptId;
      await disconnectRoom();

      const wsUrl =
        nextSession.livekitUrl ?? config?.livekitUrl ?? 'ws://127.0.0.1:7880';
      const room = new Room();
      roomRef.current = room;
      setConnectionState('connecting');
      log('room.connect.start', { sessionId: nextSession.sessionId, wsUrl, roomName: nextSession.roomName });

      room.on(RoomEvent.ParticipantConnected, () => {
        setParticipantCount(room.remoteParticipants.size);
        log('room.participant.connected', { sessionId: nextSession.sessionId, count: room.remoteParticipants.size });
      });
      room.on(RoomEvent.ParticipantDisconnected, () => {
        setParticipantCount(room.remoteParticipants.size);
        log('room.participant.disconnected', { sessionId: nextSession.sessionId, count: room.remoteParticipants.size });
      });
      room.on(RoomEvent.Disconnected, (reason) => {
        roomRef.current = null;
        setParticipantCount(0);
        setMediaState('idle');
        setConnectionState('disconnected');
        log('room.disconnected', { sessionId: nextSession.sessionId, reason: String(reason) });
      });
      room.on(RoomEvent.Reconnecting, () => {
        setConnectionState('connecting');
        log('room.reconnecting', { sessionId: nextSession.sessionId });
      });

      try {
        await room.connect(wsUrl, nextSession.token);
        setConnectionState('connected');
        log('room.connect.success', { sessionId: nextSession.sessionId, roomSid: room.sid, localIdentity: room.localParticipant.identity });
      } catch (err) {
        const message = err instanceof Error ? err.message : 'Failed to connect to LiveKit';
        setFailure('room.connect', message, 'browser_room_connect_failed');
        setConnectionState('disconnected');
        log('room.connect.error', { sessionId: nextSession.sessionId, error: message });
        throw err;
      }

      try {
        setMediaState('publishing');
        clearMediaIssue();
        log('media.capture.start', { sessionId: nextSession.sessionId, allowVideo });

        log('media.audio.capture.start', { sessionId: nextSession.sessionId });
        const audioTrack = await createLocalAudioTrack();
        log('media.audio.capture.success', { sessionId: nextSession.sessionId, kind: audioTrack.kind, source: audioTrack.source });

        log('media.audio.publish.start', { sessionId: nextSession.sessionId });
        await room.localParticipant.publishTrack(audioTrack, {
          audio: { voiceActivityDetection: true },
        });
        log('media.audio.publish.success', { sessionId: nextSession.sessionId });

        if (allowVideo) {
          try {
            log('media.video.capture.start', { sessionId: nextSession.sessionId });
            const videoTrack = await createLocalVideoTrack();
            log('media.video.capture.success', { sessionId: nextSession.sessionId, kind: videoTrack.kind, source: videoTrack.source });
            log('media.video.publish.start', { sessionId: nextSession.sessionId });
            await room.localParticipant.publishTrack(videoTrack);
            log('media.video.publish.success', { sessionId: nextSession.sessionId });
          } catch (videoErr) {
            const videoCapture = classifyCaptureError('camera', videoErr);
            setMediaWarning('media.video.capture_or_publish', videoCapture.message, videoCapture.classification);
            log('media.video.capture_or_publish.error', {
              sessionId: nextSession.sessionId,
              error: videoCapture.message,
              classification: videoCapture.classification,
            });
          }
        }

        setMediaState('published');
        setError(null);
        setErrorClass(null);
        setLastFailedHop(null);
      } catch (err) {
        const audioCapture = classifyCaptureError('microphone', err);
        setFailure('media.audio.capture_or_publish', audioCapture.message, audioCapture.classification);
        log('media.audio.capture_or_publish.error', {
          sessionId: nextSession.sessionId,
          error: audioCapture.message,
          classification: audioCapture.classification,
        });
        setMediaState('idle');
      }

      setParticipantCount(room.remoteParticipants.size);
      return room;
    },
    [
      allowVideo,
      classifyCaptureError,
      clearMediaIssue,
      config?.livekitUrl,
      disconnectRoom,
      log,
      setFailure,
      setMediaWarning,
    ],
  );

  useEffect(() => {
    if (!activeSessionId || !enabled || session?.status === 'ended') {
      return undefined;
    }

    pollRef.current = window.setInterval(() => {
      void dataService.heartbeatRealtimeSession(activeSessionId, {
        agentId: currentAgentId,
      }).catch((err) => {
        const message =
          err instanceof Error ? err.message : 'Failed to heartbeat realtime session';
        setFailure('session.heartbeat', message, 'session_heartbeat_failed');
      });
      void refreshSession();
    }, POLL_INTERVAL_MS);

    return () => {
      if (pollRef.current != null) {
        window.clearInterval(pollRef.current);
      }
    };
  }, [activeSessionId, currentAgentId, enabled, refreshSession, session?.status, setFailure]);

  useEffect(() => {
    if (!activeSessionId || !enabled || session?.status === 'ended') {
      return undefined;
    }

    const source = new EventSource(`/api/realtime/sessions/${activeSessionId}/events`, {
      withCredentials: true,
    });

    const mergeEvents = (nextEvents: RealtimeSession['events']) => {
      const known = eventsRef.current;
      setSession((current) => {
        if (!current || current.sessionId !== activeSessionId) {
          return current;
        }
        const merged = [...(current.events ?? [])];
        for (const event of nextEvents) {
          if (known.has(event.id)) {
            continue;
          }
          known.add(event.id);
          merged.push(event);
        }
        return {
          ...current,
          events: merged,
        };
      });
    };

    const handleSnapshot = (event: MessageEvent<string>) => {
      try {
        const payload = JSON.parse(event.data) as { events?: RealtimeSession['events'] };
        if (Array.isArray(payload.events)) {
          mergeEvents(payload.events);
        }
      } catch (err) {
        const message = err instanceof Error ? err.message : 'Failed to parse realtime snapshot';
        setFailure('session.stream.snapshot', message, 'session_stream_parse_failed');
      }
    };

    const handleEvent = (event: MessageEvent<string>) => {
      try {
        const payload = JSON.parse(event.data) as RealtimeSession['events'][number];
        mergeEvents([payload]);
        if (
          payload.type === 'transcript_interim' ||
          payload.type === 'user_message' ||
          payload.type === 'assistant_message'
        ) {
          upsertConversationMessage(payload);
        }
        if (payload.type === 'conversation_created' && typeof payload.conversationId === 'string') {
          promoteConversation(payload.conversationId);
        }
      } catch (err) {
        const message = err instanceof Error ? err.message : 'Failed to parse realtime event';
        setFailure('session.stream.event', message, 'session_stream_parse_failed');
      }
    };

    source.addEventListener('snapshot', handleSnapshot as EventListener);
    source.addEventListener('session_created', handleEvent as EventListener);
    source.addEventListener('conversation_created', handleEvent as EventListener);
    source.addEventListener('assistant_message', handleEvent as EventListener);
    source.addEventListener('user_message', handleEvent as EventListener);
    source.addEventListener('heartbeat', handleEvent as EventListener);
    source.addEventListener('session_ended', handleEvent as EventListener);
    source.addEventListener('error', () => {
      setFailure(
        'session.stream',
        'Realtime event stream disconnected',
        'session_stream_disconnected',
      );
    });

    return () => {
      source.close();
    };
  }, [activeSessionId, enabled, session?.status, setFailure, upsertConversationMessage]);

  const startSession = useCallback(async () => {
    if (!enabled) {
      throw new Error('Realtime voice/video is disabled');
    }

    setIsStarting(true);
    setError(null);
    setErrorClass(null);
    setLastFailedHop(null);
    clearMediaIssue();
    draftUserMessageIdRef.current = null;
    draftAssistantMessageIdRef.current = null;
    const attemptId = globalThis.crypto?.randomUUID?.() ?? `rvv_${Date.now()}`;
    attemptIdRef.current = attemptId;
    log('session.start.click', { attemptId, allowVideo, conversationId });

    try {
      const payload: RealtimeSessionCreateRequest = {
        conversationId,
        agentId: currentAgentId,
        allowVideo,
        mode: config?.workerMode ?? 'livekit',
        attemptId,
        metadata: {
          source: 'librechat',
          attemptId,
          agentId: currentAgentId,
        },
      };
      log('session.create.start', {
        attemptId,
        payloadSummary: { conversationId, agentId: currentAgentId, allowVideo, mode: payload.mode },
      });
      const nextSession = await dataService.createRealtimeSession(payload);
      log('session.create.success', { attemptId, sessionId: nextSession.sessionId, roomName: nextSession.roomName });
      eventsRef.current = new Set(nextSession.events.map((event) => event.id));
      setSession(nextSession);
      void connectRoom(nextSession, attemptId).catch((err) => {
        const message = err instanceof Error ? err.message : 'Failed to connect to LiveKit';
        setFailure('room.connect', message, 'browser_room_connect_failed');
        log('session.connect.error', { sessionId: nextSession.sessionId, error: message });
      });
      return nextSession;
    } catch (err) {
      const message = err instanceof Error ? err.message : 'Failed to start realtime session';
      setFailure('session.create', message, 'session_create_failed');
      log('session.create.error', { attemptId, error: message });
      throw err;
    } finally {
      setIsStarting(false);
    }
  }, [allowVideo, clearMediaIssue, config?.workerMode, conversationId, connectRoom, currentAgentId, enabled, log, setFailure]);

  const stopSession = useCallback(async () => {
    if (!activeSessionId) {
      return null;
    }

    setIsStopping(true);
    setError(null);
    setErrorClass(null);
    setLastFailedHop(null);

    try {
      await disconnectRoom();
      const nextSession = await dataService.endRealtimeSession(activeSessionId, {
        reason: 'user_closed',
      });

      try {
        await fetch(`/api/realtime/sessions/${activeSessionId}/persist`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
        });
      } catch (persistErr) {
        console.warn('[realtime] Failed to persist session:', persistErr);
      }

      eventsRef.current = new Set(nextSession.events.map((event) => event.id));
      setSession(nextSession);
      return nextSession;
    } catch (err) {
      const message = err instanceof Error ? err.message : 'Failed to stop realtime session';
      setFailure('session.end', message, 'session_end_failed');
      throw err;
    } finally {
      setIsStopping(false);
    }
  }, [activeSessionId, disconnectRoom, setFailure]);

  const transcript = useMemo(
    () =>
      session?.events.filter(
        (event) => event.type !== 'session_created' && event.type !== 'conversation_created',
      ) ?? [],
    [session?.events],
  );

  return {
    session,
    transcript,
    connectionState,
    participantCount,
    mediaState,
    mediaIssue,
    isStarting,
    isStopping,
    error,
    errorClass,
    lastFailedHop,
    startSession,
    stopSession,
    refreshSession,
  };
}
