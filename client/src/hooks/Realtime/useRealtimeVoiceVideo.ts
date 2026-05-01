import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Room, RoomEvent, createLocalTracks } from 'livekit-client';
import { dataService } from 'librechat-data-provider';
import type {
  RealtimeSession,
  RealtimeSessionCreateRequest,
  RealtimeVoiceVideoConfig,
} from 'librechat-data-provider';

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
  const [connectionState, setConnectionState] = useState<'disconnected' | 'connecting' | 'connected'>(
    'disconnected',
  );
  const [participantCount, setParticipantCount] = useState(0);
  const [mediaState, setMediaState] = useState<'idle' | 'publishing' | 'published'>('idle');
  const activeSessionId = session?.sessionId;
  const pollRef = useRef<number | null>(null);
  const eventsRef = useRef<Set<string>>(new Set());
  const roomRef = useRef<Room | null>(null);

  const refreshSession = useCallback(async () => {
    if (!activeSessionId || !enabled) {
      return;
    }

    try {
      const nextSession = await dataService.getRealtimeSession(activeSessionId);
      setSession(nextSession);
    } catch (err) {
      const message = err instanceof Error ? err.message : 'Failed to refresh realtime session';
      setError(message);
    }
  }, [activeSessionId, enabled]);

  const disconnectRoom = useCallback(async () => {
    const room = roomRef.current;
    roomRef.current = null;
    setParticipantCount(0);
    setMediaState('idle');
    setConnectionState('disconnected');

    if (!room) {
      return;
    }

    try {
      room.removeAllListeners();
      room.disconnect();
    } catch (err) {
      const message = err instanceof Error ? err.message : 'Failed to disconnect LiveKit room';
      setError(message);
    }
  }, []);

  const connectRoom = useCallback(
    async (nextSession: RealtimeSession) => {
      await disconnectRoom();

      const wsUrl =
        nextSession.livekitUrl ?? config?.livekitUrl ?? 'ws://127.0.0.1:7880';
      const room = new Room();
      roomRef.current = room;
      setConnectionState('connecting');

      room.on(RoomEvent.ParticipantConnected, () => {
        setParticipantCount(room.remoteParticipants.size);
      });
      room.on(RoomEvent.ParticipantDisconnected, () => {
        setParticipantCount(room.remoteParticipants.size);
      });
      room.on(RoomEvent.Disconnected, () => {
        roomRef.current = null;
        setParticipantCount(0);
        setMediaState('idle');
        setConnectionState('disconnected');
      });

      const connectPromise = room.connect(wsUrl, nextSession.token);
      setConnectionState('connected');
      await connectPromise;

      try {
        const tracks = await createLocalTracks({ audio: true, video: allowVideo });
        for (const track of tracks) {
          await room.localParticipant.publishTrack(track, { audio: track.source !== 'camera' ? { voiceActivityDetection: true } : undefined });
        }
        setMediaState('published');
        setError(null);
      } catch (err) {
        const message = err instanceof Error ? err.message : 'Failed to start audio capture';
        setError(message);
        setMediaState('idle');
      }

      setParticipantCount(room.remoteParticipants.size);
      return room;
    },
    [allowVideo, config?.livekitUrl, disconnectRoom],
  );

  useEffect(() => {
    if (!activeSessionId || !enabled || session?.status === 'ended') {
      return undefined;
    }

    pollRef.current = window.setInterval(() => {
      void dataService.heartbeatRealtimeSession(activeSessionId).catch((err) => {
        const message =
          err instanceof Error ? err.message : 'Failed to heartbeat realtime session';
        setError(message);
      });
      void refreshSession();
    }, POLL_INTERVAL_MS);

    return () => {
      if (pollRef.current != null) {
        window.clearInterval(pollRef.current);
      }
    };
  }, [activeSessionId, enabled, refreshSession, session?.status]);

  useEffect(() => {
    if (!activeSessionId || !enabled || session?.status === 'ended') {
      return undefined;
    }

    const source = new EventSource(`/api/realtime/sessions/${activeSessionId}/events`, {
      withCredentials: true,
    });

    const mergeEvents = (nextEvents: RealtimeSession['events']) => {
      const known = eventsRef.current;
      const merged = [...(session?.events ?? [])];
      for (const event of nextEvents) {
        if (known.has(event.id)) {
          continue;
        }
        known.add(event.id);
        merged.push(event);
      }
      setSession((current) => {
        if (!current || current.sessionId !== activeSessionId) {
          return current;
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
        setError(message);
      }
    };

    const handleEvent = (event: MessageEvent<string>) => {
      try {
        const payload = JSON.parse(event.data) as RealtimeSession['events'][number];
        mergeEvents([payload]);
      } catch (err) {
        const message = err instanceof Error ? err.message : 'Failed to parse realtime event';
        setError(message);
      }
    };

    source.addEventListener('snapshot', handleSnapshot as EventListener);
    source.addEventListener('session_created', handleEvent as EventListener);
    source.addEventListener('assistant_message', handleEvent as EventListener);
    source.addEventListener('user_message', handleEvent as EventListener);
    source.addEventListener('heartbeat', handleEvent as EventListener);
    source.addEventListener('session_ended', handleEvent as EventListener);
    source.addEventListener('error', () => {
      setError('Realtime event stream disconnected');
    });

    return () => {
      source.close();
    };
  }, [activeSessionId, enabled, session?.status]);

  const startSession = useCallback(async () => {
    if (!enabled) {
      throw new Error('Realtime voice/video is disabled');
    }

    setIsStarting(true);
    setError(null);

    try {
      const payload: RealtimeSessionCreateRequest = {
        conversationId,
        allowVideo,
        mode: config?.workerMode ?? 'livekit',
        metadata: {
          source: 'librechat',
        },
      };
      const nextSession = await dataService.createRealtimeSession(payload);
      eventsRef.current = new Set(nextSession.events.map((event) => event.id));
      setSession(nextSession);
      void connectRoom(nextSession).catch((err) => {
        const message = err instanceof Error ? err.message : 'Failed to connect to LiveKit';
        setError(message);
      });
      return nextSession;
    } catch (err) {
      const message = err instanceof Error ? err.message : 'Failed to start realtime session';
      setError(message);
      throw err;
    } finally {
      setIsStarting(false);
    }
  }, [allowVideo, config?.workerMode, conversationId, enabled]);

  const stopSession = useCallback(async () => {
    if (!activeSessionId) {
      return null;
    }

    setIsStopping(true);
    setError(null);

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
      setError(message);
      throw err;
    } finally {
      setIsStopping(false);
    }
  }, [activeSessionId, disconnectRoom]);

  const transcript = useMemo(() => session?.events ?? [], [session?.events]);

  return {
    session,
    transcript,
    connectionState,
    participantCount,
    mediaState,
    isStarting,
    isStopping,
    error,
    startSession,
    stopSession,
    refreshSession,
  };
}
