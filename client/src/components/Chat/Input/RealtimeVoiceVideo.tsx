import { useMemo } from 'react';
import { Loader2, Mic, MicOff, Video, Square, Radio } from 'lucide-react';
import { useGetStartupConfig } from '~/data-provider';
import useRealtimeVoiceVideo from '~/hooks/Realtime/useRealtimeVoiceVideo';
import { cn } from '~/utils';

type RealtimeVoiceVideoProps = {
  conversationId?: string;
  className?: string;
};

function RealtimeEventItem({
  event,
}: {
  event: {
    id: string;
    type: string;
    role?: string;
    text?: string;
    message?: string;
    createdAt: string;
  };
}) {
  const label = event.role ?? event.type;
  const content = event.text || event.message || '';

  return (
    <li className="flex items-start gap-2 rounded-lg border border-border-light bg-white/70 px-3 py-2 text-xs text-text-secondary dark:bg-gray-800/60">
      <span className="rounded-full bg-secondary px-2 py-0.5 font-medium text-foreground">
        {label}
      </span>
      <div className="min-w-0 flex-1">
        <div className="truncate text-[11px] uppercase tracking-wide text-text-tertiary">
          {event.type}
        </div>
        {content ? <div className="mt-1 text-text-primary">{content}</div> : null}
      </div>
    </li>
  );
}

export default function RealtimeVoiceVideo({
  conversationId,
  className,
}: RealtimeVoiceVideoProps) {
  const { data: startupConfig } = useGetStartupConfig();
  const realtimeConfig = startupConfig?.realtime?.voiceVideo;
  const enabled = realtimeConfig?.enabled === true;
  const allowVideo = realtimeConfig?.allowVideo === true;

  const {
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
  } = useRealtimeVoiceVideo({
    enabled,
    allowVideo,
    conversationId,
    config: realtimeConfig,
  });

  const statusTone = useMemo(() => {
    if (error) return 'border-red-400 bg-red-50 text-red-900 dark:bg-red-950/20';
    if (session?.status === 'ended') return 'border-slate-400 bg-slate-100 text-slate-700';
    if (session) return 'border-emerald-400 bg-emerald-50 text-emerald-900 dark:bg-emerald-950/20';
    return 'border-border-light bg-surface-secondary text-text-secondary';
  }, [error, session]);

  if (!enabled) {
    return null;
  }

  const isActive = session && session.status !== 'ended';

  return (
    <div
      className={cn(
        'mt-2 rounded-2xl border border-border-light bg-surface-secondary/80 p-3 shadow-sm backdrop-blur-sm',
        className,
      )}
    >
      <div className="flex items-center justify-between gap-3">
        <div className="flex min-w-0 items-center gap-2">
          <span className="inline-flex h-8 w-8 items-center justify-center rounded-full bg-secondary text-foreground">
            <Radio className="h-4 w-4" aria-hidden="true" />
          </span>
          <div className="min-w-0">
            <div className="truncate text-sm font-semibold text-text-primary">Realtime voice/video</div>
            <div className="truncate text-xs text-text-tertiary">
              {session?.roomName || 'Private session broker ready'}
            </div>
          </div>
        </div>

        <div className="flex items-center gap-2">
          {allowVideo ? (
            <span className="inline-flex items-center gap-1 rounded-full border border-border-light px-2 py-1 text-[11px] text-text-secondary">
              <Video className="h-3.5 w-3.5" aria-hidden="true" />
              Video
            </span>
          ) : (
            <span className="inline-flex items-center gap-1 rounded-full border border-border-light px-2 py-1 text-[11px] text-text-secondary">
              <Mic className="h-3.5 w-3.5" aria-hidden="true" />
              Audio
            </span>
          )}
          <button
            type="button"
            onClick={isActive ? () => void stopSession() : () => void startSession()}
            className={cn(
              'inline-flex items-center gap-2 rounded-full px-3 py-1.5 text-xs font-medium transition-colors',
              isActive
                ? 'border border-border-light bg-white text-text-primary hover:bg-surface-hover'
                : 'bg-primary text-white hover:bg-primary/90',
            )}
          >
            {isStarting || isStopping ? (
              <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
            ) : isActive ? (
              <Square className="h-3.5 w-3.5" aria-hidden="true" />
            ) : (
              <MicOff className="h-3.5 w-3.5" aria-hidden="true" />
            )}
            {isActive ? 'End session' : 'Start voice room'}
          </button>
        </div>
      </div>

      <div className={cn('mt-3 rounded-xl border px-3 py-2 text-xs', statusTone)}>
        <div className="flex flex-wrap items-center gap-3">
          <span>
            Status: <strong>{session?.status ?? 'idle'}</strong>
          </span>
          <span>
            Worker: <strong>{realtimeConfig?.workerMode ?? 'livekit'}</strong>
          </span>
          <span>
            Room: <strong>{connectionState}</strong>
          </span>
          <span>
            Peers: <strong>{participantCount}</strong>
          </span>
          <span>
            Media: <strong>{mediaState}</strong>
          </span>
          <span>
            Video: <strong>{allowVideo ? 'enabled' : 'disabled'}</strong>
          </span>
          {session?.conversationId ? (
            <span className="truncate">
              Convo: <strong>{session.conversationId}</strong>
            </span>
          ) : null}
        </div>
        {error ? <div className="mt-2 font-medium text-red-800">{error}</div> : null}
      </div>

      {session ? (
        <div className="mt-3">
          <div className="mb-2 text-xs font-semibold uppercase tracking-wide text-text-tertiary">
            Live transcript
          </div>
          {transcript.length > 0 ? (
            <ul className="space-y-2">
              {transcript.slice(-5).map((event) => (
                <RealtimeEventItem key={event.id} event={event} />
              ))}
            </ul>
          ) : (
            <div className="rounded-xl border border-dashed border-border-light px-3 py-4 text-sm text-text-tertiary">
              Session is ready. Event streaming will appear here once the broker or worker emits
              transcript updates.
            </div>
          )}
        </div>
      ) : (
        <div className="mt-3 rounded-xl border border-dashed border-border-light px-3 py-4 text-sm text-text-tertiary">
          This is gated behind the private realtime feature flag and will stay hidden unless the
          deployment enables it.
        </div>
      )}
    </div>
  );
}
