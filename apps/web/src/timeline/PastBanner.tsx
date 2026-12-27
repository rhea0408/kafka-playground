/**
 * Banner on the canvas while the past is shown (M4b-T6, B6; wireframes 03 and 03b: 808 × 44,
 * `--color-status`, white text, 32 px white buttons). It says which moment is shown and offers the
 * two ways out of the read-only past: back to the live run as it was, or continue from here, which
 * drops the recorded run after this moment (and says how much).
 */

import { formatSimTime } from '@kp/engine';
import { useActions } from '../actions/actions-context.tsx';
import { PREVIEW_REASON, REBUILDING_REASON } from '../sim/protocol.ts';
import { useSimStore } from '../stores/sim-store.ts';
import { editButtonProps } from './read-only.ts';
import { approxTime } from './scrub.ts';

const BUTTON =
  'h-8 shrink-0 rounded px-3 text-[12px] font-medium text-status bg-surface hover:bg-muted ' +
  'focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-surface ' +
  'aria-disabled:cursor-not-allowed aria-disabled:bg-surface/60';

/** What the banner's heading says. */
export function bannerText(state: {
  readonly t: number;
  readonly liveT: number;
  readonly previewing: boolean;
  readonly rebuild: { readonly progress: number } | null;
}): string {
  if (state.rebuild !== null) {
    return `VIEWING THE PAST · Rebuilding… ${String(Math.floor(state.rebuild.progress * 100))}%`;
  }
  const at = state.previewing ? approxTime(state.t) : formatSimTime(state.t);
  return `VIEWING THE PAST · ${at} of ${formatSimTime(state.liveT)}`;
}

export function PastBanner() {
  const actions = useActions();
  const t = useSimStore((s) => s.t);
  const liveT = useSimStore((s) => s.liveT);
  const mode = useSimStore((s) => s.mode);
  const rebuild = useSimStore((s) => s.rebuild);
  const previewing = useSimStore((s) => s.previewing);
  if (mode !== 'past' && rebuild === null) return null;

  const blocked = rebuild !== null ? REBUILDING_REASON : previewing ? PREVIEW_REASON : null;
  const drops = Math.max(liveT - t, 0);
  const continueTitle = `Make this moment the live run. The recorded ${formatSimTime(drops)} after it are dropped.`;
  return (
    <section
      aria-label="Viewing the past"
      data-testid="past-banner"
      className="flex h-11 w-[808px] max-w-full items-center gap-3 rounded-md bg-status px-3 text-[13px] text-surface"
    >
      <strong role="status" className="truncate font-semibold">
        {bannerText({ t, liveT, previewing, rebuild })}
      </strong>
      <button
        type="button"
        className={`${BUTTON} ml-auto`}
        title="Return to the live run as it was, paused."
        onClick={() => void actions.backToLive()}
      >
        Back to live
      </button>
      <button
        type="button"
        className={BUTTON}
        {...editButtonProps(blocked, continueTitle)}
        onClick={() => {
          if (blocked === null) void actions.continueFromHere();
        }}
      >
        Continue from here{rebuild === null ? ` (drops ${formatSimTime(drops)})` : ''}
      </button>
    </section>
  );
}
