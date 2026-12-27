/**
 * The past is read-only (M4b Q2, T6): while it is shown or rebuilt, every control that would change
 * the run is disabled with this reason as its tooltip, not hidden. The host refuses `dispatch` in
 * the past too, so a missed control only gets a refusal toast.
 */

import { useSimStore, type SimState } from '../stores/sim-store.ts';

export const PAST_READ_ONLY_REASON =
  'Read-only while viewing the past. Choose “Back to live” or “Continue from here” to change the run.';
export const REBUILD_READ_ONLY_REASON =
  'Read-only while the past is rebuilt. Wait for it, or choose “Back to live”.';

/** Why edits are disabled, or null when they are allowed. */
export function readOnlyReason(state: Pick<SimState, 'mode' | 'rebuild'>): string | null {
  if (state.rebuild !== null) return REBUILD_READ_ONLY_REASON;
  if (state.mode === 'past') return PAST_READ_ONLY_REASON;
  return null;
}

/** `readOnlyReason` of the current sim state. */
export function useReadOnly(): string | null {
  return useSimStore(readOnlyReason);
}

/**
 * Props for a button that changes the run: `aria-disabled` (still focusable, so its tooltip can
 * be read) and the reason as its title when read-only, else its usual title.
 */
export function editButtonProps(
  reason: string | null,
  title: string,
): { readonly title: string; readonly 'aria-disabled'?: true } {
  return reason === null ? { title } : { title: reason, 'aria-disabled': true };
}
