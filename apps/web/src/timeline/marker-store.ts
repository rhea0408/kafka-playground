/**
 * markerStore: the live run's timeline markers on the main thread (M4b-T4), fed by sim frames.
 * Only live frames add markers, so watching the past never adds them twice. A branch drops the
 * markers of the dropped future (by event seq); init / reset clear them.
 */

import { create } from 'zustand';
import type { SimFrame } from '../sim/protocol.ts';
import { MarkerLog, type Marker } from './markers.ts';

export interface MarkerState {
  /** Every marker, internal-topic ones included (see `visibleMarkers`), oldest first. */
  readonly markers: readonly Marker[];
  /** Increases on every change; merged markers change in place, so compare this. */
  readonly version: number;
}

let log = new MarkerLog();

export const useMarkerStore = create<MarkerState>()(() => ({ markers: [], version: 0 }));

function publish(): void {
  useMarkerStore.setState({ markers: [...log.markers], version: log.version });
}

/** Feeds one frame (call after `applySimFrame`). */
export function applyMarkerFrame(frame: SimFrame): void {
  if (frame.kind === 'full') {
    switch (frame.reason) {
      case 'init':
        log.clear();
        publish();
        return;
      case 'subscribe':
        // A (re)subscribed page: rebuild from the history it was given, if it shows the live run.
        if (frame.mode === 'live') {
          log.clear();
          log.add(frame.history);
          publish();
        }
        return;
      case 'branch': {
        // The history ends with the last event of the branch; everything later was dropped.
        log.truncateAfterSeq(frame.history.at(-1)?.seq ?? -1);
        publish();
        return;
      }
      case 'preview':
      case 'past':
      case 'live':
        return;
    }
  }
  if (frame.mode !== 'live') return;
  if (log.add(frame.events)) publish();
}

export function resetMarkerStore(): void {
  log = new MarkerLog();
  useMarkerStore.setState({ markers: [], version: 0 }, true);
}
