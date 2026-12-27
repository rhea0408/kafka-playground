// @vitest-environment jsdom
import { TopicSchema } from '@kp/schema';
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { ReactFlowProvider } from '@xyflow/react';
import type { ReactNode } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { ActionsProvider } from '../actions/actions-context.tsx';
import type { Actions } from '../actions/actions.ts';
import { Palette } from '../components/layout/Palette.tsx';
import { PropertiesPanel } from '../properties/PropertiesPanel.tsx';
import { PREVIEW_REASON, REBUILDING_REASON } from '../sim/protocol.ts';
import { resetSimStore, useSimStore } from '../stores/sim-store.ts';
import {
  INITIAL_TOPOLOGY_STATE,
  resetTopologyStore,
  withComponentAdded,
} from '../stores/topology-store.ts';
import { resetUiStore, select } from '../stores/ui-store.ts';
import { bannerText, PastBanner } from './PastBanner.tsx';
import { PAST_READ_ONLY_REASON, readOnlyReason, REBUILD_READ_ONLY_REASON } from './read-only.ts';

function fakeActions() {
  const ok = { ok: true } as const;
  return {
    backToLive: vi.fn(() => Promise.resolve()),
    continueFromHere: vi.fn(() => Promise.resolve(ok)),
    addComponent: vi.fn(() => Promise.resolve({ ok: true as const, id: 'x' })),
    removeComponent: vi.fn(() => Promise.resolve(ok)),
    updateConfig: vi.fn(() => Promise.resolve(ok)),
  };
}
let actions = fakeActions();

function Providers({ children }: { children: ReactNode }) {
  return (
    <ActionsProvider actions={actions as unknown as Actions}>
      <ReactFlowProvider>{children}</ReactFlowProvider>
    </ActionsProvider>
  );
}

const past = (patch: Partial<ReturnType<typeof useSimStore.getState>> = {}) => {
  act(() => {
    useSimStore.setState({ mode: 'past', t: 41_200, liveT: 65_000, ...patch });
  });
};

beforeEach(() => {
  actions = fakeActions();
  resetSimStore();
  resetUiStore();
  resetTopologyStore();
});
afterEach(cleanup);

describe('read-only reason (M4b-T6)', () => {
  it('past and rebuild are read-only, live is not', () => {
    expect(readOnlyReason({ mode: 'live', rebuild: null })).toBeNull();
    expect(readOnlyReason({ mode: 'past', rebuild: null })).toBe(PAST_READ_ONLY_REASON);
    // A rebuild started from live is read-only too.
    expect(readOnlyReason({ mode: 'live', rebuild: { progress: 0.2 } })).toBe(
      REBUILD_READ_ONLY_REASON,
    );
  });
});

describe('<PastBanner>', () => {
  it('is not shown while live', () => {
    render(<PastBanner />, { wrapper: Providers });
    expect(screen.queryByTestId('past-banner')).toBeNull();
  });

  it('says which moment is shown and what continuing drops', () => {
    render(<PastBanner />, { wrapper: Providers });
    past();
    expect(screen.getByRole('status').textContent).toBe(
      'VIEWING THE PAST · 00:41.200 of 01:05.000',
    );
    fireEvent.click(screen.getByRole('button', { name: 'Back to live' }));
    expect(actions.backToLive).toHaveBeenCalledTimes(1);
    const cont = screen.getByRole('button', { name: 'Continue from here (drops 00:23.800)' });
    expect(cont.getAttribute('aria-disabled')).toBeNull();
    fireEvent.click(cont);
    expect(actions.continueFromHere).toHaveBeenCalledTimes(1);
  });

  it('while previewing: "≈" and Continue disabled with the reason', () => {
    render(<PastBanner />, { wrapper: Providers });
    past({ previewing: true });
    expect(screen.getByRole('status').textContent).toBe('VIEWING THE PAST · ≈ 00:41 of 01:05.000');
    const cont = screen.getByRole('button', { name: /Continue from here/ });
    expect(cont.getAttribute('aria-disabled')).toBe('true');
    expect(cont.getAttribute('title')).toBe(PREVIEW_REASON);
    fireEvent.click(cont);
    expect(actions.continueFromHere).not.toHaveBeenCalled();
  });

  it('while rebuilding: progress, Back to live still works, Continue waits', () => {
    render(<PastBanner />, { wrapper: Providers });
    past({ rebuild: { progress: 0.6 } });
    expect(screen.getByRole('status').textContent).toBe('VIEWING THE PAST · Rebuilding… 60%');
    const cont = screen.getByRole('button', { name: 'Continue from here' });
    expect(cont.getAttribute('title')).toBe(REBUILDING_REASON);
    fireEvent.click(cont);
    expect(actions.continueFromHere).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole('button', { name: 'Back to live' }));
    expect(actions.backToLive).toHaveBeenCalledTimes(1);
  });

  it('bannerText floors the progress', () => {
    expect(bannerText({ t: 0, liveT: 0, previewing: false, rebuild: { progress: 0.999 } })).toBe(
      'VIEWING THE PAST · Rebuilding… 99%',
    );
  });
});

describe('controls in the past', () => {
  it('palette items stay visible and focusable but neither add nor drag', () => {
    render(<Palette />, { wrapper: Providers });
    past();
    const producer = screen.getByRole('button', { name: 'Producer' });
    expect(producer.getAttribute('aria-disabled')).toBe('true');
    expect(producer.getAttribute('title')).toBe(PAST_READ_ONLY_REASON);
    expect(producer.getAttribute('draggable')).toBe('false');
    fireEvent.click(producer);
    expect(actions.addComponent).not.toHaveBeenCalled();
    const setData = vi.fn();
    fireEvent.dragStart(producer, { dataTransfer: { setData } });
    expect(setData).not.toHaveBeenCalled();
  });

  it('the properties form is disabled as a whole, with a visible note', () => {
    resetTopologyStore(
      withComponentAdded(INITIAL_TOPOLOGY_STATE, TopicSchema.parse({ kind: 'topic', id: 't1' }), {
        x: 0,
        y: 0,
      }),
    );
    render(<PropertiesPanel />, { wrapper: Providers });
    act(() => {
      select({ nodeIds: ['t1'], edgeIds: [] });
    });
    expect(screen.queryByTestId('read-only-note')).toBeNull();
    past();
    expect(screen.getByTestId('read-only-note').textContent).toBe(PAST_READ_ONLY_REASON);
    const remove = screen.getByRole('button', { name: 'Delete topic' });
    expect(remove.matches(':disabled')).toBe(true);
    fireEvent.click(remove);
    expect(actions.removeComponent).not.toHaveBeenCalled();
    for (const input of screen.getByTestId('properties-panel').querySelectorAll('input, select')) {
      expect(input.matches(':disabled')).toBe(true);
    }
    act(() => {
      useSimStore.setState({ mode: 'live' });
    });
    expect(remove.matches(':disabled')).toBe(false);
  });
});
