# UI Spec: layout, sizes, colors

Source of truth for layout is `docs/ui/wireframes/*.html` (open `index.html` in a browser). Purple tags in the wireframes give sizes and orange "ANIM" tags mark animations (see `animations.md`). This file restates the important numbers as text.

## Reference screen
- Design at **1440 × 900**; minimum supported **1366 × 768**. Desktop only for MVP.
- Side panels keep fixed widths; the canvas flexes to fill the remaining space.

## Level screen layout (Campaign) — screens 02, 03, 03b

| Region | Size (px) | Notes |
|---|---|---|
| Top bar | full width × 56 | Back link · level title · phase stepper (Learn / Break it / Fix / Real Lab opt.) · sim controls |
| Sim controls | buttons 40 × 40 (speed 56 × 40), gap 8 | Absolutely positioned: vertically centered, **8 px from right edge**. Same spot on every screen |
| Objectives strip | full width × 44 | Current objectives, progress counter, attempt count |
| Palette (left) | 240 wide | Items 208 × 56 (failure tools 208 × 44). Campaign shows unlocked items only; locked ones dashed |
| Canvas | remaining (≈ 840 × 600 at reference) | Dotted grid background |
| Right panel | 360 wide | Tabs: Properties · Code · Partition log. During a failure the first tab becomes "What went wrong" (Break it) or "Not quite" (failed fix) |
| Bottom panel | canvas width × 200 | **One tabbed component everywhere**: Event timeline · Event list · Lag chart |

Sandbox (screen 05): same, minus the objectives strip; palette and right panel are full height (844).

## Canvas node sizes
| Node | Size |
|---|---|
| Producer | 150 × 72 |
| Topic | 230 wide × (36 header + 48 per partition); with RF > 1, 62 per partition: each 40 px row gets a 14 px status line under it (M4 follow-up G-3) |
| Consumer group | 240 wide (220–240); header 36 with group id, state chip, generation and group lag ("group lag ≥ N · K uncommitted" while K partitions have no committed offset, "-" when none has one; M4-T0 F-5); one 216 × 40 row per member (8 px gap): line 1 consumer id, status (icon + word, including "⚠ left group" for a member that is out of the group but still processing, F-7) and lag badge ("lag ≥ N" likewise); line 2 partition chips (`P0 P2`, or "◇ Idle: no partition") and position / committed. While the coordinator still holds a member from an earlier life of the consumer (crashed, or killed and restarted), the row shows that member's partitions as dashed grey chips with "held · timeout in 6.2 s" (session countdown), or "held · waiting for rebalance" while its parked JoinGroup has no deadline yet (F-6), next to the new process's own chips; a member out of the group shows "still processing · pos N". Height 36 + 48 × members + 8 |
| Cluster frame | ≈ 778 × 150 (**not built in M4**: brokers stay separate nodes, M4 decisions T11-1) |
| Broker (M4-T11) | 226 wide; header with broker id; state chip (icon + word: ● Running, ⊘ Fenced, ◐ Shutting down, ■ Stopped, ✕ Crashed; danger colors when not running, tooltip explains the state); "Leads N · follows M"; "Coordinator: group…" while it leads a group's `__consumer_offsets` partition. Down: hatched fill (A6) |
| Topic partition row, replicas (M4-T11) | right column: leader badge `L b2` (or "⚠ offline"), one replica chip per replica (9 px mono, solid border in sync, dashed danger border + "·out" when out of the ISR, tooltip with LEO / HW / ELR). Shown only for RF > 1. **Status line** (14 px, under the row, right-aligned, RF > 1 only; M4 follow-up G-3): a danger chip "⚠ under min ISR · HW frozen" while the ISR is below min(min.insync.replicas, RF), otherwise a muted "under-replicated" chip while any replica is out of the ISR (neither while offline), and the "⚠ N lost" chip after acked records were truncated. Each has a tooltip explaining it |
| Controller chip (M4-T11) | top-right canvas panel, ≈ 170 wide, only with ≥ 2 brokers, pointer events pass through to the canvas: "KRaft controller", the read-only timers ("session 9 s · heartbeat 2 s"), "Fenced: …", "⚠ N offline", "N under-replicated"; danger border while any broker is fenced or a partition offline |
| Message dot | 16 px circle with key letter (A/B/C); replication dot 10 px |
| Log cell | 18 × 18 |
| Zoom controls | 160 × 40 (−, fit, +, map toggle) |
| Minimap | 160 × 84, bottom-right; **auto-shows only when content is off-screen**, 200 ms fade |
| Hover toolbar (broker) | 200 × 36: "✕ Kill (crash)" and "■ Stop (shutdown)" while up, "▶ Restart" while down; tooltips explain crash vs controlled shutdown (M4 Q3) |
| Warning toast | 340 × 40 |

## Overlays
| Element | Size |
|---|---|
| Concept card | 380 × 220 modal at step 2; collapses to a 210 × 32 chip |
| Predict card | canvas width − 64 × 76; answer buttons 96 × 44 |
| Auto-pause / replay banner | canvas width − 32 × 44, dark |
| Past banner (M4b-T6) | 808 × 44 (at most canvas width − 32), 16 px from the canvas's top left, `--color-status`: "VIEWING THE PAST · 00:41.200 of 01:05.000" ("≈ 00:41" while previewing, "Rebuilding… 60%" while rebuilding), then two white 32 px buttons, "Back to live" and "Continue from here (drops 00:23.800)" (disabled with the reason while previewing or rebuilding). The controller chip moves below it while it is shown |
| Debrief modal | 720 × auto (fits content), centered, 50% scrim behind |
| Debrief buttons | 160–220 × 48 |

## Bottom panel contents
- **Event timeline** (M4b-T5, T6): axis inset 40 px each side, at y = 54 of the 164 px content; markers 2 × 18 (danger 4 × 34 with a bold "⚠" label, your changes 2 × 12 grey), labels in two rows (danger first, no overlap), tick labels in 9 px mono at the bottom, "t = mm:ss.mmm" top left. Playhead 2 × 60 in `--color-primary` with a 14 × 50 scrubber handle (`role="slider"`, `aria-valuetext` "41 seconds, after b1 crashed"; ← / → 1 s, Shift+← / → markers, Home, End, Esc). Clicking the axis or a marker rewinds there.
- **Read-only past** (M4b-T6): palette items, hover-toolbar buttons and the properties form stay visible but disabled, with the reason as tooltip or a visible note; connecting, dropping, deleting and dragging nodes are off. Selecting, hovering, the minimap and the partition log work.
- **Lag chart** (M4b-T7): uPlot plot plus a 184 px legend on the right (group, line style, current lag, one sentence on what lag is). Groups alternate `--color-status` / `--color-primary` with solid, dashed, dash-dot and long-dash lines and a direct label at the line end; an unknown-lag stretch is dotted ("at least n"); a group with no committed offset has a gap, never 0. Failures are thin `--color-danger` lines with "⚠"; the viewed moment is a 2 px primary line. Empty state: "No consumer group yet".

## Right panel contents
- **Properties**: field rows 328 × 56. Topic shows stat tiles (104 × 48), partitions stepper with warning, RF, min.insync.replicas, retention, cleanup.policy, consumers, Delete. See 05b.
- **Code**: language tabs Java · Go · CLI (328 × 32); code block scrolls horizontally; changed line highlighted; per-line explanation tooltip. See 05.
- **Partition log**: partition picker (328 × 32), summary (leader/replicas/ISR/LEO/HW/committed), replica table (broker, role, in sync / ELR, LEO, HW; M4), truncated-records list (struck through, "acknowledged lost"; M4), key filter + Follow toggle, rows 328 × 28, marker rows 328 × 22 (group committed offset, high-watermark). See 05c.

## Color tokens
| Token | Value | Used for |
|---|---|---|
| `--color-primary` | `#0d6efd` | Primary buttons (filled), secondary buttons (outline + text), active Play, stars, progress bars, completed/current level nodes, active tab/phase pill, guided highlight, pins, the timeline playhead and scrubber (M4b-T5: the wireframes' orange `#ea7a35` has no token, and orange stays reserved for danger) |
| `--color-muted` | `#e9ecef` | Tags/chips, stat tiles, disabled buttons, locked worlds, missed stars, hint/takeaway boxes |
| `--color-surface` | `#ffffff` | Page, canvas, panels, objectives strip |
| `--color-status` | `#212529` | Status banners (PAUSED / REPLAY), hover toolbar |
| `--color-danger` | `#c2410c` (text `#9a3412`, bg `#fff4ec`) | Lost records, failed objectives, failing broker pulse, warnings, danger markers on the event timeline (always with size, bold text and ⚠ as well) |
| `--color-border` | `#9a9a9a` / `#cccccc` | Panel borders / dividers |
| Key colors | greys + letter labels | Message keys; never rely on color alone |

Info tags (e.g. "Unlocked: acks = all") are flat `#e9ecef`, monospace, no border, **not clickable**. Anything that looks like a pill with a border must be a button.

## Accessibility rules
- Color is never the only signal (letters on key dots, icons/labels on broker state, dashed border = out of ISR).
- Text contrast WCAG AA. Respect `prefers-reduced-motion` (see animations.md).
- Real `<button>`/`<a>`/`<label>` elements; icon-only buttons need `aria-label`.
