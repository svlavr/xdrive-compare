# XDrive benchmark archive

**[Open the full report with charts and results by variant](overview.md)**

[Русская версия](../ru/README.md)

The archive includes local fixtures and live Google Drive runs for author versions `.110` through `.132`.

The public data contains **224 runs**. The ledger retains startup diagnoses, partial transfers and controls. The tested variants are documented in **49** draft PRs in this fork, plus **2** previously merged author PRs and a setup-only report.

## Main findings

- **Short HTTPS requests on retained TLS.** `.110` measured 1.515–1.680 s in four control runs. Q-joint measured 4.152–4.255 s in the short-run profile. See the [complete comparison](overview.md) for environments and controls.
- **Two 64 MiB downloads.** Both payloads verified in seven of nine sustained Q attempts. The final pilot took 54.271 s to deliver both files, with 5.291 s retained and 11.067 s fresh first-byte time. This final configuration has one live pilot observation.
- **Drive API.** Captured media GET and HTTP outcomes are reported separately from estimated quota units.

## Charts

![Warm HTTPS response and response after idle](../charts/01-warm-and-idle.png)

![Sustained Q and partial attempts](../charts/03-q-sustained.png)

![Estimated quota and captured HTTP 403](../charts/09-drive-quota.png)

- [Warm HTTPS response and response after idle](../charts/01-warm-and-idle.png)
- [Short Q gate](../charts/02-q-short.png)
- [Sustained Q results and partial attempts](../charts/03-q-sustained.png)
- [Daily 2 × 64 MiB traffic](../charts/04-daily.png)
- [Version and interval changes](../charts/05-versions-and-intervals.png)
- [.110 and .121 repeated comparisons](../charts/06-legacy-110-121.png)
- [Upload recovery and sender window](../charts/07-recovery-124.png)
- [Adaptive and fixed modes](../charts/08-adaptive.png)
- [Estimated quota and recorded HTTP 403](../charts/09-drive-quota.png)
- [First refusal and continuous PAD](../charts/10-drive-refusal-and-padding.png)
- [Paired Drive API probes](../charts/11-drive-api.png)
- [Short-response timing model](../charts/12-short-latency-model.png)
- [INIT and ACK stalls](../charts/13-ordered-stalls.png)
- [Early live and local tests](../charts/14-early-and-local.png)
- [GET windows and launch intervals](../charts/15-api-window-and-cadence.png)

## Baseline and family reports

- [`.110`](builds/110-0.md) — 60 application ledger rows, 2 separate build reports.
- [`.112`](builds/112-0.md) — 0 application ledger rows, 6 separate build reports.
- [`.113`](builds/113-0.md) — 0 application ledger rows, 5 separate build reports.
- [`.115`](builds/115-0.md) — 7 application ledger rows, 0 separate build reports.
- [`.116`](builds/116-0.md) — 32 application ledger rows, 4 separate build reports.
- [`.119`](builds/119-0.md) — 1 application ledger rows, 0 separate build reports.
- [`.120`](builds/120-0.md) — 15 application ledger rows, 14 separate build reports.
- [`.121`](builds/121-0.md) — 32 application ledger rows, 0 separate build reports.
- [`.123`](builds/123-0.md) — 5 application ledger rows, 0 separate build reports.
- [`.124`](builds/124-0.md) — 14 application ledger rows, 7 separate build reports.
- [`.125`](builds/125-0.md) — 39 application ledger rows, 12 separate build reports.
- [`.126`](builds/126-0.md) — 3 application ledger rows, 1 separate build reports.
- [`.127`](builds/127-0.md) — 4 application ledger rows, 0 separate build reports.
- [`.128`](builds/128-0.md) — 1 application ledger rows, 0 separate build reports.
- [`.129`](builds/129-0.md) — 5 application ledger rows, 1 separate build reports.
- [`.132`](builds/132-0.md) — 4 Chrome runs, two on the fixture and two navigating ordinary web pages.
- [Early runs with no verified release identifier](builds/unassigned.md)

## Tested builds and PRs

- [110.H1](builds/110-h1.md) — XDrive: Experiment with native .110 bulk sizing · [PR](https://github.com/svlavr/xdrive-compare/pull/16)
- [110.H2](builds/110-h2.md) — XDrive: Require a stable native cap during .110 size trials · [PR](https://github.com/svlavr/xdrive-compare/pull/17)
- [112.R1](builds/112-r1.md) — Compare skipping the redundant XDrive 112 EMPTY acknowledgment write · [PR](https://github.com/svlavr/xdrive-compare/pull/1)
- [112.R2](builds/112-r2.md) — Stream XDrive 112 Drive multipart request bodies · [PR](https://github.com/svlavr/xdrive-compare/pull/2)
- [112.R3](builds/112-r3.md) — Compare CRC-free XDrive 112 framing · [PR](https://github.com/svlavr/xdrive-compare/pull/3)
- [112.R4](builds/112-r4.md) — Compare compact 25-byte XDrive 112 data frames · [PR](https://github.com/svlavr/xdrive-compare/pull/4)
- [112.R5](builds/112-r5.md) — Compare compact 29-byte XDrive 112 data frames with CRC · [PR](https://github.com/svlavr/xdrive-compare/pull/5)
- [112.R6](builds/112-r6.md) — Compare one XDrive 112 header per Drive object · [PR](https://github.com/svlavr/xdrive-compare/pull/6)
- [113.I1](builds/113-i1.md) — Reduce XDrive 113 Google Drive buffer copies and allocations · [PR](https://github.com/svlavr/xdrive-compare/pull/8)
- [113.R1](builds/113-r1.md) — Compare integrated Drive multipart streaming and EMPTY receipts on XDrive 113 · [PR](https://github.com/svlavr/xdrive-compare/pull/7)
- [113.R2](builds/113-r2.md) — Compare XDrive 113 writer-owned send buffers · [PR](https://github.com/svlavr/xdrive-compare/pull/9)
- [113.R3](builds/113-r3.md) — Compare XDrive 113 pooled output read buffers · [PR](https://github.com/svlavr/xdrive-compare/pull/10)
- [113.R4](builds/113-r4.md) — Compare exact demand-driven XDrive 113 receipt polling · [PR](https://github.com/svlavr/xdrive-compare/pull/11)
- [116.R1](builds/116-r1.md) — Compare single known-ID streaming reads on XDrive 116 · [PR](https://github.com/svlavr/xdrive-compare/pull/12)
- [116.R2](builds/116-r2.md) — Compare exact known-ID metadata fallback on XDrive 116 · [PR](https://github.com/svlavr/xdrive-compare/pull/13)
- [116.R3](builds/116-r3.md) — Compare XDrive 116 process-wide request pacing · [PR](https://github.com/svlavr/xdrive-compare/pull/14)
- [116.R4](builds/116-r4.md) — Compare XDrive 116 revision-only reads · [PR](https://github.com/svlavr/xdrive-compare/pull/15)
- [120.J1](builds/120-j1.md) — Compare short Drive publications through LIST metadata · [PR](https://github.com/svlavr/xdrive-compare/pull/32)
- [120.J10](builds/120-j10.md) — Compare an XDrive media probe for a listed heartbeat · [PR](https://github.com/svlavr/xdrive-compare/pull/41)
- [120.J11](builds/120-j11.md) — Compare a tick-budgeted predictive XDrive slot probe · [PR](https://github.com/svlavr/xdrive-compare/pull/42)
- [120.J2](builds/120-j2.md) — Probe known Drive IDs for short inline publications · [PR](https://github.com/svlavr/xdrive-compare/pull/33)
- [120.J3](builds/120-j3.md) — Compare a 4 KiB cutoff for short Drive metadata publications · [PR](https://github.com/svlavr/xdrive-compare/pull/34)
- [120.J4](builds/120-j4.md) — Compare inline startup payload in the first Drive slot · [PR](https://github.com/svlavr/xdrive-compare/pull/35)
- [120.J5](builds/120-j5.md) — Compare one delayed metadata probe for the ordered Drive head · [PR](https://github.com/svlavr/xdrive-compare/pull/36)
- [120.J6](builds/120-j6.md) — Pause empty Drive writes when one slot remains unread · [PR](https://github.com/svlavr/xdrive-compare/pull/37)
- [120.J7](builds/120-j7.md) — Compare first-slot inline payload with earlier empty-write backpressure · [PR](https://github.com/svlavr/xdrive-compare/pull/38)
- [120.J8](builds/120-j8.md) — Compare metadata-only lookup for the ordered XDrive head · [PR](https://github.com/svlavr/xdrive-compare/pull/39)
- [120.J9](builds/120-j9.md) — Compare ordered-head Drive metadata and revision lookup · [PR](https://github.com/svlavr/xdrive-compare/pull/40)
- [120.K1](builds/120-k1.md) — Compare client-created ten-slot Drive read windows · [PR](https://github.com/svlavr/xdrive-compare/pull/43)
- [120.K2](builds/120-k2.md) — Compare slower retries for speculative ten-slot Drive reads · [PR](https://github.com/svlavr/xdrive-compare/pull/44)
- [120.K3](builds/120-k3.md) — Reproduce the proposed ten-slot Drive window · [PR](https://github.com/anonymously-hidden/Xray-core/pull/3)
- [124.L1](builds/124-l1.md) — Compare bounded recovery of Drive slot creation after quota cooldown · test record
- [124.L2](builds/124-l2.md) — Compare pre-reserved IDs for both Drive slot banks · [PR](https://github.com/svlavr/xdrive-compare/pull/45)
- [124.L3](builds/124-l3.md) — Compare a 20-publication XDrive Drive frontier · [PR](https://github.com/svlavr/xdrive-compare/pull/46)
- [124.L4](builds/124-l4.md) — Compare a shared 125 ms Drive lookahead request budget · [PR](https://github.com/svlavr/xdrive-compare/pull/47)
- [124.L5](builds/124-l5.md) — Compare resumable Drive updates for larger XDrive frames · [PR](https://github.com/svlavr/xdrive-compare/pull/48)
- [124.L6](builds/124-l6.md) — Compare exact Drive update confirmation after resumable interruption · [PR](https://github.com/svlavr/xdrive-compare/pull/49)
- [124.L7](builds/124-l7.md) — Recover Drive writes and bound XDrive request pressure · [PR](https://github.com/anonymously-hidden/Xray-core/pull/4)
- [125.A1](builds/125-a1.md) — XDrive: Bound stalled resumable upload initialization · [PR](https://github.com/svlavr/xdrive-compare/pull/24)
- [125.B1](builds/125-b1.md) — XDrive: Separate ordered publication credit from exact reuse · [PR](https://github.com/svlavr/xdrive-compare/pull/22)
- [125.B2](builds/125-b2.md) — XDrive: Keep Q slot reuse fenced while widening logical credit · [PR](https://github.com/svlavr/xdrive-compare/pull/25)
- [125.C1+D1](builds/125-c1-d1.md) — XDrive: Compare short-path receipts and first flush · [PR](https://github.com/svlavr/xdrive-compare/pull/23)
- [125.F1](builds/125-f1.md) — XDrive: Learn a bounded retry horizon from Drive service · [PR](https://github.com/svlavr/xdrive-compare/pull/26)
- [125.F2](builds/125-f2.md) — XDrive: Retain a baseline through brief directional silence · [PR](https://github.com/svlavr/xdrive-compare/pull/27)
- [125.G1](builds/125-g1.md) — XDrive: Compare adaptive .125 publication sizes · [PR](https://github.com/svlavr/xdrive-compare/pull/28)
- [125.G2](builds/125-g2.md) — XDrive: Expire stale and quota-crossing writer samples · [PR](https://github.com/svlavr/xdrive-compare/pull/29)
- [125.M1](builds/125-m1.md) — XDrive: Record Drive HTTP and receive window timing · [PR](https://github.com/svlavr/xdrive-compare/pull/18)
- [125.N1](builds/125-n1.md) — XDrive: Compare an 80 ms initial read stagger · [PR](https://github.com/svlavr/xdrive-compare/pull/19)
- [125.O1](builds/125-o1.md) — XDrive: Compare 256 KiB healthy credit size growth · [PR](https://github.com/svlavr/xdrive-compare/pull/20)
- [125.P1](builds/125-p1.md) — XDrive: Compare multipart at the 512 KiB fallback size · [PR](https://github.com/svlavr/xdrive-compare/pull/21)
- [126.M1](builds/126-m1.md) — XDrive: Trace Drive operations on the fixed-clock baseline · [PR](https://github.com/svlavr/xdrive-compare/pull/30)
- [129.E1](builds/129-e1.md) — XDrive: Compare an adaptive or fixed receive lookahead · [PR](https://github.com/svlavr/xdrive-compare/pull/31)

## Data downloads

- [Runs](../data/runs.csv), [application observations](../data/request-results.csv), and [run-to-build index](../data/build-runs.csv). Join the exports on `public_id`. The run-to-build index distinguishes an exact executable match from a related comparison.
- [Direct Drive probes](../data/drive-api-probes.csv), [LIST snapshots](../data/drive-api-snapshots.csv), [API requests by phase](../data/drive-api-phases.csv), and [quota estimates](../data/drive-quota.csv). A zero means zero captured events. A blank means a comparable count is unavailable.
- [Go benchmark samples](../data/go-benchmarks.csv) and [full comparative report](overview.md).

## Adding a measured build

`125.0` denotes the author control. In `125.A1`, `125` is the base version, `A` identifies the change, and `1` is the revision. Add settings of one executable to its existing report. Use a new build identifier for changed source or a new base, and keep the original historical PR base.

A is INIT retry. B is split ACK credit. C is metadata ACK. D is early flush. E is receive lookahead. F is retry adaptation. G and H are writer sizing on `.125` and `.110`. I is buffers. J is inline publication and its variants. K is the ten-slot window. L is `.124` write confirmation and bounds. M is instrumentation. N is stagger. O is the growth step. P is multipart. R is early framing and I/O variants. `125.C1+D1` records its combined build explicitly.

Keep existing `public_id` values and assign the next ID to new runs. Record the source, artifact SHA-256, environment, settings and outcomes in both language folders. Append the run to the shared ledgers. Keep browser modes in the report for the same executable. Store detailed exports under `data/` with the `public_id` in the filename, for example `run-220-chrome-timing.csv`. Publish page aliases, VPS roles and elapsed times. Keep source URLs, locations and wall-clock timestamps local. Then update the summary and relevant charts. Preserve `reports/xdrive/` when synchronizing `main` with the author.

## Entries without a separate code PR

- [124.L1](builds/124-l1.md) stopped during preparation before an application measurement. Retry v1 also lacks a matching completed execution record.
- The `.109` recovery note proposes an experiment without a corresponding owned implementation. Stock controls and direct Drive API probes are recorded as comparison evidence. Settings of an identical executable are modes in that build report.
