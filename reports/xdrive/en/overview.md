# XDrive benchmark report

[Русская версия](../ru/overview.md)

The archive covers 224 recorded launches, 3,497 request or transfer observations, 408 direct Drive API observations, 38 LIST snapshots, 48 Go benchmark samples and 965,630 normalized peer trace rows through 2 December 2026. Repeated copies of an observation in a summary remain one observation. The primary evidence is the original run receipt, the application observation or the explicit HTTP response. The run IDs in the [complete ledger](../data/runs.csv) identify each source.

[Report index, build reports and data downloads](README.md)

## Decision

- **The new transport did not beat `.110` for small HTTPS requests on established TLS.** Four modern native `.110` references measured warm run medians of **1.515–1.680 s**. Q-joint in the short gate measured **4.152–4.255 s**. Recently reused connections therefore still took about **2.5–2.8×** as long in the newer observations. The daily and 192 MiB recipes include stronger `.110`/`.125 A` comparisons on the same live topology. The Q-short fixture has no contemporaneous `.110` control.
- **Q-joint improved the same-binary 2 × 2 MiB test.** On fresh SOCKS/TLS, **9.959 s → 8.759/8.782 s**. Retained medians during both bodies improved from **4.523 s → 3.990/4.061 s**. Both hashes and the actual probes passed. The 30 s idle holdout measured **4.008 s** after the gap and **8.619 s** fresh under load. It had no same-Q stock counterpart at that gap.
- **Q-joint did not sustain the advantage at 2 × 64 MiB unpaced.** The first run completed the two files in **48.700 s** and took **11.605 s fresh / 6.328 s retained**, both slower foreground readings than the first Q-stock run (**10.289 / 5.360 s**). The reverse run remained partial at **70.44 / 128 MiB**. The series had **7/9 exact bulk completions**, including both original Q-stock controls.
- **The final integrated Q-stock pilot delivered a useful bounded improvement.** The bounded INIT retry plus logical split credit completed **128 MiB in 54.271 s**, with **11.067 s fresh**, **5.291 s retained**, **3.867/3.838 s** after 5/30 s quiet, and **3,641 media GET starts, 0 captured 403 and 0 captured 429**. The **8/8 retained and 1/1 fresh** offers finished within both bodies. One run establishes operation of this variant and leaves long-run stability and short responsiveness open.
- **Keep alternative controls for their demonstrated use.** Q-joint is supported for the measured paced gate. Q-stock with INIT and split credit is the integrated sustained pilot. The daily objective and general policy promotion remain open. `.110` is the response benchmark for this decision.

![Warm response and wake](../charts/01-warm-and-idle.png)

## What the archive includes

The latest campaign supplied **64 recorded starts** on two VPS and real Google Drive. **58** reached the application runner. Among them **51** recorded exit zero and **7** did not. **52** receipts contain verified bodies. Exit status and integrity remain separate. The older two-VPS archive adds **95** records, including **21** version/candidate receipts and **74** earlier serialized trial records. The one-host archive contributes **23 live Drive** and **36 fixture** records. Direct API probes and implementation-only views have separate ledgers. Early implementation fixture summaries and Go microbenchmarks are recorded separately from application runs.

## Chrome control for .132

Two Chrome runs were recorded on two VPSs through Google Drive. In the clean control the document started in **13.54 s** cold, **4.44 s** warm, and **5.91 s** during two 16 MiB downloads. All 40 page assets and both downloads verified. [Baseline 132.0](builds/132-0.md)

Both versions completed every normal-page navigation in two paired passes. `.110` reached the load event first in all eight paired navigations. The heavier first page loaded in **24.70–26.36 s** on `.110` and **36.24–36.41 s** on `.132` with nearly identical Chrome transfer volume. [Comparison of .110 and .132](builds/132-0.md#ordinary-web-navigation)

## Historical `.110` and `.121` on the two VPS

In the repeated series each build had ten trials per recipe. Elapsed medians below use only completed, byte-verified transfers. Counts keep partial trials in the denominator.

- **6 MiB.** `.110` completed **10/10**, median **9.158 s**. `.121` completed **8/10**, median **43.939 s** among those eight. Warm medians across the run medians were **1.566 / 4.380 s**. The earlier **19.897 s** `.110` result is a different saved control with its own measurement settings.
- **2 × 64 MiB.** Both delivered exact bodies in **10/10** observations. Medians were **44.708 / 257.477 s**. The full scenario, including usable concurrent probes, passed **10/10** for `.110` and **5/10** for `.121`. Warm medians were **1.632 / 4.168 s**. The old in-load aggregate is tied to that harness and must not be mixed with a current Q retained median.
- **4 × 16 MiB.** `.110` completed **10/10**, median **26.659 s**. `.121` completed **3/10**, median **173.262 s** for those three. Warm medians were **1.688 / 4.246 s**. Treat the `.121` median with its 3/10 delivery rate.
- The `.121` long series captured **409** explicit HTTP 403 responses in 2 × 64 MiB and **458** in 4 × 16 MiB. The datasets track older text markers separately. A zero in a particular captured counter means zero recorded in that capture. Comparable complete request accounting for the stock `.110` references in the modern campaign was unavailable.

![Historical repeated comparison](../charts/06-legacy-110-121.png)

## Repair series and early design variants

- **Author `.123`.** Five older receipts reached no measured bulk stage on this setup. Their traces and outcomes are retained. The receipt data do not establish an application transfer speed.
- **Stock `.124`.** The archived 6 MiB attempt verified the use of H2 to Drive and stopped after **2.56 MiB**. Forcing H1.1 on `candidate-124-budget125` stopped the application request at TLS setup. Those probes did not isolate reuse of one particular Drive HTTP connection.
- **Resumable upload and sender frontier.** The direct provider fixture verified the exact 524,288-byte resumed payload. The `resume-confirm` 2 × 64 MiB run took **92.880 s**. On the related `resume32` candidate with the same 125 ms lookahead it took **53.635/55.919 s** on two saved runs. Run receipts preserve the exact scope. The 20-to-32 observation does not choose a count for every workload.
- **`.125 A` traced references.** **56.882/60.985 s** bulk and **5.603/6.375 s** retained in the pre-daily stress comparison. The stock `.125` stress run took **108.416 s**, retained **5.460 s**. Observed spread makes one fast run weak evidence of a universal speedup.
- **B stagger.** The two stress trials measured **79.293/79.954 s** bulk and **11.813/24.500 s** retained. Application foreground regressed. Actual observed first dispatch spacing was near 126 ms in the initial comparison.
- **C growth.** Bulk **66.678 s**, retained **5.189 s**. The growth branch did not activate and its effect remains unmeasured.
- **D multipart at the capped size.** Bulk **54.072/56.906 s**, retained **5.256/4.876 s**, with about **15–16% fewer active starts** in the archived matched accounting. This candidate trades off resumable offset recovery for affected writes. That change carries a separate correctness consequence.
- **`.126` padding.** All three captured attempts stopped before bulk with **31/26/31 HTTP 403**. For the traced attempt all 31 had a parsed quota reason and about **304,300** known units were observed in the preceding minute. The two stock attempts retain HTTP counts without a comparable weighted peak.
- **`.127` and `.128`.** `.127` removed idle writes, had four captured runs without the `.126` rate refusals and measured **89.881/108.981 s** in the two 2 × 64 MiB runs. `.128` measured **73.273 s** bulk and **6.666 s** retained in one pilot. The wire evolution changes more than one variable.

![Early recovery series](../charts/07-recovery-124.png)

![Later version and interval comparisons](../charts/05-versions-and-intervals.png)

## Daily 2 × 64 MiB

- The stock `.110` daily reference measured **45.138 s** bulk, **1.515 s** warm, **1.729/1.703 s** after 5/30 s, **5.897 s** retained and **11.892 s** for a fresh connection under both bodies.
- `.125 A` repeated with **58.044/57.174 s** bulk, **5.550/5.542 s** retained and **11.872/10.774 s** fresh. Quiet checks were **4.052/4.005 s** after 5 s and **4.367/4.265 s** after 30 s. It captured **3,574/3,537 GET** and **0/0** 403/429.
- Stock `.129` took **83.737 s** bulk with **17.316 s** retained, **1,153 GET** and no fresh offer in that pilot. The adaptive active attempt took **63.201 s** and **6.661/13.436 s** retained/fresh. Shadow took **67.081 s** and **6.504/12.997 s**. Those active and shadow points use the same test binary as fixed2.
- `.129 fixed2` completed both repetitions in **64.577/58.439 s**, with **5.657/5.357 s** retained, **12.747/10.480 s** fresh and **1,006/1,007 GET**. Both captured zero HTTP 403/429. On this recipe the whole-run GET count was about **72% lower** than the `.125 A` references. Foreground results were mixed. Wire, provider behavior and total duration affect this cross-version contrast.

![Daily latency and GET counts](../charts/04-daily.png)

## Adaptive writer and reader, 2 × 192 MiB

- **Matched standard long control.** `.110` versus `.125 A` completed both exact outputs at **123.280/214.933 s**. Warm was **1.607/4.216 s**, first after 5 s **1.326/4.364 s**, and first after 30 s **1.882/4.543 s**. Retained **5.457/5.706 s**. Fresh early/mid/late favored `.125 A`: **9.578/10.024/10.368 s** compared with **11.600/10.649/11.976 s** on `.110`. The newer path could open this particular loaded new connection faster even while it lost the short response after quiet.
- **Writer control on `.125`.** The adaptive policy actually tested **512/768/512** and **512/256/512 KiB**, then retained **512 KiB**. Bulk was **189.363/185.390 s** auto/stock. Retained **5.895/5.791 s**. GET **5,813/5,954**, with zero 403/429 in each. Both delivered 60 retained and three fresh responses. The single faster late fresh response during 256 KiB coincided with faster connection setup. Both size challengers failed the measured sustained cohort decision.
- **Writer control on `.110`.** Same-binary native stock **107.091 s** bulk, **5.281 s** retained and **12.180 s** median fresh. Original auto completed one application run at **173.866 s / 6.781 s / 20.507 s** after six setup-only attempts. The stable revision completed **120.898 s / 5.392 s / 11.665 s**. It demonstrated bounded exploration and rollback. It did not consistently improve the ordinary path.
- **Receiver V1.** Server service trial completed at **282.823 s**, but retained median rose to **24.409 s**. Frugal client delivered **267.75 / 384 MiB** before the socket deadline, after returning to stock. The trace identified a missing ACK for a positively delivered earlier generation. The controller cannot be credited with causing or curing that provider stall from this run.
- **Receiver V2.** Interactive observe/active took **172.145/177.229 s** and retained medians **5.492/5.701 s**. Successful actual offers were **155/153** with **179 scheduled** in each. The 9/4/9 test deferred 22 eligible retries, but the two horizon-9 windows differed by **266 ms** of ordered-head p90, over the **120 ms** drift guard. It rejected the setting and returned to 9. On this offer profile the active arm sent **5,784 GET**, observe **5,799**, with **0/0 403/429**.
- **Independent split-credit sender on `.125`.** Verified both files at **182.058 s** compared with **214.933 s** in the standard long control. Retained **5.808 / 5.706 s**, 30 s wake **6.013 / 4.543 s**. The sender logged **137** advances. The count describes use of the mechanism. It does not measure rescued sessions.

![Adaptive and fixed policies](../charts/08-adaptive.png)

## Q short and sustained

Q-stock, joint, receipt and early start from `12f7123f3c97f2b091c3a491e8f0bd448846eaf4`. The stock path keeps the ordinary multipart ACK. Joint combines description-only ACK and a conditional early first flush, keeping native DATA publication. Receipt-only keeps the ordinary first flush. Its fresh response on the short gate came at **13.934 s** after the common body window. Earlier DATA28 took about **8.73 s** to return and higher verified generations had to wait for the missing ordered predecessor. The retained median was **10.477 s**. The fast ACK service metric did not predict these application timings.

![Short matched Q gate](../charts/02-q-short.png)

On the longer gate, Q-stock controls gave **81.430/123.918 s** bulk, **10.289/11.767 s** fresh and **5.360/5.469 s** retained. Original Q-joint gave **48.700 s / 11.605 s / 6.328 s** on its complete run and **70.44 / 128 MiB** on its partial retry. Q receipt gave **55.117 s / 14.624 s / 6.691 s**. Early alone gave **74.175 s / 19.311 s / 8.773 s**.

Bounded INIT at `aaaf9f31723b8620a908b27aadf9b5d649310b7f` stops a pre-PUT attempt at the native 12-second per-dispatch allowance, with one sequential replacement if the parent is still live. The partial stock test had **98.19 / 128 MiB** and exposed a separate exact ACK dependency. Fixed joint verified both bodies in **72.257 s** with **19.459 s fresh / 10.333 s retained**. The stock partial and fixed joint runs both captured a successful replacement INIT, then one successful media PUT and an exact ACK.

The integrated stock pilot at `4ba764a870f50a4580998f1168e204320ea4296f` enabled split credit only on the server. It retains the bounded INIT fix. An earlier successful upload may pass the logical +32 admission condition after a later scoped ordered receipt. The +100 physical slot still awaits its own exact receipt and completed upload. All 27 early logical releases in this run were followed by the original exact ACK. No live pilot showed recovery from a permanently absent ACK. The original, INIT and final binary SHA-256 values are in the [ledger](../data/runs.csv).

![Sustained Q compared, including partial transfers](../charts/03-q-sustained.png)

![Ordered progress and two different stalls](../charts/13-ordered-stalls.png)

## Drive API pressure, short writes and the RPRX proposal

The measured quota proxy is `200 × media GET + 100 × LIST + 5 × metadata GET/ID generation + 50 × counted file create/edit` over an observed rolling window. It omits unclassified traffic, some operations and other API calls sharing the identity. Treat **325,000** as the archived documented per-user/project reference, without assuming that we independently verified the project’s active limit. HTTP 403 is an observed status. The parsed reason indicates rate limiting when present. A status-zero call has no HTTP response and belongs to a separate category.

- In the three earlier runs with a timed first refusal, the **previous one-second GET counts were 36, 38 and 27** versus **41, 45 and 43** earlier in those same runs. The observed known cost before the first refusal was about **300.25k, 302.81k and 445.15k**. Two windows had only 41–44 s of preceding coverage. A single GET/s boundary does not fit these observations.
- RPRX’s fixed-slot 100 ms generation clock uses padding through empty ticks. With the tested accounting and two directions, the lower bound is **360,000 known units/min** before LIST and retries. This is a conservative accounting result for the specified traffic pattern. With a robust prior-PAD predictor only **3 of 60** verified DATA were timed within **±250 ms** with enough warning, out of 25 that met the **≥0.5 s** warning condition. Keep continuous padding off for the current design decision.
- In a direct API comparison, changing short DATA to media-only slightly reduced the write response median **1.717 → 1.640 s**, while peer exact data arrival was **2.022 → 2.045 s**. It provided no observed app-relevant win. On the same warmed HTTP/2 provider path, a description-only ACK cut response wait **1.684 → 0.719 s**. There were four observations per arm across both directions. The readback retained and validated scoped DATA bytes.
- A plain serial short exchange was described by `2 × (0.053 + 1.535 + 0.486 + 0.0003) ≈ 4.15 s`: scheduling, DATA write response, later exact visibility, ordered release. Across **191 held-out observations in 29 runs**, the median absolute error was **0.243 s**, p90 **0.522 s**. Zero scheduling delay alone still gives about **4.04 s**. With the other measured terms fixed, a **2.0 s** target would need a write response near **0.46 s** per direction.
- The first sustained Q stock/joint pair had **4,138 / 3,683** whole-run GET starts, but the archived same-body-window rate was about **20.15 / 20.29 GET/s**. This illustrates why whole-run volume alone cannot diagnose the live pressure or choose a rate limit.

![Rolling quota estimate and captured HTTP 403](../charts/09-drive-quota.png)

![First recorded quota refusal and continuous padding](../charts/10-drive-refusal-and-padding.png)

![Direct paired Drive API timings](../charts/11-drive-api.png)

![Short-response timing model](../charts/12-short-latency-model.png)

![Direct GET windows and actual launch timing](../charts/15-api-window-and-cadence.png)

## Earlier one-host and implementation trials

The early live `.110`–`.120` paths, including inline metadata, known-ID versus LIST and early retries, share a local stand and real Drive. They have their own ledger and separate direct API measurements at 4 and 14 KiB. For example, the older .120 direct versus LIST 14 KiB cases had retained medians of **13.221 / 13.626 s** in that specific bulk setup. The `.112` fixture compares control, CRC-free, compact block and single header. The compact block fixture p50 improved **1.609 → 1.345 s**, with p95 **2.330 → 2.351 s**. The separate `.113`-era multipart body microbenchmark changed **2,105,639 → 33,624 B/op** and **6 → 15 allocations/op** at the median. These are local implementation measurements. [Raw microbenchmark rows](../data/go-benchmarks.csv) are available separately.

![Early live and separate local fixture comparison](../charts/14-early-and-local.png)

## Evidence boundaries

The stand used two VPS and real Google Drive in the primary live series. Client and server ran on different machines. The short HTTPS client and the controlled origin provided known exact responses, a controlled request schedule and verified bulk payloads. Pacing in the small gate was at the fixture origin. The report neither models synthetic Drive as live nor mixes the local stand into a two-VPS sample count. Workload, pacing, exact build pair and setup stages define a comparison. The charts include measured variants and archive provenance. They do not join unmatched releases into a causal trend or infer service stability from a single success.
