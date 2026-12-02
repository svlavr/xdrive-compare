# XDrive. Архив сборок и экспериментов

Замеры охватывают версии автора от `.110` до `.129`, стендовые проверки и прогоны через реальный Google Drive. Синхронизированная `.132` (`7bfc2826`) служит текущей исходной базой. Собственных замеров `.132` в архиве пока нет.

В выгрузке **218 запусков**. Диагностические остановки, частичные передачи и контрольные прогоны включены в реестр. Код опубликован в **49** отдельных архивных PR нашего форка. Ещё **2** записи ссылаются на уже влитые PR автора.

## Главное по замерам

- **Короткий HTTPS на открытом TLS.** `.110` дала 1,515–1,680 с в четырёх контрольных прогонах. Q-joint на коротком сценарии дал 4,152–4,255 с. Контрольные базы, стенды и число наблюдений указаны в [полной сводке](overview.md).
- **Две загрузки по 64 МиБ.** В длинной серии Q обе передачи прошли проверку в 7 из 9 запусков. Финальный пилот дал 54,271 с на два файла, 5,291 с на открытом TLS и 11,067 с на новом. Этот результат получен одним запуском финальной сборки.
- **Drive API.** Считаем media GET и HTTP-ответы там, где их можно восстановить по трассе. Расчётные единицы квоты и HTTP 403/429 показаны отдельно.

## Графики

![Отклик на открытом соединении и после паузы](charts/01-warm-and-idle.png)

![Большие передачи Q и частичные результаты](charts/03-q-sustained.png)

![Оценка нагрузки на квоту и наблюдавшиеся HTTP 403](charts/09-drive-quota.png)

- [Отклик на открытом TLS и после паузы](charts/01-warm-and-idle.png)
- [Короткая серия Q](charts/02-q-short.png)
- [Длинная серия Q и частичные передачи](charts/03-q-sustained.png)
- [Повседневная серия на 2 × 64 МиБ](charts/04-daily.png)
- [Версии и интервалы отправки](charts/05-versions-and-intervals.png)
- [Ранние повторы .110 и .121](charts/06-legacy-110-121.png)
- [Повтор записи и окно отправителя](charts/07-recovery-124.png)
- [Адаптивные и фиксированные режимы](charts/08-adaptive.png)
- [Скользящая оценка квоты и HTTP 403](charts/09-drive-quota.png)
- [Первый отказ и постоянные PAD](charts/10-drive-refusal-and-padding.png)
- [Парные пробы Drive API](charts/11-drive-api.png)
- [Модель времени короткого отклика](charts/12-short-latency-model.png)
- [Зависания INIT и ACK](charts/13-ordered-stalls.png)
- [Ранние живые и локальные измерения](charts/14-early-and-local.png)
- [Окна GET и интервалы запуска](charts/15-api-window-and-cadence.png)

## Отчёты по базам

- [`.110`](builds/110-0.md) — 58 строк в прикладном реестре, 2 отдельных описаний вариантов.
- [`.112`](builds/112-0.md) — 0 строк в прикладном реестре, 6 отдельных описаний вариантов.
- [`.113`](builds/113-0.md) — 0 строк в прикладном реестре, 5 отдельных описаний вариантов.
- [`.115`](builds/115-0.md) — 7 строк в прикладном реестре, 0 отдельных описаний вариантов.
- [`.116`](builds/116-0.md) — 32 строк в прикладном реестре, 4 отдельных описаний вариантов.
- [`.119`](builds/119-0.md) — 1 строк в прикладном реестре, 0 отдельных описаний вариантов.
- [`.120`](builds/120-0.md) — 15 строк в прикладном реестре, 14 отдельных описаний вариантов.
- [`.121`](builds/121-0.md) — 32 строк в прикладном реестре, 0 отдельных описаний вариантов.
- [`.123`](builds/123-0.md) — 5 строк в прикладном реестре, 0 отдельных описаний вариантов.
- [`.124`](builds/124-0.md) — 14 строк в прикладном реестре, 7 отдельных описаний вариантов.
- [`.125`](builds/125-0.md) — 39 строк в прикладном реестре, 12 отдельных описаний вариантов.
- [`.126`](builds/126-0.md) — 3 строк в прикладном реестре, 1 отдельных описаний вариантов.
- [`.127`](builds/127-0.md) — 4 строк в прикладном реестре, 0 отдельных описаний вариантов.
- [`.128`](builds/128-0.md) — 1 строк в прикладном реестре, 0 отдельных описаний вариантов.
- [`.129`](builds/129-0.md) — 5 строк в прикладном реестре, 1 отдельных описаний вариантов.
- [Ранние запуски без установленной версии](builds/unassigned.md)

## Отдельные испытанные сборки и PR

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
- [124.L1](builds/124-l1.md) — Compare bounded recovery of Drive slot creation after quota cooldown · отчёт о проверке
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

## Выгрузки

- [Прогоны](data/runs.csv) и [отдельные запросы](data/request-results.csv) и [связь прогона со сборкой](data/build-runs.csv). По `public_id` можно связать данные разных файлов. В `build-runs.csv` поле `evidence_relation` отличает совпадение бинарника от связанного сравнения. Времена в секундах, объём в байтах. Сохраняются результаты и исходы попыток.
- [Прямые пробы Drive](data/drive-api-probes.csv), [запросы по фазам](data/drive-api-phases.csv) и [оценка квоты](data/drive-quota.csv). Оценка учитывает известные операции в покрытой трассе. Ноль означает ноль зафиксированных ответов. Пустое поле указывает на отсутствие сопоставимого счётчика.
- [Микробенчмарки Go](data/go-benchmarks.csv). Стендовые результаты сопоставляются внутри своей методики.
- [Полный сравнительный отчёт](overview.md) описывает методику, эффекты и ограничения по сериям.

## Как добавлять новые замеры

Имя `125.0` означает контроль автора. В имени `125.A1` первая часть — версия источника, `A` — изменение, `1` — ревизия. Если на том же бинарнике переключили режим, добавьте строки к существующему отчёту. Смена исходника или базы получает новый идентификатор. Точное сравнение ведётся по исходной базе эксперимента.

Буквы обозначают семейства изменений: A — повтор INIT, B — раздельный учёт ACK, C — ACK в метаданных, D — ранняя отправка, E — опережающее чтение, F — адаптация повторов, G и H — размер блока на .125 и .110, I — буферы, J — inline и его варианты, K — десятислотовое окно, L — подтверждение записи и ограничения .124, M — трассировка, N — интервалы, O — рост блока, P — multipart, R — ранние изолированные варианты формата и обработки. Состав объединённой сборки `125.C1+D1` зафиксирован в её отчёте.

При добавлении прогона сохраните существующие `public_id` и выделите следующий свободный ID. Добавьте или обновите отчёт сборки, зафиксируйте источники, SHA-256, среду, измеренные режимы и исход каждой попытки. Затем обновите сводку и соответствующие графики. При очередной синхронизации `main` с автором сохраните папку `reports/xdrive/`.

## Архивные разрывы в привязке

- **.124 retry-v1 reserved-ID precursor** — Exact patch and binary are recoverable but no matching application run or completed native fixture receipt was located. A test source in the patch is not a recorded execution.
- **.109 read-recovery comparison** — The archived report traces author behavior and proposes a test. It does not record an owned XDrive revision implementing the alternative.
- **.110/.115/.119/.121/.123 historical controls** — These are stock or author release/merged comparison snapshots. Their run data are evidence for variants, not independent reviewable patches. Author PR #3 is recorded as 120.K3. The adaptive .110 implementation is assigned to the later worker.
- **Direct Drive HTTP probes, H1 diagnostic, alternative run profiles** — These records exercise harnesses or identical runtime code. They do not create an XDrive implementation branch; the budget125 HTTP/1.1 configuration is listed as a mode.
- **124.L1 (retry-v2)** — Запуск закончился на подготовке. Данных прикладного замера нет; [сохранён отчёт](builds/124-l1.md).
