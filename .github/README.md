# XDrive Compare

В этом проекте сравниваются версии транспорта XDrive и экспериментальные изменения. В отчётах указаны версия кода, условия испытаний и полученные результаты.

## Ветки и PR

**Ветка** — отдельная линия изменений кода. `main` — основная ветка проекта с общим архивом отчётов. Ветки `base/...` фиксируют исходные версии для сравнения, а `exp/...` содержат экспериментальные варианты. Переключатель веток находится над списком файлов на вкладке **Code**.

**PR (pull request)** — запрос на добавление изменений из одной ветки в другую. В этом проекте PR также служат записями об отдельных экспериментах. Во вкладке **Conversation** смотрите описание и ссылки на замеры, а во вкладке **Files changed** — изменения в файлах. [Список PR](https://github.com/svlavr/xdrive-compare/pulls)

## Где смотреть результаты

- **Сравнение версий и графики** — [полный отчёт на русском](../reports/xdrive/ru/overview.md) · [English report](../reports/xdrive/en/overview.md).
- **Результаты конкретной сборки или эксперимента** — [указатель отчётов по сборкам](../reports/xdrive/ru/README.md#отчёты-по-базам) со ссылками на отдельные варианты и их PR.
- **Данные отдельных прогонов** — [реестр запусков (CSV)](../reports/xdrive/data/runs.csv) и [остальные таблицы измерений](../reports/xdrive/data/).
- **Браузерные замеры Chrome для `.132`** — [PR #50 с результатами и ссылками на отчёты](https://github.com/svlavr/xdrive-compare/pull/50).

## English

XDrive Compare is an experimental Xray-core fork for comparing tested changes to XDrive. A **branch** is a separate line of code changes. `main` holds the shared report archive, `base/...` records baselines, and `exp/...` holds experimental variants. Use the branch selector on the **Code** tab.

A **pull request (PR)** proposes merging one branch into another. Here, PRs also document individual experiments. Open **Conversation** for the experiment description and measurements, and **Files changed** for the diff. [Experiment PRs](https://github.com/svlavr/xdrive-compare/pulls)

[Full report](../reports/xdrive/en/overview.md) · [Build reports](../reports/xdrive/en/README.md) · [Run ledger (CSV)](../reports/xdrive/data/runs.csv) · [`.132` Chrome measurements](https://github.com/svlavr/xdrive-compare/pull/50)
