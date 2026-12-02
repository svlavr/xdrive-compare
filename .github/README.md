# XDrive Compare

This fork archives tested changes to the XDrive transport. It compares response times, transfer completion, and reliability across experimental builds while keeping each result tied to the source that was tested.

## Where to start

- [Build index and charts](../reports/xdrive/README.md) lists the tested variants, individual reports, and corresponding pull requests.
- [Comparative report](../reports/xdrive/overview.md) explains the test methods, results, regressions, and limits of each comparison.
- [Benchmark data](../reports/xdrive/data/runs.csv) gives per-run measurements for further analysis.
- [Experiment pull requests](https://github.com/svlavr/xdrive-compare/pulls) record the exact code changes against their historical bases, along with the validation and observed outcomes.

## How to read the build labels

In `125.A1`, `125` is the author's base version, `A` identifies the change, and `1` is its revision. A label ending in `.0` identifies a control build. Different settings of one executable are recorded as modes in the same build report.

`main` tracks the [author's source](https://github.com/anonymously-hidden/Xray-core) alongside the benchmark archive. Measured experimental snapshots have their own branches and pull requests. The [original Project X README](../README.md) contains the upstream project information.
