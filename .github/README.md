# XDrive Compare

XDrive Compare is an experimental Xray-core fork for comparing XDrive transport versions and changes. The reports document the exact code revision, test conditions, and measured results.

## Branches and pull requests

**A branch** is a separate line of code changes. `main` is the default branch and holds the shared report archive. Branches named `base/...` record baseline versions for comparison, and `exp/...` branches contain experimental variants. Use the branch selector above the file list on the **Code** tab.

**A pull request (PR)** proposes merging changes from one branch into another. Here, PRs also document individual experiments. Open **Conversation** for the experiment description and links to measurements, and **Files changed** to see what changed. [Browse experiment PRs](https://github.com/svlavr/xdrive-compare/pulls)

## Where to find results

- Compare versions and see the charts in the [full English report](../reports/xdrive/en/overview.md) or the [full Russian report](../reports/xdrive/ru/overview.md).
- Find measurements for a specific version or experiment under [baseline and family reports](../reports/xdrive/en/README.md#baseline-and-family-reports) or [tested builds and PRs](../reports/xdrive/en/README.md#tested-builds-and-prs).
- Find individual test runs in the [run ledger (CSV)](../reports/xdrive/data/runs.csv) and related measurements in the [data directory](../reports/xdrive/data/).
- Find the `.132` Chrome measurements and build reports in [PR #50](https://github.com/svlavr/xdrive-compare/pull/50).
