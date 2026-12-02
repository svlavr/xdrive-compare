# Two-VPS Chrome test for XDrive

The controller runs Chrome on the local machine, a VLESS/XDrive client on the first VPS and a peer plus a deterministic HTTPS origin on the second VPS. It installs versioned-by-checksum copies of `peer.py` and `origin.py` under `/root/xdrive-browser-lab` on both VPSs. Run this only with authorized peers and a dedicated Drive benchmark profile.

- Build the intended Linux amd64 Xray revision with Go using `-buildvcs=true -trimpath`. Pass the same binary to both peers. Record `go version -m` and check its revision and clean build.
- The controller needs Python 3.9+, Node 22+, Chrome and OpenSSH. The VPSs need Python 3, OpenSSL and GNU timeout. Supply the preverified SSH known-hosts file and benchmark OAuth profile at run time.
- The SOCKS proxy, HTTPS server and SSH forwards bind to loopback. The client's routing accepts only the test origin and discards other Chrome traffic. The controller checks hashes after uploading the scripts and binary.
- The direct control reaches the same HTTPS origin over an SSH port forward. The measured path uses a separate Chrome profile and a SOCKS forward to the Xray client. The private HTTPS certificate is accepted by pin for this run.
- In the Drive test Chrome loads the page and eight assets when cold, on a warm connection, after 5 s and 30 s, and while two 16 MiB downloads are progressing. The analyzer verifies the assets and downloads by SHA-256.
- For optional Drive snapshots use a separate shell after the direct phase appears. For cross-machine timing bounds use the clock probe during the same run. Report the resulting uncertainty when comparing clocks.
- Raw Xray logs, browser captures, keys and credentials belong in the private run directory. Publish only the validated exports from the analyzer and the report.

Example in PowerShell, with paths and VPS names supplied by the operator.

```powershell
$lab = 'build_assets/xdrive-browser-lab'
python -B "$lab/run.py" --client $client --server $server --key $key --known-hosts $knownHosts `
  --oauth $oauthProfile --binary $linuxBinary --chrome $chromeExe --source $revision --output $runDir

# In a separate shell, during that run, after direct.json is written
python -B "$lab/clock_probe.py" $key $knownHosts $client $server "$runDir/clock.json"
python -B "$lab/drive_snapshot.py" --oauth $oauthProfile --run-dir $runDir

# After completion
python -B "$lab/analyze.py" $runDir $publicOutput
```

The timing export uses milliseconds relative to the cold navigation start. The earlier Chrome control has negative times. HTTP logical starts use `http_dispatch`. Fast successful LIST responses are sparsely logged, so the trace cannot establish full Google Cloud project usage. In the export, Drive and VPS timestamps use the midpoint of the matching SSH offset bounds. They are estimates. Same-peer intervals do not depend on clock alignment.

## Public-site comparison

Pass `--public-sites $sitesJson` to `run.py` to open an operator-supplied list of public HTTPS pages. Keep the suite outside the public archive. Its JSON has an `allowed_domains` array and a `pages` array of objects with `label` and `url` fields. This mode uses each site's regular TLS certificate and the same two VPSs. Each trial gets a fresh browser profile and Drive folder. Chrome keeps its normal cache within the trial and attempts one viewport of scrolling after the load event. The XDrive proxy forwards only the domains and CDN suffixes declared in the suite. Run one version at a time and reverse the version order for the second pair.

During the Chrome run, `drive_snapshot.py --oauth $oauthProfile --run-dir $runDir` samples the isolated Drive folder. After the run, use `python -B "$lab/public_results.py" $runDir $publicOutput --suite $sitesJson`. Public outputs use page aliases, origin roles and elapsed times. The export separates first byte, DOMContentLoaded, load completion, page response sizes and Chrome network errors. Ordinary public pages can change between visits. Use the same URLs and page order and retain incomplete or failed attempts. Stock `.110` reports media spans and `.132` reports logical media GET starts.

Record each trial in the shared XDrive ledgers and in the build report for the matching executable. Keep detailed exports in `reports/xdrive/data/` under the assigned `public_id`.
