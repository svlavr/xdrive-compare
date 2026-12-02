// Chrome DevTools Protocol driver. Node 22+ provides fetch and WebSocket.
import {spawn} from "node:child_process";
import {mkdtemp, readFile, rm, writeFile} from "node:fs/promises";
import {join} from "node:path";
import {setTimeout as delay} from "node:timers/promises";

const [chrome, root, port, pin, proxy, mode, workload] = process.argv.slice(2);
const profile = await mkdtemp(join(root, "chrome-"));
const base = "https://127.0.0.1:" + port;
const args = [
  "--headless=new", "--remote-debugging-port=0", "--user-data-dir=" + profile,
  "--no-first-run", "--no-default-browser-check", "--disable-background-networking",
  "--disable-sync", "--disable-component-update", "--disable-extensions", "--disable-quic",
];
if (pin !== "-") args.push("--ignore-certificate-errors-spki-list=" + pin);
if (proxy !== "-") args.push("--proxy-server=socks5://127.0.0.1:" + proxy, "--proxy-bypass-list=<-loopback>");
const child = spawn(chrome, [...args, "about:blank"], {stdio: "ignore", windowsHide: true});
let launchError;
child.on("error", error => { launchError = error; });

async function until(action, timeout, failure) {
  const end = Date.now() + timeout;
  while (Date.now() < end) {
    if (launchError) throw launchError;
    const value = await action();
    if (value) return value;
    await delay(150);
  }
  throw Error(failure);
}

class CDP {
  constructor(url) {
    this.ws = new WebSocket(url);
    this.id = 0;
    this.pending = new Map();
    this.onEvent = () => {};
    this.ready = new Promise((resolve, reject) => {
      this.ws.onopen = resolve;
      this.ws.onerror = () => reject(Error("DevTools websocket failed"));
    });
    this.ws.onmessage = ({data}) => {
      const item = JSON.parse(data);
      const waiter = this.pending.get(item.id);
      if (waiter) waiter(item);
      else if (item.method) this.onEvent(item.method, item.params);
    };
  }
  async call(method, params = {}) {
    await this.ready;
    const id = ++this.id;
    return await new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(Error("DevTools timeout: " + method));
      }, 12000);
      this.pending.set(id, item => {
        clearTimeout(timer);
        this.pending.delete(id);
        if (item.error) reject(Error(item.error.message));
        else resolve(item.result);
      });
      this.ws.send(JSON.stringify({id, method, params}));
    });
  }
  async value(expression) {
    const {result, exceptionDetails} = await this.call("Runtime.evaluate", {expression, returnByValue: true});
    if (exceptionDetails) throw Error(exceptionDetails.exception?.description ?? exceptionDetails.text);
    return result.value;
  }
  close() {
    this.ws.close();
  }
}

const result = {mode, version: null, phases: [], bulk: null};

async function page(tab, phase) {
  const path = "/page/" + phase;
  const start = Date.now();
  const output = {phase, start, path};
  result.phases.push(output);
  try {
    const navigation = tab.call("Page.navigate", {url: base + path});
    navigation.catch(() => {});
    await until(async () => {
      try {
        return await tab.value("location.pathname === " + JSON.stringify(path) + " && !!window.pageResult");
      } catch {
        return false;
      }
    }, 42000, "page script did not start");
    await tab.value("void window.pageResult.then(rows => window.pageRows = rows)");
    const metrics = await until(async () => tab.value(`window.pageRows && ({
      timeOrigin: performance.timeOrigin, nav: performance.getEntriesByType('navigation')[0]?.toJSON(),
      entries: performance.getEntriesByType('resource').map(e => e.toJSON()),
      assets: window.pageRows
    })`), 75000, "page assets did not complete");
    Object.assign(output, metrics);
  } catch (error) {
    output.error = error.message;
  } finally {
    output.end = Date.now();
  }
  return output;
}

async function publicPage(tab, target) {
  const row = {label: target.label, url: target.url, started: Date.now()};
  row.measurement = "resource-timing";
  result.phases.push(row);
  const traffic = new Map();
  tab.onEvent = (method, p) => {
    if (method === "Network.requestWillBeSent") {
      let url;
      try { url = new URL(p.request.url); } catch { return; }
      if (!['http:', 'https:'].includes(url.protocol)) return;
      traffic.set(p.requestId, {host: url.hostname, type: p.type ?? null, start: p.wallTime * 1000,
        CDPStart: p.timestamp, decodedBytes: 0});
    }
    const request = traffic.get(p.requestId);
    if (!request) return;
    if (method === "Network.responseReceived") {
      Object.assign(request, {status: p.response.status, proto: p.response.protocol,
        diskCache: p.response.fromDiskCache, serviceWorker: p.response.fromServiceWorker, type: p.type,
        responseMs: (p.timestamp - request.CDPStart) * 1000});
    } else if (method === "Network.dataReceived") {
      request.decodedBytes += p.dataLength;
    } else if (method === "Network.loadingFinished") {
      request.bytes = p.encodedDataLength;
      request.endMs = (p.timestamp - request.CDPStart) * 1000;
    } else if (method === "Network.loadingFailed") {
      request.failed = p.errorText;
      request.endMs = (p.timestamp - request.CDPStart) * 1000;
    } else if (method === "Network.requestServedFromCache") {
      request.cache = true;
    }
  };
  try {
    const pending = tab.call("Page.navigate", {url: target.url});
    pending.then(({errorText}) => { if (errorText) row.navigationError = errorText; }, () => {});
    let metrics;
    await until(async () => {
      try {
        metrics = await tab.value(`(() => {
          const nav = performance.getEntriesByType('navigation')[0];
          if (!nav || !${JSON.stringify(target.url)}.startsWith(location.origin + '/') ||
              location.pathname !== new URL(${JSON.stringify(target.url)}).pathname) return null;
          const paints = performance.getEntriesByType('paint');
          return {timeOrigin: performance.timeOrigin, nav: nav.toJSON(),
                  firstContentfulPaint: paints.find(p => p.name === 'first-contentful-paint')?.startTime,
                  ready: document.readyState};
        })()`);
        if (metrics) Object.assign(row, metrics);
      } catch {
        // Navigation can replace the execution context between observations.
      }
      return row.navigationError || (metrics?.ready === "complete" && metrics.nav.loadEventEnd > 0);
    }, 75000, "navigation did not reach the load event within 75 s");
    if (!row.navigationError) {
      await delay(1200);
      const scroll = await tab.value("scrollBy(0, innerHeight); scrollY");
      row.scrollY = scroll;
      await delay(1200);
      row.content = await tab.value(`(() => {
        const heading = document.querySelector('main h1, h1');
        const images = [...document.images];
        const visible = images.filter(image => {
          const r = image.getBoundingClientRect();
          return r.width > 0 && r.height > 0 && r.bottom > 0 && r.top < innerHeight;
        });
        return {heading: Boolean(heading?.innerText.trim()), textLength: document.querySelector('main')?.innerText.length ?? 0,
                images: images.length, decoded: images.filter(image => image.complete && image.naturalWidth > 0).length,
                visible: visible.length, visibleDecoded: visible.filter(image => image.complete && image.naturalWidth > 0).length,
                firstContentfulPaint: performance.getEntriesByName('first-contentful-paint')[0]?.startTime};
      })()`);
    }
  } catch (error) {
    row.error = error.message;
    await tab.call("Page.stopLoading").catch(() => {});
  } finally {
    tab.onEvent = () => {};
    row.network = [...traffic.values()].map(({CDPStart, ...request}) => request);
    row.finished = Date.now();
  }
  console.log(target.label, row.nav?.responseStatus ?? '-', row.nav?.responseStart ?? '-',
              row.error ?? row.navigationError ?? 'complete');
}

const tabs = [];
try {
  const debuggingPort = await until(async () => {
    try {
      return (await readFile(join(profile, "DevToolsActivePort"), "utf8")).split("\n")[0];
    } catch {
      return false;
    }
  }, 15000, "Chrome did not start");
  const devtools = "http://127.0.0.1:" + debuggingPort;
  result.version = (await (await fetch(devtools + "/json/version")).json()).Browser;
  const mainTab = new CDP((await (await fetch(devtools + "/json/list")).json())
    .find(target => target.type === "page").webSocketDebuggerUrl);
  tabs.push(mainTab);
  if (mode === "public") {
    await mainTab.call("Network.enable");
    const pages = JSON.parse(await readFile(workload, "utf8")).pages;
    for (const target of pages) {
      await publicPage(mainTab, target);
      await delay(3000);
    }
  } else {
    await page(mainTab, mode === "direct" ? "direct" : "cold");
  }
  if (mode === "drive" && !result.phases[0].error) {
    await page(mainTab, "warm");
    await delay(5000);
    await page(mainTab, "idle5");
    await delay(30000);
    await page(mainTab, "idle30");

    const bulkTab = new CDP((await (await fetch(devtools + "/json/new?about:blank", {method: "PUT"})).json())
      .webSocketDebuggerUrl);
    tabs.push(bulkTab);
    const navigation = bulkTab.call("Page.navigate", {url: base + "/idle"});
    navigation.catch(() => {});
    await until(async () => {
      try { return await bulkTab.value("location.pathname === '/idle' && document.readyState === 'complete'"); }
      catch { return false; }
    }, 27000, "bulk page did not start");
    await bulkTab.value(`void (window.bulkRows = [0, 1].map(index => ({
      index, path: '/bulk/loaded/' + index, bytes: 0, start: Date.now()
    })).map(row => {
      (async () => {
        try {
          const response = await fetch(row.path);
          row.status = response.status;
          const reader = response.body.getReader();
          const buffer = new Uint8Array(16 * 1024 * 1024);
          while (true) {
            const {done, value} = await reader.read();
            if (done) break;
            buffer.set(value, row.bytes);
            row.bytes += value.length;
            row.lastProgress = Date.now();
          }
          row.hash = Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256', buffer)),
                                b => b.toString(16).padStart(2, '0')).join('');
        } catch (error) { row.error = String(error); }
        finally { row.end = Date.now(); }
      })();
      return row;
    }))`);
    const before = await until(async () => {
      const rows = await bulkTab.value("window.bulkRows");
      return rows.every(row => row.bytes > 0 && !row.end) ? rows : false;
    }, 50000, "both downloads did not start progressing together");
    const pageStart = Date.now();
    const loaded = await page(mainTab, "loaded");
    const after = await bulkTab.value("window.bulkRows");
    result.overlap = {before, pageStart, pageEnd: loaded.end, after};
    result.bulk = await until(async () => {
      const rows = await bulkTab.value("window.bulkRows");
      return rows.every(row => row.end) ? rows : false;
    }, 120000, "downloads did not finish");
  }
} catch (error) {
  result.error = error.message;
} finally {
  await writeFile(join(root, mode + ".json"), JSON.stringify(result, null, 2) + "\n");
  for (const tab of tabs) tab.close();
  child.kill();
  if (child.exitCode === null && child.signalCode === null) {
    await Promise.race([new Promise(resolve => child.once("exit", resolve)), delay(3000)]);
  }
  await rm(profile, {recursive: true, force: true, maxRetries: 3, retryDelay: 200}).catch(() => {});
}
