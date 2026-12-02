// Chrome DevTools Protocol driver. Node 22+ provides fetch and WebSocket.
import {spawn} from "node:child_process";
import {mkdtemp, readFile, rm, writeFile} from "node:fs/promises";
import {join} from "node:path";
import {setTimeout as delay} from "node:timers/promises";

const [chrome, root, port, pin, proxy, mode] = process.argv.slice(2);
const profile = await mkdtemp(join(root, "chrome-"));
const base = "https://127.0.0.1:" + port;
const args = [
  "--headless=new", "--remote-debugging-port=0", "--user-data-dir=" + profile,
  "--no-first-run", "--no-default-browser-check", "--disable-background-networking",
  "--disable-sync", "--disable-component-update", "--disable-extensions", "--disable-quic",
  "--ignore-certificate-errors-spki-list=" + pin,
];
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
    this.ready = new Promise((resolve, reject) => {
      this.ws.onopen = resolve;
      this.ws.onerror = () => reject(Error("DevTools websocket failed"));
    });
    this.ws.onmessage = ({data}) => {
      const item = JSON.parse(data);
      const waiter = this.pending.get(item.id);
      if (waiter) waiter(item);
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
  const initial = await page(mainTab, mode === "direct" ? "direct" : "cold");
  if (mode === "drive" && !initial.error) {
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
