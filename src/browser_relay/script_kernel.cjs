// cutex browser script kernel (design 059 S2). One process per agent session, started by the
// Management process on the agent's own host. It runs the agent's JavaScript and nothing else:
// every browser step is a request to its parent over stdin/stdout (newline-delimited JSON), which
// checks identity, turn, approval and leases per step. No token, network or daemon access here.
"use strict";
const vm = require("node:vm");
const readline = require("node:readline");

const MAX_OUTPUT_BYTES = 60 * 1024;
const MAX_LOG_LINES = 200;

let activeRun = null;
let seq = 0;
const pending = new Map();
const wireObservations = new WeakMap();
const out = line => process.stdout.write(JSON.stringify(line) + "\n");

class BrowserError extends Error {
  constructor(error) {
    super(typeof error?.message === "string" ? error.message : "Browser step failed");
    this.name = "BrowserError";
    this.code = typeof error?.code === "string" ? error.code : "browser_unavailable";
    if (this.code === "idempotency_capacity_exceeded" && error.retryable === true) this.retryable = true;
    if (typeof error?.requestId === "string") this.requestId = error.requestId;
    if (error?.hint) this.hint = error.hint;
    if (error?.details) this.details = this.code === "idempotency_capacity_exceeded"
      ? errorDetails(error.details, this.code) : error.details;
  }
}

function errorDetails(value, errorCode) {
  if (!value || typeof value !== "object") return undefined;
  if (errorCode === "idempotency_capacity_exceeded") {
    const details = {};
    const { quotaScope, recovery } = value;
    if (["browser_session_in_flight", "browser_global", "browser_release", "browser_script",
         "browser_script_in_flight", "browser_history", "browser_script_history"].includes(quotaScope)) {
      details.quotaScope = quotaScope;
    }
    if (["wait_for_settlement", "wait_for_expiry"].includes(recovery)) details.recovery = recovery;
    for (const [key, min, max] of [
      ["maxRecords", 1, 20000], ["unresolvedRecords", 0, 20000],
      ["inFlightRecords", 0, 20000], ["retryAfterMs", 1, 7 * 24 * 60 * 60 * 1000],
    ]) {
      if (key === "retryAfterMs" && recovery === "wait_for_settlement") continue;
      const n = value[key];
      if (Number.isSafeInteger(n) && n >= min && n <= max) details[key] = n;
    }
    return details;
  }
  const code = value => typeof value === "string" && /^[a-z0-9_.]{1,64}$/.test(value);
  if (Array.isArray(value)) {
    const fields = value.slice(0, 16).flatMap(issue => {
      const { field, rule, stage, reason } = issue ?? {};
      // Validator paths include camelCase and zero-based batch indexes.
      const validField = typeof field === "string" &&
        (/^[a-zA-Z][a-zA-Z0-9_.]{0,63}$/.test(field) || /^(args\.)?action \/ actions$/.test(field));
      return validField && typeof rule === "string" && rule.length <= 200
        ? [{ field, rule, ...(code(stage) && { stage }), ...(code(reason) && { reason }) }] : [];
    });
    return fields.length ? fields : undefined;
  }
  const details = Object.fromEntries(["stage", "field", "rule", "reason"].filter(key => code(value[key])).map(key => [key, value[key]]));
  return Object.keys(details).length ? details : undefined;
}

function call(command, args, expectOf, capabilities) {
  const run = activeRun;
  if (!run) return Promise.reject(new BrowserError({ code: "script_not_running", message: "Browser steps run only while a browser_script call is running." }));
  const id = ++seq;
  out({ t: "call", run: run.id, seq: id, command, args, expectOf, capabilities });
  return new Promise((resolve, reject) => pending.set(id, { run: run.id, resolve, reject }));
}

const describe = value => {
  if (typeof value === "string") return value;
  if (value === undefined) return "undefined";
  try {
    const seen = new WeakSet();
    return JSON.stringify(value, (_key, item) => {
      if (typeof item === "bigint") return item.toString();
      if (item && typeof item === "object") { if (seen.has(item)) return "[Circular]"; seen.add(item); }
      return item;
    }, 1);
  } catch { return String(value); }
};

function emitText(text) {
  const run = activeRun;
  if (!run) return;
  const room = MAX_OUTPUT_BYTES - run.bytes;
  if (room <= 0) { run.truncated = true; return; }
  let chunk = text;
  if (Buffer.byteLength(chunk) > room) { chunk = Buffer.from(chunk).subarray(0, room).toString(); run.truncated = true; }
  run.bytes += Buffer.byteLength(chunk);
  run.output.push({ type: "text", text: chunk });
}

// Preserve malformed policies for validation. In particular JSON.stringify
// must never turn an explicit but invalid dialog into a bare click.
function wireAction(action) {
  if (action == null || typeof action !== "object" || !("dialog" in action)) return action;
  const policy = action.dialog;
  const dialog = policy && typeof policy === "object" && !Array.isArray(policy)
    ? Object.fromEntries(Object.entries(policy).map(([key, value]) =>
        [key, ["string", "number"].includes(typeof value) ? value : null]))
    : null;
  return { ...action, dialog };
}

class Tab {
  constructor(guestId, title) { this.guestId = guestId; this.title = title; }
  get playwright() { return new PlaywrightPage(this); }
  goto(url, options) { return this.navigate(url, options); }
  async url() { return (await tabInfo(this.guestId)).url; }
  #args(extra, options) { return { title: options?.title ?? (this instanceof Page ? this.label : this.title) ?? activeRun?.title, guestId: this.guestId, ...extra }; }
  read(options = {}) {
    // Title is a step label. All other options form one strictly validated
    // content query. Never silently turn a malformed scoped read into a full read.
    if (!options || typeof options !== "object" || Array.isArray(options)) {
      return Promise.reject(new BrowserError({ code: "invalid_request", message: "read expects an options object." }));
    }
    const { title, ...content } = options;
    return call("read", this.#args(Object.keys(content).length ? { content } : {}, { title }));
  }
  find(query, options) { return call("find", this.#args({ query }, options), options?.[expectStep]); }
  actBatch(actions, options) {
    if (!Array.isArray(actions)) return Promise.reject(new BrowserError({ code:"invalid_request", message:"actBatch expects actions." }));
    return this.act(actions, options);
  }
  act(action, options) {
    if (Array.isArray(action)) {
      if (options !== undefined && (!options || typeof options !== "object" || Array.isArray(options)
          || Object.keys(options).some(k => !["title", "snapshot"].includes(k))
          || ("snapshot" in options && typeof options.snapshot !== "boolean"))) {
        return Promise.reject(new BrowserError({code: "invalid_request", message: "Batch options allow title and a boolean snapshot."}));
      }
      return call("act", this.#args({ actions: action.map(wireAction),
        ...(options?.snapshot === undefined ? {} : { snapshot: options.snapshot }) }, options));
    }
    return call("act", this.#args({ action: wireAction(action) }, options));
  }
  click(ref, options) {
    if (options != null && (typeof options !== "object" || Array.isArray(options)
        || Object.keys(options).some(k => !["title", "dialog"].includes(k)))) {
      return Promise.reject(new BrowserError({code: "invalid_request", message: "click options allow title and dialog."}));
    }
    return this.act({ kind: "click", ref, ...(options && "dialog" in options ? { dialog: options.dialog } : {}) }, options);
  }
  dblclick(ref, options) {
    if (options !== undefined && (!options || typeof options !== "object" || Array.isArray(options)
      || Object.keys(options).some(key => key !== "title"))) {
      return Promise.reject(new BrowserError({ code: "invalid_request", message: "dblclick accepts a ref and optional {title} only.",
        details: [{ field: "args.action", rule: "dblclick accepts only a ref" }] }));
    }
    return this.act({ kind: "dblclick", ref }, options);
  }
  fill(ref, text, options) { return this.act({ kind: "fill", ref, text }, options); }
  setFiles(ref, fileRefs, options) {
    const checkOnly = options?.checkOnly;
    return call("files", this.#args({ mode: "set", ref, fileRefs, ...(checkOnly === undefined ? {} : { checkOnly }) }, options));
  }
  downloads(options) { return call("files", this.#args({ mode: "downloads" }, options)); }
  cancelDownload(downloadId, options) { return call("files", this.#args({ mode: "cancelDownload", downloadId }, options)); }
  press(ref, key, options) { return this.act({ kind: "press", ref, key }, options); }
  select(ref, values, options) { return this.act({ kind: "select", ref, by: options?.by ?? "value", values: [values].flat() }, options); }
  check(ref, options) { return this.act({ kind: "check", ref }, options); }
  uncheck(ref, options) { return this.act({ kind: "uncheck", ref }, options); }
  hover(ref, options) { return this.act({ kind: "hover", ref }, options); }
  scroll(direction, options) { return this.act({ kind: "scroll", direction, ...(options?.amount ? { amount: options.amount } : {}), ...(options?.ref ? { ref: options.ref } : {}) }, options); }
  waitFor(condition, options) { return this.act({ kind: "wait", condition }, options); }
  back(options) { return this.act({ kind: "back" }, options); }
  forward(options) { return this.act({ kind: "forward" }, options); }
  reload(options) { return this.act({ kind: "reload" }, options); }
  navigate(url, options) { return call("navigate", this.#args({ url, ...(options?.snapshot ? { snapshot: true } : {}) }, options)); }
  visit(urls, options) { return call("visit", this.#args({ urls }, options)); }
  screenshot(options) { return call("screenshot", this.#args(options?.ref ? { ref: options.ref } : {}, options)); }
  release(options) { return call("release", this.#args(options?.leaseId === undefined ? {} : { leaseId: options.leaseId }, options)); }
}

const browser = Object.freeze({
  tabs: tabMethods(),
  capabilities: async target => {
    if (target === undefined) return call("list", { title: activeRun?.title }, undefined, true);
    const tab = await tabInfo(typeof target === "string" ? target : target?.guestId);
    return { guestId: tab.guestId, capabilities: tab.capabilities ?? [] };
  },
  docs: (topic, options) => call("docs", { ...(topic === undefined ? {} : { topic }),
    ...(options?.compact === undefined ? {} : { compact: options.compact }) }),
  status: requestId => call("status", { requestId }),
  list: options => call("list", { title: options?.title ?? activeRun?.title }),
  identities: () => call("identities", {}),
  open: async (url, options) => {
    const result = await call("open", { title: options?.title ?? activeRun?.title, url,
      ...(options?.identity === undefined ? {} : { identity: options.identity }),
      ...(options?.visible === undefined ? {} : { visible: options.visible }),
      ...(options?.snapshot ? { snapshot: true } : {}) });
    const guestId = result?.tab?.guestId ?? result?.[0]?.tab?.guestId;
    return Object.assign(new Tab(guestId, options?.title), { opened: result });
  },
  claim: async (reason, options) => {
    const result = await call("claim", { title: options?.title ?? activeRun?.title, reason, ...(options?.urlHint ? { urlHint: options.urlHint } : {}) });
    const guestId = result?.kind === "tabs.claim" ? result.tab?.guestId : (result?.claimed ? result.guestId : undefined);
    return guestId ? Object.assign(new Tab(guestId, options?.title), { claimed: result }) : result;
  },
  tab: (guestId, options) => new Tab(guestId, options?.title),
});

// Persistent per kernel: globalThis of this context and `state` survive between calls.
const context = vm.createContext({
  browser, BrowserError, state: {},
  emit: value => emitText(describe(value)),
  emitImage: image => { if (activeRun && image?.image) activeRun.output.push({ type: "image", handle: image.image }); },
  sleep: ms => new Promise(resolve => { const timer = setTimeout(resolve, Math.max(0, Math.min(Number(ms) || 0, 30_000))); timer.unref?.(); }),
  console: Object.freeze({
    log: (...items) => { if (activeRun && activeRun.logs++ < MAX_LOG_LINES) emitText(items.map(describe).join(" ") + "\n"); },
    error: (...items) => { if (activeRun && activeRun.logs++ < MAX_LOG_LINES) emitText(items.map(describe).join(" ") + "\n"); },
  }),
  JSON, Math, Date, Promise, Array, Object, String, Number, Boolean, RegExp, Map, Set, WeakMap, WeakSet, Error, TypeError, RangeError,
  URL, URLSearchParams, TextEncoder, TextDecoder, structuredClone, encodeURIComponent, decodeURIComponent, isNaN, isFinite, parseInt, parseFloat,
}, { name: "cutex-browser-script", codeGeneration: { strings: true, wasm: false } });

async function run(message) {
  const runState = { id: message.run, firstSeq: seq, deadline: performance.now() + message.syncBudgetMs, title: message.title, output: [], bytes: 0, logs: 0, truncated: false };
  activeRun = runState;
  let ok = true, value, error;
  try {
    const script = new vm.Script(`(async () => {\n${message.code}\n})()`, { filename: `cell-${message.run}.js` });
    value = await script.runInContext(context, { timeout: Math.max(1, message.syncBudgetMs | 0), breakOnSigint: false });
  } catch (caught) {
    ok = false;
    if (caught instanceof BrowserError) {
      const details = errorDetails(caught.details, caught.code);
      const observations = wireObservations.get(caught);
      error = { name: "BrowserError", code: caught.code, message: caught.message,
        ...(caught.requestId ? { requestId: caught.requestId } : {}), ...(caught.hint ? { hint: caught.hint } : {}),
        ...(caught.code === "idempotency_capacity_exceeded" && caught.retryable === true ? { retryable: true } : {}),
        details: observations?.evidence ? { ...details, evidence: JSON.parse(observations.evidence) } : details,
        ...(observations?.steps ? { steps: JSON.parse(observations.steps) } : {}),
      };
    } else {
      error = { name: caught?.name ?? "Error", message: String(caught?.message ?? caught).slice(0, 2000), stack: String(caught?.stack ?? "").split("\n").filter(line => !/^\s+at /.test(line) || /cell-\d+\.js/.test(line)).slice(0, 6).join("\n").slice(0, 2000) };
    }
  }
  if (ok && value !== undefined) emitText(describe(value));
  activeRun = null;
  for (const [id, waiter] of pending) if (waiter.run === runState.id) { pending.delete(id); waiter.reject(new BrowserError({ code: "script_not_running" })); }
  out({ t: "done", run: runState.id, ok, error, output: runState.output, truncated: runState.truncated });
}

const input = readline.createInterface({ input: process.stdin });
input.on("line", line => {
  let message;
  try { message = JSON.parse(line); } catch { return; }
  if (message.t === "run" && !activeRun) { void run(message); return; }
  if (message.t === "run") { out({ t: "done", run: message.run, ok: false, error: { name: "Error", message: "kernel busy" }, output: [] }); return; }
  if (message.t === "reply") {
    const waiter = pending.get(message.seq);
    if (!waiter || waiter.run !== message.run) return;
    pending.delete(message.seq);
    if (activeRun?.id === message.run && typeof activeRun.deadline === "number"
      && Number.isSafeInteger(message.fileTransferTimeMs) && message.fileTransferTimeMs > 0) {
      activeRun.deadline += message.fileTransferTimeMs;
    }
    if (message.error) {
      const error = new BrowserError(message.error);
      const evidence = message.error.details?.evidence;
      const steps = message.error.steps;
      if (steps) error.steps = steps;
      if (evidence || steps) {
        // Keep the checked reply independent of edits by a script catch block.
        wireObservations.set(error, { evidence: evidence && JSON.stringify(evidence), steps: steps && JSON.stringify(steps) });
      }
      waiter.reject(error);
    } else {
      waiter.resolve(message.result);
    }
  }
});
input.on("close", () => process.exit(0));
out({ t: "ready", node: process.version });
