// Concatenated with script_kernel.cjs. Locator objects keep selectors only,
// never refs. Each execution goes through the ordinary broker checks.
const expectStep = Symbol("expectStep");

function invalid(field) {
  throw new BrowserError({ code: "invalid_request", message: "Invalid locator argument: " + field,
    details: [{ field, rule: "See browser.docs('locator') for allowed values." }] });
}
function optionsOf(o, allowed) {
  if (o === undefined) return {};
  if (!o || typeof o !== "object" || Array.isArray(o)) invalid("options");
  const copy = { ...o };
  for (const k of Object.keys(copy)) if (!allowed.includes(k)) invalid("options");
  return copy;
}
function queryString(s, field, max = 1024) {
  if (typeof s !== "string" || !s.length || s.length > max * 2 || [...s].length > max) invalid(field);
  return s;
}
async function tabInfo(id) {
  const info = (await browser.list()).find(t => t.guestId === id);
  if (!info) throw new BrowserError({ code: "lease_revoked", message: "No active lease for this tab." });
  return info;
}
class Page extends Tab {
  constructor(id, label) { super(id, label); delete this.title; this.label = label; }
  async title() { return (await tabInfo(this.guestId)).title; }
}
function tabMethods() {
  return Object.freeze({
    list: options => browser.list(options),
    selected: async () => null,
    get: async id => new Page((await tabInfo(id)).guestId),
    new: async (url = "about:blank", options) => {
      const tab = await browser.open(url, optionsOf(options, ["title","identity","visible","snapshot"]));
      return Object.assign(new Page(tab.guestId, tab.title), { opened: tab.opened });
    },
  });
}
function remaining(clock) {
  if (!clock.run || clock.run !== activeRun) throw new BrowserError({ code: "script_not_running" });
  const ms = Math.ceil(clock.deadline - performance.now());
  if (ms < 1) throw new BrowserError({ code: "deadline_exceeded", message: "Locator timeout elapsed." });
  return ms;
}
function budget(timeout = 8000) {
  if (!Number.isInteger(timeout) || timeout < 1 || timeout > 8000) invalid("timeout");
  return { run: activeRun, deadline: Math.min(activeRun?.deadline, performance.now() + timeout) };
}
function makeStep(by, value, options) {
  const opts = optionsOf(options, by === "role" ? ["name","exact"] : ["exact"]);
  if (opts.exact !== undefined && typeof opts.exact !== "boolean") invalid("exact");
  if (opts.name !== undefined) queryString(opts.name, "name");
  return { by, value: queryString(value, "value", by === "role" ? 256 : 1024), ...opts };
}
function expectation(value) {
  const { visible } = optionsOf(value, ["visible"]);
  const { text, role, ...opts } = optionsOf(visible, ["text","role","name","exact"]);
  if ((text === undefined) === (role === undefined)) invalid("expect.visible");
  return text === undefined ? makeStep("role", role, opts) : makeStep("text", text, opts);
}
class Scope {
  constructor(tab, steps) {
    this.tab = tab;
    this.steps = Object.freeze(steps.map(step => Object.freeze(step)));
    Object.freeze(this);
  }
  _child(step) {
    if (this.steps.length >= 8) invalid("locator");
    return new Locator(this.tab, [...this.steps, step]);
  }
  getByRole(role, options) { return this._child(makeStep("role", role, options)); }
  getByText(text, options) { return this._child(makeStep("text", text, options)); }
  getByLabel(label, options) { return this._child(makeStep("label", label, options)); }
  getByPlaceholder(value, options) { return this._child(makeStep("placeholder", value, options)); }
  locator(css) { return this._child(makeStep("css", css)); }
}
class PlaywrightPage extends Scope {
  constructor(tab) { super(tab, []); }
  domSnapshot(options) { return this.tab.read(options); }
  waitForURL(url, options) { return this.tab.waitFor({ kind: "url", url }, optionsOf(options, ["title"])); }
  waitForLoadState(state = "load", options) { return this.tab.waitFor({ kind: "load", state }, optionsOf(options, ["title"])); }
}
function requireMatch(result) {
  const m = result?.match;
  if (!m || !Number.isSafeInteger(m.count) || m.count < 0 || typeof m.matched !== "boolean")
    throw new BrowserError({ code: "invalid_result", message: "Missing locator evidence." });
  return m;
}
function noMatch(m) {
  const reason = m.reason ?? "not_found";
  throw new BrowserError({ code: "locator_not_matched", message: "Locator did not match: " + reason, details: { stage: "locator", reason } });
}
class Locator extends Scope {
  #refine(key, value) {
    const step = this.steps.at(-1);
    if (step[key] !== undefined || (key === "hasText" && step.nth !== undefined)) invalid(key);
    return new Locator(this.tab, [...this.steps.slice(0, -1), { ...step, [key]: value }]);
  }
  filter(options) { return this.#refine("hasText", queryString(optionsOf(options, ["hasText"]).hasText, "hasText")); }
  nth(i) { if (!Number.isInteger(i) || i < -1 || i > 9999) invalid("nth"); return this.#refine("nth", i); }
  first() { return this.nth(0); }
  last() { return this.nth(-1); }
  async #read(key) {
    const m = requireMatch(await this.tab.find({ locator: this.steps, strict: key !== "count" }));
    if (m.reason === "limit") noMatch(m);
    if (key === "count") return m.count;
    if (m.count === 0 && key !== "text") return false;
    if (!m.matched || m.count !== 1 || m[key] === undefined) noMatch(m);
    return m[key];
  }
  count() { return this.#read("count"); }
  isVisible() { return this.#read("visible"); }
  isEnabled() { return this.#read("enabled"); }
  innerText() { return this.#read("text"); }
  async waitFor(options) {
    const { state = "visible", timeout } = optionsOf(options, ["state","timeout"]);
    const clock = budget(timeout);
    const m = requireMatch(await this.tab.find({ locator: this.steps, state, strict: true, timeoutMs: remaining(clock) }));
    if (!m.matched || m.reason) noMatch(m);
    return m;
  }
  async #resolve(clock, state, title) {
    // Pin guestId and label before awaiting; changing the caller's handle must
    // never redirect an in-flight action to a different lease.
    const tab = new Tab(this.tab.guestId, title ?? (this.tab instanceof Page ? this.tab.label : this.tab.title));
    const found = await tab.find({ locator: this.steps, strict: true, state, timeoutMs: remaining(clock) });
    const m = requireMatch(found);
    if (!m.matched || m.count !== 1 || m.reason || (state === "actionable" && m.visible === false) || m.enabled === false ||
        found.truncated || found.nodes?.length !== 1 || !found.nodes[0]?.ref) noMatch(m);
    return { tab, ref: found.nodes[0].ref };
  }
  async #write(action, options) {
    const { timeout, expect } = optionsOf(options, ["timeout","expect"]);
    const clock = budget(timeout);
    const post = expect === undefined ? null : expectation(expect);
    const { tab, ref } = await this.#resolve(clock, "actionable");
    remaining(clock);
    const write = tab.act({ ...action, ref });
    const ordinal = seq - clock.run.firstSeq;
    const receipt = await write;
    if (!post) return receipt;
    try {
      const read = await tab.find({ locator: [post], state: "visible", strict: true, timeoutMs: remaining(clock) }, { [expectStep]: ordinal });
      return { ...receipt, expect: requireMatch(read) };
    } catch (error) {
      return { ...receipt, expectError: { code: error.code ?? "browser_unavailable", message: error.message } };
    }
  }
  async click(options) {
    const opts = optionsOf(options, ["timeout","expect","dialog"]);
    const action = wireAction({ kind: "click", ...("dialog" in opts ? { dialog: opts.dialog } : {}) });
    // Reject malformed policies before resolving a ref. The Rust broker
    // validates the policy again with the rest of the final action.
    if ("dialog" in action) {
      const d = optionsOf(action.dialog, ["type","message","response","text","timeoutMs"]);
      if (!["alert","confirm","prompt"].includes(d.type) || !["accept","dismiss"].includes(d.response)
          || ("timeoutMs" in d && (!Number.isInteger(d.timeoutMs) || d.timeoutMs < 1 || d.timeoutMs > 5000))
          || ("text" in d && (d.type !== "prompt" || d.response !== "accept"))
          || ["message","text"].some(k => k in d && (typeof d[k] !== "string" || [...d[k]].length > 4096))) {
        invalid("dialog");
      }
    }
    delete opts.dialog;
    return this.#write(action, opts);
  }
  dblclick(options) { return this.#write({ kind: "dblclick" }, options); }
  fill(text, options) { return this.#write({ kind: "fill", text }, options); }
  async setFiles(fileRefs, options) {
    const { checkOnly, timeout, title } = optionsOf(options, ["checkOnly", "timeout", "title"]);
    if (checkOnly !== undefined && typeof checkOnly !== "boolean") invalid("checkOnly");
    if (!Array.isArray(fileRefs) || fileRefs.length < 1 || fileRefs.length > 8) invalid("fileRefs");
    const files = [...fileRefs];
    if (files.some(file => typeof file !== "string") || new Set(files).size !== files.length) invalid("fileRefs");
    const clock = budget(timeout);
    // Selection targets an enabled file input. CDP does not need a hit point.
    const { tab, ref } = await this.#resolve(clock, "enabled", title);
    remaining(clock);
    return tab.setFiles(ref, files, { checkOnly });
  }
  press(key, options) { return this.#write({ kind: "press", key }, options); }
  check(options) { return this.#write({ kind: "check" }, options); }
  uncheck(options) { return this.#write({ kind: "uncheck" }, options); }
  setChecked(checked, options) {
    if (typeof checked !== "boolean") invalid("checked");
    return checked ? this.check(options) : this.uncheck(options);
  }
  hover(options) { return this.#write({ kind: "hover" }, options); }
  selectOption(value, options) {
    const { by, ...opts } = optionsOf(options, ["by","timeout","expect"]);
    let mode = by;
    const values = (Array.isArray(value) ? value : [value]).map(item => {
      if (typeof item === "string") { mode ??= "value"; return item; }
      const obj = optionsOf(item, ["value","label"]);
      const keys = Object.keys(obj);
      if (keys.length !== 1 || (mode !== undefined && mode !== keys[0])) invalid("selectOption");
      mode = keys[0];
      return obj[mode];
    });
    return this.#write({ kind: "select", by: mode, values }, opts);
  }
}
