"use strict";
var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getOwnPropSymbols = Object.getOwnPropertySymbols;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __propIsEnum = Object.prototype.propertyIsEnumerable;
var __defNormalProp = (obj, key, value) => key in obj ? __defProp(obj, key, { enumerable: true, configurable: true, writable: true, value }) : obj[key] = value;
var __spreadValues = (a, b) => {
  for (var prop in b || (b = {}))
    if (__hasOwnProp.call(b, prop))
      __defNormalProp(a, prop, b[prop]);
  if (__getOwnPropSymbols)
    for (var prop of __getOwnPropSymbols(b)) {
      if (__propIsEnum.call(b, prop))
        __defNormalProp(a, prop, b[prop]);
    }
  return a;
};
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, { get: all[name], enumerable: true });
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(
  // If the importer is in node compatibility mode or this is not an ESM
  // file that has been converted to a CommonJS file using a Babel-
  // compatible transform (i.e. "__esModule" has not been set), then set
  // "default" to the CommonJS "module.exports" for node compatibility.
  isNodeMode || !mod || !mod.__esModule ? __defProp(target, "default", { value: mod, enumerable: true }) : target,
  mod
));
var __toCommonJS = (mod) => __copyProps(__defProp({}, "__esModule", { value: true }), mod);

// src/index.ts
var index_exports = {};
__export(index_exports, {
  VizrNodeClient: () => VizrNodeClient,
  default: () => index_default,
  flush: () => flush,
  identify: () => identify,
  init: () => init,
  shutdown: () => shutdown,
  track: () => track
});
module.exports = __toCommonJS(index_exports);
var import_https = __toESM(require("https"));
var import_http = __toESM(require("http"));
var import_url = require("url");
var VizrNodeClient = class {
  constructor(config) {
    this.queue = [];
    this.flushTimer = null;
    this.config = __spreadValues({
      host: "https://vizr.app",
      secretKey: "",
      flushInterval: 5e3,
      batchSize: 50,
      timeout: 1e4,
      debug: false
    }, config);
    this.flushTimer = setInterval(() => this.flush(), this.config.flushInterval);
    if (this.flushTimer.unref) this.flushTimer.unref();
  }
  log(...args) {
    if (this.config.debug) console.log("[Vizr/node]", ...args);
  }
  enqueue(event) {
    this.queue.push(event);
    this.log("queued", event.event_name, "queue size:", this.queue.length);
    if (this.queue.length >= this.config.batchSize) {
      this.flush();
    }
  }
  /**
   * Track a server-side event.
   *
   * @example
   * vizr.track('subscription_created', { userId: 'user_123', properties: { plan: 'pro', mrr: 99 } });
   */
  track(eventName, options = {}) {
    var _a, _b;
    this.enqueue({
      site_id: this.config.siteId,
      event_name: eventName,
      user_id: options.userId,
      anonymous_id: options.anonymousId,
      session_id: options.sessionId,
      properties: (_a = options.properties) != null ? _a : {},
      received_at: ((_b = options.timestamp) != null ? _b : /* @__PURE__ */ new Date()).toISOString()
    });
    return this;
  }
  /**
   * Identify a user with traits.
   *
   * @example
   * vizr.identify({ userId: 'user_123', traits: { email: 'emma@example.com', plan: 'pro' } });
   */
  identify(options) {
    var _a;
    this.enqueue({
      site_id: this.config.siteId,
      event_name: "$identify",
      user_id: options.userId,
      anonymous_id: options.anonymousId,
      properties: __spreadValues({}, options.traits),
      received_at: ((_a = options.timestamp) != null ? _a : /* @__PURE__ */ new Date()).toISOString()
    });
    return this;
  }
  /**
   * Flush all queued events immediately. Returns a promise that resolves when flushed.
   * Call this before process exit to ensure all events are sent.
   *
   * @example
   * process.on('SIGTERM', async () => { await vizr.flush(); process.exit(0); });
   */
  async flush() {
    if (this.queue.length === 0) return;
    const batch = this.queue.splice(0, this.config.batchSize);
    this.log("flushing", batch.length, "events");
    try {
      await Promise.all(batch.map((event) => this.send(event)));
    } catch (err) {
      this.log("flush error", err);
      this.queue.unshift(...batch);
    }
  }
  send(payload) {
    return new Promise((resolve, reject) => {
      const body = JSON.stringify(payload);
      const url = new import_url.URL("/api/v1/ingest", this.config.host);
      const lib = url.protocol === "https:" ? import_https.default : import_http.default;
      const headers = {
        "Content-Type": "application/json",
        "Content-Length": String(Buffer.byteLength(body)),
        "User-Agent": `vizr-node/0.1.0`
      };
      if (this.config.secretKey) {
        headers["Authorization"] = `Bearer ${this.config.secretKey}`;
      }
      const req = lib.request(
        {
          hostname: url.hostname,
          port: url.port || (url.protocol === "https:" ? 443 : 80),
          path: url.pathname,
          method: "POST",
          headers,
          timeout: this.config.timeout
        },
        (res) => {
          res.resume();
          if (res.statusCode && res.statusCode >= 400) {
            reject(new Error(`Vizr API error: ${res.statusCode}`));
          } else {
            resolve();
          }
        }
      );
      req.on("error", reject);
      req.on("timeout", () => {
        req.destroy();
        reject(new Error("Vizr request timeout"));
      });
      req.write(body);
      req.end();
    });
  }
  /** Shutdown the client and flush remaining events. */
  async shutdown() {
    if (this.flushTimer) clearInterval(this.flushTimer);
    await this.flush();
  }
};
var instance = null;
function init(config) {
  instance = new VizrNodeClient(config);
  return instance;
}
function track(eventName, options) {
  instance == null ? void 0 : instance.track(eventName, options);
}
function identify(options) {
  instance == null ? void 0 : instance.identify(options);
}
async function flush() {
  await (instance == null ? void 0 : instance.flush());
}
async function shutdown() {
  await (instance == null ? void 0 : instance.shutdown());
}
var index_default = { init, track, identify, flush, shutdown };
// Annotate the CommonJS export names for ESM import in node:
0 && (module.exports = {
  VizrNodeClient,
  flush,
  identify,
  init,
  shutdown,
  track
});
