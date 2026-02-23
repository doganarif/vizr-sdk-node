import https from 'https';
import http from 'http';
import { URL } from 'url';

export interface VizrNodeConfig {
  siteId: string;
  secretKey?: string;
  host?: string;
  flushInterval?: number;  // ms, default 5000
  batchSize?: number;       // default 50
  timeout?: number;         // ms, default 10000
  debug?: boolean;
}

export interface NodeEventProperties {
  [key: string]: string | number | boolean | null | undefined;
}

export interface TrackOptions {
  userId?: string;
  anonymousId?: string;
  sessionId?: string;
  properties?: NodeEventProperties;
  timestamp?: Date;
}

export interface IdentifyOptions {
  userId: string;
  traits?: NodeEventProperties;
  anonymousId?: string;
  timestamp?: Date;
}

interface QueuedEvent {
  site_id: string;
  event_name: string;
  user_id?: string;
  anonymous_id?: string;
  session_id?: string;
  properties: NodeEventProperties;
  received_at: string;
}

class VizrNodeClient {
  private config: Required<VizrNodeConfig>;
  private queue: QueuedEvent[] = [];
  private flushTimer: ReturnType<typeof setInterval> | null = null;

  constructor(config: VizrNodeConfig) {
    this.config = {
      host: 'https://vizr.app',
      secretKey: '',
      flushInterval: 5000,
      batchSize: 50,
      timeout: 10000,
      debug: false,
      ...config,
    };

    // Start flush timer
    this.flushTimer = setInterval(() => this.flush(), this.config.flushInterval);
    if (this.flushTimer.unref) this.flushTimer.unref(); // Don't block process exit
  }

  private log(...args: unknown[]): void {
    if (this.config.debug) console.log('[Vizr/node]', ...args);
  }

  private enqueue(event: QueuedEvent): void {
    this.queue.push(event);
    this.log('queued', event.event_name, 'queue size:', this.queue.length);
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
  track(eventName: string, options: TrackOptions = {}): this {
    this.enqueue({
      site_id: this.config.siteId,
      event_name: eventName,
      user_id: options.userId,
      anonymous_id: options.anonymousId,
      session_id: options.sessionId,
      properties: options.properties ?? {},
      received_at: (options.timestamp ?? new Date()).toISOString(),
    });
    return this;
  }

  /**
   * Identify a user with traits.
   *
   * @example
   * vizr.identify({ userId: 'user_123', traits: { email: 'emma@example.com', plan: 'pro' } });
   */
  identify(options: IdentifyOptions): this {
    this.enqueue({
      site_id: this.config.siteId,
      event_name: '$identify',
      user_id: options.userId,
      anonymous_id: options.anonymousId,
      properties: { ...options.traits },
      received_at: (options.timestamp ?? new Date()).toISOString(),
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
  async flush(): Promise<void> {
    if (this.queue.length === 0) return;
    const batch = this.queue.splice(0, this.config.batchSize);
    this.log('flushing', batch.length, 'events');

    try {
      await Promise.all(batch.map(event => this.send(event)));
    } catch (err) {
      this.log('flush error', err);
      // Re-queue failed events
      this.queue.unshift(...batch);
    }
  }

  private send(payload: QueuedEvent): Promise<void> {
    return new Promise((resolve, reject) => {
      const body = JSON.stringify(payload);
      const url = new URL('/api/v1/ingest', this.config.host);
      const lib = url.protocol === 'https:' ? https : http;

      const headers: Record<string, string> = {
        'Content-Type': 'application/json',
        'Content-Length': String(Buffer.byteLength(body)),
        'User-Agent': `vizr-node/0.1.0`,
      };

      if (this.config.secretKey) {
        headers['Authorization'] = `Bearer ${this.config.secretKey}`;
      }

      const req = lib.request(
        { hostname: url.hostname, port: url.port || (url.protocol === 'https:' ? 443 : 80),
          path: url.pathname, method: 'POST', headers, timeout: this.config.timeout },
        res => {
          res.resume(); // drain
          if (res.statusCode && res.statusCode >= 400) {
            reject(new Error(`Vizr API error: ${res.statusCode}`));
          } else {
            resolve();
          }
        }
      );

      req.on('error', reject);
      req.on('timeout', () => { req.destroy(); reject(new Error('Vizr request timeout')); });
      req.write(body);
      req.end();
    });
  }

  /** Shutdown the client and flush remaining events. */
  async shutdown(): Promise<void> {
    if (this.flushTimer) clearInterval(this.flushTimer);
    await this.flush();
  }
}

export { VizrNodeClient };

// Singleton API
let instance: VizrNodeClient | null = null;

/**
 * Initialize the Vizr Node.js SDK.
 *
 * @example
 * import vizr from '@vizr/node';
 * vizr.init({ siteId: 'vzr_your_site_id', secretKey: 'vzr_live_xxx' });
 */
function init(config: VizrNodeConfig): VizrNodeClient {
  instance = new VizrNodeClient(config);
  return instance;
}

function track(eventName: string, options?: TrackOptions): void {
  instance?.track(eventName, options);
}

function identify(options: IdentifyOptions): void {
  instance?.identify(options);
}

async function flush(): Promise<void> {
  await instance?.flush();
}

async function shutdown(): Promise<void> {
  await instance?.shutdown();
}

export default { init, track, identify, flush, shutdown };
export { init, track, identify, flush, shutdown };
