// Type definitions for prefork-framework (optional, for TS users).

export interface LifecycleHooks {
  /** Called once per worker before it starts accepting traffic. Use to init DB pools etc. */
  onWorkerStart?: (context: any) => void | Promise<void>;
  /** Called once per worker while draining. Use to release resources. */
  onWorkerStop?: (context: any) => void | Promise<void>;
  /** Called per request to enrich the logging context. Sync or async. */
  onRequestContext?: (req: any) => Record<string, any> | Promise<Record<string, any>>;
}

export interface LogConfig {
  /** pino level; overrides LOG_LEVEL for this service. */
  level?: 'debug' | 'info' | 'warn' | 'error' | 'fatal';
  /** Directory for log files. Set to write JSON logs to files (empty/undefined => stdout only). */
  dir?: string;
  /** Base filename (default `${service}-${role}[-${workerId}]`). */
  file?: string;
  /** Rotation: 'daily' (default when dir set) appends `-YYYY-MM-DD`; 'off' uses a single file. */
  rotate?: 'daily' | 'off';
  /** Also echo to stdout when dir is set (default false; stdout-only when no dir). */
  console?: boolean;
  /** pino redact paths. */
  redact?: string[];
}

export interface FrameworkOptions {
  /** Absolute path (or resolvable id) to the business app module exporting a request handler. */
  appPath: string;
  serviceName: string;
  port?: number;
  /** Bind address. Use "::" for dual-stack IPv4+IPv6. */
  host?: string;
  /** Number of workers. 0 (default) => CPU core count. */
  workers?: number;
  /** Recycle a worker after this many requests. 0 disables. */
  maxRequests?: number;
  /** Master handover threshold in ms. 0 disables. */
  masterTtlMs?: number;
  logLevel?: 'debug' | 'info' | 'warn' | 'error' | 'fatal';
  /** Business-specific log config; overrides LOG_* env vars. */
  logger?: LogConfig;
  lockPath?: string;
  reloadTriggerPath?: string;
  hooks?: LifecycleHooks;
}

export function startService(options: FrameworkOptions): void;
/** Business logger. Auto-tags `module: 'business'` and inherits ALS context. */
export function getBusinessLogger(bindings?: Record<string, any>): any;
export function getStore(): Record<string, any> | undefined;
