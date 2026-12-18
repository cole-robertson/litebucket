import type { IncomingMessage, ServerResponse } from 'node:http';

export const COMMIT_NOTIFY_PATH: '/_litebucket/notify';

export interface WriteForwardingOptions {
  prefix?: string | ((req: any) => string | null);
  forwardSecret?: string;
  rywMaxWaitMs?: number;
  timeoutMs?: number;
  ownerResolver?: (prefix: string | null) => string | null;
  standbyPeers?: string[];
}

export function validatePeerOrigin(rawUrl: string): string | null;

export function createWriteForwardingMiddleware(
  options?: WriteForwardingOptions
): (req: IncomingMessage & { rawBody?: Buffer }, res: ServerResponse, next: () => void) => Promise<void>;

export function createFetchWriteForwarding<TArgs extends unknown[]>(
  handler: (request: Request, ...args: TArgs) => Promise<Response> | Response,
  options?: WriteForwardingOptions
): (request: Request, ...args: TArgs) => Promise<Response>;
