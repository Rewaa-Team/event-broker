import { ReceiveMessageCommand, SQS } from "@aws-sdk/client-sqs";

export const RECEIVE_BACKOFF_BASE_MS = 1000;
export const RECEIVE_BACKOFF_MAX_MS = 30000;
export const QUEUE_ERROR_LOG_WINDOW_MS = 30000;

/**
 * sqs-consumer may resolve its own copy of @aws-sdk/client-sqs, so
 * instanceof alone is not enough.
 */
const isReceiveMessageCommand = (command: unknown): boolean =>
  command instanceof ReceiveMessageCommand ||
  (command as any)?.constructor?.name === "ReceiveMessageCommand";

export interface ReceiveBackoffOptions {
  baseMs?: number;
  maxMs?: number;
}

/**
 * Wraps an SQS client so that a failed ReceiveMessage call waits before it
 * rejects, doubling the wait on each consecutive failure (capped at maxMs)
 * and resetting after a successful receive.
 *
 * sqs-consumer 6.x restarts polling with no pause after a receive error,
 * unless the error matches its own connection-error check. That check only
 * knows the AWS SDK v2 code for a missing queue, so with SDK v3
 * (`QueueDoesNotExist`) a consumer whose queue does not exist polls in a
 * tight loop and emits thousands of errors a second.
 *
 * Every other command goes straight to the wrapped client.
 */
export const withReceiveBackoff = (
  client: SQS,
  options: ReceiveBackoffOptions = {}
): SQS => {
  const baseMs = options.baseMs ?? RECEIVE_BACKOFF_BASE_MS;
  const maxMs = options.maxMs ?? RECEIVE_BACKOFF_MAX_MS;
  let consecutiveFailures = 0;

  const wrapped: SQS = Object.create(client);
  wrapped.send = (async (command: any, ...rest: any[]) => {
    if (!isReceiveMessageCommand(command)) {
      return (client as any).send(command, ...rest);
    }
    try {
      const result = await (client as any).send(command, ...rest);
      consecutiveFailures = 0;
      return result;
    } catch (error) {
      const waitMs = Math.min(baseMs * 2 ** consecutiveFailures, maxMs);
      consecutiveFailures++;
      await new Promise<void>((resolve) => {
        // Don't hold the process open (e.g. on shutdown) just to back off
        setTimeout(resolve, waitMs).unref();
      });
      throw error;
    }
  }) as SQS["send"];
  return wrapped;
};

/**
 * Lets the first occurrence of a key through, then at most one per window.
 * `suppressed` says how many occurrences were dropped since the last one
 * let through, so the caller can report them.
 */
export class LogThrottle {
  private readonly lastLoggedAt = new Map<string, number>();
  private readonly suppressedCounts = new Map<string, number>();

  constructor(
    private readonly windowMs: number = QUEUE_ERROR_LOG_WINDOW_MS,
    private readonly now: () => number = Date.now
  ) {}

  check(key: string): { shouldLog: boolean; suppressed: number } {
    const now = this.now();
    const last = this.lastLoggedAt.get(key);
    if (last !== undefined && now - last < this.windowMs) {
      this.suppressedCounts.set(key, (this.suppressedCounts.get(key) ?? 0) + 1);
      return { shouldLog: false, suppressed: 0 };
    }
    const suppressed = this.suppressedCounts.get(key) ?? 0;
    this.lastLoggedAt.set(key, now);
    this.suppressedCounts.delete(key);
    return { shouldLog: true, suppressed };
  }
}
