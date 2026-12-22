import {
  GetQueueUrlCommand,
  ReceiveMessageCommand,
  SQS,
} from "@aws-sdk/client-sqs";
import { Consumer } from "sqs-consumer";
import { LogThrottle, withReceiveBackoff } from "../../src/utils/consumer-backoff";

const QUEUE_URL = "http://localhost:4566/000000000000/missing-queue";

/** The error AWS SDK v3 raises when ReceiveMessage targets a missing queue */
const queueDoesNotExist = () =>
  Object.assign(new Error("The specified queue does not exist."), {
    name: "QueueDoesNotExist",
    $metadata: { httpStatusCode: 400 },
    $fault: "client",
  });

const sqsThatFailsReceive = () => {
  const sqs = new SQS({
    region: "us-east-1",
    credentials: { accessKeyId: "x", secretAccessKey: "x" },
  });
  const send = jest
    .spyOn(sqs, "send")
    .mockImplementation(async () => {
      throw queueDoesNotExist();
    });
  return { sqs, send };
};

/** Runs a real sqs-consumer against `sqs` for `ms` and counts its errors */
const runConsumer = async (sqs: SQS, ms: number) => {
  const consumer = Consumer.create({
    sqs,
    queueUrl: QUEUE_URL,
    handleMessageBatch: async () => undefined,
  });
  let errors = 0;
  consumer.on("error", () => errors++);
  consumer.start();
  await new Promise((resolve) => setTimeout(resolve, ms));
  consumer.stop();
  return errors;
};

describe("consumer back-off on a missing queue", () => {
  it("without back-off, sqs-consumer re-polls a missing queue in a tight loop", async () => {
    const { sqs, send } = sqsThatFailsReceive();

    const errors = await runConsumer(sqs, 500);

    // Documents the bug: hundreds of polls in half a second
    expect(errors).toBeGreaterThan(100);
    expect(send.mock.calls.length).toBeGreaterThan(100);
  });

  it("with back-off, a missing queue is polled only a handful of times", async () => {
    const { sqs, send } = sqsThatFailsReceive();

    const errors = await runConsumer(
      withReceiveBackoff(sqs, { baseMs: 100, maxMs: 1000 }),
      500
    );

    // Polls at ~0, ~100 and ~300ms; the next is due at ~700ms
    expect(send.mock.calls.length).toBeLessThanOrEqual(4);
    expect(errors).toBeLessThanOrEqual(4);
    expect(send.mock.calls[0][0]).toBeInstanceOf(ReceiveMessageCommand);
  });
});

describe("withReceiveBackoff", () => {
  beforeEach(() => jest.useFakeTimers());
  afterEach(() => jest.useRealTimers());

  const settlesAfter = async (promise: Promise<unknown>, ms: number) => {
    let settled = false;
    promise.then(
      () => (settled = true),
      () => (settled = true)
    );
    await jest.advanceTimersByTimeAsync(ms - 1);
    expect(settled).toBe(false);
    await jest.advanceTimersByTimeAsync(1);
    expect(settled).toBe(true);
  };

  it("doubles the wait on each consecutive failure up to the cap, and resets after a success", async () => {
    const sqs = new SQS({ region: "us-east-1" });
    const send = jest.spyOn(sqs, "send");
    const wrapped = withReceiveBackoff(sqs, { baseMs: 100, maxMs: 400 });
    const receive = () =>
      wrapped.send(new ReceiveMessageCommand({ QueueUrl: QUEUE_URL }));

    send.mockImplementation(async () => {
      throw queueDoesNotExist();
    });
    for (const expectedWait of [100, 200, 400, 400]) {
      const call = receive();
      call.catch(() => undefined);
      await settlesAfter(call, expectedWait);
      await expect(call).rejects.toMatchObject({ name: "QueueDoesNotExist" });
    }

    send.mockImplementation(async () => ({ Messages: [] }));
    await expect(receive()).resolves.toEqual({ Messages: [] });

    send.mockImplementation(async () => {
      throw queueDoesNotExist();
    });
    const afterReset = receive();
    afterReset.catch(() => undefined);
    await settlesAfter(afterReset, 100);
  });

  it("does not delay other commands", async () => {
    const sqs = new SQS({ region: "us-east-1" });
    jest.spyOn(sqs, "send").mockImplementation(async () => {
      throw queueDoesNotExist();
    });
    const wrapped = withReceiveBackoff(sqs, { baseMs: 100 });

    await expect(
      wrapped.send(new GetQueueUrlCommand({ QueueName: "missing-queue" }))
    ).rejects.toMatchObject({ name: "QueueDoesNotExist" });
  });
});

describe("LogThrottle", () => {
  it("logs the first occurrence, then at most once per window with the suppressed count", () => {
    let now = 0;
    const throttle = new LogThrottle(30000, () => now);

    expect(throttle.check("QueueDoesNotExist")).toEqual({
      shouldLog: true,
      suppressed: 0,
    });
    for (let i = 0; i < 1000; i++) {
      now += 10;
      expect(throttle.check("QueueDoesNotExist").shouldLog).toBe(false);
    }
    expect(throttle.check("OtherError").shouldLog).toBe(true);

    now = 30000;
    expect(throttle.check("QueueDoesNotExist")).toEqual({
      shouldLog: true,
      suppressed: 1000,
    });
  });
});
