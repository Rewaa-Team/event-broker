import EventEmitter from "events";
import { Consumer } from "sqs-consumer";
import {
  DEFAULT_BATCH_SIZE,
  DEFAULT_MESSAGE_DELAY,
  DEFAULT_OUTBOX_TOPIC_DELAY,
  DEFAULT_OUTBOX_TOPIC_NAME,
  DEFAULT_VISIBILITY_TIMEOUT,
  DLQ_PREFIX,
  PAYLOAD_STRUCTURE_VERSION_V2,
  SOURCE_QUEUE_PREFIX,
  TOPIC_SUBSCRIBE_CHUNK_SIZE,
} from "../constants";
import { v4 } from "uuid";
import {
  IEmitterOptions,
  IEmitter,
  ISQSMessage,
  Queue,
  Topic,
  IFailedEventMessage,
  IEmitOptions,
  EventListener,
  ConsumeOptions,
  ISNSReceiveMessage,
  ExchangeType,
  ProcessMessageOptions,
  MessageDeleteOptions,
  IBatchMessage,
  IBatchEmitOptions,
  IFailedEmitBatchMessage,
  IFailedConsumerMessages,
  FailedEventCategory,
  ProcessMessageContext,
  Logger,
  IMessage,
  EmitPayload,
  EmitBatchPayload,
  ConsumerIdempotencyStrategy,
  MessageMetaData,
} from "../types";
import { PublishResponse, SubscribeResponse } from "@aws-sdk/client-sns";
import { Message, SendMessageResult } from "@aws-sdk/client-sqs";
import { EventSourceMappingConfiguration } from "@aws-sdk/client-lambda";
import { SNSProducer } from "../producers/producer.sns";
import { SQSProducer } from "../producers/producer.sqs";
import { LambdaClient } from "../utils/lambda.client";
import { IOutbox, OutboxConfig, OutboxEventPayload } from "../outbox/types";
import { Outbox } from "../outbox/outbox.sqns";
import { delay } from "../utils/utils";
import { DynamoClient } from "../utils/dynamo.client";
import { DynamoTable } from "../utils/types";
import { DynamoTablesStructure } from "../utils/constants";
import { createHash } from "crypto";
import { brotliCompress, brotliDecompress } from "zlib";
import { promisify } from "util";
import { NodeHttpHandler } from "@smithy/node-http-handler";
import { Agent as HttpsAgent } from "https";
import { Agent as HttpAgent } from "http";

const brotliCompressAsync = promisify(brotliCompress);
const brotliDecompressAsync = promisify(brotliDecompress);

export class SqnsEmitter implements IEmitter {
  private snsProducer!: SNSProducer;
  private sqsProducer!: SQSProducer;
  private lambdaClient!: LambdaClient;
  private dynamoClient!: DynamoClient;
  private localEmitter!: EventEmitter;
  private options!: IEmitterOptions;
  private topicListeners: Map<string, EventListener<any>[]> = new Map();
  private topics: Map<string, Topic & { isDefaultQueue?: boolean }> = new Map();
  private queues: Map<string, Queue> = new Map();
  private consumersRunning: boolean = false;
  private outbox?: IOutbox;
  private totalActiveConsumers: number = 0;
  private totalInflightMessages: number = 0;

  constructor(private readonly logger: Logger, options: IEmitterOptions) {
    this.options = options;
    this.logger = logger;
    if (!this.options.awsConfig) {
      throw new Error(
        `awsConfig is required in options when using external broker.`
      );
    }
    this.localEmitter = options.localEmitter;
    const keepAliveHandler = new NodeHttpHandler({
      httpsAgent: new HttpsAgent({ keepAlive: true }),
      httpAgent: new HttpAgent({ keepAlive: true }),
    });
    this.snsProducer = new SNSProducer(this.logger, {
      requestHandler: keepAliveHandler,
      ...(this.options.snsConfig || { ...this.options.awsConfig }),
    });
    this.sqsProducer = new SQSProducer(this.logger, {
      requestHandler: keepAliveHandler,
      ...(this.options.sqsConfig || { ...this.options.awsConfig }),
    });
    this.lambdaClient = new LambdaClient(
      this.logger,
      this.options.lambdaConfig || { ...this.options.awsConfig }
    );
    this.dynamoClient = new DynamoClient(
      this.logger,
      this.options.dynamoConfig || { ...this.options.awsConfig }
    );
    this.addDefaultTopics();
    if (this.options.outboxConfig) {
      this.configureOutbox(this.options.outboxConfig);
    }
  }

  private getUniqueKeyForTopicListener(eventName: string, queueName: string) {
    return `${eventName}-${queueName}`;
  }

  private getTopicListeners(eventName: string, queueName: string) {
    return this.topicListeners.get(
      this.getUniqueKeyForTopicListener(eventName, queueName)
    );
  }

  private addTopicListener(
    eventName: string,
    queueName: string,
    listener: EventListener<any>
  ) {
    const listeners = this.getTopicListeners(eventName, queueName) ?? [];
    listeners.push(listener);
    this.topicListeners.set(
      this.getUniqueKeyForTopicListener(eventName, queueName),
      listeners
    );
  }

  async bootstrap(topics?: Topic[]) {
    if (topics?.length) {
      topics.forEach((topic) => {
        this.on(topic.name, async () => {}, topic);
      });
    }
    await this.createTopics();
    await this.createQueues();
    await this.subscribeToTopics();
    await this.createEventSourceMappings();
    if (this.options.useIdempotency !== false) {
      await this.dynamoClient.createTable(
        DynamoTablesStructure[DynamoTable.Idempotency]
      );
    }
  }

  private async createEventSourceMappings() {
    const promises: Promise<EventSourceMappingConfiguration | void>[] = [];
    const uniqueQueueMap: Map<string, boolean> = new Map();
    this.topics.forEach((topic) => {
      const queueName = this.getQueueName(topic);
      if (topic.lambdaHandler && !uniqueQueueMap.has(queueName)) {
        uniqueQueueMap.set(queueName, true);
        const lambdaName = topic.lambdaHandler.functionName;
        promises.push(
          this.lambdaClient.createQueueMappingForLambda({
            functionName: lambdaName,
            queueARN: this.getQueueArn(queueName),
            batchSize: topic.batchSize || DEFAULT_BATCH_SIZE,
            maximumConcurrency: topic.lambdaHandler.maximumConcurrency,
          })
        );
      }
    });
    await Promise.all(promises);
    if (promises.length) {
      this.logger.info(`Event source mappings created`);
    } else {
      this.logger.info(`No event source mappings created`);
    }
  }

  private addDefaultTopics() {
    if (!this.options.defaultQueueOptions) {
      this.logger.info(`No default queues specified.`);
      return;
    }
    this.topics.set(this.options.defaultQueueOptions.fifo.name, {
      ...this.options.defaultQueueOptions.fifo,
      isDefaultQueue: true,
      exchangeType: ExchangeType.Queue,
    });
    this.topics.set(this.options.defaultQueueOptions.standard.name, {
      ...this.options.defaultQueueOptions.standard,
      isDefaultQueue: true,
      exchangeType: ExchangeType.Queue,
    });
  }

  private configureOutbox(outboxConfig: OutboxConfig) {
    this.outbox = new Outbox(outboxConfig);
    const name = outboxConfig.consumerName ?? DEFAULT_OUTBOX_TOPIC_NAME;
    const fifoOptions = {
      ...outboxConfig.consumeOptions?.fifo,
      name,
      isFifo: true,
      exchangeType: ExchangeType.Queue,
      delay:
        outboxConfig.consumeOptions?.fifo?.delay ?? DEFAULT_OUTBOX_TOPIC_DELAY,
    };
    this.topics.set(name, fifoOptions);
    const nonFifoOptions = {
      ...outboxConfig.consumeOptions?.nonFifo,
      name,
      isFifo: false,
      delay:
        outboxConfig.consumeOptions?.nonFifo?.delay ??
        DEFAULT_OUTBOX_TOPIC_DELAY,
      exchangeType: ExchangeType.Queue,
    };
    this.topics.set(name, nonFifoOptions);
    this.on(name, async () => {}, fifoOptions);
    this.on(name, async () => {}, nonFifoOptions);
  }

  private async createTopic(topic: Topic) {
    let topicAttributes: Record<string, string> = {};
    await this.snsProducer.createTopic(
      this.getTopicName(topic),
      topicAttributes
    );
  }

  private async createTopics() {
    const topicCreationPromises: Promise<void>[] = [];
    this.topics.forEach((topic) => {
      if (topic.exchangeType === ExchangeType.Queue) {
        return;
      }
      topicCreationPromises.push(this.createTopic(topic));
    });
    await Promise.all(topicCreationPromises);
    this.logger.info(`Topics created`);
  }

  private async createQueue(topic: Topic) {
    if (topic.deadLetterQueueEnabled) {
      const queueName = this.getQueueName(topic, true);
      await this.sqsProducer.createQueueFromTopic({
        queueName,
        topic,
        isDLQ: true,
        queueArn: this.getQueueArn(this.getQueueName(topic)),
        dlqArn: this.getQueueArn(this.getQueueName(topic, true)),
      });
    }
    const queueName = this.getQueueName(topic);
    await this.sqsProducer.createQueueFromTopic({
      queueName,
      topic,
      isDLQ: false,
      queueArn: this.getQueueArn(this.getQueueName(topic)),
      dlqArn: this.getQueueArn(this.getQueueName(topic, true)),
    });
  }

  private async createQueues() {
    const queueCreationPromises: Promise<void>[] = [];
    const queues = Array.from(this.queues, ([_, value]) => {
      return value;
    });
    queues.forEach((queue) => {
      const topic = queue.topic;
      queueCreationPromises.push(
        this.createQueue({
          ...topic,
          visibilityTimeout: queue.visibilityTimeout,
          batchSize: queue.batchSize,
          delay: queue.delay,
          retentionPeriod: queue.retentionPeriod,
          maxRetryCount: queue.maxRetryCount,
          tags: queue.tags,
        })
      );
    });
    const responses = await Promise.allSettled(queueCreationPromises);
    responses.forEach((response, index) => {
      if (response.status === "rejected") {
        // Checking this for localstack since it throws when queue already exists
        if (response.reason.code !== "QueueAlreadyExists") {
          throw new Error(
            `Queue creation failed: ${queues[index].name} - ${response.reason}`
          );
        }
      }
    });
    this.logger.info(`Queues created`);
  }

  private getTopicArn(topicName: string): string {
    return `arn:aws:sns:${this.options.awsConfig?.region}:${this.options.awsConfig?.accountId}:${topicName}`;
  }

  private getQueueArn(queueName: string): string {
    return `arn:aws:sqs:${this.options.awsConfig?.region}:${this.options.awsConfig?.accountId}:${queueName}`;
  }

  private getQueueUrl(queueName: string): string {
    if (this.options.isLocal) {
      return `${this.options.sqsConfig?.endpoint}${this.options.awsConfig?.accountId}/${queueName}`;
    }
    return `https://sqs.${this.options.awsConfig?.region}.amazonaws.com/${this.options.awsConfig?.accountId}/${queueName}`;
  }

  private async subscribeToTopics() {
    let subscriptionPromises: Promise<SubscribeResponse>[] = [];
    const queues = Array.from(this.queues, ([_, value]) => {
      return value;
    });
    for (const queue of queues) {
      const queueTopics = queue.allTopics;
      for (let i = 0; i < queueTopics.length; i += TOPIC_SUBSCRIBE_CHUNK_SIZE) {
        const chunk = queueTopics.slice(i, i + TOPIC_SUBSCRIBE_CHUNK_SIZE);
        for (const topic of chunk) {
          if (topic.exchangeType === ExchangeType.Queue) {
            continue;
          }
          const queueArn = this.getQueueArn(this.getQueueName(topic));
          const topicArn = this.getTopicArn(this.getTopicName(topic));
          subscriptionPromises.push(
            this.snsProducer.subscribeToTopic(
              topicArn,
              queueArn,
              topic.filterPolicy,
              true
            )
          );
        }
        await Promise.all(subscriptionPromises);
        await delay(1000);
        subscriptionPromises = [];
      }
    }
    this.logger.info(`Topic subscription complete`);
  }

  private getQueueName = (topic: Topic, isDLQ: boolean = false): string => {
    let qName: string = "";
    const queuePrefix = isDLQ ? DLQ_PREFIX : SOURCE_QUEUE_PREFIX;
    const { exchangeType } = topic;
    const separateConsumerGroup = this.getSeparateConsumer(topic);
    if (separateConsumerGroup) {
      qName = separateConsumerGroup;
    } else {
      if (topic.isFifo) {
        qName = this.options.defaultQueueOptions?.fifo.name || "";
      } else {
        qName = this.options.defaultQueueOptions?.standard.name || "";
      }
    }
    if (exchangeType === ExchangeType.Queue && !separateConsumerGroup) {
      qName = topic.name;
    }
    qName = qName.replace(".fifo", "");
    return `${this.options.environment}_${queuePrefix}_${qName}${
      this.isConsumerFifo(topic) ? ".fifo" : ""
    }`;
  };

  private getTopicName = (topic: Topic): string => {
    const topicName = topic.name.replace(".fifo", "");
    return `${this.options.environment}_${topicName}${
      topic.isFifo ? ".fifo" : ""
    }`;
  };

  private logFailedEvent = (data: IFailedEventMessage) => {
    if (!this.options.eventOnFailure) {
      return;
    }
    this.localEmitter.emit(this.options.eventOnFailure, data);
  };

  private async emitToTopic(
    topic: Topic,
    options?: IEmitOptions,
    payload?: any
  ): Promise<PublishResponse> {
    const topicArn = this.getTopicArn(this.getTopicName(topic));
    return await this.snsProducer.send(topicArn, {
      messageGroupId: options?.partitionKey || topic.name,
      eventName: topic.name,
      messageAttributes: options?.MessageAttributes,
      deduplicationId: options?.deduplicationId,
      /**
       * @todo Un-array this when switching to payload version 2
       */
      data: options?.compressed
        ? (
            await brotliCompressAsync(Buffer.from(JSON.stringify([payload])))
          ).toString("base64")
        : [payload],
      compressed: options?.compressed,
    });
  }

  private async emitToQueue(
    topic: Topic,
    options?: IEmitOptions,
    payload?: any
  ): Promise<SendMessageResult> {
    const queueUrl = this.getQueueUrl(this.getQueueName(topic));
    return await this.sqsProducer.send(
      queueUrl,
      {
        messageGroupId: options?.partitionKey || topic.name,
        eventName: topic.name,
        /**
         * @todo Un-array this when switching to payload version 2
         */
        data: options?.compressed
          ? (
              await brotliCompressAsync(Buffer.from(JSON.stringify([payload])))
            ).toString("base64")
          : [payload],
        messageAttributes: options?.MessageAttributes,
        deduplicationId: options?.deduplicationId,
        compressed: options?.compressed,
      },
      {
        delay: options?.delay || DEFAULT_MESSAGE_DELAY,
      }
    );
  }

  getEmitPayload(
    eventName: string,
    options?: IEmitOptions,
    payload?: any
  ): EmitPayload {
    const topic: Topic = {
      name: eventName,
      isFifo: !!options?.isFifo,
      exchangeType: options?.exchangeType || ExchangeType.Fanout,
      separateConsumerGroup: options?.consumerGroup,
    };
    const message: IMessage<any> = {
      messageGroupId: options?.partitionKey || topic.name,
      eventName: topic.name,
      /**
       * @todo Un-array this when switching to payload version 2
       */
      data: [payload],
      messageAttributes: options?.MessageAttributes,
      deduplicationId: options?.deduplicationId,
    };
    if (topic.exchangeType === ExchangeType.Queue) {
      const queueUrl = this.getQueueUrl(this.getQueueName(topic));
      return this.sqsProducer.getSendMessageRequestInput(queueUrl, message, {
        delay: options?.delay || DEFAULT_MESSAGE_DELAY,
      });
    } else {
      const topicArn = this.getTopicArn(this.getTopicName(topic));
      return this.snsProducer.getPublishInput(topicArn, message);
    }
  }

  async emit(
    eventName: string,
    options?: IEmitOptions,
    payload?: any
  ): Promise<void> {
    await this.internalEmit(eventName, options, payload);
  }

  private async internalEmit(
    eventName: string,
    options?: IEmitOptions,
    payload?: any
  ): Promise<SendMessageResult | PublishResponse> {
    let modifiedArgs: any;
    try {
      if (options?.outboxData) {
        return await this.saveEventToOutbox(eventName, options, payload);
      }

      let emitOptions = options;

      // Call beforeEmit hook — can modify both payload and options (including MessageAttributes)
      if (!options?.skipBeforeEmitHook) {
        const hookResult = await this.options.hooks?.beforeEmit?.(eventName, payload, options);
        if (hookResult) {
          if (this.isBeforeEmitResult(hookResult)) {
            modifiedArgs = hookResult.data;
            emitOptions = hookResult.options ?? options;
          } else {
            modifiedArgs = hookResult;
          }
        } else {
          modifiedArgs = payload;
        }
      } else {
        modifiedArgs = payload;
      }

      const topic: Topic = {
        name: eventName,
        isFifo: !!emitOptions?.isFifo,
        exchangeType: emitOptions?.exchangeType || ExchangeType.Fanout,
        separateConsumerGroup: emitOptions?.consumerGroup,
      };

      let response: SendMessageResult | PublishResponse;
      if (topic.exchangeType === ExchangeType.Queue) {
        response = await this.emitToQueue(topic, emitOptions, modifiedArgs);
      } else {
        response = await this.emitToTopic(topic, emitOptions, modifiedArgs);
      }
      await this.options.hooks?.afterEmit?.(eventName, modifiedArgs);
      return response;
    } catch (error) {
      this.logger.error(
        `Message producing failed: 
        Event Name: ${eventName} 
        Payload: ${payload ? JSON.stringify(payload) : undefined}
        Error ${JSON.stringify(error)}`
      );
      this.logFailedEvent({
        failureType: FailedEventCategory.MessageProducingFailed,
        topic: eventName,
        event: modifiedArgs ?? payload,
        error: error,
      });
      throw error;
    }
  }

  private async emitBatchToTopic(
    topic: Topic,
    messages: IBatchMessage[]
  ): Promise<IFailedEmitBatchMessage[]> {
    const topicArn = this.getTopicArn(this.getTopicName(topic));
    const result = await this.snsProducer.sendBatch(
      topicArn,
      this.getBatchMessagesForTopic(topic.name, messages)
    );
    return (
      result.Failed?.map((failed) => ({
        id: failed.Id,
        code: failed.Code,
        message: failed.Message,
        wasSenderFault: failed.SenderFault,
      })) || []
    );
  }

  private async emitBatchToQueue(
    topic: Topic,
    messages: IBatchMessage[]
  ): Promise<IFailedEmitBatchMessage[]> {
    const queueUrl = this.getQueueUrl(this.getQueueName(topic));
    const result = await this.sqsProducer.sendBatch(
      queueUrl,
      this.getBatchMessagesForQueue(topic.name, messages)
    );
    return (
      result.Failed?.map((failed) => ({
        id: failed.Id,
        code: failed.Code,
        message: failed.Message,
        wasSenderFault: failed.SenderFault,
      })) || []
    );
  }

  getBatchEmitPayload(
    eventName: string,
    messages: IBatchMessage[],
    options?: IBatchEmitOptions
  ): EmitBatchPayload {
    const topic: Topic = {
      name: eventName,
      isFifo: !!options?.isFifo,
      exchangeType: options?.exchangeType || ExchangeType.Fanout,
      separateConsumerGroup: options?.consumerGroup,
    };
    if (topic.exchangeType === ExchangeType.Queue) {
      const queueUrl = this.getQueueUrl(this.getQueueName(topic));
      return this.sqsProducer.getBatchMessageRequest(
        queueUrl,
        this.getBatchMessagesForQueue(topic.name, messages)
      );
    } else {
      const topicArn = this.getTopicArn(this.getTopicName(topic));
      return this.snsProducer.getBatchPublishInput(
        topicArn,
        this.getBatchMessagesForTopic(topic.name, messages)
      );
    }
  }

  private getBatchMessagesForQueue = (
    topicName: string,
    messages: IBatchMessage[]
  ) =>
    messages.map((message) => {
      return {
        /**
         * @todo Un-array this when switching to payload version 2
         */
        data: [message.data],
        deduplicationId: message.deduplicationId,
        eventName: topicName,
        messageAttributes: message.MessageAttributes,
        messageGroupId: message.partitionKey || topicName,
        id: message.id,
        delay: message.delay || DEFAULT_MESSAGE_DELAY,
      };
    });

  private getBatchMessagesForTopic = (
    topicName: string,
    messages: IBatchMessage[]
  ) =>
    messages.map((message) => {
      return {
        /**
         * @todo Un-array this when switching to payload version 2
         */
        data: [message.data],
        deduplicationId: message.deduplicationId,
        eventName: topicName,
        messageAttributes: message.MessageAttributes,
        messageGroupId: message.partitionKey || topicName,
        id: message.id,
      };
    });

  async emitBatch(
    eventName: string,
    messages: IBatchMessage[],
    options?: IBatchEmitOptions
  ): Promise<IFailedEmitBatchMessage[]> {
    try {
      if (options?.outboxData) {
        await this.saveEventToOutbox(eventName, options, messages, true);
        return [];
      }

      // Call beforeBatchEmit hook to allow dynamic attribute injection per message
      const mergedMessages = !options?.skipBeforeEmitHook
        ? (await this.options.hooks?.beforeBatchEmit?.(eventName, messages) ?? messages)
        : messages;

      const topic: Topic = {
        name: eventName,
        isFifo: !!options?.isFifo,
        exchangeType: options?.exchangeType || ExchangeType.Fanout,
        separateConsumerGroup: options?.consumerGroup,
      };
      if (topic.exchangeType === ExchangeType.Queue) {
        return await this.emitBatchToQueue(topic, mergedMessages);
      }
      return await this.emitBatchToTopic(topic, mergedMessages);
    } catch (error) {
      this.logger.error(
        `Batch Message producing failed: ${eventName} ${JSON.stringify(error)}`
      );
      throw error;
    }
  }

  async startConsumers() {
    if (this.consumersRunning) {
      return;
    }
    this.queues.forEach((queue) => {
      if (!queue || queue.isDLQ || queue.listenerIsLambda) {
        return;
      }
      this.startConsumer(queue);
    });
    this.consumersRunning = true;
    this.logger.info(`Consumers started`);
    process.once("SIGTERM", async () => {
      this.logger.info(`SIGTERM received, draining all consumers`);
      await this.drainConsumers();
      // A SIGTERM listener disables Node's default exit, so re-raise once drained.
      // Skipped when the host app has its own listener and owns termination.
      if (process.listenerCount("SIGTERM") === 0) {
        process.kill(process.pid, "SIGTERM");
      }
    });
  }

  async drainConsumers(): Promise<void> {
    this.queues.forEach((queue) => {
      if (!queue || queue.isDLQ || queue.listenerIsLambda) {
        return;
      }
      this.stopConsumer(queue);
    });

    this.consumersRunning = false;
    return new Promise((resolve) => {
      const interval = setInterval(() => {
        if (this.totalInflightMessages <= 0) {
          this.logger.info(
            `All consumers drained and messages consumed successfully. See you in a better container hopefully. Adios`
          );
          clearInterval(interval);
          resolve();
        } else {
          this.logger.info(
            `Waiting for consumers to drain: ${this.totalActiveConsumers} active, ${this.totalInflightMessages} inflight messages`
          );
        }
      }, 5000);
    });
  }

  private stopConsumer(queue: Queue) {
    if (!queue.consumers || !queue.consumers.length) {
      this.logger.warn(`No consumers to stop for queue ${queue.name}`);
      return;
    }
    for (let i = 0; i < queue.consumers.length; i++) {
      queue.consumers[i].stop();
    }
    queue.consumers = [];
  }

  private addConsumerWorkerToQueue(queue: Queue) {
    if (!queue.url) {
      return;
    }
    const consumer = Consumer.create({
      /**
       * Handling delete message explcitly because sqs-consumer
       * does not delete the successful ones if one of the message
       * in the batch throws
       */
      shouldDeleteMessages: false,
      sqs: this.sqsProducer.client,
      region: this.options.awsConfig?.region,
      queueUrl: queue.url,
      messageAttributeNames: ["All"],
      attributeNames: ["ApproximateReceiveCount"],
      handleMessageBatch: async (messages) => {
        this.totalInflightMessages += messages.length;
        await this.processMessages(messages as Message[], {
          shouldDeleteMessage: true,
          queueReference: queue.url!,
        });
        this.totalInflightMessages -= messages.length;
      },
      batchSize: queue.batchSize || DEFAULT_BATCH_SIZE,
      visibilityTimeout: queue.visibilityTimeout || DEFAULT_VISIBILITY_TIMEOUT,
    });

    consumer.on("error", (error, message) => {
      this.logger.error(
        `Queue error ${queue.topic.name} ${queue.url} ${JSON.stringify(error)}`
      );
      this.logFailedEvent({
        failureType: FailedEventCategory.QueueError,
        topic: queue.topic.name,
        topicReference: queue.url,
        event: message,
        error,
      });
    });

    consumer.on("processing_error", (error, message) => {
      this.logger.error(`Queue Processing error ${JSON.stringify(error)}`);
      this.logFailedEvent({
        failureType: FailedEventCategory.QueueProcessingError,
        topic: "",
        event: message,
        error,
      });
    });

    consumer.on("stopped", () => {
      this.totalActiveConsumers--;
      this.logger.warn({
        topic: "",
        event: "Queue stopped",
        queueName: queue.name,
      });
    });

    consumer.on("timeout_error", () => {
      this.logger.error("Queue timed out");
      this.logFailedEvent({
        failureType: FailedEventCategory.QueueTimedOut,
        topic: "",
        event: "Queue timed out",
      });
    });

    consumer.on("empty", () => {
      if (!consumer?.isRunning) {
        this.logger.info(`Queue not running`);
      }
    });

    consumer.start();
    this.totalActiveConsumers++;

    if (!queue.consumers?.length) {
      queue.consumers = [];
    }
    queue.consumers.push(consumer);
  }

  private startConsumer(queue: Queue) {
    for (let i = 0; i < (queue.workers ?? 1); i++) {
      this.addConsumerWorkerToQueue(queue);
    }
  }

  private handleMessageReceipt = async (
    message: Message,
    queueUrl: string,
    deleteOptions?: MessageDeleteOptions
  ) => {
    const executionContext: ProcessMessageContext = {
      executionTraceId: v4(),
      messageId: message.MessageId,
      receiptHandler: message.ReceiptHandle,
    };
    this.logger.debug(
      `Message started ${queueUrl}_${
        executionContext.executionTraceId
      }_${new Date()}_${message?.Body?.toString()}`
    );
    await this.onMessageReceived(message, queueUrl, executionContext);
    if (deleteOptions) {
      await this.sqsProducer.deleteMessage(
        deleteOptions.queueUrl,
        deleteOptions.receiptHandle
      );
    }
    this.logger.debug(
      `Message ended ${queueUrl}_${
        executionContext.executionTraceId
      }_${new Date()}`
    );
  };

  removeListener(
    eventName: string,
    listener: EventListener<any>,
    consumeOptions?: ConsumeOptions
  ) {
    const topic = this.getTopicFromEventNameAndConsumeOptions(
      eventName,
      consumeOptions
    );
    const queueName = this.getQueueName(topic);
    this.topicListeners.delete(
      this.getUniqueKeyForTopicListener(eventName, queueName)
    );
  }

  removeAllListener() {
    this.topicListeners.clear();
  }

  private isBeforeEmitResult(result: any): result is { data: any; options?: IEmitOptions } {
    return result !== null && typeof result === 'object' && 'data' in result;
  }

  private getTopicFromEventNameAndConsumeOptions(
    eventName: string,
    options?: ConsumeOptions
  ): Topic {
    return {
      ...options,
      name: eventName,
      exchangeType: options?.exchangeType || ExchangeType.Fanout,
    };
  }

  on(
    eventName: string,
    listener: EventListener<any>,
    options?: ConsumeOptions
  ) {
    const topic = this.getTopicFromEventNameAndConsumeOptions(
      eventName,
      options
    );
    const queueName = this.getQueueName(topic);
    this.addTopicListener(eventName, queueName, listener);
    this.topics.set(eventName, topic);
    if (!this.queues.has(queueName)) {
      if (
        !this.getSeparateConsumer(topic) &&
        topic.exchangeType === ExchangeType.Fanout &&
        !this.options.defaultQueueOptions
      ) {
        this.logger.warn(
          `No consumer specified for fanout topic ${topic.name}`
        );
        return;
      }
      const queue: Queue = {
        name:
          topic.exchangeType === ExchangeType.Queue
            ? topic.name
            : this.getSeparateConsumer(topic) ||
              (topic.isFifo
                ? this.options.defaultQueueOptions?.fifo.name
                : this.options.defaultQueueOptions?.standard.name) ||
              "",
        isFifo: this.isConsumerFifo(topic),
        batchSize:
          topic.consumerGroup?.batchSize ||
          topic.batchSize ||
          DEFAULT_BATCH_SIZE,
        visibilityTimeout:
          topic.consumerGroup?.visibilityTimeout ||
          topic.visibilityTimeout ||
          DEFAULT_VISIBILITY_TIMEOUT,
        delay: topic.consumerGroup?.delay || topic.delay,
        maxRetryCount:
          topic.consumerGroup?.maxRetryCount || topic.maxRetryCount,
        retentionPeriod:
          topic.consumerGroup?.retentionPeriod || topic.retentionPeriod,
        tags: topic.consumerGroup?.tags || topic.tags,
        url: this.getQueueUrl(queueName),
        arn: this.getQueueArn(this.getQueueName(topic)),
        isDLQ: false,
        listenerIsLambda: !!topic.lambdaHandler,
        topic,
        allTopics: [topic],
        workers: topic.consumerGroup?.workers || topic.workers,
        consumerIdempotencyOptions:
          topic.consumerGroup?.consumerIdempotencyOptions ||
          topic.consumerIdempotencyOptions ||
          this.options.consumerIdempotencyOptions,
      };
      this.queues.set(queueName, queue);
    } else {
      this.queues.get(queueName)?.allTopics.push(topic);
    }
  }

  private getSeparateConsumer(topic: Topic): string | undefined {
    const { separateConsumerGroup, consumerGroup } = topic;
    if (separateConsumerGroup && consumerGroup)
      throw new Error(
        `separateConsumerGroup and consumerGroup cannot be used together`
      );
    return separateConsumerGroup || consumerGroup?.name;
  }

  private isConsumerFifo(topic: Topic): boolean {
    if (topic.consumerGroup !== undefined) return !!topic.consumerGroup.isFifo;
    return !!topic.isFifo;
  }

  private async onMessageReceived(
    receivedMessage: Message,
    queueUrl: string,
    executionContext: ProcessMessageContext
  ) {
    let message: ISQSMessage;
    try {
      message = await this.parseDataFromMessage(receivedMessage);
    } catch (error) {
      this.logger.error(
        `Failed to parse message. Trace Id: ${executionContext.executionTraceId}`
      );
      this.logFailedEvent({
        failureType: FailedEventCategory.IncomingMessageFailedToParse,
        topicReference: queueUrl,
        event: receivedMessage.Body,
        error: `Failed to parse message`,
        executionContext,
      });
      throw new Error(`Failed to parse message`);
    }

    const payloadStructureVersion =
      message.messageAttributes?.PayloadVersion?.StringValue ||
      (message.messageAttributes?.PayloadVersion as any)?.stringValue;

    if (payloadStructureVersion !== PAYLOAD_STRUCTURE_VERSION_V2) {
      message.data = message.data[0];
    }

    if (
      this.options.outboxConfig &&
      message.eventName === this.getOutboxTopicName()
    ) {
      await this.handleOutboxEvent(message.data);
      return;
    }

    const listeners = this.getTopicListeners(
      message.eventName,
      this.getQueueNameFromUrl(queueUrl)
    );

    if (!listeners) {
      this.logger.error(
        `No listener found. Trace Id: ${
          executionContext.executionTraceId
        }. Message: ${JSON.stringify(message)}`
      );
      this.logFailedEvent({
        failureType: FailedEventCategory.NoListenerFound,
        topic: message.eventName,
        event: message,
        error: `No listener found`,
        executionContext,
      });
      throw new Error(`No listener found for event: ${message.eventName}`);
    }

    const metadata: MessageMetaData = {
      executionContext,
      messageId: message.id,
      messageAttributes: message.messageAttributes,
      approximateReceiveCount: this.getApproximateReceiveCount(receivedMessage),
    };

    const queue = this.queues.get(this.getQueueNameFromUrl(queueUrl));

    let consumerDeduplicationKey;
    let isAlreadyProcessed = false;

    if (queue) {
      consumerDeduplicationKey = this.getDeduplicationKey(
        queue,
        message,
        metadata
      );
    }

    if (consumerDeduplicationKey) {
      isAlreadyProcessed = await this.isMessageAlreadyProcessed(
        consumerDeduplicationKey,
        queueUrl,
        executionContext.executionTraceId
      );
    }

    if (isAlreadyProcessed) {
      return;
    }

    try {
      const data = await this.options.hooks?.beforeConsume?.(
        message.eventName,
        message.data
      );
      for (const listener of listeners) {
        await listener(data || message.data, metadata);
      }
      await this.options.hooks?.afterConsume?.(message.eventName, message.data);
      if (consumerDeduplicationKey) {
        await this.dynamoClient.putItem(
          {
            TableName: DynamoTable.Idempotency,
            Item: {
              partitionKey: { S: consumerDeduplicationKey },
            },
          },
          queue?.consumerIdempotencyOptions?.expiry
        );
      }
    } catch (error: any) {
      await this.applyRetryVisibilityTimeout(
        message.eventName,
        queue,
        queueUrl,
        metadata
      );
      this.logFailedEvent({
        failureType: FailedEventCategory.MessageProcessingFailed,
        topic: message.eventName,
        event: message,
        error: error,
        executionContext,
      });
      // Doing this because i don't want to mess with stack trace of rethrowing error
      error["executionTraceId"] = executionContext.executionTraceId;
      throw error;
    }
  }

  private async applyRetryVisibilityTimeout(
    eventName: string,
    queue: Queue | undefined,
    queueUrl: string,
    metadata: MessageMetaData
  ): Promise<void> {
    const topic = queue?.allTopics.find(({ name }) => name === eventName);
    const visibilityTimeouts =
      topic?.consumerGroup?.retryVisibilityTimeouts ??
      topic?.retryVisibilityTimeouts;
    const receiptHandle = metadata.executionContext.receiptHandler;
    const receiveCount = metadata.approximateReceiveCount ?? 1;
    const visibilityTimeout = visibilityTimeouts?.[receiveCount - 1];
    if (visibilityTimeout === undefined || !receiptHandle) {
      return;
    }

    try {
      if (
        !Number.isInteger(visibilityTimeout) ||
        visibilityTimeout < 0 ||
        visibilityTimeout > 43200
      ) {
        this.logger.error(
          `Invalid retry visibility timeout for ${eventName}: ${visibilityTimeout}`
        );
        return;
      }
      await this.sqsProducer.changeMessageVisibility(
        queueUrl,
        receiptHandle,
        visibilityTimeout
      );
    } catch (retryError) {
      this.logger.error(
        `Failed to update retry visibility timeout for ${eventName}: ${retryError}`
      );
    }
  }

  private getDeduplicationKey(
    queue: Queue,
    message: ISQSMessage,
    metadata: MessageMetaData
  ): string | undefined {
    let consumerDeduplicationKey: string | undefined;
    if (!queue || !queue.consumerIdempotencyOptions) {
      return;
    }
    const idempotency = queue.consumerIdempotencyOptions;
    if (
      idempotency.strategy === ConsumerIdempotencyStrategy.DeduplicationId &&
      message.deduplicationId
    ) {
      consumerDeduplicationKey = `${message.eventName}-${queue.url}-${message.deduplicationId}`;
    } else if (
      idempotency.strategy === ConsumerIdempotencyStrategy.PayloadHash
    ) {
      consumerDeduplicationKey = `${message.eventName}-${
        queue.url
      }-${createHash("sha256")
        .update(JSON.stringify(message.data))
        .digest("hex")}`;
    } else if (idempotency.strategy === ConsumerIdempotencyStrategy.Custom) {
      consumerDeduplicationKey = `${message.eventName}-${
        queue.url
      }-${idempotency.key?.(message.data, metadata)}`;
    }

    return consumerDeduplicationKey;
  }

  private async isMessageAlreadyProcessed(
    deduplicationKey: string,
    queueUrl: string,
    executionTraceId: string
  ): Promise<boolean> {
    const item = await this.dynamoClient.getItem({
      TableName: DynamoTable.Idempotency,
      Key: {
        partitionKey: { S: deduplicationKey },
      },
    });
    if (item && (!item.expiresAt?.N || +item.expiresAt.N * 1000 > Date.now())) {
      this.logger.info(
        `Message already processed. ${queueUrl}_${executionTraceId}_Consumer Deduplication ID: ${deduplicationKey}}`
      );
      return true;
    }
    return false;
  }

  private async handleOutboxEvent(data: OutboxEventPayload): Promise<void> {
    if (!this.outbox) {
      throw new Error("Outbox config is not configured");
    }
    const outboxEvents = (await this.outbox.getOutboxEvents(data.ids)) || [];
    if (data.isBatch) {
      const outboxBatchPromises: Array<Promise<IFailedEmitBatchMessage[]>> =
        outboxEvents.map((event) =>
          this.emitBatch(event.topicName, event.payload, event.options)
        );
      const batchMessages = await Promise.allSettled(outboxBatchPromises);
      for (let i = 0; i < batchMessages.length; i++) {
        const message = batchMessages[i];
        const value =
          (message as PromiseFulfilledResult<IFailedEmitBatchMessage[]>)
            .value || [];
        const reason = (message as PromiseRejectedResult).reason;
        outboxEvents[i] = this.outbox.handleBatchEvent(
          outboxEvents[i],
          value,
          reason
        );
      }
    } else {
      const outboxPromises: Array<
        Promise<SendMessageResult | PublishResponse>
      > = outboxEvents.map((event) =>
        this.internalEmit(event.topicName, event.options, event.payload)
      );
      const messages = await Promise.allSettled(outboxPromises);
      for (let i = 0; i < messages.length; i++) {
        const message = messages[i];
        const reason = (message as PromiseRejectedResult).reason;
        outboxEvents[i] = this.outbox.handleEvent(outboxEvents[i], reason);
      }
    }
    await this.outbox.updateEvents(outboxEvents);
  }

  public async parseDataFromMessage<T>(receivedMessage: Message): Promise<IMessage<T>> {
    let snsMessage: ISNSReceiveMessage;
    let message: ISQSMessage;
    const body = receivedMessage.Body || (receivedMessage as any).body;
    snsMessage = JSON.parse(body.toString());
    message = snsMessage as any;
    message.messageAttributes = receivedMessage.MessageAttributes;
    if (snsMessage.TopicArn) {
      message = JSON.parse(snsMessage.Message);
      message.messageAttributes = this.mapMessageAttributesFromSNS(
        snsMessage.MessageAttributes
      );
    }

    if (message.compressed) {
      message.data = JSON.parse(
        (await brotliDecompressAsync(Buffer.from(message.data, "base64"))).toString()
      );
    }
    return message as IMessage<T>;
  }

  private mapMessageAttributesFromSNS(
    attributes: Record<string, any>
  ): Record<string, any> {
    const messageAttributes: Record<string, any> = {};
    Object.keys(attributes).forEach((key) => {
      const { Type, Value } = attributes[key] || {};
      const valueKey: string =
        Type === "Binary"
          ? "BinaryValue"
          : Type === "String"
          ? "StringValue"
          : "Value";
      const typeKey: string = valueKey === "Value" ? "Type" : "DataType";
      messageAttributes[key] = {
        [typeKey]: Type,
        [valueKey]: Value,
      };
    });
    return messageAttributes;
  }

  private async deleteMessages(
    queueUrl: string,
    messages: Message[],
    results: PromiseSettledResult<any>[]
  ): Promise<void> {
    const receiptsToDelete: string[] = [];
    results.forEach((result, index) => {
      if (result.status === "fulfilled") {
        receiptsToDelete.push(messages[index].ReceiptHandle!);
      }
    });
    if (receiptsToDelete.length) {
      await this.sqsProducer.deleteMessages(queueUrl, receiptsToDelete);
    }
  }

  private async processFifoQueueMessages(
    queueUrl: string,
    messages: Message[],
    options?: ProcessMessageOptions
  ): Promise<IFailedConsumerMessages> {
    let i = 0;
    try {
      for (i = 0; i < messages.length; i++) {
        await this.processMessage(messages[i], options);
      }
      return {
        batchItemFailures: [],
      };
    } catch (error: any) {
      this.logger.error(
        `Fifo queue message failed :: ${queueUrl} Execution Trace ID ${
          error["executionTraceId"] ?? ""
        } :: ${JSON.stringify(messages[i])}`
      );
      return {
        batchItemFailures: messages.slice(i, undefined).map((message) => {
          return {
            itemIdentifier: this.getMessageIdFromMessage(message),
          };
        }),
      };
    }
  }

  private async processStandardQueueMessages(
    queueUrl: string,
    messages: Message[],
    options?: ProcessMessageOptions
  ): Promise<IFailedConsumerMessages> {
    const results = await Promise.allSettled(
      messages.map((message) =>
        this.processMessage(message, {
          queueReference: options?.queueReference,
        })
      )
    );
    if (options?.shouldDeleteMessage) {
      await this.deleteMessages(queueUrl, messages, results);
    }
    const failedMessages: Message[] = [];
    results.forEach((result, index) => {
      if (result.status === "rejected") {
        failedMessages.push(messages[index]);
      }
    });
    return {
      batchItemFailures: failedMessages.map((message) => {
        return {
          itemIdentifier: this.getMessageIdFromMessage(message),
        };
      }),
    };
  }

  async processMessages(
    messages: Message[],
    options?: ProcessMessageOptions
  ): Promise<IFailedConsumerMessages> {
    const queueUrl =
      options?.queueReference || this.getQueueUrlFromMessage(messages[0]);
    const isFifoQueue = this.sqsProducer.isFifoQueue(queueUrl);
    if (isFifoQueue) {
      return await this.processFifoQueueMessages(queueUrl, messages, options);
    }
    return await this.processStandardQueueMessages(queueUrl, messages, options);
  }

  async processMessage(
    message: Message,
    options?: ProcessMessageOptions
  ): Promise<void> {
    /**
     * The lambda interface provides keys with camel case
     * but the SQS.Message type has Pascal case
     */
    if (!message.Body) {
      message.Body = (message as any).body;
    }
    if (!message.ReceiptHandle) {
      message.ReceiptHandle = (message as any).receiptHandle;
    }
    if (!message.MessageAttributes) {
      message.MessageAttributes = (message as any).messageAttributes;
    }
    const queueUrl =
      options?.queueReference || this.getQueueUrlFromMessage(message);
    let deleteOptions: MessageDeleteOptions | undefined;
    if (options?.shouldDeleteMessage) {
      deleteOptions = {
        queueUrl,
        receiptHandle: message.ReceiptHandle!,
      };
    }
    return await this.handleMessageReceipt(message, queueUrl, deleteOptions);
  }

  getTopicReference(topic: Topic): string {
    return this.getTopicArn(this.getTopicName(topic)) || "";
  }

  getInternalTopicName(topic: Topic): string {
    return this.getTopicName(topic) || "";
  }

  getQueues(): Queue[] {
    const queues: Queue[] = [];
    this.queues.forEach((queue) => {
      queues.push(queue);
    });
    return queues;
  }

  getQueueReference(topic: Topic): string {
    return this.getQueueArn(this.getQueueName(topic));
  }

  getInternalQueueName(topic: Topic): string {
    return this.getQueueName(topic);
  }

  private getQueueUrlFromMessage(message: Message): string {
    const receivedMessage = message as any;
    const queueUrl = this.getQueueUrlFromARN(receivedMessage.eventSourceARN);
    if (!queueUrl) {
      throw new Error(`QueueUrl or eventSourceARN not found in the message`);
    }
    return queueUrl;
  }

  private getQueueUrlFromARN(arn?: string): string | undefined {
    if (!arn) return;
    const parts = arn.split(":");

    const service = parts[2];
    const region = parts[3];
    const accountId = parts[4];
    const queueName = parts[5];

    if (this.options.isLocal) {
      return `${this.options.sqsConfig?.endpoint}${this.options.awsConfig?.accountId}/${queueName}`;
    }
    return `https://${service}.${region}.amazonaws.com/${accountId}/${queueName}`;
  }

  private getMessageIdFromMessage(message: Message): string {
    const messageId = message.MessageId || (message as any).messageId;
    return messageId;
  }

  private getQueueNameFromUrl(queueUrl: string) {
    const urlParts = queueUrl.split("/");
    return urlParts[urlParts.length - 1];
  }

  private async saveEventToOutbox(
    eventName: string,
    options: IEmitOptions | IBatchEmitOptions,
    payload?: any,
    isBatch = false
  ): Promise<SendMessageResult | PublishResponse> {
    if (!this.outbox) {
      throw new Error("Outbox is not configured");
    }
    const outboxEvent = await this.outbox.createEvent(
      eventName,
      options,
      payload,
      isBatch
    );
    const outboxTopicName = this.getOutboxTopicName();
    const emitOptionsForOutbox = this.getOutboxEmitOptions(options);
    const outboxEventPayload: OutboxEventPayload = {
      ids: [outboxEvent.id],
      isFifo: options.isFifo,
      isBatch,
    };
    return await this.internalEmit(
      outboxTopicName,
      emitOptionsForOutbox,
      outboxEventPayload
    );
  }

  private getOutboxTopicName(): string {
    if (this.options.outboxConfig!.consumerName) {
      return `${this.options.outboxConfig!.consumerName}`;
    }
    return `${this.options.environment}_${this.options.serviceName}_${DEFAULT_OUTBOX_TOPIC_NAME}`;
  }

  private getOutboxEmitOptions(options: IEmitOptions): IEmitOptions {
    const { outboxData, ...emitOptions } = options;
    const delay = options.isFifo
      ? undefined
      : options.delay ??
        this.options.outboxConfig?.consumeOptions?.nonFifo?.delay;
    return {
      ...emitOptions,
      exchangeType: ExchangeType.Queue,
      delay,
    };
  }

  private getApproximateReceiveCount(receivedMessage: Message) {
    return (
      receivedMessage.Attributes?.ApproximateReceiveCount ||
      (receivedMessage as any).attributes.ApproximateReceiveCount
    );
  }
}
