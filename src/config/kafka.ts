import config from "config";
import { Consumer, EachMessagePayload, Kafka } from "kafkajs";
import { handleOrderEvent } from "../handlers/orderEventHandler";
import { io } from "../socket";
import { MessageBroker } from "../types/broker";
import logger from "./logger";

export class KafkaBroker implements MessageBroker {
  private consumer: Consumer;

  constructor(clientId: string, brokers: string[]) {
    const kafka = new Kafka({
      clientId,
      brokers,
      retry: {
        initialRetryTime: 500,
        retries: 10,
      },
    });
    this.consumer = kafka.consumer({ groupId: clientId });
  }

  /** Connect the Kafka consumer to configured brokers. */
  async connectConsumer() {
    await this.consumer.connect();
  }

  /** Disconnect the Kafka consumer gracefully. */
  async disconnectConsumer() {
    if (this.consumer) {
      await this.consumer.disconnect();
    }
  }

  /** Subscribe to Kafka topics and dispatch order domain events to Socket.IO rooms. */
  async consumeMessage(topics: string[], fromBeginning = false) {
    await this.consumer.subscribe({ topics, fromBeginning });

    await this.consumer.run({
      eachMessage: async ({
        topic,
        partition,
        message,
      }: EachMessagePayload) => {
        const value = message.value?.toString();
        if (!value) return;

        logger.info("Received Kafka message", {
          topic,
          partition,
          offset: message.offset,
        });

        const orderTopic = config.has("kafka.orderTopic")
          ? config.get<string>("kafka.orderTopic")
          : "order";

        try {
          if (topic === orderTopic) {
            handleOrderEvent(value, io);
          }
        } catch (err) {
          logger.error("Failed to process Kafka order message", {
            topic,
            partition,
            error: err instanceof Error ? err.message : String(err),
          });
        }
      },
    });
  }
}
