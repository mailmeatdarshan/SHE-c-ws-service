import fs from "node:fs";
import path from "node:path";
import config from "config";
import {
  Consumer,
  EachMessagePayload,
  Kafka,
  KafkaConfig,
  SASLOptions,
} from "kafkajs";
import { handleOrderEvent } from "../handlers/orderEventHandler";
import { io } from "../socket";
import { MessageBroker } from "../types/broker";
import logger from "./logger";

function resolveKafkaSsl(): KafkaConfig["ssl"] {
  const inlineCa = config.has("kafka.ssl.ca")
    ? config.get<string | null>("kafka.ssl.ca")?.trim()
    : null;
  if (inlineCa) {
    return {
      rejectUnauthorized: true,
      ca: [inlineCa.replace(/\\n/g, "\n")],
    };
  }

  const explicitCaPath = config.has("kafka.ssl.caPath")
    ? config.get<string | null>("kafka.ssl.caPath")?.trim()
    : null;
  if (explicitCaPath) {
    const resolved = path.resolve(explicitCaPath);
    if (!fs.existsSync(resolved)) {
      throw new Error(`Kafka CA certificate not found at ${resolved}`);
    }
    return {
      rejectUnauthorized: true,
      ca: [fs.readFileSync(resolved, "utf-8")],
    };
  }

  const defaultCaPath = path.resolve(process.cwd(), "certs/ca.pem");
  if (fs.existsSync(defaultCaPath)) {
    return {
      rejectUnauthorized: true,
      ca: [fs.readFileSync(defaultCaPath, "utf-8")],
    };
  }

  return true;
}

/** Build typed KafkaJS SASL options from config (defaults to Aiven SCRAM-SHA-256). */
function resolveKafkaSasl(): SASLOptions {
  const username = config.has("kafka.sasl.username")
    ? config.get<string | null>("kafka.sasl.username")?.trim()
    : null;
  const password = config.has("kafka.sasl.password")
    ? config.get<string | null>("kafka.sasl.password")?.trim()
    : null;

  if (!username || !password) {
    throw new Error(
      "Kafka SASL credentials (kafka.sasl.username and kafka.sasl.password) must be configured in production",
    );
  }

  const rawMechanism = config.has("kafka.sasl.mechanism")
    ? config.get<string | null>("kafka.sasl.mechanism")?.trim().toLowerCase()
    : null;
  const mechanism = rawMechanism || "scram-sha-256";

  switch (mechanism) {
    case "plain":
      return { mechanism: "plain", username, password };
    case "scram-sha-256":
      return { mechanism: "scram-sha-256", username, password };
    case "scram-sha-512":
      return { mechanism: "scram-sha-512", username, password };
    default:
      throw new Error(`Unsupported Kafka SASL mechanism: ${mechanism}`);
  }
}

export class KafkaBroker implements MessageBroker {
  private consumer: Consumer;

  constructor(clientId: string, brokers: string[]) {
    let kafkaConfig: KafkaConfig = {
      clientId,
      brokers,
      retry: {
        initialRetryTime: 500,
        retries: 10,
      },
    };

    if (process.env.NODE_ENV === "production") {
      kafkaConfig = {
        ...kafkaConfig,
        ssl: resolveKafkaSsl(),
        connectionTimeout: 45000,
        sasl: resolveKafkaSasl(),
      };
    }

    const kafka = new Kafka(kafkaConfig);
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
