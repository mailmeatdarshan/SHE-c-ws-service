import config from "config";
import logger from "./src/config/logger";
import { createMessageBroker } from "./src/factories/broker-factory";
import { MessageBroker } from "./src/types/broker";

const startServer = async () => {
  let broker: MessageBroker | null = null;
  try {
    broker = createMessageBroker();
    await broker.connectConsumer();
    const orderTopic = config.has("kafka.orderTopic")
      ? config.get<string>("kafka.orderTopic")
      : "order";
    await broker.consumeMessage([orderTopic], false);
    logger.info("ws-service Kafka consumer connected", {
      topics: [orderTopic],
    });

    const shutdown = async () => {
      await broker?.disconnectConsumer();
      process.exit(0);
    };

    process.once("SIGINT", () => void shutdown());
    process.once("SIGTERM", () => void shutdown());
  } catch (err) {
    if (broker) {
      await broker.disconnectConsumer().catch(() => {});
    }
    logger.error("Error starting ws-service", {
      error: err instanceof Error ? err.message : String(err),
    });
    process.exit(1);
  }
};

void startServer();
