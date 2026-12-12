import config from "config";
import logger from "./src/config/logger";
import { createMessageBroker } from "./src/factories/broker-factory";
import { io, wsServer } from "./src/socket";
import { MessageBroker } from "./src/types/broker";

const startServer = async () => {
  const port = config.has("server.port")
    ? config.get<number>("server.port")
    : 5004;
  let broker: MessageBroker | null = null;

  try {
    broker = createMessageBroker();
    await broker.connectConsumer();
    const orderTopic = config.has("kafka.orderTopic")
      ? config.get<string>("kafka.orderTopic")
      : "order";
    await broker.consumeMessage([orderTopic], false);

    wsServer
      .listen(port, () => {
        logger.info("ws-service listening", { port, topics: [orderTopic] });
        console.log(`ws-service listening on port ${port}`);
      })
      .on("error", (err) => {
        logger.error("WebSocket HTTP server error", { error: err.message });
        process.exit(1);
      });

    const shutdown = async () => {
      await Promise.allSettled([
        broker?.disconnectConsumer(),
        new Promise<void>((resolve) => io.close(() => resolve())),
      ]);
      wsServer.close(() => process.exit(0));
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
