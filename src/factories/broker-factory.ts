import config from "config";
import { KafkaBroker } from "../config/kafka";
import { MessageBroker } from "../types/broker";

let broker: MessageBroker | null = null;

/** Return a shared singleton Kafka consumer broker for ws-service. */
export const createMessageBroker = (): MessageBroker => {
  if (!broker) {
    const brokers = config.has("kafka.brokers")
      ? config.get<string[]>("kafka.brokers")
      : config.has("kafka.broker")
        ? [config.get<string>("kafka.broker")]
        : ["localhost:9092"];
    broker = new KafkaBroker("ws-service", brokers);
  }
  return broker;
};
