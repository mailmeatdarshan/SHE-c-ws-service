import { Server } from "socket.io";
import logger from "../config/logger";
import {
  ADMIN_ORDERS_ROOM,
  ClientToServerEvents,
  getUserOrderRoom,
  OrderEventType,
  OrderKafkaEvent,
  ServerToClientEvents,
  SocketData,
} from "../types/socket";

const ALLOWED_ORDER_EVENTS = new Set<OrderEventType>([
  "ORDER_CREATE",
  "PAYMENT_STATUS_UPDATE",
  "ORDER_STATUS_UPDATE",
]);

type SocketServer = Server<
  ClientToServerEvents,
  ServerToClientEvents,
  Record<string, never>,
  SocketData
>;

/** Parse order Kafka messages and forward authorized updates to admin & owner rooms. */
export function handleOrderEvent(
  rawValue: string,
  socketIo: SocketServer,
): boolean {
  let parsed: Partial<OrderKafkaEvent>;
  try {
    parsed = JSON.parse(rawValue) as Partial<OrderKafkaEvent>;
  } catch (err) {
    logger.warn("Skipping invalid JSON on order topic", {
      error: err instanceof Error ? err.message : String(err),
    });
    return false;
  }

  if (
    !parsed ||
    typeof parsed.event_type !== "string" ||
    !ALLOWED_ORDER_EVENTS.has(parsed.event_type as OrderEventType) ||
    !parsed.data ||
    typeof parsed.data !== "object"
  ) {
    logger.debug("Ignoring unrelated order event payload", {
      eventType: parsed?.event_type,
    });
    return false;
  }

  const event: OrderKafkaEvent = {
    event_type: parsed.event_type as OrderEventType,
    data: parsed.data,
  };

  socketIo.to(ADMIN_ORDERS_ROOM).emit("order-update", event);

  const userId =
    typeof event.data.userId === "string" ? event.data.userId.trim() : "";
  if (userId) {
    socketIo.to(getUserOrderRoom(userId)).emit("order-update", event);
  }

  logger.info("Broadcasted order event via WebSocket", {
    eventType: event.event_type,
    orderId: event.data._id,
    userId: userId || null,
  });

  return true;
}
