export const ADMIN_ORDERS_ROOM = "admin-orders";

export function getUserOrderRoom(userId: string): string {
  return `user:${userId}`;
}

export type OrderEventType =
  | "ORDER_CREATE"
  | "PAYMENT_STATUS_UPDATE"
  | "ORDER_STATUS_UPDATE";

export interface OrderEventPayloadData {
  _id?: string;
  userId?: string;
  orderStatus?: string;
  paymentStatus?: string;
  paymentMode?: string;
  [key: string]: unknown;
}

export interface OrderKafkaEvent {
  event_type: OrderEventType;
  data: OrderEventPayloadData;
}

export interface AuthenticatedSocketUser {
  id: string;
  role: string;
}

export interface SocketJoinPayload {
  id?: string;
  roomId?: string;
  tenantId?: string | number;
}

export interface SocketData {
  user: AuthenticatedSocketUser;
}

export interface ServerToClientEvents {
  "order-update": (event: OrderKafkaEvent) => void;
  join: (payload: { roomId: string }) => void;
  "auth-error": (payload: { message: string }) => void;
}

export interface ClientToServerEvents {
  join: (payload?: SocketJoinPayload) => void;
}
