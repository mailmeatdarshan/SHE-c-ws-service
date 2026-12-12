import { createServer } from "http";
import config from "config";
import { Server } from "socket.io";
import { authenticateSocket, TypedSocket } from "./auth/socketAuth";
import logger from "./config/logger";
import {
  ADMIN_ORDERS_ROOM,
  ClientToServerEvents,
  getUserOrderRoom,
  ServerToClientEvents,
  SocketData,
  SocketJoinPayload,
} from "./types/socket";

export { ADMIN_ORDERS_ROOM, getUserOrderRoom };

function getAllowedOrigins(): string[] {
  const fromFrontend = [
    config.has("frontend.clientUI")
      ? config.get<unknown>("frontend.clientUI")
      : null,
    config.has("frontend.adminUI")
      ? config.get<unknown>("frontend.adminUI")
      : null,
  ];
  const fromCors = config.has("cors.origins")
    ? config.get<unknown>("cors.origins")
    : [];

  const combined = [
    ...(Array.isArray(fromCors) ? fromCors : []),
    ...fromFrontend,
  ]
    .filter((origin): origin is string => typeof origin === "string")
    .map((origin) => origin.trim())
    .filter(Boolean);

  if (combined.length > 0) {
    return Array.from(new Set(combined));
  }
  return ["http://localhost:5173", "http://localhost:3000"];
}

function isAdminOrManager(role: string): boolean {
  const normalized = role.toLowerCase();
  return normalized === "admin" || normalized === "manager";
}

export const wsServer = createServer();

export const io = new Server<
  ClientToServerEvents,
  ServerToClientEvents,
  Record<string, never>,
  SocketData
>(wsServer, {
  cors: {
    origin: getAllowedOrigins(),
    credentials: true,
  },
});

io.use((socket, next) => {
  void authenticateSocket(socket, next);
});

io.on("connection", (socket: TypedSocket) => {
  const user = socket.data.user;
  const personalRoom = getUserOrderRoom(user.id);

  void socket.join(personalRoom);
  if (isAdminOrManager(user.role)) {
    void socket.join(ADMIN_ORDERS_ROOM);
  }

  logger.info("Authenticated socket connected", {
    socketId: socket.id,
    userId: user.id,
    role: user.role,
  });

  socket.on("join", (payload?: SocketJoinPayload) => {
    if (!payload || typeof payload !== "object") {
      socket.emit("auth-error", { message: "Invalid join payload" });
      return;
    }

    const requested =
      typeof payload.roomId === "string"
        ? payload.roomId.trim()
        : typeof payload.id === "string"
          ? payload.id.trim()
          : "";

    if (!requested) {
      socket.emit("auth-error", { message: "Room ID is required" });
      return;
    }

    if (requested === ADMIN_ORDERS_ROOM) {
      if (!isAdminOrManager(user.role)) {
        logger.warn("Customer attempted to join admin-orders room", {
          socketId: socket.id,
          userId: user.id,
        });
        socket.emit("auth-error", { message: "Forbidden room" });
        return;
      }
      void socket.join(ADMIN_ORDERS_ROOM);
      socket.emit("join", { roomId: ADMIN_ORDERS_ROOM });
      return;
    }

    if (requested === user.id || requested === personalRoom) {
      void socket.join(personalRoom);
      socket.emit("join", { roomId: personalRoom });
      return;
    }

    logger.warn("Rejected unauthorized socket room join", {
      socketId: socket.id,
      userId: user.id,
      requestedRoom: requested,
    });
    socket.emit("auth-error", { message: "Forbidden room" });
  });

  socket.on("disconnect", (reason) => {
    logger.info("Socket disconnected", {
      socketId: socket.id,
      userId: user.id,
      reason,
    });
  });
});

export default {
  wsServer,
  io,
};
