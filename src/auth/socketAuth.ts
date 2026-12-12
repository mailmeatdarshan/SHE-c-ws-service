import config from "config";
import jwt, { JwtHeader, JwtPayload } from "jsonwebtoken";
import jwksClient, { JwksClient } from "jwks-rsa";
import { Socket } from "socket.io";
import logger from "../config/logger";
import {
  ClientToServerEvents,
  ServerToClientEvents,
  SocketData,
} from "../types/socket";

export type TypedSocket = Socket<
  ClientToServerEvents,
  ServerToClientEvents,
  Record<string, never>,
  SocketData
>;

let cachedJwks: JwksClient | null = null;
let cachedJwksUri: string | null = null;

function getJwksClient(): JwksClient {
  const uri = config.has("auth.jwksUri")
    ? config.get<string>("auth.jwksUri")
    : "http://localhost:5001/.well-known/jwks.json";

  if (!cachedJwks || cachedJwksUri !== uri) {
    cachedJwksUri = uri;
    cachedJwks = jwksClient({
      jwksUri: uri,
      cache: true,
      rateLimit: true,
    });
  }
  return cachedJwks;
}

/** Parse HTTP Cookie header into key-value pairs without throwing on malformed segments. */
export function parseCookieHeader(
  cookieHeader?: string,
): Record<string, string> {
  const cookies: Record<string, string> = {};
  if (!cookieHeader) return cookies;

  for (const part of cookieHeader.split(";")) {
    const eqIndex = part.indexOf("=");
    if (eqIndex <= 0) continue;
    const key = part.slice(0, eqIndex).trim();
    const rawVal = part.slice(eqIndex + 1).trim();
    if (!key) continue;
    try {
      cookies[key] = decodeURIComponent(rawVal);
    } catch {
      cookies[key] = rawVal;
    }
  }
  return cookies;
}

/** Extract JWT from handshake auth payload, Authorization header, or accessToken cookie. */
export function extractSocketToken(socket: TypedSocket): string | null {
  const authToken = socket.handshake.auth?.token;
  if (typeof authToken === "string" && authToken.trim()) {
    return authToken.replace(/^Bearer\s+/i, "").trim();
  }

  const authHeader = socket.handshake.headers.authorization;
  if (typeof authHeader === "string" && authHeader.startsWith("Bearer ")) {
    const token = authHeader.slice(7).trim();
    if (token && token !== "undefined" && token !== "null") {
      return token;
    }
  }

  const cookies = parseCookieHeader(socket.handshake.headers.cookie);
  const accessToken = cookies.accessToken;
  if (accessToken && accessToken !== "undefined" && accessToken !== "null") {
    return accessToken;
  }

  return null;
}

/** Verify an RS256 access token using auth-service's JWKS endpoint. */
export function verifyJwtWithJwks(token: string): Promise<JwtPayload> {
  const client = getJwksClient();

  const getKey = (
    header: JwtHeader,
    callback: (err: Error | null, key?: string) => void,
  ) => {
    if (!header.kid) {
      callback(new Error("Token header missing kid"));
      return;
    }
    client.getSigningKey(header.kid, (err, key) => {
      if (err) {
        callback(err);
        return;
      }
      callback(null, key?.getPublicKey());
    });
  };

  return new Promise((resolve, reject) => {
    jwt.verify(token, getKey, { algorithms: ["RS256"] }, (err, decoded) => {
      if (err || !decoded || typeof decoded === "string") {
        reject(err ?? new Error("Invalid token payload"));
        return;
      }
      resolve(decoded);
    });
  });
}

/** Socket.IO connection middleware enforcing RS256 authentication. */
export async function authenticateSocket(
  socket: TypedSocket,
  next: (err?: Error) => void,
): Promise<void> {
  const token = extractSocketToken(socket);
  if (!token) {
    logger.warn("Rejected unauthenticated socket connection", {
      socketId: socket.id,
    });
    next(new Error("Unauthorized"));
    return;
  }

  try {
    const payload = await verifyJwtWithJwks(token);
    const sub = payload.sub ? String(payload.sub).trim() : "";
    const role = typeof payload.role === "string" ? payload.role.trim() : "";

    if (!sub || !role) {
      logger.warn("Rejected socket token missing sub or role", {
        socketId: socket.id,
      });
      next(new Error("Unauthorized"));
      return;
    }

    socket.data.user = { id: sub, role };
    next();
  } catch (err) {
    logger.warn("Socket JWT verification failed", {
      socketId: socket.id,
      error: err instanceof Error ? err.message : String(err),
    });
    next(new Error("Unauthorized"));
  }
}
