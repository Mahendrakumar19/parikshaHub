import { randomUUID } from "node:crypto";
import type { Request, Response, NextFunction } from "express";

declare global {
  namespace Express {
    interface Request {
      traceId?: string;
    }
  }
}

export function traceMiddleware(serviceName: string) {
  return (req: Request, res: Response, next: NextFunction) => {
    res.setHeader("access-control-allow-origin", "*");
    res.setHeader("access-control-allow-headers", "content-type, authorization, x-request-id, x-applicant-id");
    res.setHeader("access-control-allow-methods", "GET, POST, DELETE, OPTIONS");
    if (req.method === "OPTIONS") {
      return res.status(204).end();
    }
    const incoming = req.header("x-request-id");
    const traceId = incoming && incoming.trim().length > 0 ? incoming.trim() : randomUUID();
    req.traceId = traceId;
    res.setHeader("x-request-id", traceId);
    const start = Date.now();
    res.on("finish", () => {
      log(serviceName, "http_request", {
        traceId,
        method: req.method,
        path: req.originalUrl,
        status: res.statusCode,
        durationMs: Date.now() - start,
      });
    });
    next();
  };
}

export function log(service: string, event: string, data: Record<string, unknown> = {}): void {
  console.log(
    JSON.stringify({
      ts: new Date().toISOString(),
      service,
      event,
      ...data,
    })
  );
}
