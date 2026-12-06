import { createHmac, timingSafeEqual } from "node:crypto";
import type { Express, Request, Response } from "express";

export type UserRole = "candidate" | "admin" | "helpdesk" | "department";

export interface AuthClaims {
  sub: string;
  role: UserRole;
  exp: number;
}

export const DEMO_ACCOUNTS: { username: string; password: string; role: UserRole; sub: string }[] = [
  { username: "A-001", password: "demo-candidate", role: "candidate", sub: "A-001" },
  { username: "admin", password: "demo-admin", role: "admin", sub: "admin" },
  { username: "helpdesk", password: "demo-helpdesk", role: "helpdesk", sub: "helpdesk" },
  { username: "DEPT-A", password: "demo-dept", role: "department", sub: "DEPT-A" },
];

function getAuthSecret(): string {
  return process.env.AUTH_SECRET ?? "parikshahub-dev-secret-change-in-prod";
}

function b64url(input: Buffer | string): string {
  return Buffer.from(input).toString("base64url");
}

export function signJwt(claims: Omit<AuthClaims, "exp">, ttlSeconds = 3600): string {
  const header = b64url(JSON.stringify({ alg: "HS256", typ: "JWT" }));
  const payload = b64url(
    JSON.stringify({
      ...claims,
      exp: Math.floor(Date.now() / 1000) + ttlSeconds,
    })
  );
  const sig = createHmac("sha256", getAuthSecret())
    .update(`${header}.${payload}`)
    .digest("base64url");
  return `${header}.${payload}.${sig}`;
}

export function verifyJwt(token: string): AuthClaims | null {
  const parts = token.split(".");
  if (parts.length !== 3) return null;
  const [header, payload, sig] = parts;
  const expected = createHmac("sha256", getAuthSecret())
    .update(`${header}.${payload}`)
    .digest("base64url");

  const sigBuf = Buffer.from(sig);
  const expBuf = Buffer.from(expected);
  if (sigBuf.length !== expBuf.length || !timingSafeEqual(sigBuf, expBuf)) {
    return null;
  }

  try {
    const claims = JSON.parse(Buffer.from(payload, "base64url").toString("utf8")) as AuthClaims;
    if (!claims.sub || !claims.role || typeof claims.exp !== "number") return null;
    if (claims.exp < Math.floor(Date.now() / 1000)) return null;
    return claims;
  } catch {
    return null;
  }
}

export function extractBearer(req: Request): AuthClaims | null | "invalid" {
  const auth = req.header("authorization");
  if (!auth) return null;
  const m = auth.match(/^Bearer\s+(.+)$/i);
  if (!m) return "invalid";
  return verifyJwt(m[1]) ?? "invalid";
}

export function enforceCandidateAuth(req: Request, res: Response, targetApplicantId: string): boolean {
  const bearer = extractBearer(req);
  if (bearer === "invalid") {
    res.status(401).json({ error: "invalid or expired token" });
    return false;
  }
  if (bearer) {
    if (bearer.role === "candidate" && bearer.sub !== targetApplicantId) {
      res.status(403).json({ error: "forbidden: cross-candidate access denied" });
      return false;
    }
    return true;
  }

  const actor = req.header("x-applicant-id");
  if (actor && actor !== targetApplicantId) {
    res.status(403).json({ error: "forbidden: cross-candidate access denied" });
    return false;
  }
  return true;
}

export function attachAuthRoutes(app: Express): void {
  app.post("/auth/login", (req, res) => {
    const { username, password } = req.body ?? {};
    if (!username || !password) {
      return res.status(400).json({ error: "username and password required" });
    }
    const found = DEMO_ACCOUNTS.find(a => a.username === username && a.password === password);
    if (!found) {
      return res.status(401).json({ error: "invalid credentials" });
    }
    const token = signJwt({ sub: found.sub, role: found.role });
    res.json({ token, sub: found.sub, role: found.role });
  });

  app.get("/auth/me", (req, res) => {
    const bearer = extractBearer(req);
    if (!bearer || bearer === "invalid") {
      return res.status(401).json({ error: "unauthorized" });
    }
    res.json(bearer);
  });
}
