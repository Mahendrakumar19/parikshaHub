import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { signJwt, verifyJwt } from "./auth.js";
import { getObject, putObject } from "./objectStore.js";

test("auth: HS256 JWT signs, verifies, and rejects tampered tokens", () => {
  const token = signJwt({ sub: "A-001", role: "candidate" }, 60);
  const claims = verifyJwt(token);
  assert.equal(claims?.sub, "A-001");
  assert.equal(claims?.role, "candidate");

  const tampered = `${token.slice(0, -4)}xxxx`;
  assert.equal(verifyJwt(tampered), null);

  const expired = signJwt({ sub: "A-001", role: "candidate" }, -10);
  assert.equal(verifyJwt(expired), null);
});

test("objectStore: putObject and getObject round-trip cleanly", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "pariksha-obj-"));
  process.env.OBJECT_STORE_DIR = dir;
  const ref = await putObject("test/sample.txt", "hello-omr");
  assert.ok(ref.includes("sample.txt"));
  const loaded = await getObject("test/sample.txt");
  assert.equal(loaded?.toString("utf8"), "hello-omr");
  assert.equal(await getObject("test/missing.txt"), null);
});
