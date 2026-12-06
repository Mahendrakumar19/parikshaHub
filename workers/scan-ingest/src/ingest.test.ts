import { test } from "node:test";
import assert from "node:assert/strict";
import { IngestStore } from "./ingest.js";

test("scenario 7: upload breaks, resumes from chunks, then accepted once", () => {
  const s = new IngestStore();
  s.receiveChunk("U1", 0, Buffer.from("a"));
  assert.equal(s.finalise("U1", 2), "INCOMPLETE");
  s.receiveChunk("U1", 1, Buffer.from("b"));
  s.receiveChunk("U1", 0, Buffer.from("a")); // retried chunk, same index
  assert.equal(s.finalise("U1", 2), "ACCEPTED");
});

test("scenario 7: another hub uploading the same batch is a duplicate", () => {
  const s = new IngestStore();
  s.receiveChunk("HUB1", 0, Buffer.from("x"));
  s.receiveChunk("HUB1", 1, Buffer.from("y"));
  assert.equal(s.finalise("HUB1", 2), "ACCEPTED");
  s.receiveChunk("HUB2", 0, Buffer.from("x"));
  s.receiveChunk("HUB2", 1, Buffer.from("y"));
  assert.equal(s.finalise("HUB2", 2), "DUPLICATE");
});
