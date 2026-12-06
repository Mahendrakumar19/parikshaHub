import { test } from "node:test";
import assert from "node:assert/strict";
import { runBatch, newCheckpoint, regenerateOne } from "./worker.js";

const ids = Array.from({ length: 50 }, (_, i) => `C${String(i).padStart(3, "0")}`);
const render = (id: string) => `card-${id}-v1`;

test("scenario 4: crash halfway, resume, no gaps and no duplicates", () => {
  const cp = newCheckpoint();
  assert.throws(() => runBatch(ids, cp, render, { crashAfter: 20 }));
  runBatch(ids, cp, render); // resume
  assert.equal(cp.generated.size, ids.length);
  assert.deepEqual([...cp.generated.keys()].sort(), [...ids].sort());
});

test("scenario 4: running twice does not regenerate anything", () => {
  const cp = newCheckpoint();
  runBatch(ids, cp, render);
  const before = new Map(cp.generated);
  runBatch(ids, cp, () => "should-not-be-used");
  assert.deepEqual(cp.generated, before);
});

test("scenario 5: a single regeneration updates only that card", () => {
  const cp = newCheckpoint();
  runBatch(ids, cp, render);
  regenerateOne(cp, ids[3], () => "card-new-photo");
  assert.equal(cp.generated.get(ids[3]), "card-new-photo");
  assert.equal(cp.generated.get(ids[4]), render(ids[4]));
});
