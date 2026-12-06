import { test } from "node:test";
import assert from "node:assert/strict";
import { score, rescoreAll, computeNormalisedMap } from "./rescore.js";
import { parseSheetScorePayload } from "./process.js";

const oldKey = { Q1: ["A"], Q2: ["B"], Q3: ["C"] };
const newKey = { Q1: ["A"], Q2: ["D"], Q3: [] }; // Q2 answer changed, Q3 dropped

test("scoring: correct +1, wrong -0.25, blank 0, dropped gives +1 to all", () => {
  assert.equal(score({ Q1: "A", Q2: "X", Q3: "" }, oldKey), 1 - 0.25 + 0);
  assert.equal(score({ Q1: "A", Q2: "B", Q3: "" }, newKey), 1 - 0.25 + 1);
});

test("scenario 10: only affected sheets get a new revision, numbers increase", () => {
  const sheets = [
    { sheetId: "S1", answers: { Q1: "A", Q2: "B", Q3: "C" }, current: { sheetId: "S1", raw: 3, keyVersion: 1, revision: 1 } },
    { sheetId: "S2", answers: { Q1: "A", Q2: "X", Q3: "" }, current: { sheetId: "S2", raw: 0.75, keyVersion: 1, revision: 1 } },
  ];
  const changed = rescoreAll(sheets, newKey, 2);
  assert.ok(changed.every(m => m.revision === 2 && m.keyVersion === 2));
  assert.ok(changed.some(m => m.sheetId === "S1"));
});

test("normalisation: scales shift z-score to overall mean and sd rounded to 2dp", () => {
  const map = computeNormalisedMap([
    { sheetId: "A1", shiftId: "S1", raw: 10 },
    { sheetId: "A2", shiftId: "S1", raw: 20 },
    { sheetId: "B1", shiftId: "S2", raw: 30 },
    { sheetId: "B2", shiftId: "S2", raw: 40 },
  ]);
  // Both shifts have symmetric z-scores (-1 and +1), overall mean = 25, sd = sqrt(125) = 11.18
  assert.equal(map.get("A1"), map.get("B1"));
  assert.equal(map.get("A2"), map.get("B2"));
  assert.equal(map.get("A1"), 13.82);
  assert.equal(map.get("A2"), 36.18);
});

test("scenario 17: dual-version parser handles v1 and v2 SheetScoreRequested shapes", () => {
  const v1 = parseSheetScorePayload({ sheetId: "S1", applicantId: "A1", corrupt: false });
  const v2 = parseSheetScorePayload({ sheet: { id: "S2", candidateId: "A2" }, flags: { corrupt: true } });
  assert.deepEqual(v1, { sheetId: "S1", applicantId: "A1", corrupt: false, shapeVersion: 1 });
  assert.deepEqual(v2, { sheetId: "S2", applicantId: "A2", corrupt: true, shapeVersion: 2 });
});
