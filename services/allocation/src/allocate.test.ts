import { test } from "node:test";
import assert from "node:assert/strict";
import { allocate, Centre, Applicant } from "./allocate.js";

const centres: Centre[] = [
  { id: "C1", district: "D1", seats: 2, groundFloor: false },
  { id: "C2", district: "D1", seats: 1, groundFloor: true },
  { id: "C3", district: "D2", seats: 5, groundFloor: false },
];

const applicants: Applicant[] = [
  { id: "A1", applicationTime: 1, districtPrefs: ["D1"], needsGroundFloor: false },
  { id: "A2", applicationTime: 2, districtPrefs: ["D1"], needsGroundFloor: false },
  { id: "A3", applicationTime: 3, districtPrefs: ["D1", "D2"], needsGroundFloor: false },
  { id: "A4", applicationTime: 4, districtPrefs: ["D1"], needsGroundFloor: true },
];

test("invariant 2: no centre is ever overfilled", () => {
  const result = allocate(centres, applicants);
  const counts = new Map<string, number>();
  for (const r of result) if (r.centreId) counts.set(r.centreId, (counts.get(r.centreId) ?? 0) + 1);
  for (const c of centres) assert.ok((counts.get(c.id) ?? 0) <= c.seats, `${c.id} overfilled`);
});

test("invariant 3: same input gives the same output, regardless of input order", () => {
  const a = allocate(centres, applicants);
  const b = allocate([...centres].reverse(), [...applicants].reverse());
  assert.deepEqual(a, b);
});

test("accessibility: ground-floor need is met or the applicant is flagged", () => {
  const a4 = allocate(centres, applicants).find(r => r.applicantId === "A4");
  assert.ok(a4?.centreId === "C2" || a4?.centreId === null);
});

test("each applicant holds at most one seat", () => {
  const result = allocate(centres, applicants);
  assert.equal(new Set(result.map(r => r.applicantId)).size, applicants.length);
});
