import assert from "node:assert/strict";
import { allocate, type Applicant, type Centre } from "../services/allocation/src/allocate.js";

function mulberry32(seed: number) {
  let a = seed >>> 0;
  return function () {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const rng = mulberry32(42);
const NUM_DISTRICTS = 30;
const NUM_CENTRES = 450;
const NUM_APPLICANTS = 900_000; // 9 lakh

const districts = Array.from({ length: NUM_DISTRICTS }, (_, i) => `D${i + 1}`);
const centres: Centre[] = Array.from({ length: NUM_CENTRES }, (_, i) => ({
  id: `C${String(i + 1).padStart(3, "0")}`,
  district: districts[i % NUM_DISTRICTS],
  seats: 2000 + Math.floor(rng() * 300), // ~9.6 lakh total capacity across 450 centres
  groundFloor: i % 3 === 0,
}));

const tGen0 = performance.now();
const applicants: Applicant[] = Array.from({ length: NUM_APPLICANTS }, (_, i) => ({
  id: `A${String(i + 1).padStart(6, "0")}`,
  applicationTime: 1_700_000_000_000 + Math.floor(rng() * 10_000_000),
  districtPrefs: [
    districts[Math.floor(rng() * NUM_DISTRICTS)],
    districts[Math.floor(rng() * NUM_DISTRICTS)],
    districts[Math.floor(rng() * NUM_DISTRICTS)],
  ],
  needsGroundFloor: rng() < 0.03,
}));
const genMs = performance.now() - tGen0;

const tAlloc0 = performance.now();
const result = allocate(centres, applicants);
const allocMs = performance.now() - tAlloc0;

// Verify invariants on 9 lakh result
const counts = new Map<string, number>();
let allocated = 0;
let unallocated = 0;
for (const r of result) {
  if (r.centreId) {
    allocated++;
    counts.set(r.centreId, (counts.get(r.centreId) ?? 0) + 1);
  } else {
    unallocated++;
  }
}
for (const c of centres) {
  assert.ok((counts.get(c.id) ?? 0) <= c.seats, `${c.id} overfilled`);
}
assert.equal(result.length, NUM_APPLICANTS);

const rssMb = Math.round(process.memoryUsage().rss / (1024 * 1024));
console.log(
  JSON.stringify(
    {
      applicants: NUM_APPLICANTS,
      centres: NUM_CENTRES,
      districts: NUM_DISTRICTS,
      allocated,
      unallocated,
      generateMs: Math.round(genMs),
      allocateMs: Math.round(allocMs),
      rssMb,
    },
    null,
    2
  )
);
