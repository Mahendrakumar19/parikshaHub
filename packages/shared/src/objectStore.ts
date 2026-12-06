import fs from "node:fs";
import path from "node:path";
import { S3Client, PutObjectCommand, GetObjectCommand, CreateBucketCommand } from "@aws-sdk/client-s3";

const BUCKET = process.env.S3_BUCKET ?? "parikshahub";
const LOCAL_DIR = path.resolve(process.env.OBJECT_STORE_DIR ?? path.join(process.cwd(), ".object-store"));

let s3Client: S3Client | null = null;
let bucketEnsured = false;

function getS3(): S3Client | null {
  const endpoint = process.env.S3_ENDPOINT;
  if (!endpoint) return null;
  if (!s3Client) {
    s3Client = new S3Client({
      region: process.env.S3_REGION ?? "us-east-1",
      endpoint,
      forcePathStyle: true,
      credentials: {
        accessKeyId: process.env.S3_ACCESS_KEY ?? "minioadmin",
        secretAccessKey: process.env.S3_SECRET_KEY ?? "minioadmin",
      },
    });
  }
  return s3Client;
}

export async function putObject(key: string, body: Buffer | string): Promise<string> {
  const buf = typeof body === "string" ? Buffer.from(body, "utf8") : body;
  const s3 = getS3();
  if (s3) {
    if (!bucketEnsured) {
      try {
        await s3.send(new CreateBucketCommand({ Bucket: BUCKET }));
      } catch {
        // Bucket already exists
      }
      bucketEnsured = true;
    }
    await s3.send(new PutObjectCommand({ Bucket: BUCKET, Key: key, Body: buf }));
    return `s3://${BUCKET}/${key}`;
  }

  const dest = path.join(LOCAL_DIR, key);
  fs.mkdirSync(path.dirname(dest), { recursive: true });
  fs.writeFileSync(dest, buf);
  return `file://${key}`;
}

export async function getObject(key: string): Promise<Buffer | null> {
  const s3 = getS3();
  if (s3) {
    try {
      const res = await s3.send(new GetObjectCommand({ Bucket: BUCKET, Key: key }));
      if (!res.Body) return null;
      const bytes = await res.Body.transformToByteArray();
      return Buffer.from(bytes);
    } catch {
      return null;
    }
  }

  const cleanKey = key.replace(/^file:\/\//, "").replace(/^s3:\/\/[^/]+\//, "");
  const src = path.join(LOCAL_DIR, cleanKey);
  if (!fs.existsSync(src)) return null;
  return fs.readFileSync(src);
}
