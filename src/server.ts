import Fastify from "fastify";
import cors from "@fastify/cors";
import multipart from "@fastify/multipart";
import ffmpegPath from "ffmpeg-static";
import ffmpeg from "fluent-ffmpeg";
import sharp from "sharp";
import { createReadStream, createWriteStream } from "node:fs";
import { mkdir, readFile, stat, unlink } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { pipeline } from "node:stream/promises";
import { lookup as lookupMimeType } from "mime-types";
import { randomUUID } from "node:crypto";

const ffmpegBinary = typeof ffmpegPath === "string" ? ffmpegPath : ffmpegPath?.default;
if (ffmpegBinary) {
  ffmpeg.setFfmpegPath(ffmpegBinary);
}

const app = Fastify({ logger: true });

const IMAGE_FORMATS = ["jpeg", "png", "webp", "avif", "gif", "tiff"] as const;
const VIDEO_FORMATS = ["mp4", "mov", "mkv", "avi", "webm"] as const;

type ImageFormat = (typeof IMAGE_FORMATS)[number];
type VideoFormat = (typeof VIDEO_FORMATS)[number];
type ConverterKind = "image" | "video";
type JobStatus = "queued" | "processing" | "done" | "failed";

type ConversionJob = {
  id: string;
  kind: ConverterKind;
  format: ImageFormat | VideoFormat;
  originalFilename: string;
  downloadFilename: string;
  inputPath: string;
  outputPath: string;
  status: JobStatus;
  progress: number;
  outputSizeBytes?: number;
  error?: string;
};

const tempDir = path.join(os.tmpdir(), "media-converter");
const jobs = new Map<string, ConversionJob>();

const sanitize = (value: string) => value.replace(/[^a-zA-Z0-9_-]/g, "").toLowerCase();
const sanitizeFilenameBase = (filename: string) =>
  path
    .parse(filename).name
    .replace(/[^a-zA-Z0-9._-]/g, "_")
    .trim() || "converted";
const safeExtensionFromFilename = (filename: string, fallback: string) => {
  const ext = path.extname(filename).replace(".", "").toLowerCase();
  if (!ext) {
    return fallback;
  }
  const clean = ext.replace(/[^a-z0-9]/g, "");
  return clean || fallback;
};

const createTempPath = (prefix: string, ext: string) => {
  const id = `${Date.now()}-${Math.random().toString(16).slice(2)}`;
  return path.join(tempDir, `${prefix}-${id}.${ext}`);
};

const removeFileIfExists = async (filePath: string) => {
  try {
    await unlink(filePath);
  } catch {
    // Ignore cleanup errors.
  }
};

const timemarkToSeconds = (timemark?: string) => {
  if (!timemark) {
    return 0;
  }
  const parts = timemark.split(":").map((part) => Number(part));
  if (parts.some((part) => Number.isNaN(part))) {
    return 0;
  }
  if (parts.length === 3) {
    return parts[0] * 3600 + parts[1] * 60 + parts[2];
  }
  return 0;
};

const getVideoDurationSeconds = async (inputPath: string) =>
  new Promise<number>((resolve) => {
    ffmpeg.ffprobe(inputPath, (error, metadata) => {
      if (error) {
        resolve(0);
        return;
      }
      const duration = Number(metadata.format?.duration ?? 0);
      resolve(Number.isFinite(duration) ? duration : 0);
    });
  });

const convertVideo = async (
  inputPath: string,
  outputPath: string,
  format: VideoFormat,
  durationSeconds: number,
  onProgress?: (percent: number) => void
) =>
  new Promise<void>((resolve, reject) => {
    ffmpeg(inputPath)
      .toFormat(format)
      .on("progress", (progress) => {
        const nativePercent = Number(progress.percent ?? 0);
        if (Number.isFinite(nativePercent) && nativePercent > 0) {
          onProgress?.(Math.max(0, Math.min(99, nativePercent)));
          return;
        }

        const timemarkSeconds = timemarkToSeconds(progress.timemark);
        if (durationSeconds > 0 && timemarkSeconds > 0) {
          const fallbackPercent = (timemarkSeconds / durationSeconds) * 100;
          onProgress?.(Math.max(0, Math.min(99, fallbackPercent)));
        }
      })
      .on("end", () => resolve())
      .on("error", (error) => reject(error))
      .save(outputPath);
  });

const convertImage = async (inputPath: string, outputPath: string, format: ImageFormat) => {
  await sharp(inputPath).toFormat(format).toFile(outputPath);
};

app.register(cors, { origin: true });
app.register(multipart, { limits: { fileSize: 1_000_000_000 } });

app.get("/api/health", async () => ({ status: "ok" }));
app.get("/api/formats", async () => ({ images: IMAGE_FORMATS, videos: VIDEO_FORMATS }));

const runJob = async (job: ConversionJob, requestLogger: typeof app.log) => {
  job.status = "processing";
  job.progress = 5;
  try {
    if (job.kind === "image") {
      job.progress = 35;
      await convertImage(job.inputPath, job.outputPath, job.format as ImageFormat);
      const outputStats = await stat(job.outputPath);
      if (outputStats.size <= 0) {
        throw new Error("Image conversion produced an empty file.");
      }
      job.outputSizeBytes = outputStats.size;
      job.progress = 100;
    } else {
      const durationSeconds = await getVideoDurationSeconds(job.inputPath);
      const heartbeat = setInterval(() => {
        if (job.status === "processing" && job.progress < 95) {
          job.progress += 1;
        }
      }, 1200);

      try {
        await convertVideo(
          job.inputPath,
          job.outputPath,
          job.format as VideoFormat,
          durationSeconds,
          (percent) => {
            job.progress = Math.max(job.progress, Math.round(percent));
          }
        );
      } finally {
        clearInterval(heartbeat);
      }
      const outputStats = await stat(job.outputPath);
      if (outputStats.size <= 0) {
        throw new Error("Video conversion produced an empty file.");
      }
      job.outputSizeBytes = outputStats.size;
      job.progress = 100;
    }
    job.status = "done";
  } catch (error) {
    requestLogger.error(error, "Conversion job failed");
    job.status = "failed";
    job.error = "Conversion failed. Please try another file or format.";
    await removeFileIfExists(job.inputPath);
    await removeFileIfExists(job.outputPath);
  }
};

app.post<{ Params: { kind: ConverterKind }; Querystring: { format?: string } }>(
  "/api/convert/:kind/start",
  async (request, reply) => {
    const filePart = await request.file();
    const kind = request.params.kind;
    const format = sanitize(String(request.query["format"] ?? ""));

    if (!filePart) {
      return reply.code(400).send({ message: "No file uploaded." });
    }

    if (kind === "image" && !IMAGE_FORMATS.includes(format as ImageFormat)) {
      return reply.code(400).send({ message: "Unsupported image format." });
    }
    if (kind === "video" && !VIDEO_FORMATS.includes(format as VideoFormat)) {
      return reply.code(400).send({ message: "Unsupported video format." });
    }

    await mkdir(tempDir, { recursive: true });
    const inputExt = safeExtensionFromFilename(filePart.filename, "bin");
    const inputPath = createTempPath(`${kind}-input`, inputExt);
    const outputPath = createTempPath(`${kind}-output`, format);
    const originalBaseName = sanitizeFilenameBase(filePart.filename);
    const downloadFilename = `${originalBaseName}.${format}`;
    const jobId = randomUUID();

    await pipeline(filePart.file, createWriteStream(inputPath));

    const job: ConversionJob = {
      id: jobId,
      kind,
      format: format as ImageFormat | VideoFormat,
      originalFilename: filePart.filename,
      downloadFilename,
      inputPath,
      outputPath,
      status: "queued",
      progress: 0
    };
    jobs.set(jobId, job);

    void runJob(job, request.log);
    return reply.send({ jobId });
  }
);

app.get<{ Params: { jobId: string } }>("/api/convert/jobs/:jobId/status", async (request, reply) => {
  const job = jobs.get(request.params.jobId);
  if (!job) {
    return reply.code(404).send({ message: "Job not found." });
  }

  return reply.send({
    status: job.status,
    progress: job.progress,
    outputSizeBytes: job.outputSizeBytes ?? 0,
    error: job.error,
    downloadUrl: job.status === "done" ? `/api/convert/jobs/${job.id}/download` : null
  });
});

app.get<{ Params: { jobId: string } }>("/api/convert/jobs/:jobId/download", async (request, reply) => {
  const job = jobs.get(request.params.jobId);
  if (!job) {
    return reply.code(404).send({ message: "Job not found." });
  }
  if (job.status !== "done") {
    return reply.code(409).send({ message: "Job is not ready for download." });
  }

  const mimeType = lookupMimeType(job.downloadFilename) || "application/octet-stream";
  const outputStats = await stat(job.outputPath);
  if (outputStats.size <= 0) {
    await removeFileIfExists(job.inputPath);
    await removeFileIfExists(job.outputPath);
    jobs.delete(job.id);
    return reply.code(500).send({ message: "Converted file is empty. Please try another source format." });
  }

  if (job.kind === "image" || job.kind === "video") {
    const outputBuffer = await readFile(job.outputPath);
    reply
      .header("Content-Type", mimeType)
      .header("Content-Length", String(outputBuffer.length))
      .header("Content-Disposition", `attachment; filename="${job.downloadFilename}"`)
      .send(outputBuffer);

    await removeFileIfExists(job.inputPath);
    await removeFileIfExists(job.outputPath);
    jobs.delete(job.id);
    return;
  }
});

app.post<{ Querystring: { format?: string } }>("/api/convert/image", async (request, reply) => {
  const filePart = await request.file();
  const format = sanitize(String(request.query["format"] ?? "")) as ImageFormat;

  if (!filePart) {
    return reply.code(400).send({ message: "No image file uploaded." });
  }
  if (!IMAGE_FORMATS.includes(format)) {
    return reply.code(400).send({ message: "Unsupported image format." });
  }

  await mkdir(tempDir, { recursive: true });

  const inputPath = createTempPath("image-input", "bin");
  const outputPath = createTempPath("image-output", format);
  const originalBaseName = sanitizeFilenameBase(filePart.filename);
  const downloadFilename = `${originalBaseName}.${format}`;
  const mimeType = lookupMimeType(downloadFilename) || `image/${format}`;

  try {
    await pipeline(filePart.file, createWriteStream(inputPath));
    await convertImage(inputPath, outputPath, format);
    const outputStats = await stat(outputPath);

    reply
      .header("Content-Type", mimeType)
      .header("Content-Length", String(outputStats.size))
      .header("Content-Disposition", `attachment; filename="${downloadFilename}"`)
      .send(createReadStream(outputPath));

    reply.raw.on("finish", async () => {
      await removeFileIfExists(inputPath);
      await removeFileIfExists(outputPath);
    });
  } catch (error) {
    await removeFileIfExists(inputPath);
    await removeFileIfExists(outputPath);
    request.log.error(error, "Image conversion failed");
    return reply.code(500).send({ message: "Image conversion failed." });
  }
});

app.post<{ Querystring: { format?: string } }>("/api/convert/video", async (request, reply) => {
  const filePart = await request.file();
  const format = sanitize(String(request.query["format"] ?? "")) as VideoFormat;

  if (!filePart) {
    return reply.code(400).send({ message: "No video file uploaded." });
  }
  if (!VIDEO_FORMATS.includes(format)) {
    return reply.code(400).send({ message: "Unsupported video format." });
  }

  await mkdir(tempDir, { recursive: true });

  const inputPath = createTempPath("video-input", "bin");
  const outputPath = createTempPath("video-output", format);
  const originalBaseName = sanitizeFilenameBase(filePart.filename);
  const downloadFilename = `${originalBaseName}.${format}`;
  const mimeType = lookupMimeType(downloadFilename) || "application/octet-stream";

  try {
    await pipeline(filePart.file, createWriteStream(inputPath));
    const durationSeconds = await getVideoDurationSeconds(inputPath);
    await convertVideo(inputPath, outputPath, format, durationSeconds);
    const outputStats = await stat(outputPath);

    reply
      .header("Content-Type", mimeType)
      .header("Content-Length", String(outputStats.size))
      .header("Content-Disposition", `attachment; filename="${downloadFilename}"`)
      .send(createReadStream(outputPath));

    reply.raw.on("finish", async () => {
      await removeFileIfExists(inputPath);
      await removeFileIfExists(outputPath);
    });
  } catch (error) {
    await removeFileIfExists(inputPath);
    await removeFileIfExists(outputPath);
    request.log.error(error, "Video conversion failed");
    return reply.code(500).send({ message: "Video conversion failed." });
  }
});

const start = async () => {
  try {
    await app.listen({ port: 4000, host: "0.0.0.0" });
    app.log.info("Fastify server running on port 4000");
  } catch (error) {
    app.log.error(error);
    process.exit(1);
  }
};

start();
