// The spill file: newline-delimited JSON, written only when a flush could not
// deliver, replayed when the next client starts.
//
// A cron job that ran while the API was unreachable still delivers: its undelivered
// events are on disk, and the next run sends them (with their original ids, so the
// platform's 24 hour deduplication answers a repeat as a duplicate). The file holds
// event data and never the API key.
//
// The file belongs to the key that wrote it. Its first line is a mark, a
// hash of the key; a client with another key neither replays the file (that would
// send one project's events into another) nor overwrites it (that would lose them).
// The default path is one file per key, so two keys in one folder never meet; an
// explicit path two keys share gets the first key's file and memory only for the
// second. A file without a mark (written before the mark existed) is treated the
// same way: whose it is cannot be proved.
//
// The file is rewritten as a whole through a temporary file and a rename, so a
// reader sees the old content or the new content, never half of either. When it
// would exceed the cap the oldest events are left out (drop-oldest, counted).

import * as fs from "node:fs";
import * as path from "node:path";
import { createHash, randomBytes } from "node:crypto";
import { EVENT_ID_REGEX, MAX_PAYLOAD_BYTES } from "./contract.js";
import { BufferedEvent, checkIdentity, EventValidationError } from "./event.js";

/** Where the file was before it carried a key mark; only warned about, never read. */
export const LEGACY_SPILL_PATH = path.join(".metricsis", "queue.ndjson");
export const DEFAULT_SPILL_MAX_BYTES = 10 * 1024 * 1024;

const FORMAT_VERSION = 1;
// The mark line is short; reading this much of the head always holds it whole.
const HEAD_BYTES = 256;
const MARK_REGEX = /^[0-9a-f]{32}$/;

/** The key's mark: a domain-separated SHA-256 of it, cut to 128 bits. It tells two
 * keys apart and cannot be turned back into the key. */
export function keyMark(apiKey: string): string {
  return createHash("sha256").update("metricsis-node-spill\u0000").update(apiKey).digest("hex").slice(0, 32);
}

/** The default spill file of a key: one per key under `.metricsis/`. */
export function defaultSpillPath(mark: string): string {
  return path.join(".metricsis", `queue-${mark.slice(0, 16)}.ndjson`);
}

function markLine(mark: string): string {
  return `{"v":${FORMAT_VERSION},"spill_key":"${mark}"}\n`;
}

// The mark the head names, or null when the head is not a mark line.
function readMark(head: string): string | null {
  const end = head.indexOf("\n");
  if (end < 0) {
    return null;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(head.slice(0, end));
  } catch {
    return null;
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    return null;
  }
  const { v, spill_key: mark } = parsed as Record<string, unknown>;
  return v === FORMAT_VERSION && typeof mark === "string" && MARK_REGEX.test(mark) ? mark : null;
}

/** The file on the path belongs to another key (or carries no mark): this client
 * must not write over it or remove it. */
export class ForeignSpillError extends Error {
  constructor() {
    super("the spill file belongs to another API key");
    this.name = "ForeignSpillError";
  }
}

export interface LoadResult {
  events: BufferedEvent[];
  /** Lines that were not a valid event (a torn tail, a corrupt line, a bad field). */
  skipped: number;
  /** The file was not read at all: not ours to trust (owner or permissions). */
  refused: boolean;
  /** The file belongs to another key, or carries no mark: not read, and never
   * written over by this client. */
  foreign: boolean;
}

function lineOf(event: BufferedEvent): string {
  return (
    `{"v":${FORMAT_VERSION},"id":"${event.eventId}","type":"${event.eventType}","device":${event.deviceJson},` +
    `"ts":${event.timeMs},"payload":${event.payloadJson}}\n`
  );
}

function parseLine(text: string): BufferedEvent | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return null;
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    return null;
  }
  const record = parsed as Record<string, unknown>;
  const { v, id, type, device, ts, payload } = record;
  if (v !== FORMAT_VERSION || typeof id !== "string" || !EVENT_ID_REGEX.test(id)) {
    return null;
  }
  if (typeof ts !== "number" || !Number.isSafeInteger(ts) || ts < 0 || ts > 8.64e15) {
    return null;
  }
  if (typeof payload !== "object" || payload === null || Array.isArray(payload)) {
    return null;
  }
  try {
    checkIdentity(type, device);
  } catch (err) {
    if (err instanceof EventValidationError) {
      return null;
    }
    throw err;
  }
  const payloadJson = JSON.stringify(payload);
  if (Buffer.byteLength(payloadJson) > MAX_PAYLOAD_BYTES) {
    return null;
  }
  return new BufferedEvent(id, type as string, device as string, ts, payloadJson);
}

export class SpillFile {
  readonly path: string;
  private ensured = false;

  constructor(
    spillPath: string,
    private readonly maxBytes: number,
    private readonly mark: string,
  ) {
    // Resolved once: a later chdir must not move the queue.
    this.path = path.resolve(spillPath);
  }

  /** Reads the file, if there is one. Never throws: a queue that cannot be read is
   * reported through the result, and the client carries on without it. */
  load(): LoadResult {
    const result: LoadResult = { events: [], skipped: 0, refused: false, foreign: false };
    let fd: number;
    try {
      // No following of a symbolic link: the queue is a file this client wrote.
      fd = fs.openSync(this.path, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW);
    } catch (err) {
      const code = typeof err === "object" && err !== null ? (err as { code?: unknown }).code : undefined;
      if (code === "ENOENT" || code === "ENOTDIR") {
        return result; // no file, so nothing to replay
      }
      result.refused = true;
      return result;
    }
    try {
      const info = fs.fstatSync(fd);
      const owner = typeof process.getuid === "function" ? process.getuid() : info.uid;
      // Whoever can write this file can put events into the project: a file that is
      // not ours, or that others may write, is not replayed.
      const posix = process.platform !== "win32"; // Windows reports no meaningful owner or mode bits
      if (!info.isFile() || (posix && (info.uid !== owner || (info.mode & 0o022) !== 0))) {
        result.refused = true;
        return result;
      }
      if (info.size === 0) {
        return result; // nothing in it, so nothing to replay and nothing to lose
      }
      // The mark is read from the head on its own: a file over the cap is read from
      // its end, which would cut the mark off.
      const head = Buffer.alloc(Math.min(info.size, HEAD_BYTES));
      const headRead = head.length > 0 ? fs.readSync(fd, head, 0, head.length, 0) : 0;
      const headText = head.subarray(0, headRead).toString("utf8");
      if (readMark(headText) !== this.mark) {
        result.foreign = true;
        return result;
      }
      const markBytes = head.subarray(0, headRead).indexOf(0x0a) + 1; // the mark's own line, as written
      const body = info.size - markBytes;
      const length = Math.min(body, this.maxBytes);
      const data = Buffer.alloc(length);
      let read = 0;
      while (read < length) {
        const got = fs.readSync(fd, data, read, length - read, info.size - length + read);
        if (got === 0) {
          break;
        }
        read += got;
      }
      let text = data.subarray(0, read).toString("utf8");
      if (body > length) {
        // Only the newest part was read: the first line is a fragment.
        const cut = text.indexOf("\n");
        text = cut < 0 ? "" : text.slice(cut + 1);
        result.skipped++;
      }
      const lines = text.split("\n");
      const tail = lines.pop(); // text after the last newline: empty, or a torn write
      if (tail !== undefined && tail !== "") {
        result.skipped++;
      }
      for (const line of lines) {
        if (line === "") {
          continue;
        }
        const event = parseLine(line);
        if (event === null) {
          result.skipped++;
        } else {
          result.events.push(event);
        }
      }
    } catch {
      result.refused = true;
    } finally {
      fs.closeSync(fd);
    }
    return result;
  }

  /** Replaces the file with `events`, oldest dropped first if they do not fit the
   * cap. Returns how many events were written and how many the cap left out. */
  async save(events: readonly BufferedEvent[]): Promise<{ written: number; dropped: number }> {
    // The mark counts against the cap: the file, not just its events, stays under it.
    const markBytes = Buffer.byteLength(markLine(this.mark));
    // An event that alone is over the cap can never be kept, so it is left out
    // before the oldest are dropped. Dropping from the front until the rest fit
    // used to take every event with it when the oversized one was the newest.
    const candidates = events
      .map(lineOf)
      .map((line) => ({ line, size: Buffer.byteLength(line) }))
      .filter((c) => markBytes + c.size <= this.maxBytes);
    let total = markBytes + candidates.reduce((sum, c) => sum + c.size, 0);
    let first = 0;
    while (first < candidates.length && total > this.maxBytes) {
      total -= candidates[first]?.size ?? 0;
      first++;
    }
    const kept = candidates.slice(first).map((c) => c.line);
    const dropped = events.length - kept.length;
    if (kept.length === 0) {
      await this.clear();
      return { written: 0, dropped };
    }
    if (!this.ensured) {
      await fs.promises.mkdir(path.dirname(this.path), { recursive: true, mode: 0o700 });
      this.ensured = true;
    }
    const temporary = `${this.path}.${process.pid}.${randomBytes(4).toString("hex")}.tmp`;
    let handle: fs.promises.FileHandle | undefined;
    try {
      // 'wx': never write through a file or link that is already there.
      handle = await fs.promises.open(temporary, "wx", 0o600);
      await handle.writeFile(markLine(this.mark) + kept.join(""), "utf8");
      await handle.sync();
      await handle.close();
      handle = undefined;
      // Checked again here, not only at start: a client with another key may have
      // written the path since. A narrow window between the check and the rename
      // remains; two processes on one path is unsupported (README).
      await this.#assertOwned();
      await fs.promises.rename(temporary, this.path);
    } catch (err) {
      if (handle !== undefined) {
        await handle.close().catch(() => undefined);
      }
      await fs.promises.unlink(temporary).catch(() => undefined);
      throw err;
    }
    return { written: kept.length, dropped };
  }

  // Throws ForeignSpillError unless the path is free or holds this key's mark. A
  // file that cannot be opened or read is not assumed to be ours (fail closed).
  async #assertOwned(): Promise<void> {
    let handle: fs.promises.FileHandle;
    try {
      handle = await fs.promises.open(this.path, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW);
    } catch (err) {
      const code = typeof err === "object" && err !== null ? (err as { code?: unknown }).code : undefined;
      if (code === "ENOENT") {
        return;
      }
      throw new ForeignSpillError();
    }
    try {
      const head = Buffer.alloc(HEAD_BYTES);
      const { bytesRead } = await handle.read(head, 0, HEAD_BYTES, 0);
      if (bytesRead === 0) {
        return; // an empty file holds nothing to lose
      }
      if (readMark(head.subarray(0, bytesRead).toString("utf8")) !== this.mark) {
        throw new ForeignSpillError();
      }
    } catch (err) {
      throw err instanceof ForeignSpillError ? err : new ForeignSpillError();
    } finally {
      await handle.close().catch(() => undefined);
    }
  }

  /** Removes the file: its events were delivered. A missing file is fine. */
  async clear(): Promise<void> {
    await this.#assertOwned();
    try {
      await fs.promises.unlink(this.path);
    } catch (err) {
      if (typeof err !== "object" || err === null || (err as { code?: unknown }).code !== "ENOENT") {
        throw err;
      }
    }
  }
}
