// ULID minting for the client's own event ids.
//
// The id is minted when the event is created and sent unchanged on every retry,
// which is what lets the server answer a repeat as a duplicate instead of storing
// the event twice (API reference section 8).

import { randomBytes } from "node:crypto";

const ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const MAX_TIME_MS = (1n << 48n) - 1n;
const MAX_RANDOM = (1n << 80n) - 1n;

/** Encodes a 48-bit millisecond time and 80 random bits as 26 characters. */
export function encodeUlid(timeMs: bigint, randomness: bigint): string {
  if (timeMs < 0n || timeMs > MAX_TIME_MS) {
    throw new RangeError("ULID time out of range");
  }
  if (randomness < 0n || randomness > MAX_RANDOM) {
    throw new RangeError("ULID randomness out of range");
  }
  let value = (timeMs << 80n) | randomness;
  const chars: string[] = [];
  for (let i = 0; i < 26; i++) {
    chars.push(ALPHABET.charAt(Number(value & 31n)));
    value >>= 5n;
  }
  return chars.reverse().join("");
}

function randomPart(): bigint {
  return BigInt("0x" + randomBytes(10).toString("hex"));
}

/** Monotonic within a process: two ids minted in the same millisecond still sort
 * in the order they were minted. */
export class UlidFactory {
  private lastMs = -1n;
  private lastRandom = 0n;

  next(nowMs: number = Date.now()): string {
    let ms = BigInt(Math.trunc(nowMs));
    if (ms <= this.lastMs) {
      // Same millisecond (or the clock stepped back): count up from the last
      // random part so the order holds.
      ms = this.lastMs;
      this.lastRandom += 1n;
      if (this.lastRandom > MAX_RANDOM) {
        ms += 1n;
        this.lastRandom = randomPart();
      }
    } else {
      this.lastRandom = randomPart();
    }
    this.lastMs = ms;
    return encodeUlid(ms, this.lastRandom);
  }
}
