// ULID minting for the client's own event ids.
//
// The id is minted when the event is created and sent unchanged on every retry,
// which is what lets the server answer a repeat as a duplicate instead of storing
// the event twice (API reference section 8). No BigInt: older browsers lack it, and
// 48 bits of time fit a double exactly.

const ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/** Encodes a 48-bit millisecond time (a whole number, up to 2^48 - 1) and 16 random
 * digits (5 bits each, 80 bits in all) as 26 characters. */
export function encodeUlid(timeMs: number, randomDigits: readonly number[]): string {
  let time = "";
  let rest = timeMs;
  for (let i = 0; i < 10; i++) {
    time = ALPHABET.charAt(rest % 32) + time;
    rest = Math.floor(rest / 32);
  }
  return time + randomDigits.map((d) => ALPHABET.charAt(d)).join("");
}

function randomDigits(): number[] {
  // crypto is in every browser that has fetch and in Node 19 and later. Without it
  // an id would be guessable, and the platform's dedup key is built from it.
  const bytes = new Uint8Array(16);
  globalThis.crypto.getRandomValues(bytes);
  return Array.from(bytes, (b) => b & 31);
}

/** Monotonic within a client: two ids minted in the same millisecond still sort in
 * the order they were minted. */
export class UlidFactory {
  private lastMs = -1;
  private digits: number[] = [];

  next(nowMs: number = Date.now()): string {
    let ms = Math.trunc(nowMs);
    if (ms <= this.lastMs) {
      // Same millisecond (or the clock stepped back): count up from the last
      // random part so the order holds.
      ms = this.lastMs;
      let i = 15;
      while (i >= 0 && this.digits[i] === 31) {
        this.digits[i] = 0;
        i--;
      }
      if (i >= 0) {
        this.digits[i] = (this.digits[i] ?? 0) + 1;
      } else {
        ms += 1;
        this.digits = randomDigits();
      }
    } else {
      this.digits = randomDigits();
    }
    this.lastMs = ms;
    return encodeUlid(ms, this.digits);
  }
}
