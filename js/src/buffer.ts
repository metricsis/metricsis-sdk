// The bounded in-memory buffer.
//
// Overflow policy is drop-oldest with a counter: for telemetry the newest reading
// supersedes the oldest, and a loss is counted, never silent.

import type { BufferedEvent } from "./event.js";

export class EventBuffer {
  private items: BufferedEvent[] = [];
  private bytes = 0;

  constructor(
    private readonly maxEvents: number,
    private readonly maxBytes: number,
  ) {}

  get length(): number {
    return this.items.length;
  }

  get sizeBytes(): number {
    return this.bytes;
  }

  clear(): void {
    this.items = [];
    this.bytes = 0;
  }

  /** The events in order, oldest first, without removing them. */
  snapshot(): BufferedEvent[] {
    return this.items.slice();
  }

  /** Adds an event at the tail; returns how many old events were dropped. */
  append(event: BufferedEvent): number {
    return this.pushFront([], [event]);
  }

  /** Returns events to the head, keeping their order. Returns how many events the
   * cap pushed out (the oldest, which are these or older). */
  pushFront(events: readonly BufferedEvent[], tail: readonly BufferedEvent[] = []): number {
    this.items = events.concat(this.items, tail);
    for (const event of events.concat(tail)) {
      this.bytes += event.size;
    }
    let dropped = 0;
    while (dropped < this.items.length && (this.items.length - dropped > this.maxEvents || this.bytes > this.maxBytes)) {
      this.bytes -= this.items[dropped]?.size ?? 0;
      dropped++;
    }
    this.items.splice(0, dropped);
    return dropped;
  }

  /** Removes up to `maxEvents` events from the head whose serialized size fits
   * `maxBytes` (always at least one, so an oversized event is decided by the
   * server instead of blocking the queue). */
  take(maxEvents: number, maxBytes: number): BufferedEvent[] {
    let count = 0;
    let total = 0;
    for (const event of this.items) {
      // Each event costs its own size plus one separating comma; the envelope is
      // covered by the guard band below the server's limit.
      if (count >= maxEvents || (count > 0 && total + event.size + 1 > maxBytes)) {
        break;
      }
      total += event.size + 1;
      count++;
    }
    for (const event of this.items.slice(0, count)) {
      this.bytes -= event.size;
    }
    return this.items.splice(0, count);
  }
}
