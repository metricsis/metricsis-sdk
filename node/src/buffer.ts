// The bounded in-memory buffer.
//
// Overflow policy is drop-oldest with a counter: for telemetry the newest reading
// supersedes the oldest, and a loss is counted, never silent.

import type { BufferedEvent } from "./event.js";

export class EventBuffer {
  private items: BufferedEvent[] = [];
  private head = 0;
  private bytes = 0;

  constructor(
    private readonly maxEvents: number,
    private readonly maxBytes: number,
  ) {}

  get length(): number {
    return this.items.length - this.head;
  }

  get sizeBytes(): number {
    return this.bytes;
  }

  clear(): void {
    this.items = [];
    this.head = 0;
    this.bytes = 0;
  }

  /** The events in order, oldest first, without removing them. */
  snapshot(): BufferedEvent[] {
    return this.items.slice(this.head);
  }

  /** Adds an event at the tail; returns how many old events were dropped. */
  append(event: BufferedEvent): number {
    this.items.push(event);
    this.bytes += event.size;
    return this.trim();
  }

  /** Returns events to the head, keeping their order. Returns how many events the
   * cap pushed out (the oldest, which are these or older). */
  pushFront(events: readonly BufferedEvent[]): number {
    if (events.length === 0) {
      return 0;
    }
    this.items = events.concat(this.items.slice(this.head));
    this.head = 0;
    for (const event of events) {
      this.bytes += event.size;
    }
    return this.trim();
  }

  /** Removes up to `maxEvents` events from the head whose serialized size fits
   * `maxBytes` (always at least one, so an oversized event is decided by the
   * server instead of blocking the queue). */
  take(maxEvents: number, maxBytes: number): BufferedEvent[] {
    const out: BufferedEvent[] = [];
    let total = 0;
    while (this.head < this.items.length && out.length < maxEvents) {
      const next = this.items[this.head];
      if (next === undefined) {
        break;
      }
      // Each event costs its own size plus one separating comma; the envelope is
      // covered by the guard band below the server's limit.
      if (out.length > 0 && total + next.size + 1 > maxBytes) {
        break;
      }
      this.head++;
      this.bytes -= next.size;
      total += next.size + 1;
      out.push(next);
    }
    this.compact();
    return out;
  }

  private trim(): number {
    let dropped = 0;
    while (this.length > 0 && (this.length > this.maxEvents || this.bytes > this.maxBytes)) {
      const old = this.items[this.head];
      this.head++;
      this.bytes -= old === undefined ? 0 : old.size;
      dropped++;
    }
    this.compact();
    return dropped;
  }

  // Keeps taking from the head cheap: the array is shifted only when the dead
  // prefix is large.
  private compact(): void {
    if (this.head > 1024 && this.head * 2 > this.items.length) {
      this.items = this.items.slice(this.head);
      this.head = 0;
    }
  }
}
