// The shared contract (contract/) against this SDK: constants, validation,
// response classification, backoff, clock, batching. The same vectors are read by
// the other SDKs' tests.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { describe, test } from "node:test";
import { EventBuffer } from "../dist/esm/buffer.js";
import { ClockSync } from "../dist/esm/clock.js";
import { validateConfig } from "../dist/esm/client.js";
import * as contract from "../dist/esm/contract.js";
import { checkEventTime, checkIdentity, encodePayload, EventValidationError, formatTime, isEventId, stampPayload } from "../dist/esm/event.js";
import { classify, STATE_OF, STATUS_TABLE, WITHOUT_A_CODE } from "../dist/esm/transport.js";
import { encodeUlid, UlidFactory } from "../dist/esm/ulid.js";
import { VERSION } from "../dist/esm/version.js";
import { CONTRACT, KEY, makeClient, VECTORS } from "./support.mjs";

const encode = (text) => new TextEncoder().encode(text);
/** The 80 random bits as the 16 five-bit digits encodeUlid takes. */
const digitsOf = (hex) => {
  let value = BigInt("0x" + hex);
  const out = [];
  for (let i = 0; i < 16; i++) {
    out.unshift(Number(value & 31n));
    value >>= 5n;
  }
  return out;
};

const stripAnchors = (regex) => regex.source.replace(/^\^/, "").replace(/\$$/, "");

describe("the constants match the contract", () => {
  test("defaults", () => {
    const d = CONTRACT.defaults;
    const pairs = {
      flush_size: contract.FLUSH_SIZE,
      flush_interval_seconds: contract.FLUSH_INTERVAL_SECONDS,
      max_retries: contract.MAX_RETRIES,
      close_timeout_seconds: contract.CLOSE_TIMEOUT_SECONDS,
      request_timeout_seconds: contract.REQUEST_TIMEOUT_SECONDS,
      max_batch_events: contract.MAX_BATCH_EVENTS,
      max_batch_bytes: contract.MAX_BATCH_BYTES,
      max_payload_bytes: contract.MAX_PAYLOAD_BYTES,
      max_response_bytes: contract.MAX_RESPONSE_BYTES,
      clock_warn_seconds: contract.CLOCK_WARN_SECONDS,
      clock_remeasure_seconds: contract.CLOCK_REMEASURE_SECONDS,
      clock_check_seconds: contract.CLOCK_CHECK_SECONDS,
      clock_check_retry_seconds: contract.CLOCK_CHECK_RETRY_SECONDS,
      clock_too_far_seconds: contract.CLOCK_TOO_FAR_SECONDS,
      clock_max_round_trip_seconds: contract.CLOCK_MAX_ROUND_TRIP_SECONDS,
      plan_probe_seconds: contract.PLAN_PROBE_SECONDS,
      rate_limit_fallback_seconds: contract.RATE_LIMIT_FALLBACK_SECONDS,
      retry_after_max_seconds: contract.RETRY_AFTER_MAX_SECONDS,
      usage_warning_repeat_seconds: contract.USAGE_WARNING_REPEAT_SECONDS,
      unit_creation_delay_seconds: contract.UNIT_CREATION_DELAY_SECONDS,
      unit_creation_min_gap_seconds: contract.UNIT_CREATION_MIN_GAP_SECONDS,
      unit_creation_max_ids: contract.UNIT_CREATION_MAX_IDS,
      unit_creation_max_pending: contract.UNIT_CREATION_MAX_PENDING,
      unit_creation_text_max_chars: contract.UNIT_CREATION_TEXT_MAX_CHARS,
      jitter_low: contract.JITTER_LOW,
      jitter_high: contract.JITTER_HIGH,
    };
    for (const [name, value] of Object.entries(pairs)) {
      assert.equal(d[name], value, name);
    }
    assert.deepEqual(d.backoff_seconds, [...contract.BACKOFF_SECONDS]);
    assert.deepEqual(Object.keys(d).sort(), [...Object.keys(pairs), "backoff_seconds"].sort());
  });

  test("event rules", () => {
    const e = CONTRACT.event;
    assert.equal(e.event_type_pattern, contract.EVENT_TYPE_REGEX.source);
    assert.equal(e.event_id_pattern, contract.EVENT_ID_REGEX.source);
    assert.equal(e.device_id_max_bytes, contract.DEVICE_ID_MAX_BYTES);
    assert.equal(e.max_future_seconds, contract.MAX_FUTURE_SECONDS);
    assert.equal(e.max_past_seconds, contract.MAX_PAST_SECONDS);
    assert.deepEqual(e.reserved_payload_keys, [...contract.RESERVED_PAYLOAD_KEYS]);
    assert.equal(e.session_event_type, contract.SESSION_EVENT_TYPE);
    assert.equal(CONTRACT.key.pattern, contract.KEY_REGEX.source);
    assert.equal(CONTRACT.key.header, contract.KEY_HEADER);
    assert.deepEqual(CONTRACT.endpoints, {
      single: contract.PATH_SINGLE, batch: contract.PATH_BATCH, time: contract.PATH_TIME,
      unit_creations: contract.PATH_UNIT_CREATIONS,
    });
    assert.equal(stripAnchors(contract.EVENT_TYPE_REGEX), stripAnchors(contract.EVENT_TYPE_REGEX));
  });

  test("the status table", () => {
    // The SDK keeps one row per status unless a code changes the action, and derives the
    // state from the action. Behaviour is what must equal the contract, row by row.
    for (const row of CONTRACT.status_table) {
      const body = row.status === 202 ? '{"data":{"accepted":1,"duplicates":0,"rejected":0,"errors":null}}' : JSON.stringify({ error: { code: row.code ?? "X", message: "m" } });
      const got = classify(row.status, {}, encode(body), true, 1);
      assert.deepEqual([got.action, got.state], [row.action, row.state], JSON.stringify(row));
    }
    for (const [status, code, action] of STATUS_TABLE) {
      assert.ok(CONTRACT.status_table.some((row) => row.status === status && row.action === action), `an SDK row the contract does not have: ${status} ${code}`);
    }
    assert.deepEqual(Object.keys(STATE_OF).sort(), Object.keys(CONTRACT.actions).sort());
    assert.deepEqual(CONTRACT.states, ["running", "paused_rate", "paused_plan", "halted", "closed"]);
    assert.deepEqual(CONTRACT.batch_error_codes, { VALIDATION_FAILED: "drop", INTERNAL_ERROR: "drop", QUEUE_FULL: "requeue" });
  });

  test("answers without a code", () => {
    const { note, ...rule } = CONTRACT.answers_without_a_code;
    assert.ok(note);
    assert.deepEqual(rule, {
      from_status: WITHOUT_A_CODE.from,
      to_status: WITHOUT_A_CODE.to,
      except: [...WITHOUT_A_CODE.except],
      action: WITHOUT_A_CODE.action,
      state: STATE_OF[WITHOUT_A_CODE.action],
    });
    for (let status = rule.from_status; status <= rule.to_status; status++) {
      const got = classify(status, {}, encode("<html>"), true, 2);
      assert.equal(got.code, `HTTP_${status}`);
      if (rule.except.includes(status)) {
        // These keep their row of the table, or its action for the status.
        const row = CONTRACT.status_table.find((r) => r.status === status);
        assert.deepEqual([got.action, got.state], [row.action, row.state], String(status));
      } else {
        assert.deepEqual([got.action, got.state], [rule.action, rule.state], String(status));
      }
    }
    for (const status of [rule.from_status - 1, 307]) {
      assert.equal(classify(status, {}, encode('{"error":{"code":"X"}}'), true, 1).action, "halt", "outside the rule");
    }
  });

  test("the package version is the one the user agent and the session event carry", () => {
    assert.equal(VERSION, JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8")).version);
  });
});

describe("validation", () => {
  const NOW = 1_800_000_000_000;

  function check(testCase) {
    const moment = "event_time_offset_seconds" in testCase ? new Date(NOW + testCase.event_time_offset_seconds * 1000) : undefined;
    try {
      checkIdentity(testCase.event_type, testCase.device_id);
      checkEventTime(moment, NOW);
      encodePayload(testCase.payload);
    } catch (err) {
      if (err instanceof EventValidationError) {
        return { ok: false, field: err.field, reason: err.reason };
      }
      throw err;
    }
    return { ok: true };
  }

  test("every vector", () => {
    for (const testCase of VECTORS.validation) {
      assert.deepEqual(check(testCase), testCase.expect, testCase.name);
    }
  });

  test("reserved keys are dropped, not overwritten in place", () => {
    for (const testCase of VECTORS.reserved_payload_keys) {
      assert.deepEqual(JSON.parse(encodePayload(testCase.payload)), testCase.kept, testCase.name);
    }
  });

  test("the stamp", () => {
    for (const testCase of VECTORS.stamp) {
      const stamped = JSON.parse(stampPayload(encodePayload(testCase.payload), testCase.seq, testCase.boot_id));
      assert.deepEqual(stamped, testCase.expect, testCase.name);
    }
  });

  test("NaN, Infinity and values that are not JSON are refused", () => {
    const bad = [{ a: Number.NaN }, { a: Infinity }, { a: -Infinity }, { a: 1n }, { a: new Map() }, { a: new Set([1]) }, { a: { b: [Number.NaN] } }];
    for (const payload of bad) {
      assert.throws(() => encodePayload(payload), EventValidationError, String(Object.keys(payload)));
    }
  });

  test("a payload that is not a plain object is refused", () => {
    for (const payload of [[1], "x", 5, true, new Date(), new Map(), new (class Thing {})()]) {
      assert.throws(() => encodePayload(payload), (err) => err instanceof EventValidationError && err.reason === "invalid_type");
    }
    assert.equal(encodePayload(undefined), "{}");
    assert.equal(encodePayload(null), "{}");
  });

  test("circular and very deep payloads are refused, not crashing", () => {
    const loop = {};
    loop.self = loop;
    assert.throws(() => encodePayload(loop), EventValidationError);
    let deep = {};
    const root = deep;
    for (let i = 0; i < 200_000; i++) {
      deep.x = {};
      deep = deep.x;
    }
    assert.throws(() => encodePayload(root), EventValidationError);
  });

  test("a getter that throws is refused, not crashing", () => {
    const payload = {
      get a() {
        throw new Error("boom");
      },
    };
    assert.throws(() => encodePayload(payload), EventValidationError);
  });

  test("an own __proto__ key stays an ordinary key and the structure is kept", () => {
    const payload = JSON.parse('{"__proto__": {"admin": true}, "ok": 1}');
    assert.deepEqual(JSON.parse(encodePayload(payload)), JSON.parse('{"__proto__": {"admin": true}, "ok": 1}'));
    assert.equal(Object.prototype.admin, undefined);
  });

  test("Dates in a payload become ISO strings and the caller's object is untouched", () => {
    const payload = { when: new Date(0), nested: { a: [1, 2, { b: null }] }, _seq: 9 };
    const text = encodePayload(payload);
    assert.deepEqual(JSON.parse(text), { when: "1970-01-01T00:00:00.000Z", nested: { a: [1, 2, { b: null }] } });
    assert.equal(payload._seq, 9);
  });

  test("an event time that is not a valid Date is refused", () => {
    for (const bad of ["2026-01-01", 1_800_000_000_000, {}]) {
      assert.throws(() => checkEventTime(bad, NOW), (err) => err.reason === "invalid_type");
    }
    assert.throws(() => checkEventTime(new Date("nope"), NOW), (err) => err.reason === "invalid_format");
  });

  test("a lone surrogate in a device id is refused", () => {
    assert.throws(() => checkIdentity("ok", "a\ud800b"), (err) => err.field === "device_id");
    checkIdentity("ok", "emoji \u{1f600}");
  });

  test("the time format is fixed width UTC", () => {
    assert.equal(formatTime(0), "1970-01-01T00:00:00.000Z");
    assert.equal(formatTime(1_800_000_000_123), "2027-01-15T08:00:00.123Z");
  });
});

describe("ULIDs and keys", () => {
  test("encode vectors", () => {
    for (const testCase of VECTORS.ulid.encode) {
      const out = encodeUlid(testCase.time_ms, digitsOf(testCase.randomness_hex));
      if ("expect" in testCase) {
        assert.equal(out, testCase.expect);
      } else {
        assert.ok(out.startsWith(testCase.expect_prefix));
      }
    }
  });

  test("event id shapes", () => {
    for (const good of VECTORS.ulid.valid_ids) {
      assert.ok(isEventId(good), good);
    }
    for (const bad of VECTORS.ulid.invalid_ids) {
      assert.ok(!isEventId(bad), JSON.stringify(bad));
    }
  });

  test("generated ids are valid, unique and ordered", () => {
    const factory = new UlidFactory();
    const ids = Array.from({ length: 5000 }, () => factory.next());
    assert.equal(new Set(ids).size, 5000);
    assert.deepEqual(ids, [...ids].sort());
    for (const id of ids.slice(0, 50)) {
      assert.ok(isEventId(id));
    }
  });

  test("ids stay ordered when the clock steps back", () => {
    const factory = new UlidFactory();
    const first = factory.next(2000);
    const second = factory.next(1000);
    assert.ok(second > first);
  });

  test("keys", () => {
    for (const good of VECTORS.key.valid) {
      validateConfig(good, "https://api.example.test", false);
    }
    for (const bad of VECTORS.key.invalid) {
      assert.throws(
        () => validateConfig(bad, "https://api.example.test", false),
        (err) => err.code === "SDK_CONFIG_INVALID" && (bad.length <= 8 || !err.message.includes(bad)),
        JSON.stringify(bad),
      );
    }
    for (const bad of [undefined, null, 5, Buffer.from("mts_k_" + "0".repeat(32))]) {
      assert.throws(() => validateConfig(bad, "https://api.example.test", false));
    }
  });

  test("endpoints", () => {
    for (const testCase of VECTORS.endpoints.valid) {
      assert.equal(validateConfig(KEY, testCase.url, testCase.insecure)[1], testCase.base, testCase.url);
    }
    for (const testCase of VECTORS.endpoints.invalid) {
      assert.throws(() => validateConfig(KEY, testCase.url, testCase.insecure), (err) => err.code === "SDK_CONFIG_INVALID", testCase.url);
    }
  });

  test("an endpoint with whitespace or an empty query mark is refused", () => {
    for (const url of [" https://api.example.test", "https://api.example.test ", "https://api.example.test?", "https://api.example.test#"]) {
      assert.throws(() => validateConfig(KEY, url, false), undefined, JSON.stringify(url));
    }
  });
});

describe("classification", () => {
  test("every vector", () => {
    for (const testCase of VECTORS.responses) {
      const body = typeof testCase.body === "string" ? testCase.body : JSON.stringify(testCase.body);
      const got = classify(testCase.status, testCase.headers, encode(body), testCase.batch, testCase.count);
      for (const [field, want] of Object.entries(testCase.expect)) {
        switch (field) {
          case "dropped":
            assert.deepEqual(got.dropped.map(([index, code]) => [index, code]), want, testCase.name);
            break;
          case "request_id":
            assert.equal(got.requestId, want, testCase.name);
            break;
          case "retry_after":
            assert.equal(got.retryAfter, want, testCase.name);
            break;
          case "time_offset_ms":
            assert.equal(got.timeOffsetMs, want, testCase.name);
            break;
          case "usage_warning":
            assert.equal(got.usageWarning, want, testCase.name);
            break;
          case "clock_refused":
            assert.equal(got.clockRefused, want, testCase.name);
            break;
          default:
            assert.deepEqual(got[field], want, `${testCase.name}: ${field}`);
        }
      }
    }
  });

  test("every status of the contract table", () => {
    for (const row of CONTRACT.status_table) {
      const body =
        row.status === 202
          ? '{"data":{"accepted":1,"duplicates":0,"rejected":0,"errors":null}}'
          : JSON.stringify({ error: { code: row.code ?? "X", message: "m" } });
      const got = classify(row.status, {}, encode(body), true, 1);
      assert.deepEqual([got.action, got.state], [row.action, row.state], JSON.stringify(row));
    }
  });

  test("a giant error message is cut", () => {
    const body = Buffer.from(`{"error":{"code":"X","message":"${"a".repeat(10_000)}"}}`);
    assert.equal(classify(400, {}, body, true, 1).message.length, 300);
  });

  test("an answer that is not UTF-8 is not read as a decision", () => {
    const got = classify(202, {}, Buffer.from([0x7b, 0xff, 0xfe, 0x7d]), true, 1);
    assert.equal(got.action, "retry");
    assert.equal(got.code, "SDK_UNREADABLE_RESPONSE");
  });

  test("a time offset beyond what the platform accepts is not used", () => {
    for (const offset of [86_400_001, -86_400_001, 1e15, 1.5]) {
      const body = Buffer.from(JSON.stringify({ data: { accepted: true, duplicate: false, time_offset_ms: offset } }));
      assert.equal(classify(202, {}, body, false, 1).timeOffsetMs, null, String(offset));
    }
    const edge = Buffer.from(JSON.stringify({ data: { accepted: true, duplicate: false, time_offset_ms: -86_400_000 } }));
    assert.equal(classify(202, {}, edge, false, 1).timeOffsetMs, -86_400_000);
  });

  test("hostile keys in an answer do not reach the prototype", () => {
    const body = Buffer.from('{"__proto__":{"polluted":1},"data":{"accepted":1,"errors":[{"index":0,"code":"__proto__","message":"x"}]}}');
    const got = classify(202, {}, body, true, 1);
    assert.deepEqual(got.dropped.map(([i, c]) => [i, c]), [[0, "__proto__"]]);
    assert.equal({}.polluted, undefined);
  });
});

describe("backoff, clock, batching", () => {
  test("backoff vectors", () => {
    const client = makeClient();
    for (const testCase of VECTORS.backoff) {
      client._env.random = () => testCase.random;
      assert.ok(Math.abs(client._backoff(testCase.attempt) / 1000 - testCase.expect_seconds) < 1e-9, JSON.stringify(testCase));
    }
  });

  test("clock vectors", () => {
    for (const testCase of VECTORS.clock) {
      const sync = new ClockSync();
      if (testCase.offset_ms !== null) {
        sync.record(testCase.offset_ms, 0);
      }
      assert.ok(Math.abs(sync.appliedMs() / 1000 - testCase.applied_seconds) < 1e-9, testCase.name);
    }
  });

  test("the clock is measured again after an hour", () => {
    const sync = new ClockSync();
    assert.ok(sync.needsProbe(0));
    sync.record(0, 100_000);
    assert.ok(!sync.needsProbe(100_000 + 3_599_000));
    assert.ok(sync.needsProbe(100_000 + 3_600_000));
  });

  test("batching vectors", () => {
    for (const testCase of VECTORS.batching) {
      const buffer = new EventBuffer(10_000, 2 ** 30);
      const items = testCase.sizes.map((size) => ({ size }));
      for (const item of items) {
        buffer.append(item);
      }
      const got = [];
      while (buffer.length > 0) {
        got.push(buffer.take(testCase.max_events, testCase.max_bytes).map((e) => items.indexOf(e)));
      }
      assert.deepEqual(got, testCase.expect, testCase.name);
    }
  });
});
