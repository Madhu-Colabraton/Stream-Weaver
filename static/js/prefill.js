// Prefill RNG and sampling helpers extracted from app.js

const PREFILL_GLOBAL_SCOPE =
  typeof globalThis === "object" && globalThis !== null
    ? globalThis
    : typeof window !== "undefined"
      ? window
      : {};

const PREFILL_DEPENDENCIES = {
  getSeedBase: () => 0,
  setSeedBase: () => {},
  validators: {},
};

const SAMPLE_TEMPORAL_LITERALS = Object.freeze({
  date: "2024-01-01",
  time: "12:34:56",
  timeMillis: "12:34:56.789",
  timeMicros: "12:34:56.789123",
  dateTime: "2024-01-01T12:34:56Z",
  dateTimeMillis: "2024-01-01T12:34:56.789Z",
  dateTimeMicros: "2024-01-01T12:34:56.789123Z",
  dateTimeNanos: "2024-01-01T12:34:56.789123456Z",
});

const SAMPLE_TEMPORAL_NUMBERS = Object.freeze({
  date: 19723,
  timeMillis: 45296789,
  timeMicros: 45296789123,
  timestampMillis: 1704112496789,
  timestampMicros: 1704112496789123,
  timestampNanos: 1704112496789123456,
});

const SAMPLE_FORMAT_VALUES = Object.freeze({
  hostname: "example.com",
  ipv4: "192.0.2.1",
  ipv6: "2001:db8::1",
});

function temporalStringForFormat(fmt) {
  switch (fmt) {
    case "date":
      return SAMPLE_TEMPORAL_LITERALS.date;
    case "time":
      return SAMPLE_TEMPORAL_LITERALS.time;
    case "date-time":
    case "datetime":
      return SAMPLE_TEMPORAL_LITERALS.dateTime;
    default:
      return null;
  }
}

function temporalStringForLogicalType(logicalType) {
  switch (logicalType) {
    case "date":
      return SAMPLE_TEMPORAL_LITERALS.date;
    case "time-millis":
      return SAMPLE_TEMPORAL_LITERALS.timeMillis;
    case "time-micros":
      return SAMPLE_TEMPORAL_LITERALS.timeMicros;
    case "timestamp-millis":
    case "local-timestamp-millis":
      return SAMPLE_TEMPORAL_LITERALS.dateTimeMillis;
    case "timestamp-micros":
    case "local-timestamp-micros":
      return SAMPLE_TEMPORAL_LITERALS.dateTimeMicros;
    case "timestamp-nanos":
    case "local-timestamp-nanos":
      return SAMPLE_TEMPORAL_LITERALS.dateTimeNanos;
    default:
      return null;
  }
}

function sampleTemporalStringLiteral(fmt, logicalType) {
  return temporalStringForFormat(fmt) ?? temporalStringForLogicalType(logicalType);
}

function sampleTemporalNumber(logicalType) {
  switch (logicalType) {
    case "date":
      return SAMPLE_TEMPORAL_NUMBERS.date;
    case "time-millis":
      return SAMPLE_TEMPORAL_NUMBERS.timeMillis;
    case "time-micros":
      return SAMPLE_TEMPORAL_NUMBERS.timeMicros;
    case "timestamp-millis":
    case "local-timestamp-millis":
      return SAMPLE_TEMPORAL_NUMBERS.timestampMillis;
    case "timestamp-micros":
    case "local-timestamp-micros":
      return SAMPLE_TEMPORAL_NUMBERS.timestampMicros;
    case "timestamp-nanos":
    case "local-timestamp-nanos":
      return SAMPLE_TEMPORAL_NUMBERS.timestampNanos;
    default:
      return null;
  }
}

function repeatSequence(chars, targetLength) {
  const length = Math.max(0, Math.trunc(Number(targetLength) || 0));
  if (length === 0) return "";
  const base = String(chars || "x");
  const source = base.length > 0 ? base : "x";
  const repeats = Math.ceil(length / source.length);
  return source.repeat(repeats).slice(0, length);
}

function sanitizePatternKey(pattern) {
  if (typeof pattern !== "string" || pattern === "") return "sample_key";
  if (pattern === "^.*$") return "sample_key";
  const trimmed = pattern.replace(/^[\^]+/, "").replace(/[\$]+$/, "");
  return trimmed || "sample_key";
}

function bytesToHexString(bytes) {
  if (!bytes) return "";
  const iterable = Array.isArray(bytes)
    ? bytes
    : typeof Buffer !== "undefined" && Buffer.isBuffer && Buffer.isBuffer(bytes)
      ? Array.from(bytes.values())
      : bytes instanceof ArrayBuffer
        ? Array.from(new Uint8Array(bytes).values())
        : ArrayBuffer.isView && ArrayBuffer.isView(bytes)
          ? Array.from(
              new Uint8Array(
                bytes.buffer,
                bytes.byteOffset,
                bytes.byteLength,
              ).values(),
            )
          : Array.from(bytes);
  if (!iterable || iterable.length === 0) return "";
  return iterable
    .map((b) => {
      const n = Number(b) & 0xff;
      return n.toString(16).padStart(2, "0").toUpperCase();
    })
    .join(" ");
}

function zeroFilledHexString(byteCount) {
  const count = Number(byteCount);
  if (Number.isFinite(count)) {
    if (count <= 0) return "";
    const rounded = Math.trunc(count);
    return Array.from({ length: rounded }, () => "00").join(" ");
  }
  return "00 00 00 00";
}

function randomHexString(byteCount, rnd) {
  const count = Number(byteCount);
  if (!Number.isFinite(count) || count <= 0) return "";
  const generator = typeof rnd === "function" ? rnd : Math.random;
  const bytes = randomByteArray(Math.trunc(count), generator);
  return bytesToHexString(bytes);
}

function resolvePrefillValidator(name) {
  if (
    PREFILL_DEPENDENCIES.validators &&
    typeof PREFILL_DEPENDENCIES.validators[name] === "function"
  ) {
    return PREFILL_DEPENDENCIES.validators[name];
  }
  if (
    PREFILL_GLOBAL_SCOPE &&
    typeof PREFILL_GLOBAL_SCOPE[name] === "function"
  ) {
    return PREFILL_GLOBAL_SCOPE[name];
  }
  return null;
}

function invokePrefillValidator(name, ...args) {
  const validator = resolvePrefillValidator(name);
  if (typeof validator === "function") {
    try {
      return validator(...args);
    } catch (err) {
      return { ok: false, error: err };
    }
  }
  return { ok: true };
}

function validatePrefillCandidate(value, spec) {
  const result = invokePrefillValidator(
    "validateValueAgainstSpec",
    value,
    spec,
  );
  if (
    result &&
    typeof result === "object" &&
    Object.prototype.hasOwnProperty.call(result, "ok")
  ) {
    return result;
  }
  if (result === true) {
    return { ok: true };
  }
  if (result === false) {
    return { ok: false };
  }
  return { ok: true };
}

function initializePrefillModule(options) {
  const opts = options && typeof options === "object" ? options : {};
  if (typeof opts.getSeedBase === "function") {
    PREFILL_DEPENDENCIES.getSeedBase = opts.getSeedBase;
  }
  if (typeof opts.setSeedBase === "function") {
    PREFILL_DEPENDENCIES.setSeedBase = opts.setSeedBase;
  }
  const validatorSources = {};
  if (opts.validators && typeof opts.validators === "object") {
    Object.assign(validatorSources, opts.validators);
  }
  if (typeof opts.validateValueAgainstSpec === "function") {
    validatorSources.validateValueAgainstSpec = opts.validateValueAgainstSpec;
  }
  for (const [name, fn] of Object.entries(validatorSources)) {
    if (typeof fn === "function") {
      if (!PREFILL_DEPENDENCIES.validators) {
        PREFILL_DEPENDENCIES.validators = {};
      }
      PREFILL_DEPENDENCIES.validators[name] = fn;
    }
  }
  return {
    getSeedBase: PREFILL_DEPENDENCIES.getSeedBase,
    setSeedBase: PREFILL_DEPENDENCIES.setSeedBase,
    validators: Object.assign({}, PREFILL_DEPENDENCIES.validators),
  };
}

function encodeDurationToHex(months, days, milliseconds) {
  const buffer = new ArrayBuffer(12);
  const view = new DataView(buffer);
  view.setInt32(0, Math.trunc(months) || 0, true);
  view.setInt32(4, Math.trunc(days) || 0, true);
  view.setInt32(8, Math.trunc(milliseconds) || 0, true);
  return bytesToHexString(new Uint8Array(buffer));
}

function sampleDurationHexString(rnd, byteLength) {
  const generator = typeof rnd === "function" ? rnd : Math.random;
  const size = Number.isFinite(byteLength) ? Number(byteLength) : 12;
  if (!Number.isFinite(size) || size <= 0) {
    return "";
  }
  if (size !== 12) {
    return zeroFilledHexString(size);
  }
  const months = 6 + Math.floor(generator() * 48); // 6–53 months
  const days = 3 + Math.floor(generator() * 28); // 3–30 days
  const millisBase = 3600000; // one hour
  const millisRange = 604800000; // up to seven days
  const millis = millisBase + Math.floor(generator() * millisRange);
  return encodeDurationToHex(months, days, millis);
}

function randomByteArray(len, rnd) {
  const out = new Array(Math.max(0, len));
  for (let i = 0; i < out.length; i += 1) {
    out[i] = Math.floor(rnd() * 256) & 0xff;
  }
  return out;
}

function unitRandom(rnd) {
  const generator = typeof rnd === "function" ? rnd : Math.random;
  let primary = Number(generator());
  if (!Number.isFinite(primary)) {
    primary = Math.random();
  }
  primary = primary % 1;
  if (primary < 0) {
    primary += 1;
  }
  if (typeof rnd === "function") {
    const secondaryRaw = Number(rnd());
    if (Number.isFinite(secondaryRaw)) {
      let secondary = secondaryRaw % 1;
      if (secondary < 0) {
        secondary += 1;
      }
      primary = (primary + secondary) % 1;
    }
  }
  if (
    PREFILL_DEPENDENCIES &&
    typeof PREFILL_DEPENDENCIES.getSeedBase === "function"
  ) {
    const base = Number(PREFILL_DEPENDENCIES.getSeedBase());
    if (Number.isFinite(base)) {
      const offset = ((base >>> 0) % 997) / 997;
      primary = (primary + offset) % 1;
    }
  }
  return primary;
}

// ---------- Deterministic RNG ----------
function hashString(s, initialSeed) {
  const base = Number.isFinite(initialSeed) ? initialSeed : 2166136261;
  let h = base >>> 0;
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return h >>> 0;
}

function computeDynamicSeedBase(schema) {
  const timestampSeed = Date.now();
  let schemaSignature = "";
  if (schema !== undefined) {
    try {
      schemaSignature = JSON.stringify(schema) || "";
    } catch {
      schemaSignature = "";
    }
  }
  const combined = `${schemaSignature}::${timestampSeed}`;
  return hashString(combined, timestampSeed);
}
function normalizeSeedBase(value) {
  const seed = Number(value);
  if (Number.isFinite(seed)) {
    return seed >>> 0;
  }
  return 0;
}

function rngFor(path) {
  const baseSeed = normalizeSeedBase(PREFILL_DEPENDENCIES.getSeedBase());
  let seed = (baseSeed ^ hashString(path)) >>> 0;
  return () => {
    seed ^= seed << 13;
    seed ^= seed >>> 17;
    seed ^= seed << 5;
    return (seed >>> 0) / 0xffffffff;
  };
}

function getRegenerateHitCount(context) {
  if (!context || typeof context !== "object") {
    return 0;
  }
  const source = Object.prototype.hasOwnProperty.call(
    context,
    "regenerateHitCount",
  )
    ? context.regenerateHitCount
    : context.regenerateHits;
  const value = Number(source);
  if (!Number.isFinite(value) || value <= 0) {
    return 0;
  }
  return Math.max(0, Math.trunc(value));
}

function isRegenerateContext(context) {
  if (!context || typeof context !== "object") {
    return false;
  }
  const reason = context.renderReason || context.reason;
  if (typeof reason === "string") {
    return reason.trim().toLowerCase() === "regenerate";
  }
  if (context.preferRandomNumericDefaults === true) {
    return true;
  }
  if (context.skipSchemaDefaults === true) {
    return true;
  }
  return getRegenerateHitCount(context) > 0;
}

function rotationIndexForList(length, context, path = "") {
  if (!Number.isFinite(length) || length <= 0) {
    return 0;
  }
  const hits = getRegenerateHitCount(context);
  if (!hits) {
    return 0;
  }
  const baseIndex = hits % length;
  if (!path) {
    return baseIndex;
  }
  const offset = Math.abs(hashString(String(path))) % length;
  return (baseIndex + offset) % length;
}

function isZeroLikeString(value) {
  if (typeof value !== "string") {
    return false;
  }
  const trimmed = value.trim();
  if (!trimmed) {
    return false;
  }
  const normalized = trimmed.replace(/[_\s]+/g, "");
  if (!normalized) {
    return false;
  }
  const numeric = Number(normalized);
  if (Number.isFinite(numeric)) {
    return Math.abs(numeric) === 0;
  }
  return /^[+-]?0+(?:\.0+)?(?:e[+-]?0+)?$/i.test(normalized);
}

function isZeroHexString(value) {
  if (typeof value !== "string") {
    return false;
  }
  const normalized = value.replace(/[^0-9a-fA-F]/g, "");
  if (!normalized) {
    return false;
  }
  return /^[0]+$/.test(normalized);
}

// Parse possibly-string numbers; return undefined if not finite.
function num(v) {
  const n = Number(v);
  return Number.isFinite(n) ? n : undefined;
}

function logicalDurationByteLength(spec, logicalType) {
  const lt = (logicalType || "").toLowerCase();
  if (lt !== "duration") return undefined;
  const candidate =
    spec && Object.prototype.hasOwnProperty.call(spec, "logicalSize")
      ? num(spec.logicalSize)
      : undefined;
  if (Number.isFinite(candidate) && candidate >= 0) {
    return Math.trunc(candidate);
  }
  const sizeFacet =
    spec && Object.prototype.hasOwnProperty.call(spec, "size")
      ? num(spec.size)
      : undefined;
  if (Number.isFinite(sizeFacet) && sizeFacet >= 0) {
    return Math.trunc(sizeFacet);
  }
  return 12;
}

function isNullLiteral(value) {
  return typeof value === "string" && value.trim().toLowerCase() === "null";
}

function generateUUIDv4(rnd) {
  return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
    const r = Math.floor(rnd() * 16);
    const v = c === "x" ? r : (r & 0x3) | 0x8;
    return v.toString(16);
  });
}

const ULID_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";

function generateULID(rnd) {
  const alphabet = ULID_ALPHABET;
  const alphabetLength = alphabet.length;

  const encodeTime = (time, length) => {
    let remaining = Math.max(0, Math.trunc(time));
    const chars = Array(length);
    for (let i = length - 1; i >= 0; i -= 1) {
      chars[i] = alphabet[remaining % alphabetLength];
      remaining = Math.floor(remaining / alphabetLength);
    }
    return chars.join("");
  };

  const encodeRandom = (length) => {
    let out = "";
    for (let i = 0; i < length; i += 1) {
      const index = Math.floor(rnd() * alphabetLength);
      out += alphabet[index];
    }
    return out;
  };

  const timestampPart = encodeTime(Date.now(), 10);
  const randomPart = encodeRandom(16);
  return `${timestampPart}${randomPart}`;
}

function isFiniteNumber(value) {
  return typeof value === "number" && Number.isFinite(value);
}

function decimalPlacesFromNumber(num) {
  if (!isFiniteNumber(num)) return 0;
  const str = num.toString().toLowerCase();
  if (str.includes("e-")) {
    const [coeff, exp] = str.split("e-");
    const exponent = Number(exp);
    const fraction = (coeff.split(".")[1] || "").length;
    return exponent + fraction;
  }
  const dot = str.indexOf(".");
  return dot >= 0 ? str.length - dot - 1 : 0;
}

function alignNumberToMultiple(value, factor, integer) {
  if (!isFiniteNumber(factor) || factor === 0) {
    return integer ? Math.trunc(value) : value;
  }
  const quotient = value / factor;
  const nearest = Math.round(quotient);
  const aligned = nearest * factor;
  return integer ? Math.trunc(aligned) : aligned;
}

function isMultipleWithinTolerance(value, factor) {
  if (!isFiniteNumber(value)) return false;
  if (!isFiniteNumber(factor) || factor === 0) return true;
  const quotient = value / factor;
  const nearest = Math.round(quotient);
  const tolerance = Math.max(1e-9, Math.abs(quotient) * 1e-9);
  return Math.abs(quotient - nearest) <= tolerance;
}

function formatNumberForOutput(value, { integer, multipleOf }) {
  if (integer) {
    return String(Math.trunc(value));
  }
  if (isFiniteNumber(multipleOf) && multipleOf !== 0) {
    const decimals = Math.max(0, decimalPlacesFromNumber(multipleOf));
    const aligned = alignNumberToMultiple(value, multipleOf, false);
    return aligned.toFixed(decimals);
  }
  const rounded = Math.round(value * 1e6) / 1e6;
  return String(rounded);
}

function findValidMultipleCandidate(constraints, multipleOf, integer) {
  if (!isFiniteNumber(multipleOf) || multipleOf === 0) {
    return integer ? 0 : 0.0;
  }

  const step = Math.abs(multipleOf);
  const probes = [];
  const { minimum, maximum, exclusiveMinimum, exclusiveMaximum } = constraints;
  if (isFiniteNumber(minimum)) probes.push(minimum);
  if (isFiniteNumber(exclusiveMinimum)) probes.push(exclusiveMinimum + step);
  if (isFiniteNumber(maximum)) probes.push(maximum);
  if (isFiniteNumber(exclusiveMaximum)) probes.push(exclusiveMaximum - step);

  for (const base of probes) {
    if (!isFiniteNumber(base)) continue;
    let candidate = alignNumberToMultiple(base, multipleOf, integer);
    let attempts = 0;
    while (
      !respectsNumericConstraints(candidate, constraints) &&
      attempts < 12
    ) {
      if (
        (isFiniteNumber(minimum) && candidate < minimum) ||
        (isFiniteNumber(exclusiveMinimum) && candidate <= exclusiveMinimum)
      ) {
        candidate += step;
      } else if (
        (isFiniteNumber(maximum) && candidate > maximum) ||
        (isFiniteNumber(exclusiveMaximum) && candidate >= exclusiveMaximum)
      ) {
        candidate -= step;
      } else {
        candidate += step;
      }
      attempts += 1;
    }
    if (respectsNumericConstraints(candidate, constraints)) {
      return candidate;
    }
  }

  return alignNumberToMultiple(step, multipleOf, integer);
}

const DEFAULT_INTEGER_RANGE = 1000;
const DEFAULT_FLOAT_RANGE = 1000;
const FALLBACK_RANGE_CAP = 1_000_000;

function fallbackSpan(bound, defaultSpan) {
  if (!Number.isFinite(bound)) {
    return defaultSpan;
  }
  const magnitude = Math.abs(bound);
  if (!magnitude) {
    return defaultSpan;
  }
  return Math.min(FALLBACK_RANGE_CAP, Math.max(defaultSpan, magnitude));
}

function pickNumberWithinConstraints(
  spec,
  rnd,
  { integer, multipleOf, avoidZero = false },
) {
  const minInc = num(spec?.minimum ?? spec?.min);
  const maxInc = num(spec?.maximum ?? spec?.max);
  const minExc = num(spec?.exclusiveMinimum);
  const maxExc = num(spec?.exclusiveMaximum);

  let candidate;

  if (integer) {
    const lows = [];
    if (minInc !== undefined) lows.push(Math.ceil(minInc));
    if (minExc !== undefined) lows.push(Math.floor(minExc) + 1);
    const low = lows.length ? Math.max(...lows) : undefined;

    const highs = [];
    if (maxInc !== undefined) highs.push(Math.floor(maxInc));
    if (maxExc !== undefined) highs.push(Math.ceil(maxExc) - 1);
    const high = highs.length ? Math.min(...highs) : undefined;

    if (low !== undefined && high !== undefined && low > high) {
      candidate = low;
    } else if (low !== undefined && high !== undefined) {
      const span = high - low;
      if (span <= 0) candidate = low;
      else {
        const offset = Math.floor(unitRandom(rnd) * (span + 1));
        candidate = low + offset;
      }
    } else if (low !== undefined) {
      const span = Math.max(
        1,
        Math.round(fallbackSpan(low, DEFAULT_INTEGER_RANGE)),
      );
      candidate = low + Math.floor(unitRandom(rnd) * (span + 1));
    } else if (high !== undefined) {
      const span = Math.max(
        1,
        Math.round(fallbackSpan(high, DEFAULT_INTEGER_RANGE)),
      );
      candidate = high - Math.floor(unitRandom(rnd) * (span + 1));
    } else {
      candidate = Math.floor(unitRandom(rnd) * (DEFAULT_INTEGER_RANGE + 1));
    }
    candidate = Math.trunc(candidate);
  } else {
    let low = minInc;
    if (minExc !== undefined) {
      const candidateMin = minExc + 1e-6;
      low = low !== undefined ? Math.max(low, candidateMin) : candidateMin;
    }

    let high = maxInc;
    if (maxExc !== undefined) {
      const candidateMax = maxExc - 1e-6;
      high = high !== undefined ? Math.min(high, candidateMax) : candidateMax;
    }

    if (low !== undefined && high !== undefined) {
      if (low > high) candidate = low;
      else {
        const span = high - low;
        candidate = span <= 0 ? low : low + unitRandom(rnd) * span;
      }
    } else if (low !== undefined) {
      const span = fallbackSpan(low, DEFAULT_FLOAT_RANGE);
      candidate = low + unitRandom(rnd) * span;
    } else if (high !== undefined) {
      const span = fallbackSpan(high, DEFAULT_FLOAT_RANGE);
      candidate = high - unitRandom(rnd) * span;
    } else {
      candidate = unitRandom(rnd) * DEFAULT_FLOAT_RANGE;
    }
  }

  if (isFiniteNumber(multipleOf) && multipleOf !== 0) {
    const augmented = { ...spec, multipleOf };
    const aligned = alignNumberToMultiple(candidate, multipleOf, !!integer);
    if (respectsNumericConstraints(aligned, augmented)) {
      candidate = aligned;
    } else {
      candidate = findValidMultipleCandidate(spec, multipleOf, !!integer);
    }
  }

  if (avoidZero) {
    const augmented = { ...spec, multipleOf };
    const isEffectivelyZero =
      typeof candidate === "number" && Math.abs(candidate) < 1e-9;
    if (isEffectivelyZero) {
      const step = (() => {
        if (isFiniteNumber(multipleOf) && multipleOf !== 0) {
          return Math.abs(multipleOf);
        }
        if (integer) {
          return 1;
        }
        const span = Math.max(1, Math.abs(spec?.maximum || spec?.minimum || 1));
        return Math.min(10, span);
      })();
      const probes = [];
      if (integer) {
        probes.push(step, -step);
      } else {
        probes.push(step, -step, step / 10, -step / 10);
      }
      let replaced = false;
      for (const delta of probes) {
        const alt = integer ? Math.trunc(delta) : delta;
        if (respectsNumericConstraints(alt, augmented)) {
          candidate = alt;
          replaced = true;
          break;
        }
        const shifted = integer ? Math.trunc(candidate + alt) : candidate + alt;
        if (respectsNumericConstraints(shifted, augmented)) {
          candidate = shifted;
          replaced = true;
          break;
        }
      }
      if (!replaced) {
        const fallback = integer ? 1 : step || 1;
        if (respectsNumericConstraints(fallback, augmented)) {
          candidate = fallback;
        } else if (respectsNumericConstraints(-fallback, augmented)) {
          candidate = -fallback;
        }
      }
    }
  }

  return candidate;
}

function respectsNumericConstraints(
  value,
  { minimum, maximum, exclusiveMinimum, exclusiveMaximum, multipleOf },
) {
  if (typeof value !== "number" || Number.isNaN(value)) return false;
  if (typeof minimum === "number" && value < minimum) return false;
  if (typeof maximum === "number" && value > maximum) return false;
  if (typeof exclusiveMinimum === "number" && value <= exclusiveMinimum) {
    return false;
  }
  if (typeof exclusiveMaximum === "number" && value >= exclusiveMaximum) {
    return false;
  }
  if (typeof multipleOf === "number" && multipleOf !== 0) {
    if (!isMultipleWithinTolerance(value, multipleOf)) return false;
  }
  return true;
}

function sampleDecimalString(meta) {
  if (!meta) return "1";
  const scale = Math.max(0, meta.scale ?? 0);
  const maxWholeDigits = Number.isFinite(meta.maxWholeDigits)
    ? Math.max(0, meta.maxWholeDigits)
    : null;
  if (scale === 0) {
    if (maxWholeDigits === 0) {
      return "0.1";
    }
    return "1";
  }
  if (maxWholeDigits === 0) {
    const fraction = "0".repeat(Math.max(0, scale - 1));
    return `0.${fraction}1`;
  }
  const fraction = "0".repeat(Math.max(0, scale - 1));
  return `1.${fraction}1`;
}

function sampleBase64String({
  rnd,
  byteLength,
  minChars,
  maxChars,
  exactChars,
}) {
  if (typeof rnd !== "function") return "";

  if (typeof byteLength === "number" && byteLength >= 0) {
    if (byteLength === 0) return "";
    return encodeBytesToBase64(randomByteArray(byteLength, rnd));
  }

  let minGroups = 0;
  if (typeof exactChars === "number") {
    if (exactChars <= 0) return "";
    minGroups = Math.ceil(exactChars / 4);
  } else if (typeof minChars === "number" && minChars > 0) {
    minGroups = Math.ceil(minChars / 4);
  }
  if (minGroups <= 0) minGroups = 1;

  let maxGroups = Number.POSITIVE_INFINITY;
  if (typeof maxChars === "number" && maxChars >= 0) {
    const capped = Math.floor(maxChars / 4);
    if (capped <= 0) return null;
    maxGroups = capped;
  }

  if (typeof exactChars === "number" && exactChars > 0) {
    const exactGroups = Math.ceil(exactChars / 4);
    minGroups = Math.max(minGroups, exactGroups);
    maxGroups = Math.min(maxGroups, exactGroups);
  }

  if (!Number.isFinite(maxGroups)) {
    maxGroups = Math.max(minGroups, 1);
  }

  if (maxGroups < minGroups) {
    // Constraints incompatible with base64 string lengths
    return null;
  }

  const groups = Math.max(1, Math.min(maxGroups, minGroups));
  const byteCount = groups * 3;
  const value = encodeBytesToBase64(randomByteArray(byteCount, rnd));

  if (typeof minChars === "number" && value.length < minChars) {
    const neededGroups = Math.ceil(minChars / 4);
    if (neededGroups > groups) {
      const grownByteCount = neededGroups * 3;
      const grownValue = encodeBytesToBase64(
        randomByteArray(grownByteCount, rnd),
      );
      if (typeof maxChars === "number" && grownValue.length > maxChars) {
        return null;
      }
      return grownValue;
    }
  }

  if (typeof maxChars === "number" && value.length > maxChars) {
    const reducedGroups = Math.floor(maxChars / 4);
    if (reducedGroups <= 0) return null;
    const reducedValue = encodeBytesToBase64(
      randomByteArray(reducedGroups * 3, rnd),
    );
    if (reducedValue.length > maxChars) return null;
    return reducedValue;
  }

  return value;
}

function sampleStringForPattern(
  patternRegex,
  { stringLengthOpts = {}, path = "" } = {},
) {
  if (!patternRegex) return null;
  const { minL, maxL, exact } = stringLengthOpts || {};
  const matchesLength = (candidate) => {
    if (candidate === undefined || candidate === null) return null;
    const str = String(candidate);
    if (typeof exact === "number" && exact >= 0) {
      if (str.length !== exact) return null;
    } else {
      if (typeof minL === "number" && minL > 0 && str.length < minL) {
        return null;
      }
      if (typeof maxL === "number" && maxL >= 0 && str.length > maxL) {
        return null;
      }
    }
    return str;
  };

  const tryCandidate = (candidate) => {
    const str = matchesLength(candidate);
    if (str === null) return null;
    return patternRegex.test(str) ? str : null;
  };

  const src = patternRegex.source || "";
  const hasDigits = /\d/.test(src);
  const hasWord = /\w/.test(src);
  const hasUpper = /\[A-Z]/.test(src);
  const hasLower = /\[a-z]/.test(src);
  const hasAlpha = /\[A-Za-z]/.test(src) || hasUpper || hasLower;
  const hasHex = /\[0-9A-Fa-f]/.test(src) || /\[A-Fa-f0-9]/.test(src);
  const hasHyphen = src.includes("\\-") || src.includes("-");
  const hasUnderscore = src.includes("_");
  const hasDot = src.includes("\\.") || src.includes(".");
  const hasColon = src.includes(":");
  const hasAt = src.includes("@");
  const hasSlash = src.includes("\\/") || src.includes("/");
  const hasSpaceToken = /\s/.test(src) || src.includes("\\s");
  const allowsMinus = src.includes("-?") || src.includes("\\-?");
  const mentionsDateOrTime = /date|time/i.test(src);
  const mentionsUuid =
    /uuid/i.test(src) || /[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-/.test(src);

  const candidatePool = [];
  const seen = new Set();
  const addCandidate = (value) => {
    if (value === undefined || value === null) return;
    const str = String(value);
    if (seen.has(str)) return;
    seen.add(str);
    candidatePool.push(str);
  };

  if (path) {
    const segments = splitPathSegments(path);
    const tail = segments.length > 0 ? segments[segments.length - 1] : null;
    if (tail) {
      addCandidate(tail);
      addCandidate(tail.replace(/[^A-Za-z0-9]+/g, "-"));
      addCandidate(tail.replace(/[^A-Za-z0-9]+/g, "_"));
    }
  }

  if (hasDigits) {
    ["0", "1", "00", "01", "10", "11", "123", "007", "12345", "987654"].forEach(
      addCandidate,
    );
    if (allowsMinus) {
      ["-1", "-12", "-123", "-1.23"].forEach(addCandidate);
    }
  }

  if (hasDigits && hasDot) {
    [
      "0.0",
      "0.00",
      "000.00",
      "1.23",
      "-1.23",
      "123.45",
      "1234.56",
      "1.2.3",
      "1.0.0",
      "0.1.0",
    ].forEach(addCandidate);
  }

  if (hasHex) {
    ["0A1B", "DEADBEEF", "00FF", "A0B1"].forEach(addCandidate);
  }

  if (hasWord || hasAlpha) {
    ["value_1", "Test123", "sampleValue", "data_42"].forEach(addCandidate);
  }

  if (hasUpper) {
    ["ABC", "XYZ", "VALUE", "CODE", "SCREAMING"].forEach(addCandidate);
  }

  if (hasLower) {
    ["abc", "xyz", "value", "sample", "delta"].forEach(addCandidate);
  }

  if (hasUpper && hasUnderscore) {
    ["SCREAMING_SNAKE", "VALUE_CODE", "DEFAULT_FLAG"].forEach(addCandidate);
  }

  if (hasLower && hasHyphen) {
    ["value-code", "alpha-beta", "foo-bar"].forEach(addCandidate);
  }

  if (hasDigits && hasUpper) {
    ["AB1234", "A1B2C3", "ZX99"].forEach(addCandidate);
  }

  if (hasDigits && hasLower) {
    ["ab123", "value42", "test007"].forEach(addCandidate);
  }

  if (hasHyphen) {
    ["AA-BB", "AA-1234", "123-45-6789"].forEach(addCandidate);
  }

  if (hasUnderscore) {
    ["foo_bar", "sample_value", "data_record"].forEach(addCandidate);
  }

  if (hasDot) {
    ["foo.bar", "example.com", "0.00", "123.45"].forEach(addCandidate);
  }

  if (hasColon) {
    ["12:34:56", "00:00:00", "AA:BB", "2001:db8::1"].forEach(addCandidate);
  }

  if (hasAt) {
    ["user@example.com", "test@sample.org"].forEach(addCandidate);
  }

  if (hasSlash) {
    ["https://example.com/path", "foo/bar"].forEach(addCandidate);
  }

  if (hasSpaceToken) {
    ["foo bar", "AA BB"].forEach(addCandidate);
  }

  if (mentionsDateOrTime) {
    ["2024-01-01", "2024-01-01T12:34:56Z", "12:34:56"].forEach(addCandidate);
  }

  if (mentionsUuid) {
    ["123e4567-e89b-12d3-a456-426614174000"].forEach(addCandidate);
  }

  [
    "foo",
    "bar",
    "baz",
    "example",
    "sample",
    "test",
    "value",
    "alpha",
    "beta",
  ].forEach(addCandidate);
  ["abc123", "ABC123", "A1B2C3", "AB1234", "ZZ9999"].forEach(addCandidate);
  ["CamelCase", "snake_case", "SCREAMING_SNAKE"].forEach(addCandidate);
  ["P1DT2H3M4S", "deadbeef", "dGVzdA==", "true", "false"].forEach(addCandidate);

  const lengths = new Set();
  if (typeof exact === "number" && exact >= 0) lengths.add(Math.trunc(exact));
  if (typeof exact !== "number") {
    if (typeof minL === "number" && minL > 0) lengths.add(Math.trunc(minL));
    if (typeof maxL === "number" && maxL > 0) lengths.add(Math.trunc(maxL));
  }
  if (lengths.size === 0) {
    [1, 2, 3, 4, 5, 6, 8, 10, 12].forEach((len) => lengths.add(len));
  }

  lengths.forEach((len) => {
    if (!Number.isFinite(len) || len < 0) return;
    if (len === 0) {
      addCandidate("");
      return;
    }
    const capped = Math.min(len, 64);
    addCandidate("0".repeat(capped));
    addCandidate("1".repeat(capped));
    addCandidate("9".repeat(capped));
    addCandidate("A".repeat(capped));
    addCandidate("Z".repeat(capped));
    addCandidate("a".repeat(capped));
    addCandidate("z".repeat(capped));
    addCandidate(repeatSequence("0123456789", capped));
    addCandidate(repeatSequence("ABCDEFGHIJKLMNOPQRSTUVWXYZ", capped));
    addCandidate(repeatSequence("abcdefghijklmnopqrstuvwxyz", capped));
    addCandidate(repeatSequence("Aa0Bb1Cc2Dd3Ee4Ff5Gg6Hh7Ii8Jj9Kk", capped));
  });

  let orderedCandidates = candidatePool;
  if (candidatePool.length > 1 && typeof rngFor === "function") {
    const seedKey = path
      ? `pattern:${path}`
      : `pattern:${patternRegex.source || ""}`;
    try {
      const rng = rngFor(seedKey);
      const startIndex = Math.floor(unitRandom(rng) * candidatePool.length);
      orderedCandidates = candidatePool.map((_, index) => {
        const offset = (startIndex + index) % candidatePool.length;
        return candidatePool[offset];
      });
    } catch (err) {
      console.error("Failed to randomize pattern candidates.", err);
      orderedCandidates = candidatePool.slice();
    }
  }

  for (const candidate of orderedCandidates) {
    const matched = tryCandidate(candidate);
    if (matched !== null) {
      return matched;
    }
  }

  const fallbackSample = fallbackPatternSample({
    patternRegex,
    source: src,
    matchesLength,
  });
  if (fallbackSample !== null && fallbackSample !== undefined) {
    return fallbackSample;
  }

  if (patternRegex.test("")) {
    const empty = tryCandidate("");
    if (empty !== null) return empty;
  }

  return null;
}

function fallbackPatternSample({ patternRegex, source, matchesLength }) {
  if (!patternRegex || !source || typeof matchesLength !== "function") {
    return null;
  }

  const canonical = source.replace(/\\\\/g, "\\");
  const anchored = canonical.replace(/^\^/, "").replace(/\$$/, "");

  const decimalSample = fallbackDecimalSample({
    patternRegex,
    anchored,
    matchesLength,
  });
  if (decimalSample !== null) return decimalSample;

  const literalSample = fallbackLiteralAlternationSample({
    patternRegex,
    anchored,
    matchesLength,
  });
  if (literalSample !== null) return literalSample;

  return null;
}

function fallbackDecimalSample({ patternRegex, anchored, matchesLength }) {
  const decimalPrefix = "-?(?:0|[1-9]\\\\d*)\\\\.";
  if (!anchored.startsWith(decimalPrefix)) return null;

  const fractionalPart = anchored.slice(decimalPrefix.length);
  let fractionalDigits = null;

  const braceMatch = fractionalPart.match(/^\\\\d\\\{(\\d+)\\\}$/);
  if (braceMatch) {
    fractionalDigits = Number.parseInt(braceMatch[1], 10);
  } else if (fractionalPart === "\\\\d+") {
    fractionalDigits = 2;
  } else if (fractionalPart === "\\\\d*") {
    fractionalDigits = 2;
  }

  if (!Number.isFinite(fractionalDigits) || fractionalDigits === null) {
    return null;
  }

  const zeros = "0".repeat(Math.max(1, fractionalDigits));
  const candidates = [`0.${zeros}`, `1.${zeros}`];

  for (const candidate of candidates) {
    const str = matchesLength(candidate);
    if (str !== null && patternRegex.test(str)) {
      return str;
    }
  }

  return null;
}

function fallbackLiteralAlternationSample({
  patternRegex,
  anchored,
  matchesLength,
}) {
  if (!anchored) return null;

  let body = anchored;
  if (body.startsWith("(?:") && body.endsWith(")")) {
    body = body.slice(3, -1);
  } else if (body.startsWith("(") && body.endsWith(")")) {
    body = body.slice(1, -1);
  } else {
    return null;
  }

  const options = [];
  let buffer = "";
  let escaping = false;

  for (let i = 0; i < body.length; i += 1) {
    const ch = body[i];
    if (escaping) {
      buffer += ch;
      escaping = false;
      continue;
    }
    if (ch === "\\") {
      escaping = true;
      buffer += ch;
      continue;
    }
    if (ch === "|") {
      options.push(buffer);
      buffer = "";
      continue;
    }
    if ("()[]{}".includes(ch)) {
      return null;
    }
    buffer += ch;
  }

  if (escaping) return null;
  options.push(buffer);

  for (const opt of options) {
    if (opt.includes("\\")) {
      return null;
    }
  }

  for (const opt of options) {
    const str = matchesLength(opt);
    if (str !== null && patternRegex.test(str)) {
      return str;
    }
  }

  return null;
}

// ---------- Prefill ----------
function prefillValue(f, ctx) {
  const context = ctx && typeof ctx === "object" ? ctx : {};
  if (!context.visitedPrefill) context.visitedPrefill = new Set();
  const visitKey = (() => {
    if (!f) return null;
    const pathPart = f.path || f.name || "";
    const typePart = Array.isArray(f.type) ? f.type.join("|") : (f.type ?? "");
    return `${pathPart}::${typePart}`;
  })();
  if (visitKey && context.visitedPrefill.has(visitKey)) {
    return undefined;
  }
  if (visitKey) context.visitedPrefill.add(visitKey);

  if (f && Object.prototype.hasOwnProperty.call(f, "const")) {
    const formattedConst = formatValueForSpec(f.const, f);
    if (formattedConst !== undefined) {
      return formattedConst;
    }
    if (f.const === null) {
      return "";
    }
    return String(f.const);
  }

  try {
    const logicalType =
      f && f.logicalType !== undefined && f.logicalType !== null
        ? String(f.logicalType).toLowerCase()
        : "";
    const preferRandomNumericDefaults =
      context.preferRandomNumericDefaults === true;
    const skipSchemaDefaults = context.skipSchemaDefaults === true;
    let deferredDefault = null;
    const deferDefault = (value) => {
      if (value === undefined || value === null) return;
      if (deferredDefault === null) {
        deferredDefault = value;
      }
    };
    const avroNullDefault = Boolean(f?.avroNullDefault);
    if (f && Object.prototype.hasOwnProperty.call(f, "default")) {
      const def = f.default;
      if (def === null) {
        if (skipSchemaDefaults) {
          deferDefault("null");
        } else {
          return "null";
        }
      } else if (def === "") {
        if (!f.required) {
          const validation = validatePrefillCandidate("", f);
          if (validation?.ok) {
            if (skipSchemaDefaults) {
              deferDefault("");
            } else {
              return "";
            }
          }
        }
      } else if (def !== undefined) {
        const formattedDefault = formatValueForSpec(def, f);
        const candidateDefault = (() => {
          if (formattedDefault !== undefined) {
            return String(formattedDefault);
          }
          if (
            typeof def === "string" ||
            typeof def === "number" ||
            typeof def === "boolean"
          ) {
            return String(def);
          }
          return null;
        })();
        if (candidateDefault !== null) {
          const validation = validatePrefillCandidate(candidateDefault, f);
          if (validation?.ok) {
            const resolvedDefault =
              formattedDefault !== undefined ? formattedDefault : def;
            const shouldDefer =
              skipSchemaDefaults ||
              logicalType === "duration" ||
              (preferRandomNumericDefaults &&
                typeof def === "number" &&
                Number.isFinite(def));
            if (shouldDefer) {
              deferDefault(resolvedDefault);
            } else {
              return resolvedDefault;
            }
          }
        } else {
          if (typeof def === "object") {
            let resolvedDefault;
            try {
              resolvedDefault = JSON.stringify(def);
            } catch {
              resolvedDefault = String(def);
            }
            if (resolvedDefault !== undefined) {
              if (skipSchemaDefaults) {
                deferDefault(resolvedDefault);
              } else {
                return resolvedDefault;
              }
            }
          } else {
            if (skipSchemaDefaults) {
              deferDefault(def);
            } else {
              return def;
            }
          }
        }
      }
    }

    if (
      avroNullDefault &&
      !Object.prototype.hasOwnProperty.call(f || {}, "default")
    ) {
      if (skipSchemaDefaults) {
        deferDefault("null");
      } else {
        return "null";
      }
    }

    const path = f.path || f.name || "field";
    const rnd = rngFor("seed:" + path);
    const genStrBase = () =>
      `${path.replace(/\W+/g, "_")}_${Math.floor(rnd() * 1e6)}`;

    let rawType = f.type;
    if (Array.isArray(rawType)) {
      rawType =
        rawType.find((t) => t && String(t).toLowerCase() !== "null") ??
        rawType[0];
    }

    const typeValues = Array.isArray(f?.type) ? f.type : [f?.type];
    const normalizedTypes = typeValues
      .filter((type) => type !== undefined && type !== null)
      .map((type) => String(type).toLowerCase());

    let t = rawType ? String(rawType).toLowerCase() : "string";
    if (t === "list") t = "array";
    if (t === "dictionary" || t === "dict") t = "map";

    const fmt = (f.format || "").toLowerCase();
    const wantsUUID = fmt === "uuid" || logicalType === "uuid" || t === "uuid";
    const originalType = t;
    const decimalMeta = decimalMetadata(f);
    const treatAsBinaryDecimal =
      originalType === "bytes" || originalType === "fixed";
    if (decimalMeta && !treatAsBinaryDecimal) {
      t = "decimal";
    }

    const minL = num(f.minLength);
    const maxL = num(f.maxLength);
    const exactLen =
      minL !== undefined && maxL !== undefined && minL === maxL
        ? minL
        : undefined;

    const minimum = num(f.minimum ?? f.min);
    const maximum = num(f.maximum ?? f.max);
    const exclusiveMinimum = num(f.exclusiveMinimum);
    const exclusiveMaximum = num(f.exclusiveMaximum);
    const multipleOf = num(f.multipleOf);
    const numericConstraints = {
      minimum,
      maximum,
      exclusiveMinimum,
      exclusiveMaximum,
      multipleOf,
    };

    const avroFixedSize = t === "fixed" && num(f.size);
    const stringLengthOpts = { minL, maxL, exact: exactLen };

    const combinedPatternInfo = resolveDefaultRegexInfo(f, t, fmt, logicalType);
    const formatPatternInfo = fmt
      ? resolveDefaultRegexInfo(f, t, fmt, null)
      : null;
    const logicalPatternInfo = logicalType
      ? resolveDefaultRegexInfo(f, t, null, logicalType)
      : null;
    const patternRegex = safeCompileRegex(f.pattern);

    const expectsBase64 =
      fmt === "byte" ||
      fmt === "binary" ||
      regexSourceEquals(patternRegex, RX_BASE64) ||
      (combinedPatternInfo &&
        regexSourceEquals(combinedPatternInfo.regex, RX_BASE64)) ||
      (formatPatternInfo &&
        regexSourceEquals(formatPatternInfo.regex, RX_BASE64)) ||
      (logicalPatternInfo &&
        regexSourceEquals(logicalPatternInfo.regex, RX_BASE64));

    const expectsDurationString =
      fmt === "duration" ||
      logicalType === "duration" ||
      regexSourceEquals(patternRegex, RX_DURATION) ||
      (combinedPatternInfo &&
        regexSourceEquals(combinedPatternInfo.regex, RX_DURATION)) ||
      (formatPatternInfo &&
        regexSourceEquals(formatPatternInfo.regex, RX_DURATION)) ||
      (logicalPatternInfo &&
        regexSourceEquals(logicalPatternInfo.regex, RX_DURATION));

    const logicalByteLengthHint = logicalDurationByteLength(f, logicalType);

    const regenerateMode = isRegenerateContext(context);
    const rawEnumValues = Array.isArray(f.enum) ? f.enum.slice() : [];
    const enumStringValues = rawEnumValues
      .map((value) => {
        if (value === undefined) return undefined;
        const formatted = formatValueForSpec(value, f);
        if (formatted !== undefined && formatted !== null) {
          return String(formatted);
        }
        if (value === null) {
          return "null";
        }
        try {
          return String(value);
        } catch {
          return undefined;
        }
      })
      .filter((value) => value !== undefined);
    const enumHasValues = enumStringValues.length > 0;

    const onlyNullType =
      normalizedTypes.length > 0 &&
      normalizedTypes.every((type) => type === "null");
    const enumAllNull =
      enumHasValues && enumStringValues.every((value) => isNullLiteral(value));
    const nullOnly = onlyNullType || enumAllNull;

    const lengthForcesEmpty =
      exactLen === 0 || (maxL === 0 && (minL === undefined || minL === 0));
    const enumAllEmpty =
      enumHasValues && enumStringValues.every((value) => value === "");
    const emptyStringOnly = lengthForcesEmpty || enumAllEmpty;

    const numericTypes = new Set([
      "integer",
      "int",
      "long",
      "number",
      "float",
      "double",
      "decimal",
    ]);
    const isNumericLike = numericTypes.has(t);
    const isBinaryType = originalType === "bytes" || originalType === "fixed";
    const enumAllZeroNumeric =
      enumHasValues &&
      enumStringValues.every((value) => isZeroLikeString(value));
    const enumAllZeroHex =
      enumHasValues &&
      enumStringValues.every((value) => isZeroHexString(value));
    const numericRangeZeroOnly =
      isNumericLike &&
      Number.isFinite(minimum) &&
      Number.isFinite(maximum) &&
      minimum === 0 &&
      maximum === 0 &&
      !(
        (Number.isFinite(exclusiveMinimum) && exclusiveMinimum >= 0) ||
        (Number.isFinite(exclusiveMaximum) && exclusiveMaximum <= 0)
      );
    const numericZeroOnly =
      isNumericLike && (enumAllZeroNumeric || numericRangeZeroOnly);
    const binaryZeroOnly = isBinaryType && enumAllZeroHex;

    const avoidNull = regenerateMode && !nullOnly;
    const avoidEmpty = regenerateMode && !emptyStringOnly;
    const avoidNumericZero =
      regenerateMode && isNumericLike && !numericZeroOnly;
    const avoidBinaryZero = regenerateMode && isBinaryType && !binaryZeroOnly;

    const candidates = [];
    const pushCandidate = (
      value,
      { category = "generic", format = false } = {},
    ) => {
      if (value === undefined || value === null) return;
      let candidateValue = value;
      if (format) {
        const formatted = formatValueForSpec(value, f);
        if (formatted !== undefined && formatted !== null) {
          candidateValue = formatted;
        } else {
          candidateValue = formatted;
        }
      }
      if (candidateValue === undefined || candidateValue === null) return;
      const str =
        typeof candidateValue === "string"
          ? candidateValue
          : String(candidateValue);
      let resolvedCategory = category;
      if (resolvedCategory === "generic") {
        if (isNumericLike) {
          resolvedCategory = "numeric";
        } else if (t === "decimal") {
          resolvedCategory = "numeric";
        } else if (isBinaryType) {
          resolvedCategory = "bytes";
        }
      }
      if (regenerateMode) {
        if (avoidEmpty && str === "") {
          return;
        }
        if (avoidNull && isNullLiteral(str)) {
          return;
        }
        if (
          (resolvedCategory === "numeric" || resolvedCategory === "decimal") &&
          avoidNumericZero &&
          isZeroLikeString(str)
        ) {
          return;
        }
        if (
          resolvedCategory === "bytes" &&
          avoidBinaryZero &&
          isZeroHexString(str)
        ) {
          return;
        }
      }
      if (!candidates.includes(str)) candidates.push(str);
    };

    if (enumHasValues) {
      const enumCandidates = (() => {
        if (!regenerateMode) {
          return enumStringValues;
        }
        const filtered = enumStringValues.filter((value) => {
          if (avoidEmpty && value === "") return false;
          if (avoidNull && isNullLiteral(value)) return false;
          if (
            (isNumericLike || t === "decimal") &&
            avoidNumericZero &&
            isZeroLikeString(value)
          ) {
            return false;
          }
          if (isBinaryType && avoidBinaryZero && isZeroHexString(value)) {
            return false;
          }
          return true;
        });
        return filtered.length > 0 ? filtered : enumStringValues;
      })();
      if (enumCandidates.length > 0) {
        const startIndex = rotationIndexForList(
          enumCandidates.length,
          context,
          path,
        );
        const enumCategory = isBinaryType
          ? "bytes"
          : isNumericLike || t === "decimal"
            ? "numeric"
            : "generic";
        for (let offset = 0; offset < enumCandidates.length; offset += 1) {
          const idx = (startIndex + offset) % enumCandidates.length;
          pushCandidate(enumCandidates[idx], { category: enumCategory });
        }
      }
    }

    switch (t) {
      case "null": {
        pushCandidate("null");
        break;
      }
      case "string": {
        if (wantsUUID) {
          const uuid = generateUUIDv4(rnd);
          pushCandidate(fitLength(uuid, stringLengthOpts));
        }

        if (fmt === "ulid") {
          const ulid = generateULID(rnd);
          pushCandidate(fitLength(ulid, stringLengthOpts));
        }

        if (expectsBase64) {
          const base64Value = sampleBase64String({
            rnd,
            byteLength: logicalByteLengthHint,
            minChars: minL,
            maxChars: maxL,
            exactChars: exactLen,
          });
          if (base64Value !== null && base64Value !== undefined) {
            pushCandidate(base64Value);
          }
        }

        const temporalLiteral = sampleTemporalStringLiteral(fmt, logicalType);
        if (temporalLiteral !== null) {
          pushCandidate(temporalLiteral);
        }

        if (expectsDurationString) {
          pushCandidate("P1DT2H3M4S");
        }

        if (patternRegex && regexSourceEquals(patternRegex, RX_UPPER_SNAKE)) {
          pushCandidate("DEFAULT_CODE");
        }

        if (patternRegex) {
          const patternSample = sampleStringForPattern(patternRegex, {
            stringLengthOpts,
            path,
          });
          if (patternSample !== null && patternSample !== undefined) {
            pushCandidate(patternSample);
          }
        }

        if (!expectsBase64) {
          let s = genStrBase();
          if (fmt === "email") {
            s = `user_${Math.floor(rnd() * 1e6)}@example.com`;
          } else if (fmt === "uri" || fmt === "url") {
            s = `https://example.com/${encodeURIComponent(path)}`;
          } else if (
            fmt &&
            Object.prototype.hasOwnProperty.call(SAMPLE_FORMAT_VALUES, fmt)
          ) {
            s = SAMPLE_FORMAT_VALUES[fmt];
          }
          pushCandidate(fitLength(s, stringLengthOpts));
        }

        pushCandidate(fitLength(genStrBase(), stringLengthOpts));
        break;
      }
      case "integer":
      case "int":
      case "long": {
        const temporalNumber = sampleTemporalNumber(logicalType);
        if (
          typeof temporalNumber === "number" &&
          respectsNumericConstraints(temporalNumber, numericConstraints)
        ) {
          pushCandidate(String(Math.trunc(temporalNumber)), {
            category: "numeric",
          });
        }

        const value = pickNumberWithinConstraints(numericConstraints, rnd, {
          integer: true,
          multipleOf,
          avoidZero: avoidNumericZero,
        });
        pushCandidate(
          formatNumberForOutput(value, { integer: true, multipleOf }),
          { category: "numeric" },
        );
        break;
      }
      case "number":
      case "float":
      case "double": {
        const value = pickNumberWithinConstraints(numericConstraints, rnd, {
          integer: false,
          multipleOf,
          avoidZero: avoidNumericZero,
        });
        pushCandidate(
          formatNumberForOutput(value, { integer: false, multipleOf }),
          { category: "numeric" },
        );
        break;
      }
      case "decimal": {
        const sample = sampleDecimalString(decimalMeta) ?? "1";
        pushCandidate(sample, { category: "numeric" });
        break;
      }
      case "boolean": {
        let boolSample = typeof rnd === "function" ? rnd() >= 0.5 : null;
        if (boolSample === null) {
          const baseSeed = normalizeSeedBase(
            PREFILL_DEPENDENCIES.getSeedBase(),
          );
          boolSample = (baseSeed & 1) === 1;
        }
        const hasBooleanDefault =
          Object.prototype.hasOwnProperty.call(f, "default") &&
          typeof f.default === "boolean";
        const stateKey =
          context && (f?.path || f?.name) ? f.path || f.name : null;
        let state;
        if (stateKey) {
          if (!context.booleanPrefillState) {
            context.booleanPrefillState = new Map();
          }
          state = context.booleanPrefillState.get(stateKey) || {
            last: undefined,
            avoidedDefault: false,
          };
        }
        let avoidDefault = skipSchemaDefaults && hasBooleanDefault;
        if (state?.avoidedDefault) {
          avoidDefault = false;
        }
        if (avoidDefault) {
          const defaultBool = Boolean(f.default);
          if (boolSample === defaultBool) {
            boolSample = !defaultBool;
          }
        }
        if (state && state.last === boolSample) {
          boolSample = !boolSample;
        }
        if (stateKey) {
          const defaultBool = hasBooleanDefault
            ? Boolean(f.default)
            : undefined;
          const avoidedDefault =
            state.avoidedDefault ||
            (hasBooleanDefault && boolSample !== defaultBool);
          context.booleanPrefillState.set(stateKey, {
            last: boolSample,
            avoidedDefault,
          });
        }
        pushCandidate(boolSample ? "true" : "false");
        break;
      }
      case "array": {
        const sampleArrayJson = buildCompoundSampleString(f, "array", context);
        if (sampleArrayJson) {
          pushCandidate(sampleArrayJson);
        }
        pushCandidate("[]");
        break;
      }
      case "object":
      case "map": {
        const sampleObjectJson = buildCompoundSampleString(f, t, context);
        if (sampleObjectJson) {
          pushCandidate(sampleObjectJson);
        }
        pushCandidate("{}");
        break;
      }
      case "bytes": {
        const byteCount = Number.isFinite(logicalByteLengthHint)
          ? Number(logicalByteLengthHint)
          : undefined;
        if (logicalType === "duration") {
          const durationHex = sampleDurationHexString(rnd, byteCount);
          if (durationHex) pushCandidate(durationHex, { category: "bytes" });
        }
        const zeroHex = zeroFilledHexString(byteCount);
        if (zeroHex && binaryZeroOnly) {
          pushCandidate(zeroHex, { category: "bytes" });
        }
        if (logicalType !== "duration") {
          const randomHex = randomHexString(byteCount ?? 4, rnd);
          if (randomHex) pushCandidate(randomHex, { category: "bytes" });
        }
        break;
      }
      case "uuid": {
        pushCandidate(generateUUIDv4(rnd));
        break;
      }
      case "fixed": {
        const size = num(f.size);
        if (Number.isFinite(size) && size > 0) {
          if (logicalType === "duration") {
            const durationHex = sampleDurationHexString(rnd, size);
            if (durationHex) pushCandidate(durationHex, { category: "bytes" });
            const zeroHex = zeroFilledHexString(size);
            if (zeroHex && binaryZeroOnly) {
              pushCandidate(zeroHex, { category: "bytes" });
            }
          } else {
            const zeroHex = zeroFilledHexString(size);
            if (zeroHex && binaryZeroOnly) {
              pushCandidate(zeroHex, { category: "bytes" });
            }
            const randomHex = randomHexString(size, rnd);
            if (randomHex) pushCandidate(randomHex, { category: "bytes" });
          }
        } else {
          pushCandidate(genStrBase());
        }
        break;
      }
      default: {
        pushCandidate(fitLength(genStrBase(), stringLengthOpts));
        break;
      }
    }

    if (deferredDefault !== null) {
      pushCandidate(deferredDefault);
    }

    for (const candidate of candidates) {
      const validation = validatePrefillCandidate(candidate, f);
      if (validation?.ok) {
        return candidate;
      }
    }

    if (f.nullable === true && (!regenerateMode || !avoidNull)) {
      const nullable = "null";
      const validation = validatePrefillCandidate(nullable, f);
      if (validation?.ok) {
        return nullable;
      }
    }

    return undefined;
  } finally {
    if (visitKey) context.visitedPrefill.delete(visitKey);
  }
}

function buildCompoundSampleString(spec, type, context) {
  if (!spec) return null;
  let value;
  if (type === "array") {
    value = buildArraySampleValue(spec, context);
    if (!Array.isArray(value) || value.length === 0) return null;
  } else if (type === "map") {
    value = buildMapSampleValue(spec, context);
    if (
      !value ||
      typeof value !== "object" ||
      Array.isArray(value) ||
      Object.keys(value).length === 0
    ) {
      return null;
    }
  } else {
    value = buildObjectSampleValue(spec, context);
    if (
      !value ||
      typeof value !== "object" ||
      Array.isArray(value) ||
      Object.keys(value).length === 0
    ) {
      return null;
    }
  }
  try {
    const json = JSON.stringify(value);
    const validation = validatePrefillCandidate(json, spec);
    if (validation?.ok) {
      return json;
    }
  } catch {
    return null;
  }
  return null;
}

function buildArraySampleValue(spec, context) {
  const resolved = resolveSchemaForField(spec);
  if (!resolved) return undefined;
  if (resolved.kind === "avro") {
    const base = selectAvroPrimaryType(resolved.schema);
    if (!base || typeof base !== "object" || base.type !== "array") {
      return undefined;
    }
    const itemResolved = {
      schema: base.items,
      kind: "avro",
      path: `${resolved.path}[]`,
    };
    const itemValue = buildSampleFromSchema(itemResolved, context);
    if (itemValue === undefined) return [];
    return [itemValue];
  }
  if (resolved.kind === "json") {
    const info = extractJsonTypeInfo(resolved.schema);
    if (info.type !== "array") return undefined;
    let items = resolved.schema.items;
    if (Array.isArray(items)) {
      if (items.length === 0) return [];
      const index = rotationIndexForList(
        items.length,
        context,
        resolved.path || "",
      );
      items = items[index % items.length];
    }
    if (!items || typeof items !== "object") return [];
    const itemResolved = {
      schema: items,
      kind: "json",
      path: `${resolved.path}[]`,
    };
    const itemValue = buildSampleFromSchema(itemResolved, context);
    if (itemValue === undefined) return [];
    return [itemValue];
  }
  return undefined;
}

function buildMapSampleValue(spec, context) {
  const resolved = resolveSchemaForField(spec);
  if (!resolved) return undefined;
  if (resolved.kind === "avro") {
    const base = selectAvroPrimaryType(resolved.schema);
    if (!base || typeof base !== "object" || base.type !== "map") {
      return undefined;
    }
    const valueResolved = {
      schema: base.values,
      kind: "avro",
      path: `${resolved.path}{}`,
    };
    const valueSample = buildSampleFromSchema(valueResolved, context);
    if (valueSample === undefined) return {};
    return { sample_key: valueSample };
  }
  if (resolved.kind === "json") {
    const sampleObject = buildJsonValueFromSchema(
      resolved.schema,
      resolved.path,
      context,
    );
    if (
      sampleObject &&
      typeof sampleObject === "object" &&
      !Array.isArray(sampleObject) &&
      Object.keys(sampleObject).length > 0
    ) {
      return sampleObject;
    }
    return {};
  }
  return undefined;
}

function buildObjectSampleValue(spec, context) {
  const resolved = resolveSchemaForField(spec);
  if (!resolved) return undefined;
  const sample = buildSampleFromSchema(resolved, context);
  if (!sample || typeof sample !== "object" || Array.isArray(sample)) {
    return undefined;
  }
  return sample;
}

function resolveSchemaForField(spec) {
  if (!spec || !CURRENT) return null;
  const rootSchema = CURRENT.effective_schema || CURRENT.flattened_schema;
  if (!rootSchema) return null;
  const path = spec.path || spec.name;
  if (!path) return null;
  const kind = (CURRENT.kind || "").toLowerCase();
  const segments = splitPathSegments(path);
  if (kind === "avro") {
    const schema = resolveAvroSubschema(rootSchema, segments);
    if (!schema) return null;
    return { schema, kind: "avro", path };
  }
  if (kind === "json") {
    const schema = resolveJsonSubschema(rootSchema, segments);
    if (!schema) return null;
    return { schema, kind: "json", path };
  }
  return null;
}

function resolveAvroSubschema(schema, segments) {
  if (!schema || typeof schema !== "object" || !Array.isArray(segments)) {
    return null;
  }
  let node = schema;
  if (segments.length === 0) return node;
  for (const segment of segments) {
    const base = selectAvroPrimaryType(node);
    if (
      !base ||
      typeof base !== "object" ||
      base.type !== "record" ||
      !Array.isArray(base.fields)
    ) {
      return null;
    }
    const field = base.fields.find((f) => f && f.name === segment);
    if (!field) return null;
    node = field.type;
  }
  return node;
}

function selectAvroPrimaryType(node) {
  if (node === null || node === undefined) return null;
  if (Array.isArray(node)) {
    for (const branch of node) {
      const selected = selectAvroPrimaryType(branch);
      if (!isAvroNullishType(selected)) return selected;
    }
    return node.length > 0 ? selectAvroPrimaryType(node[0]) : null;
  }
  if (typeof node === "object") {
    if (Array.isArray(node.type)) {
      return selectAvroPrimaryType(node.type);
    }
    return node;
  }
  return node;
}

function isAvroNullishType(node) {
  if (node === null || node === undefined) return true;
  if (node === "null") return true;
  if (typeof node === "object") {
    const t = node.type;
    if (t === "null") return true;
    if (Array.isArray(t)) {
      return t.every((branch) => isAvroNullishType(branch));
    }
  }
  return false;
}

function resolveJsonSubschema(schema, segments) {
  if (!schema || typeof schema !== "object" || !Array.isArray(segments)) {
    return null;
  }
  if (segments.length === 0) return schema;
  let node = schema;
  for (const segment of segments) {
    const info = extractJsonTypeInfo(node);
    if (info.type !== "object") return null;
    const props = node.properties;
    if (
      !props ||
      typeof props !== "object" ||
      !Object.prototype.hasOwnProperty.call(props, segment)
    ) {
      return null;
    }
    node = props[segment];
  }
  return node;
}

function buildSampleFromSchema(resolved, context) {
  if (!resolved || !resolved.schema) return undefined;
  const key = resolved.path ? `${resolved.kind}:${resolved.path}` : null;
  if (!context.schemaVisited) context.schemaVisited = new Set();
  if (key && context.schemaVisited.has(key)) return undefined;
  if (key) context.schemaVisited.add(key);
  try {
    if (resolved.kind === "avro") {
      return buildAvroValueFromSchema(resolved.schema, resolved.path, context);
    }
    if (resolved.kind === "json") {
      return buildJsonValueFromSchema(resolved.schema, resolved.path, context);
    }
  } finally {
    if (key) context.schemaVisited.delete(key);
  }
  return undefined;
}

function buildAvroValueFromSchema(schema, pathHint, context) {
  const base = selectAvroPrimaryType(schema);
  if (base === null || base === undefined) return undefined;
  if (typeof base === "string") {
    const spec = {
      path: pathHint,
      name: pathHint,
      type: base,
      required: true,
      nullable: false,
    };
    const value = prefillValue(spec, context);
    if (value === undefined) return undefined;
    try {
      return coerceBySpec(value, spec);
    } catch {
      return value;
    }
  }
  if (Array.isArray(base)) {
    return buildAvroValueFromSchema(base, pathHint, context);
  }
  if (typeof base !== "object") return undefined;

  if (Array.isArray(base.type)) {
    return buildAvroValueFromSchema(base.type, pathHint, context);
  }

  switch (base.type) {
    case "record": {
      const fields = Array.isArray(base.fields) ? base.fields : [];
      const sample = {};
      fields.forEach((field) => {
        if (!field || typeof field !== "object") return;
        const childPath = pathHint ? `${pathHint}.${field.name}` : field.name;
        const value = buildAvroValueFromSchema(field.type, childPath, context);
        if (value !== undefined) sample[field.name] = value;
      });
      return sample;
    }
    case "array": {
      const itemValue = buildAvroValueFromSchema(
        base.items,
        `${pathHint}[]`,
        context,
      );
      if (itemValue === undefined) return [];
      return [itemValue];
    }
    case "map": {
      const valueSample = buildAvroValueFromSchema(
        base.values,
        `${pathHint}{}`,
        context,
      );
      if (valueSample === undefined) return {};
      return { sample_key: valueSample };
    }
    case "enum": {
      const spec = {
        path: pathHint,
        name: pathHint,
        type: "enum",
        enum: Array.isArray(base.symbols) ? base.symbols.slice() : [],
      };
      const value = prefillValue(spec, context);
      if (value !== undefined) {
        return value;
      }
      if (Array.isArray(base.symbols) && base.symbols.length > 0) {
        const index = rotationIndexForList(
          base.symbols.length,
          context,
          pathHint || "",
        );
        return base.symbols[index % base.symbols.length];
      }
      return undefined;
    }
    default: {
      const spec = avroSchemaToSpec(base, pathHint);
      if (!spec) return undefined;
      const value = prefillValue(spec, context);
      if (value === undefined) return undefined;
      try {
        return coerceBySpec(value, spec);
      } catch {
        return value;
      }
    }
  }
}

function avroSchemaToSpec(node, pathHint) {
  if (node === null || node === undefined) return null;
  if (typeof node === "string") {
    return {
      path: pathHint,
      name: pathHint,
      type: node,
      required: true,
      nullable: false,
    };
  }
  if (Array.isArray(node)) {
    const primary = selectAvroPrimaryType(node);
    return avroSchemaToSpec(primary, pathHint);
  }
  if (typeof node !== "object") return null;
  if (Array.isArray(node.type)) {
    const primary = selectAvroPrimaryType(node.type);
    return avroSchemaToSpec(primary, pathHint);
  }
  const spec = {
    path: pathHint,
    name: pathHint,
    type: node.type,
    required: true,
    nullable: false,
  };
  if (node.logicalType !== undefined) spec.logicalType = node.logicalType;
  if (node.precision !== undefined) spec.precision = node.precision;
  if (node.scale !== undefined) spec.scale = node.scale;
  if (node.size !== undefined) spec.size = node.size;
  if (node.logicalSize !== undefined) spec.logicalSize = node.logicalSize;
  if (node.min !== undefined) spec.min = node.min;
  if (node.max !== undefined) spec.max = node.max;
  if (node.minLength !== undefined) spec.minLength = node.minLength;
  if (node.maxLength !== undefined) spec.maxLength = node.maxLength;
  if (node.default !== undefined) spec.default = node.default;
  if (node.type === "enum" && Array.isArray(node.symbols)) {
    spec.enum = node.symbols.slice();
  }
  return spec;
}

function jsonSchemaNodeAllowsNull(schema) {
  if (!schema) return false;
  const typeFacet = schema.type;
  if (Array.isArray(typeFacet)) {
    return typeFacet.some((entry) => {
      if (typeof entry === "string") {
        return entry.toLowerCase() === "null";
      }
      if (
        entry &&
        typeof entry === "object" &&
        typeof entry.type === "string"
      ) {
        return entry.type.toLowerCase() === "null";
      }
      return false;
    });
  }
  if (
    typeFacet &&
    typeof typeFacet === "object" &&
    typeof typeFacet.type === "string"
  ) {
    return typeFacet.type.toLowerCase() === "null";
  }
  return typeof typeFacet === "string" && typeFacet.toLowerCase() === "null";
}

function jsonSchemaNodeToSpec(schema, pathHint) {
  if (!schema || typeof schema !== "object") return null;
  const info = extractJsonTypeInfo(schema);
  const type = (info.type || "string").toLowerCase();
  if (type === "object" || type === "array") return null;
  const spec = {
    path: pathHint,
    name: pathHint,
    type,
    required: true,
    nullable: jsonSchemaNodeAllowsNull(schema),
  };
  if (schema.default !== undefined) spec.default = schema.default;
  if (Array.isArray(schema.enum) && schema.enum.length > 0) {
    spec.enum = schema.enum.slice();
  }
  if (schema.const !== undefined) {
    if (!spec.enum) spec.enum = [];
    if (!spec.enum.includes(schema.const)) spec.enum.push(schema.const);
  }
  if (schema.pattern !== undefined) spec.pattern = schema.pattern;
  if (schema.format !== undefined) spec.format = schema.format;
  if (schema.contentEncoding !== undefined) {
    spec.contentEncoding = schema.contentEncoding;
  }
  if (schema.contentMediaType !== undefined) {
    spec.contentMediaType = schema.contentMediaType;
  }
  if (schema.minimum !== undefined) spec.minimum = schema.minimum;
  if (schema.maximum !== undefined) spec.maximum = schema.maximum;
  if (schema.exclusiveMinimum !== undefined) {
    spec.exclusiveMinimum = schema.exclusiveMinimum;
  }
  if (schema.exclusiveMaximum !== undefined) {
    spec.exclusiveMaximum = schema.exclusiveMaximum;
  }
  if (schema.multipleOf !== undefined) spec.multipleOf = schema.multipleOf;
  if (schema.minLength !== undefined) spec.minLength = schema.minLength;
  if (schema.maxLength !== undefined) spec.maxLength = schema.maxLength;
  if (
    schema.examples &&
    Array.isArray(schema.examples) &&
    schema.examples.length > 0
  ) {
    spec.examples = schema.examples.slice();
  }
  if (schema.logicalType !== undefined) spec.logicalType = schema.logicalType;
  return spec;
}

function coercePrefillPrimitive(candidate, spec) {
  if (candidate === undefined) return undefined;
  const type = spec?.type ? String(spec.type).toLowerCase() : "";
  if (candidate === null) {
    return spec?.nullable ? null : candidate;
  }
  if (type === "boolean") {
    if (candidate === true || candidate === false) return candidate;
    if (candidate === "true") return true;
    if (candidate === "false") return false;
  }
  if (type === "integer" || type === "number") {
    if (typeof candidate === "number") {
      return candidate;
    }
    const parsed = Number(candidate);
    if (Number.isFinite(parsed)) {
      return type === "integer" ? Math.trunc(parsed) : parsed;
    }
  }
  if (type === "null") {
    return null;
  }
  if (typeof candidate === "string") {
    if (spec?.nullable && candidate.trim().toLowerCase() === "null") {
      return null;
    }
    return candidate;
  }
  return candidate;
}

function buildJsonValueFromSchema(schema, pathHint, context) {
  if (!schema || typeof schema !== "object") return undefined;
  const info = extractJsonTypeInfo(schema);
  if (info.type === "object") {
    const obj = {};
    const props =
      schema.properties && typeof schema.properties === "object"
        ? Object.entries(schema.properties)
        : [];
    for (const [key, childSchema] of props) {
      const childPath = pathHint ? `${pathHint}.${key}` : key;
      const value = buildSampleFromSchema(
        { schema: childSchema, kind: "json", path: childPath },
        context,
      );
      if (value !== undefined) {
        obj[key] = value;
      }
    }
    if (
      schema.patternProperties &&
      typeof schema.patternProperties === "object"
    ) {
      const entries = Object.entries(schema.patternProperties);
      if (entries.length > 0) {
        const [pattern, patternSchema] = entries[0];
        const childPath = pathHint
          ? `${pathHint}{${sanitizePatternKey(pattern)}}`
          : pattern;
        const value = buildSampleFromSchema(
          { schema: patternSchema, kind: "json", path: childPath },
          context,
        );
        if (value !== undefined) {
          obj[pattern] = value;
        }
      }
    }
    if (
      schema.additionalProperties &&
      typeof schema.additionalProperties === "object"
    ) {
      const value = buildSampleFromSchema(
        {
          schema: schema.additionalProperties,
          kind: "json",
          path: pathHint ? `${pathHint}.*` : "value",
        },
        context,
      );
      if (value !== undefined) {
        obj.additional = value;
      }
    }
    return obj;
  }
  if (info.type === "array") {
    let items = schema.items;
    if (Array.isArray(items)) {
      if (items.length === 0) return [];
      const index = rotationIndexForList(items.length, context, pathHint || "");
      items = items[index % items.length];
    }
    if (!items || typeof items !== "object") return [];
    const value = buildSampleFromSchema(
      { schema: items, kind: "json", path: `${pathHint}[]` },
      context,
    );
    if (value === undefined) return [];
    return [value];
  }
  const spec = jsonSchemaNodeToSpec(schema, pathHint);
  if (spec) {
    const candidate = prefillValue(spec, context);
    if (candidate !== undefined) {
      const typed = coercePrefillPrimitive(candidate, spec);
      if (typed !== undefined) {
        return typed;
      }
    }
  }
  switch ((info.type || "string").toLowerCase()) {
    case "string":
      return "sample";
    case "boolean":
      return true;
    case "integer":
    case "number":
      return 0;
    case "null":
      return null;
    default:
      return "sample";
  }
}

function extractJsonTypeInfo(schema) {
  let type = schema?.type;
  if (Array.isArray(type)) {
    const flattened = type.map((branch) => {
      if (typeof branch === "string") return branch;
      if (
        branch &&
        typeof branch === "object" &&
        typeof branch.type === "string"
      ) {
        return branch.type;
      }
      return branch;
    });
    const nonNull = flattened.find((branch) => branch && branch !== "null");
    type = nonNull || flattened[0];
  } else if (
    type &&
    typeof type === "object" &&
    typeof type.type === "string"
  ) {
    type = type.type;
  }
  if (!type) type = "string";
  return { type };
}

if (PREFILL_GLOBAL_SCOPE && typeof PREFILL_GLOBAL_SCOPE === "object") {
  if (!PREFILL_GLOBAL_SCOPE.StreamWeaverPrefill) {
    PREFILL_GLOBAL_SCOPE.StreamWeaverPrefill = {};
  }
  Object.assign(PREFILL_GLOBAL_SCOPE.StreamWeaverPrefill, {
    initializePrefillModule,
    prefillDependencies: PREFILL_DEPENDENCIES,
    hashString,
    rngFor,
    computeDynamicSeedBase,
    randomByteArray,
    randomHexString,
    zeroFilledHexString,
    bytesToHexString,
    sampleDurationHexString,
    logicalDurationByteLength,
    sampleTemporalStringLiteral,
    sampleTemporalNumber,
    repeatSequence,
    sanitizePatternKey,
    SAMPLE_FORMAT_VALUES,
    prefillValue,
  });
  if (typeof PREFILL_GLOBAL_SCOPE.initializePrefillModule !== "function") {
    PREFILL_GLOBAL_SCOPE.initializePrefillModule = initializePrefillModule;
  }
}
