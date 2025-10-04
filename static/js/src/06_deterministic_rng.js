// ---------- Deterministic RNG ----------
function hashString(s, initialSeed) {
  const base = Number.isFinite(initialSeed) ? initialSeed : 2166136261;
  let h = base >>> 0;
  for (let i = 0; i < s.length; i++) { h ^= s.charCodeAt(i); h = Math.imul(h, 16777619); }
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
function rngFor(path) {
  let seed = (CURRENT.seedBase ^ hashString(path)) >>> 0;
  return () => { seed ^= seed << 13; seed ^= seed >>> 17; seed ^= seed << 5; return ((seed >>> 0) / 0xFFFFFFFF); };
}

// Parse possibly-string numbers; return undefined if not finite.
function num(v) {
  const n = Number(v);
  return Number.isFinite(n) ? n : undefined;
}

function logicalDurationByteLength(spec, logicalType) {
  const lt = (logicalType || "").toLowerCase();
  if (lt !== "duration") return undefined;
  const candidate = (spec && Object.prototype.hasOwnProperty.call(spec, "logicalSize"))
    ? num(spec.logicalSize)
    : undefined;
  if (Number.isFinite(candidate) && candidate >= 0) {
    return Math.trunc(candidate);
  }
  const sizeFacet = (spec && Object.prototype.hasOwnProperty.call(spec, "size"))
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
    const v = c === "x" ? r : ((r & 0x3) | 0x8);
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
  return dot >= 0 ? (str.length - dot - 1) : 0;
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
  probes.push(0);
  probes.push(step);
  probes.push(-step);

  const augmented = { ...constraints, multipleOf };

  for (const base of probes) {
    if (!isFiniteNumber(base)) continue;
    let candidate = alignNumberToMultiple(base, multipleOf, integer);
    let attempts = 0;
    while (!respectsNumericConstraints(candidate, augmented) && attempts < 12) {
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
    if (respectsNumericConstraints(candidate, augmented)) {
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

function pickNumberWithinConstraints(spec, rnd, { integer, multipleOf }) {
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
        const offset = Math.floor(rnd() * (span + 1));
        candidate = low + offset;
      }
    } else if (low !== undefined) {
      const span = Math.max(1, Math.round(fallbackSpan(low, DEFAULT_INTEGER_RANGE)));
      candidate = low + Math.floor(rnd() * (span + 1));
    } else if (high !== undefined) {
      const span = Math.max(1, Math.round(fallbackSpan(high, DEFAULT_INTEGER_RANGE)));
      candidate = high - Math.floor(rnd() * (span + 1));
    } else {
      candidate = Math.floor(rnd() * (DEFAULT_INTEGER_RANGE + 1));
    }
    candidate = Math.trunc(candidate);
  } else {
    let low = minInc;
    if (minExc !== undefined) {
      const candidateMin = minExc + 1e-6;
      low = (low !== undefined) ? Math.max(low, candidateMin) : candidateMin;
    }

    let high = maxInc;
    if (maxExc !== undefined) {
      const candidateMax = maxExc - 1e-6;
      high = (high !== undefined) ? Math.min(high, candidateMax) : candidateMax;
    }

    if (low !== undefined && high !== undefined) {
      if (low > high) candidate = low;
      else {
        const span = high - low;
        candidate = (span <= 0) ? low : (low + rnd() * span);
      }
    } else if (low !== undefined) {
      const span = fallbackSpan(low, DEFAULT_FLOAT_RANGE);
      candidate = low + rnd() * span;
    } else if (high !== undefined) {
      const span = fallbackSpan(high, DEFAULT_FLOAT_RANGE);
      candidate = high - rnd() * span;
    } else {
      candidate = rnd() * DEFAULT_FLOAT_RANGE;
    }
  }

  if (isFiniteNumber(multipleOf) && multipleOf !== 0) {
    const augmented = { ...spec, multipleOf };
    const aligned = alignNumberToMultiple(candidate, multipleOf, !!integer);
    if (respectsNumericConstraints(aligned, augmented)) {
      return aligned;
    }
    return findValidMultipleCandidate(spec, multipleOf, !!integer);
  }

  return candidate;
}

function respectsNumericConstraints(value, { minimum, maximum, exclusiveMinimum, exclusiveMaximum, multipleOf }) {
  if (typeof value !== "number" || Number.isNaN(value)) return false;
  if (typeof minimum === "number" && value < minimum) return false;
  if (typeof maximum === "number" && value > maximum) return false;
  if (typeof exclusiveMinimum === "number" && value <= exclusiveMinimum) return false;
  if (typeof exclusiveMaximum === "number" && value >= exclusiveMaximum) return false;
  if (multipleOf !== undefined && multipleOf !== null) {
    if (!isMultipleWithinTolerance(value, Number(multipleOf))) return false;
  }
  return true;
}

// Clamp/pad/truncate to [minL, maxL]; if exact length given, enforce it.
function fitLength(s, { minL, maxL, exact }) {
  let out = String(s ?? "");
  if (typeof exact === "number") {
    if (out.length < exact) out = out + "x".repeat(exact - out.length);
    else if (out.length > exact) out = out.slice(0, exact);
    return out;
  }
  if (typeof minL === "number" && out.length < minL) {
    out = out + "x".repeat(minL - out.length);
  }
  if (typeof maxL === "number" && out.length > maxL) {
    out = out.slice(0, maxL);
  }
  return out;
}

function clampLen(s, minL, maxL) {
  let out = String(s ?? "");
  if (typeof minL === "number" && out.length < minL) {
    out = out + "x".repeat(minL - out.length);
  }
  if (typeof maxL === "number" && out.length > maxL) {
    out = out.slice(0, maxL);
  }
  return out;
}

function boundedNumber(rnd, minNum, maxNum, isInt = false) {
  // pick inside [min, max] if provided, else a reasonable default
  if (typeof minNum === "number" && typeof maxNum === "number") {
    const span = maxNum - minNum;
    const v = minNum + rnd() * (span || 1);
    return isInt ? Math.round(v) : v;
  }
  if (typeof minNum === "number") {
    const v = minNum + rnd() * (Math.abs(minNum) + 1000);
    return isInt ? Math.round(v) : v;
  }
  if (typeof maxNum === "number") {
    const v = maxNum - rnd() * (Math.abs(maxNum) + 1000);
    return isInt ? Math.round(v) : v;
  }
  const v = rnd() * 1000;
  return isInt ? Math.round(v) : v;
}

