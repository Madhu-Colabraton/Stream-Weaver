// ---------- Validation regex defaults ----------
const RX_INTEGER = /^-?(?:0|[1-9]\d*)$/;
const RX_SIGNED_INTEGER = /^[+-]?(?:0|[1-9]\d*)$/;
const BIGINT_MIN_SAFE = BigInt(Number.MIN_SAFE_INTEGER);
const BIGINT_MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);
const RX_NON_NEGATIVE_INTEGER = /^(?:0|[1-9]\d*)$/;
const RX_NUMBER = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/;
const RX_DECIMAL = /^-?(?:0|[1-9]\d*)(?:\.\d+)?$/;
const RX_BOOLEAN = /^(?:true|false)$/;
const RX_BASE64 = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;
const RX_HEX_SPACED = /^(?:[0-9A-Fa-f]{2})(?: [0-9A-Fa-f]{2})*$/;
const RX_HEX_COMPACT = /^[0-9A-Fa-f]+$/;
const RX_UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const RX_DATE = /^(?:\d{4})-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])$/;
const RX_TIME = /^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?$/;
const RX_TIME_MILLIS = /^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,3})?$/;
const RX_TIME_MICROS = /^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,6})?$/;
const RX_TIME_NANOS = /^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,9})?$/;
const RX_DATETIME = /^(?:\d{4})-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/;
const RX_IPV4 = /^(?:25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)(?:\.(?:25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)){3}$/;
const RX_IPV6 = /^((?:[A-Fa-f0-9]{1,4}:){7}[A-Fa-f0-9]{1,4}|(?:[A-Fa-f0-9]{1,4}:){1,7}:|(?:[A-Fa-f0-9]{1,4}:){1,6}:[A-Fa-f0-9]{1,4}|(?:[A-Fa-f0-9]{1,4}:){1,5}(?::[A-Fa-f0-9]{1,4}){1,2}|(?:[A-Fa-f0-9]{1,4}:){1,4}(?::[A-Fa-f0-9]{1,4}){1,3}|(?:[A-Fa-f0-9]{1,4}:){1,3}(?::[A-Fa-f0-9]{1,4}){1,4}|(?:[A-Fa-f0-9]{1,4}:){1,2}(?::[A-Fa-f0-9]{1,4}){1,5}|[A-Fa-f0-9]{1,4}:(?::[A-Fa-f0-9]{1,4}){1,6}|:(?::[A-Fa-f0-9]{1,4}){1,7}|::(?:ffff(?::0{1,4}){0,1}:){0,1}(?:25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)(?:\.(?:25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)){3})$/;
const RX_EMAIL = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const RX_HOSTNAME = /^(?=.{1,253}$)(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)(?:\.(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?))*$/;
const RX_URI = /^[A-Za-z][A-Za-z0-9+.-]*:[^\s]+$/;
const RX_IRI_REFERENCE = /^(?:[A-Za-z][A-Za-z0-9+.-]*:)?(?:\/\/[^\u0000-\u001F\s/?#]*)?[^\u0000-\u001F\s?#]*(?:\?[^\u0000-\u001F\s#]*)?(?:#[^\u0000-\u001F\s]*)?$/u;
const RX_DURATION = /^[-+]?P(?=.*\d)(?:\d+W|(?:(\d+Y)?(\d+M)?(\d+D)?(?:T(\d+H)?(\d+M)?(\d+(?:\.\d+)?S)?)?))$/i;
const RX_UPPER_SNAKE = /^[A-Z]+(?:_[A-Z]+)*$/;
const RX_ULID = /^[0-9A-HJKMNP-TV-Z]{26}$/;

const SUPPORTS_REGEX_V_FLAG = (() => {
  try {
    new RegExp("", "v");
    return true;
  } catch {
    return false;
  }
})();

const SUPPORTS_REGEX_U_FLAG = (() => {
  try {
    new RegExp("", "u");
    return true;
  } catch {
    return false;
  }
})();

const INFO_INTEGER = { regex: RX_INTEGER, description: "an integer" };
const INFO_NUMBER = { regex: RX_NUMBER, description: "a number" };
const INFO_DECIMAL = { regex: RX_DECIMAL, description: "a decimal number" };
const INFO_BOOLEAN = { regex: RX_BOOLEAN, description: "true or false" };
const INFO_BASE64 = { regex: RX_BASE64, description: "a base64-encoded string" };
const INFO_HEX_BYTES = { regex: RX_HEX_SPACED, description: "a spaced hexadecimal string (e.g. \"0A FF\")" };
const INFO_UUID = { regex: RX_UUID, description: "a valid UUID" };
const INFO_DATE = { regex: RX_DATE, description: "a valid calendar date (YYYY-MM-DD)" };
const INFO_TIME = { regex: RX_TIME, description: "a valid time (HH:MM:SS)" };
const INFO_TIME_MILLIS = { regex: RX_TIME_MILLIS, description: "a valid time with millisecond precision" };
const INFO_TIME_MICROS = { regex: RX_TIME_MICROS, description: "a valid time with microsecond precision" };
const INFO_TIME_NANOS = { regex: RX_TIME_NANOS, description: "a valid time with nanosecond precision" };
const INFO_DATETIME = { regex: RX_DATETIME, description: "a valid RFC 3339 timestamp" };
const INFO_IPV4 = { regex: RX_IPV4, description: "a valid IPv4 address" };
const INFO_IPV6 = { regex: RX_IPV6, description: "a valid IPv6 address" };
const INFO_EMAIL = { regex: RX_EMAIL, description: "a valid email address" };
const INFO_HOSTNAME = { regex: RX_HOSTNAME, description: "a valid hostname" };
const INFO_URI = { regex: RX_URI, description: "a valid URI" };
const INFO_URL = { regex: RX_URI, description: "a valid URL" };
const INFO_IRI_REFERENCE = { regex: RX_IRI_REFERENCE, description: "a valid IRI reference" };
const INFO_ULID = { regex: RX_ULID, description: "a valid ULID (26 Crockford base32 characters)" };
const INFO_DURATION = { regex: RX_DURATION, description: "a valid ISO 8601 duration" };
const INFO_INTEGER_TS_MILLIS = { regex: RX_INTEGER, description: "an integer timestamp (milliseconds since epoch)" };
const INFO_INTEGER_TS_MICROS = { regex: RX_INTEGER, description: "an integer timestamp (microseconds since epoch)" };
const INFO_INTEGER_TIME_MILLIS = { regex: RX_NON_NEGATIVE_INTEGER, description: "a non-negative time value in milliseconds" };
const INFO_INTEGER_TIME_MICROS = { regex: RX_NON_NEGATIVE_INTEGER, description: "a non-negative time value in microseconds" };
const INFO_INTEGER_TS_NANOS = { regex: RX_INTEGER, description: "an integer timestamp (nanoseconds since epoch)" };
const INFO_INTEGER_TIME_NANOS = { regex: RX_NON_NEGATIVE_INTEGER, description: "a non-negative time value in nanoseconds" };
const INFO_BASE64_BINARY = { regex: RX_BASE64, description: "a base64-encoded binary string" };
const INFO_BASE64_DECIMAL = { regex: RX_BASE64, description: "a base64-encoded decimal" };
const INFO_BASE64_DURATION = { regex: RX_BASE64, description: "a base64-encoded duration" };
const INFO_HEX_DURATION = { regex: RX_HEX_SPACED, description: "a 12-byte duration (months/days/millis) in spaced hexadecimal" };
const DEFAULT_PATTERN_CATALOG = Object.freeze({
  type: {
    integer: INFO_INTEGER,
    int: INFO_INTEGER,
    long: INFO_INTEGER,
    number: INFO_NUMBER,
    float: INFO_NUMBER,
    double: INFO_NUMBER,
    decimal: INFO_DECIMAL,
    boolean: INFO_BOOLEAN,
    bytes: INFO_HEX_BYTES,
    uuid: INFO_UUID,
  },
  typeFormat: {
    "string:byte": INFO_BASE64,
    "string:binary": INFO_BASE64_BINARY,
    "string:email": INFO_EMAIL,
    "string:uri": INFO_URI,
    "string:url": INFO_URL,
    "string:uri-reference": INFO_URI,
    "string:date-time": INFO_DATETIME,
    "string:datetime": INFO_DATETIME,
    "string:date": INFO_DATE,
    "string:time": INFO_TIME,
    "string:duration": INFO_DURATION,
    "string:hostname": INFO_HOSTNAME,
    "string:ipv4": INFO_IPV4,
    "string:ipv6": INFO_IPV6,
    "string:uuid": INFO_UUID,
    "string:ulid": INFO_ULID,
    "string:iri": INFO_IRI_REFERENCE,
    "string:iri-reference": INFO_IRI_REFERENCE,
  },
  typeLogicalType: {
    "string:uuid": INFO_UUID,
    "string:date": INFO_DATE,
    "int:date": INFO_INTEGER,
    "long:date": INFO_INTEGER,
    "string:time-millis": INFO_TIME_MILLIS,
    "string:time-micros": INFO_TIME_MICROS,
    "string:time-nanos": INFO_TIME_NANOS,
    "int:time-millis": INFO_INTEGER_TIME_MILLIS,
    "long:time-millis": INFO_INTEGER_TIME_MILLIS,
    "int:time-micros": INFO_INTEGER_TIME_MICROS,
    "long:time-micros": INFO_INTEGER_TIME_MICROS,
    "int:time-nanos": INFO_INTEGER_TIME_NANOS,
    "long:time-nanos": INFO_INTEGER_TIME_NANOS,
    "string:timestamp-millis": INFO_DATETIME,
    "string:local-timestamp-millis": INFO_DATETIME,
    "string:timestamp-micros": INFO_DATETIME,
    "string:local-timestamp-micros": INFO_DATETIME,
    "string:timestamp-nanos": INFO_DATETIME,
    "string:local-timestamp-nanos": INFO_DATETIME,
    "long:timestamp-millis": INFO_INTEGER_TS_MILLIS,
    "int:timestamp-millis": INFO_INTEGER_TS_MILLIS,
    "long:local-timestamp-millis": INFO_INTEGER_TS_MILLIS,
    "int:local-timestamp-millis": INFO_INTEGER_TS_MILLIS,
    "long:timestamp-micros": INFO_INTEGER_TS_MICROS,
    "int:timestamp-micros": INFO_INTEGER_TS_MICROS,
    "long:local-timestamp-micros": INFO_INTEGER_TS_MICROS,
    "int:local-timestamp-micros": INFO_INTEGER_TS_MICROS,
    "long:timestamp-nanos": INFO_INTEGER_TS_NANOS,
    "int:timestamp-nanos": INFO_INTEGER_TS_NANOS,
    "long:local-timestamp-nanos": INFO_INTEGER_TS_NANOS,
    "int:local-timestamp-nanos": INFO_INTEGER_TS_NANOS,
    "string:decimal": ({ spec }) => decimalPatternInfoForSpec(spec),
    "bytes:decimal": ({ spec }) => decimalPatternInfoForSpec(spec),
    "fixed:decimal": ({ spec }) => decimalPatternInfoForSpec(spec),
    "decimal:decimal": ({ spec }) => decimalPatternInfoForSpec(spec),
    "string:duration": INFO_DURATION,
    "bytes:duration": INFO_HEX_DURATION,
    "fixed:duration": INFO_HEX_DURATION,
  },
});

function resolveDefaultRegexInfo(spec, type, fmt, logicalType) {
  if (!spec) return null;
  const ctx = { spec, type, format: fmt, logicalType };

  if (logicalType) {
    const ltKey = `${type}:${logicalType}`;
    const ltEntry = DEFAULT_PATTERN_CATALOG.typeLogicalType[ltKey];
    if (ltEntry) {
      return (typeof ltEntry === "function") ? ltEntry(ctx) : ltEntry;
    }
  }

  if (fmt) {
    const fmtKey = `${type}:${fmt}`;
    const fmtEntry = DEFAULT_PATTERN_CATALOG.typeFormat[fmtKey];
    if (fmtEntry) {
      return (typeof fmtEntry === "function") ? fmtEntry(ctx) : fmtEntry;
    }
  }

  const typeEntry = DEFAULT_PATTERN_CATALOG.type[type];
  if (typeEntry) {
    return (typeof typeEntry === "function") ? typeEntry(ctx) : typeEntry;
  }

  return null;
}

function matchesDefaultPattern(info, rawValue, trimmedValue) {
  if (!info) return true;
  if (rawValue !== trimmedValue) return false;
  return info.regex.test(trimmedValue);
}

function safeCompileRegex(pattern) {
  if (typeof pattern !== "string" || pattern === "") return null;
  try {
    return new RegExp(pattern);
  } catch {
    return null;
  }
}

function patternValidForInput(pattern) {
  if (typeof pattern !== "string" || pattern === "") return false;
  if (SUPPORTS_REGEX_V_FLAG) {
    try {
      new RegExp(pattern, "v");
    } catch {
      return false;
    }
  } else if (SUPPORTS_REGEX_U_FLAG) {
    try {
      new RegExp(pattern, "u");
    } catch {
      return false;
    }
  }
  return true;
}

function regexSourceEquals(a, b) {
  if (!a || !b) return false;
  return a.source === b.source;
}

function base64DecodedLength(str) {
  if (typeof str !== "string") return null;
  if (str.length % 4 !== 0) return null;
  let padding = 0;
  if (str.endsWith("==")) padding = 2;
  else if (str.endsWith("=")) padding = 1;
  return (str.length / 4) * 3 - padding;
}

function decodeBase64ToBytes(str) {
  const raw = (typeof str === "string") ? str.trim() : "";
  if (raw === "") return [];
  if (raw.length % 4 !== 0) {
    throw new Error("Invalid base64 length");
  }
  if (!/^[A-Za-z0-9+/]+={0,2}$/.test(raw)) {
    throw new Error("Invalid base64 alphabet");
  }

  if (typeof atob === "function") {
    const binary = atob(raw);
    const out = new Array(binary.length);
    for (let i = 0; i < binary.length; i += 1) {
      out[i] = binary.charCodeAt(i);
    }
    return out;
  }

  if (typeof Buffer !== "undefined") {
    const buf = Buffer.from(raw, "base64");
    return Array.from(buf.values());
  }

  throw new Error("Base64 decoder unavailable");
}

function encodeBytesToBase64(bytes) {
  if (!bytes || bytes.length === 0) return "";

  if (typeof btoa === "function") {
    let binary = "";
    for (let i = 0; i < bytes.length; i += 1) {
      binary += String.fromCharCode(bytes[i] & 0xFF);
    }
    return btoa(binary);
  }

  if (typeof Buffer !== "undefined") {
    return Buffer.from(bytes).toString("base64");
  }

  throw new Error("Base64 encoder unavailable");
}

function normalizeHexInput(raw) {
  if (raw === undefined || raw === null) return "";
  let str = String(raw);
  if (str === "") return "";
  str = str.trim();
  if (str === "") return "";
  return str.replace(/\s+/g, " ").toUpperCase();
}

function hexStringByteLength(str) {
  if (typeof str !== "string") return null;
  const normalized = normalizeHexInput(str);
  if (normalized === "") return 0;
  const compact = normalized.replace(/ /g, "");
  if (compact.length % 2 !== 0) return null;
  if (!RX_HEX_COMPACT.test(compact)) return null;
  return compact.length / 2;
}

function hexStringToBytes(str) {
  const normalized = normalizeHexInput(str);
  if (normalized === "") return [];
  const compact = normalized.replace(/ /g, "");
  if (compact.length % 2 !== 0 || !RX_HEX_COMPACT.test(compact)) {
    throw new Error("Invalid hexadecimal input");
  }
  const out = new Array(compact.length / 2);
  for (let i = 0; i < compact.length; i += 2) {
    out[i / 2] = parseInt(compact.slice(i, i + 2), 16);
  }
  return out;
}

function bytesToHexString(bytes) {
  if (!bytes) return "";
  const iterable = Array.isArray(bytes)
    ? bytes
    : (typeof Buffer !== "undefined" && Buffer.isBuffer && Buffer.isBuffer(bytes))
      ? Array.from(bytes.values())
      : (bytes instanceof ArrayBuffer)
        ? Array.from(new Uint8Array(bytes).values())
        : (ArrayBuffer.isView && ArrayBuffer.isView(bytes))
          ? Array.from(new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength).values())
          : Array.from(bytes);
  if (!iterable || iterable.length === 0) return "";
  return iterable.map((b) => {
    const n = Number(b) & 0xFF;
    return n.toString(16).padStart(2, "0").toUpperCase();
  }).join(" ");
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
  const bytes = randomByteArray(Math.trunc(count), typeof rnd === "function" ? rnd : Math.random);
  return bytesToHexString(bytes);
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
  const months = 6 + Math.floor(generator() * 48);   // 6–53 months
  const days = 3 + Math.floor(generator() * 28);      // 3–30 days
  const millisBase = 3600000;                         // one hour
  const millisRange = 604800000;                      // up to seven days
  const millis = millisBase + Math.floor(generator() * millisRange);
  return encodeDurationToHex(months, days, millis);
}

function hexStringFromValue(value) {
  if (value === undefined || value === null) return "";
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (trimmed === "") return "";
    const normalized = normalizeHexInput(trimmed);
    if (normalized && RX_HEX_SPACED.test(normalized)) {
      return normalized;
    }
    const compact = normalized.replace(/ /g, "");
    if (compact && compact.length % 2 === 0 && RX_HEX_COMPACT.test(compact)) {
      return normalized;
    }
    try {
      const decoded = decodeBase64ToBytes(trimmed);
      if (decoded && decoded.length > 0) {
        return bytesToHexString(decoded);
      }
    } catch {
      // ignore and fall through
    }
    return normalized;
  }
  if (Array.isArray(value)) {
    return bytesToHexString(value);
  }
  if (typeof Buffer !== "undefined" && Buffer.isBuffer && Buffer.isBuffer(value)) {
    return bytesToHexString(value);
  }
  if (value instanceof ArrayBuffer) {
    return bytesToHexString(new Uint8Array(value));
  }
  if (ArrayBuffer.isView && ArrayBuffer.isView(value)) {
    return bytesToHexString(new Uint8Array(value.buffer, value.byteOffset, value.byteLength));
  }
  return normalizeHexInput(String(value));
}

function randomByteArray(len, rnd) {
  const out = new Array(Math.max(0, len));
  for (let i = 0; i < out.length; i += 1) {
    out[i] = Math.floor(rnd() * 256) & 0xFF;
  }
  return out;
}

function decimalMetadata(spec) {
  if (!spec) return null;
  const logical = (spec.logicalType || "").toLowerCase();
  if (logical !== "decimal") return null;

  const precisionRaw = Number(spec.precision);
  const hasPrecision = Number.isFinite(precisionRaw) && precisionRaw > 0;
  const precision = hasPrecision ? Math.trunc(precisionRaw) : null;

  const scaleRaw = Number(spec.scale);
  const hasScale = Number.isFinite(scaleRaw) && scaleRaw >= 0;
  let scale = hasScale ? Math.trunc(scaleRaw) : 0;
  if (!Number.isFinite(scale) || scale < 0) scale = 0;
  if (precision !== null && scale > precision) scale = precision;

  const maxWholeDigits = (precision !== null && hasScale)
    ? Math.max(0, precision - scale)
    : (precision !== null ? Math.max(0, precision) : null);

  return {
    precision,
    scale,
    hasPrecision,
    hasScale,
    maxWholeDigits,
  };
}

function decimalExpectation(meta) {
  if (!meta) return "a decimal number";
  const { precision, scale, hasPrecision, hasScale, maxWholeDigits } = meta;
  if (hasPrecision && hasScale && scale > 0 && maxWholeDigits !== null) {
    if (maxWholeDigits > 0) {
      return `a decimal number with up to ${maxWholeDigits} digits before the decimal point and up to ${scale} digits after it`;
    }
    return `a decimal number with up to ${scale} digits after the decimal point`;
  }
  if (hasPrecision && precision !== null) {
    return `a decimal number with up to ${precision} digits`;
  }
  if (hasScale && scale > 0) {
    return `a decimal number with up to ${scale} fractional digits`;
  }
  return "a decimal number";
}

function decimalPatternInfoForSpec(spec) {
  const meta = decimalMetadata(spec);
  let rawType = spec?.type;
  if (Array.isArray(rawType)) {
    rawType = rawType.find((t) => t && String(t).toLowerCase() !== "null") ?? rawType[0];
  }
  const normalizedType = rawType ? String(rawType).toLowerCase() : "";
  if (normalizedType === "bytes" || normalizedType === "fixed") {
    return INFO_HEX_BYTES;
  }
  return {
    regex: RX_DECIMAL,
    description: decimalExpectation(meta),
  };
}

function normalizeDecimalInput(raw, meta) {
  if (raw === undefined || raw === null) return null;
  let str = String(raw).trim();
  if (str === "") return null;

  let negative = false;
  const firstChar = str[0];
  if (firstChar === "+" || firstChar === "-") {
    negative = (firstChar === "-");
    str = str.slice(1);
  }

  if (str === "") return null;

  const parts = str.split(".");
  if (parts.length > 2) return null;

  let whole = parts[0];
  let fraction = parts.length === 2 ? parts[1] : "";
  if (whole === "" && fraction !== "") whole = "0";
  if (whole === "") whole = "0";
  if (!/^\d+$/.test(whole)) return null;
  if (fraction && !/^\d+$/.test(fraction)) return null;

  fraction = fraction || "";
  const scale = Math.max(0, meta?.scale ?? 0);
  const enforceScale = Boolean(meta?.hasScale);

  if (enforceScale && fraction.length > scale) return null;

  let workingFraction = fraction;
  if (enforceScale) {
    workingFraction = scale > 0 ? fraction.padEnd(scale, "0") : "";
  }

  const unscaledDigits = `${whole}${workingFraction}`.replace(/^0+/, "") || "0";
  if (meta?.hasPrecision && meta.precision && unscaledDigits.length > meta.precision) {
    return null;
  }

  let normalizedWhole = whole.replace(/^0+(?=\d)/, "");
  if (normalizedWhole === "") normalizedWhole = "0";

  let normalized = normalizedWhole;
  if (enforceScale) {
    if (scale > 0) {
      normalized += `.${workingFraction}`;
    }
  } else if (workingFraction.length > 0) {
    normalized += `.${workingFraction}`;
  }

  const allZero = unscaledDigits === "0";
  if (negative && !allZero) {
    normalized = `-${normalized}`;
  }

  return {
    normalized,
    numeric: Number(normalized),
    scale,
  };
}

function sampleDecimalString(meta) {
  if (!meta || !meta.hasScale) return "0";
  const scale = Math.max(0, meta.scale ?? 0);
  if (scale === 0) return "0";
  return `0.${"0".repeat(scale)}`;
}

function sampleBase64String({ rnd, byteLength, minChars, maxChars, exactChars }) {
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
      const grownValue = encodeBytesToBase64(randomByteArray(grownByteCount, rnd));
      if (typeof maxChars === "number" && grownValue.length > maxChars) {
        return null;
      }
      return grownValue;
    }
  }

  if (typeof maxChars === "number" && value.length > maxChars) {
    const reducedGroups = Math.floor(maxChars / 4);
    if (reducedGroups <= 0) return null;
    const reducedValue = encodeBytesToBase64(randomByteArray(reducedGroups * 3, rnd));
    if (reducedValue.length > maxChars) return null;
    return reducedValue;
  }

  return value;
}

