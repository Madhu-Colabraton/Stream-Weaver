const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const PROJECT_ROOT = path.resolve(__dirname, "..", "..");
const BlobCtor =
  typeof Blob === "undefined"
    ? class MockBlob {
        constructor(parts, options) {
          this.parts = parts;
          this.type = options?.type || "";
        }
      }
    : Blob;

function createStubElement() {
  const classList = {
    add: () => {},
    remove: () => {},
    toggle: () => {},
  };
  const attributes = {};
  return {
    value: "",
    files: [],
    disabled: false,
    textContent: "",
    innerHTML: "",
    dataset: {},
    style: {},
    classList,
    addEventListener: () => {},
    removeEventListener: () => {},
    appendChild: () => {},
    prepend: () => {},
    querySelectorAll: () => [],
    setAttribute: (name, value) => {
      attributes[name] = value;
    },
    getAttribute: (name) => {
      if (Object.prototype.hasOwnProperty.call(attributes, name)) {
        return attributes[name];
      }
      return undefined;
    },
    hasAttribute: (name) =>
      Object.prototype.hasOwnProperty.call(attributes, name),
    removeAttribute: (name) => {
      delete attributes[name];
    },
    focus: () => {},
    select: () => {},
    click: () => {},
  };
}

function loadAppSandbox() {
  if (loadAppSandbox.cache) {
    const cached = loadAppSandbox.cache;
    if (cached.document?.body && cached.document.body.dataset) {
      cached.document.body.dataset.app =
        cached.document.body.dataset.app || "kafka-producer";
    }
    if (
      cached.document &&
      !cached.document.documentElement &&
      cached.document.body
    ) {
      cached.document.documentElement = cached.document.body;
    }
    return cached;
  }

  const elementCache = {};
  const documentListeners = new Map();
  const documentStub = {
    getElementById(id) {
      if (!elementCache[id]) {
        const el = createStubElement();
        if (id === "treePane") {
          el.querySelectorAll = () => [];
        }
        elementCache[id] = el;
      }
      return elementCache[id];
    },
    createElement(tag) {
      const el = createStubElement();
      el.tagName = tag.toUpperCase();
      el.querySelectorAll = el.querySelectorAll || (() => []);
      return el;
    },
    querySelectorAll() {
      return [];
    },
    addEventListener(type, handler) {
      if (!documentListeners.has(type)) {
        documentListeners.set(type, new Set());
      }
      documentListeners.get(type).add(handler);
    },
    removeEventListener(type, handler) {
      const handlers = documentListeners.get(type);
      if (!handlers) {
        return;
      }
      handlers.delete(handler);
      if (handlers.size === 0) {
        documentListeners.delete(type);
      }
    },
  };

  documentStub.body = createStubElement();
  documentStub.body.dataset = { app: "kafka-producer" };
  documentStub.documentElement = documentStub.body;

  const sandbox = {
    console,
    setTimeout,
    clearTimeout,
    document: documentStub,
    window: {},
    URL,
    Blob: BlobCtor,
    Buffer,
  };
  sandbox.window = sandbox;
  const windowListeners = new Map();
  const addWindowListener = (type, handler) => {
    if (!windowListeners.has(type)) {
      windowListeners.set(type, new Set());
    }
    windowListeners.get(type).add(handler);
  };
  const removeWindowListener = (type, handler) => {
    const handlers = windowListeners.get(type);
    if (!handlers) {
      return;
    }
    handlers.delete(handler);
    if (handlers.size === 0) {
      windowListeners.delete(type);
    }
  };
  sandbox.addEventListener = addWindowListener;
  sandbox.removeEventListener = removeWindowListener;
  sandbox.window.addEventListener = addWindowListener;
  sandbox.window.removeEventListener = removeWindowListener;
  if (typeof sandbox.URL.createObjectURL !== "function") {
    sandbox.URL.createObjectURL = () => "blob:mock";
    sandbox.URL.revokeObjectURL = () => {};
  }

  const appSource = fs.readFileSync(
    path.join(PROJECT_ROOT, "static", "app.js"),
    "utf8",
  );
  vm.createContext(sandbox);
  const moduleAccessPath = path.join(PROJECT_ROOT, "static", "js", "moduleAccess.js");
  if (fs.existsSync(moduleAccessPath)) {
    const moduleAccessSource = fs.readFileSync(moduleAccessPath, "utf8");
    const moduleAccessName =
      path.relative(PROJECT_ROOT, moduleAccessPath) || "static/js/moduleAccess.js";
    vm.runInContext(moduleAccessSource, sandbox, { filename: moduleAccessName });
  }
  const numericNormalizersPath = path.join(
    PROJECT_ROOT,
    "static",
    "js",
    "numericNormalizers.js",
  );
  if (fs.existsSync(numericNormalizersPath)) {
    const numericNormalizersSource = fs.readFileSync(numericNormalizersPath, "utf8");
    const numericNormalizersName =
      path.relative(PROJECT_ROOT, numericNormalizersPath) ||
      "static/js/numericNormalizers.js";
    vm.runInContext(numericNormalizersSource, sandbox, { filename: numericNormalizersName });
  }
  vm.runInContext(appSource, sandbox, { filename: "static/app.js" });
  loadAppSandbox.cache = sandbox;
  return sandbox;
}

const sandbox = loadAppSandbox();
const {
  validateValueAgainstSpec,
  coerceBySpec,
  clearUI,
  resetAppForFreshNavigation,
  document: sandboxDocument,
} = sandbox;

function assertValid(spec, value, label) {
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(
    result.ok,
    true,
    `${label} should accept ${value}: ${result.msg || ""}`,
  );
}

function assertInvalid(spec, value, label) {
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(result.ok, false, `${label} should reject ${value}`);
}

const CASES = [
  {
    label: "integer canonical form",
    spec: { name: "intField", type: "integer" },
    valid: ["0", "-1", "42"],
    invalid: ["1e3", "3.14", "abc", " 7"],
  },
  {
    label: "integer timestamp logical millis",
    spec: { name: "tsMillis", type: "long", logicalType: "timestamp-millis" },
    valid: ["0", "1700000000000"],
    invalid: ["1700000000000.5", "1e3", " 5"],
  },
  {
    label: "integer timestamp logical micros",
    spec: { name: "tsMicros", type: "long", logicalType: "timestamp-micros" },
    valid: ["0", "1700000000000000"],
    invalid: ["-0.1", "1e6", " 10"],
  },
  {
    label: "integer timestamp logical nanos",
    spec: { name: "tsNanos", type: "long", logicalType: "timestamp-nanos" },
    valid: ["0", "1700000000000000000"],
    invalid: ["1700000000000000000.5", "1e6", " 10"],
  },
  {
    label: "number canonical form",
    spec: { name: "floatField", type: "number" },
    valid: ["0", "-1", "3.14", "6.022e23", "-2E-10"],
    invalid: ["abc", "1.2.3", " 1.0"],
  },
  {
    label: "decimal canonical form",
    spec: { name: "decimalField", type: "decimal" },
    valid: ["0", "-1.5", "3.1415"],
    invalid: ["6.022e23", "abc", " 3.5"],
  },
  {
    label: "boolean canonical form",
    spec: { name: "flag", type: "boolean" },
    valid: ["true", "false"],
    invalid: ["True", "FALSE", "1", " false"],
  },
  {
    label: "uuid type",
    spec: { name: "uuidType", type: "uuid" },
    valid: ["550e8400-e29b-41d4-a716-446655440000"],
    invalid: ["550e8400e29b41d4a716446655440000", "not-a-uuid"],
  },
  {
    label: "bytes base64 type",
    spec: { name: "bytesField", type: "bytes" },
    valid: ["41 42 43", "AA BB CC"],
    invalid: ["QUJD", "***="],
  },
  {
    label: "string byte format",
    spec: { name: "byteFormat", type: "string", format: "byte" },
    valid: ["TWFu", "QUJDRA=="],
    invalid: ["not-base64", "YWJjZA"],
  },
  {
    label: "string binary format",
    spec: { name: "binaryFormat", type: "string", format: "binary" },
    valid: ["TWE=", "YWJjZA=="],
    invalid: ["YWJjZ", "YWJjZA== "],
  },
  {
    label: "string email format",
    spec: { name: "emailField", type: "string", format: "email" },
    valid: ["user@example.com"],
    invalid: ["user@", "user@@example.com", " user@example.com "],
  },
  {
    label: "string uri format",
    spec: { name: "uriField", type: "string", format: "uri" },
    valid: ["https://example.com/path?x=1"],
    invalid: ["not a uri", "://missing"],
  },
  {
    label: "string url format",
    spec: { name: "urlField", type: "string", format: "url" },
    valid: ["https://example.com"],
    invalid: ["example.com", "http://"],
  },
  {
    label: "string ulid format",
    spec: { name: "ulidField", type: "string", format: "ulid" },
    valid: ["01HZY8ZK3X5Q9V7G6T8J4K9W2A"],
    invalid: [
      "01HZY8ZK3X5Q9V7G6T8J4K9W2",
      "not-a-ulid",
      "01hzy8zk3x5q9v7g6t8j4k9w2a",
    ],
  },
  {
    label: "string date-time format",
    spec: { name: "timestampField", type: "string", format: "date-time" },
    valid: ["2024-01-02T03:04:05Z", "2024-01-02T03:04:05+02:00"],
    invalid: ["2024-13-01T00:00:00Z", "2024-01-02 03:04:05Z"],
  },
  {
    label: "string date format",
    spec: { name: "dateField", type: "string", format: "date" },
    valid: ["2024-02-29"],
    invalid: ["2024-13-01", "2024/01/01"],
  },
  {
    label: "string time format",
    spec: { name: "timeField", type: "string", format: "time" },
    valid: ["23:59:59", "00:00:00.123"],
    invalid: ["24:00:00", "12:34"],
  },
  {
    label: "string duration format",
    spec: { name: "durationField", type: "string", format: "duration" },
    valid: ["P2DT3H", "PT1.5S", "P3W"],
    invalid: ["P", "PT", " P2DT3H"],
  },
  {
    label: "hostname format",
    spec: { name: "hostField", type: "string", format: "hostname" },
    valid: ["example.com", "sub.domain.example"],
    invalid: ["-bad", "invalid_host!"],
  },
  {
    label: "string iri-reference format",
    spec: { name: "iriRefField", type: "string", format: "iri-reference" },
    valid: ["https://例子.测试/路径?查询=值#片段", "../路径/资源?查询=值#片段"],
    invalid: ["http://exa mple.com", "foo bar"],
  },
  {
    label: "ipv4 format",
    spec: { name: "ipv4Field", type: "string", format: "ipv4" },
    valid: ["192.168.0.1"],
    invalid: ["256.0.0.1", "192.168.0"],
  },
  {
    label: "ipv6 format",
    spec: { name: "ipv6Field", type: "string", format: "ipv6" },
    valid: ["2001:0db8:85a3:0000:0000:8a2e:0370:7334", "2001:db8::1"],
    invalid: ["2001:::1", "12345::"],
  },
  {
    label: "uuid string format",
    spec: { name: "uuidFormat", type: "string", format: "uuid" },
    valid: ["550e8400-e29b-41d4-a716-446655440000"],
    invalid: ["550e8400e29b41d4a716446655440000", "bad-uuid"],
  },
  {
    label: "timestamp logical string millis",
    spec: {
      name: "tsStringMillis",
      type: "string",
      logicalType: "timestamp-millis",
    },
    valid: ["2024-01-02T03:04:05Z"],
    invalid: ["2024-01-02 03:04:05Z", "1700000000000"],
  },
  {
    label: "timestamp logical string micros",
    spec: {
      name: "tsStringMicros",
      type: "string",
      logicalType: "timestamp-micros",
    },
    valid: ["2024-01-02T03:04:05.123456Z"],
    invalid: ["2024-01-02T03:04:05", "2024-01-02 03:04:05Z"],
  },
  {
    label: "timestamp logical string nanos",
    spec: {
      name: "tsStringNanos",
      type: "string",
      logicalType: "timestamp-nanos",
    },
    valid: ["2024-01-02T03:04:05.123456789Z"],
    invalid: [
      "2024-01-02T03:04:05.123456789",
      "2024-01-02 03:04:05.123456789Z",
    ],
  },
  {
    label: "logical date string",
    spec: { name: "logicalDate", type: "string", logicalType: "date" },
    valid: ["2024-12-25"],
    invalid: ["2024-12-32", "2024/12/25"],
  },
  {
    label: "logical date int",
    spec: {
      name: "logicalDateInt",
      type: "int",
      logicalType: "date",
      nullable: true,
    },
    valid: ["0", "365", "-1"],
    invalid: ["1.5", " 2"],
  },
  {
    label: "logical time millis string",
    spec: {
      name: "logicalTimeMillis",
      type: "string",
      logicalType: "time-millis",
    },
    valid: ["12:34:56", "23:59:59.999"],
    invalid: ["12:34", "12:34:56.1234"],
  },
  {
    label: "logical time micros string",
    spec: {
      name: "logicalTimeMicros",
      type: "string",
      logicalType: "time-micros",
    },
    valid: ["12:34:56.123456"],
    invalid: ["12:34:56.1234567", "12:34"],
  },
  {
    label: "logical time nanos string",
    spec: {
      name: "logicalTimeNanos",
      type: "string",
      logicalType: "time-nanos",
    },
    valid: ["12:34:56.123456789", "00:00:00.1"],
    invalid: ["12:34:56.1234567890", "12:34"],
  },
  {
    label: "logical time millis integer",
    spec: { name: "logicalTimeInt", type: "int", logicalType: "time-millis" },
    valid: ["0", "86399999"],
    invalid: ["-1", "12.3", " 10"],
  },
  {
    label: "logical time nanos integer",
    spec: {
      name: "logicalTimeNanosInt",
      type: "long",
      logicalType: "time-nanos",
    },
    valid: ["0", "86399999999999"],
    invalid: ["-1", "12.3", " 10"],
  },
  {
    label: "logical duration string",
    spec: {
      name: "logicalDurationString",
      type: "string",
      logicalType: "duration",
    },
    valid: ["P1DT2H", "PT0.5S"],
    invalid: ["P", "PT", " PT1S"],
  },
  {
    label: "logical decimal string",
    spec: { name: "logicalDecimal", type: "string", logicalType: "decimal" },
    valid: ["123.45", "-0.01"],
    invalid: ["1e2", "abc"],
  },
  {
    label: "logical decimal bytes",
    spec: {
      name: "logicalDecimalBytes",
      type: "bytes",
      logicalType: "decimal",
      precision: 6,
      scale: 2,
    },
    valid: ["00", "0A FF", "FF 10 00", "123.45", "-0.01", "AA=="],
    invalid: ["A===", "GG", "1e2"],
  },
  {
    label: "logical decimal fixed",
    spec: {
      name: "logicalDecimalFixed",
      type: "fixed",
      size: 4,
      logicalType: "decimal",
      precision: 6,
      scale: 2,
    },
    valid: ["00 00 00 00", "01 02 03 04", "0.00", "123.45"],
    invalid: ["99.999", "GG 00 00 00", "AA=="],
  },
  {
    label: "logical duration bytes",
    spec: {
      name: "logicalDurationBytes",
      type: "bytes",
      logicalType: "duration",
    },
    valid: [
      "00 00 00 00 00 00 00 00 00 00 00 00",
      "01 02 03 04 05 06 07 08 09 0A 0B 0C",
    ],
    invalid: [
      "GG 00 00 00 00 00 00 00 00 00 00 00",
      "00 00 00 00 00 00 00 00 00 00 00",
    ],
  },
  {
    label: "logical duration fixed",
    spec: {
      name: "logicalDurationFixed",
      type: "fixed",
      size: 12,
      logicalType: "duration",
    },
    valid: ["00 00 00 00 00 00 00 00 00 00 00 00"],
    invalid: [
      "GG 00 00 00 00 00 00 00 00 00 00 00",
      "00 00 00 00 00 00 00 00 00 00 00",
    ],
  },
  {
    label: "logical uuid string",
    spec: { name: "logicalUuid", type: "string", logicalType: "uuid" },
    valid: ["550e8400-e29b-41d4-a716-446655440000"],
    invalid: ["not-a-uuid", "550e8400e29b41d4a716446655440000"],
  },
];

test("validateValueAgainstSpec enforces default regexes", () => {
  CASES.forEach(({ label, spec, valid, invalid }) => {
    valid.forEach((value) => assertValid(spec, value, label));
    invalid.forEach((value) => assertInvalid(spec, value, label));
  });
});

test("validateValueAgainstSpec enforces Avro int bounds", () => {
  const spec = {
    name: "avroInt",
    type: "int",
    avroType: "int",
    avroMin: String(-(2 ** 31)),
    avroMax: String(2 ** 31 - 1),
    min: -(2 ** 31),
    max: 2 ** 31 - 1,
  };

  assert.equal(validateValueAgainstSpec(String(2 ** 31 - 1), spec).ok, true);
  const overflow = validateValueAgainstSpec(String(2 ** 31), spec);
  assert.equal(overflow.ok, false);
  assert.match(overflow.msg, /Avro 'int'/);

  const underflow = validateValueAgainstSpec(String(-(2 ** 31) - 1), spec);
  assert.equal(underflow.ok, false);
  assert.match(underflow.msg, /Avro 'int'/);
});

test("validateValueAgainstSpec enforces Avro long bounds with BigInt", () => {
  const min = BigInt("-9223372036854775808");
  const max = BigInt("9223372036854775807");
  const spec = {
    name: "avroLong",
    type: "long",
    avroType: "long",
    avroMin: String(min),
    avroMax: String(max),
  };

  assert.equal(validateValueAgainstSpec(String(max), spec).ok, true);
  const above = validateValueAgainstSpec(String(max + 1n), spec);
  assert.equal(above.ok, false);
  assert.match(above.msg, /Avro 'long'/);

  const below = validateValueAgainstSpec(String(min - 1n), spec);
  assert.equal(below.ok, false);
  assert.match(below.msg, /Avro 'long'/);
});

test("validateValueAgainstSpec enforces const equality", () => {
  const spec = { name: "group", type: "string", const: "phb.group" };
  assertValid(spec, "phb.group", "const string");
  assertInvalid(spec, "phb.other", "const string");
});

test("validateValueAgainstSpec respects required null allowances", () => {
  const nullSpec = { name: "nullField", type: "null", required: true };
  assert.equal(validateValueAgainstSpec("", nullSpec).ok, true);
  assert.equal(validateValueAgainstSpec("null", nullSpec).ok, true);

  const nullableSpec = {
    name: "nullableField",
    type: "string",
    required: true,
    nullable: true,
  };
  assert.equal(validateValueAgainstSpec("", nullableSpec).ok, true);

  const requiredSpec = { name: "nonNullField", type: "string", required: true };
  const missing = validateValueAgainstSpec("", requiredSpec);
  assert.equal(missing.ok, false);
  assert.equal(missing.msg, "“nonNullField” is required.");
});

test("coerceBySpec returns constant literal values", () => {
  const spec = { name: "region", type: "string", const: "us-west-2" };
  const coerced = coerceBySpec("ignored", spec);
  assert.equal(coerced, "us-west-2");
});

test("coerceBySpec enforces Avro int bounds", () => {
  const spec = {
    name: "limitInt",
    type: "int",
    avroType: "int",
    avroMin: String(-(2 ** 31)),
    avroMax: String(2 ** 31 - 1),
    min: -(2 ** 31),
    max: 2 ** 31 - 1,
  };

  assert.equal(coerceBySpec(String(2 ** 31 - 1), spec), 2 ** 31 - 1);
  assert.throws(() => coerceBySpec(String(2 ** 31), spec), /Avro 'int'/);
});

test("coerceBySpec enforces Avro long bounds", () => {
  const min = BigInt("-9223372036854775808");
  const max = BigInt("9223372036854775807");
  const spec = {
    name: "limitLong",
    type: "long",
    avroType: "long",
    avroMin: String(min),
    avroMax: String(max),
  };

  assert.equal(coerceBySpec(String(max), spec), Number(max));
  assert.throws(() => coerceBySpec(String(max + 1n), spec), /Avro 'long'/);
  assert.throws(() => coerceBySpec(String(min - 1n), spec), /Avro 'long'/);
});

test("coerceBySpec decodes bytes values into numeric arrays", () => {
  const spec = { name: "payload", type: "bytes" };
  assert.deepEqual(Array.from(coerceBySpec("41 42 43", spec)), [65, 66, 67]);
  assert.deepEqual(Array.from(coerceBySpec("", spec)), []);
});

test("coerceBySpec surfaces invalid hex for bytes fields", () => {
  const spec = { name: "payload", type: "bytes" };
  assert.throws(() => coerceBySpec("GG", spec), /hexadecimal/);
});

test("coerceBySpec accepts decimal literals for decimal byte fields", () => {
  const spec = {
    name: "price",
    type: "bytes",
    logicalType: "decimal",
    precision: 10,
    scale: 4,
  };
  const coerced = coerceBySpec("123.45", spec);
  assert.deepEqual(Array.from(coerced), [0x12, 0xd6, 0x44]);
});

test("coerceBySpec pads fixed decimal byte values to the declared size", () => {
  const spec = {
    name: "balance",
    type: "fixed",
    logicalType: "decimal",
    precision: 6,
    scale: 2,
    size: 4,
  };
  const coerced = coerceBySpec("123.45", spec);
  assert.deepEqual(Array.from(coerced), [0x00, 0x00, 0x30, 0x39]);
});

test("coerceBySpec preserves JSON null placeholders but normalizes Avro nulls", () => {
  const spec = { name: "nullableOnly", path: "nullableOnly", type: "null" };
  const originalKind = vm.runInContext("CURRENT.kind", sandbox);

  const restoreLiteral =
    originalKind === undefined
      ? "void 0"
      : originalKind === null
        ? "null"
        : JSON.stringify(String(originalKind));

  try {
    vm.runInContext("CURRENT.kind = 'json';", sandbox);
    assert.equal(
      coerceBySpec("", spec),
      "",
      "JSON null-only fields should keep the empty placeholder",
    );

    vm.runInContext("CURRENT.kind = 'avro';", sandbox);
    assert.equal(
      coerceBySpec("", spec),
      null,
      "Avro null-only fields should normalize to null",
    );
  } finally {
    vm.runInContext(`CURRENT.kind = ${restoreLiteral};`, sandbox);
  }
});

test("coerceBySpec coerces ISO timestamp-millis literals to epoch milliseconds", () => {
  const spec = {
    name: "eventTime",
    type: "long",
    avroType: "long",
    logicalType: "timestamp-millis",
  };
  const literal = "2024-06-01T07:08:09.987+00:00";
  const expected = Date.UTC(2024, 5, 1, 7, 8, 9) + 987;
  assert.equal(coerceBySpec(literal, spec), expected);
});

test("coerceBySpec coerces ISO timestamp-micros literals to epoch microseconds", () => {
  const spec = {
    name: "eventTime",
    type: "long",
    avroType: "long",
    logicalType: "timestamp-micros",
  };
  const literal = "2024-06-01T07:08:09.987654+00:00";
  const baseMillis = Date.UTC(2024, 5, 1, 7, 8, 9);
  const expected = baseMillis * 1000 + 987654;
  assert.equal(coerceBySpec(literal, spec), expected);
});

test("coerceBySpec coerces ISO date literals for Avro date logical type", () => {
  const spec = {
    name: "eventDate",
    type: "int",
    avroType: "int",
    logicalType: "date",
  };
  const literal = "2024-06-01";
  const expected = Math.trunc(Date.UTC(2024, 5, 1) / 86_400_000);
  assert.equal(coerceBySpec(literal, spec), expected);
});

test("coerceBySpec coerces ISO time literals for Avro time-millis logical type", () => {
  const spec = {
    name: "eventTime",
    type: "int",
    avroType: "int",
    logicalType: "time-millis",
  };
  const literal = "07:08:09.654000";
  const expected = (7 * 3600 + 8 * 60 + 9) * 1000 + 654;
  assert.equal(coerceBySpec(literal, spec), expected);
});

test("renderMergedFormTree reflects schema metadata name", () => {
  const sandbox = loadAppSandbox();
  vm.runInContext(
    'CURRENT.kind = null; CURRENT.ast = null; CURRENT.flattened_schema = null; CURRENT.fields = []; CURRENT.metadata = {}; treePane.innerHTML = "";',
    sandbox,
  );

  const treePane = sandbox.document.getElementById("treePane");

  vm.runInContext("renderMergedFormTree();", sandbox);
  assert.equal(treePane.innerHTML, "");
  assert.ok(
    treePane.hasAttribute("hidden"),
    "tree pane should remain hidden before a schema loads",
  );

  vm.runInContext(
    'CURRENT.kind = "json"; CURRENT.metadata = {}; CURRENT.fields = [{ path: "foo", name: "foo" }]; renderMergedFormTree();',
    sandbox,
  );
  assert.ok(
    !treePane.hasAttribute("hidden"),
    "tree pane should be visible once a schema loads",
  );
  assert.equal(
    treePane.innerHTML,
    '<div class="tree-header"><h3>Schema & Values [JSON]</h3><h5 class="schema-hint-inline">Input area tinted blue - Represent byte fields&rsquo; data entry</h5></div>',
  );

  vm.runInContext(
    'CURRENT.metadata = { name: "Customer Schema" }; CURRENT.kind = "json"; CURRENT.fields = [{ path: "foo", name: "foo" }]; renderMergedFormTree();',
    sandbox,
  );
  assert.equal(
    treePane.innerHTML,
    '<div class="tree-header"><h3>Schema & Values [Customer Schema] [JSON]</h3><h5 class="schema-hint-inline">Input area tinted blue - Represent byte fields&rsquo; data entry</h5></div>',
  );

  vm.runInContext(
    'CURRENT.metadata = { name: "A & B" }; CURRENT.kind = "avro"; CURRENT.fields = [{ path: "foo", name: "foo" }]; renderMergedFormTree();',
    sandbox,
  );
  assert.equal(
    treePane.innerHTML,
    '<div class="tree-header"><h3>Schema & Values [A &amp; B] [AVRO]</h3><h5 class="schema-hint-inline">Input area tinted blue - Represent byte fields&rsquo; data entry</h5></div>',
  );
});

test("renderMergedFormTree tolerates missing kind when schema structure exists", () => {
  const sandbox = loadAppSandbox();
  vm.runInContext(
    'CURRENT.kind = null; CURRENT.ast = null; CURRENT.flattened_schema = null; CURRENT.fields = []; CURRENT.metadata = {}; treePane.innerHTML = "";',
    sandbox,
  );

  const treePane = sandbox.document.getElementById("treePane");

  vm.runInContext(
    'CURRENT.kind = null; CURRENT.metadata = { schema_type: "json" }; CURRENT.fields = [{ path: "foo", name: "foo" }]; renderMergedFormTree();',
    sandbox,
  );

  assert.equal(
    treePane.innerHTML,
    '<div class="tree-header"><h3>Schema & Values [JSON]</h3><h5 class="schema-hint-inline">Input area tinted blue - Represent byte fields&rsquo; data entry</h5></div>',
  );
  assert.ok(!treePane.hasAttribute("hidden"), "tree pane should be visible even without kind metadata");

  vm.runInContext(
    'CURRENT.kind = null; CURRENT.metadata = {}; CURRENT.fields = [{ path: "foo", name: "foo" }]; renderMergedFormTree();',
    sandbox,
  );

  assert.equal(
    treePane.innerHTML,
    '<div class="tree-header"><h3>Schema & Values</h3><h5 class="schema-hint-inline">Input area tinted blue - Represent byte fields&rsquo; data entry</h5></div>',
  );
  assert.ok(
    !treePane.hasAttribute("hidden"),
    "tree pane should stay visible when schema structure exists despite missing metadata",
  );
});

test("clearUI repopulates tree header and hint after reset", () => {
  const treePane = sandboxDocument.getElementById("treePane");
  treePane.innerHTML = "<span>old</span>";

  vm.runInContext(
    'CURRENT.kind = "json"; CURRENT.fields = [{ path: "foo", name: "foo" }]; CURRENT.metadata = { name: "Old Schema" };',
    sandbox,
  );

  clearUI();
  assert.equal(
    treePane.innerHTML,
    "",
    "tree pane content should reset when clearing UI",
  );
  assert.ok(
    treePane.hasAttribute("hidden"),
    "tree pane should be hidden until a schema loads",
  );
});

test("resetAppForFreshNavigation clears cached registry state and UI", () => {
  const treePane = sandboxDocument.getElementById("treePane");
  const kafkaPreview = sandboxDocument.getElementById("kafkaMessagePreview");
  const statusMsg = sandboxDocument.getElementById("statusMsg");
  const btnClientLoad = sandboxDocument.getElementById("btnClientLoad");
  const btnConnect = sandboxDocument.getElementById("btnConnect");
  const btnSend = sandboxDocument.getElementById("btnSend");
  const kafkaTopicInput = sandboxDocument.getElementById("kafkaTopic");
  const kafkaKeyInput = sandboxDocument.getElementById("kafkaKey");
  const kafkaTopicList = sandboxDocument.getElementById("kafkaTopicList");
  const kafkaPartitionInput = sandboxDocument.getElementById("kafkaPartition");
  const clientPropsInput = sandboxDocument.getElementById("clientPropsFile");
  const appPropsFileInput = sandboxDocument.getElementById("appPropsFile");
  const messageCheckbox = sandboxDocument.getElementById(
    "chkAppPropsMessageHeader",
  );
  const kafkaCheckbox = sandboxDocument.getElementById(
    "chkAppPropsKafkaHeader",
  );

  treePane.innerHTML = '<div class="tree-header">Old Tree</div>';
  kafkaPreview.textContent = "old preview payload";
  kafkaPreview.dataset.tip = "old tip";
  statusMsg.textContent = "Loaded schema";
  btnClientLoad.disabled = false;
  btnConnect.disabled = false;
  btnSend.disabled = false;
  kafkaTopicInput.value = "orders";
  kafkaKeyInput.value = "abc123";
  kafkaTopicList.innerHTML = '<option value="orders"></option>';
  kafkaPartitionInput.value = "3";
  kafkaPartitionInput.innerHTML = '<option value="3">3</option>';
  clientPropsInput.value = "client.properties";
  appPropsFileInput.value = "appProps.json";
  messageCheckbox.checked = true;
  kafkaCheckbox.checked = true;

  vm.runInContext(
    `
      registryState.sessionId = 'session-1';
      registryState.selectedSubject = 'subject-1';
      registryState.availableTopics = ['orders'];
    `,
    sandbox,
  );

  resetAppForFreshNavigation();

  assert.equal(treePane.innerHTML, "", "tree pane should clear header content");
  assert.ok(
    treePane.hasAttribute("hidden"),
    "tree pane should be hidden after reset",
  );
  assert.ok(
    !("tip" in kafkaPreview.dataset),
    "preview tooltip should be cleared",
  );
  assert.ok(
    kafkaPreview.textContent.includes("Kafka payload preview will appear here"),
    "preview placeholder should be restored",
  );
  assert.equal(statusMsg.textContent, "Ready.");
  assert.equal(btnClientLoad.disabled, true);
  assert.equal(btnConnect.disabled, true);
  assert.equal(btnSend.disabled, true);
  assert.equal(kafkaTopicInput.value, "");
  assert.equal(kafkaKeyInput.value, "");
  assert.equal(kafkaTopicList.innerHTML, "");
  assert.equal(kafkaPartitionInput.value, "");
  assert.equal(clientPropsInput.value, "");
  assert.equal(appPropsFileInput.value, "");
  assert.equal(messageCheckbox.checked, false);
  assert.equal(kafkaCheckbox.checked, false);
  const registrySnapshot = vm.runInContext(
    `({
      sessionId: registryState.sessionId,
      selectedSubject: registryState.selectedSubject,
      availableTopics: Array.isArray(registryState.availableTopics)
        ? registryState.availableTopics.slice()
        : [],
      subjectByTopicSize: registryState.subjectByTopic instanceof Map
        ? registryState.subjectByTopic.size
        : 0,
    })`,
    sandbox,
  );

  assert.equal(registrySnapshot.sessionId, null);
  assert.equal(registrySnapshot.selectedSubject, "");
  assert.ok(Array.isArray(registrySnapshot.availableTopics));
  assert.equal(registrySnapshot.availableTopics.length, 0);
  assert.equal(registrySnapshot.subjectByTopicSize, 0);
});

test("handleLoadResponse persists metadata onto CURRENT", async () => {
  const sandbox = loadAppSandbox();
  vm.runInContext(
    'CURRENT.kind = null; CURRENT.ast = null; CURRENT.flattened_schema = null; CURRENT.fields = []; CURRENT.metadata = {}; treePane.innerHTML = "";',
    sandbox,
  );

  const treePane = sandbox.document.getElementById("treePane");
  const response = {
    ok: true,
    async json() {
      return {
        kind: "json",
        ast: {},
        flattened_schema: {},
        fields: [],
        metadata: { name: "Inline Schema" },
      };
    },
  };

  await sandbox.handleLoadResponse(response);
  const storedName = vm.runInContext("CURRENT.metadata.name", sandbox);
  assert.equal(storedName, "Inline Schema");
  assert.equal(
    treePane.innerHTML,
    '<div class="tree-header"><h3>Schema & Values [Inline Schema] [JSON]</h3><h5 class="schema-hint-inline">Input area tinted blue - Represent byte fields&rsquo; data entry</h5></div>',
  );
});
