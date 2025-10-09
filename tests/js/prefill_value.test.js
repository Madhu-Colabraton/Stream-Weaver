const { test } = require("node:test");
const assert = require("node:assert/strict");
const vm = require("node:vm");

const {
  loadAppSandbox,
  resetSandboxSeed,
} = require("./helpers/load_app_sandbox");
const { loadAppSandbox: loadDomAppSandbox } = require("./helpers/app_sandbox");

const sandbox = loadAppSandbox();
const {
  prefillValue,
  validateValueAgainstSpec,
  decodeBase64ToBytes,
  hexStringToBytes,
  serializeExportPayload,
} = sandbox;

function resetSeed() {
  resetSandboxSeed(sandbox);
}

function loadTreeSandbox() {
  return loadDomAppSandbox({
    initialElements: {
      treePane: {
        querySelectorAll(selector) {
          if (!selector || typeof selector !== "string") return [];
          const trimmed = selector.trim();
          const matches = [];
          if (trimmed !== "[data-path]") return matches;
          const walk = (node) => {
            if (!node || typeof node !== "object") return;
            if (
              node.dataset &&
              Object.prototype.hasOwnProperty.call(node.dataset, "path")
            ) {
              matches.push(node);
            }
            const children = Array.isArray(node.children) ? node.children : [];
            children.forEach(walk);
          };
          walk(this);
          return matches;
        },
      },
    },
  });
}

test("prefillValue generates ISO 8601 durations for duration format", () => {
  resetSeed();
  const spec = {
    name: "durationField",
    path: "durationField",
    type: "string",
    format: "duration",
  };
  const value = prefillValue(spec);
  assert.equal(
    value,
    "P1DT2H3M4S",
    "prefillValue should return a sample ISO 8601 duration",
  );
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(
    result.ok,
    true,
    `prefill should satisfy validation: ${result.msg || ""}`,
  );
});

test("prefillValue honours JSON Schema const literals", () => {
  resetSeed();
  const spec = {
    name: "group",
    path: "group",
    type: "string",
    const: "phb.group",
  };
  const value = prefillValue(spec);
  assert.equal(
    value,
    "phb.group",
    "const fields should be prefilled with the declared literal",
  );
  const okResult = validateValueAgainstSpec(value, { ...spec });
  assert.equal(
    okResult.ok,
    true,
    `const literal should validate: ${okResult.msg || ""}`,
  );
  const badResult = validateValueAgainstSpec("phb.other", { ...spec });
  assert.equal(
    badResult.ok,
    false,
    "different value should fail const validation",
  );
});

test("prefillValue prefers const over other defaults", () => {
  resetSeed();
  const spec = {
    name: "mode",
    path: "mode",
    type: "string",
    const: "locked",
    default: "open",
  };
  const value = prefillValue(spec);
  assert.equal(
    value,
    "locked",
    "const literal should override other default-based prefills",
  );
});

test("prefillValue surfaces literal null defaults for nullable schemas", () => {
  resetSeed();
  const spec = {
    name: "maybe",
    path: "maybe",
    type: ["null", "string"],
    nullable: true,
    default: null,
  };
  const value = prefillValue(spec);
  assert.equal(
    value,
    "null",
    'initial prefill should emit the literal "null" string',
  );
});

test("prefillValue skips literal null defaults when regenerating samples", () => {
  resetSeed();
  const spec = {
    name: "maybe",
    path: "maybe",
    type: ["null", "string"],
    nullable: true,
    default: null,
  };
  const regenerateContext = {
    skipSchemaDefaults: true,
    preferRandomNumericDefaults: true,
  };
  const regenerated = prefillValue(spec, regenerateContext);
  assert.equal(
    typeof regenerated,
    "string",
    "regeneration should still produce a string sample",
  );
  assert.notEqual(
    regenerated,
    "null",
    "regeneration should avoid the literal null default",
  );
});

test("prefillValue produces ULID samples for ulid format", () => {
  resetSeed();
  const spec = {
    name: "recordId",
    path: "recordId",
    type: "string",
    format: "ulid",
  };
  const value = prefillValue(spec);
  assert.match(
    value,
    /^[0-9A-HJKMNP-TV-Z]{26}$/,
    "ULID samples should match the ULID pattern",
  );
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(
    result.ok,
    true,
    `ULID sample should validate: ${result.msg || ""}`,
  );
});

test("prefillValue produces base64 for byte string format", () => {
  resetSeed();
  const spec = {
    name: "payload",
    path: "payload",
    type: "string",
    format: "byte",
  };
  const value = prefillValue(spec);
  assert.ok(
    typeof value === "string" && value.length > 0,
    "prefill should return a base64 string",
  );
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(
    result.ok,
    true,
    `prefill should satisfy validation: ${result.msg || ""}`,
  );
  const bytes = decodeBase64ToBytes(value);
  assert.ok(Array.isArray(bytes), "decoded value should be an array of bytes");
  assert.ok(bytes.length > 0, "decoded byte array should not be empty");
});

test("decodeBase64ToBytes rejects invalid characters in prefixed payloads", () => {
  assert.throws(
    () => decodeBase64ToBytes("base64:////!"),
    /Invalid base64/,
    "prefixed payloads with stray characters should throw",
  );
});

test("decodeBase64ToBytes rejects empty prefixed payloads", () => {
  assert.throws(
    () => decodeBase64ToBytes("base64:   "),
    /Invalid base64/,
    "prefixed payloads without data should throw",
  );
});

test("prefillValue encodes 12-byte payloads for duration logical bytes", () => {
  resetSeed();
  const spec = {
    name: "durationBytes",
    path: "durationBytes",
    type: "bytes",
    logicalType: "duration",
  };
  const value = prefillValue(spec);
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(
    result.ok,
    true,
    `prefill should satisfy validation: ${result.msg || ""}`,
  );
  const bytes = hexStringToBytes(value);
  assert.equal(
    bytes.length,
    12,
    "duration logical bytes should decode to 12 bytes",
  );
});

test("prefillValue treats decimal logical bytes as hexadecimal payloads", () => {
  resetSeed();
  const spec = {
    name: "priceDecimalBytes",
    path: "priceDecimalBytes",
    type: "bytes",
    logicalType: "decimal",
    precision: 10,
    scale: 2,
  };
  const value = prefillValue(spec);
  assert.match(
    value,
    /^[0-9a-fA-F]{2}(?:\s[0-9a-fA-F]{2})*$/,
    "decimal logical bytes should render as spaced hex",
  );
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(
    result.ok,
    true,
    `hex sample should validate: ${result.msg || ""}`,
  );
  const bytes = hexStringToBytes(value);
  assert.ok(
    Array.isArray(bytes) && bytes.length > 0,
    "hex sample should decode to byte array",
  );
});

test("prefillValue can bypass numeric defaults when requested", () => {
  resetSeed();
  const spec = {
    name: "amount",
    path: "amount",
    type: "number",
    default: 123.4567,
  };

  const baseline = prefillValue(spec);
  assert.equal(
    baseline,
    "123.4567",
    "initial prefill should honour numeric defaults",
  );

  resetSeed();
  const overrideContext = {
    preferRandomNumericDefaults: true,
    skipSchemaDefaults: true,
  };
  const regenerated = prefillValue(spec, overrideContext);
  assert.notEqual(
    String(regenerated),
    String(spec.default),
    "regeneration mode should not return the numeric default",
  );

  const validation = validateValueAgainstSpec(regenerated, { ...spec });
  assert.equal(
    validation.ok,
    true,
    `regenerated value should satisfy numeric validation: ${validation.msg || ""}`,
  );
});

test("prefillValue skips string defaults when regenerating samples", () => {
  resetSeed();
  const spec = {
    name: "nickname",
    path: "nickname",
    type: "string",
    default: "captain",
  };

  const baseline = prefillValue(spec);
  assert.equal(
    baseline,
    spec.default,
    "initial prefill should honour string defaults",
  );

  resetSeed();
  const regenerateContext = {
    skipSchemaDefaults: true,
    preferRandomNumericDefaults: true,
  };
  const regenerated = prefillValue(spec, regenerateContext);
  assert.equal(
    typeof regenerated,
    "string",
    "regenerated value should be a string",
  );
  assert.notEqual(
    regenerated,
    spec.default,
    "regeneration should not reuse the string default",
  );

  const validation = validateValueAgainstSpec(regenerated, { ...spec });
  assert.equal(
    validation.ok,
    true,
    `regenerated value should satisfy string validation: ${validation.msg || ""}`,
  );
});

test("prefillValue skips boolean defaults when regenerating samples", () => {
  resetSeed();
  const spec = {
    name: "flag",
    path: "flag",
    type: "boolean",
    default: false,
  };

  const baseline = prefillValue(spec);
  assert.equal(
    baseline,
    "false",
    "initial prefill should honour boolean defaults",
  );

  resetSeed();
  const regenerateContext = {
    skipSchemaDefaults: true,
    preferRandomNumericDefaults: true,
  };
  const regenerated = prefillValue(spec, regenerateContext);
  assert.ok(
    ["true", "false"].includes(regenerated),
    "regenerated value should be boolean-like",
  );
  assert.notEqual(
    regenerated,
    baseline,
    "regeneration should not reuse the boolean default",
  );

  const validation = validateValueAgainstSpec(regenerated, { ...spec });
  assert.equal(
    validation.ok,
    true,
    `regenerated value should satisfy boolean validation: ${validation.msg || ""}`,
  );
});

test("prefillValue skips object defaults when regenerating samples", () => {
  resetSeed();
  const spec = {
    name: "config",
    path: "config",
    type: "object",
    default: { enabled: true },
  };

  const baseline = prefillValue(spec);
  assert.equal(
    baseline,
    JSON.stringify(spec.default),
    "initial prefill should honour object defaults",
  );

  resetSeed();
  const regenerateContext = {
    skipSchemaDefaults: true,
    preferRandomNumericDefaults: true,
  };
  const regenerated = prefillValue(spec, regenerateContext);
  assert.equal(
    typeof regenerated,
    "string",
    "regenerated value should be serialized JSON",
  );
  assert.notEqual(
    regenerated,
    baseline,
    "regeneration should not reuse the object default",
  );

  const validation = validateValueAgainstSpec(regenerated, { ...spec });
  assert.equal(
    validation.ok,
    true,
    `regenerated value should satisfy object validation: ${validation.msg || ""}`,
  );
});

test("prefillValue skips array defaults when regenerating samples", () => {
  resetSeed();
  const spec = {
    name: "items",
    path: "items",
    type: "array",
    items: { type: "string" },
    default: ["default-item"],
  };

  const baseline = prefillValue(spec);
  assert.equal(
    baseline,
    JSON.stringify(spec.default),
    "initial prefill should honour array defaults",
  );

  resetSeed();
  const regenerateContext = {
    skipSchemaDefaults: true,
    preferRandomNumericDefaults: true,
  };
  const regenerated = prefillValue(spec, regenerateContext);
  assert.equal(
    typeof regenerated,
    "string",
    "regenerated value should be serialized JSON",
  );
  assert.notEqual(
    regenerated,
    baseline,
    "regeneration should not reuse the array default",
  );

  const validation = validateValueAgainstSpec(regenerated, { ...spec });
  assert.equal(
    validation.ok,
    true,
    `regenerated value should satisfy array validation: ${validation.msg || ""}`,
  );
});

test("prefillValue skips map defaults when regenerating samples", () => {
  resetSeed();
  const spec = {
    name: "translations",
    path: "translations",
    type: "map",
    values: { type: "string" },
    default: { en: "hello" },
  };

  const baseline = prefillValue(spec);
  assert.equal(
    baseline,
    JSON.stringify(spec.default),
    "initial prefill should honour map defaults",
  );

  resetSeed();
  const regenerateContext = {
    skipSchemaDefaults: true,
    preferRandomNumericDefaults: true,
  };
  const regenerated = prefillValue(spec, regenerateContext);
  assert.equal(
    typeof regenerated,
    "string",
    "regenerated value should be serialized JSON",
  );
  assert.notEqual(
    regenerated,
    baseline,
    "regeneration should not reuse the map default",
  );

  const validation = validateValueAgainstSpec(regenerated, { ...spec });
  assert.equal(
    validation.ok,
    true,
    `regenerated value should satisfy map validation: ${validation.msg || ""}`,
  );
});

test("prefillValue skips binary defaults when regenerating samples", () => {
  resetSeed();
  const spec = {
    name: "payloadHex",
    path: "payloadHex",
    type: "bytes",
    default: "AA BB CC DD",
  };

  const baseline = prefillValue(spec);
  assert.equal(
    baseline,
    "AA BB CC DD",
    "initial prefill should honour binary defaults",
  );

  resetSeed();
  const regenerateContext = {
    skipSchemaDefaults: true,
    preferRandomNumericDefaults: true,
  };
  const regenerated = prefillValue(spec, regenerateContext);
  assert.equal(
    typeof regenerated,
    "string",
    "regenerated value should be a hex string",
  );
  assert.notEqual(
    regenerated,
    baseline,
    "regeneration should not reuse the binary default",
  );

  const validation = validateValueAgainstSpec(regenerated, { ...spec });
  assert.equal(
    validation.ok,
    true,
    `regenerated value should satisfy binary validation: ${validation.msg || ""}`,
  );
});

test("prefillValue provides sample hostnames for hostname format", () => {
  resetSeed();
  const spec = {
    name: "host",
    path: "host",
    type: "string",
    format: "hostname",
  };
  const value = prefillValue(spec);
  assert.equal(value, "example.com", "hostname samples should use example.com");
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(
    result.ok,
    true,
    `hostname sample should validate: ${result.msg || ""}`,
  );
});

test("prefillValue provides sample IPv4 addresses", () => {
  resetSeed();
  const spec = { name: "ipv4", path: "ipv4", type: "string", format: "ipv4" };
  const value = prefillValue(spec);
  assert.equal(
    value,
    "192.0.2.1",
    "IPv4 samples should use documentation address",
  );
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(
    result.ok,
    true,
    `IPv4 sample should validate: ${result.msg || ""}`,
  );
});

test("prefillValue provides sample IPv6 addresses", () => {
  resetSeed();
  const spec = { name: "ipv6", path: "ipv6", type: "string", format: "ipv6" };
  const value = prefillValue(spec);
  assert.equal(
    value,
    "2001:db8::1",
    "IPv6 samples should use documentation address",
  );
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(
    result.ok,
    true,
    `IPv6 sample should validate: ${result.msg || ""}`,
  );
});

test("prefillValue samples optional decimal cent patterns", () => {
  resetSeed();
  const spec = {
    name: "amount",
    path: "amount",
    type: "string",
    required: false,
    pattern: "^-?(?:0|[1-9]\\\d*)\\.\\d{2}$",
  };
  const value = prefillValue(spec);
  assert.equal(typeof value, "string", "prefill should yield a string");
  assert.ok(
    /^\-?(?:0|[1-9]\d*)\.\d{2}$/.test(value),
    "decimal cents sample should match pattern",
  );
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(
    result.ok,
    true,
    `decimal cents sample should validate: ${result.msg || ""}`,
  );
});

test("prefillValue replaces empty defaults with semantic versions when required by pattern", () => {
  resetSeed();
  const semverPattern =
    "^(?:0|[1-9]\\d*)\\.(?:0|[1-9]\\d*)\\.(?:0|[1-9]\\d*)(?:-[0-9A-Za-z-]+(?:\\.[0-9A-Za-z-]+)*)?(?:\\+[0-9A-Za-z-]+(?:\\.[0-9A-Za-z-]+)*)?$";
  const spec = {
    name: "schemaVersion",
    path: "schemaVersion",
    type: "string",
    default: "",
    pattern: semverPattern,
  };
  const value = prefillValue(spec);
  assert.equal(typeof value, "string", "prefill should yield a string value");
  assert.notEqual(
    value,
    "",
    "prefill should not keep an empty default when the pattern is more specific",
  );
  const versionRegex = new RegExp(semverPattern);
  assert.ok(
    versionRegex.test(value),
    "prefill should satisfy the semantic version pattern",
  );
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(
    result.ok,
    true,
    `semantic version sample should validate: ${result.msg || ""}`,
  );
});

test("prefillValue produces literal alternatives for simple pattern choices", () => {
  resetSeed();
  const spec = {
    name: "status_code",
    path: "status_code",
    type: "string",
    pattern: "^(?:100|200|300)$",
  };
  const value = prefillValue(spec);
  assert.equal(
    value,
    "100",
    "prefill should pick the first literal alternative",
  );
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(
    result.ok,
    true,
    `literal alternative sample should validate: ${result.msg || ""}`,
  );
});

test("prefillValue honours multipleOf constraints for decimals", () => {
  resetSeed();
  const spec = {
    name: "decimal",
    path: "decimal",
    type: "number",
    multipleOf: 0.25,
    minimum: 0.5,
  };
  const value = prefillValue(spec);
  const numeric = Number(value);
  assert.ok(Number.isFinite(numeric), "prefill should yield a numeric string");
  const quotient = numeric / 0.25;
  const nearest = Math.round(quotient);
  assert.ok(
    Math.abs(quotient - nearest) <= 1e-9,
    "value should be a multiple of 0.25",
  );
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(
    result.ok,
    true,
    `multipleOf sample should validate: ${result.msg || ""}`,
  );
});

test("validateValueAgainstSpec accepts blanks for nullable fields", () => {
  const spec = {
    name: "nullable",
    path: "nullable",
    type: "string",
    nullable: true,
  };
  const result = validateValueAgainstSpec("", spec);
  assert.equal(
    result.ok,
    true,
    "empty string should be accepted when field is nullable",
  );
});

test("prefillValue supplies temporal numbers for local timestamp nanos logical type", () => {
  resetSeed();
  const spec = {
    name: "ts",
    path: "ts",
    type: "long",
    logicalType: "local-timestamp-nanos",
  };
  const value = prefillValue(spec);
  assert.equal(typeof value, "string", "prefill should yield a numeric string");
  const big = BigInt(value);
  assert.ok(big > 0n, "sample local timestamp nanos should be positive");
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(
    result.ok,
    true,
    `local timestamp nanos sample should validate: ${result.msg || ""}`,
  );
});

test("prefillValue generates nested JSON for Avro compound fields", () => {
  resetSeed();
  const avroSchema = {
    type: "record",
    name: "example",
    fields: [
      {
        name: "user",
        type: {
          type: "record",
          name: "user_record",
          fields: [
            { name: "user_id", type: "int", default: 1 },
            { name: "name", type: "string" },
            { name: "active", type: "boolean", default: true },
          ],
        },
      },
      {
        name: "numbers",
        type: { type: "array", items: "int" },
      },
      {
        name: "user_map",
        type: {
          type: "map",
          values: {
            type: "record",
            name: "user_map_record",
            fields: [
              { name: "user_id", type: "long", default: 0 },
              { name: "email", type: "string" },
            ],
          },
        },
      },
    ],
  };
  sandbox.__SCHEMA__ = avroSchema;
  vm.runInContext('CURRENT.kind = "avro";', sandbox);
  vm.runInContext("CURRENT.flattened_schema = __SCHEMA__;", sandbox);
  delete sandbox.__SCHEMA__;

  const objectSpec = {
    name: "user",
    path: "user",
    type: "object",
    required: true,
    nullable: false,
  };
  const arraySpec = {
    name: "numbers",
    path: "numbers",
    type: "array",
    required: true,
    nullable: false,
  };
  const mapSpec = {
    name: "user_map",
    path: "user_map",
    type: "map",
    required: true,
    nullable: false,
  };

  const objectJson = prefillValue(objectSpec);
  const parsedObject = JSON.parse(objectJson);
  assert.equal(typeof parsedObject, "object");
  assert.ok(parsedObject !== null, "object sample should be an object");
  assert.ok(
    Object.keys(parsedObject).length > 0,
    "object sample should expose nested fields",
  );
  const objectValidation = validateValueAgainstSpec(objectJson, objectSpec);
  assert.equal(objectValidation.ok, true, "object sample should validate");

  const arrayJson = prefillValue(arraySpec);
  const parsedArray = JSON.parse(arrayJson);
  assert.ok(
    Array.isArray(parsedArray),
    "array sample should parse to an array",
  );
  assert.ok(
    parsedArray.length > 0,
    "array sample should contain at least one element",
  );
  const arrayValidation = validateValueAgainstSpec(arrayJson, arraySpec);
  assert.equal(arrayValidation.ok, true, "array sample should validate");

  const mapJson = prefillValue(mapSpec);
  const parsedMap = JSON.parse(mapJson);
  assert.equal(typeof parsedMap, "object");
  assert.ok(
    parsedMap && !Array.isArray(parsedMap),
    "map sample should be an object",
  );
  assert.ok(
    Object.keys(parsedMap).length > 0,
    "map sample should contain at least one entry",
  );
  const firstKey = Object.keys(parsedMap)[0];
  assert.equal(
    typeof parsedMap[firstKey],
    "object",
    "map value should be a nested object",
  );
  const mapValidation = validateValueAgainstSpec(mapJson, mapSpec);
  assert.equal(mapValidation.ok, true, "map sample should validate");

  vm.runInContext("CURRENT.kind = null;", sandbox);
  vm.runInContext("CURRENT.flattened_schema = null;", sandbox);
});

test("renderMergedFormTree displays literal null defaults on initial schema load", () => {
  const treeSandbox = loadTreeSandbox();
  const treePane = treeSandbox.document.getElementById("treePane");

  vm.runInContext(
    `
      CURRENT.kind = 'json';
      CURRENT.metadata = {};
      CURRENT.flattened_schema = null;
      CURRENT.fields = [{
        name: 'maybe',
        path: 'maybe',
        type: ['null', 'string'],
        nullable: true,
        default: null,
      }];
      CURRENT.seedBase = 0;
    `,
    treeSandbox,
  );

  treeSandbox.renderMergedFormTree();

  const controls = treePane
    .querySelectorAll("[data-path]")
    .filter((el) => el?.dataset && el.dataset.path === "maybe");

  assert.equal(
    controls.length,
    1,
    "tree should render a single control for the nullable field",
  );
  const [control] = controls;
  assert.equal(
    control.value,
    "null",
    "tree control should surface the literal null default on initial load",
  );
});

test("serializeExportPayload stringifies bigint payload members", () => {
  const payload = { root: 123n, branch: { leaf: 456n }, plain: "value" };
  const serialized =
    typeof serializeExportPayload === "function"
      ? serializeExportPayload(payload)
      : null;

  assert.equal(
    typeof serialized,
    "string",
    "serialization should return a string payload",
  );
  const parsed = JSON.parse(serialized);
  assert.deepEqual(parsed, {
    root: "123",
    branch: { leaf: "456" },
    plain: "value",
  });
});

test("prefillValue generates nested JSON for JSON Schema compound fields", () => {
  resetSeed();
  const jsonSchema = {
    type: "object",
    properties: {
      list: {
        type: "array",
        items: { type: "integer", minimum: 0 },
      },
      dictionary: {
        type: "object",
        patternProperties: {
          "^.*$": { type: "string", format: "email" },
        },
        additionalProperties: false,
      },
      profile: {
        type: "object",
        required: ["name"],
        properties: {
          name: { type: "string", minLength: 1 },
          email: { type: "string", format: "email" },
        },
      },
    },
  };
  sandbox.__SCHEMA__ = jsonSchema;
  vm.runInContext('CURRENT.kind = "json";', sandbox);
  vm.runInContext("CURRENT.flattened_schema = __SCHEMA__;", sandbox);
  delete sandbox.__SCHEMA__;

  const arraySpec = {
    name: "list",
    path: "list",
    type: "array",
    required: false,
    nullable: false,
  };
  const mapSpec = {
    name: "dictionary",
    path: "dictionary",
    type: "object",
    required: false,
    nullable: false,
  };
  const objectSpec = {
    name: "profile",
    path: "profile",
    type: "object",
    required: false,
    nullable: false,
  };

  const arrayJson = prefillValue(arraySpec);
  const parsedArray = JSON.parse(arrayJson);
  assert.ok(
    Array.isArray(parsedArray),
    "JSON array sample should parse to an array",
  );
  assert.ok(parsedArray.length > 0, "JSON array sample should include a value");
  const arrayValidation = validateValueAgainstSpec(arrayJson, arraySpec);
  assert.equal(arrayValidation.ok, true, "JSON array sample should validate");

  const mapJson = prefillValue(mapSpec);
  const parsedMap = JSON.parse(mapJson);
  assert.equal(typeof parsedMap, "object");
  assert.ok(
    parsedMap && !Array.isArray(parsedMap),
    "JSON map sample should be an object",
  );
  assert.ok(
    Object.keys(parsedMap).length > 0,
    "JSON map sample should provide an entry",
  );
  const mapValidation = validateValueAgainstSpec(mapJson, mapSpec);
  assert.equal(mapValidation.ok, true, "JSON map sample should validate");

  const objectJson = prefillValue(objectSpec);
  const parsedObject = JSON.parse(objectJson);
  assert.equal(typeof parsedObject, "object");
  assert.ok(
    parsedObject && !Array.isArray(parsedObject),
    "JSON object sample should be an object",
  );
  assert.ok(
    Object.keys(parsedObject).length > 0,
    "JSON object sample should expose properties",
  );
  const objectValidation = validateValueAgainstSpec(objectJson, objectSpec);
  assert.equal(objectValidation.ok, true, "JSON object sample should validate");

  vm.runInContext("CURRENT.kind = null;", sandbox);
  vm.runInContext("CURRENT.flattened_schema = null;", sandbox);
});
