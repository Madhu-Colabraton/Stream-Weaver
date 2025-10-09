const { test } = require("node:test");
const assert = require("node:assert/strict");

const { loadAppSandbox } = require("./helpers/load_app_sandbox");

const sandbox = loadAppSandbox();
const { formatValueForSpec } = sandbox;

test("formatValueForSpec renders logical timestamp integers for Date values", () => {
  const spec = {
    name: "ts",
    path: "ts",
    type: "long",
    logicalType: "timestamp-micros",
  };
  const date = new Date("2024-02-03T04:05:06.789Z");
  const formatted = formatValueForSpec(date, spec);
  const expected = (BigInt(Math.trunc(date.getTime())) * 1000n).toString();
  assert.equal(
    formatted,
    expected,
    "Date values should be rendered as epoch integers for timestamp logical types",
  );
});

test("formatValueForSpec keeps ISO output for non-integer timestamp fields", () => {
  const spec = {
    name: "ts",
    path: "ts",
    type: "string",
    logicalType: "timestamp-millis",
  };
  const date = new Date("2024-02-03T04:05:06.789Z");
  const formatted = formatValueForSpec(date, spec);
  assert.equal(
    formatted,
    date.toISOString(),
    "string timestamp fields should remain ISO encoded",
  );
});

test("formatValueForSpec renders decimal byte values as spaced hexadecimal", () => {
  const spec = {
    name: "price",
    path: "price",
    type: "bytes",
    logicalType: "decimal",
    precision: 12,
    scale: 4,
  };
  const formatted = formatValueForSpec("123.45", spec);
  assert.equal(
    formatted,
    "12 D6 44",
    "decimal bytes should be converted to spaced hexadecimal",
  );
});

test("formatValueForSpec pads fixed decimal bytes to the declared size", () => {
  const spec = {
    name: "balance",
    path: "balance",
    type: "fixed",
    logicalType: "decimal",
    precision: 9,
    scale: 2,
    size: 4,
  };
  const formatted = formatValueForSpec("123.45", spec);
  assert.equal(
    formatted,
    "00 00 30 39",
    "fixed decimal bytes should be padded to the declared size",
  );
});

test("formatValueForSpec decodes multiline base64 decimal byte strings", () => {
  const value = "BASE64:CXZBEQ==\nBASE64:ZDKGVQ5IMPUVVKWVNHZ4LQ==";
  const expectedHex =
    "09 76 41 11 64 32 86 55 0E 48 30 F5 15 54 A5 95 34 76 78 2D";

  const bytesSpec = {
    name: "payload",
    path: "payload",
    type: "bytes",
    logicalType: "decimal",
    precision: 36,
    scale: 6,
  };
  const fixedSpec = {
    name: "payload",
    path: "payload",
    type: "fixed",
    logicalType: "decimal",
    precision: 36,
    scale: 6,
    size: 20,
  };

  const formattedBytes = formatValueForSpec(value, bytesSpec);
  const formattedFixed = formatValueForSpec(value, fixedSpec);

  assert.equal(
    formattedBytes,
    expectedHex,
    "byte decimal specs should decode multiline base64 payloads",
  );
  assert.equal(
    formattedFixed,
    expectedHex,
    "fixed decimal specs should decode multiline base64 payloads",
  );
});
