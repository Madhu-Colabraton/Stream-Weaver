const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const PROJECT_ROOT = path.resolve(__dirname, '..', '..');
const APP_SOURCE = fs.readFileSync(path.join(PROJECT_ROOT, 'static', 'app.js'), 'utf8');
const BlobCtor = typeof Blob === 'undefined' ? class MockBlob {
  constructor(parts, options) {
    this.parts = parts;
    this.type = options?.type || '';
  }
} : Blob;

function createStubElement() {
  const classList = {
    add: () => {},
    remove: () => {},
    toggle: () => {},
  };
  return {
    value: '',
    files: [],
    disabled: false,
    textContent: '',
    innerHTML: '',
    dataset: {},
    style: {},
    classList,
    addEventListener: () => {},
    removeEventListener: () => {},
    appendChild: () => {},
    querySelectorAll: () => [],
    setAttribute: () => {},
    focus: () => {},
    select: () => {},
    click: () => {},
  };
}

function loadAppSandbox() {
  if (loadAppSandbox.cache) {
    return loadAppSandbox.cache;
  }

  const elementCache = {};
  const documentStub = {
    getElementById(id) {
      if (!elementCache[id]) {
        elementCache[id] = createStubElement();
      }
      return elementCache[id];
    },
    createElement() {
      return createStubElement();
    },
    querySelectorAll() {
      return [];
    },
  };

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
  if (typeof sandbox.URL.createObjectURL !== 'function') {
    sandbox.URL.createObjectURL = () => 'blob:mock';
    sandbox.URL.revokeObjectURL = () => {};
  }

  vm.createContext(sandbox);
  vm.runInContext(APP_SOURCE, sandbox, { filename: 'static/app.js' });

  loadAppSandbox.cache = sandbox;
  return sandbox;
}

const sandbox = loadAppSandbox();
const { prefillValue, validateValueAgainstSpec, decodeBase64ToBytes, hexStringToBytes } = sandbox;

function resetSeed() {
  if (sandbox && sandbox.CURRENT) {
    sandbox.CURRENT.seedBase = 0;
  }
}

test('prefillValue generates ISO 8601 durations for duration format', () => {
  resetSeed();
  const spec = { name: 'durationField', path: 'durationField', type: 'string', format: 'duration' };
  const value = prefillValue(spec);
  assert.equal(value, 'P1DT2H3M4S', 'prefillValue should return a sample ISO 8601 duration');
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(result.ok, true, `prefill should satisfy validation: ${result.msg || ''}`);
});

test('prefillValue produces base64 for byte string format', () => {
  resetSeed();
  const spec = { name: 'payload', path: 'payload', type: 'string', format: 'byte' };
  const value = prefillValue(spec);
  assert.ok(typeof value === 'string' && value.length > 0, 'prefill should return a base64 string');
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(result.ok, true, `prefill should satisfy validation: ${result.msg || ''}`);
  const bytes = decodeBase64ToBytes(value);
  assert.ok(Array.isArray(bytes), 'decoded value should be an array of bytes');
  assert.ok(bytes.length > 0, 'decoded byte array should not be empty');
});

test('prefillValue encodes 12-byte payloads for duration logical bytes', () => {
  resetSeed();
  const spec = { name: 'durationBytes', path: 'durationBytes', type: 'bytes', logicalType: 'duration' };
  const value = prefillValue(spec);
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(result.ok, true, `prefill should satisfy validation: ${result.msg || ''}`);
  const bytes = hexStringToBytes(value);
  assert.equal(bytes.length, 12, 'duration logical bytes should decode to 12 bytes');
});

test('prefillValue provides sample hostnames for hostname format', () => {
  resetSeed();
  const spec = { name: 'host', path: 'host', type: 'string', format: 'hostname' };
  const value = prefillValue(spec);
  assert.equal(value, 'example.com', 'hostname samples should use example.com');
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(result.ok, true, `hostname sample should validate: ${result.msg || ''}`);
});

test('prefillValue provides sample IPv4 addresses', () => {
  resetSeed();
  const spec = { name: 'ipv4', path: 'ipv4', type: 'string', format: 'ipv4' };
  const value = prefillValue(spec);
  assert.equal(value, '192.0.2.1', 'IPv4 samples should use documentation address');
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(result.ok, true, `IPv4 sample should validate: ${result.msg || ''}`);
});

test('prefillValue provides sample IPv6 addresses', () => {
  resetSeed();
  const spec = { name: 'ipv6', path: 'ipv6', type: 'string', format: 'ipv6' };
  const value = prefillValue(spec);
  assert.equal(value, '2001:db8::1', 'IPv6 samples should use documentation address');
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(result.ok, true, `IPv6 sample should validate: ${result.msg || ''}`);
});

test('prefillValue honours multipleOf constraints for decimals', () => {
  resetSeed();
  const spec = {
    name: 'decimal',
    path: 'decimal',
    type: 'number',
    multipleOf: 0.25,
    minimum: 0.5,
  };
  const value = prefillValue(spec);
  const numeric = Number(value);
  assert.ok(Number.isFinite(numeric), 'prefill should yield a numeric string');
  const quotient = numeric / 0.25;
  const nearest = Math.round(quotient);
  assert.ok(Math.abs(quotient - nearest) <= 1e-9, 'value should be a multiple of 0.25');
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(result.ok, true, `multipleOf sample should validate: ${result.msg || ''}`);
});

test('validateValueAgainstSpec accepts blanks for nullable fields', () => {
  const spec = { name: 'nullable', path: 'nullable', type: 'string', nullable: true };
  const result = validateValueAgainstSpec('', spec);
  assert.equal(result.ok, true, 'empty string should be accepted when field is nullable');
});

test('prefillValue supplies temporal numbers for local timestamp nanos logical type', () => {
  resetSeed();
  const spec = { name: 'ts', path: 'ts', type: 'long', logicalType: 'local-timestamp-nanos' };
  const value = prefillValue(spec);
  assert.equal(typeof value, 'string', 'prefill should yield a numeric string');
  const big = BigInt(value);
  assert.ok(big > 0n, 'sample local timestamp nanos should be positive');
  const result = validateValueAgainstSpec(value, { ...spec });
  assert.equal(result.ok, true, `local timestamp nanos sample should validate: ${result.msg || ''}`);
});
