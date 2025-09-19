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
const { prefillValue, validateValueAgainstSpec, decodeBase64ToBytes } = sandbox;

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
  const bytes = decodeBase64ToBytes(value);
  assert.equal(bytes.length, 12, 'duration logical bytes should decode to 12 bytes');
});
