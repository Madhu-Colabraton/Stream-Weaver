const { test } = require('node:test');
const assert = require('node:assert/strict');
const { readFileSync, existsSync } = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const PROJECT_ROOT = path.resolve(__dirname, '..', '..');
const DEFAULT_APP_PATH = path.join(PROJECT_ROOT, 'static', 'app.js');
const FALLBACK_APP_PATH = path.join(PROJECT_ROOT, 'static', 'js', 'workbenchApp.js');
const APP_SOURCE = readFileSync(
  existsSync(DEFAULT_APP_PATH) ? DEFAULT_APP_PATH : FALLBACK_APP_PATH,
  'utf8',
);

const BlobCtor = typeof Blob === 'undefined'
  ? class MockBlob {
    constructor(parts, options) {
      this.parts = parts;
      this.type = options?.type || '';
    }
  }
  : Blob;

function createClassList(initial = []) {
  const values = new Set(initial);
  return {
    add: (...names) => { names.filter(Boolean).forEach((name) => values.add(name)); },
    remove: (...names) => { names.filter(Boolean).forEach((name) => values.delete(name)); },
    toggle: (name, force) => {
      if (force === undefined) {
        if (values.has(name)) {
          values.delete(name);
          return false;
        }
        values.add(name);
        return true;
      }
      if (force) {
        values.add(name);
        return true;
      }
      values.delete(name);
      return false;
    },
    contains: (name) => values.has(name),
    has: (name) => values.has(name),
    toArray: () => Array.from(values),
  };
}

function createStubElement(initial = {}) {
  const listeners = {};
  const attributes = {};
  const el = {
    value: initial.value ?? '',
    textContent: initial.textContent ?? '',
    innerHTML: initial.innerHTML ?? '',
    disabled: initial.disabled ?? false,
    dataset: { ...(initial.dataset || {}) },
    style: { ...(initial.style || {}) },
    classList: initial.classList || createClassList(),
    children: [],
    scrollTop: 0,
    scrollLeft: 0,
    addEventListener(type, handler) {
      if (!listeners[type]) listeners[type] = [];
      listeners[type].push(handler);
    },
    removeEventListener(type, handler) {
      if (!listeners[type]) return;
      listeners[type] = listeners[type].filter((fn) => fn !== handler);
    },
    dispatchEvent(eventOrType, maybeEvent) {
      const type = typeof eventOrType === 'string' ? eventOrType : eventOrType?.type;
      if (!type) return;
      const event = typeof eventOrType === 'string' ? { ...(maybeEvent || {}), type } : (eventOrType || {});
      const handlers = listeners[type] || [];
      handlers.forEach((fn) => fn.call(el, event));
    },
    appendChild(child) {
      this.children.push(child);
      return child;
    },
    prepend(child) {
      this.children.unshift(child);
      return child;
    },
    querySelectorAll: initial.querySelectorAll || (() => []),
    querySelector: initial.querySelector || (() => null),
    focus: initial.focus || (() => {}),
    select: initial.select || (() => {}),
    click: initial.click || (() => {}),
    setAttribute(name, value) {
      attributes[name] = value;
    },
    removeAttribute(name) {
      delete attributes[name];
    },
    getAttribute(name) {
      return attributes[name];
    },
  };

  if (initial.tagName) {
    el.tagName = initial.tagName;
  }

  return el;
}

function loadAppSandbox() {
  const elementCache = {};
  const documentListeners = new Map();
  const previewSection = createStubElement();

  const documentStub = {
    getElementById(id) {
      if (!elementCache[id]) {
        const init = {};
        if (id === 'kafkaTopic') {
          init.tagName = 'INPUT';
        }
        if (id === 'kafkaPartition') {
          init.tagName = 'SELECT';
        }
        if (id === 'kafkaKey') {
          init.value = '';
        }
        if (id === 'registrySubject') {
          init.tagName = 'SELECT';
        }
        if (id === 'kafkaMessagePreview') {
          init.textContent = '';
        }
        if (id === 'statusMsg') {
          init.textContent = 'Ready.';
          init.classList = createClassList(['status', 'msg']);
        }
        elementCache[id] = createStubElement(init);
      }
      return elementCache[id];
    },
    createElement(tag) {
      return createStubElement({ tagName: tag.toUpperCase() });
    },
    querySelector(selector) {
      if (selector === '.preview-section') {
        return previewSection;
      }
      return null;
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

  documentStub.body = createStubElement({
    dataset: { app: 'kafka-producer' },
  });
  documentStub.documentElement = documentStub.body;

  const sandbox = {
    console,
    setTimeout,
    clearTimeout,
    document: documentStub,
    window: {},
    URL,
    Blob: BlobCtor,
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

  if (typeof sandbox.URL.createObjectURL !== 'function') {
    sandbox.URL.createObjectURL = () => 'blob:mock';
    sandbox.URL.revokeObjectURL = () => {};
  }

  vm.createContext(sandbox);
  const moduleAccessPath = path.join(PROJECT_ROOT, 'static', 'js', 'moduleAccess.js');
  if (fs.existsSync(moduleAccessPath)) {
    const moduleAccessSource = fs.readFileSync(moduleAccessPath, 'utf8');
    const moduleAccessName =
      path.relative(PROJECT_ROOT, moduleAccessPath) || 'static/js/moduleAccess.js';
    vm.runInContext(moduleAccessSource, sandbox, { filename: moduleAccessName });
  }
  const numericNormalizersPath = path.join(
    PROJECT_ROOT,
    'static',
    'js',
    'numericNormalizers.js',
  );
  if (fs.existsSync(numericNormalizersPath)) {
    const numericNormalizersSource = fs.readFileSync(numericNormalizersPath, 'utf8');
    const numericNormalizersName =
      path.relative(PROJECT_ROOT, numericNormalizersPath) ||
      'static/js/numericNormalizers.js';
    vm.runInContext(numericNormalizersSource, sandbox, { filename: numericNormalizersName });
  }
  vm.runInContext(APP_SOURCE, sandbox, { filename: 'static/app.js' });

  return sandbox;
}

test('producer send reports sanitized count and ack suffix', async () => {
  const sandbox = loadAppSandbox();

  const { document } = sandbox;
  const statusMsg = document.getElementById('statusMsg');
  const btnSend = document.getElementById('btnSend');
  const bulkInput = document.getElementById('bulkActionCount');
  vm.runInContext(
    'stringifyJsonValue = (value, spaces) => JSON.stringify(value, null, spaces);',
    sandbox,
  );

  vm.runInContext("CURRENT.kind = 'record';", sandbox);
  sandbox.enforceFormValidity = () => ({ ok: true });
  sandbox.syncBulkActionCountInputDisplay = () => 1;

  sandbox.refreshKafkaPreview = () => ({
    ok: true,
    payload: { kafka: { topic: 'orders' }, payloadIndex: 0 },
  });

  let lastAckText = '';
  sandbox.fetch = async (url, options) => {
    const parsed = JSON.parse(options.body);
    assert.equal(url, '/kafka-producer/api/send');
    assert.equal(parsed.topic, 'orders');
    assert.equal(parsed.payloadIndex, 0);
    lastAckText = 'single-ack';
    return {
      ok: true,
      status: 200,
      json: async () => ({ status: 'sent', ack: lastAckText }),
    };
  };

  btnSend.disabled = false;

  await sandbox.handleSendClick();

  assert.equal(bulkInput.value, '1');
  const ackSuffix = sandbox.buildSendAckSuffix({
    ackMessages: [],
    ackValue: lastAckText,
  });
  const expectedMessage = sandbox.formatSendSuccessMessage(1, ackSuffix);
  assert.equal(statusMsg.textContent, expectedMessage);
  assert.equal(statusMsg.classList.contains('ok'), true);
});

test('producer bulk send regenerates sequentially and preserves metadata', async () => {
  const sandbox = loadAppSandbox();

  const { document } = sandbox;
  const statusMsg = document.getElementById('statusMsg');
  const btnSend = document.getElementById('btnSend');
  const kafkaTopicInput = document.getElementById('kafkaTopic');
  const bulkInput = document.getElementById('bulkActionCount');
  vm.runInContext(
    'stringifyJsonValue = (value, spaces) => JSON.stringify(value, null, spaces);',
    sandbox,
  );

  kafkaTopicInput.value = 'orders';
  bulkInput.value = '3';

  vm.runInContext("CURRENT.kind = 'record';", sandbox);
  sandbox.enforceFormValidity = () => ({ ok: true });
  sandbox.syncBulkActionCountInputDisplay = () => 3;

  const previewResults = [
    { ok: true, payload: { kafka: { topic: 'orders', key: 'alpha', partition: 0 }, payloadIndex: 0 } },
    { ok: true, payload: { kafka: { topic: 'orders', partition: 5 }, payloadIndex: 1 } },
    { ok: true, payload: { kafka: { topic: 'orders', key: 'beta' }, payloadIndex: 2 } },
  ];
  let previewCallIndex = 0;
  sandbox.refreshKafkaPreview = () => {
    const result = previewResults[previewCallIndex];
    previewCallIndex += 1;
    return result;
  };

  const regenerateCalls = [];
  sandbox.regenerateFormValues = async (options) => {
    regenerateCalls.push(options);
    return { ok: true };
  };

  const fetchPayloads = [];
  let lastAckText = '';
  sandbox.fetch = async (url, options) => {
    const parsed = JSON.parse(options.body);
    fetchPayloads.push({ url, body: parsed });
    assert.equal(btnSend.disabled, true);
    lastAckText = `ack-run-${fetchPayloads.length}`;
    return {
      ok: true,
      status: 200,
      json: async () => ({
        status: `sent-${fetchPayloads.length}`,
        ack: lastAckText,
      }),
    };
  };

  btnSend.disabled = false;

  await sandbox.handleSendClick();

  assert.equal(bulkInput.value, '1');
  assert.equal(previewCallIndex, 3);
  assert.equal(regenerateCalls.length, 2);
  regenerateCalls.forEach((options) => {
    assert.equal(options?.silentOnSuccess, true);
  });
  assert.equal(fetchPayloads.length, 3);
  fetchPayloads.forEach(({ url, body }, index) => {
    assert.equal(url, '/kafka-producer/api/send');
    assert.equal(body.topic, 'orders');
    const previewKafka = previewResults[index].payload.kafka;
    const expectedKey = Object.prototype.hasOwnProperty.call(previewKafka, 'key')
      ? previewKafka.key
      : previewResults[0].payload.kafka.key;
    const expectedPartition =
      previewKafka.partition !== undefined && previewKafka.partition !== null
        ? previewKafka.partition
        : 0;
    assert.equal(body.key, expectedKey);
    assert.equal(body.partition, expectedPartition);
    assert.equal(body.payloadIndex, index);
  });
  assert.equal(btnSend.disabled, false);
  assert.equal(statusMsg.classList.contains('ok'), true);
  const ackSuffix = sandbox.buildSendAckSuffix({
    ackMessages: [],
    ackValue: lastAckText,
  });
  const expectedMessage = sandbox.formatSendSuccessMessage(
    fetchPayloads.length,
    ackSuffix,
  );
  assert.equal(statusMsg.textContent, expectedMessage);
});
