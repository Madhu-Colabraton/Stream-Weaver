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

test('producer send blocks when bulk count exceeds supported range', async () => {
  const sandbox = loadAppSandbox();

  const { document } = sandbox;
  const statusMsg = document.getElementById('statusMsg');
  const bulkInput = document.getElementById('bulkActionCount');
  const btnSend = document.getElementById('btnSend');

  bulkInput.value = '123';
  let focusCalls = 0;
  let selectCalls = 0;
  bulkInput.focus = () => {
    focusCalls += 1;
  };
  bulkInput.select = () => {
    selectCalls += 1;
  };

  vm.runInContext("CURRENT.kind = 'record';", sandbox);
  sandbox.enforceFormValidity = () => ({ ok: true });

  let previewCalled = false;
  sandbox.refreshKafkaPreview = () => {
    previewCalled = true;
    throw new Error('refreshKafkaPreview should not be called');
  };

  let fetchCalled = false;
  sandbox.fetch = async () => {
    fetchCalled = true;
    throw new Error('fetch should not be called');
  };

  btnSend.disabled = false;

  await sandbox.handleSendClick();

  assert.equal(previewCalled, false);
  assert.equal(fetchCalled, false);
  assert.equal(statusMsg.textContent, 'Enter a bulk send count from 1 to 98.');
  assert.equal(statusMsg.classList.contains('err'), true);
  assert.equal(focusCalls > 0, true);
  assert.equal(selectCalls > 0, true);
  assert.equal(btnSend.disabled, false);
});

test('producer auto-selects the first partition for multi-partition topics', () => {
  const sandbox = loadAppSandbox();
  const {
    document,
    storeRegistryTopicsFromResponse,
    populateKafkaPartitionOptionsForTopic,
    refreshKafkaPreview,
  } = sandbox;
  vm.runInContext(
    'stringifyJsonValue = (value, spaces) => JSON.stringify(value, null, spaces);',
    sandbox,
  );
  const registryState = vm.runInContext('registryState', sandbox);
  const CURRENT = vm.runInContext('CURRENT', sandbox);

  const kafkaTopicInput = document.getElementById('kafkaTopic');
  const kafkaPartitionInput = document.getElementById('kafkaPartition');

  registryState.selectedSubject = 'orders-value';
  registryState.sessionId = 'session-1';
  kafkaTopicInput.value = 'orders';

  storeRegistryTopicsFromResponse({
    topic_subjects: {
      orders: [
        {
          subject: 'orders-value',
          qualifier: 'topic-found',
          type: 'value',
          strategy: '',
          candidates: [{ topic: 'orders', strategy: '' }],
        },
      ],
    },
    subject_topic_candidates: {
      'orders-value': [{ topic: 'orders', strategy: '' }],
    },
    topic_partitions: { orders: 3 },
  });

  kafkaPartitionInput.value = '';
  populateKafkaPartitionOptionsForTopic('orders', { subject: 'orders-value' });

  assert.equal(kafkaPartitionInput.value, '');

  sandbox.buildInstanceFromForm = () => ({ message: 'hello' });
  CURRENT.kind = 'record';
  CURRENT.metadata = {
    subject: 'orders-value',
    session: 'session-1',
  };

  const previewWithoutPartition = refreshKafkaPreview();
  assert.equal(previewWithoutPartition.ok, true);
  assert.ok(previewWithoutPartition.payload.kafka);
  assert.equal(
    Object.prototype.hasOwnProperty.call(previewWithoutPartition.payload.kafka, 'partition'),
    false,
    'kafka.partition should be omitted when no selection is made',
  );

  kafkaPartitionInput.value = '1';
  kafkaPartitionInput.dispatchEvent('change');

  const previewWithPartition = refreshKafkaPreview();
  assert.equal(previewWithPartition.ok, true);
  assert.ok(previewWithPartition.payload.kafka);
  assert.equal(previewWithPartition.payload.kafka.partition, 1);

  kafkaPartitionInput.value = '';
  populateKafkaPartitionOptionsForTopic('orders', { subject: 'orders-value' });
  assert.equal(
    kafkaPartitionInput.value,
    '',
    'partition selection should reset when the control is cleared and rebuilt',
  );
});

test('producer auto-selects partition zero for single-partition topics', () => {
  const sandbox = loadAppSandbox();
  const {
    document,
    storeRegistryTopicsFromResponse,
    populateKafkaPartitionOptionsForTopic,
    refreshKafkaPreview,
  } = sandbox;
  vm.runInContext(
    'stringifyJsonValue = (value, spaces) => JSON.stringify(value, null, spaces);',
    sandbox,
  );
  const registryState = vm.runInContext('registryState', sandbox);
  const CURRENT = vm.runInContext('CURRENT', sandbox);

  const kafkaTopicInput = document.getElementById('kafkaTopic');
  const kafkaPartitionInput = document.getElementById('kafkaPartition');

  registryState.selectedSubject = 'users-value';
  registryState.sessionId = 'session-2';
  kafkaTopicInput.value = 'users';

  storeRegistryTopicsFromResponse({
    topic_subjects: {
      users: [
        {
          subject: 'users-value',
          qualifier: 'topic-found',
          type: 'value',
          strategy: '',
          candidates: [{ topic: 'users', strategy: '' }],
        },
      ],
    },
    subject_topic_candidates: {
      'users-value': [{ topic: 'users', strategy: '' }],
    },
    topic_partitions: { users: 1 },
  });

  populateKafkaPartitionOptionsForTopic('users', { subject: 'users-value' });

  assert.equal(kafkaPartitionInput.value, '');

  sandbox.buildInstanceFromForm = () => ({ message: 'hello' });
  CURRENT.kind = 'record';
  CURRENT.metadata = {
    subject: 'users-value',
    session: 'session-2',
  };

  const preview = refreshKafkaPreview();
  assert.equal(preview.ok, true);
  assert.ok(preview.payload.kafka);
  assert.equal(preview.payload.kafka.partition, undefined);
});

test('producer retains topic, partition, and key when subject changes', () => {
  const sandbox = loadAppSandbox();
  const { document } = sandbox;
  const registryState = vm.runInContext('registryState', sandbox);

  const registrySubject = document.getElementById('registrySubject');
  const kafkaTopicInput = document.getElementById('kafkaTopic');
  const kafkaPartitionInput = document.getElementById('kafkaPartition');
  const kafkaKeyInput = document.getElementById('kafkaKey');

  registryState.selectedSubject = 'orders-value';
  kafkaTopicInput.value = 'orders';
  kafkaPartitionInput.disabled = false;
  kafkaPartitionInput.appendChild(document.createElement('option'));
  kafkaPartitionInput.value = '2';
  kafkaKeyInput.value = 'key-123';

  registrySubject.value = 'payments-value';
  registrySubject.dispatchEvent('change', { target: registrySubject });

  assert.equal(kafkaTopicInput.value, 'orders');
  assert.equal(kafkaPartitionInput.value, '2');
  assert.equal(kafkaPartitionInput.disabled, false);
  assert.equal(kafkaKeyInput.value, 'key-123');
});
