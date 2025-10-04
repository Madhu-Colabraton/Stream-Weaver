import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

const PROJECT_ROOT = resolve(__dirname, '..', '..');
const APP_SOURCE = readFileSync(join(PROJECT_ROOT, 'static', 'app.js'), 'utf8');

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
      const event = typeof eventOrType === 'string'
        ? { ...(maybeEvent || {}), type }
        : (eventOrType || {});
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
const { test } = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');

const { createStubElement, loadAppSandbox } = require('./helpers/app_sandbox');

function loadConsumerSandbox() {
  const previewSection = createStubElement({ classList: ['preview-section'] });

  return loadAppSandbox({
    dataset: { app: 'kafka-consumer' },
    initialElements: {
      kafkaMessagePreview: {
        textContent: '',
        classList: [],
        dataset: {},
        style: {},
      },
      kafkaPreviewTooltip: {
        textContent: '',
        classList: [],
      },
      kafkaMessageIdLabel: {
        textContent: '',
        hidden: true,
        attributes: { 'aria-hidden': 'true' },
      },
      kafkaPreviewToggle: {
        classList: [],
      },
      kafkaTopic: { tagName: 'SELECT' },
      kafkaPartition: { tagName: 'SELECT' },
      kafkaOffsetMode: { tagName: 'SELECT' },
      btnSubscribe: { classList: [] },
      btnNext: { classList: [] },
      btnSend: { classList: [] },
      btnExport: { classList: [] },
      btnRegenerate: { classList: [] },
    },
    documentOverrides: {
      querySelector: (selector) => (selector === '.preview-section' ? previewSection : null),
    },
  });
}

test('consumer retains last preview when next response is empty', () => {
  const sandbox = loadConsumerSandbox();
  const {
    document,
    clearKafkaPreview,
    handleConsumerMessageEvent,
  } = sandbox;
  const kafkaMessagePreview = document.getElementById('kafkaMessagePreview');
  const kafkaMessageIdLabel = document.getElementById('kafkaMessageIdLabel');
  const placeholder = vm.runInContext('KAFKA_PREVIEW_PLACEHOLDER', sandbox);
  const consumerState = vm.runInContext('consumerState', sandbox);

  sandbox.releaseAppPropsMessageHeaderLocks = () => {};
  sandbox.renderMergedFormTree = () => {};
  sandbox.refreshRecordSummarySnapshots = () => {};
  sandbox.refreshAppPropertiesBindings = () => {};
  sandbox.updateSchemaMetadataDisplay = () => {};
  sandbox.setStatus = () => {};
  sandbox.buildAckMessages = () => [];
  sandbox.assessKafkaAckStatus = () => 'info';

  let latestInstance = null;
  sandbox.populateFieldsFromProvided = (instance) => {
    latestInstance = instance ? JSON.parse(JSON.stringify(instance)) : null;
  };
  sandbox.buildInstanceFromForm = () => (latestInstance ? { ...latestInstance } : {});

  clearKafkaPreview();
  assert.equal(kafkaMessagePreview.textContent, placeholder);
  assert.equal(consumerState.renderedMessageActive, false);
  assert.equal(kafkaMessageIdLabel.textContent, '');
  assert.equal(kafkaMessageIdLabel.getAttribute('hidden'), '');
  assert.equal(kafkaMessageIdLabel.getAttribute('aria-hidden'), 'true');

  handleConsumerMessageEvent({
    detail: {
      status: 'empty',
      topic: 'topic_0',
      subject: 'topic_0-value',
    },
  });

  assert.equal(kafkaMessagePreview.textContent, placeholder);
  assert.equal(consumerState.renderedMessageActive, false);
  assert.equal(kafkaMessageIdLabel.getAttribute('hidden'), '');

  handleConsumerMessageEvent({
    detail: {
      status: 'ok',
      topic: 'topic_0',
      partition: 0,
      subject: 'topic_0-value',
      session: 'session-123',
      message_id: 37,
      payload: {
        status: 'ok',
        topic: 'topic_0',
        partition: 0,
        subject: 'topic_0-value',
        session: 'session-123',
        schema: {
          kind: 'record',
          metadata: { subject: 'topic_0-value', version: 6 },
        },
        instance: { greeting: 'hello', id: 42 },
        metadata: { subject: 'topic_0-value', session: 'session-123', version: 6 },
        message_id: 37,
      },
    },
  });

  assert.notEqual(kafkaMessagePreview.textContent, placeholder);
  assert.equal(kafkaMessagePreview.textContent, '{"greeting":"hello","id":42}');
  assert.equal(kafkaMessageIdLabel.textContent, 'Message ID: 37');
  assert.equal(kafkaMessageIdLabel.getAttribute('hidden'), undefined);
  assert.equal(kafkaMessageIdLabel.getAttribute('aria-hidden'), 'false');
  assert.equal(consumerState.renderedMessageActive, true);

  const previewResult = sandbox.refreshKafkaPreview();
  assert.equal(previewResult.ok, true);
  assert.equal(previewResult.messageId, 37);
  const previewPayloadClone = JSON.parse(JSON.stringify(previewResult.payload));
  assert.deepEqual(previewPayloadClone, { greeting: 'hello', id: 42 });

  const previewAfterMessage = kafkaMessagePreview.textContent;

  handleConsumerMessageEvent({
    detail: {
      status: 'empty',
      topic: 'topic_0',
      subject: 'topic_0-value',
    },
  });

  assert.equal(kafkaMessagePreview.textContent, previewAfterMessage);
  assert.equal(consumerState.renderedMessageActive, true);
  assert.equal(kafkaMessageIdLabel.textContent, 'Message ID: 37');
  assert.equal(kafkaMessageIdLabel.getAttribute('aria-hidden'), 'false');
  const previewResultAfterEmpty = sandbox.refreshKafkaPreview();
  assert.equal(previewResultAfterEmpty.ok, true);
  assert.equal(previewResultAfterEmpty.messageId, 37);
  const previewPayloadCloneAfterEmpty = JSON.parse(JSON.stringify(previewResultAfterEmpty.payload));
  assert.deepEqual(previewPayloadCloneAfterEmpty, { greeting: 'hello', id: 42 });

  handleConsumerMessageEvent({
    detail: {
      status: 'empty',
      topic: 'topic_0',
      subject: 'topic_0-value',
      message_id: null,
    },
  });

  assert.equal(kafkaMessagePreview.textContent, previewAfterMessage);
  assert.equal(consumerState.renderedMessageActive, true);
  assert.equal(kafkaMessageIdLabel.textContent, 'Message ID: 37');
  assert.equal(kafkaMessageIdLabel.getAttribute('aria-hidden'), 'false');

  handleConsumerMessageEvent({
    detail: {
      status: 'empty',
      topic: 'topic_0',
      subject: 'topic_0-value',
      message_id: undefined,
    },
  });

  assert.equal(kafkaMessagePreview.textContent, previewAfterMessage);
  assert.equal(consumerState.renderedMessageActive, true);
  assert.equal(kafkaMessageIdLabel.textContent, 'Message ID: 37');
  assert.equal(kafkaMessageIdLabel.getAttribute('aria-hidden'), 'false');

  handleConsumerMessageEvent({
    detail: {
      status: 'empty',
      topic: 'topic_0',
      subject: 'topic_0-value',
      message_id: '',
    },
  });

  assert.equal(kafkaMessagePreview.textContent, previewAfterMessage);
  assert.equal(consumerState.renderedMessageActive, true);
  assert.equal(kafkaMessageIdLabel.textContent, 'Message ID: 37');
  assert.equal(kafkaMessageIdLabel.getAttribute('aria-hidden'), 'false');

  handleConsumerMessageEvent({
    detail: {
      status: 'empty',
      topic: 'topic_0',
      subject: 'topic_0-value',
      payload: {
        status: 'empty',
        topic: 'topic_0',
        subject: 'topic_0-value',
      },
    },
  });

  assert.equal(kafkaMessagePreview.textContent, previewAfterMessage);
  assert.equal(consumerState.renderedMessageActive, true);
  assert.equal(kafkaMessageIdLabel.textContent, 'Message ID: 37');
  assert.equal(kafkaMessageIdLabel.getAttribute('aria-hidden'), 'false');

  handleConsumerMessageEvent({
    detail: {
      status: 'empty',
      topic: 'topic_0',
      subject: 'topic_0-value',
      payload: {
        status: 'empty',
        topic: 'topic_0',
        subject: 'topic_0-value',
        message_id: 37,
      },
    },
  });

  assert.equal(kafkaMessagePreview.textContent, previewAfterMessage);
  assert.equal(consumerState.renderedMessageActive, true);
  assert.equal(kafkaMessageIdLabel.textContent, 'Message ID: 37');
  assert.equal(kafkaMessageIdLabel.getAttribute('aria-hidden'), 'false');

  sandbox.clearConsumerRenderedMessage({ clearBuffer: true });
  assert.equal(kafkaMessagePreview.textContent, placeholder);
  assert.equal(consumerState.renderedMessageActive, false);
  assert.equal(kafkaMessageIdLabel.textContent, '');
  assert.equal(kafkaMessageIdLabel.getAttribute('hidden'), '');
  assert.equal(kafkaMessageIdLabel.getAttribute('aria-hidden'), 'true');
});
