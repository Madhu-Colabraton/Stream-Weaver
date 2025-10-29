const { test } = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');

const { createStubElement, loadAppSandbox } = require('./helpers/app_sandbox');

test('producer preview and send succeed without registry session', async () => {
  const previewSection = createStubElement({ classList: ['preview-section'] });

  const sandbox = loadAppSandbox({
    dataset: { app: 'kafka-producer' },
    initialElements: {
      kafkaMessagePreview: { textContent: '', dataset: {} },
      kafkaPreviewTooltip: { textContent: '' },
      kafkaMessageIdLabel: { textContent: '', attributes: { 'aria-hidden': 'true' } },
      kafkaPreviewToggle: { classList: [] },
      kafkaTopic: { tagName: 'INPUT', value: '' },
      kafkaPartition: { tagName: 'SELECT', value: '' },
      kafkaKey: { value: '' },
      btnSend: { disabled: true, classList: [] },
      bulkActionCount: { value: '1' },
    },
    documentOverrides: {
      querySelector: (selector) =>
        selector === '.preview-section' ? previewSection : null,
    },
  });

  const { document } = sandbox;
  const registryState = vm.runInContext('registryState', sandbox);
  const CURRENT = vm.runInContext('CURRENT', sandbox);

  vm.runInContext(
    'stringifyJsonValue = (value, spaces) => JSON.stringify(value, null, spaces);',
    sandbox,
  );

  registryState.sessionId = '';
  registryState.selectedSubject = '';
  CURRENT.kind = 'record';
  CURRENT.metadata = { subject: 'orders-value' };

  sandbox.buildInstanceFromForm = () => ({ message: 'hello' });

  const kafkaTopicInput = document.getElementById('kafkaTopic');
  kafkaTopicInput.value = 'orders';

  const statuses = [];
  const statusMsg = document.getElementById('statusMsg');
  sandbox.setStatus = (message, kind) => {
    statuses.push({ message, kind });
    statusMsg.textContent = message;
    if (kind) {
      statusMsg.classList.add(kind);
    }
  };

  const preview = sandbox.refreshKafkaPreview();
  assert.equal(preview.ok, true);
  assert.deepEqual(preview.payload.instance, { message: 'hello' });
  assert.equal(Object.prototype.hasOwnProperty.call(preview.payload, 'session'), false);

  const ensured = sandbox.ensureSendPayloadFromPreview(preview);
  assert.equal(ensured.ok, true);
  assert.equal(ensured.payload.kafka.topic, 'orders');

  sandbox.enforceFormValidity = () => ({ ok: true });
  sandbox.syncBulkActionCountInputDisplay = () => 1;
  sandbox.buildAckMessages = () => [];
  sandbox.assessKafkaAckStatus = () => 'ok';

  const btnSend = document.getElementById('btnSend');
  btnSend.disabled = false;

  const sentPayloads = [];
  sandbox.fetch = async (url, options) => {
    sentPayloads.push({ url, body: JSON.parse(options.body) });
    return {
      ok: true,
      status: 200,
      json: async () => ({ status: 'sent', ack: { kafka: { status: 'ok' } } }),
    };
  };

  await sandbox.handleSendClick();

  assert.equal(sentPayloads.length, 1);
  assert.equal(sentPayloads[0].url, '/kafka-producer/api/send');
  assert.equal(sentPayloads[0].body.topic, 'orders');
  assert.equal(sentPayloads[0].body.partition, 0);
  assert.equal(Object.prototype.hasOwnProperty.call(sentPayloads[0].body, 'session'), false);

  const messages = statuses.map(({ message }) => message);
  assert.equal(messages.includes('Connect to the Schema Registry before sending.'), false);
});
