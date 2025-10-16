const { test } = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const { loadAppSandbox } = require('./helpers/app_sandbox');

test('handleRegistryConnectClick preloads Kafka topics before session mapping', async () => {
  const sandbox = loadAppSandbox({
    dataset: {
      app: 'kafka-producer',
      endpointTopics: '/topics',
      endpointSession: '/session',
      endpointSubjects: '/subjects',
      endpointVersions: '/subjects/__SUBJECT__/versions',
      endpointLoad: '/load',
      endpointExport: '/export',
      endpointSend: '/send',
    },
    initialElements: {
      kafkaTopic: { tagName: 'SELECT' },
      kafkaPartition: { tagName: 'SELECT' },
      kafkaKey: { value: '' },
    },
  });

  const fetchCalls = [];
  let sessionSnapshot = null;
  const topicResponseBody = JSON.stringify({
    topics: ['accounts', 'orders'],
    topic_partitions: { accounts: 2, orders: 3 },
    generated_at: '2024-01-01T00:00:00Z',
  });
  const sessionResponseBody = JSON.stringify({
    session: { id: 'session-1', url: 'https://schemas.example.com' },
    subjects: [],
    topic_bundle: null,
  });

  const fetchStub = async (url, options = {}) => {
    fetchCalls.push({ url, options });
    if (url === '/topics') {
      return {
        ok: true,
        status: 200,
        text: async () => topicResponseBody,
        json: async () => JSON.parse(topicResponseBody),
      };
    }
    if (url === '/session') {
      const availableTopicsJson = vm.runInContext(
        'JSON.stringify(registryState.availableTopics)',
        sandbox,
      );
      const topicPartitionsJson = vm.runInContext(
        'JSON.stringify(Array.from(registryState.topicPartitions.entries()))',
        sandbox,
      );
      sessionSnapshot = {
        availableTopics: availableTopicsJson ? JSON.parse(availableTopicsJson) : [],
        topicPartitions: topicPartitionsJson ? JSON.parse(topicPartitionsJson) : [],
        topicOptions: sandbox.document
          .getElementById('kafkaTopic')
          .children.map((child) => child.textContent),
      };
      return {
        ok: true,
        status: 201,
        text: async () => sessionResponseBody,
        json: async () => JSON.parse(sessionResponseBody),
      };
    }
    throw new Error(`Unexpected fetch request to ${url}`);
  };

  sandbox.fetch = fetchStub;
  sandbox.window.fetch = fetchStub;

  vm.runInContext(
    "registryState.propertiesText = 'bootstrap.servers=broker:9092';",
    sandbox,
  );
  vm.runInContext('registryState.sessionId = null;', sandbox);

  const btnConnect = sandbox.document.getElementById('btnConnect');
  btnConnect.disabled = false;

  const clickHandlers = btnConnect.getListeners('click');
  assert.ok(Array.isArray(clickHandlers) && clickHandlers.length > 0);
  await clickHandlers[0].call(btnConnect, { preventDefault() {} });

  assert.equal(fetchCalls.length, 2, 'expected topics and session requests');
  assert.equal(fetchCalls[0].url, '/topics');
  assert.equal(fetchCalls[1].url, '/session');
  assert.ok(sessionSnapshot, 'session snapshot should capture topic catalogue');
  assert.deepEqual(sessionSnapshot.availableTopics, ['accounts', 'orders']);
  assert.deepEqual(sessionSnapshot.topicPartitions, [
    ['accounts', 2],
    ['orders', 3],
  ]);
  const optionLabels = sessionSnapshot.topicOptions.filter((text) =>
    ['accounts', 'orders'].includes(text),
  );
  assert.deepEqual(optionLabels, ['accounts', 'orders']);

  const cachedBundle = vm.runInContext('registryState.cachedTopicBundle', sandbox);
  assert.equal(cachedBundle, null);

  const kafkaTopicOptions = sandbox.document
    .getElementById('kafkaTopic')
    .children.map((child) => child.textContent);
  assert.ok(
    kafkaTopicOptions.includes('accounts') && kafkaTopicOptions.includes('orders'),
    'topic select should list catalogue entries',
  );
});
