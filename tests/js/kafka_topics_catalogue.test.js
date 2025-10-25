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
      endpointTopicBundle: '/topic-bundle',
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
  });
  const topicBundleResponseBody = JSON.stringify({
      topic_bundle: {
        generated_at: '2024-01-01T00:00:00Z',
        topics: ['accounts', 'orders'],
        catalog: [
          { id: 1, name: 'accounts', partitions: 2 },
          { id: 2, name: 'orders', partitions: 3 },
        ],
        topic_ids: { accounts: 1, orders: 2 },
        topic_partitions: { accounts: 2, orders: 3 },
        subjects: [
          { id: 10, name: 'stream-weaver.accounts-value' },
          { id: 20, name: 'stream-weaver.orders-value' },
        ],
        subject_schemas: {},
        schemas: [],
        topic_subjects: {
          accounts: [
            {
              topic: 'accounts',
              subject: 'stream-weaver.accounts-value',
              strategy: 'manual',
              qualifier: 'topic-found',
            },
          ],
          orders: [
            {
              topic: 'orders',
              subject: 'stream-weaver.orders-value',
              strategy: 'manual',
              qualifier: 'topic-found',
            },
          ],
        },
        subject_topics: {
          'stream-weaver.accounts-value': ['accounts'],
          'stream-weaver.orders-value': ['orders'],
        },
        subject_strategies: {
          'stream-weaver.accounts-value': 'manual',
          'stream-weaver.orders-value': 'manual',
        },
      },
  });

  const fetchStub = async (url, options = {}) => {
    fetchCalls.push({ url, options });
    const method = (options.method || 'GET').toUpperCase();
    if (url === '/topics') {
      if (method === 'POST') {
        return {
          ok: true,
          status: 200,
          text: async () => topicResponseBody,
          json: async () => JSON.parse(topicResponseBody),
        };
      }
      return {
        ok: true,
        status: 200,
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
    if (url === '/topic-bundle') {
      return {
        ok: true,
        status: 200,
        json: async () => JSON.parse(topicBundleResponseBody),
      };
    }
    if (url === '/subjects' || url.startsWith('/subjects?')) {
      return {
        ok: true,
        status: 200,
        json: async () => ({
          subjects: ['stream-weaver.accounts-value', 'stream-weaver.orders-value'],
        }),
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

  const initialCallCount = fetchCalls.length;

  await clickHandlers[0].call(btnConnect, { preventDefault() {} });

  const newCalls = fetchCalls.slice(initialCallCount);
  assert.equal(
    newCalls.length,
    4,
    'expected topics, session, bundle, and subjects requests after connect',
  );
  assert.equal(newCalls[0].url, '/topics');
  assert.equal((newCalls[0].options.method || 'GET').toUpperCase(), 'POST');
  assert.equal(newCalls[1].url, '/session');
  assert.equal(newCalls[2].url, '/topic-bundle');
  assert.ok(newCalls[3].url.startsWith('/subjects'));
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

  const kafkaTopicOptions = sandbox.document
    .getElementById('kafkaTopic')
    .children.map((child) => child.textContent);
  assert.ok(
    kafkaTopicOptions.includes('accounts') && kafkaTopicOptions.includes('orders'),
    'topic select should list catalogue entries',
  );

  const topicSubjectsEntries = vm.runInContext(
    `Array.from(registryState.topicSubjectsByTopic.entries()).map(([topic, records]) => [
      topic,
      records.map((record) => record?.subject).filter(Boolean).sort(),
    ])`,
    sandbox,
  );
  assert.equal(
    JSON.stringify(topicSubjectsEntries),
    JSON.stringify([
      ['accounts', ['stream-weaver.accounts-value']],
      ['orders', ['stream-weaver.orders-value']],
    ]),
    'topic subjects map should expose bundle records',
  );

  const hasCachedBundle = vm.runInContext(
    "Object.prototype.hasOwnProperty.call(registryState, 'cachedTopicBundle')",
    sandbox,
  );
  assert.equal(hasCachedBundle, false, 'registryState should not retain raw topic bundle snapshots');
});
