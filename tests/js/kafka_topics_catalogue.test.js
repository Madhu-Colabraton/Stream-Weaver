const { test } = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const { loadAppSandbox } = require('./helpers/app_sandbox');

test('handleRegistryConnectClick preloads Kafka topics before session mapping', async () => {
  const fetchCalls = [];
  let sandbox;
  const fetchStub = async function (url, options = {}) {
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
        text: async () => topicResponseBody,
        json: async () => JSON.parse(topicResponseBody),
      };
    }
    if (url === '/session') {
      const context = sandbox || this;
      const availableTopicsJson = vm.runInContext(
        'JSON.stringify(registryState.availableTopics)',
        context,
      );
      const topicPartitionsJson = vm.runInContext(
        'JSON.stringify(Array.from(registryState.topicPartitions.entries()))',
        context,
      );
      sessionSnapshot = {
        availableTopics: availableTopicsJson ? JSON.parse(availableTopicsJson) : [],
        topicPartitions: topicPartitionsJson ? JSON.parse(topicPartitionsJson) : [],
        topicOptions: context.document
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

  sandbox = loadAppSandbox({
    dataset: {
      app: 'kafka-producer',
      endpointTopics: '/topics',
      endpointSession: '/session',
      endpointSubjects: '/subjects',
      endpointVersions: '/subjects/__SUBJECT_ID__/versions',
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

  let sessionSnapshot = null;
  const topicResponseBody = JSON.stringify({
    topics: [
      { id: 2, name: 'accounts', partitions: 2 },
      { id: 1, name: 'orders', partitions: 3 },
    ],
    generated_at: '2024-01-01T00:00:00Z',
  });
  const sessionResponseBody = JSON.stringify({
    session: { id: 'session-1', url: 'https://schemas.example.com' },
    subjects: [],
  });
  sandbox.__installFetchStub(fetchStub);
  await Promise.resolve();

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
    3,
    'expected topics (POST), session, and subjects requests after connect',
  );
  assert.equal(newCalls[0].url, '/topics');
  assert.equal((newCalls[0].options.method || 'GET').toUpperCase(), 'POST');
  assert.equal(newCalls[1].url, '/session');
  assert.ok(newCalls[2].url.startsWith('/subjects'));
  assert.ok(sessionSnapshot, 'session snapshot should capture topic catalogue');
  const availableTopicNames = sessionSnapshot.availableTopics.map((entry) => {
    if (!entry) {
      return '';
    }
    if (typeof entry === 'string') {
      return entry;
    }
    if (typeof entry === 'object') {
      if (typeof entry.name === 'string') {
        return entry.name;
      }
      if (typeof entry.topic === 'string') {
        return entry.topic;
      }
      if (typeof entry.topic_name === 'string') {
        return entry.topic_name;
      }
    }
    return '';
  });
  assert.deepEqual(availableTopicNames, ['accounts', 'orders']);
  assert.deepEqual(
    sessionSnapshot.availableTopics.map((entry) => entry?.partitions ?? null),
    [2, 3],
    'partition counts should persist on the stored topic entries',
  );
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
    JSON.stringify([]),
    'topic subjects map should be empty when bundle omits mappings',
  );

});
