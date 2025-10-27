(function registerTopicsPaneModule(globalObject) {
  const globalTarget =
    typeof globalObject === 'object' && globalObject !== null
      ? globalObject
      : typeof globalThis === 'object' && globalThis !== null
        ? globalThis
        : typeof window === 'object' && window !== null
          ? window
          : {};

  const NAMESPACE = 'StreamWeaverTopicsPane';
  const noop = () => {};

  function createTopicsPane(options = {}) {
    const {
      safeRegistryState = {},
      apiEndpoints = {},
      flags = {},
      elements = {},
      helpers = {},
    } = options;

    const { usesKafkaWorkflow = false } = flags;
    const { registrySubjectSelect = null } = elements;

    const {
      populateKafkaTopicDatalist = noop,
      recordHttpDebugEntry = null,
      buildUrlWithParams = (url) => url,
      populateRegistrySubjects = noop,
    } = helpers;

    const resolveTopicName = (entry) => {
      if (!entry) {
        return '';
      }
      if (typeof entry === 'string') {
        return entry.trim();
      }
      if (typeof entry === 'object') {
        const candidates = ['name', 'topic', 'topic_name', 'topicName'];
        for (const key of candidates) {
          if (Object.prototype.hasOwnProperty.call(entry, key)) {
            const value = entry[key];
            if (typeof value === 'string' && value.trim()) {
              return value.trim();
            }
          }
        }
      }
      return '';
    };

    const resolvePartitionCount = (entry) => {
      if (!entry || typeof entry !== 'object') {
        return null;
      }
      const candidates = ['partitions', 'partition_count', 'partitionCount'];
      for (const key of candidates) {
        if (Object.prototype.hasOwnProperty.call(entry, key)) {
          const rawValue = entry[key];
          const parsed =
            typeof rawValue === 'number' && Number.isFinite(rawValue)
              ? rawValue
              : Number.parseInt(rawValue, 10);
          if (Number.isFinite(parsed) && parsed >= 0) {
            return parsed;
          }
        }
      }
      return null;
    };

    const buildTopicDetailsEndpoint = (topic) => {
      if (!topic || !apiEndpoints.topicDetails) return '';
      const template = apiEndpoints.topicDetails;
      const encoded = encodeURIComponent(topic);
      if (template.includes('__TOPIC__')) {
        return template.replace('__TOPIC__', encoded);
      }
      if (template.includes('{topic}')) {
        return template.replace('{topic}', encoded);
      }
      const trimmed = template.endsWith('/') ? template.slice(0, -1) : template;
      return `${trimmed}/${encoded}`;
    };

    let inflightTopicSubjectUpdate = null;

    function storeRegistryTopicsFromResponse(payload, _options = {}) {
      if (!usesKafkaWorkflow) return;

      const topicsSource =
        payload && typeof payload === 'object' && Array.isArray(payload.topics)
          ? payload.topics
          : [];

      const partitionCounts =
        safeRegistryState.topicPartitions instanceof Map
          ? new Map(safeRegistryState.topicPartitions)
          : new Map();

      const sanitizedEntries = [];

      topicsSource.forEach((entry) => {
        if (!entry) {
          return;
        }

        if (typeof entry === 'object') {
          const copy = { ...entry };
          const topicName = resolveTopicName(copy);
          if (topicName) {
            copy.name = topicName;
          }
          const partitionCount = resolvePartitionCount(copy);
          if (Number.isFinite(partitionCount)) {
            copy.partitions = partitionCount;
            const partitionKey = resolveTopicName(copy);
            if (partitionKey) {
              partitionCounts.set(partitionKey, partitionCount);
            }
          }
          sanitizedEntries.push(copy);
          return;
        }

        if (typeof entry === 'string') {
          const topicName = entry.trim();
          if (topicName) {
            sanitizedEntries.push({ name: topicName });
          }
        }
      });

      safeRegistryState.availableTopics = sanitizedEntries;
      safeRegistryState.topicPartitions = partitionCounts;

      const topicNames = sanitizedEntries
        .map((entry) => resolveTopicName(entry))
        .filter((name) => name.length > 0);

      populateKafkaTopicDatalist(topicNames);

      if (typeof recordHttpDebugEntry === 'function') {
        recordHttpDebugEntry({
          method: 'NOTE',
          url: apiEndpoints.topics || '/kafka-producer/api/topics',
          requestBody: null,
          requestContentType: '',
          responseBody: 'Kafka topics loaded.',
          responseContentType: 'text/plain',
          ok: true,
          status: null,
          statusText: '',
          timestamp: new Date(),
        });
      }
    }

    function applyKafkaTopics(payload, options = {}) {
      if (!usesKafkaWorkflow) {
        return { ok: false, reason: 'unsupported' };
      }

      storeRegistryTopicsFromResponse(payload, options);
      return { ok: true, data: payload };
    }

    async function fetchKafkaTopicCatalogue({ propertiesText: overrideProperties } = {}) {
      if (!usesKafkaWorkflow) {
        return { ok: false, reason: 'unsupported' };
      }

      if (!apiEndpoints.topics) {
        return { ok: false, reason: 'missing-endpoint' };
      }

      const candidateText =
        typeof overrideProperties === 'string' && overrideProperties.trim()
          ? overrideProperties.trim()
          : '';

      const requestInit = {
        method: candidateText ? 'POST' : 'GET',
        headers: { Accept: 'application/json' },
      };

      if (candidateText) {
        requestInit.headers['Content-Type'] = 'application/json';
        requestInit.body = JSON.stringify({ properties: candidateText });
      }

      try {
        const res = await fetch(apiEndpoints.topics, requestInit);

        let responseText = '';
        try {
          responseText = await res.text();
        } catch (err) {
          console.error('Failed to read Kafka topics response body:', err);
          return { ok: false, reason: 'read-error', error: err };
        }

        let payload = {};
        const trimmed = typeof responseText === 'string' ? responseText.trim() : '';
        if (trimmed) {
          try {
            payload = JSON.parse(trimmed);
          } catch (err) {
            console.error('Failed to parse Kafka topics response JSON:', err);
            console.error('Kafka topics response text:', responseText);
            return { ok: false, reason: 'invalid-json', error: err };
          }
        }

        if (!res.ok) {
          const message =
            payload && typeof payload === 'object' && payload.error
              ? payload.error
              : 'Failed to load Kafka topics.';
          console.error(message);
          return { ok: false, reason: 'http', status: res.status, message };
        }

        if (!payload || typeof payload !== 'object') {
          return { ok: false, reason: 'invalid-payload' };
        }

        return { ok: true, data: payload };
      } catch (err) {
        console.error('Failed to fetch Kafka topics:', err);
        return { ok: false, reason: 'network', error: err };
      }
    }

    async function refreshKafkaTopics(options = {}) {
      if (!usesKafkaWorkflow) {
        return { ok: false, reason: 'unsupported' };
      }

      const force = options && options.force === true;

      const existingTopics = Array.isArray(safeRegistryState.availableTopics)
        ? safeRegistryState.availableTopics
        : [];

      if (!force && existingTopics.length > 0) {
        const topicNames = existingTopics
          .map((entry) => resolveTopicName(entry))
          .filter((name) => name.length > 0);
        populateKafkaTopicDatalist(topicNames);
        return { ok: true, data: { topics: existingTopics } };
      }

      let payload = null;

      const catalogue = await fetchKafkaTopicCatalogue(options);
      if (catalogue?.ok && catalogue.data) {
        payload = catalogue.data;
      } else if (catalogue) {
        return catalogue;
      }

      if (!payload) {
        return { ok: false, reason: 'no-topics' };
      }

      storeRegistryTopicsFromResponse(payload);
      return { ok: true, data: payload };
    }

    async function fetchTopicDetails(topic, { force = false } = {}) {
      if (!usesKafkaWorkflow || !apiEndpoints.topicDetails) {
        return { ok: false, reason: 'unsupported' };
      }

      const topicKey = typeof topic === 'string' ? topic.trim() : '';
      if (!topicKey) {
        return { ok: false, reason: 'missing-topic' };
      }

      const detailMap =
        safeRegistryState.topicDetailsByTopic instanceof Map
          ? safeRegistryState.topicDetailsByTopic
          : new Map();
      const existing = detailMap.get(topicKey);
      if (existing && existing.hydrated && !force) {
        return { ok: true, data: existing };
      }

      const endpoint = buildTopicDetailsEndpoint(topicKey);
      if (!endpoint) {
        return { ok: false, reason: 'missing-endpoint' };
      }

      const url = buildUrlWithParams(endpoint, {
        session: safeRegistryState.sessionId,
      });

      try {
        const res = await fetch(url, {
          headers: { Accept: 'application/json' },
        });
        let payload = null;
        try {
          payload = await res.json();
        } catch (err) {
          console.error('Failed to parse topic details response JSON:', err);
          return { ok: false, error: err };
        }

        if (!res.ok) {
          const message =
            payload && typeof payload === 'object' && payload.error
              ? payload.error
              : 'Failed to load topic details.';
          console.error(message);
          return { ok: false, error: message };
        }

        const subjects = Array.isArray(payload.subjects)
          ? payload.subjects
              .map((entry) => (typeof entry === 'string' ? entry.trim() : ''))
              .filter((entry) => entry.length > 0)
          : [];
        const detail = {
          topic: topicKey,
          subjects,
          partitionCount: payload.partition_count || payload.partitionCount || null,
          hydrated: true,
        };

        detailMap.set(topicKey, detail);
        safeRegistryState.topicDetailsByTopic = detailMap;

        return { ok: true, data: detail };
      } catch (err) {
        console.error('Failed to fetch topic details:', err);
        return { ok: false, error: err };
      }
    }

    async function updateSubjectsForTopic(topic) {
      if (!usesKafkaWorkflow || !registrySubjectSelect) {
        return null;
      }

      const topicKey = typeof topic === 'string' ? topic.trim() : '';

      if (
        topicKey &&
        inflightTopicSubjectUpdate &&
        inflightTopicSubjectUpdate.topic === topicKey &&
        inflightTopicSubjectUpdate.promise
      ) {
        return inflightTopicSubjectUpdate.promise;
      }

      if (!topicKey) {
        inflightTopicSubjectUpdate = null;
        const fallbackSubjects = Array.isArray(safeRegistryState.availableSubjects)
          ? safeRegistryState.availableSubjects.slice()
          : [];
        populateRegistrySubjects(fallbackSubjects, { allowWhenInactive: true });
        return null;
      }

      const updatePromise = (async () => {
        const outcome = await fetchTopicDetails(topicKey, { force: true });
        if (!outcome || !outcome.ok || !outcome.data) {
          populateRegistrySubjects([], { allowWhenInactive: true });
          const error =
            outcome && outcome.error
              ? outcome.error instanceof Error
                ? outcome.error
                : new Error(String(outcome.error))
              : new Error('Failed to load topic details.');
          throw error;
        }

        const detail = outcome.data || { subjects: [] };
        const subjectList = Array.isArray(detail.subjects)
          ? detail.subjects
              .map((entry) => (typeof entry === 'string' ? entry.trim() : ''))
              .filter((entry) => entry.length > 0)
              .sort((a, b) => a.localeCompare(b))
          : [];

        populateRegistrySubjects(subjectList, { allowWhenInactive: true });

        return detail;
      })();

      inflightTopicSubjectUpdate = { topic: topicKey, promise: updatePromise };

      try {
        return await updatePromise;
      } finally {
        if (inflightTopicSubjectUpdate?.promise === updatePromise) {
          inflightTopicSubjectUpdate = null;
        }
      }
    }

    return {
      storeRegistryTopicsFromResponse,
      applyKafkaTopics,
      fetchKafkaTopicCatalogue,
      refreshKafkaTopics,
      fetchTopicDetails,
      updateSubjectsForTopic,
    };
  }

  const existing =
    typeof globalTarget[NAMESPACE] === 'object' && globalTarget[NAMESPACE] !== null
      ? globalTarget[NAMESPACE]
      : {};

  const exported = { ...existing, createTopicsPane };
  globalTarget[NAMESPACE] = exported;

  if (typeof module === 'object' && module && module.exports) {
    module.exports = exported;
  }
})(typeof globalThis !== 'undefined' ? globalThis : this);
