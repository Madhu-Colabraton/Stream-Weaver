(function attachTopicsPane(root) {
  function resolveGlobalTarget(candidate) {
    if (typeof candidate === 'object' && candidate) {
      return candidate;
    }
    if (typeof globalThis === 'object' && globalThis) {
      return globalThis;
    }
    if (typeof window === 'object' && window) {
      return window;
    }
    return {};
  }

  const target = resolveGlobalTarget(root);
  const namespace = 'StreamWeaverTopicsPane';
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
      buildUrlWithParams = (url) => url,
      populateRegistrySubjects = noop,
    } = helpers;

    delete safeRegistryState.availableSubjects;
    delete safeRegistryState.topicDetailsByTopic;
    const ensurePartitionMap = () => {
      if (!(safeRegistryState.topicPartitions instanceof Map)) {
        safeRegistryState.topicPartitions = new Map();
      }
      return safeRegistryState.topicPartitions;
    };
    const repopulate = (topics = []) =>
      populateKafkaTopicDatalist(topics.flatMap((topic) => [topic.topic_name, topic.topic_id]));
    const syncTopicPartitions = (topics) => {
      const map = ensurePartitionMap();
      if (typeof map.clear === 'function') {
        map.clear();
      }
      if (!Array.isArray(topics)) {
        return;
      }
      topics.forEach((entry) => {
        if (!entry || entry.topic_id === undefined) {
          return;
        }
        map.set(entry.topic_id, entry.partitions_count);
      });
    };
    const storeRegistryTopicsFromResponse = (payload) => {
      if (!usesKafkaWorkflow) return;
      const list = Array.isArray(payload?.topics) ? payload.topics : [];
      safeRegistryState.availableTopics = list;
      syncTopicPartitions(list);
      repopulate(list);
    };
    const fetchKafkaTopicCatalogue = async ({ propertiesText } = {}) => {
      if (!usesKafkaWorkflow) return { ok: false, reason: 'unsupported' };
      if (!apiEndpoints.topics) return { ok: false, reason: 'missing-endpoint' };
      const properties =
        typeof propertiesText === 'string' && propertiesText.trim() ? propertiesText.trim() : null;
      const init = { method: properties ? 'POST' : 'GET', headers: { Accept: 'application/json' } };
      if (properties) {
        init.headers['Content-Type'] = 'application/json';
        init.body = JSON.stringify({ properties });
      }
      try {
        const res = await fetch(apiEndpoints.topics, init);
        const payload = await res.json();
        if (!res.ok)
          return { ok: false, reason: 'http', status: res.status, message: payload?.error };
        return payload && typeof payload === 'object'
          ? { ok: true, data: payload }
          : { ok: false, reason: 'invalid-payload' };
      } catch (error) {
        return { ok: false, reason: 'network', error };
      }
    };
    const refreshKafkaTopics = async ({ force = false, propertiesText } = {}) => {
      if (!usesKafkaWorkflow) return { ok: false, reason: 'unsupported' };
      const cached = Array.isArray(safeRegistryState.availableTopics)
        ? safeRegistryState.availableTopics
        : [];
      if (!force && cached.length) {
        syncTopicPartitions(cached);
        repopulate(cached);
        return { ok: true, data: { topics: cached } };
      }
      const response = await fetchKafkaTopicCatalogue({ propertiesText });
      if (!response.ok || !response.data) return response;
      storeRegistryTopicsFromResponse(response.data);
      return response;
    };
    const buildTopicDetailsEndpoint = (template, id) => {
      if (template.includes('__TOPIC__')) {
        return template.replace('__TOPIC__', id);
      }
      if (template.includes('{topic}')) {
        return template.replace('{topic}', id);
      }
      if (template.endsWith('/')) {
        return `${template}${id}`;
      }
      return `${template}/${id}`;
    };

    const fetchTopicDetails = async (topicId) => {
      if (!usesKafkaWorkflow || !apiEndpoints.topicDetails)
        return { ok: false, reason: 'unsupported' };
      if (typeof topicId !== 'string' || !topicId) return { ok: false, reason: 'missing-topic' };
      const template = apiEndpoints.topicDetails;
      const encoded = encodeURIComponent(topicId);
      const endpoint = buildTopicDetailsEndpoint(template, encoded);
      if (!endpoint) return { ok: false, reason: 'missing-endpoint' };
      const url = buildUrlWithParams(endpoint, { session: safeRegistryState.sessionId });
      try {
        const res = await fetch(url, { headers: { Accept: 'application/json' } });
        const payload = await res.json();
        if (!res.ok) return { ok: false, error: payload?.error };

        const list = Array.isArray(safeRegistryState.availableTopics)
          ? safeRegistryState.availableTopics
          : (safeRegistryState.availableTopics = []);
        /* IMPORTANT: Data provided by server is indexed by topic_id and are unique */
        const topicData = {
          topic_id: payload.topic_id,
          topic_name: payload.topic_name,
          partitions_count: payload.partitions_count,
        };
        const index = list.findIndex((entry) => entry.topic_id === topicId);
        if (index >= 0) list[index] = topicData;
        else list.push(topicData);
        const partitionMap = ensurePartitionMap();
        partitionMap.set(topicId, topicData.partitions_count);
        repopulate(list);
        const subjects = Array.isArray(payload.subjects) ? payload.subjects : [];
        return { ok: true, data: { ...topicData, subjects } };
      } catch (error) {
        return { ok: false, error };
      }
    };
    let inflight = null;
    const updateSubjectsForTopic = async (input) => {
      if (!usesKafkaWorkflow || !registrySubjectSelect) return null;
      const topicId = typeof input === 'string' ? input : input?.topic_id;
      if (topicId && inflight && inflight.topic === topicId && inflight.promise)
        return inflight.promise;
      if (!topicId) {
        inflight = null;
        populateRegistrySubjects([], { allowWhenInactive: true });
        return null;
      }
      const promise = fetchTopicDetails(topicId).then((outcome) => {
        if (!outcome.ok || !outcome.data) {
          populateRegistrySubjects([], { allowWhenInactive: true });
          throw new Error(outcome.error ? String(outcome.error) : 'Failed to load topic details.');
        }
        const subjects = Array.isArray(outcome.data.subjects) ? outcome.data.subjects : [];
        populateRegistrySubjects(subjects, { allowWhenInactive: true });
        return { ...outcome.data, subjects };
      });
      inflight = { topic: topicId, promise };
      try {
        return await promise;
      } finally {
        if (inflight && inflight.promise === promise) inflight = null;
      }
    };
    const applyKafkaTopics = (payload) => {
      if (!usesKafkaWorkflow) return { ok: false, reason: 'unsupported' };
      storeRegistryTopicsFromResponse(payload);
      return { ok: true, data: payload };
    };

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
    typeof target[namespace] === 'object' && target[namespace] ? target[namespace] : {};
  target[namespace] = { ...existing, createTopicsPane };
  if (typeof module === 'object' && module && module.exports) module.exports = target[namespace];
})(typeof globalThis !== 'undefined' ? globalThis : this);
