(function attachTopicsPane(root) {
  const moduleAccess = (function getAccess(rootScope) {
    const namespace =
      typeof rootScope === 'object' &&
      rootScope &&
      typeof rootScope.StreamWeaverModuleAccess === 'object'
        ? rootScope.StreamWeaverModuleAccess
        : null;

    if (namespace && typeof namespace.getModuleAccess === 'function') {
      return namespace.getModuleAccess(rootScope);
    }

    if (namespace && typeof namespace.loadSharedGlobals === 'function') {
      return namespace;
    }

    if (typeof require === 'function') {
      try {
        const module = require('./moduleAccess');
        if (module && typeof module.getModuleAccess === 'function') {
          return module.getModuleAccess(rootScope);
        }
        if (module && typeof module.ensureModuleAccess === 'function') {
          return module.ensureModuleAccess(rootScope);
        }
        if (module && typeof module.resolveModuleAccess === 'function') {
          return module.resolveModuleAccess(rootScope);
        }
        if (module && typeof module.loadSharedGlobals === 'function') {
          return module;
        }
      } catch (error) {
        // ignore module resolution errors and fall through to throwing below
      }
    }

    throw new Error('StreamWeaverModuleAccess.getModuleAccess is not available');
  })(root);

  const sharedGlobals = moduleAccess.loadSharedGlobals(root);

  const target = sharedGlobals.getGlobalTarget(root);
  const namespace = 'StreamWeaverTopicsPane';
  const noop = () => {};

  const registryUtilsModule = moduleAccess.resolveModule(root, {
    sharedGlobals,
    namespace: 'StreamWeaverRegistryUtils',
    requirePath: './registryUtils',
    validate: (candidate) => candidate && typeof candidate.normalizeTopicIdValue === 'function',
    errorMessage: 'StreamWeaverRegistryUtils.normalizeTopicIdValue is not available',
  });

  const { normalizeTopicIdValue } = registryUtilsModule;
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
      syncConsumerControls = noop,
    } = helpers;

    delete safeRegistryState.availableSubjects;
    delete safeRegistryState.topicDetailsByTopic;
    const ensurePartitionMap = () => {
      if (!(safeRegistryState.topicPartitions instanceof Map)) {
        safeRegistryState.topicPartitions = new Map();
      }
      return safeRegistryState.topicPartitions;
    };
    const normalizePartitionCount = (candidate) => {
      if (candidate === undefined || candidate === null) {
        return null;
      }
      if (typeof candidate === 'number') {
        return candidate;
      }
      if (typeof candidate === 'bigint') {
        return Number(candidate);
      }
      if (typeof candidate === 'string') {
        const trimmed = candidate.trim();
        return trimmed ? Number(trimmed) : null;
      }
      return null;
    };
    const sanitizeTopicEntry = (entry) => {
      if (!entry || typeof entry !== 'object') {
        return null;
      }
      const topicId = normalizeTopicIdValue(entry.topic_id ?? entry.topicId ?? entry.id);
      if (topicId === null) {
        return null;
      }
      const topicName =
        typeof entry.topic_name === 'string' && entry.topic_name.trim()
          ? entry.topic_name.trim()
          : typeof entry.name === 'string' && entry.name.trim()
            ? entry.name.trim()
            : '';
      const partitionsCount = normalizePartitionCount(
        entry.partitions_count ?? entry.partitionsCount ?? entry.partition_count
      );
      return {
        topic_id: topicId,
        topic_name: topicName,
        partitions_count: partitionsCount,
      };
    };
    const sanitizeTopicList = (topics = []) => {
      const map = new Map();
      if (!Array.isArray(topics)) {
        return [];
      }
      topics.forEach((entry) => {
        const sanitized = sanitizeTopicEntry(entry);
        if (!sanitized) {
          return;
        }
        map.set(sanitized.topic_id, sanitized);
      });
      return Array.from(map.values());
    };
    const repopulate = (topics = []) => populateKafkaTopicDatalist(topics);
    const syncTopicPartitions = (topics) => {
      const map = ensurePartitionMap();
      if (typeof map.clear === 'function') {
        map.clear();
      }
      if (!Array.isArray(topics)) {
        return;
      }
      topics.forEach((entry) => {
        const topicId = normalizeTopicIdValue(entry.topic_id);
        if (topicId === null) {
          return;
        }
        const partitions = normalizePartitionCount(entry.partitions_count);
        if (partitions !== null) {
          map.set(topicId, partitions);
        }
      });
    };
    const storeRegistryTopicsFromResponse = (payload) => {
      if (!usesKafkaWorkflow) return;
      const normalizedList = sanitizeTopicList(payload?.topics);
      safeRegistryState.availableTopics = normalizedList;
      syncTopicPartitions(normalizedList);
      repopulate(normalizedList);
      syncConsumerControls();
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
        syncConsumerControls();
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
      const normalizedTopicId = normalizeTopicIdValue(topicId);
      if (normalizedTopicId === null) return { ok: false, reason: 'missing-topic' };
      const template = apiEndpoints.topicDetails;
      const encoded = encodeURIComponent(String(normalizedTopicId));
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
        const topicData = sanitizeTopicEntry({
          topic_id: payload.topic_id ?? normalizedTopicId,
          topic_name: payload.topic_name,
          partitions_count: payload.partitions_count,
        });
        if (!topicData) {
          return { ok: false, reason: 'invalid-payload' };
        }
        const index = list.findIndex((entry) => entry.topic_id === topicData.topic_id);
        if (index >= 0) list[index] = topicData;
        else list.push(topicData);
        const partitionMap = ensurePartitionMap();
        if (topicData.partitions_count !== null) {
          partitionMap.set(topicData.topic_id, topicData.partitions_count);
        } else {
          partitionMap.delete(topicData.topic_id);
        }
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
      const topicId = normalizeTopicIdValue(
        typeof input === 'object' && input ? (input.topic_id ?? input.topicId ?? input.id) : input
      );
      if (topicId !== null && inflight && inflight.topic === topicId && inflight.promise)
        return inflight.promise;
      if (topicId === null) {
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
