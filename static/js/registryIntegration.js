(function registerRegistryIntegrationModule(root) {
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
  const namespace = 'StreamWeaverRegistryIntegration';
  const noop = () => {};
  const identity = (value) => value;
  const asyncNoop = async () => ({ ok: false });

  const topicsPaneModule =
    typeof target.StreamWeaverTopicsPane === 'object' && target.StreamWeaverTopicsPane
      ? target.StreamWeaverTopicsPane
      : null;
  const createTopicsPane =
    topicsPaneModule && typeof topicsPaneModule.createTopicsPane === 'function'
      ? topicsPaneModule.createTopicsPane
      : () => ({
          storeRegistryTopicsFromResponse: noop,
          applyKafkaTopics: () => ({ ok: false, reason: 'unsupported' }),
          fetchKafkaTopicCatalogue: async () => ({ ok: false, reason: 'unsupported' }),
          refreshKafkaTopics: async () => ({ ok: false, reason: 'unsupported' }),
          fetchTopicDetails: async () => ({ ok: false, reason: 'unsupported' }),
          updateSubjectsForTopic: async () => null,
        });

  const subjectsPaneModule =
    typeof target.StreamWeaverSubjectsPane === 'object' && target.StreamWeaverSubjectsPane
      ? target.StreamWeaverSubjectsPane
      : null;
  const createSubjectsPane =
    subjectsPaneModule && typeof subjectsPaneModule.createSubjectsPane === 'function'
      ? subjectsPaneModule.createSubjectsPane
      : () => ({
          setRegistrySchemaSelectValue: noop,
          fetchRegistrySubjectSchemas: async () => ({ ok: false, schemas: [] }),
          resetRegistrySchemaSelect: noop,
          populateRegistrySubjects: noop,
          updateRegistrySchemaSelect: noop,
          loadRegistrySubject: async () => ({ ok: false }),
        });

  function createRegistryIntegration(options = {}) {
    const {
      apiEndpoints = {},
      registryState = {},
      consumerState = null,
      CURRENT = null,
      elements = {},
      flags = {},
      helpers = {},
      constants = {},
    } = options;

    const {
      registrySubjectSelect = null,
      registrySchemaSelect = null,
      clientPropsInput = null,
      btnClientLoad = null,
      btnConnect = null,
      kafkaTopicInput = null,
      kafkaPartitionInput = null,
      kafkaKeyInput = null,
    } = elements;

    const {
      usesRegistryIntegration = false,
      usesKafkaWorkflow = false,
      isKafkaProducer = false,
      isKafkaConsumer = false,
      isRegistryViewer = false,
    } = flags;

    const {
      setStatus = noop,
      removeAttributeIfPossible = noop,
      buildUrlWithParams = identity,
      clearUI = noop,
      resetKafkaTopicSuggestions = noop,
      syncConsumerControls = noop,
      populateKafkaTopicDatalist = noop,
      normalisePartitionCount = (value) => value,
      clearConsumerNextAutoPollTimer = noop,
      resetKafkaPartitionSelect = noop,
      handleLoadResponse = asyncNoop,
      recordHttpDebugEntry = null,
    } = helpers;

    const { CONSUMER_NEXT_AUTO_POLL_DELAY_MS = 60000 } = constants;

    const safeRegistryState =
      registryState && typeof registryState === 'object' ? registryState : {};

    if (!(safeRegistryState.topicPartitions instanceof Map)) {
      safeRegistryState.topicPartitions = new Map();
    }
    if (!Array.isArray(safeRegistryState.availableTopics)) {
      safeRegistryState.availableTopics = [];
    }
    if (
      !safeRegistryState.clientProperties ||
      typeof safeRegistryState.clientProperties !== 'object'
    ) {
      safeRegistryState.clientProperties = {};
    }
    if (typeof safeRegistryState.propertiesText !== 'string') {
      safeRegistryState.propertiesText = null;
    }
    function normalizeSchemaIdValue(candidate) {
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
      if (typeof candidate === 'object') {
        if (Object.prototype.hasOwnProperty.call(candidate, 'schema_id')) {
          return normalizeSchemaIdValue(candidate.schema_id);
        }
        if (Object.prototype.hasOwnProperty.call(candidate, 'schemaId')) {
          return normalizeSchemaIdValue(candidate.schemaId);
        }
        if (Object.prototype.hasOwnProperty.call(candidate, 'id')) {
          return normalizeSchemaIdValue(candidate.id);
        }
      }
      return null;
    }

    function normalizeSubjectId(value) {
      if (value === undefined || value === null) {
        return null;
      }
      if (typeof value === 'number') {
        return value;
      }
      if (typeof value === 'bigint') {
        return Number(value);
      }
      if (typeof value === 'string') {
        const trimmed = value.trim();
        return trimmed ? Number(trimmed) : null;
      }
      if (typeof value === 'object' && value) {
        if (Object.prototype.hasOwnProperty.call(value, 'subject_id')) {
          return normalizeSubjectId(value.subject_id);
        }
        if (Object.prototype.hasOwnProperty.call(value, 'subjectId')) {
          return normalizeSubjectId(value.subjectId);
        }
      }
      return null;
    }

    const shouldUseSubjectsPane = !isKafkaConsumer;
    const subjectsPane = shouldUseSubjectsPane
      ? createSubjectsPane({
          safeRegistryState,
          apiEndpoints,
          flags: { usesKafkaWorkflow, isKafkaProducer, isKafkaConsumer, isRegistryViewer },
          elements: { registrySubjectSelect, registrySchemaSelect },
          helpers: {
            setStatus,
            clearUI,
            removeAttributeIfPossible,
            buildUrlWithParams,
            recordHttpDebugEntry,
            resetKafkaTopicSuggestions,
            syncConsumerControls,
            handleLoadResponse,
          },
        })
      : {
          setRegistrySchemaSelectValue: noop,
          fetchRegistrySubjectSchemas: async () => ({ ok: false, schemas: [] }),
          resetRegistrySchemaSelect: noop,
          populateRegistrySubjects: noop,
          updateRegistrySchemaSelect: noop,
          loadRegistrySubject: async () => ({ ok: false }),
        };

    const {
      setRegistrySchemaSelectValue,
      fetchRegistrySubjectSchemas,
      resetRegistrySchemaSelect,
      populateRegistrySubjects,
      updateRegistrySchemaSelect,
      loadRegistrySubject,
    } = subjectsPane;

    const topicsPane = createTopicsPane({
      safeRegistryState,
      apiEndpoints,
      flags: { usesKafkaWorkflow },
      elements: { registrySubjectSelect },
      helpers: {
        populateKafkaTopicDatalist,
        buildUrlWithParams,
        populateRegistrySubjects,
        syncConsumerControls,
      },
    });

    const {
      storeRegistryTopicsFromResponse,
      applyKafkaTopics,
      fetchKafkaTopicCatalogue,
      refreshKafkaTopics,
      fetchTopicDetails,
      updateSubjectsForTopic,
    } = topicsPane;

    function updateClientLoadButtonState() {
      if (!btnClientLoad) {
        return;
      }
      const hasFile = Boolean(clientPropsInput?.files && clientPropsInput.files.length > 0);
      btnClientLoad.disabled = !hasFile;
      if (btnClientLoad.disabled) {
        btnClientLoad.setAttribute('aria-disabled', 'true');
      } else {
        removeAttributeIfPossible(btnClientLoad, 'aria-disabled');
      }
    }

    function readClientPropertiesFile(file) {
      return new Promise((resolve, reject) => {
        if (!file) {
          reject(new Error('No file supplied.'));
          return;
        }
        const reader = new FileReader();
        reader.onload = () => resolve(typeof reader.result === 'string' ? reader.result : '');
        reader.onerror = () => reject(reader.error || new Error('Failed to read file.'));
        reader.readAsText(file);
      });
    }

    function parseClientPropertiesText(text) {
      if (typeof text !== 'string') {
        return {};
      }
      const result = {};
      const lines = text.split(/\r?\n/);
      lines.forEach((line) => {
        if (typeof line !== 'string') {
          return;
        }
        const trimmed = line.trim();
        if (!trimmed || trimmed.startsWith('#') || trimmed.startsWith('//')) {
          return;
        }
        const delimiterIndex = (() => {
          const eqIndex = trimmed.indexOf('=');
          if (eqIndex >= 0) return eqIndex;
          const colonIndex = trimmed.indexOf(':');
          if (colonIndex >= 0) return colonIndex;
          return -1;
        })();
        if (delimiterIndex === -1) {
          return;
        }
        const key = trimmed.slice(0, delimiterIndex).trim();
        const value = trimmed.slice(delimiterIndex + 1).trim();
        if (!key) {
          return;
        }
        result[key] = value;
      });
      return result;
    }

    function resetRegistryWorkflow({ keepProperties = false } = {}) {
      safeRegistryState.sessionId = null;
      safeRegistryState.sessionMeta = null;
      safeRegistryState.availableTopics = [];
      if (!keepProperties) {
        safeRegistryState.propertiesText = null;
        safeRegistryState.clientProperties = {};
        safeRegistryState.lastLoadedFileName = '';
      }
      populateRegistrySubjects([], { allowWhenInactive: true });
      resetRegistrySchemaSelect();
      clearUI();
      resetKafkaTopicSuggestions({ clearInput: true });
      if (registrySubjectSelect && registrySubjectSelect.dataset) {
        registrySubjectSelect.dataset.manualSelection = 'false';
        delete registrySubjectSelect.dataset.selectedSubjectId;
        delete registrySubjectSelect.dataset.selectedSubjectName;
      }
      if (isKafkaConsumer && consumerState) {
        clearConsumerNextAutoPollTimer();
        consumerState.subscribed = false;
        consumerState.subscribedTopic = '';
        consumerState.selectedTopic = '';
        consumerState.selectedPartition = '';
        consumerState.partitionManuallySelected = false;
        consumerState.fetchingTopics = false;
        consumerState.isAdvancing = false;
        consumerState.topicMetadataPending = false;
        consumerState.canRequestNext = false;
        consumerState.awaitingNextRecord = false;
        consumerState.awaitingNextTimerId = null;
        consumerState.awaitingNextPollMs = CONSUMER_NEXT_AUTO_POLL_DELAY_MS;
        syncConsumerControls();
      }
    }

    async function refreshRegistrySubjects() {
      if (!apiEndpoints.subjects) {
        populateRegistrySubjects([], { allowWhenInactive: true });
        return { ok: false, reason: 'missing-endpoint' };
      }
      try {
        const res = await fetch(apiEndpoints.subjects, {
          headers: { Accept: 'application/json' },
        });
        let payload = null;
        try {
          payload = await res.json();
        } catch (err) {
          setStatus('Invalid response while fetching subjects.', 'err');
          return { ok: false, reason: 'invalid-json', error: err };
        }
        if (!res.ok) {
          const message =
            payload && typeof payload.error === 'string'
              ? payload.error
              : 'Failed to load subjects.';
          setStatus(message, 'err');
          return { ok: false, reason: 'http-error', error: message };
        }
        const subjects = Array.isArray(payload?.subjects) ? payload.subjects : [];
        populateRegistrySubjects(subjects, { allowWhenInactive: true });
        return { ok: true, subjects };
      } catch (err) {
        setStatus('Network error while fetching subjects.', 'err');
        return { ok: false, reason: 'network-error', error: err };
      }
    }

    function selectOptionDataset(option) {
      if (!option) {
        return { subjectId: null, subjectName: '' };
      }
      const subjectId = normalizeSubjectId(option.dataset?.subjectId ?? option.value);
      const subjectName =
        typeof option.dataset?.subjectName === 'string' && option.dataset.subjectName.trim()
          ? option.dataset.subjectName.trim()
          : (option.textContent || '').trim();
      return { subjectId, subjectName };
    }

    async function loadSchemaForSelection(subjectId, schemaId, { subjectName } = {}) {
      const resolvedSubjectId = normalizeSubjectId(subjectId);
      const resolvedSchemaId = normalizeSchemaIdValue(schemaId);
      if (resolvedSubjectId === null || resolvedSchemaId === null) {
        return { ok: false, reason: 'missing-selection' };
      }
      if (registrySubjectSelect && registrySubjectSelect.dataset) {
        const subjectLabel = subjectName || String(resolvedSubjectId);
        registrySubjectSelect.dataset.selectedSubjectId = String(resolvedSubjectId);
        registrySubjectSelect.dataset.selectedSubjectName = subjectLabel;
      }
      const outcome = await loadRegistrySubject(resolvedSubjectId, resolvedSchemaId, {
        subjectId: resolvedSubjectId,
        subjectName: subjectName || String(resolvedSubjectId),
        schemaId: resolvedSchemaId,
      });
      if (outcome && outcome.ok) {
        updateRegistrySchemaSelect(outcome.data, resolvedSchemaId);
      }
      return outcome;
    }

    async function handleSubjectChange(event) {
      const option = event?.target?.selectedOptions?.[0] || null;
      const { subjectId, subjectName } = selectOptionDataset(option);
      if (registrySubjectSelect && registrySubjectSelect.dataset) {
        const hasSubjectId = subjectId !== null;
        const label = subjectName || (hasSubjectId ? String(subjectId) : '');
        registrySubjectSelect.dataset.manualSelection = hasSubjectId ? 'true' : 'false';
        if (hasSubjectId) {
          registrySubjectSelect.dataset.selectedSubjectId = String(subjectId);
          registrySubjectSelect.dataset.selectedSubjectName = label;
        } else {
          delete registrySubjectSelect.dataset.selectedSubjectId;
          delete registrySubjectSelect.dataset.selectedSubjectName;
        }
      }

      if (isKafkaConsumer && consumerState && subjectId !== null) {
        consumerState.partitionManuallySelected = false;
      }

      if (subjectId === null) {
        clearUI();
        resetRegistrySchemaSelect();
        setStatus('Select a subject to view schemas.', 'info');
        return;
      }

      clearUI();
      resetRegistrySchemaSelect('Loading schema list…');
      const label = subjectName || String(subjectId);
      setStatus(`Loading schema list for “${label}”…`, 'info');
      const result = await fetchRegistrySubjectSchemas(subjectId, {
        subjectId,
        displayLabel: label,
      });
      if (!result || !result.ok) {
        const message =
          result && typeof result.error === 'string' && result.error.trim()
            ? result.error.trim()
            : `Failed to load schemas for “${label}”.`;
        resetRegistrySchemaSelect();
        setStatus(message, 'err');
        return;
      }

      const availableOptions = Array.from(registrySchemaSelect?.options || []).filter(
        (opt) => opt && opt.value
      );
      if (availableOptions.length === 0) {
        setStatus(`No schemas available for “${label}”.`, 'err');
        return;
      }

      const firstOption = availableOptions[0];
      const targetSchemaId = normalizeSchemaIdValue(firstOption.value);
      if (targetSchemaId !== null) {
        setRegistrySchemaSelectValue(targetSchemaId);
        await loadSchemaForSelection(subjectId, targetSchemaId, { subjectName: label });
      }
    }

    async function handleSchemaChange(event) {
      const schemaId = normalizeSchemaIdValue(event?.target?.value);
      if (schemaId === null) {
        return;
      }
      const subjectCandidate =
        safeRegistryState.selectedSubjectId !== undefined &&
        safeRegistryState.selectedSubjectId !== null
          ? safeRegistryState.selectedSubjectId
          : registrySubjectSelect?.value;
      const resolvedSubjectId = normalizeSubjectId(subjectCandidate);
      const subjectName =
        safeRegistryState.selectedSubjectLabel || safeRegistryState.selectedSubject;
      await loadSchemaForSelection(resolvedSubjectId, schemaId, {
        subjectName,
      });
    }

    function handleClientPropsFileChange() {
      updateClientLoadButtonState();
      resetRegistryWorkflow();
      if (btnConnect) {
        btnConnect.disabled = true;
      }
      const file = clientPropsInput?.files && clientPropsInput.files[0];
      if (!file) {
        setStatus('Upload Schema Registry client properties to get started.', 'info');
        return;
      }
      safeRegistryState.lastLoadedFileName = file.name || '';
      setStatus(`Ready to load ${safeRegistryState.lastLoadedFileName}. Click Load.`, 'info');
    }

    async function handleClientPropsLoadClick() {
      if (!clientPropsInput || !clientPropsInput.files || clientPropsInput.files.length === 0) {
        setStatus('Pick a client properties file before clicking Load.', 'err');
        return;
      }
      const file = clientPropsInput.files[0];
      resetRegistryWorkflow({ keepProperties: true });
      safeRegistryState.lastLoadedFileName = file.name || '';
      if (btnClientLoad) {
        btnClientLoad.disabled = true;
      }
      if (btnConnect) {
        btnConnect.disabled = true;
      }
      setStatus(`Reading ${file.name || 'client.properties'}…`, 'info');
      try {
        const text = await readClientPropertiesFile(file);
        if (!text || !text.trim()) {
          safeRegistryState.propertiesText = null;
          safeRegistryState.clientProperties = {};
          if (btnConnect) btnConnect.disabled = true;
          setStatus('Client properties file was empty.', 'err');
          return;
        }
        safeRegistryState.propertiesText = text;
        safeRegistryState.clientProperties = parseClientPropertiesText(text);
        safeRegistryState.sessionId = null;
        safeRegistryState.sessionMeta = null;
        if (btnConnect) {
          btnConnect.disabled = false;
          removeAttributeIfPossible(btnConnect, 'aria-disabled');
        }
        setStatus(
          `Loaded client properties from ${safeRegistryState.lastLoadedFileName}. Click Connect to continue.`,
          'info'
        );
      } catch (err) {
        console.error('Failed to read client properties file:', err);
        safeRegistryState.propertiesText = null;
        safeRegistryState.lastLoadedFileName = '';
        if (btnConnect) {
          btnConnect.disabled = true;
        }
        setStatus('Failed to read client properties file.', 'err');
      } finally {
        updateClientLoadButtonState();
      }
    }

    async function handleRegistryConnectClick() {
      if (!apiEndpoints.session) {
        setStatus('Schema Registry session endpoint is unavailable.', 'err');
        return;
      }
      const propertiesText =
        typeof safeRegistryState.propertiesText === 'string'
          ? safeRegistryState.propertiesText
          : '';
      if (!propertiesText.trim()) {
        setStatus('Load a client properties file before connecting.', 'err');
        return;
      }
      if (btnConnect) {
        btnConnect.disabled = true;
      }
      clearUI();
      resetRegistrySchemaSelect();
      setStatus('Connecting to Schema Registry…', 'info');
      try {
        const response = await fetch(apiEndpoints.session, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ properties: propertiesText }),
        });
        let payload = null;
        try {
          payload = await response.json();
        } catch (err) {
          setStatus('Invalid response while creating session.', 'err');
          return;
        }
        if (!response.ok) {
          const message =
            payload && typeof payload.error === 'string'
              ? payload.error
              : 'Failed to create session.';
          setStatus(message, 'err');
          return;
        }
        const sessionInfo =
          payload?.session && typeof payload.session === 'object' ? payload.session : {};
        safeRegistryState.sessionId =
          typeof sessionInfo.id === 'string'
            ? sessionInfo.id.trim()
            : sessionInfo.id
              ? String(sessionInfo.id)
              : '';
        safeRegistryState.sessionMeta = sessionInfo;
        const subjects = Array.isArray(payload?.subjects) ? payload.subjects : [];
        populateRegistrySubjects(subjects, { allowWhenInactive: true });
        setStatus('Connected to Schema Registry. Select a subject to continue.', 'ok');
      } catch (err) {
        console.error('Failed to establish Schema Registry session:', err);
        setStatus('Network error while creating session.', 'err');
      } finally {
        if (btnConnect) {
          btnConnect.disabled = false;
        }
      }
    }

    function buildSchemaByIdEndpoint(schemaId) {
      if (!apiEndpoints.schema) {
        return '';
      }
      const encoded = encodeURIComponent(schemaId);
      const template = apiEndpoints.schema;
      if (template.includes('{schema_id}')) {
        return template.replace('{schema_id}', encoded);
      }
      if (template.includes('__SCHEMA_ID__')) {
        return template.replace('__SCHEMA_ID__', encoded);
      }
      if (template.endsWith('/')) {
        return `${template}${encoded}`;
      }
      return `${template}/${encoded}`;
    }

    async function fetchSchemaById(schemaId) {
      const normalized = normalizeSchemaIdValue(schemaId);
      if (!normalized) {
        return { ok: false, reason: 'missing-schema-id' };
      }
      const endpoint = buildSchemaByIdEndpoint(normalized);
      if (!endpoint) {
        return { ok: false, reason: 'missing-endpoint' };
      }
      const url = buildUrlWithParams(endpoint, { session: safeRegistryState.sessionId });
      try {
        const res = await fetch(url, { headers: { Accept: 'application/json' } });
        let payload = null;
        try {
          payload = await res.json();
        } catch (err) {
          setStatus(`Invalid response while fetching schema ${normalized}.`, 'err');
          return { ok: false, reason: 'invalid-json', error: err };
        }
        if (!res.ok) {
          const message =
            payload && typeof payload.error === 'string'
              ? payload.error
              : `Failed to fetch schema metadata for ${normalized}.`;
          setStatus(message, 'err');
          return { ok: false, reason: 'http-error', error: message };
        }
        const metadata = payload && typeof payload.metadata === 'object' ? payload.metadata : null;
        return { ok: true, payload, detail: metadata };
      } catch (err) {
        console.error('Failed to fetch schema by ID:', err);
        setStatus(`Network error while fetching schema ${normalized}.`, 'err');
        return { ok: false, reason: 'network-error', error: err };
      }
    }

    function applyConsumerTopicMetadata(payload) {
      if (!payload || typeof payload !== 'object') {
        return { topic: null, primarySubjectId: null, records: [] };
      }
      const topicId = normalizeSubjectId(payload.topic_id ?? payload.topic);
      const primarySubjectId = normalizeSubjectId(payload.primary_subject_id ?? payload.subject_id);
      const records = Array.isArray(payload.subjects) ? payload.subjects : [];
      return {
        topic: topicId,
        primarySubjectId,
        records,
      };
    }

    async function fetchConsumerTopicMetadata(topic) {
      const topicId = normalizeSubjectId(topic);
      if (topicId === null) {
        return { ok: false, reason: 'missing-topic' };
      }
      const outcome = await fetchTopicDetails(topicId);
      if (!outcome || !outcome.ok || !outcome.data) {
        return { ok: false, reason: 'unavailable' };
      }
      const primarySubjectId = normalizeSubjectId(
        outcome.data.primary_subject_id ?? outcome.data.subject_id
      );
      return {
        ok: true,
        topic: topicId,
        subjectId: primarySubjectId,
        records: Array.isArray(outcome.data.subjects) ? outcome.data.subjects : [],
      };
    }

    function initializeRegistryIntegration() {
      updateClientLoadButtonState();
      if (clientPropsInput) {
        clientPropsInput.addEventListener('change', handleClientPropsFileChange);
      }
      if (btnClientLoad) {
        btnClientLoad.addEventListener('click', handleClientPropsLoadClick);
      }
      if (btnConnect) {
        btnConnect.addEventListener('click', handleRegistryConnectClick);
      }
      if (registrySubjectSelect) {
        registrySubjectSelect.addEventListener('change', handleSubjectChange);
      }
      if (registrySchemaSelect && (isKafkaProducer || isRegistryViewer)) {
        registrySchemaSelect.addEventListener('change', handleSchemaChange);
      }

      if (registrySubjectSelect) {
        const initialOptions = Array.from(registrySubjectSelect.options || [])
          .filter((option) => option && !option.disabled && option.value)
          .map((option) => ({
            subject_id: normalizeSubjectId(option.dataset?.subjectId ?? option.value),
            subject_name:
              typeof option.dataset?.subjectName === 'string' && option.dataset.subjectName.trim()
                ? option.dataset.subjectName.trim()
                : (option.textContent || '').trim(),
          }))
          .filter((entry) => entry.subject_id !== null);
        populateRegistrySubjects(initialOptions, { allowWhenInactive: true });
      } else {
        populateRegistrySubjects([], { allowWhenInactive: true });
      }

      if (usesRegistryIntegration && !isKafkaProducer && !isKafkaConsumer) {
        refreshRegistrySubjects().catch((err) => {
          console.error('Failed to refresh registry subjects during initialisation:', err);
        });
      }

      if (usesKafkaWorkflow) {
        refreshKafkaTopics().catch((err) => {
          console.error('Failed to refresh Kafka topics during initialisation:', err);
        });
      }

      if (!CURRENT?.kind) {
        setStatus('Upload Schema Registry client properties to get started.', 'info');
      }
    }

    return {
      initializeRegistryIntegration,
      resetRegistryWorkflow,
      refreshKafkaTopics,
      fetchKafkaTopicCatalogue,
      applyKafkaTopics,
      fetchTopicDetails,
      updateSubjectsForTopic,
      updateClientLoadButtonState,
      storeRegistryTopicsFromResponse,
      setRegistrySchemaSelectValue,
      loadRegistrySubject,
      fetchRegistrySubjectSchemas,
      fetchSchemaById,
      applyConsumerTopicMetadata,
      fetchConsumerTopicMetadata,
    };
  }

  const api = { createRegistryIntegration };
  if (target) {
    target[namespace] = api;
  }
  if (typeof module === 'object' && module && module.exports) {
    module.exports = api;
  }
})(typeof globalThis !== 'undefined' ? globalThis : this);
