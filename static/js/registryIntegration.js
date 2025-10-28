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
          fetchRegistrySubjectVersions: async () => ({ ok: false, schemas: [] }),
          ensureSubjectSchemaMetadata: async () => ({ ok: false, schemas: [] }),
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
      registrySchemaMeta = null,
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
      escapeHtml = (value) => String(value ?? ''),
      recordHttpDebugEntry = null,
    } = helpers;

    const { CONSUMER_NEXT_AUTO_POLL_DELAY_MS = 60000 } = constants;

    const safeRegistryState =
      registryState && typeof registryState === 'object' ? registryState : {};

    if (!(safeRegistryState.subjectByTopic instanceof Map)) {
      safeRegistryState.subjectByTopic = new Map();
    }
    if (!(safeRegistryState.topicSubjectsByTopic instanceof Map)) {
      safeRegistryState.topicSubjectsByTopic = new Map();
    }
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
    if (typeof safeRegistryState.selectedSubjectId !== 'string') {
      safeRegistryState.selectedSubjectId = '';
    }
    if (typeof safeRegistryState.selectedSubject !== 'string') {
      safeRegistryState.selectedSubject = '';
    }
    if (typeof safeRegistryState.selectedSubjectLabel !== 'string') {
      safeRegistryState.selectedSubjectLabel = '';
    }
    if (typeof safeRegistryState.selectedSchemaId !== 'string') {
      safeRegistryState.selectedSchemaId = '';
    }
    if (typeof safeRegistryState.selectedVersion !== 'string') {
      safeRegistryState.selectedVersion = '';
    }
    if (typeof safeRegistryState.subjectManuallySelected !== 'boolean') {
      safeRegistryState.subjectManuallySelected = false;
    }

    function normalizeSchemaIdValue(candidate) {
      if (candidate === undefined || candidate === null) {
        return '';
      }
      if (typeof candidate === 'string') {
        return candidate.trim();
      }
      if (typeof candidate === 'number' && Number.isFinite(candidate)) {
        return String(candidate);
      }
      if (typeof candidate === 'bigint') {
        return candidate.toString();
      }
      return String(candidate).trim();
    }

    function normalizeSubjectId(value) {
      if (value === undefined || value === null) {
        return '';
      }
      return String(value).trim();
    }

    function updateSchemaMetadataDisplay(metadata) {
      if (!registrySchemaMeta) {
        return;
      }
      const meta = metadata && typeof metadata === 'object' ? metadata : null;
      const schemaId = normalizeSchemaIdValue(meta?.schema_id ?? meta?.schemaId ?? meta?.id);
      const versionLabel =
        meta && meta.version !== undefined && meta.version !== null ? String(meta.version) : '';
      const typeLabel =
        meta && typeof meta.schema_type === 'string' && meta.schema_type.trim()
          ? meta.schema_type.trim()
          : '';

      const idDisplay = schemaId || '-NA-';
      const versionDisplay = versionLabel || '-NA-';
      const typeDisplay = typeLabel || '-NA-';

      registrySchemaMeta.innerHTML =
        `<span class="schema-meta-id">ID: ${escapeHtml(idDisplay)}</span>` +
        `<span class="schema-meta-version">Version: ${escapeHtml(versionDisplay)}</span>` +
        `<span class="schema-meta-type">Type: ${escapeHtml(typeDisplay)}</span>`;

      if (
        registrySchemaMeta.classList &&
        typeof registrySchemaMeta.classList.remove === 'function'
      ) {
        registrySchemaMeta.classList.remove('missing-metadata');
      }
      if (!schemaId || !versionLabel) {
        if (
          registrySchemaMeta.classList &&
          typeof registrySchemaMeta.classList.add === 'function'
        ) {
          registrySchemaMeta.classList.add('missing-metadata');
        }
      }

      if (meta) {
        try {
          registrySchemaMeta.dataset.metadata = JSON.stringify(meta);
        } catch (err) {
          console.warn('Failed to serialise schema metadata dataset attribute:', err);
          delete registrySchemaMeta.dataset.metadata;
        }
      } else {
        delete registrySchemaMeta.dataset.metadata;
      }
    }

    const subjectsPane = createSubjectsPane({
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
        updateSchemaMetadataDisplay,
      },
    });

    const {
      setRegistrySchemaSelectValue,
      fetchRegistrySubjectVersions,
      ensureSubjectSchemaMetadata,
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
      safeRegistryState.selectedSubjectId = '';
      safeRegistryState.selectedSubject = '';
      safeRegistryState.selectedSubjectLabel = '';
      safeRegistryState.selectedSchemaId = '';
      safeRegistryState.selectedVersion = '';
      safeRegistryState.subjectManuallySelected = false;
      safeRegistryState.subjectByTopic = new Map();
      safeRegistryState.topicSubjectsByTopic = new Map();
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

    function collectInitialSubjectRecords() {
      if (!registrySubjectSelect) {
        return [];
      }
      const options = Array.from(registrySubjectSelect.options || []);
      return options
        .filter((opt) => opt && !opt.disabled && opt.value)
        .map((opt) => {
          const subjectId = normalizeSubjectId(opt.dataset?.subjectId ?? opt.value);
          if (!subjectId) {
            return null;
          }
          const label =
            typeof opt.dataset?.subjectName === 'string' && opt.dataset.subjectName.trim()
              ? opt.dataset.subjectName.trim()
              : (opt.textContent || '').trim();
          return {
            subject_id: subjectId,
            subject_name: label || subjectId,
          };
        })
        .filter(Boolean);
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
        return { subjectId: '', subjectName: '' };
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
      if (!resolvedSubjectId || !resolvedSchemaId) {
        return { ok: false, reason: 'missing-selection' };
      }
      safeRegistryState.selectedSubjectId = resolvedSubjectId;
      safeRegistryState.selectedSubject = subjectName || resolvedSubjectId;
      safeRegistryState.selectedSubjectLabel = subjectName || resolvedSubjectId;
      safeRegistryState.selectedSchemaId = resolvedSchemaId;
      safeRegistryState.selectedVersion = '';
      const outcome = await loadRegistrySubject(resolvedSubjectId, resolvedSchemaId, {
        subjectId: resolvedSubjectId,
        subjectName: subjectName || resolvedSubjectId,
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
      safeRegistryState.selectedSubjectId = subjectId;
      safeRegistryState.selectedSubject = subjectName || subjectId;
      safeRegistryState.selectedSubjectLabel = subjectName || subjectId;
      safeRegistryState.selectedSchemaId = '';
      safeRegistryState.selectedVersion = '';
      safeRegistryState.subjectManuallySelected = Boolean(subjectId);

      if (isKafkaConsumer && consumerState && subjectId) {
        consumerState.partitionManuallySelected = false;
      }

      if (!subjectId) {
        clearUI();
        resetRegistrySchemaSelect();
        setStatus('Select a subject to view schemas.', 'info');
        return;
      }

      clearUI();
      resetRegistrySchemaSelect('Loading schema list…');
      const label = subjectName || subjectId;
      setStatus(`Loading schema list for “${label}”…`, 'info');
      const result = await fetchRegistrySubjectVersions(subjectId, {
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
      if (targetSchemaId) {
        setRegistrySchemaSelectValue(targetSchemaId);
        await loadSchemaForSelection(subjectId, targetSchemaId, { subjectName: label });
      }
    }

    async function handleSchemaChange(event) {
      const schemaId = normalizeSchemaIdValue(event?.target?.value);
      if (!schemaId) {
        return;
      }
      const option = event?.target?.selectedOptions?.[0] || null;
      const subjectId = normalizeSubjectId(option?.dataset?.subjectId);
      const subjectName = option?.dataset?.subjectName || safeRegistryState.selectedSubjectLabel;
      await loadSchemaForSelection(subjectId || safeRegistryState.selectedSubjectId, schemaId, {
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
        if (metadata) {
          updateSchemaMetadataDisplay(metadata);
        }
        return { ok: true, payload, detail: metadata };
      } catch (err) {
        console.error('Failed to fetch schema by ID:', err);
        setStatus(`Network error while fetching schema ${normalized}.`, 'err');
        return { ok: false, reason: 'network-error', error: err };
      }
    }

    function findVersionForSchemaId(schemaId) {
      const normalized = normalizeSchemaIdValue(schemaId);
      if (!normalized || !registrySchemaSelect) {
        return null;
      }
      const option = Array.from(registrySchemaSelect.options || []).find(
        (opt) => opt && opt.value === normalized
      );
      if (!option) {
        return null;
      }
      return {
        schema_id: normalized,
        schema_display_name:
          (option.dataset && option.dataset.schemaDisplayName) || option.textContent || normalized,
      };
    }

    function normalizeCandidateList(entries) {
      if (!Array.isArray(entries)) {
        return [];
      }
      return entries
        .map((entry) => {
          if (!entry || typeof entry !== 'object') {
            return null;
          }
          const subjectId = normalizeSubjectId(
            entry.subject_id ?? entry.subjectId ?? entry.subject
          );
          const schemaId = normalizeSchemaIdValue(entry.schema_id ?? entry.schemaId);
          if (!subjectId && !schemaId) {
            return null;
          }
          return {
            subject_id: subjectId,
            schema_id: schemaId,
            strategy: typeof entry.strategy === 'string' ? entry.strategy.trim() : '',
          };
        })
        .filter(Boolean);
    }

    function normalizeTopicSubjectRecords(entries) {
      if (!Array.isArray(entries)) {
        return [];
      }
      return entries
        .map((entry) => {
          if (!entry || typeof entry !== 'object') {
            return null;
          }
          const subjectId = normalizeSubjectId(
            entry.subject_id ?? entry.subjectId ?? entry.subject
          );
          if (!subjectId) {
            return null;
          }
          return {
            subject_id: subjectId,
            subject_name:
              typeof entry.subject_name === 'string' && entry.subject_name.trim()
                ? entry.subject_name.trim()
                : '',
            schema_id: normalizeSchemaIdValue(entry.schema_id ?? entry.schemaId),
            schema_display_name:
              typeof entry.schema_display_name === 'string' && entry.schema_display_name.trim()
                ? entry.schema_display_name.trim()
                : '',
            qualifier: typeof entry.qualifier === 'string' ? entry.qualifier.trim() : '',
            type: typeof entry.type === 'string' ? entry.type.trim() : '',
            strategy: typeof entry.strategy === 'string' ? entry.strategy.trim() : '',
            candidates: normalizeCandidateList(entry.candidates),
          };
        })
        .filter(Boolean);
    }

    function selectPrimarySubjectFromRecords(records) {
      if (!Array.isArray(records) || records.length === 0) {
        return '';
      }
      let best = '';
      let bestRank = null;
      records.forEach((record) => {
        const subjectId = normalizeSubjectId(record.subject_id);
        if (!subjectId) {
          return;
        }
        const qualifier =
          typeof record.qualifier === 'string' ? record.qualifier.toLowerCase() : '';
        const qualifierRank = qualifier === 'topic-found' ? 0 : qualifier === 'candidate' ? 1 : 2;
        const typeValue = typeof record.type === 'string' ? record.type.toLowerCase() : '';
        const typeRank = typeValue === 'value' ? 0 : typeValue === 'key' ? 1 : 2;
        const rankKey = [qualifierRank, typeRank, subjectId];
        if (
          !bestRank ||
          rankKey[0] < bestRank[0] ||
          (rankKey[0] === bestRank[0] &&
            (rankKey[1] < bestRank[1] || (rankKey[1] === bestRank[1] && subjectId < bestRank[2])))
        ) {
          best = subjectId;
          bestRank = rankKey;
        }
      });
      return best;
    }

    function applyConsumerTopicMetadata(payload) {
      if (!payload || typeof payload !== 'object') {
        return { topic: '', primarySubjectId: '', records: [] };
      }
      const topicId = normalizeSubjectId(payload.topic_id ?? payload.topic);
      const records = normalizeTopicSubjectRecords(payload.subjects);
      if (topicId) {
        safeRegistryState.topicSubjectsByTopic.set(topicId, records);
        const subjectSet = new Set();
        records.forEach((record) => {
          const subjectId = normalizeSubjectId(record.subject_id);
          if (subjectId) {
            subjectSet.add(subjectId);
          }
        });
        safeRegistryState.subjectByTopic.set(topicId, subjectSet);
      }
      return {
        topic: topicId,
        primarySubjectId: selectPrimarySubjectFromRecords(records),
        records,
      };
    }

    async function fetchConsumerTopicMetadata(topic) {
      const topicId = normalizeSubjectId(topic);
      if (!topicId) {
        return { ok: false, reason: 'missing-topic' };
      }
      if (
        safeRegistryState.topicSubjectsByTopic instanceof Map &&
        safeRegistryState.topicSubjectsByTopic.has(topicId)
      ) {
        const records = safeRegistryState.topicSubjectsByTopic.get(topicId) || [];
        return {
          ok: true,
          topic: topicId,
          subjectId: selectPrimarySubjectFromRecords(records),
          records,
        };
      }
      return { ok: false, reason: 'unavailable' };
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

      const initialSubjects = collectInitialSubjectRecords();
      if (initialSubjects.length > 0) {
        populateRegistrySubjects(initialSubjects, { allowWhenInactive: true });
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
      updateSchemaMetadataDisplay,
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
      fetchRegistrySubjectVersions,
      fetchSchemaById,
      ensureSubjectSchemaMetadata,
      findVersionForSchemaId,
      normalizeCandidateList,
      normalizeTopicSubjectRecords,
      selectPrimarySubjectFromRecords,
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
