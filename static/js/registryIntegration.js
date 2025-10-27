(function registerRegistryIntegrationModule(globalObject) {
  const globalTarget =
    typeof globalObject === 'object' && globalObject !== null
      ? globalObject
      : typeof globalThis === 'object' && globalThis !== null
        ? globalThis
        : typeof window === 'object' && window !== null
          ? window
          : {};

  const NAMESPACE = 'StreamWeaverRegistryIntegration';

  const noop = () => {};
  const identity = (value) => value;
  const asyncNoop = async () => ({ ok: false });

  const topicsPaneModule =
    typeof globalTarget.StreamWeaverTopicsPane === 'object' &&
    globalTarget.StreamWeaverTopicsPane !== null
      ? globalTarget.StreamWeaverTopicsPane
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
    typeof globalTarget.StreamWeaverSubjectsPane === 'object' &&
    globalTarget.StreamWeaverSubjectsPane !== null
      ? globalTarget.StreamWeaverSubjectsPane
      : null;

  const createSubjectsPane =
    subjectsPaneModule && typeof subjectsPaneModule.createSubjectsPane === 'function'
      ? subjectsPaneModule.createSubjectsPane
      : () => ({
          setRegistrySchemaSelectValue: noop,
          fetchRegistrySubjectVersions: async () => ({
            ok: false,
            versions: [],
            details: [],
          }),
          ensureSubjectSchemaMetadata: async () => ({
            ok: false,
            versions: [],
            details: [],
          }),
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
      buildUrlWithParams = () => '',
      clearUI = noop,
      resetKafkaTopicSuggestions = noop,
      syncConsumerControls = noop,
      populateKafkaTopicDatalist = noop,
      clearConsumerNextAutoPollTimer = noop,
      resetKafkaPartitionSelect = noop,
      handleLoadResponse = asyncNoop,
      escapeHtml = (value) => String(value ?? ''),
      recordHttpDebugEntry = null,
    } = helpers;

    const { CONSUMER_NEXT_AUTO_POLL_DELAY_MS = 60000 } = constants;

    const safeRegistryState =
      registryState && typeof registryState === 'object' ? registryState : {};

    const pendingSubjectVersionRequests = new Map();

    if (!(safeRegistryState.subjectByTopic instanceof Map)) {
      safeRegistryState.subjectByTopic = new Map();
    }
    if (!(safeRegistryState.topicSubjectsByTopic instanceof Map)) {
      safeRegistryState.topicSubjectsByTopic = new Map();
    }
    if (!(safeRegistryState.topicPartitions instanceof Map)) {
      safeRegistryState.topicPartitions = new Map();
    }

    if (!Array.isArray(safeRegistryState.availableSubjects)) {
      safeRegistryState.availableSubjects = [];
    }
    if (!Array.isArray(safeRegistryState.availableSubjectIds)) {
      safeRegistryState.availableSubjectIds = [];
    }
    if (!(safeRegistryState.subjectCatalogById instanceof Map)) {
      safeRegistryState.subjectCatalogById = new Map();
    }
    if (!(safeRegistryState.subjectIdByName instanceof Map)) {
      safeRegistryState.subjectIdByName = new Map();
    }
    if (!(safeRegistryState.schemasById instanceof Map)) {
      safeRegistryState.schemasById = new Map();
    }
    if (!Array.isArray(safeRegistryState.availableSchemaIds)) {
      safeRegistryState.availableSchemaIds = [];
    }
    if (!Array.isArray(safeRegistryState.schemaDetails)) {
      safeRegistryState.schemaDetails = [];
    }
    if (
      typeof safeRegistryState.selectedSubjectId !== 'string' &&
      typeof safeRegistryState.selectedSubjectId !== 'number'
    ) {
      safeRegistryState.selectedSubjectId = '';
    }
    if (typeof safeRegistryState.selectedSubjectId === 'number') {
      safeRegistryState.selectedSubjectId = String(safeRegistryState.selectedSubjectId);
    }
    if (typeof safeRegistryState.selectedSubjectLabel !== 'string') {
      safeRegistryState.selectedSubjectLabel = '';
    }
    if (
      typeof safeRegistryState.selectedSchemaId !== 'string' &&
      typeof safeRegistryState.selectedSchemaId !== 'number'
    ) {
      safeRegistryState.selectedSchemaId = '';
    }
    if (typeof safeRegistryState.selectedSchemaId === 'number') {
      safeRegistryState.selectedSchemaId = String(safeRegistryState.selectedSchemaId);
    }

    const {
      storeRegistryTopicsFromResponse,
      applyKafkaTopics,
      fetchKafkaTopicCatalogue,
      refreshKafkaTopics,
      fetchTopicDetails,
      updateSubjectsForTopic,
    } = createTopicsPane({
      safeRegistryState,
      apiEndpoints,
      flags: { usesKafkaWorkflow },
      elements: { registrySubjectSelect },
      helpers: {
        populateKafkaTopicDatalist,
        recordHttpDebugEntry,
        buildUrlWithParams,
        populateRegistrySubjects,
      },
    });

    const initialRegistrySubjectRecords = (() => {
      if (!registrySubjectSelect) return [];
      const options = Array.from(registrySubjectSelect.options || []);
      const seen = new Set();
      const records = [];
      options.forEach((opt) => {
        if (!opt || typeof opt.value !== 'string') {
          return;
        }
        const value = opt.value.trim();
        if (!value) {
          return;
        }
        if (opt.disabled && opt.getAttribute('disabled') !== null) {
          // Skip placeholder options that are disabled and empty.
          return;
        }
        const labelSource =
          (opt.dataset && typeof opt.dataset.name === 'string' && opt.dataset.name.trim()) ||
          (opt.dataset && typeof opt.dataset.subjectName === 'string'
            ? opt.dataset.subjectName.trim()
            : '') ||
          (opt.textContent || '').trim();
        const record = {
          id: value,
          name: labelSource,
        };
        const key = value || labelSource;
        if (!key || seen.has(key)) {
          return;
        }
        seen.add(key);
        records.push(record);
      });
      return records;
    })();

    const initialRegistrySubjects = initialRegistrySubjectRecords
      .map((record) => {
        if (!record) return '';
        if (typeof record.name === 'string' && record.name.trim()) {
          return record.name.trim();
        }
        return typeof record.id === 'string' ? record.id.trim() : '';
      })
      .filter((value) => value.length > 0);

    if (initialRegistrySubjectRecords.length > 0) {
      const idToName =
        safeRegistryState.subjectCatalogById instanceof Map
          ? safeRegistryState.subjectCatalogById
          : new Map();
      const nameToId =
        safeRegistryState.subjectIdByName instanceof Map
          ? safeRegistryState.subjectIdByName
          : new Map();
      initialRegistrySubjectRecords.forEach(({ id, name }) => {
        const idKey = typeof id === 'string' ? id.trim() : '';
        const nameValue = typeof name === 'string' ? name.trim() : '';
        if (idKey) {
          idToName.set(idKey, nameValue || idKey);
        }
        if (nameValue) {
          nameToId.set(nameValue, idKey);
        }
      });
      safeRegistryState.subjectCatalogById = idToName;
      safeRegistryState.subjectIdByName = nameToId;
    }

    function updateSchemaMetadataDisplay(metadata) {
      if (!registrySchemaMeta) return;
      const meta = metadata && typeof metadata === 'object' ? metadata : null;
      const rawId = meta && (meta.schema_id ?? meta.schemaId ?? meta.id);
      const rawVersion = meta && (meta.version ?? meta.schema_version ?? meta.schemaVersion);
      const rawType =
        meta &&
        (meta.schema_type ??
          meta.schemaType ??
          meta.type ??
          (typeof meta.kind === 'string' ? meta.kind : null));
      const hasId = rawId !== undefined && rawId !== null && rawId !== '';
      const hasVersion = rawVersion !== undefined && rawVersion !== null && rawVersion !== '';
      const normalizedType = typeof rawType === 'string' && rawType.trim() ? rawType.trim() : '';
      const hasType = Boolean(normalizedType);
      const idLabel = hasId ? rawId : '-NA-';
      const versionLabel = hasVersion ? rawVersion : '-NA-';
      const typeLabel = hasType ? normalizedType : '-NA-';
      const supportsClassList = Boolean(
        registrySchemaMeta.classList &&
          typeof registrySchemaMeta.classList.add === 'function' &&
          typeof registrySchemaMeta.classList.remove === 'function'
      );

      const idHtml = `<span class="schema-meta-id">ID: ${escapeHtml(String(idLabel))}</span>`;
      const versionHtml = `<span class="schema-meta-version">Version: ${escapeHtml(String(versionLabel))}</span>`;
      const typeHtml = `<span class="schema-meta-type">Type: ${escapeHtml(String(typeLabel))}</span>`;
      registrySchemaMeta.innerHTML = `${idHtml}${versionHtml}${typeHtml}`;

      if (meta) {
        try {
          registrySchemaMeta.dataset.metadata = JSON.stringify(meta);
        } catch (err) {
          console.warn('Failed to serialize schema metadata for dataset attribute:', err);
          registrySchemaMeta.dataset.metadata = '';
        }
      } else {
        delete registrySchemaMeta.dataset.metadata;
      }

      if (!hasId || !hasVersion) {
        if (supportsClassList) {
          registrySchemaMeta.classList.add('missing-metadata');
        }
        registrySchemaMeta.title = meta
          ? `Schema metadata received: ${JSON.stringify(meta)}`
          : 'Schema metadata is unavailable. Load a schema to view details.';
        if (meta) {
          console.warn('Schema metadata missing ID or version:', meta);
        }
      } else {
        if (supportsClassList) {
          registrySchemaMeta.classList.remove('missing-metadata');
        }
        const titleParts = [`Schema ID ${idLabel}`, `version ${versionLabel}`];
        if (hasType) {
          titleParts.push(`type ${normalizedType}`);
        }
        registrySchemaMeta.title = titleParts.join(', ');
      }
    }

    function toSubjectId(subject) {
      if (subject === undefined || subject === null) {
        return '';
      }
      return String(subject).trim();
    }

    function buildSubjectVersionsEndpoint(subject) {
      if (!apiEndpoints.subjectVersions) return '';
      const subjectId = toSubjectId(subject);
      if (!subjectId) return '';
      const template = apiEndpoints.subjectVersions;
      const encoded = encodeURIComponent(subjectId);
      if (template.includes('__SUBJECT_ID__')) {
        return template.replace('__SUBJECT_ID__', encoded);
      }
      if (template.includes('{subject_id}')) {
        return template.replace('{subject_id}', encoded);
      }
      if (template.includes('__SUBJECT__')) {
        return template.replace('__SUBJECT__', encoded);
      }
      if (template.includes('{subject}')) {
        return template.replace('{subject}', encoded);
      }
      const trimmed = template.endsWith('/') ? template.slice(0, -1) : template;
      return `${trimmed}/${encoded}/versions`;
    }

    function buildSubjectSchemasEndpoint(subject) {
      if (!apiEndpoints.subjectSchemas) return '';
      const subjectId = toSubjectId(subject);
      if (!subjectId) return '';
      const template = apiEndpoints.subjectSchemas;
      const encoded = encodeURIComponent(subjectId);
      if (template.includes('__SUBJECT_ID__')) {
        return template.replace('__SUBJECT_ID__', encoded);
      }
      if (template.includes('{subject_id}')) {
        return template.replace('{subject_id}', encoded);
      }
      if (template.includes('__SUBJECT__')) {
        return template.replace('__SUBJECT__', encoded);
      }
      if (template.includes('{subject}')) {
        return template.replace('{subject}', encoded);
      }
      const trimmed = template.endsWith('/') ? template.slice(0, -1) : template;
      return `${trimmed}/${encoded}/schemas`;
    }

    function buildSubjectSchemaVersionEndpoint(subject, version) {
      if (!apiEndpoints.subjectSchemaVersion) return '';
      const subjectId = toSubjectId(subject);
      const versionValue = version === undefined || version === null ? '' : String(version).trim();
      if (!subjectId || !versionValue) return '';
      const template = apiEndpoints.subjectSchemaVersion;
      const encodedSubject = encodeURIComponent(subjectId);
      const encodedVersion = encodeURIComponent(versionValue);
      let result = template;
      if (result.includes('__SUBJECT_ID__')) {
        result = result.replace('__SUBJECT_ID__', encodedSubject);
      } else if (result.includes('__SUBJECT__')) {
        result = result.replace('__SUBJECT__', encodedSubject);
      } else if (result.includes('{subject_id}')) {
        result = result.replace('{subject_id}', encodedSubject);
      } else if (result.includes('{subject}')) {
        result = result.replace('{subject}', encodedSubject);
      }
      if (result.includes('__VERSION__')) {
        result = result.replace('__VERSION__', encodedVersion);
      } else if (result.includes('{version}')) {
        result = result.replace('{version}', encodedVersion);
      } else {
        const trimmed = result.endsWith('/') ? result.slice(0, -1) : result;
        return `${trimmed}/${encodedSubject}/versions/${encodedVersion}`;
      }
      return result;
    }

    function buildSchemaByIdEndpoint(schemaId) {
      if (schemaId === undefined || schemaId === null || !apiEndpoints.schema) return '';
      const base = apiEndpoints.schema.endsWith('/')
        ? apiEndpoints.schema.slice(0, -1)
        : apiEndpoints.schema;
      return `${base}/${encodeURIComponent(String(schemaId).trim())}`;
    }

    function normalizeSchemaIdValue(candidate) {
      if (candidate === null || candidate === undefined) {
        return '';
      }
      if (typeof candidate === 'number' && Number.isFinite(candidate)) {
        return String(Math.trunc(candidate));
      }
      if (typeof candidate === 'bigint') {
        return candidate.toString();
      }
      if (typeof candidate === 'string') {
        const trimmed = candidate.trim();
        if (!trimmed) {
          return '';
        }
        const parsed = Number(trimmed);
        if (!Number.isNaN(parsed) && Number.isFinite(parsed)) {
          return String(Math.trunc(parsed));
        }
        return trimmed;
      }
      try {
        return JSON.stringify(candidate);
      } catch {
        return String(candidate);
      }
    }

    function findVersionForSchemaId(schemaId, options = {}) {
      const normalizedId = normalizeSchemaIdValue(schemaId);
      if (!normalizedId) {
        return null;
      }
      const targetSubject =
        typeof options.subject === 'string' && options.subject.trim()
          ? options.subject.trim()
          : null;
      const selectedSubject =
        typeof safeRegistryState.selectedSubject === 'string'
          ? safeRegistryState.selectedSubject.trim()
          : '';
      if (targetSubject && selectedSubject && targetSubject !== selectedSubject) {
        return null;
      }
      if (safeRegistryState.schemasById instanceof Map) {
        const cached = safeRegistryState.schemasById.get(normalizedId);
        if (cached && typeof cached === 'object') {
          return cached;
        }
      }
      const details = Array.isArray(safeRegistryState.versionDetails)
        ? safeRegistryState.versionDetails
        : [];
      for (const entry of details) {
        if (!entry || typeof entry !== 'object') {
          continue;
        }
        const detailId = normalizeSchemaIdValue(entry.schemaId ?? entry.schema_id ?? entry.id);
        if (detailId && detailId === normalizedId) {
          return entry;
        }
      }
      return null;
    }

    function findVersionDetailBySchemaId(details, schemaId) {
      const targetId = normalizeSchemaIdValue(schemaId);
      if (!targetId || !Array.isArray(details)) {
        return null;
      }
      if (
        safeRegistryState.schemasById instanceof Map &&
        safeRegistryState.schemasById.has(targetId)
      ) {
        const cached = safeRegistryState.schemasById.get(targetId);
        if (cached && typeof cached === 'object') {
          return cached;
        }
      }
      for (const detail of details) {
        if (!detail || typeof detail !== 'object') {
          continue;
        }
        const detailId = normalizeSchemaIdValue(detail.schemaId ?? detail.schema_id ?? detail.id);
        if (detailId && detailId === targetId) {
          return detail;
        }
      }
      return null;
    }

    function addSubjectOptionIfMissing(selectEl, value, label) {
      if (selectEl == null || value === undefined || value === null) {
        return;
      }
      const stringValue = String(value);
      const trimmedValue = stringValue.trim();
      if (!trimmedValue) {
        return;
      }
      const options = Array.from(selectEl.options || []);
      if (options.some((opt) => opt && opt.value === trimmedValue)) {
        return;
      }
      const optionLabel = label !== undefined && label !== null ? String(label) : stringValue;
      const trimmedLabel = optionLabel.trim();
      const option = document.createElement('option');
      option.value = trimmedValue;
      option.textContent = trimmedLabel || trimmedValue;
      if (option.dataset) {
        option.dataset.name = trimmedLabel || trimmedValue;
      }
      if (trimmedLabel && trimmedLabel !== trimmedValue) {
        option.setAttribute('data-name', trimmedLabel);
      }
      selectEl.appendChild(option);
    }

    function populateRegistrySchemaSelectWithVersions(
      versions,
      { selected, defaultToLatest = false, details } = {}
    ) {
      if (!registrySchemaSelect) return;

      const versionList = Array.isArray(versions) ? versions.slice() : [];
      const incomingDetails = Array.isArray(details) ? details.slice() : [];

      const schemaMap =
        safeRegistryState.schemasById instanceof Map
          ? new Map(safeRegistryState.schemasById)
          : new Map();

      const versionToSchemaId = new Map();

      const recordDetail = (detail) => {
        if (!detail || typeof detail !== 'object') {
          return;
        }
        const normalizedId = normalizeSchemaIdValue(
          detail.schemaId ?? detail.schema_id ?? detail.id
        );
        if (!normalizedId) {
          return;
        }
        const existing = schemaMap.get(normalizedId) || {};
        const merged = {
          ...existing,
          ...detail,
          schemaId: normalizedId,
          schema_id: normalizedId,
        };
        schemaMap.set(normalizedId, merged);

        const versionValue =
          merged.version ?? merged.schema_version ?? merged.schemaVersion ?? detail.version;
        if (versionValue !== undefined && versionValue !== null && versionValue !== '') {
          const versionKey = String(versionValue);
          if (!versionToSchemaId.has(versionKey)) {
            versionToSchemaId.set(versionKey, normalizedId);
          }
        }
      };

      incomingDetails.forEach(recordDetail);

      if (safeRegistryState.schemaDetails && Array.isArray(safeRegistryState.schemaDetails)) {
        safeRegistryState.schemaDetails.forEach(recordDetail);
      } else if (schemaMap.size > 0) {
        schemaMap.forEach((value, key) => {
          if (!value || typeof value !== 'object') return;
          recordDetail({ ...value, schemaId: key, schema_id: key });
        });
      }

      const orderedSchemaIds = [];

      versionList.forEach((versionNumber) => {
        const key = String(versionNumber);
        const schemaId = versionToSchemaId.get(key);
        if (schemaId && !orderedSchemaIds.includes(schemaId)) {
          orderedSchemaIds.push(schemaId);
        }
      });

      if (orderedSchemaIds.length === 0 && Array.isArray(safeRegistryState.availableSchemaIds)) {
        safeRegistryState.availableSchemaIds.forEach((schemaId) => {
          if (schemaId && schemaMap.has(schemaId) && !orderedSchemaIds.includes(schemaId)) {
            orderedSchemaIds.push(schemaId);
          }
        });
      }

      schemaMap.forEach((_, schemaId) => {
        if (schemaId && !orderedSchemaIds.includes(schemaId)) {
          orderedSchemaIds.push(schemaId);
        }
      });

      registrySchemaSelect.innerHTML = '';
      const placeholder = document.createElement('option');
      placeholder.value = '';
      placeholder.disabled = true;
      placeholder.textContent =
        orderedSchemaIds.length > 0 ? 'Select schema…' : 'No schemas available';
      placeholder.selected = true;
      registrySchemaSelect.appendChild(placeholder);

      if (orderedSchemaIds.length === 0) {
        registrySchemaSelect.disabled = true;
        safeRegistryState.availableSchemaIds = [];
        safeRegistryState.availableVersions = [];
        safeRegistryState.schemaDetails = [];
        safeRegistryState.schemasById = schemaMap;
        safeRegistryState.selectedSchemaId = '';
        safeRegistryState.selectedVersion = '';
        return;
      }

      const allowManualSchemaSelection = isKafkaProducer || isRegistryViewer;
      registrySchemaSelect.disabled = !allowManualSchemaSelection;
      if (registrySchemaSelect.disabled) {
        registrySchemaSelect.setAttribute('aria-disabled', 'true');
      } else {
        removeAttributeIfPossible(registrySchemaSelect, 'aria-disabled');
      }

      let latestSchemaId = '';
      let latestVersionNumeric = Number.NEGATIVE_INFINITY;

      orderedSchemaIds.forEach((schemaId) => {
        const detail = schemaMap.get(schemaId) || {};
        const schemaName = detail.schema_name ?? detail.name ?? '';
        const versionValue =
          detail.version ?? detail.schema_version ?? detail.schemaVersion ?? detail.versionNumber;
        const schemaTypeValue = detail.schema_type ?? detail.schemaType ?? '';
        const option = document.createElement('option');
        option.value = schemaId;

        const hasVersion =
          versionValue !== undefined && versionValue !== null && versionValue !== '';
        const versionLabel = hasVersion ? String(versionValue) : '';
        const baseLabel = schemaName ? schemaName : `Schema ${schemaId}`;
        option.textContent =
          schemaName && versionLabel
            ? `${schemaName} (v${versionLabel})`
            : versionLabel
              ? `v${versionLabel}`
              : baseLabel;

        if (schemaName) {
          option.dataset.schemaName = schemaName;
        }
        option.dataset.schemaId = schemaId;
        if (versionLabel) {
          option.dataset.version = versionLabel;
        }
        if (schemaTypeValue) {
          option.dataset.schemaType = schemaTypeValue;
        }

        registrySchemaSelect.appendChild(option);

        const numericVersion = Number.parseFloat(versionLabel);
        if (!Number.isNaN(numericVersion) && numericVersion >= latestVersionNumeric) {
          latestVersionNumeric = numericVersion;
          latestSchemaId = schemaId;
        }
      });

      const desiredSchemaId = (() => {
        const explicit = normalizeSchemaIdValue(selected);
        if (explicit) {
          return explicit;
        }
        const persisted = normalizeSchemaIdValue(safeRegistryState.selectedSchemaId);
        if (persisted && orderedSchemaIds.includes(persisted)) {
          return persisted;
        }
        if (defaultToLatest && latestSchemaId) {
          return latestSchemaId;
        }
        return '';
      })();

      const options = Array.from(registrySchemaSelect.options || []);
      if (desiredSchemaId && options.some((opt) => opt.value === desiredSchemaId)) {
        placeholder.selected = false;
        registrySchemaSelect.value = desiredSchemaId;
        safeRegistryState.selectedSchemaId = desiredSchemaId;
      } else {
        registrySchemaSelect.value = '';
        safeRegistryState.selectedSchemaId = '';
      }

      const derivedVersions = orderedSchemaIds
        .map((schemaId) => {
          const detail = schemaMap.get(schemaId);
          if (!detail) return null;
          const versionValue = detail.version ?? detail.schema_version ?? detail.schemaVersion;
          if (versionValue === undefined || versionValue === null || versionValue === '') {
            return null;
          }
          const numeric = Number.parseInt(String(versionValue), 10);
          return Number.isFinite(numeric) ? numeric : null;
        })
        .filter((value) => value !== null);

      const uniqueVersions = Array.from(new Set(derivedVersions)).sort((a, b) => a - b);

      safeRegistryState.schemasById = schemaMap;
      safeRegistryState.availableSchemaIds = orderedSchemaIds.slice();
      safeRegistryState.schemaDetails = orderedSchemaIds
        .map((schemaId) => schemaMap.get(schemaId))
        .filter((detail) => detail && typeof detail === 'object');
      safeRegistryState.availableVersions = uniqueVersions;
      safeRegistryState.versionDetails = safeRegistryState.schemaDetails.slice();

      if (safeRegistryState.selectedSchemaId) {
        const selectedDetail = schemaMap.get(safeRegistryState.selectedSchemaId);
        if (
          selectedDetail &&
          selectedDetail.version !== undefined &&
          selectedDetail.version !== null &&
          selectedDetail.version !== ''
        ) {
          safeRegistryState.selectedVersion = String(selectedDetail.version);
        } else {
          safeRegistryState.selectedVersion = '';
        }
      } else {
        safeRegistryState.selectedVersion = '';
      }
    }

    function upsertVersionDetail(detail) {
      if (!detail || typeof detail !== 'object') {
        return;
      }
      const schemaId = normalizeSchemaIdValue(detail.schemaId ?? detail.schema_id ?? detail.id);
      const versionKey =
        detail.version ?? detail.schema_version ?? detail.schemaVersion ?? detail.versionNumber;
      if (!schemaId && (versionKey === undefined || versionKey === null)) {
        return;
      }
      if (!(safeRegistryState.schemasById instanceof Map)) {
        safeRegistryState.schemasById = new Map();
      }
      if (!Array.isArray(safeRegistryState.availableSchemaIds)) {
        safeRegistryState.availableSchemaIds = [];
      }
      const existingEntry = schemaId ? safeRegistryState.schemasById.get(schemaId) || {} : {};
      const mergedDetail = {
        ...existingEntry,
        ...detail,
        schemaId: schemaId || existingEntry.schemaId,
        schema_id: schemaId || existingEntry.schema_id,
      };
      if (schemaId) {
        safeRegistryState.schemasById.set(schemaId, mergedDetail);
        if (!safeRegistryState.availableSchemaIds.includes(schemaId)) {
          safeRegistryState.availableSchemaIds.push(schemaId);
        }
      }
      const existingDetails = Array.isArray(safeRegistryState.versionDetails)
        ? safeRegistryState.versionDetails.slice()
        : [];
      const numericVersion =
        versionKey !== undefined && versionKey !== null && versionKey !== ''
          ? Number.parseInt(String(versionKey), 10)
          : NaN;
      let updated = false;
      if (!Number.isNaN(numericVersion)) {
        const byVersionIndex = existingDetails.findIndex((entry) => {
          if (!entry || typeof entry !== 'object') {
            return false;
          }
          const entryVersion = entry.version ?? entry.schema_version ?? entry.schemaVersion;
          if (entryVersion === undefined || entryVersion === null || entryVersion === '') {
            return false;
          }
          return Number.parseInt(String(entryVersion), 10) === numericVersion;
        });
        if (byVersionIndex >= 0) {
          existingDetails[byVersionIndex] = {
            ...existingDetails[byVersionIndex],
            ...mergedDetail,
          };
          updated = true;
        }
      }
      if (!updated && schemaId) {
        const byIdIndex = existingDetails.findIndex((entry) => {
          if (!entry || typeof entry !== 'object') {
            return false;
          }
          const entryId = normalizeSchemaIdValue(entry.schemaId ?? entry.schema_id ?? entry.id);
          return entryId && entryId === schemaId;
        });
        if (byIdIndex >= 0) {
          existingDetails[byIdIndex] = {
            ...existingDetails[byIdIndex],
            ...mergedDetail,
          };
          updated = true;
        }
      }
      if (!updated) {
        existingDetails.push(mergedDetail);
      }
      safeRegistryState.versionDetails = existingDetails;
      safeRegistryState.schemaDetails = safeRegistryState.availableSchemaIds
        .map((id) => safeRegistryState.schemasById.get(id))
        .filter((entry) => entry && typeof entry === 'object');
      const derivedVersions = safeRegistryState.schemaDetails
        .map((entry) => entry?.version ?? entry?.schema_version ?? entry?.schemaVersion)
        .filter((value) => value !== undefined && value !== null && value !== '')
        .map((value) => Number.parseInt(String(value), 10))
        .filter((value) => Number.isFinite(value));
      safeRegistryState.availableVersions = Array.from(new Set(derivedVersions)).sort(
        (a, b) => a - b
      );
    }

    function buildVersionDetailFromMetadata(metadata) {
      if (!metadata || typeof metadata !== 'object') return null;
      if (metadata.version === undefined || metadata.version === null) {
        return null;
      }
      const detail = { ...metadata };
      if (detail.schema_id !== undefined && detail.schemaId === undefined) {
        detail.schemaId = detail.schema_id;
      }
      if (detail.schema_type !== undefined && detail.schemaType === undefined) {
        detail.schemaType = detail.schema_type;
      }
      if (detail.schema_name !== undefined && detail.name === undefined) {
        detail.name = detail.schema_name;
      }
      return detail;
    }

    const {
      setRegistrySchemaSelectValue,
      fetchRegistrySubjectVersions,
      ensureSubjectSchemaMetadata,
      resetRegistrySchemaSelect,
      populateRegistrySubjects,
      updateRegistrySchemaSelect,
      loadRegistrySubject,
    } = createSubjectsPane({
      safeRegistryState,
      apiEndpoints,
      flags: {
        usesKafkaWorkflow,
        isKafkaProducer,
        isKafkaConsumer,
        isRegistryViewer,
      },
      elements: {
        registrySubjectSelect,
        registrySchemaSelect,
      },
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
      utilities: {
        toSubjectId,
        normalizeSchemaIdValue,
        buildSubjectVersionsEndpoint,
        buildSubjectSchemasEndpoint,
        populateRegistrySchemaSelectWithVersions,
        addSubjectOptionIfMissing,
        upsertVersionDetail,
        buildVersionDetailFromMetadata,
      },
      state: { CURRENT },
    });

    async function fetchSchemaById(schemaId) {
      const normalizedId = normalizeSchemaIdValue(schemaId);
      if (!normalizedId) {
        return { ok: false, reason: 'missing-schema-id' };
      }
      const endpointBase = buildSchemaByIdEndpoint(normalizedId);
      if (!endpointBase) {
        return { ok: false, reason: 'missing-endpoint' };
      }
      const endpoint = buildUrlWithParams(endpointBase, {
        session: safeRegistryState.sessionId,
      });
      try {
        const res = await fetch(endpoint, {
          headers: { Accept: 'application/json' },
        });
        let payload = null;
        try {
          payload = await res.json();
        } catch (err) {
          console.error('Failed to parse schema lookup response JSON:', err);
          return { ok: false, reason: 'invalid-response', error: err };
        }

        if (!res.ok) {
          const message =
            payload && typeof payload === 'object' && payload.error
              ? payload.error
              : `Failed to fetch schema metadata for ID ${normalizedId}.`;
          setStatus(message, 'err');
          return { ok: false, reason: 'http-error', error: message };
        }

        const subject =
          payload && typeof payload.subject === 'string' && payload.subject.trim()
            ? payload.subject.trim()
            : '';
        const detail = buildVersionDetailFromMetadata(payload);
        const versionNumber = detail?.version ?? null;

        if (detail) {
          upsertVersionDetail(detail);
        }

        return {
          ok: true,
          subject,
          version: versionNumber,
          detail: detail || null,
          payload,
        };
      } catch (err) {
        console.error('Failed to fetch schema by ID:', err);
        setStatus(`Network error while fetching schema ID ${normalizedId}.`, 'err');
        return { ok: false, reason: 'network-error', error: err };
      }
    }

    function parseClientPropertiesText(text) {
      if (typeof text !== 'string') {
        return {};
      }
      const result = {};
      const lines = text.split(/\r?\n/);
      lines.forEach((line) => {
        if (typeof line !== 'string') return;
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
      pendingSubjectVersionRequests.clear();
      if (!keepProperties) {
        safeRegistryState.propertiesText = null;
        safeRegistryState.lastLoadedFileName = '';
      }
      safeRegistryState.clientProperties = {};
      safeRegistryState.subjectManuallySelected = false;
      safeRegistryState.selectedSubject = '';
      safeRegistryState.selectedSubjectId = '';
      safeRegistryState.selectedSubjectLabel = '';
      safeRegistryState.selectedVersion = '';
      safeRegistryState.availableVersions = [];
      safeRegistryState.versionDetails = [];
      safeRegistryState.selectedSchemaId = '';
      safeRegistryState.availableSchemaIds = [];
      safeRegistryState.schemasById = new Map();
      safeRegistryState.schemaDetails = [];
      safeRegistryState.subjectByTopic = new Map();
      safeRegistryState.availableTopics = [];
      safeRegistryState.topicPartitions = new Map();
      safeRegistryState.topicDetailsByTopic = new Map();
      populateRegistrySubjects([]);
      if (initialRegistrySubjects.length > 0 && isRegistryViewer) {
        populateRegistrySubjects(initialRegistrySubjects, {
          allowWhenInactive: true,
        });
      }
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

    function normalizeCandidateList(entries) {
      const result = [];
      if (!Array.isArray(entries)) return result;
      entries.forEach((item) => {
        if (item == null) return;
        let topicRaw;
        let strategyRaw;
        if (Array.isArray(item)) {
          [topicRaw, strategyRaw] = item;
        } else if (typeof item === 'object') {
          topicRaw = Object.prototype.hasOwnProperty.call(item, 'topic') ? item.topic : item[0];
          strategyRaw = Object.prototype.hasOwnProperty.call(item, 'strategy')
            ? item.strategy
            : item[1];
        } else {
          topicRaw = item;
          strategyRaw = '';
        }
        const topic =
          typeof topicRaw === 'string'
            ? topicRaw.trim()
            : typeof topicRaw === 'number' && Number.isFinite(topicRaw)
              ? String(topicRaw)
              : '';
        if (!topic) return;
        const strategy =
          typeof strategyRaw === 'string'
            ? strategyRaw.trim()
            : typeof strategyRaw === 'number' && Number.isFinite(strategyRaw)
              ? String(strategyRaw)
              : '';
        result.push({ topic, strategy });
      });
      return result;
    }

    function normalizeSchemaMetadata(metadata) {
      if (!metadata || typeof metadata !== 'object') {
        return {};
      }
      try {
        return JSON.parse(JSON.stringify(metadata));
      } catch (err) {
        const clone = {};
        Object.entries(metadata).forEach(([key, value]) => {
          clone[key] = value;
        });
        return clone;
      }
    }

    function normalizeTopicSubjectRecords(entries) {
      const records = Array.isArray(entries) ? entries : [];
      const normalised = [];
      records.forEach((entry) => {
        if (!entry || typeof entry !== 'object') return;
        const subject =
          typeof entry.subject === 'string'
            ? entry.subject.trim()
            : Array.isArray(entry) && entry.length > 0
              ? String(entry[0] || '').trim()
              : '';
        if (!subject) return;
        const subjectType = typeof entry.type === 'string' ? entry.type.trim() : '';
        const qualifier = typeof entry.qualifier === 'string' ? entry.qualifier.trim() : '';
        const strategy = typeof entry.strategy === 'string' ? entry.strategy.trim() : '';
        const candidates = normalizeCandidateList(entry.candidates);
        const schemaMetadata = normalizeSchemaMetadata(entry.schema_metadata);
        normalised.push({
          subject,
          type: subjectType,
          qualifier,
          strategy,
          candidates,
          schema_metadata: schemaMetadata,
        });
      });
      return normalised;
    }

    function selectPrimarySubjectFromRecords(records) {
      if (!Array.isArray(records) || records.length === 0) {
        return '';
      }
      let bestSubject = '';
      let bestRank = null;
      records.forEach((record) => {
        const subject = record && typeof record.subject === 'string' ? record.subject.trim() : '';
        if (!subject) return;
        const qualifier =
          record && typeof record.qualifier === 'string'
            ? record.qualifier.trim().toLowerCase()
            : '';
        const qualifierRank = qualifier === 'topic-found' ? 0 : qualifier === 'candidate' ? 1 : 2;
        const subjectType =
          record && typeof record.type === 'string' ? record.type.trim().toLowerCase() : '';
        const typeRank =
          subjectType === 'value'
            ? 0
            : subjectType === 'key'
              ? 1
              : subjectType === 'generic'
                ? 2
                : 3;
        const rankKey = [qualifierRank, typeRank, subject];
        if (
          !bestRank ||
          rankKey[0] < bestRank[0] ||
          (rankKey[0] === bestRank[0] &&
            (rankKey[1] < bestRank[1] || (rankKey[1] === bestRank[1] && subject < bestRank[2])))
        ) {
          bestSubject = subject;
          bestRank = rankKey;
        }
      });
      return bestSubject;
    }

    function applyConsumerTopicMetadata(payload) {
      if (!payload || typeof payload !== 'object') {
        return { topic: '', primarySubject: '', records: [] };
      }

      const topicRaw = payload.topic;
      const topic =
        typeof topicRaw === 'string'
          ? topicRaw.trim()
          : typeof topicRaw === 'number' && Number.isFinite(topicRaw)
            ? String(topicRaw)
            : '';

      const subjectEntries = Array.isArray(payload.subjects) ? payload.subjects : [];
      const normalisedRecords = subjectEntries
        .map((entry) => {
          if (!entry || typeof entry !== 'object') return null;
          const subject = typeof entry.subject === 'string' ? entry.subject.trim() : '';
          if (!subject) return null;
          return {
            subject,
            type: typeof entry.type === 'string' ? entry.type.trim() : '',
            qualifier: typeof entry.qualifier === 'string' ? entry.qualifier.trim() : '',
            strategy: typeof entry.strategy === 'string' ? entry.strategy.trim() : '',
            candidates: normalizeCandidateList(entry.candidates),
            schema_metadata: normalizeSchemaMetadata(entry.schema_metadata),
          };
        })
        .filter(Boolean);

      const subjectByTopic =
        safeRegistryState.subjectByTopic instanceof Map
          ? safeRegistryState.subjectByTopic
          : new Map();
      safeRegistryState.subjectByTopic = subjectByTopic;
      if (topic) {
        const subjectSet = new Set();
        normalisedRecords.forEach((record) => {
          const subjectKey =
            record && typeof record.subject === 'string' ? record.subject.trim() : '';
          if (subjectKey) {
            subjectSet.add(subjectKey);
          }
        });
        if (subjectSet.size > 0) {
          subjectByTopic.set(topic, subjectSet);
        } else {
          subjectByTopic.delete(topic);
        }
      }

      if (safeRegistryState.topicSubjectsByTopic instanceof Map) {
        safeRegistryState.topicSubjectsByTopic.set(topic, normalisedRecords);
      } else {
        safeRegistryState.topicSubjectsByTopic = new Map([[topic, normalisedRecords]]);
      }

      const primarySubject =
        typeof payload.primary_subject === 'string'
          ? payload.primary_subject.trim()
          : selectPrimarySubjectFromRecords(normalisedRecords);

      return {
        topic,
        primarySubject: primarySubject || '',
        records: normalisedRecords,
      };
    }

    async function fetchConsumerTopicMetadata(topic) {
      const topicKey = typeof topic === 'string' ? topic.trim() : '';
      if (!usesKafkaWorkflow || !isKafkaConsumer) {
        return { ok: false, reason: 'not-consumer' };
      }
      if (!topicKey) {
        return { ok: false, reason: 'missing-topic' };
      }
      if (
        safeRegistryState.topicSubjectsByTopic instanceof Map &&
        safeRegistryState.topicSubjectsByTopic.has(topicKey)
      ) {
        const records = safeRegistryState.topicSubjectsByTopic.get(topicKey) || [];
        const normalizedRecords = Array.isArray(records) ? records.filter(Boolean) : [];
        const primarySubject = selectPrimarySubjectFromRecords(normalizedRecords) || '';
        return {
          ok: true,
          subject: primarySubject,
          records: normalizedRecords,
          topic: topicKey,
        };
      }
      if (!apiEndpoints.topicSubjects) {
        return { ok: false, reason: 'missing-endpoint' };
      }

      const params = { session: safeRegistryState.sessionId, topic: topicKey };
      const endpoint = buildUrlWithParams(apiEndpoints.topicSubjects, params);
      if (!endpoint) {
        return { ok: false, reason: 'invalid-endpoint' };
      }

      try {
        const res = await fetch(endpoint, {
          headers: { Accept: 'application/json' },
        });
        let data = null;
        try {
          data = await res.json();
        } catch (err) {
          console.error('Failed to parse topic metadata JSON:', err);
          return { ok: false, reason: 'invalid-json', error: err };
        }

        if (!res.ok) {
          const message =
            data && typeof data === 'object' && typeof data.error === 'string'
              ? data.error
              : `Failed to fetch topic metadata (status ${res.status}).`;
          console.error(message);
          return { ok: false, reason: 'http', status: res.status, message };
        }

        const applied = applyConsumerTopicMetadata(data);
        return {
          ok: true,
          subject: applied.primarySubject || '',
          records: applied.records,
          topic: applied.topic,
        };
      } catch (err) {
        console.error('Failed to fetch topic metadata:', err);
        return { ok: false, reason: 'network', error: err };
      }
    }

    async function hydrateSchemaVersionMetadata(subject, schemaIdentifier) {
      const normalizedSchemaId =
        normalizeSchemaIdValue(schemaIdentifier) ||
        normalizeSchemaIdValue(safeRegistryState.selectedSchemaId);
      if (!normalizedSchemaId) {
        return { ok: false, reason: 'missing-schema-id' };
      }
      const lookup = await fetchSchemaById(normalizedSchemaId);
      if (!lookup || !lookup.ok) {
        return lookup || { ok: false };
      }

      const detail = lookup.detail ||
        buildVersionDetailFromMetadata(lookup.payload) || { schemaId: normalizedSchemaId };
      if (detail) {
        upsertVersionDetail({
          ...detail,
          schemaId: normalizedSchemaId,
          schema_id: normalizedSchemaId,
        });
      }

      return { ok: true, detail };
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
      safeRegistryState.propertiesText = null;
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
        if (btnConnect) btnConnect.disabled = false;
        setStatus(
          `Loaded client properties from ${safeRegistryState.lastLoadedFileName}. Click Connect to continue.`,
          'info'
        );
      } catch (err) {
        console.error('Failed to read client properties file:', err);
        safeRegistryState.propertiesText = null;
        safeRegistryState.lastLoadedFileName = '';
        if (btnConnect) btnConnect.disabled = true;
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

      const propertiesText = safeRegistryState.propertiesText;
      if (!propertiesText || !propertiesText.trim()) {
        setStatus('Load a client properties file before connecting.', 'err');
        return;
      }

      if (btnConnect) {
        btnConnect.disabled = true;
      }

      clearUI();
      resetRegistrySchemaSelect();
      safeRegistryState.selectedSubject = '';
      safeRegistryState.selectedSubjectId = '';
      safeRegistryState.selectedSubjectLabel = '';
      if (usesKafkaWorkflow) {
        resetKafkaTopicSuggestions({ clearInput: true });
      }

      let topicCatalogueLoaded = false;

      if (usesKafkaWorkflow && apiEndpoints.topics) {
        setStatus('Fetching Kafka topics…', 'info');
        const topicCatalogue = await fetchKafkaTopicCatalogue({ propertiesText });
        if (topicCatalogue?.ok) {
          applyKafkaTopics(topicCatalogue.data);
          if (
            Array.isArray(safeRegistryState.availableTopics) &&
            safeRegistryState.availableTopics.length > 0
          ) {
            topicCatalogueLoaded = true;
          }
        } else if (
          topicCatalogue &&
          topicCatalogue.reason !== 'unsupported' &&
          topicCatalogue.reason !== 'missing-endpoint' &&
          topicCatalogue.reason !== 'missing-properties'
        ) {
          console.warn('Kafka topics catalogue request did not succeed.', topicCatalogue);
        }
      }

      setStatus('Connecting to Schema Registry…', 'info');

      try {
        const response = await fetch(apiEndpoints.session, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ properties: propertiesText }),
        });

        let responseText = '';
        try {
          responseText = await response.text();
        } catch (err) {
          console.error('Failed to read session response body:', err);
          setStatus('Unable to read Schema Registry session response.', 'err');
          return;
        }

        let payload = null;
        if (responseText.trim()) {
          try {
            payload = JSON.parse(responseText);
          } catch (err) {
            console.error('Failed to parse session response JSON:', err);
            console.error('Session response text:', responseText);
            setStatus('Invalid response from Schema Registry session endpoint.', 'err');
            return;
          }
        }

        if (!response.ok) {
          const message = (() => {
            if (payload && typeof payload === 'object' && payload.error) {
              return payload.error;
            }
            const trimmed = responseText.trim();
            return trimmed || 'Failed to create Schema Registry session.';
          })();
          setStatus(message, 'err');
          return;
        }

        if (!payload || typeof payload !== 'object') {
          setStatus('Invalid response from Schema Registry session endpoint.', 'err');
          return;
        }

        const session = payload && typeof payload.session === 'object' ? payload.session : null;
        const subjectCatalog = (() => {
          if (Array.isArray(payload.subjects_catalog)) {
            return payload.subjects_catalog;
          }
          if (Array.isArray(payload.subject_catalog)) {
            return payload.subject_catalog;
          }
          return null;
        })();
        const subjects =
          subjectCatalog && subjectCatalog.length > 0
            ? subjectCatalog
            : Array.isArray(payload.subjects)
              ? payload.subjects
              : [];
        safeRegistryState.sessionId = session && typeof session.id === 'string' ? session.id : null;
        safeRegistryState.sessionMeta = session || null;

        if (usesKafkaWorkflow) {
          if (!topicCatalogueLoaded) {
            if (isKafkaConsumer) {
              syncConsumerControls();
            } else {
              resetKafkaTopicSuggestions({ clearInput: true });
            }
          } else if (isKafkaConsumer) {
            syncConsumerControls();
          }
        }

        if (isKafkaProducer || isKafkaConsumer) {
          populateRegistrySubjects([], {
            allowWhenInactive: true,
          });
        } else {
          populateRegistrySubjects(subjects);
        }
        resetRegistrySchemaSelect();

        if (safeRegistryState.sessionId) {
          const label = session?.url ? session.url : 'Schema Registry';
          const clientLabel = (() => {
            const raw =
              session && typeof session.client_id === 'string' ? session.client_id.trim() : '';
            return raw ? ` (client: ${raw})` : '';
          })();
          if (isKafkaConsumer) {
            setStatus(
              `Connected to ${label}${clientLabel}. Select a topic to subscribe when ready.`,
              'ok'
            );
          } else {
            setStatus(
              `Connected to ${label}${clientLabel}. Select a subject to view schemas.`,
              'ok'
            );
          }
        } else {
          setStatus(
            isKafkaConsumer
              ? 'Connected. Select a topic to subscribe when ready.'
              : 'Connected. Select a subject to view schemas.',
            'ok'
          );
        }

        if (usesKafkaWorkflow && isKafkaProducer && kafkaTopicInput) {
          const currentTopic =
            typeof kafkaTopicInput.value === 'string' ? kafkaTopicInput.value.trim() : '';
          updateSubjectsForTopic(currentTopic || '').catch((err) => {
            console.error('Failed to prepare subjects for topic:', err);
          });
        }
      } catch (err) {
        console.error('Failed to create Schema Registry session:', err);
        setStatus('Network error while creating Schema Registry session.', 'err');
      } finally {
        if (btnConnect) {
          btnConnect.disabled = false;
        }
      }
    }

    async function refreshRegistrySubjects() {
      if (!usesRegistryIntegration || !apiEndpoints.subjects) {
        return;
      }
      try {
        const endpoint = buildUrlWithParams(apiEndpoints.subjects, {
          session: safeRegistryState.sessionId,
        });
        const res = await fetch(endpoint, {
          headers: { Accept: 'application/json' },
        });
        let data = null;
        try {
          data = await res.json();
        } catch (err) {
          console.error('Failed to parse subjects response JSON:', err);
          setStatus('Invalid response while listing registry subjects.', 'err');
          return;
        }

        if (!res.ok) {
          const message =
            data && typeof data === 'object' && data.error
              ? data.error
              : 'Failed to list registry subjects.';
          setStatus(message, 'err');
          return;
        }

        const catalogSubjects = data && Array.isArray(data.catalog) ? data.catalog : null;
        if (catalogSubjects && catalogSubjects.length > 0) {
          populateRegistrySubjects(catalogSubjects);
          return;
        }
        if (data && Array.isArray(data.subjects)) {
          populateRegistrySubjects(data.subjects);
        } else {
          setStatus('Registry subjects response missing list.', 'err');
        }
      } catch (err) {
        console.error('Failed to fetch registry subjects:', err);
        setStatus('Network error while fetching registry subjects.', 'err');
      }
    }

    function initializeRegistryIntegration() {
      if (!usesRegistryIntegration) return;

      resetRegistrySchemaSelect();

      const eagerLoadSubjects = !(isKafkaProducer || isKafkaConsumer);

      if (eagerLoadSubjects) {
        if (initialRegistrySubjectRecords.length > 0) {
          populateRegistrySubjects(initialRegistrySubjectRecords);
        } else {
          populateRegistrySubjects([]);
        }
      } else if (registrySubjectSelect) {
        populateRegistrySubjects([], {
          allowWhenInactive: true,
        });
      }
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

      if (eagerLoadSubjects) {
        refreshRegistrySubjects().catch((err) => {
          console.error('Failed to refresh registry subjects during initialisation:', err);
        });
      }

      if (usesKafkaWorkflow) {
        refreshKafkaTopics().catch((err) => {
          console.error('Failed to refresh Kafka topics during initialisation:', err);
        });
      }

      if (registrySubjectSelect && (isKafkaProducer || isRegistryViewer || isKafkaConsumer)) {
        registrySubjectSelect.addEventListener('change', async (event) => {
          const previousSubjectId =
            typeof safeRegistryState.selectedSubjectId === 'string'
              ? safeRegistryState.selectedSubjectId.trim()
              : '';
          const subjectId = event.target?.value ? event.target.value.trim() : '';
          const selectedOption =
            event.target?.selectedOptions && event.target.selectedOptions.length > 0
              ? event.target.selectedOptions[0]
              : event.target?.options && typeof event.target.selectedIndex === 'number'
                ? event.target.options[event.target.selectedIndex]
                : null;
          const subjectName =
            (selectedOption?.dataset &&
              typeof selectedOption.dataset.name === 'string' &&
              selectedOption.dataset.name.trim()) ||
            (selectedOption?.dataset && typeof selectedOption.dataset.subjectName === 'string'
              ? selectedOption.dataset.subjectName.trim()
              : '') ||
            (selectedOption && selectedOption.textContent ? selectedOption.textContent.trim() : '');

          safeRegistryState.selectedSubjectId = subjectId;
          safeRegistryState.selectedSubject = subjectName;
          safeRegistryState.selectedSubjectLabel = subjectName || subjectId;
          safeRegistryState.selectedSchemaId = '';
          safeRegistryState.selectedVersion = '';
          safeRegistryState.subjectManuallySelected = Boolean(subjectId);

          if (isKafkaConsumer && subjectId && consumerState) {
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
          const subjectLabel = subjectName || subjectId;
          safeRegistryState.selectedSubjectLabel = subjectLabel;
          setStatus(`Loading schema list for “${subjectLabel}”…`, 'info');

          const result = await fetchRegistrySubjectVersions(subjectId, {
            subjectId,
            displayLabel: subjectLabel,
          });
          if (!result || !result.ok) {
            const errorMessage =
              (result && typeof result.error === 'string' && result.error.trim()
                ? result.error.trim()
                : '') || `Failed to load schemas for “${subjectLabel}”.`;
            resetRegistrySchemaSelect();
            setStatus(errorMessage, 'err');
            return;
          }

          populateRegistrySchemaSelectWithVersions(result.versions, {
            defaultToLatest: true,
            details: result.details,
          });

          if (!registrySchemaSelect || registrySchemaSelect.disabled) {
            return;
          }

          const selectedSchemaId = normalizeSchemaIdValue(registrySchemaSelect.value);
          if (!selectedSchemaId) {
            setStatus('Select a schema to load its details.', 'info');
            return;
          }

          safeRegistryState.selectedSchemaId = selectedSchemaId;
          const schemaDetail =
            safeRegistryState.schemasById instanceof Map
              ? safeRegistryState.schemasById.get(selectedSchemaId)
              : null;
          if (schemaDetail && schemaDetail.version !== undefined && schemaDetail.version !== null) {
            safeRegistryState.selectedVersion = String(schemaDetail.version);
          }

          await loadRegistrySubject(subjectId, selectedSchemaId, {
            subjectId,
            subjectName,
            subjectLabel,
            schemaId: selectedSchemaId,
            schemaDetail,
          });
        });
      }

      if (registrySchemaSelect && (isKafkaProducer || isRegistryViewer)) {
        registrySchemaSelect.addEventListener('change', async (event) => {
          const schemaValue = normalizeSchemaIdValue(event.target?.value);
          if (!schemaValue) {
            return;
          }
          safeRegistryState.selectedSchemaId = schemaValue;
          const schemaDetail =
            safeRegistryState.schemasById instanceof Map
              ? safeRegistryState.schemasById.get(schemaValue)
              : null;
          if (schemaDetail && schemaDetail.version !== undefined && schemaDetail.version !== null) {
            safeRegistryState.selectedVersion = String(schemaDetail.version);
          } else {
            safeRegistryState.selectedVersion = '';
          }
          const subjectKey =
            safeRegistryState.selectedSubjectId || safeRegistryState.selectedSubject;
          if (!subjectKey) {
            setStatus('Select a subject to view schemas.', 'info');
            return;
          }
          await loadRegistrySubject(subjectKey, schemaValue, {
            subjectId: safeRegistryState.selectedSubjectId,
            subjectName: safeRegistryState.selectedSubject,
            subjectLabel:
              safeRegistryState.selectedSubjectLabel ||
              safeRegistryState.selectedSubject ||
              safeRegistryState.selectedSubjectId,
            schemaId: schemaValue,
            schemaDetail,
          });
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
  if (globalTarget) {
    globalTarget[NAMESPACE] = api;
  }
})(this);
