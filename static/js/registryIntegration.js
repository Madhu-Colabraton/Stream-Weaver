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
      hasRegistrySession = () => false,
      buildUrlWithParams = () => '',
      clearUI = noop,
      resetKafkaTopicSuggestions = noop,
      applyKafkaTopicSuggestionForSubject = noop,
      syncConsumerControls = noop,
      populateKafkaTopicDatalist = noop,
      normalisePartitionCount = identity,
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

    let registrySubjectFilterInput = null;

    function applySubjectFilter(text) {
      if (!registrySubjectSelect) return;
      const normalizedText = typeof text === 'string' ? text.trim().toLowerCase() : '';
      safeRegistryState.subjectFilterText = normalizedText;
      const options = Array.from(registrySubjectSelect.options || []);
      const showOption = (option) => {
        if (!option) return;
        option.hidden = false;
        option.setAttribute('aria-hidden', 'false');
        if (option.dataset && option.dataset.filteredOut) {
          delete option.dataset.filteredOut;
        }
        if (option.style && typeof option.style.display === 'string') {
          option.style.display = '';
        }
      };
      const hideOption = (option) => {
        if (!option) return;
        option.hidden = true;
        option.setAttribute('aria-hidden', 'true');
        if (option.dataset) {
          option.dataset.filteredOut = 'true';
        }
        if (option.style && typeof option.style.display === 'string') {
          option.style.display = 'none';
        }
      };
      options.forEach((option, index) => {
        if (!option) return;
        if (index === 0) {
          showOption(option);
          return;
        }
        const label = option.textContent || option.value || '';
        const matches = !normalizedText || label.toLowerCase().includes(normalizedText);
        if (matches || option.selected) {
          showOption(option);
        } else {
          hideOption(option);
        }
      });
    }

    function ensureRegistrySubjectFilter() {
      if (!registrySubjectSelect) return null;
      if (
        registrySubjectFilterInput &&
        typeof registrySubjectFilterInput === 'object' &&
        registrySubjectFilterInput !== null &&
        (typeof registrySubjectFilterInput.isConnected === 'boolean'
          ? registrySubjectFilterInput.isConnected
          : !!registrySubjectFilterInput.parentNode)
      ) {
        return registrySubjectFilterInput;
      }

      if (
        typeof document !== 'object' ||
        document === null ||
        typeof document.createElement !== 'function'
      ) {
        return null;
      }

      const input = document.createElement('input');
      input.type = 'search';
      input.id =
        registrySubjectSelect.id && registrySubjectSelect.id !== ''
          ? `${registrySubjectSelect.id}Filter`
          : 'registrySubjectFilter';
      input.className = 'subject-filter-input';
      input.placeholder = 'Filter subjects…';
      input.setAttribute('aria-label', 'Filter subjects');
      input.setAttribute('autocomplete', 'off');
      input.setAttribute('role', 'combobox');
      input.setAttribute('aria-autocomplete', 'list');
      input.setAttribute('aria-controls', registrySubjectSelect.id || '');

      input.addEventListener('input', (event) => {
        applySubjectFilter(event.target?.value || '');
      });
      input.addEventListener('keydown', (event) => {
        if (event.key === 'Escape') {
          event.stopPropagation();
          event.preventDefault();
          input.value = '';
          applySubjectFilter('');
          return;
        }
        if (event.key === 'Enter') {
          const options = Array.from(registrySubjectSelect.options || []);
          const firstMatch = options.find((option, index) => {
            if (!option || index === 0 || option.hidden || option.disabled) {
              return false;
            }
            const label = option.textContent || option.value || '';
            return label.toLowerCase().includes((input.value || '').trim().toLowerCase());
          });
          if (firstMatch) {
            registrySubjectSelect.value = firstMatch.value;
            const changeEvent = new Event('change', { bubbles: true });
            registrySubjectSelect.dispatchEvent(changeEvent);
          }
        }
      });

      const parent = registrySubjectSelect.parentElement;
      if (parent) {
        parent.insertBefore(input, registrySubjectSelect);
      } else if (registrySubjectSelect.previousSibling) {
        registrySubjectSelect.parentNode?.insertBefore(input, registrySubjectSelect);
      }

      registrySubjectFilterInput = input;
      if (safeRegistryState.subjectFilterText) {
        input.value = safeRegistryState.subjectFilterText;
        applySubjectFilter(safeRegistryState.subjectFilterText);
      }
      return input;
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

    function buildTopicDetailsEndpoint(topic) {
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

    function setRegistrySchemaSelectValue(value) {
      if (!registrySchemaSelect) return;
      const desiredId = normalizeSchemaIdValue(value);
      const options = Array.from(registrySchemaSelect.options || []);
      if (desiredId && options.some((opt) => opt.value === desiredId)) {
        options.forEach((opt) => {
          opt.selected = opt.value === desiredId;
        });
        registrySchemaSelect.value = desiredId;
        safeRegistryState.selectedSchemaId = desiredId;
        const detail =
          safeRegistryState.schemasById instanceof Map
            ? safeRegistryState.schemasById.get(desiredId)
            : null;
        if (
          detail &&
          detail.version !== undefined &&
          detail.version !== null &&
          detail.version !== ''
        ) {
          safeRegistryState.selectedVersion = String(detail.version);
        } else {
          safeRegistryState.selectedVersion = '';
        }
        return;
      }
      if (!desiredId) {
        registrySchemaSelect.value = '';
        safeRegistryState.selectedSchemaId = '';
        safeRegistryState.selectedVersion = '';
      }
    }

    async function fetchRegistrySubjectVersions(subject, options = {}) {
      const optionData = options && typeof options === 'object' ? options : {};
      const catalogLookup =
        safeRegistryState.subjectCatalogById instanceof Map
          ? safeRegistryState.subjectCatalogById
          : new Map();
      const nameLookup =
        safeRegistryState.subjectIdByName instanceof Map
          ? safeRegistryState.subjectIdByName
          : new Map();

      const providedLabel =
        optionData.displayLabel !== undefined && optionData.displayLabel !== null
          ? String(optionData.displayLabel).trim()
          : '';

      const candidateIds = [optionData.subjectId, subject]
        .map((value) => toSubjectId(value))
        .filter((value) => value);

      let subjectId = candidateIds.length > 0 ? candidateIds[0] : '';
      if (!subjectId && providedLabel && nameLookup.has(providedLabel)) {
        subjectId = toSubjectId(nameLookup.get(providedLabel));
      }

      if (!subjectId) {
        return {
          ok: false,
          versions: [],
          details: [],
          error: 'Select a subject to list versions.',
        };
      }
      if (!hasRegistrySession() && !isRegistryViewer) {
        return {
          ok: false,
          versions: [],
          details: [],
          error: 'Connect to the Schema Registry before listing versions.',
        };
      }
      const displaySubject = (() => {
        if (providedLabel) {
          return providedLabel;
        }
        if (subjectId && catalogLookup.has(subjectId)) {
          return catalogLookup.get(subjectId) || subjectId;
        }
        if (typeof subject === 'string' && subject.trim()) {
          return subject.trim();
        }
        return subjectId;
      })();
      let endpointBase = '';
      if (isKafkaProducer && apiEndpoints.subjectSchemas) {
        endpointBase = buildSubjectSchemasEndpoint(subjectId);
      }
      if (!endpointBase) {
        endpointBase = buildSubjectVersionsEndpoint(subjectId);
      }
      if (!endpointBase) {
        return {
          ok: false,
          versions: [],
          details: [],
          error: 'Schema versions endpoint is unavailable.',
        };
      }
      const endpoint = buildUrlWithParams(endpointBase, {
        session: safeRegistryState.sessionId,
      });
      const timestamp = new Date();
      const performanceNow =
        typeof performance !== 'undefined' && typeof performance.now === 'function'
          ? () => performance.now()
          : null;
      const startMark = performanceNow ? performanceNow() : Date.now();
      const baseDebugEntry = {
        method: 'GET',
        url: endpoint,
        requestBody: null,
        requestContentType: '',
        timestamp,
      };
      try {
        const res = await fetch(endpoint, {
          headers: { Accept: 'application/json' },
        });
        const durationMs = performanceNow
          ? Math.round(Math.max(0, performanceNow() - startMark))
          : Math.max(0, Date.now() - startMark);
        let data = null;
        try {
          data = await res.json();
        } catch (err) {
          console.error('Failed to parse schema versions response:', err);
          setStatus('Invalid response while listing schema versions.', 'err');
          if (typeof recordHttpDebugEntry === 'function') {
            recordHttpDebugEntry({
              ...baseDebugEntry,
              responseStatus: res.status,
              responseBody: null,
              durationMs,
              notes: [`subject_id=${subjectId}`],
            });
          }
          return { ok: false, versions: [], details: [], error: err };
        }

        if (!res.ok) {
          const message =
            data && typeof data === 'object' && data.error
              ? data.error
              : `Failed to list schema metadata for “${displaySubject}”.`;
          setStatus(message, 'err');
          if (typeof recordHttpDebugEntry === 'function') {
            recordHttpDebugEntry({
              ...baseDebugEntry,
              responseStatus: res.status,
              responseBody: data,
              durationMs,
              notes: [`subject_id=${subjectId}`],
            });
          }
          return { ok: false, versions: [], details: [], error: message };
        }

        const versions = Array.isArray(data?.versions) ? data.versions : [];
        const details = Array.isArray(data?.version_details) ? data.version_details : [];
        const payloadSubjectId =
          data && data.subject_id !== undefined && data.subject_id !== null
            ? toSubjectId(data.subject_id)
            : subjectId;
        const payloadSubjectName =
          data && typeof data.subject === 'string' && data.subject.trim()
            ? data.subject.trim()
            : catalogLookup.get(payloadSubjectId) || displaySubject || payloadSubjectId;
        if (payloadSubjectId) {
          if (!(safeRegistryState.subjectCatalogById instanceof Map)) {
            safeRegistryState.subjectCatalogById = new Map();
          }
          safeRegistryState.subjectCatalogById.set(
            payloadSubjectId,
            payloadSubjectName || payloadSubjectId
          );
          if (payloadSubjectName) {
            if (!(safeRegistryState.subjectIdByName instanceof Map)) {
              safeRegistryState.subjectIdByName = new Map();
            }
            safeRegistryState.subjectIdByName.set(payloadSubjectName, payloadSubjectId);
          }
        }
        if (versions.length === 0 && details.length === 0) {
          setStatus(`No schemas available for “${displaySubject}”.`, 'info');
        }
        if (typeof recordHttpDebugEntry === 'function') {
          recordHttpDebugEntry({
            ...baseDebugEntry,
            responseStatus: res.status,
            responseBody: data,
            durationMs,
            notes: [`subject_id=${subjectId}`],
          });
        }
        return {
          ok: true,
          versions,
          details,
          subjectId: payloadSubjectId,
          subject: payloadSubjectName,
        };
      } catch (err) {
        console.error('Failed to fetch schema versions:', err);
        setStatus(`Network error while fetching schema metadata for “${displaySubject}”.`, 'err');
        if (typeof recordHttpDebugEntry === 'function') {
          const durationMs = performanceNow
            ? Math.round(Math.max(0, performanceNow() - startMark))
            : Math.max(0, Date.now() - startMark);
          recordHttpDebugEntry({
            ...baseDebugEntry,
            responseStatus: 0,
            responseBody: null,
            durationMs,
            notes: [`subject_id=${subjectId}`, 'network-error'],
          });
        }
        return { ok: false, versions: [], details: [], error: err };
      }
    }

    async function fetchSchemaById(schemaId) {
      const normalizedId = normalizeSchemaIdValue(schemaId);
      if (!normalizedId) {
        return { ok: false, reason: 'missing-schema-id' };
      }
      if (!hasRegistrySession()) {
        const cacheSessionAllowed =
          Boolean(safeRegistryState.cacheSessionActive) || Boolean(isRegistryViewer);
        if (!cacheSessionAllowed) {
          return { ok: false, reason: 'missing-session' };
        }
      }
      const endpointBase = buildSchemaByIdEndpoint(normalizedId);
      if (!endpointBase) {
        return { ok: false, reason: 'missing-endpoint' };
      }
      const endpoint = buildUrlWithParams(endpointBase, {
        session: safeRegistryState.sessionId,
      });
      if (!endpoint) {
        return { ok: false, reason: 'missing-session' };
      }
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

    async function ensureSubjectSchemaMetadata(subject, options = {}) {
      const optionData = options && typeof options === 'object' ? options : {};
      const nameLookup =
        safeRegistryState.subjectIdByName instanceof Map
          ? safeRegistryState.subjectIdByName
          : new Map();
      const catalogLookup =
        safeRegistryState.subjectCatalogById instanceof Map
          ? safeRegistryState.subjectCatalogById
          : new Map();

      const providedLabel =
        optionData.subjectLabel !== undefined && optionData.subjectLabel !== null
          ? String(optionData.subjectLabel).trim()
          : '';

      const typedSubject =
        subject === undefined || subject === null
          ? ''
          : typeof subject === 'string'
            ? subject.trim()
            : String(subject).trim();

      const candidateIds = [optionData.subjectId, typedSubject]
        .map((value) => toSubjectId(value))
        .filter((value) => value);

      let resolvedSubjectId = candidateIds.length > 0 ? candidateIds[0] : '';
      if (!resolvedSubjectId) {
        const labelMatches = [providedLabel, typedSubject].filter((value) => value);
        for (const label of labelMatches) {
          if (nameLookup.has(label)) {
            resolvedSubjectId = toSubjectId(nameLookup.get(label));
            if (resolvedSubjectId) {
              break;
            }
          }
        }
      }

      if (!resolvedSubjectId && !typedSubject) {
        return {
          ok: false,
          versions: [],
          details: [],
          error: 'Provide a schema subject to load metadata.',
        };
      }

      const selectedSubjectId =
        typeof safeRegistryState.selectedSubjectId === 'string'
          ? safeRegistryState.selectedSubjectId.trim()
          : '';
      const schemaDetails = Array.isArray(safeRegistryState.schemaDetails)
        ? safeRegistryState.schemaDetails
        : [];
      const hasSchemaMetadata = schemaDetails.some((detail) =>
        Boolean(detail && normalizeSchemaIdValue(detail.schemaId ?? detail.schema_id ?? detail.id))
      );
      if (resolvedSubjectId && resolvedSubjectId === selectedSubjectId && hasSchemaMetadata) {
        return {
          ok: true,
          versions: safeRegistryState.availableVersions.slice(),
          details: schemaDetails.slice(),
          subjectId: resolvedSubjectId,
          subject:
            safeRegistryState.selectedSubjectLabel ||
            safeRegistryState.selectedSubject ||
            resolvedSubjectId,
        };
      }

      const displayLabel =
        providedLabel ||
        catalogLookup.get(resolvedSubjectId) ||
        typedSubject ||
        resolvedSubjectId ||
        '';

      const lookupResult = await fetchRegistrySubjectVersions(resolvedSubjectId || typedSubject, {
        subjectId: resolvedSubjectId,
        displayLabel,
      });
      if (!lookupResult || !lookupResult.ok) {
        return (
          lookupResult || {
            ok: false,
            versions: [],
            details: [],
            error: 'Failed to fetch schema metadata.',
          }
        );
      }

      const resolvedId =
        lookupResult.subjectId !== undefined && lookupResult.subjectId !== null
          ? toSubjectId(lookupResult.subjectId)
          : resolvedSubjectId || '';
      const resolvedLabel =
        lookupResult.subject && String(lookupResult.subject).trim()
          ? String(lookupResult.subject).trim()
          : displayLabel || resolvedId;

      safeRegistryState.selectedSubjectId = resolvedId;
      safeRegistryState.selectedSubject = resolvedLabel;
      safeRegistryState.selectedSubjectLabel = resolvedLabel;

      if (optionData.updateSelect !== false && registrySubjectSelect) {
        addSubjectOptionIfMissing(registrySubjectSelect, resolvedId, resolvedLabel);
        registrySubjectSelect.value = resolvedId;
        populateRegistrySchemaSelectWithVersions(lookupResult.versions, {
          details: lookupResult.details,
        });
      } else {
        const versions = Array.isArray(lookupResult.versions) ? lookupResult.versions.slice() : [];
        const details = Array.isArray(lookupResult.details) ? lookupResult.details.slice() : [];
        safeRegistryState.availableVersions = versions;
        safeRegistryState.versionDetails = details;
      }

      return {
        ok: true,
        versions: Array.isArray(lookupResult.versions) ? lookupResult.versions.slice() : [],
        details: Array.isArray(lookupResult.details) ? lookupResult.details.slice() : [],
        subjectId: resolvedId,
        subject: resolvedLabel,
      };
    }

    function resetRegistrySchemaSelect(placeholderText) {
      if (!registrySchemaSelect) return;
      safeRegistryState.availableVersions = [];
      safeRegistryState.selectedVersion = '';
      safeRegistryState.versionDetails = [];
      safeRegistryState.availableSchemaIds = [];
      safeRegistryState.schemasById = new Map();
      safeRegistryState.schemaDetails = [];
      safeRegistryState.selectedSchemaId = '';
      const resolvedPlaceholder =
        placeholderText ||
        (isRegistryViewer
          ? 'Select schema'
          : hasRegistrySession()
            ? 'Select schema…'
            : 'Connect to load schema…');
      registrySchemaSelect.innerHTML = '';
      const option = document.createElement('option');
      option.value = '';
      option.textContent = resolvedPlaceholder;
      option.disabled = true;
      option.selected = true;
      registrySchemaSelect.appendChild(option);
      registrySchemaSelect.disabled = true;
      registrySchemaSelect.setAttribute('aria-disabled', 'true');
      updateSchemaMetadataDisplay(null);
    }

    function updateClientLoadButtonState() {
      if (!btnClientLoad) return;
      const hasFile = !!(clientPropsInput?.files && clientPropsInput.files.length > 0);
      btnClientLoad.disabled = !hasFile;
    }

    async function readClientPropertiesFile(file) {
      return new Promise((resolve, reject) => {
        if (!file) {
          reject(new Error('No client properties file selected.'));
          return;
        }
        const reader = new FileReader();
        reader.onload = () => {
          const result = reader.result;
          if (typeof result === 'string') {
            resolve(result);
          } else if (result instanceof ArrayBuffer) {
            try {
              if (typeof TextDecoder === 'function') {
                const decoder = new TextDecoder('utf-8');
                resolve(decoder.decode(result));
              } else {
                const bytes = new Uint8Array(result);
                let text = '';
                for (let i = 0; i < bytes.length; i += 1) {
                  text += String.fromCharCode(bytes[i]);
                }
                resolve(text);
              }
            } catch (err) {
              reject(err);
            }
          } else {
            resolve(String(result || ''));
          }
        };
        reader.onerror = () => {
          reject(reader.error || new Error('Failed to read client properties file.'));
        };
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
      safeRegistryState.subjectFilterText = '';
      if (registrySubjectFilterInput) {
        registrySubjectFilterInput.value = '';
      }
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
      if (!hasRegistrySession()) {
        return { ok: false, reason: 'missing-session' };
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

    function storeRegistryTopicsFromResponse(payload, _options = {}) {
      if (!usesKafkaWorkflow) return;
      const subjectSetByTopic = new Map();
      const previousDetails =
        safeRegistryState.topicDetailsByTopic instanceof Map
          ? safeRegistryState.topicDetailsByTopic
          : null;

      const ensureTopicSubjectSet = (topicKey) => {
        let subjectSet = subjectSetByTopic.get(topicKey);
        if (!(subjectSet instanceof Set)) {
          subjectSet = new Set();
          subjectSetByTopic.set(topicKey, subjectSet);
        }
        return subjectSet;
      };

      const addSubjectToTopic = (topicKey, subjectKey) => {
        if (!topicKey || !subjectKey) return;
        ensureTopicSubjectSet(topicKey).add(subjectKey);
      };

      const topicSubjectsSource =
        payload && typeof payload === 'object'
          ? payload.topic_subjects || payload.topicSubjects
          : null;
      const topicSubjectsByTopic = new Map();
      if (topicSubjectsSource && typeof topicSubjectsSource === 'object') {
        Object.entries(topicSubjectsSource).forEach(([topic, entries]) => {
          if (typeof topic !== 'string') return;
          const topicKey = topic.trim();
          if (!topicKey) return;

          const addSubjectMapping = (subjectKey) => {
            if (!subjectKey) return;
            addSubjectToTopic(topicKey, subjectKey);
          };

          const subjectList = Array.isArray(entries) ? entries : [entries];
          subjectList.forEach((entry) => {
            if (typeof entry !== 'string') return;
            const subjectKey = entry.trim();
            addSubjectMapping(subjectKey);
          });

          const normalisedEntries = normalizeTopicSubjectRecords(entries);
          if (normalisedEntries.length > 0) {
            normalisedEntries.forEach((record) => {
              const subjectKey =
                record && typeof record.subject === 'string' ? record.subject.trim() : '';
              addSubjectMapping(subjectKey);
            });
          }

          topicSubjectsByTopic.set(topicKey, normalisedEntries);
        });
      }

      safeRegistryState.subjectByTopic = subjectSetByTopic;

      const candidateSource =
        payload && typeof payload === 'object'
          ? payload.subject_topic_candidates ||
            payload.subjectTopicCandidates ||
            payload.topic_candidates ||
            payload.topicCandidates
          : null;

      if (candidateSource && typeof candidateSource === 'object') {
        Object.entries(candidateSource).forEach(([subject, entries]) => {
          if (typeof subject !== 'string') return;
          const subjectKey = subject.trim();
          if (!subjectKey) return;
          const normalized = Array.isArray(entries) ? entries : [entries];
          normalized.forEach((entry) => {
            if (!entry || typeof entry !== 'object') return;
            const topicValue =
              typeof entry.topic === 'string'
                ? entry.topic.trim()
                : typeof entry.topic === 'number'
                  ? String(entry.topic)
                  : '';
            if (!topicValue) return;
            const strategyValue = typeof entry.strategy === 'string' ? entry.strategy.trim() : '';
            addSubjectToTopic(topicValue, subjectKey);
          });
        });
      }

      const subjectTopicsSource =
        payload && typeof payload === 'object'
          ? payload.subject_topics || payload.subjectTopics
          : null;
      if (subjectTopicsSource && typeof subjectTopicsSource === 'object') {
        Object.entries(subjectTopicsSource).forEach(([subject, topics]) => {
          if (typeof subject !== 'string') return;
          const subjectKey = subject.trim();
          if (!subjectKey) return;
          const topicList = Array.isArray(topics) ? topics : [topics];
          topicList.forEach((topic) => {
            if (typeof topic !== 'string') return;
            const topicKey = topic.trim();
            if (!topicKey) return;
            addSubjectToTopic(topicKey, subjectKey);
          });
        });
      }

      safeRegistryState.topicSubjectsByTopic = topicSubjectsByTopic;

      const partitionsSource =
        payload && typeof payload === 'object'
          ? payload.topic_partitions || payload.topicPartitions
          : null;
      const partitionsMap = new Map();
      if (partitionsSource && typeof partitionsSource === 'object') {
        Object.entries(partitionsSource).forEach(([topic, count]) => {
          if (typeof topic !== 'string') return;
          const topicKey = topic.trim();
          if (!topicKey) return;
          const normalisedCount = normalisePartitionCount(count);
          if (normalisedCount === null) return;
          partitionsMap.set(topicKey, normalisedCount);
        });
      }

      safeRegistryState.topicPartitions = partitionsMap;

      const topicDetailsMap = new Map();
      subjectSetByTopic.forEach((subjectSet, topic) => {
        const entries = subjectSet instanceof Set ? Array.from(subjectSet) : [];
        const normalized = entries
          .map((entry) => (typeof entry === 'string' ? entry.trim() : ''))
          .filter((entry) => entry.length > 0)
          .sort((a, b) => a.localeCompare(b));
        if (normalized.length === 0) {
          return;
        }
        const previousDetail = previousDetails?.get(topic);
        const detail = {
          subjects: normalized,
          partitionCount: partitionsMap.get(topic) ?? null,
          hydrated: Boolean(previousDetail && previousDetail.hydrated),
        };
        topicDetailsMap.set(topic, detail);
      });
      safeRegistryState.topicDetailsByTopic = topicDetailsMap;

      const uniqueTopics = [];
      const seenTopics = new Set();
      const addTopicCandidate = (candidate) => {
        if (typeof candidate !== 'string') return;
        const topicValue = candidate.trim();
        if (!topicValue || seenTopics.has(topicValue)) return;
        seenTopics.add(topicValue);
        uniqueTopics.push(topicValue);
      };

      const topicsList =
        payload && typeof payload === 'object'
          ? payload.topics || payload.topic_list || payload.topicList
          : null;

      if (Array.isArray(topicsList)) {
        topicsList.forEach((entry) => addTopicCandidate(entry));
      }

      subjectSetByTopic.forEach((_, topicKey) => addTopicCandidate(topicKey));
      topicSubjectsByTopic.forEach((records) => {
        const entries = Array.isArray(records) ? records : [];
        entries.forEach((record) => {
          if (!record || typeof record !== 'object') return;
          const candidates = Array.isArray(record.candidates) ? record.candidates : [];
          candidates.forEach((candidate) => {
            if (!candidate || typeof candidate.topic !== 'string') {
              return;
            }
            addTopicCandidate(candidate.topic);
          });
        });
      });
      partitionsMap.forEach((_count, topic) => addTopicCandidate(topic));

      uniqueTopics.sort((a, b) => a.localeCompare(b));

      safeRegistryState.availableTopics = uniqueTopics;
      populateKafkaTopicDatalist(uniqueTopics);
      if (isKafkaProducer) {
        applyKafkaTopicSuggestionForSubject(safeRegistryState.selectedSubject);
      } else if (isKafkaConsumer) {
        syncConsumerControls();
      }

      if (typeof recordHttpDebugEntry === 'function') {
        recordHttpDebugEntry({
          method: 'NOTE',
          url: apiEndpoints.topics || '/kafka-producer/api/topics',
          requestBody: null,
          requestContentType: '',
          responseBody: 'Topic bundle updated.',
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

    async function fetchProducerTopicBundle({ force = false } = {}) {
      if (!usesKafkaWorkflow || !isKafkaProducer) {
        return { ok: false, reason: 'unsupported' };
      }

      if (!apiEndpoints.topicBundle) {
        return { ok: false, reason: 'missing-endpoint' };
      }

      if (!hasRegistrySession()) {
        return { ok: false, reason: 'missing-session' };
      }

      try {
        const res = await fetch(apiEndpoints.topicBundle, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Accept: 'application/json',
          },
          body: JSON.stringify({ session: safeRegistryState.sessionId }),
        });

        let payload = null;
        try {
          payload = await res.json();
        } catch (err) {
          console.error('Failed to parse topic bundle response JSON:', err);
          return {
            ok: false,
            reason: 'invalid-json',
            error: err,
            message: 'Invalid topic bundle response.',
          };
        }

        if (!res.ok) {
          const message =
            payload && typeof payload === 'object' && payload.error
              ? payload.error
              : 'Failed to build topic mapping.';
          console.error(message);
          return { ok: false, reason: 'http', status: res.status, message };
        }

        const bundle = (() => {
          if (!payload || typeof payload !== 'object') {
            return null;
          }
          const direct = payload.topic_bundle ?? payload.topicBundle;
          if (direct && typeof direct === 'object') {
            return direct;
          }
          return typeof payload === 'object' ? payload : null;
        })();

        if (!bundle || typeof bundle !== 'object') {
          return {
            ok: false,
            reason: 'missing-bundle',
            message: 'Topic bundle payload was missing.',
          };
        }

        return { ok: true, data: bundle };
      } catch (err) {
        console.error('Failed to fetch topic bundle:', err);
        return {
          ok: false,
          reason: 'network',
          error: err,
          message: 'Network error while fetching topic bundle.',
        };
      }
    }

    async function fetchKafkaTopicCatalogue({ propertiesText: overrideProperties } = {}) {
      if (!usesKafkaWorkflow) {
        return { ok: false, reason: 'unsupported' };
      }

      if (!apiEndpoints.topics) {
        return { ok: false, reason: 'missing-endpoint' };
      }

      const candidateText = (() => {
        if (typeof overrideProperties === 'string' && overrideProperties.trim()) {
          return overrideProperties;
        }
        if (typeof safeRegistryState.propertiesText === 'string') {
          return safeRegistryState.propertiesText;
        }
        return '';
      })();

      if (!candidateText || !candidateText.trim()) {
        return { ok: false, reason: 'missing-properties' };
      }

      try {
        const res = await fetch(apiEndpoints.topics, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ properties: candidateText }),
        });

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

    async function refreshKafkaTopics({ resetTopics = false, forceBundle = false } = {}) {
      if (!usesKafkaWorkflow) {
        return { ok: false, reason: 'unsupported' };
      }

      if (!hasRegistrySession()) {
        resetKafkaTopicSuggestions({ clearInput: true });
        return { ok: false, reason: 'no-session' };
      }

      if (resetTopics) {
        resetKafkaTopicSuggestions({ clearInput: false });
      }

      let payload = null;

      if (isKafkaProducer && apiEndpoints.topicBundle) {
        const bundleResult = await fetchProducerTopicBundle({ force: Boolean(forceBundle) });
        if (bundleResult?.ok && bundleResult.data) {
          payload = bundleResult.data;
        }
      }

      if (!payload) {
        const catalogue = await fetchKafkaTopicCatalogue();
        if (catalogue?.ok && catalogue.data) {
          payload = catalogue.data;
        } else if (catalogue) {
          return catalogue;
        }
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

      if (!hasRegistrySession()) {
        return { ok: false, reason: 'no-session' };
      }

      const endpoint = buildTopicDetailsEndpoint(topicKey);
      if (!endpoint) {
        return { ok: false, reason: 'missing-endpoint' };
      }

      const url = buildUrlWithParams(endpoint, {
        session: safeRegistryState.sessionId,
      });
      if (!url) {
        return { ok: false, reason: 'missing-session' };
      }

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

        if (Number.isFinite(detail.partitionCount)) {
          if (!(safeRegistryState.topicPartitions instanceof Map)) {
            safeRegistryState.topicPartitions = new Map();
          }
          safeRegistryState.topicPartitions.set(topicKey, detail.partitionCount);
        }

        return { ok: true, data: detail };
      } catch (err) {
        console.error('Failed to fetch topic details:', err);
        return { ok: false, error: err };
      }
    }

    async function updateSubjectsForTopic(topic, options = {}) {
      if (!usesKafkaWorkflow || !registrySubjectSelect) {
        return null;
      }

      const topicKey = typeof topic === 'string' ? topic.trim() : '';
      const skipTopicSuggestions = options.skipTopicSuggestions !== false;

      if (!topicKey) {
        if (!options.preserveList) {
          if (hasRegistrySession()) {
            await refreshRegistrySubjects();
          } else {
            const fallbackSubjects = initialRegistrySubjects.length
              ? initialRegistrySubjects.slice()
              : [];
            safeRegistryState.subjectFilterText = '';
            if (registrySubjectFilterInput) {
              registrySubjectFilterInput.value = '';
            }
            populateRegistrySubjects(fallbackSubjects, {
              allowWhenInactive: true,
            });
          }
        }
        return null;
      }

      ensureRegistrySubjectFilter();

      const detailMap =
        safeRegistryState.topicDetailsByTopic instanceof Map
          ? safeRegistryState.topicDetailsByTopic
          : new Map();
      let detail = detailMap.get(topicKey) || null;

      if (!detail || options.forceFetch) {
        const outcome = await fetchTopicDetails(topicKey, {
          force: Boolean(options.forceFetch),
        });
        if (outcome && outcome.ok && outcome.data) {
          detail = outcome.data;
        } else if (!detail) {
          detail = outcome && outcome.data ? outcome.data : null;
        }
      }

      let subjectList = Array.isArray(detail?.subjects) ? detail.subjects.slice() : [];

      subjectList = subjectList
        .map((entry) => (typeof entry === 'string' ? entry.trim() : ''))
        .filter((entry) => entry.length > 0);

      let availableSubjectsSet = new Set(
        Array.isArray(safeRegistryState.availableSubjects)
          ? safeRegistryState.availableSubjects.map((subject) => subject)
          : []
      );

      if (!availableSubjectsSet.size && hasRegistrySession()) {
        await refreshRegistrySubjects();
        availableSubjectsSet = new Set(
          Array.isArray(safeRegistryState.availableSubjects)
            ? safeRegistryState.availableSubjects
            : []
        );
      }

      if (availableSubjectsSet.size) {
        if (subjectList.length > 0) {
          subjectList = subjectList.filter((subject) => availableSubjectsSet.has(subject));
        }
        if (subjectList.length === 0) {
          subjectList = Array.from(availableSubjectsSet.values());
        }
      } else if (subjectList.length === 0 && initialRegistrySubjects.length > 0) {
        subjectList = initialRegistrySubjects.slice();
      }

      subjectList.sort((a, b) => a.localeCompare(b));

      if (!options.keepFilter) {
        safeRegistryState.subjectFilterText = '';
        if (registrySubjectFilterInput) {
          registrySubjectFilterInput.value = '';
        }
      }

      const previousSubject =
        typeof safeRegistryState.selectedSubject === 'string'
          ? safeRegistryState.selectedSubject.trim()
          : '';
      const subjectIdLookup =
        safeRegistryState.subjectIdByName instanceof Map
          ? safeRegistryState.subjectIdByName
          : new Map();

      populateRegistrySubjects(subjectList, {
        allowWhenInactive: true,
        skipTopicSuggestions,
      });

      let targetSubject = '';
      if (options.autoSelect !== false && subjectList.length === 1) {
        [targetSubject] = subjectList;
      } else if (previousSubject && subjectList.includes(previousSubject)) {
        targetSubject = previousSubject;
      }

      if (registrySubjectSelect) {
        if (targetSubject) {
          const targetId = subjectIdLookup.get(targetSubject) || '';
          const desiredValue = targetId ? String(targetId) : targetSubject;
          const alreadySelected =
            registrySubjectSelect.value === desiredValue && previousSubject === targetSubject;
          registrySubjectSelect.value = desiredValue;
          safeRegistryState.selectedSubject = targetSubject;
          safeRegistryState.selectedSubjectId = targetId ? String(targetId) : desiredValue;
          safeRegistryState.subjectManuallySelected = false;
          if (!alreadySelected) {
            const changeEvent = new Event('change', { bubbles: true });
            registrySubjectSelect.dispatchEvent(changeEvent);
          }
        } else {
          registrySubjectSelect.value = '';
          safeRegistryState.selectedSubjectId = '';
        }
      }

      return detail;
    }

    async function hydrateSchemaVersionMetadata(subject, schemaIdentifier) {
      const normalizedSchemaId =
        normalizeSchemaIdValue(schemaIdentifier) ||
        normalizeSchemaIdValue(safeRegistryState.selectedSchemaId);
      if (!normalizedSchemaId) {
        return { ok: false, reason: 'missing-schema-id' };
      }
      if (!hasRegistrySession()) {
        const cacheSessionAllowed =
          Boolean(safeRegistryState.cacheSessionActive) || Boolean(isRegistryViewer);
        if (!cacheSessionAllowed) {
          return { ok: false, reason: 'missing-session' };
        }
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
        let bundlePayload = (() => {
          if (!payload || typeof payload !== 'object') return null;
          const direct = payload.topic_bundle ?? payload.topicBundle;
          return direct && typeof direct === 'object' ? direct : null;
        })();

        safeRegistryState.sessionId = session && typeof session.id === 'string' ? session.id : null;
        safeRegistryState.sessionMeta = session || null;

        let topicBundleResult = null;
        if (usesKafkaWorkflow && !bundlePayload && isKafkaProducer && apiEndpoints.topicBundle) {
          topicBundleResult = await fetchProducerTopicBundle({ force: true });
          if (topicBundleResult?.ok && topicBundleResult.data) {
            bundlePayload = topicBundleResult.data;
          }
        }

        if (usesKafkaWorkflow) {
          if (bundlePayload) {
            resetKafkaTopicSuggestions({ clearInput: false });
            storeRegistryTopicsFromResponse(bundlePayload);
          } else {
            if (!topicCatalogueLoaded) {
              if (isKafkaConsumer) {
                syncConsumerControls();
              } else {
                resetKafkaTopicSuggestions({ clearInput: true });
              }
            } else if (isKafkaConsumer) {
              syncConsumerControls();
            }
            if (
              topicBundleResult &&
              !topicBundleResult.ok &&
              typeof topicBundleResult.message === 'string'
            ) {
              console.error(topicBundleResult.message);
            }
          }
        }

        populateRegistrySubjects(subjects);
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
              `Connected to ${label}${clientLabel}. Select a subject to load its schema.`,
              'ok'
            );
          }
        } else {
          setStatus(
            isKafkaConsumer
              ? 'Connected. Select a topic to subscribe when ready.'
              : 'Connected. Select a subject to load its schema.',
            'ok'
          );
        }

        if (usesKafkaWorkflow) {
          if (isKafkaProducer && kafkaTopicInput) {
            const currentTopic =
              typeof kafkaTopicInput.value === 'string' ? kafkaTopicInput.value.trim() : '';
            if (currentTopic) {
              updateSubjectsForTopic(currentTopic, {
                autoSelect: true,
                keepFilter: false,
              }).catch((err) => {
                console.error('Failed to prepare subjects for topic:', err);
              });
            } else if (bundlePayload) {
              updateSubjectsForTopic('', { preserveList: false }).catch((err) => {
                console.error('Failed to reset subject list:', err);
              });
            }
          }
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

    function populateRegistrySubjects(subjects, options = {}) {
      if (!registrySubjectSelect) return;
      ensureRegistrySubjectFilter();
      const previous = registrySubjectSelect.value;
      const rawSubjects = Array.isArray(subjects) ? subjects.slice() : [];
      const labelToRecord = new Map();

      const rememberRecord = (record) => {
        if (!record) return;
        const idValue = typeof record.id === 'string' ? record.id.trim() : '';
        const nameValue = typeof record.name === 'string' ? record.name.trim() : '';
        const label = nameValue || idValue;
        if (!label || labelToRecord.has(label)) {
          return;
        }
        labelToRecord.set(label, {
          id: idValue,
          name: nameValue,
          label,
        });
      };

      rawSubjects.forEach((subject) => {
        if (!subject) return;
        if (typeof subject === 'string') {
          const nameValue = subject.trim();
          if (!nameValue) {
            return;
          }
          const idLookup =
            safeRegistryState.subjectIdByName instanceof Map
              ? safeRegistryState.subjectIdByName.get(nameValue)
              : '';
          rememberRecord({
            id: idLookup ? String(idLookup) : '',
            name: nameValue,
          });
          return;
        }
        if (typeof subject === 'object') {
          const rawId = Object.prototype.hasOwnProperty.call(subject, 'id')
            ? subject.id
            : Object.prototype.hasOwnProperty.call(subject, 'subject_id')
              ? subject.subject_id
              : Object.prototype.hasOwnProperty.call(subject, 'subjectId')
                ? subject.subjectId
                : null;
          const idValue = rawId !== null && rawId !== undefined ? String(rawId).trim() : '';
          const rawName = Object.prototype.hasOwnProperty.call(subject, 'name')
            ? subject.name
            : Object.prototype.hasOwnProperty.call(subject, 'subject_name')
              ? subject.subject_name
              : Object.prototype.hasOwnProperty.call(subject, 'subjectName')
                ? subject.subjectName
                : '';
          const nameValue = typeof rawName === 'string' ? rawName.trim() : '';
          rememberRecord({ id: idValue, name: nameValue });
        }
      });

      const uniqueRecords = Array.from(labelToRecord.values()).sort((a, b) =>
        a.label.localeCompare(b.label)
      );
      const subjectNames = uniqueRecords.map((record) => record.label);

      if (uniqueRecords.length > 0) {
        const nameToId =
          safeRegistryState.subjectIdByName instanceof Map
            ? safeRegistryState.subjectIdByName
            : new Map();
        uniqueRecords.forEach((record) => {
          if (record.name) {
            nameToId.set(record.name, record.id || nameToId.get(record.name) || '');
          }
        });
        safeRegistryState.subjectIdByName = nameToId;

        const idToName =
          safeRegistryState.subjectCatalogById instanceof Map
            ? safeRegistryState.subjectCatalogById
            : new Map();
        uniqueRecords.forEach((record) => {
          if (record.id) {
            idToName.set(record.id, record.name || record.label);
          }
        });
        safeRegistryState.subjectCatalogById = idToName;
        safeRegistryState.availableSubjectIds = uniqueRecords
          .map((record) => record.id)
          .filter((id) => typeof id === 'string' && id.length > 0);
      } else {
        safeRegistryState.availableSubjectIds = [];
      }

      safeRegistryState.availableSubjects = uniqueRecords
        .map((record) => record.name || record.label)
        .filter((label) => label.length > 0);

      const sessionActive = hasRegistrySession();
      const viewerActive = Boolean(isRegistryViewer);
      const effectiveSessionActive = sessionActive || viewerActive;
      const allowWhenInactive = Boolean(options && options.allowWhenInactive);
      const skipTopicSuggestions = Boolean(options && options.skipTopicSuggestions);
      const canShowInactive =
        !effectiveSessionActive && allowWhenInactive && subjectNames.length > 0;
      const allowInactiveSelection = canShowInactive && viewerActive;
      const showInactiveSubjects = canShowInactive && !viewerActive;

      registrySubjectSelect.innerHTML = '';
      const placeholder = document.createElement('option');
      placeholder.value = '';
      placeholder.disabled = true;
      placeholder.selected = true;
      if (uniqueRecords.length === 0) {
        placeholder.textContent = 'No subjects available';
      } else if (effectiveSessionActive || allowInactiveSelection) {
        placeholder.textContent = 'Select subject';
      } else {
        placeholder.textContent = 'Connect to list subjects…';
      }
      registrySubjectSelect.appendChild(placeholder);

      let matched = '';
      let matchedRecord = null;
      if (effectiveSessionActive || showInactiveSubjects || allowInactiveSelection) {
        uniqueRecords.forEach((record) => {
          const opt = document.createElement('option');
          const optionValue = record.id || record.label;
          opt.value = optionValue;
          opt.textContent = record.label;
          if (record.name) {
            opt.dataset.name = record.name;
          }
          if (record.id) {
            opt.dataset.subjectId = record.id;
          }
          if (showInactiveSubjects) {
            opt.disabled = true;
          }
          registrySubjectSelect.appendChild(opt);
          if (!matched && optionValue === previous) {
            matched = optionValue;
            matchedRecord = record;
          }
        });
      }

      if (matched) {
        placeholder.selected = false;
        registrySubjectSelect.value = matched;
      }

      const allowManualSelection = !isKafkaConsumer;
      const canSelect = effectiveSessionActive && uniqueRecords.length > 0 && allowManualSelection;
      const shouldEnable = canSelect || showInactiveSubjects || allowInactiveSelection;
      registrySubjectSelect.disabled = !shouldEnable;
      if (registrySubjectSelect.disabled) {
        registrySubjectSelect.setAttribute('aria-disabled', 'true');
      } else if (showInactiveSubjects && !canSelect) {
        registrySubjectSelect.setAttribute('aria-disabled', 'true');
      } else {
        removeAttributeIfPossible(registrySubjectSelect, 'aria-disabled');
      }
      if (!effectiveSessionActive && !allowInactiveSelection) {
        resetRegistrySchemaSelect();
        safeRegistryState.selectedSubject = '';
        safeRegistryState.selectedSubjectId = '';
        safeRegistryState.selectedSubjectLabel = '';
      } else if (uniqueRecords.length === 0) {
        resetRegistrySchemaSelect('No schema available');
        safeRegistryState.selectedSubject = '';
        safeRegistryState.selectedSubjectId = '';
        safeRegistryState.selectedSubjectLabel = '';
      } else if (matchedRecord) {
        safeRegistryState.selectedSubject = matchedRecord.name || matchedRecord.label;
        safeRegistryState.selectedSubjectId = matchedRecord.id || '';
        safeRegistryState.selectedSubjectLabel = matchedRecord.label || matchedRecord.name || '';
      } else {
        safeRegistryState.selectedSubject = '';
        safeRegistryState.selectedSubjectId = '';
        safeRegistryState.selectedSubjectLabel = '';
      }

      applySubjectFilter(safeRegistryState.subjectFilterText || '');

      if (usesKafkaWorkflow) {
        if (!sessionActive || uniqueRecords.length === 0) {
          resetKafkaTopicSuggestions({ clearInput: true });
          if (!skipTopicSuggestions) {
            if (isKafkaProducer) {
              applyKafkaTopicSuggestionForSubject('');
            } else if (isKafkaConsumer) {
              syncConsumerControls();
            }
          } else if (isKafkaConsumer) {
            syncConsumerControls();
          }
        } else {
          if (isKafkaProducer) {
            applyKafkaTopicSuggestionForSubject(safeRegistryState.selectedSubject);
          } else if (isKafkaConsumer) {
            syncConsumerControls();
          }
        }
      }
    }

    async function refreshRegistrySubjects() {
      const sessionActive = hasRegistrySession();
      const viewerActive = Boolean(isRegistryViewer);
      if (!usesRegistryIntegration || !apiEndpoints.subjects) {
        return;
      }
      if (!sessionActive && !viewerActive) {
        return;
      }
      try {
        const endpoint = buildUrlWithParams(apiEndpoints.subjects, {
          session: sessionActive ? safeRegistryState.sessionId : undefined,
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

    function updateRegistrySchemaSelect(loadData, requestedSchemaId) {
      if (!registrySchemaSelect) return;
      const metadata = loadData && typeof loadData.metadata === 'object' ? loadData.metadata : {};
      updateSchemaMetadataDisplay(metadata);

      const detailFromMetadata = buildVersionDetailFromMetadata(metadata);
      const schemaIdFromMetadata = normalizeSchemaIdValue(
        metadata && metadata.schema_id !== undefined
          ? metadata.schema_id
          : metadata && metadata.id !== undefined
            ? metadata.id
            : (detailFromMetadata?.schemaId ?? detailFromMetadata?.schema_id)
      );

      const detailUpdates = [];
      if (detailFromMetadata && schemaIdFromMetadata) {
        detailUpdates.push({
          ...detailFromMetadata,
          schemaId: schemaIdFromMetadata,
          schema_id: schemaIdFromMetadata,
        });
      }

      const targetSchemaId =
        normalizeSchemaIdValue(requestedSchemaId) || schemaIdFromMetadata || '';

      const knownVersions = Array.isArray(safeRegistryState.availableVersions)
        ? safeRegistryState.availableVersions.slice()
        : [];

      populateRegistrySchemaSelectWithVersions(knownVersions, {
        selected: targetSchemaId,
        details: detailUpdates,
      });

      if (targetSchemaId) {
        safeRegistryState.selectedSchemaId = targetSchemaId;
        const detail =
          safeRegistryState.schemasById instanceof Map
            ? safeRegistryState.schemasById.get(targetSchemaId)
            : null;
        if (
          detail &&
          detail.version !== undefined &&
          detail.version !== null &&
          detail.version !== ''
        ) {
          safeRegistryState.selectedVersion = String(detail.version);
        }
      }
    }

    async function loadRegistrySubject(subject, schemaId, options = {}) {
      const optionData = options && typeof options === 'object' ? options : {};
      const providedSubjectId =
        optionData.subjectId !== undefined && optionData.subjectId !== null
          ? String(optionData.subjectId).trim()
          : '';
      const providedSubjectName =
        typeof optionData.subjectName === 'string' && optionData.subjectName.trim()
          ? optionData.subjectName.trim()
          : '';
      const normalizedSubject = typeof subject === 'string' ? subject.trim() : '';
      const subjectId = providedSubjectId || normalizedSubject;
      if (!subjectId && !normalizedSubject && !providedSubjectName) {
        clearUI();
        if (!CURRENT?.kind) {
          setStatus('Select a subject to load its schema.', 'info');
        }
        resetRegistrySchemaSelect();
        safeRegistryState.selectedSubject = '';
        safeRegistryState.selectedSubjectId = '';
        safeRegistryState.selectedSubjectLabel = '';
        return { ok: false };
      }

      const sessionActive = hasRegistrySession();
      if (!sessionActive && !isRegistryViewer) {
        setStatus('Connect to the Schema Registry before selecting a subject.', 'err');
        resetRegistrySchemaSelect();
        return { ok: false };
      }

      const catalogLookup =
        safeRegistryState.subjectCatalogById instanceof Map
          ? safeRegistryState.subjectCatalogById
          : new Map();
      const nameLookup =
        safeRegistryState.subjectIdByName instanceof Map
          ? safeRegistryState.subjectIdByName
          : new Map();
      const subjectLabel = (() => {
        if (typeof optionData.subjectLabel === 'string' && optionData.subjectLabel.trim()) {
          return optionData.subjectLabel.trim();
        }
        if (providedSubjectName) {
          return providedSubjectName;
        }
        if (subjectId && catalogLookup.has(subjectId)) {
          return catalogLookup.get(subjectId) || subjectId;
        }
        if (normalizedSubject) {
          return normalizedSubject;
        }
        return subjectId || providedSubjectName;
      })();

      const candidateSchemaId = normalizeSchemaIdValue(schemaId);
      const optionSchemaId = normalizeSchemaIdValue(optionData.schemaId);
      const resolvedSchemaId =
        candidateSchemaId ||
        optionSchemaId ||
        normalizeSchemaIdValue(safeRegistryState.selectedSchemaId);
      if (!resolvedSchemaId) {
        setStatus('Select a schema to load.', 'err');
        return { ok: false };
      }

      safeRegistryState.selectedSchemaId = resolvedSchemaId;

      const schemaDetail =
        optionData.schemaDetail ||
        (safeRegistryState.schemasById instanceof Map
          ? safeRegistryState.schemasById.get(resolvedSchemaId)
          : null);

      if (schemaDetail) {
        upsertVersionDetail({
          ...schemaDetail,
          schemaId: resolvedSchemaId,
          schema_id: resolvedSchemaId,
        });
      }

      clearUI();
      if (registrySchemaSelect) {
        registrySchemaSelect.disabled = true;
      }
      const versionLabel = (() => {
        if (!schemaDetail || typeof schemaDetail !== 'object') {
          return '';
        }
        const versionValue =
          schemaDetail.version ?? schemaDetail.schema_version ?? schemaDetail.schemaVersion;
        return versionValue !== undefined && versionValue !== null && versionValue !== ''
          ? ` (version ${versionValue})`
          : '';
      })();
      setStatus(`Loading schema for “${subjectLabel || subjectId}”${versionLabel}…`, 'info');
      try {
        const payload = {
          session: safeRegistryState.sessionId,
        };
        if (subjectId) {
          payload.subject_id = subjectId;
        }
        if (providedSubjectName) {
          payload.subject = providedSubjectName;
        } else if (!payload.subject && normalizedSubject && !subjectId) {
          payload.subject = normalizedSubject;
        }
        payload.schema_id = resolvedSchemaId;
        const res = await fetch(apiEndpoints.load, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload),
        });
        const outcome = await handleLoadResponse(res);
        if (!outcome || !outcome.ok) {
          if (!safeRegistryState.availableVersions.length) {
            resetRegistrySchemaSelect();
          }
          return outcome || { ok: false };
        }
        updateRegistrySchemaSelect(outcome.data, resolvedSchemaId);
        const resolvedId = (() => {
          if (subjectId) {
            return subjectId;
          }
          if (payload.subject_id) {
            return String(payload.subject_id);
          }
          if (payload.subject && nameLookup.has(payload.subject)) {
            return nameLookup.get(payload.subject) || '';
          }
          return safeRegistryState.selectedSubjectId || '';
        })();
        safeRegistryState.selectedSubjectId = resolvedId;
        if (providedSubjectName) {
          safeRegistryState.selectedSubject = providedSubjectName;
        } else if (payload.subject && typeof payload.subject === 'string') {
          safeRegistryState.selectedSubject = payload.subject;
        } else if (catalogLookup.has(resolvedId)) {
          safeRegistryState.selectedSubject = catalogLookup.get(resolvedId) || '';
        } else {
          safeRegistryState.selectedSubject = subjectLabel || resolvedId;
        }
        safeRegistryState.selectedSubjectLabel = subjectLabel || safeRegistryState.selectedSubject;
        safeRegistryState.selectedSchemaId = resolvedSchemaId;
        const updatedDetail =
          safeRegistryState.schemasById instanceof Map
            ? safeRegistryState.schemasById.get(resolvedSchemaId)
            : null;
        if (
          updatedDetail &&
          updatedDetail.version !== undefined &&
          updatedDetail.version !== null
        ) {
          safeRegistryState.selectedVersion = String(updatedDetail.version);
        }
        return outcome;
      } catch (err) {
        console.error(`Failed to load registry subject ${subjectId || subject}:`, err);
        setStatus(
          `Network error while loading subject “${subjectLabel || subjectId || subject}”.`,
          'err'
        );
        if (!safeRegistryState.availableVersions.length) {
          resetRegistrySchemaSelect();
        }
        return { ok: false, error: err };
      } finally {
        if (registrySchemaSelect) {
          registrySchemaSelect.disabled = false;
          if (safeRegistryState.selectedSchemaId) {
            setRegistrySchemaSelectValue(safeRegistryState.selectedSchemaId);
          }
        }
      }
    }

    function initializeRegistryIntegration() {
      if (!usesRegistryIntegration) return;

      resetRegistrySchemaSelect();

      if (initialRegistrySubjectRecords.length > 0) {
        populateRegistrySubjects(initialRegistrySubjectRecords, {
          allowWhenInactive: !hasRegistrySession(),
          skipTopicSuggestions: true,
        });
      } else {
        populateRegistrySubjects([]);
      }
      ensureRegistrySubjectFilter();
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

      if (isRegistryViewer || hasRegistrySession()) {
        refreshRegistrySubjects().catch((err) => {
          console.error('Failed to refresh registry subjects during initialisation:', err);
        });
      }

      if (registrySubjectSelect && (isKafkaProducer || isRegistryViewer || isKafkaConsumer)) {
        registrySubjectSelect.addEventListener('change', async (event) => {
          const previousSubjectId =
            typeof safeRegistryState.selectedSubjectId === 'string'
              ? safeRegistryState.selectedSubjectId.trim()
              : '';
          const previousSubjectName =
            typeof safeRegistryState.selectedSubject === 'string'
              ? safeRegistryState.selectedSubject.trim()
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

          if (isKafkaProducer) {
            if (subjectId !== previousSubjectId) {
              if (kafkaTopicInput) {
                kafkaTopicInput.value = '';
                if (kafkaTopicInput.dataset) {
                  kafkaTopicInput.dataset.autoTopic = '';
                }
              }
              if (kafkaPartitionInput) {
                resetKafkaPartitionSelect();
              }
              if (kafkaKeyInput) {
                kafkaKeyInput.value = '';
              }
            }
            applyKafkaTopicSuggestionForSubject(subjectName || previousSubjectName || subjectId);
          }
          if (isKafkaConsumer && subjectId && consumerState) {
            consumerState.partitionManuallySelected = false;
          }
          if (!subjectId) {
            clearUI();
            resetRegistrySchemaSelect();
            if (!CURRENT?.kind && (hasRegistrySession() || isRegistryViewer)) {
              setStatus('Select a subject to load its schema.', 'info');
            }
            return;
          }

          clearUI();
          resetRegistrySchemaSelect('Loading schema versions…');
          const subjectLabel = subjectName || subjectId;
          safeRegistryState.selectedSubjectLabel = subjectLabel;
          setStatus(`Loading schema versions for “${subjectLabel}”…`, 'info');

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
          if (!safeRegistryState.selectedSubjectId && !safeRegistryState.selectedSubject) {
            setStatus('Select a subject to load its schema.', 'err');
            return;
          }
          if (
            schemaValue === safeRegistryState.selectedSchemaId &&
            CURRENT?.metadata &&
            normalizeSchemaIdValue(CURRENT.metadata.schema_id ?? CURRENT.metadata.id) ===
              schemaValue
          ) {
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
          await loadRegistrySubject(
            safeRegistryState.selectedSubjectId || safeRegistryState.selectedSubject,
            schemaValue,
            {
              subjectId: safeRegistryState.selectedSubjectId,
              subjectName: safeRegistryState.selectedSubject,
              subjectLabel:
                safeRegistryState.selectedSubjectLabel ||
                safeRegistryState.selectedSubject ||
                safeRegistryState.selectedSubjectId,
              schemaId: schemaValue,
              schemaDetail,
            }
          );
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
