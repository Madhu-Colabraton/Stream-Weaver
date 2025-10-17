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
      registrySubjectSummary = null,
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
    if (!(safeRegistryState.topicCandidatesBySubject instanceof Map)) {
      safeRegistryState.topicCandidatesBySubject = new Map();
    }
    if (!(safeRegistryState.topicSubjectsByTopic instanceof Map)) {
      safeRegistryState.topicSubjectsByTopic = new Map();
    }
    if (!(safeRegistryState.topicMetadataByTopic instanceof Map)) {
      safeRegistryState.topicMetadataByTopic = new Map();
    }
    if (!(safeRegistryState.topicPartitions instanceof Map)) {
      safeRegistryState.topicPartitions = new Map();
    }
    if (!(safeRegistryState.partitionBySubject instanceof Map)) {
      safeRegistryState.partitionBySubject = new Map();
    }

    if (
      !safeRegistryState.cachedTopicBundle ||
      typeof safeRegistryState.cachedTopicBundle !== 'object'
    ) {
      safeRegistryState.cachedTopicBundle = null;
    }

    if (!Array.isArray(safeRegistryState.keySubjectList)) {
      safeRegistryState.keySubjectList = [];
    }

    if (!Array.isArray(safeRegistryState.droppedSubjectList)) {
      safeRegistryState.droppedSubjectList = [];
    }

    if (!(safeRegistryState.subjectSummaryLog instanceof Map)) {
      safeRegistryState.subjectSummaryLog = new Map();
    }

    const initialRegistrySubjects = (() => {
      if (!registrySubjectSelect) return [];
      const options = Array.from(registrySubjectSelect.options || []);
      const values = options
        .map((opt) => (opt && typeof opt.value === 'string' ? opt.value.trim() : ''))
        .filter((value) => value.length > 0);
      return Array.from(new Set(values));
    })();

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

    function renderSubjectSchemaSummary({
      subject,
      status = 'idle',
      versions,
      details,
      message,
      error,
    } = {}) {
      if (!registrySubjectSummary) return;

      const trimmedSubject =
        subject !== undefined && subject !== null
          ? String(subject).trim()
          : typeof safeRegistryState.selectedSubject === 'string'
            ? safeRegistryState.selectedSubject.trim()
            : '';

      const container = registrySubjectSummary;
      const hasSession = hasRegistrySession();
      const normalizedStatus = typeof status === 'string' ? status : 'idle';

      container.innerHTML = '';
      if (container.classList && typeof container.classList.remove === 'function') {
        container.classList.remove('loading', 'error', 'empty');
      }

      if (!hasSession) {
        container.textContent = 'Connect to load schema versions.';
        if (container.classList && typeof container.classList.add === 'function') {
          container.classList.add('empty');
        }
        container.dataset.subject = '';
        return;
      }

      if (!trimmedSubject) {
        container.textContent = 'Select a subject to view schema versions.';
        if (container.classList && typeof container.classList.add === 'function') {
          container.classList.add('empty');
        }
        container.dataset.subject = '';
        return;
      }

      container.dataset.subject = trimmedSubject;

      if (normalizedStatus === 'loading') {
        container.textContent = `Loading schemas for “${trimmedSubject}”…`;
        if (container.classList && typeof container.classList.add === 'function') {
          container.classList.add('loading');
        }
        return;
      }

      if (normalizedStatus === 'error') {
        const fallback = (() => {
          if (typeof message === 'string' && message.trim()) {
            return message.trim();
          }
          if (typeof error === 'string' && error.trim()) {
            return error.trim();
          }
          if (error && typeof error.message === 'string' && error.message.trim()) {
            return error.message.trim();
          }
          return `Unable to load schemas for “${trimmedSubject}”.`;
        })();
        container.textContent = fallback;
        if (container.classList && typeof container.classList.add === 'function') {
          container.classList.add('error');
        }
        return;
      }

      const normalizedVersions = normalizeRegistryVersions(
        versions !== undefined ? versions : safeRegistryState.availableVersions
      );
      const normalizedDetails = normalizeRegistryVersionDetails(
        details !== undefined ? details : safeRegistryState.versionDetails,
        normalizedVersions
      );

      if (!normalizedVersions.length) {
        container.textContent = `No schemas available for “${trimmedSubject}”.`;
        if (container.classList && typeof container.classList.add === 'function') {
          container.classList.add('empty');
        }
        logSubjectSchemaSummary(trimmedSubject, normalizedVersions, normalizedDetails);
        return;
      }

      const heading = document.createElement('div');
      heading.className = 'subject-schema-summary-heading';
      heading.textContent = `Schemas for “${trimmedSubject}” (${normalizedVersions.length})`;
      container.appendChild(heading);

      const list = document.createElement('ul');
      list.className = 'subject-schema-summary-list';

      const detailMap = new Map();
      normalizedDetails.forEach((detail) => {
        if (!detail || typeof detail.version !== 'number') return;
        detailMap.set(detail.version, detail);
      });

      normalizedVersions.forEach((versionNumber) => {
        const detail = detailMap.get(versionNumber) || null;
        const item = document.createElement('li');
        const parts = [`v${versionNumber}`];
        const schemaName = detail && typeof detail.name === 'string' ? detail.name.trim() : '';
        const schemaId =
          detail && detail.schemaId !== undefined && detail.schemaId !== null
            ? String(detail.schemaId)
            : '';
        const schemaType =
          detail && typeof detail.schemaType === 'string' ? detail.schemaType.trim() : '';
        if (schemaName) {
          parts.push(schemaName);
        }
        if (schemaId) {
          parts.push(`ID ${schemaId}`);
        }
        if (schemaType) {
          parts.push(schemaType);
        }
        item.textContent = parts.join(' · ');
        list.appendChild(item);
      });

      container.appendChild(list);
      logSubjectSchemaSummary(trimmedSubject, normalizedVersions, normalizedDetails);
    }

    function logSubjectSchemaSummary(subject, versions, details) {
      if (typeof recordHttpDebugEntry !== 'function') {
        return;
      }
      const trimmedSubject = typeof subject === 'string' ? subject.trim() : '';
      if (!trimmedSubject) {
        return;
      }

      const safeVersions = Array.isArray(versions) ? versions.slice() : [];
      const safeDetails = Array.isArray(details) ? details.slice() : [];

      const schemaEntries = safeVersions.map((versionNumber) => {
        const detail = safeDetails.find((entry) => entry && entry.version === versionNumber) || {};
        const summary = { version: versionNumber };
        if (detail && detail.schemaId !== undefined && detail.schemaId !== null) {
          summary.schema_id = detail.schemaId;
        }
        if (detail && detail.schemaType) {
          summary.schema_type = detail.schemaType;
        }
        if (detail && detail.name) {
          summary.schema_name = detail.name;
        }
        return summary;
      });

      const payload = {
        subject: trimmedSubject,
        schemas: schemaEntries,
      };

      const signature = JSON.stringify(payload);
      if (!(safeRegistryState.subjectSummaryLog instanceof Map)) {
        safeRegistryState.subjectSummaryLog = new Map();
      }
      const previousSignature = safeRegistryState.subjectSummaryLog.get(trimmedSubject);
      if (previousSignature === signature) {
        return;
      }
      safeRegistryState.subjectSummaryLog.set(trimmedSubject, signature);
      if (safeRegistryState.subjectSummaryLog.size > 50) {
        const iterator = safeRegistryState.subjectSummaryLog.keys();
        const first = iterator.next();
        if (!first.done) {
          safeRegistryState.subjectSummaryLog.delete(first.value);
        }
      }

      const statusText =
        schemaEntries.length === 1 ? '1 schema' : `${schemaEntries.length} schemas`;

      recordHttpDebugEntry({
        method: 'INFO',
        url: `subject-schemas://${encodeURIComponent(trimmedSubject)}`,
        responseBody: JSON.stringify(payload, null, 2),
        responseContentType: 'application/json',
        ok: true,
        status: 200,
        statusText,
        timestamp: new Date(),
      });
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
      const idLabel = hasId ? rawId : 'Not available';
      const versionLabel = hasVersion ? rawVersion : 'Not available';
      const typeLabel = hasType ? normalizedType : 'Not available';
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

    function buildSubjectVersionsEndpoint(subject) {
      if (!subject || !apiEndpoints.subjectVersions) return '';
      const template = apiEndpoints.subjectVersions;
      const encoded = encodeURIComponent(subject);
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
      if (!subject || !apiEndpoints.subjectSchemas) return '';
      const template = apiEndpoints.subjectSchemas;
      const encoded = encodeURIComponent(subject);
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
      if (!subject || !version || !apiEndpoints.subjectSchemaVersion) return '';
      const template = apiEndpoints.subjectSchemaVersion;
      const encodedSubject = encodeURIComponent(subject);
      const encodedVersion = encodeURIComponent(String(version));
      let result = template;
      if (result.includes('__SUBJECT__')) {
        result = result.replace('__SUBJECT__', encodedSubject);
      } else if (result.includes('{subject}')) {
        result = result.replace('{subject}', encodedSubject);
      }
      if (result.includes('__VERSION__')) {
        result = result.replace('__VERSION__', encodedVersion);
      } else if (result.includes('{version}')) {
        result = result.replace('{version}', encodedVersion);
      }
      return result;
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

    function normalizeRegistryVersions(raw) {
      if (!Array.isArray(raw)) return [];
      const results = [];
      const seen = new Set();
      raw.forEach((value) => {
        if (value === null || value === undefined) return;
        const num =
          typeof value === 'number' && Number.isFinite(value)
            ? Math.trunc(value)
            : parseInt(String(value), 10);
        if (!Number.isNaN(num) && !seen.has(num)) {
          seen.add(num);
          results.push(num);
        }
      });
      results.sort((a, b) => a - b);
      return results;
    }

    function getLatestVersion(versions) {
      if (!Array.isArray(versions) || versions.length === 0) {
        return null;
      }
      return versions[versions.length - 1];
    }

    function normalizeDesiredVersion(desired, availableVersions) {
      if (desired === 'latest') {
        const latest = getLatestVersion(availableVersions);
        return latest !== null ? String(latest) : desired;
      }
      return desired;
    }

    function resolveDesiredVersion({
      selected,
      persisted,
      defaultToLatest = false,
      availableVersions = [],
    } = {}) {
      if (selected !== undefined && selected !== null && selected !== '') {
        return String(selected);
      }
      if (persisted !== undefined && persisted !== null && persisted !== '') {
        return String(persisted);
      }
      if (defaultToLatest) {
        const latest = getLatestVersion(availableVersions);
        if (latest !== null) {
          return String(latest);
        }
      }
      return '';
    }

    function normalizeVersionDetailEntry(detail) {
      if (!detail || typeof detail !== 'object') return null;
      const rawVersion =
        detail.version ?? detail.schema_version ?? detail.schemaVersion ?? detail.id;
      if (rawVersion === undefined || rawVersion === null || rawVersion === '') {
        return null;
      }
      const versionNumber = parseInt(String(rawVersion), 10);
      if (Number.isNaN(versionNumber)) return null;

      const normalized = {
        version: versionNumber,
        schemaId: null,
        schemaType: null,
        name: null,
      };

      const idCandidate = detail.schemaId ?? detail.schema_id ?? detail.id;
      if (idCandidate !== undefined && idCandidate !== null && idCandidate !== '') {
        normalized.schemaId = idCandidate;
      }

      const typeCandidate = detail.schemaType ?? detail.schema_type;
      if (typeof typeCandidate === 'string' && typeCandidate.trim()) {
        normalized.schemaType = typeCandidate;
      }

      const nameCandidate = detail.schemaName ?? detail.schema_name ?? detail.name;
      if (typeof nameCandidate === 'string' && nameCandidate.trim()) {
        normalized.name = nameCandidate.trim();
      }

      return normalized;
    }

    function mergeRegistryVersionDetails(base, updates) {
      const map = new Map();
      const register = (entry) => {
        const normalized = normalizeVersionDetailEntry(entry);
        if (!normalized) return;
        const key = normalized.version;
        const existing = map.get(key);
        if (!existing) {
          map.set(key, { ...normalized });
          return;
        }
        if (!existing.name && normalized.name) {
          existing.name = normalized.name;
        }
        if (normalized.schemaId !== undefined && normalized.schemaId !== null) {
          existing.schemaId = normalized.schemaId;
        }
        if (normalized.schemaType) {
          existing.schemaType = normalized.schemaType;
        }
      };

      (Array.isArray(base) ? base : []).forEach(register);
      (Array.isArray(updates) ? updates : []).forEach(register);

      const merged = Array.from(map.values());
      merged.sort((a, b) => a.version - b.version);
      return merged;
    }

    function normalizeRegistryVersionDetails(raw, fallbackVersions = []) {
      let entries = [];
      if (Array.isArray(raw)) {
        entries = raw.slice();
      } else if (raw && typeof raw === 'object') {
        entries = Object.values(raw);
      }

      const merged = mergeRegistryVersionDetails([], entries);
      const fallback = Array.isArray(fallbackVersions)
        ? fallbackVersions.map((version) => ({ version }))
        : [];
      return mergeRegistryVersionDetails(merged, fallback);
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

    async function resolveSubjectVersionForSchemaId(schemaId, options = {}) {
      const normalizedId = normalizeSchemaIdValue(schemaId);
      if (!normalizedId) {
        return { ok: false, reason: 'missing-schema-id' };
      }

      const subjectsToCheck = [];
      const seen = new Set();

      const enqueueSubject = (subject) => {
        if (typeof subject !== 'string') return;
        const trimmed = subject.trim();
        if (!trimmed || seen.has(trimmed)) return;
        seen.add(trimmed);
        subjectsToCheck.push(trimmed);
      };

      const hint =
        typeof options.subjectHint === 'string' && options.subjectHint.trim()
          ? options.subjectHint.trim()
          : '';
      if (hint) {
        enqueueSubject(hint);
      }

      const selectedSubject =
        typeof safeRegistryState.selectedSubject === 'string' &&
        safeRegistryState.selectedSubject.trim()
          ? safeRegistryState.selectedSubject.trim()
          : '';
      if (selectedSubject) {
        enqueueSubject(selectedSubject);
      }

      if (registrySubjectSelect) {
        Array.from(registrySubjectSelect.options || []).forEach((opt) => {
          if (!opt || typeof opt.value !== 'string') return;
          const value = opt.value.trim();
          if (!value) return;
          if (opt.disabled && value !== hint && value !== selectedSubject) {
            return;
          }
          enqueueSubject(value);
        });
      }

      if (
        safeRegistryState.topicSubjectsByTopic instanceof Map &&
        safeRegistryState.topicSubjectsByTopic.size > 0
      ) {
        safeRegistryState.topicSubjectsByTopic.forEach((records) => {
          const entries = Array.isArray(records) ? records : [];
          entries.forEach((entry) => {
            if (entry && typeof entry.subject === 'string') {
              enqueueSubject(entry.subject);
            }
          });
        });
      }

      if (
        safeRegistryState.topicCandidatesBySubject instanceof Map &&
        safeRegistryState.topicCandidatesBySubject.size > 0
      ) {
        safeRegistryState.topicCandidatesBySubject.forEach((_, subject) => {
          enqueueSubject(subject);
        });
      }

      if (subjectsToCheck.length === 0) {
        return { ok: false, reason: 'no-subjects-available' };
      }

      for (const subject of subjectsToCheck) {
        let details = null;
        let versions = [];

        if (subject === selectedSubject) {
          const cachedDetails = safeRegistryState.versionDetails;
          if (Array.isArray(cachedDetails) && cachedDetails.length > 0) {
            details = cachedDetails.slice();
            versions = Array.isArray(safeRegistryState.availableVersions)
              ? safeRegistryState.availableVersions.slice()
              : [];
          }
        }

        if (!details) {
          const metadata = await fetchRegistrySubjectVersions(subject);
          if (!metadata || !metadata.ok) {
            continue;
          }
          details = Array.isArray(metadata.details) ? metadata.details.slice() : [];
          versions = Array.isArray(metadata.versions) ? metadata.versions.slice() : [];
        }

        const match = findVersionDetailBySchemaId(details, normalizedId);
        if (match) {
          return {
            ok: true,
            subject,
            detail: { ...match },
            versions,
          };
        }
      }

      return { ok: false, reason: 'schema-id-not-found' };
    }

    function ensureSelectHasOption(selectEl, value) {
      if (!selectEl || !value) {
        return;
      }
      const options = Array.from(selectEl.options || []);
      if (options.some((opt) => opt.value === value)) {
        return;
      }
      const option = document.createElement('option');
      option.value = value;
      option.textContent = value;
      selectEl.appendChild(option);
    }

    function populateRegistrySchemaSelectWithVersions(
      versions,
      { selected, defaultToLatest = false, details } = {}
    ) {
      if (!registrySchemaSelect) return;
      const normalizedFromVersions = normalizeRegistryVersions(versions);
      const normalizedDetailEntries = normalizeRegistryVersionDetails(details, []);
      const detailVersionNumbers = normalizeRegistryVersions(
        normalizedDetailEntries
          .map((entry) => (entry && typeof entry.version === 'number' ? entry.version : null))
          .filter((value) => typeof value === 'number' && Number.isFinite(value))
      );
      let normalized = normalizedFromVersions;
      if (!normalized.length && detailVersionNumbers.length) {
        normalized = detailVersionNumbers;
      }
      safeRegistryState.availableVersions = normalized.slice();

      let finalDetails = [];
      if (normalized.length > 0) {
        const incomingDetails = normalizeRegistryVersionDetails(
          normalizedDetailEntries,
          normalized
        );
        const merged = mergeRegistryVersionDetails(
          safeRegistryState.versionDetails,
          incomingDetails
        );
        const fallbackDetails = normalized.map((versionNumber) => ({
          version: versionNumber,
        }));
        finalDetails = mergeRegistryVersionDetails(merged, fallbackDetails).filter((detail) =>
          normalized.includes(detail.version)
        );
      }
      safeRegistryState.versionDetails = finalDetails;

      registrySchemaSelect.innerHTML = '';
      const placeholder = document.createElement('option');
      placeholder.value = '';
      placeholder.disabled = true;
      placeholder.textContent = normalized.length > 0 ? 'Select schema…' : 'No schemas available';
      placeholder.selected = true;
      registrySchemaSelect.appendChild(placeholder);

      if (normalized.length === 0) {
        registrySchemaSelect.disabled = true;
        safeRegistryState.selectedVersion = '';
        return;
      }

      const detailMap = new Map();
      safeRegistryState.versionDetails.forEach((detail) => {
        detailMap.set(String(detail.version), detail);
      });

      const latestVersion = normalized.length > 0 ? normalized[normalized.length - 1] : null;

      normalized.forEach((versionNumber) => {
        const key = String(versionNumber);
        const detail = detailMap.get(key);
        const opt = document.createElement('option');
        opt.value = key;
        const schemaName = detail?.name ? detail.name : '';
        opt.textContent = schemaName ? `${schemaName} (v${versionNumber})` : `v${versionNumber}`;
        if (schemaName) opt.dataset.schemaName = schemaName;
        if (detail && detail.schemaId !== undefined && detail.schemaId !== null) {
          opt.dataset.schemaId = String(detail.schemaId);
        }
        if (detail?.schemaType) {
          opt.dataset.schemaType = String(detail.schemaType);
        }
        registrySchemaSelect.appendChild(opt);
      });

      const allowManualSchemaSelection = isKafkaProducer || isRegistryViewer;
      registrySchemaSelect.disabled = !allowManualSchemaSelection;
      if (registrySchemaSelect.disabled) {
        registrySchemaSelect.setAttribute('aria-disabled', 'true');
      } else {
        removeAttributeIfPossible(registrySchemaSelect, 'aria-disabled');
      }

      renderSubjectSchemaSummary({
        status: 'ready',
        versions: normalized,
        details: safeRegistryState.versionDetails,
      });

      const desired = (() => {
        if (selected !== undefined && selected !== null) {
          return String(selected);
        }
        if (safeRegistryState.selectedVersion) {
          return safeRegistryState.selectedVersion;
        }
        if (defaultToLatest && latestVersion !== null && latestVersion !== undefined) {
          return String(latestVersion);
        }
        return '';
      })();

      const normalizedDesired =
        desired === 'latest' && latestVersion !== null ? String(latestVersion) : desired;
      const options = Array.from(registrySchemaSelect.options);
      if (normalizedDesired && options.some((opt) => opt.value === normalizedDesired)) {
        placeholder.selected = false;
        registrySchemaSelect.value = normalizedDesired;
        safeRegistryState.selectedVersion = normalizedDesired;
      } else {
        safeRegistryState.selectedVersion = '';
      }
    }

    function setRegistrySchemaSelectValue(value) {
      if (!registrySchemaSelect) return;
      const desired = value === undefined || value === null ? '' : String(value);
      const latestVersion =
        safeRegistryState.availableVersions.length > 0
          ? safeRegistryState.availableVersions[safeRegistryState.availableVersions.length - 1]
          : null;
      const normalizedDesired =
        desired === 'latest' && latestVersion !== null ? String(latestVersion) : desired;
      const options = Array.from(registrySchemaSelect.options || []);
      if (normalizedDesired && options.some((opt) => opt.value === normalizedDesired)) {
        options.forEach((opt) => {
          opt.selected = opt.value === normalizedDesired;
        });
        registrySchemaSelect.value = normalizedDesired;
        safeRegistryState.selectedVersion = normalizedDesired;
      }
    }

    async function fetchRegistrySubjectVersions(subject) {
      if (!subject) {
        return {
          ok: false,
          versions: [],
          details: [],
          error: 'Select a subject to list versions.',
        };
      }
      if (!hasRegistrySession()) {
        return {
          ok: false,
          versions: [],
          details: [],
          error: 'Connect to the Schema Registry before listing versions.',
        };
      }
      let endpointBase = '';
      if (isKafkaProducer && apiEndpoints.subjectSchemas) {
        endpointBase = buildSubjectSchemasEndpoint(subject);
      }
      if (!endpointBase) {
        endpointBase = buildSubjectVersionsEndpoint(subject);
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
      try {
        const res = await fetch(endpoint, {
          headers: { Accept: 'application/json' },
        });
        let data = null;
        try {
          data = await res.json();
        } catch (err) {
          console.error('Failed to parse schema versions response:', err);
          setStatus('Invalid response while listing schema versions.', 'err');
          return { ok: false, versions: [], details: [], error: err };
        }

        if (!res.ok) {
          const message =
            data && typeof data === 'object' && data.error
              ? data.error
              : `Failed to list schema metadata for “${subject}”.`;
          setStatus(message, 'err');
          return { ok: false, versions: [], details: [], error: message };
        }

        let versions = normalizeRegistryVersions(data?.versions);
        const detailSource =
          data &&
          (data.version_details ??
            data.versionDetails ??
            data.version_metadata ??
            data.versionMetadata ??
            data.schemas);
        let details = normalizeRegistryVersionDetails(detailSource, versions);
        if (!versions.length && details.length) {
          const derivedVersions = normalizeRegistryVersions(
            details.map((entry) => (entry ? entry.version : null))
          );
          if (derivedVersions.length) {
            versions = derivedVersions;
            details = normalizeRegistryVersionDetails(details, versions);
          }
        }
        if (versions.length === 0 && details.length === 0) {
          setStatus(`No schemas available for “${subject}”.`, 'info');
        }
        return { ok: true, versions, details };
      } catch (err) {
        console.error('Failed to fetch schema versions:', err);
        setStatus(`Network error while fetching schema metadata for “${subject}”.`, 'err');
        return { ok: false, versions: [], details: [], error: err };
      }
    }

    async function ensureSubjectSchemaMetadata(subject, options = {}) {
      const normalizedSubject = typeof subject === 'string' && subject.trim() ? subject.trim() : '';
      if (!normalizedSubject) {
        return {
          ok: false,
          versions: [],
          details: [],
          error: 'Provide a schema subject to load metadata.',
        };
      }
      const selectedSubject =
        typeof safeRegistryState.selectedSubject === 'string'
          ? safeRegistryState.selectedSubject.trim()
          : '';
      const versionDetails = Array.isArray(safeRegistryState.versionDetails)
        ? safeRegistryState.versionDetails
        : [];
      const hasSchemaMetadata = versionDetails.some((detail) =>
        Boolean(detail && normalizeSchemaIdValue(detail.schemaId ?? detail.schema_id ?? detail.id))
      );
      if (normalizedSubject === selectedSubject && versionDetails.length > 0 && hasSchemaMetadata) {
        return {
          ok: true,
          versions: safeRegistryState.availableVersions.slice(),
          details: versionDetails.slice(),
        };
      }

      const result = await fetchRegistrySubjectVersions(normalizedSubject);
      if (!result || !result.ok) {
        return (
          result || {
            ok: false,
            versions: [],
            details: [],
            error: 'Failed to fetch schema metadata.',
          }
        );
      }

      const updateSelect = options && options.updateSelect !== false;
      safeRegistryState.selectedSubject = normalizedSubject;
      if (updateSelect && registrySubjectSelect) {
        ensureSelectHasOption(registrySubjectSelect, normalizedSubject);
        populateRegistrySchemaSelectWithVersions(result.versions, {
          details: result.details,
        });
      } else {
        const normalizedVersions = normalizeRegistryVersions(result.versions);
        const normalizedDetails = normalizeRegistryVersionDetails(
          result.details,
          normalizedVersions
        );
        safeRegistryState.availableVersions = normalizedVersions;
        safeRegistryState.versionDetails = mergeRegistryVersionDetails([], normalizedDetails);
      }

      return {
        ok: true,
        versions: safeRegistryState.availableVersions.slice(),
        details: safeRegistryState.versionDetails.slice(),
      };
    }

    function resetRegistrySchemaSelect(placeholderText) {
      if (!registrySchemaSelect) return;
      safeRegistryState.availableVersions = [];
      safeRegistryState.selectedVersion = '';
      safeRegistryState.versionDetails = [];
      const resolvedPlaceholder =
        placeholderText || (hasRegistrySession() ? 'Select schema…' : 'Connect to load schema…');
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
      safeRegistryState.selectedVersion = '';
      safeRegistryState.availableVersions = [];
      safeRegistryState.versionDetails = [];
      safeRegistryState.subjectByTopic = new Map();
      safeRegistryState.topicCandidatesBySubject = new Map();
      safeRegistryState.topicStrategies = new Map();
      safeRegistryState.availableTopics = [];
      safeRegistryState.topicPartitions = new Map();
      safeRegistryState.partitionBySubject = new Map();
      safeRegistryState.keySubjects = new Set();
      safeRegistryState.genericTopics = new Set();
      safeRegistryState.valueSubjects = [];
      safeRegistryState.keySubjectList = [];
      safeRegistryState.droppedSubjectList = [];
      safeRegistryState.topicDetailsByTopic = new Map();
      safeRegistryState.subjectFilterText = '';
      safeRegistryState.topicBundleLoadedAt = 0;
      safeRegistryState.registryIdentifier = '';
      safeRegistryState.droppedSubjects = new Map();
      if (registrySubjectFilterInput) {
        registrySubjectFilterInput.value = '';
      }
      populateRegistrySubjects([]);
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

      const candidateMap =
        safeRegistryState.topicCandidatesBySubject instanceof Map
          ? safeRegistryState.topicCandidatesBySubject
          : new Map();
      normalisedRecords.forEach((record) => {
        candidateMap.set(record.subject, record.candidates);
      });
      safeRegistryState.topicCandidatesBySubject = candidateMap;

      if (safeRegistryState.topicSubjectsByTopic instanceof Map) {
        safeRegistryState.topicSubjectsByTopic.set(topic, normalisedRecords);
      } else {
        safeRegistryState.topicSubjectsByTopic = new Map([[topic, normalisedRecords]]);
      }

      if (safeRegistryState.topicMetadataByTopic instanceof Map) {
        safeRegistryState.topicMetadataByTopic.set(topic, {
          subjects: normalisedRecords,
          payload,
        });
      } else {
        safeRegistryState.topicMetadataByTopic = new Map([
          [topic, { subjects: normalisedRecords, payload }],
        ]);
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
      if (safeRegistryState.topicMetadataByTopic instanceof Map) {
        const cached = safeRegistryState.topicMetadataByTopic.get(topicKey);
        if (cached && typeof cached === 'object') {
          const cachedSubjects = Array.isArray(cached.subjects) ? cached.subjects : [];
          const cachedPayloadBase =
            cached && typeof cached.payload === 'object' && cached.payload !== null
              ? cached.payload
              : {};
          const cachedPayload = {
            ...cachedPayloadBase,
            topic: cachedPayloadBase.topic || topicKey,
            subjects: Array.isArray(cachedPayloadBase.subjects)
              ? cachedPayloadBase.subjects
              : cachedSubjects,
          };
          const applied = applyConsumerTopicMetadata(cachedPayload);
          return {
            ok: true,
            subject: applied.primarySubject || '',
            records: applied.records,
            topic: applied.topic,
          };
        }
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

    function storeRegistryTopicsFromResponse(payload, options = {}) {
      if (!usesKafkaWorkflow) return;

      const { cache = true } = options || {};
      const previousBundleLoadedAt = Number.isFinite(safeRegistryState.topicBundleLoadedAt)
        ? safeRegistryState.topicBundleLoadedAt
        : 0;

      const subjectSetByTopic = new Map();
      const previousDetails =
        safeRegistryState.topicDetailsByTopic instanceof Map
          ? safeRegistryState.topicDetailsByTopic
          : null;
      const topicCandidateMap = new Map();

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

      const topicStrategiesSource =
        payload && typeof payload === 'object'
          ? payload.topic_strategies || payload.topicStrategies
          : null;
      const topicStrategyMap = new Map();
      if (topicStrategiesSource && typeof topicStrategiesSource === 'object') {
        Object.entries(topicStrategiesSource).forEach(([topic, strategies]) => {
          if (typeof topic !== 'string') return;
          const topicKey = topic.trim();
          if (!topicKey) return;
          const subjectStrategyMap = new Map();
          if (strategies && typeof strategies === 'object') {
            Object.entries(strategies).forEach(([subject, strategy]) => {
              if (typeof subject !== 'string') return;
              const subjectKey = subject.trim();
              if (!subjectKey) return;
              const strategyValue =
                typeof strategy === 'string'
                  ? strategy.trim()
                  : strategy != null
                    ? String(strategy).trim()
                    : '';
              subjectStrategyMap.set(subjectKey, strategyValue);
              addSubjectToTopic(topicKey, subjectKey);
            });
          }
          if (subjectStrategyMap.size > 0) {
            topicStrategyMap.set(topicKey, subjectStrategyMap);
          }
        });
      }
      safeRegistryState.topicStrategies = topicStrategyMap;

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
          const normalized = Array.isArray(entries)
            ? entries
                .map((entry) => {
                  if (!entry || typeof entry !== 'object') return null;
                  const topicValue =
                    typeof entry.topic === 'string'
                      ? entry.topic.trim()
                      : typeof entry.topic === 'number'
                        ? String(entry.topic)
                        : '';
                  if (!topicValue) return null;
                  const strategyValue =
                    typeof entry.strategy === 'string' ? entry.strategy.trim() : '';
                  addSubjectToTopic(topicValue, subjectKey);
                  return { topic: topicValue, strategy: strategyValue };
                })
                .filter((entry) => entry?.topic)
            : [];
          if (normalized.length > 0) {
            topicCandidateMap.set(subjectKey, normalized);
          }
        });
      }

      safeRegistryState.topicCandidatesBySubject = topicCandidateMap;
      safeRegistryState.topicSubjectsByTopic = topicSubjectsByTopic;
      if (!(safeRegistryState.topicMetadataByTopic instanceof Map)) {
        safeRegistryState.topicMetadataByTopic = new Map();
      }
      topicSubjectsByTopic.forEach((records, topicKey) => {
        safeRegistryState.topicMetadataByTopic.set(topicKey, {
          subjects: records,
          payload,
        });
      });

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

      const partitionBySubject = new Map();
      subjectSetByTopic.forEach((subjectSet, topicKey) => {
        const partitionCount = partitionsMap.get(topicKey);
        if (partitionCount === undefined) {
          return;
        }
        if (subjectSet instanceof Set) {
          subjectSet.forEach((subject) => {
            partitionBySubject.set(subject, partitionCount);
          });
        }
      });
      safeRegistryState.partitionBySubject = partitionBySubject;

      const keySubjectsSource =
        payload && typeof payload === 'object' ? payload.key_subjects || payload.keySubjects : null;
      const keySubjectSet = new Set();
      if (Array.isArray(keySubjectsSource)) {
        keySubjectsSource.forEach((entry) => {
          if (typeof entry !== 'string') return;
          const subjectKey = entry.trim();
          if (subjectKey) keySubjectSet.add(subjectKey);
        });
      }
      safeRegistryState.keySubjects = keySubjectSet;

      const valueSubjectsSource =
        payload && typeof payload === 'object'
          ? payload.value_subjects || payload.valueSubjects
          : null;
      if (Array.isArray(valueSubjectsSource)) {
        safeRegistryState.valueSubjects = valueSubjectsSource
          .map((entry) => (typeof entry === 'string' ? entry.trim() : ''))
          .filter((entry) => entry.length > 0);
      } else {
        safeRegistryState.valueSubjects = [];
      }

      const genericTopicsSource =
        payload && typeof payload === 'object'
          ? payload.generic_topics || payload.genericTopics
          : null;
      const genericTopicSet = new Set();
      if (Array.isArray(genericTopicsSource)) {
        genericTopicsSource.forEach((entry) => {
          if (typeof entry !== 'string') return;
          const topicKey = entry.trim();
          if (topicKey) genericTopicSet.add(topicKey);
        });
      }
      safeRegistryState.genericTopics = genericTopicSet;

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
        const topicKeySubjects = normalized.filter((subject) => keySubjectSet.has(subject));
        const detail = {
          subjects: normalized,
          keySubjects: topicKeySubjects,
          isGeneric: genericTopicSet.has(topic),
          hydrated: Boolean(previousDetail && previousDetail.hydrated),
        };
        topicDetailsMap.set(topic, detail);
      });
      safeRegistryState.topicDetailsByTopic = topicDetailsMap;

      const registryIdentifier =
        payload && typeof payload === 'object'
          ? payload.registry_identifier || payload.registryIdentifier || ''
          : '';
      safeRegistryState.registryIdentifier =
        typeof registryIdentifier === 'string' ? registryIdentifier.trim() : '';

      const droppedSource =
        payload && typeof payload === 'object'
          ? payload.dropped_subjects || payload.droppedSubjects
          : null;
      const droppedEntries = [];
      if (droppedSource && typeof droppedSource === 'object') {
        Object.entries(droppedSource).forEach(([subject, reason]) => {
          if (typeof subject !== 'string') return;
          const subjectKey = subject.trim();
          if (!subjectKey) return;
          const reasonText =
            typeof reason === 'string'
              ? reason.trim()
              : reason != null
                ? String(reason).trim()
                : '';
          droppedEntries.push([subjectKey, reasonText]);
        });
      }
      safeRegistryState.droppedSubjects = new Map(droppedEntries);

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
      topicCandidateMap.forEach((entries) => {
        entries.forEach((entry) => addTopicCandidate(entry.topic));
      });
      partitionsMap.forEach((_count, topic) => addTopicCandidate(topic));
      genericTopicSet.forEach((topic) => addTopicCandidate(topic));

      uniqueTopics.sort((a, b) => a.localeCompare(b));

      const normaliseStringArray = (candidate) =>
        Array.isArray(candidate)
          ? candidate
              .map((entry) =>
                typeof entry === 'string' ? entry.trim() : String(entry || '').trim()
              )
              .filter((entry) => entry.length > 0)
          : [];

      safeRegistryState.valueSubjects = normaliseStringArray(
        payload && typeof payload === 'object'
          ? payload.value_subjects || payload.valueSubjects
          : []
      );
      safeRegistryState.keySubjectList = normaliseStringArray(
        payload && typeof payload === 'object' ? payload.key_subjects || payload.keySubjects : []
      );
      safeRegistryState.genericSubjects = normaliseStringArray(
        payload && typeof payload === 'object'
          ? payload.generic_subjects || payload.genericSubjects
          : []
      );
      safeRegistryState.droppedSubjectList = normaliseStringArray(
        payload && typeof payload === 'object'
          ? payload.dropped_subjects || payload.droppedSubjects
          : []
      );

      safeRegistryState.availableTopics = uniqueTopics;
      populateKafkaTopicDatalist(uniqueTopics);
      if (isKafkaProducer) {
        applyKafkaTopicSuggestionForSubject(safeRegistryState.selectedSubject);
      } else if (isKafkaConsumer) {
        syncConsumerControls();
      }

      if (droppedEntries.length > 0) {
        const reasonLabels = {
          'no-candidates': 'no topic candidates',
          'no-partitions': 'topic has no partitions',
          'unavailable-topic': 'topic unavailable',
        };
        const describeReason = (code) => {
          if (!code) return 'reason unknown';
          const normalized = String(code).toLowerCase();
          if (reasonLabels[normalized]) {
            return reasonLabels[normalized];
          }
          return code;
        };

        const previewEntries = droppedEntries.slice(0, 3).map(([subjectKey, reason]) => {
          const reasonLabel = describeReason(reason);
          return reasonLabel ? `“${subjectKey}” (${reasonLabel})` : `“${subjectKey}”`;
        });
        const previewSuffix = droppedEntries.length > 3 ? ', …' : '';
        const summaryMessage =
          droppedEntries.length === 1
            ? `Topic mapping skipped ${previewEntries[0]}.`
            : `Topic mapping skipped ${droppedEntries.length} subjects (${previewEntries.join(', ')}${previewSuffix}).`;

        if (typeof setStatus === 'function') {
          setStatus(summaryMessage, 'info');
        }

        if (typeof recordHttpDebugEntry === 'function') {
          const debugLines = droppedEntries.map(([subjectKey, reason]) => {
            const reasonLabel = describeReason(reason);
            return `${subjectKey}: ${reasonLabel || reason || 'unspecified'}`;
          });
          recordHttpDebugEntry({
            method: 'NOTE',
            url: apiEndpoints.topics || '/kafka-producer/api/topics',
            requestBody: null,
            requestContentType: '',
            responseBody: `TBDMK dropped subjects -> ${debugLines.join('; ')}`,
            responseContentType: 'text/plain',
            ok: true,
            status: null,
            statusText: '',
            timestamp: new Date(),
          });
        }
      }

      if (cache) {
        safeRegistryState.topicBundleLoadedAt = Date.now();
        safeRegistryState.cachedTopicBundle =
          payload && typeof payload === 'object' ? payload : null;
      } else {
        safeRegistryState.topicBundleLoadedAt = previousBundleLoadedAt || 0;
        safeRegistryState.cachedTopicBundle = null;
      }
    }

    function applyKafkaTopics(payload, options = {}) {
      if (!usesKafkaWorkflow) {
        return { ok: false, reason: 'unsupported' };
      }

      const { cache = false } = options || {};
      storeRegistryTopicsFromResponse(payload, { cache });
      return { ok: true, data: payload };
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

    async function refreshKafkaTopics({ resetTopics = false } = {}) {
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

      const bundle =
        safeRegistryState.cachedTopicBundle &&
        typeof safeRegistryState.cachedTopicBundle === 'object'
          ? safeRegistryState.cachedTopicBundle
          : null;

      if (bundle) {
        storeRegistryTopicsFromResponse(bundle);
        return { ok: true, data: bundle };
      }

      const catalogue = await fetchKafkaTopicCatalogue();
      if (catalogue?.ok) {
        storeRegistryTopicsFromResponse(catalogue.data, { cache: false });
        return { ok: true, data: catalogue.data };
      }

      if (catalogue) {
        return catalogue;
      }

      return { ok: false, reason: 'no-bundle' };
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
        const keySubjects = Array.isArray(payload.key_subjects || payload.keySubjects)
          ? (payload.key_subjects || payload.keySubjects)
              .map((entry) => (typeof entry === 'string' ? entry.trim() : ''))
              .filter((entry) => entry.length > 0)
          : [];
        const isGeneric = Boolean(payload.is_generic || payload.isGeneric);
        const detail = {
          topic: topicKey,
          subjects,
          keySubjects,
          strategies:
            payload && typeof payload.strategies === 'object' ? { ...payload.strategies } : {},
          partitionCount: payload.partition_count || payload.partitionCount || null,
          isGeneric,
          hydrated: true,
        };

        detailMap.set(topicKey, detail);
        safeRegistryState.topicDetailsByTopic = detailMap;

        if (!(safeRegistryState.keySubjects instanceof Set)) {
          safeRegistryState.keySubjects = new Set();
        }
        keySubjects.forEach((subjectKey) => {
          if (typeof subjectKey === 'string' && subjectKey.trim()) {
            safeRegistryState.keySubjects.add(subjectKey.trim());
          }
        });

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

      if (!topicKey) {
        if (!options.preserveList) {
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

      if (subjectList.length === 0) {
        const inverse =
          safeRegistryState.subjectByTopic instanceof Map ? safeRegistryState.subjectByTopic : null;
        if (inverse && inverse.has(topicKey)) {
          const entry = inverse.get(topicKey);
          if (entry instanceof Set) {
            subjectList = Array.from(entry);
          } else if (Array.isArray(entry)) {
            subjectList = entry.slice();
          } else if (typeof entry === 'string') {
            subjectList = [entry];
          }
        }
      }

      subjectList = subjectList
        .map((entry) => (typeof entry === 'string' ? entry.trim() : ''))
        .filter((entry) => entry.length > 0);

      const genericTopicSet =
        safeRegistryState.genericTopics instanceof Set
          ? safeRegistryState.genericTopics
          : new Set();
      const isGenericTopic = Boolean(detail?.isGeneric || genericTopicSet.has(topicKey));

      if (
        (isGenericTopic || subjectList.length === 0) &&
        Array.isArray(safeRegistryState.valueSubjects) &&
        safeRegistryState.valueSubjects.length > 0
      ) {
        subjectList = safeRegistryState.valueSubjects.slice();
      }

      if (subjectList.length === 0 && initialRegistrySubjects.length > 0) {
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

      populateRegistrySubjects(subjectList, {
        allowWhenInactive: true,
      });

      let targetSubject = '';
      if (options.autoSelect !== false && subjectList.length === 1) {
        [targetSubject] = subjectList;
      } else if (previousSubject && subjectList.includes(previousSubject)) {
        targetSubject = previousSubject;
      }

      if (registrySubjectSelect) {
        if (targetSubject) {
          const alreadySelected =
            registrySubjectSelect.value === targetSubject && previousSubject === targetSubject;
          registrySubjectSelect.value = targetSubject;
          safeRegistryState.selectedSubject = targetSubject;
          safeRegistryState.subjectManuallySelected = false;
          if (!alreadySelected) {
            const changeEvent = new Event('change', { bubbles: true });
            registrySubjectSelect.dispatchEvent(changeEvent);
          }
        } else {
          registrySubjectSelect.value = '';
        }
      }

      return detail;
    }

    async function hydrateSchemaVersionMetadata(subject, version) {
      const normalizedSubject = typeof subject === 'string' && subject.trim() ? subject.trim() : '';
      if (!normalizedSubject || !hasRegistrySession()) {
        return { ok: false, reason: 'missing-context' };
      }

      let targetVersion = version !== undefined && version !== null ? String(version) : '';
      if (!targetVersion) {
        targetVersion = safeRegistryState.selectedVersion || '';
      }
      if (!targetVersion) {
        return { ok: false, reason: 'missing-version' };
      }

      const available = Array.isArray(safeRegistryState.availableVersions)
        ? safeRegistryState.availableVersions.slice()
        : [];
      targetVersion = normalizeDesiredVersion(targetVersion, available);

      const numericVersion = Number.parseInt(String(targetVersion), 10);
      if (!Number.isFinite(numericVersion)) {
        return { ok: false, reason: 'invalid-version' };
      }

      const existingDetail = (() => {
        const details = Array.isArray(safeRegistryState.versionDetails)
          ? safeRegistryState.versionDetails
          : [];
        return details.find((entry) => entry?.version === numericVersion) || null;
      })();

      if (existingDetail && normalizeSchemaIdValue(existingDetail.schemaId ?? existingDetail.id)) {
        return { ok: true, detail: existingDetail };
      }

      const endpointBase = buildSubjectSchemaVersionEndpoint(normalizedSubject, numericVersion);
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
          console.error('Failed to parse subject version response JSON:', err);
          return { ok: false, error: err };
        }

        if (!res.ok) {
          const message =
            payload && typeof payload === 'object' && payload.error
              ? payload.error
              : 'Failed to load schema metadata.';
          console.error(message);
          return { ok: false, error: message };
        }

        const detail = buildVersionDetailFromMetadata(payload) || {
          version: numericVersion,
          schemaId: payload?.id ?? payload?.schema_id ?? null,
          schemaType: payload?.schema_type ?? null,
          name: payload?.metadata?.name ?? null,
        };

        const versions = available.includes(numericVersion)
          ? available
          : [...available, numericVersion].sort((a, b) => a - b);
        safeRegistryState.availableVersions = versions;
        safeRegistryState.versionDetails = mergeRegistryVersionDetails(
          safeRegistryState.versionDetails,
          [detail]
        );

        return { ok: true, detail, payload };
      } catch (err) {
        console.error('Failed to fetch schema version metadata:', err);
        return { ok: false, error: err };
      }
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
      if (usesKafkaWorkflow) {
        resetKafkaTopicSuggestions({ clearInput: true });
      }

      let topicCatalogueLoaded = false;

      if (usesKafkaWorkflow && apiEndpoints.topics) {
        setStatus('Fetching Kafka topics…', 'info');
        const topicCatalogue = await fetchKafkaTopicCatalogue({ propertiesText });
        if (topicCatalogue?.ok) {
          applyKafkaTopics(topicCatalogue.data, { cache: false });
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
        const subjects = Array.isArray(payload.subjects) ? payload.subjects : [];
        const bundlePayload = (() => {
          if (!payload || typeof payload !== 'object') return null;
          const direct = payload.topic_bundle ?? payload.topicBundle;
          return direct && typeof direct === 'object' ? direct : null;
        })();

        safeRegistryState.sessionId = session && typeof session.id === 'string' ? session.id : null;
        safeRegistryState.sessionMeta = session || null;

        if (usesKafkaWorkflow) {
          if (bundlePayload) {
            resetKafkaTopicSuggestions({ clearInput: false });
            storeRegistryTopicsFromResponse(bundlePayload, { cache: true });
          } else {
            safeRegistryState.topicBundleLoadedAt = 0;
            safeRegistryState.cachedTopicBundle = null;
            if (
              (!Array.isArray(safeRegistryState.availableTopics) ||
                safeRegistryState.availableTopics.length === 0) &&
              !topicCatalogueLoaded
            ) {
              resetKafkaTopicSuggestions({ clearInput: true });
            } else if (isKafkaConsumer) {
              syncConsumerControls();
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
      const candidates = Array.isArray(subjects) ? subjects : [];
      const unique = Array.from(
        new Set(
          candidates
            .filter((s) => typeof s === 'string')
            .map((s) => s.trim())
            .filter((s) => s.length > 0)
        )
      );
      unique.sort((a, b) => a.localeCompare(b));

      const sessionActive = hasRegistrySession();
      const allowWhenInactive = Boolean(options && options.allowWhenInactive);
      const showInactiveSubjects = !sessionActive && allowWhenInactive && unique.length > 0;

      registrySubjectSelect.innerHTML = '';
      const placeholder = document.createElement('option');
      placeholder.value = '';
      placeholder.disabled = true;
      placeholder.selected = true;
      if (!sessionActive) {
        placeholder.textContent = 'Connect to list subjects…';
      } else if (unique.length === 0) {
        placeholder.textContent = 'No subjects available';
      } else {
        placeholder.textContent = 'Select subject…';
      }
      registrySubjectSelect.appendChild(placeholder);

      let matched = '';
      if (sessionActive || showInactiveSubjects) {
        unique.forEach((subject) => {
          const opt = document.createElement('option');
          opt.value = subject;
          opt.textContent = subject;
          if (showInactiveSubjects) {
            opt.disabled = true;
          }
          registrySubjectSelect.appendChild(opt);
          if (!matched && subject === previous) {
            matched = subject;
          }
        });
      }

      if (matched) {
        placeholder.selected = false;
        registrySubjectSelect.value = matched;
      }

      const allowManualSelection = !isKafkaConsumer;
      const canSelect = sessionActive && unique.length > 0 && allowManualSelection;
      const shouldEnable = canSelect || showInactiveSubjects;
      registrySubjectSelect.disabled = !shouldEnable;
      if (registrySubjectSelect.disabled) {
        registrySubjectSelect.setAttribute('aria-disabled', 'true');
      } else if (showInactiveSubjects && !canSelect) {
        registrySubjectSelect.setAttribute('aria-disabled', 'true');
      } else {
        removeAttributeIfPossible(registrySubjectSelect, 'aria-disabled');
      }
      if (!sessionActive) {
        resetRegistrySchemaSelect();
        safeRegistryState.selectedSubject = '';
      } else if (unique.length === 0) {
        resetRegistrySchemaSelect('No schema available');
        safeRegistryState.selectedSubject = '';
      } else if (matched) {
        safeRegistryState.selectedSubject = matched;
      } else {
        safeRegistryState.selectedSubject = '';
      }

      applySubjectFilter(safeRegistryState.subjectFilterText || '');

      if (!sessionActive || !safeRegistryState.selectedSubject) {
        renderSubjectSchemaSummary({
          subject: safeRegistryState.selectedSubject || '',
          status: 'idle',
        });
      }

      if (usesKafkaWorkflow) {
        if (!sessionActive || unique.length === 0) {
          resetKafkaTopicSuggestions({ clearInput: true });
          if (isKafkaProducer) {
            applyKafkaTopicSuggestionForSubject('');
          } else if (isKafkaConsumer) {
            syncConsumerControls();
          }
        } else {
          if (
            !safeRegistryState.topicBundleLoadedAt &&
            safeRegistryState.cachedTopicBundle &&
            typeof safeRegistryState.cachedTopicBundle === 'object'
          ) {
            storeRegistryTopicsFromResponse(safeRegistryState.cachedTopicBundle);
          }

          if (isKafkaProducer) {
            applyKafkaTopicSuggestionForSubject(safeRegistryState.selectedSubject);
          } else if (isKafkaConsumer) {
            syncConsumerControls();
          }
        }
      }
    }

    async function refreshRegistrySubjects() {
      if (!usesRegistryIntegration || !apiEndpoints.subjects || !hasRegistrySession()) {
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
      const rawVersion = metadata.version ?? metadata.schema_version ?? metadata.schemaVersion;
      if (rawVersion === undefined || rawVersion === null || rawVersion === '') {
        return null;
      }
      const versionNumber = parseInt(String(rawVersion), 10);
      if (Number.isNaN(versionNumber)) return null;

      const detail = { version: versionNumber };

      const idCandidate = metadata.schema_id ?? metadata.schemaId ?? metadata.id;
      if (idCandidate !== undefined && idCandidate !== null && idCandidate !== '') {
        detail.schemaId = idCandidate;
      }

      const typeCandidate = metadata.schema_type ?? metadata.schemaType;
      if (typeof typeCandidate === 'string' && typeCandidate.trim()) {
        detail.schemaType = typeCandidate;
      }

      const nameCandidate = metadata.name;
      if (typeof nameCandidate === 'string' && nameCandidate.trim()) {
        detail.name = nameCandidate.trim();
      }

      return detail;
    }

    function updateRegistrySchemaSelect(loadData, requestedVersion) {
      if (!registrySchemaSelect) return;
      const metadata = loadData && typeof loadData.metadata === 'object' ? loadData.metadata : {};
      updateSchemaMetadataDisplay(metadata);

      const resolvedRaw =
        metadata && metadata.version !== undefined
          ? metadata.version
          : metadata && metadata.schema_version !== undefined
            ? metadata.schema_version
            : null;
      const resolvedVersion =
        resolvedRaw !== undefined && resolvedRaw !== null && resolvedRaw !== ''
          ? String(resolvedRaw)
          : '';

      const detailFromMetadata = buildVersionDetailFromMetadata(metadata);

      if (resolvedVersion) {
        const current = safeRegistryState.availableVersions.slice();
        const asNumber = Number.parseInt(resolvedVersion, 10);
        const detailUpdates = detailFromMetadata ? [detailFromMetadata] : [];
        if (!Number.isNaN(asNumber) && !current.includes(asNumber)) {
          current.push(asNumber);
          current.sort((a, b) => a - b);
          populateRegistrySchemaSelectWithVersions(current, {
            selected: resolvedVersion,
            details: detailUpdates,
          });
          return;
        }
        if (detailUpdates.length > 0) {
          populateRegistrySchemaSelectWithVersions(current, {
            selected: resolvedVersion,
            details: detailUpdates,
          });
          return;
        }
        setRegistrySchemaSelectValue(resolvedVersion);
        return;
      }

      if (requestedVersion) {
        const desired = String(requestedVersion);
        const latestVersion =
          safeRegistryState.availableVersions.length > 0
            ? safeRegistryState.availableVersions[safeRegistryState.availableVersions.length - 1]
            : null;
        const normalizedDesired =
          desired === 'latest' && latestVersion !== null ? String(latestVersion) : desired;
        if (detailFromMetadata) {
          populateRegistrySchemaSelectWithVersions(safeRegistryState.availableVersions.slice(), {
            selected: normalizedDesired,
            details: [detailFromMetadata],
          });
          return;
        }
        if (
          normalizedDesired &&
          Array.from(registrySchemaSelect.options).some((opt) => opt.value === normalizedDesired)
        ) {
          setRegistrySchemaSelectValue(normalizedDesired);
          return;
        }
        return;
      }

      if (detailFromMetadata) {
        populateRegistrySchemaSelectWithVersions(safeRegistryState.availableVersions.slice(), {
          details: [detailFromMetadata],
        });
      }
    }

    async function loadRegistrySubject(subject, version) {
      if (!subject) {
        clearUI();
        if (!CURRENT?.kind) {
          setStatus('Select a subject to load its schema.', 'info');
        }
        resetRegistrySchemaSelect();
        safeRegistryState.selectedSubject = '';
        return { ok: false };
      }

      if (!hasRegistrySession()) {
        setStatus('Connect to the Schema Registry before selecting a subject.', 'err');
        resetRegistrySchemaSelect();
        return { ok: false };
      }

      const requestedVersion =
        version !== undefined && version !== null
          ? String(version)
          : safeRegistryState.selectedVersion || '';
      if (requestedVersion) {
        safeRegistryState.selectedVersion = requestedVersion;
      }

      if (isKafkaProducer && apiEndpoints.subjectSchemaVersion) {
        await hydrateSchemaVersionMetadata(subject, requestedVersion);
      }

      clearUI();
      if (registrySchemaSelect) {
        registrySchemaSelect.disabled = true;
      }
      const versionLabel = requestedVersion
        ? requestedVersion === 'latest'
          ? ' (latest version)'
          : ` (version ${requestedVersion})`
        : '';
      setStatus(`Loading schema for “${subject}”${versionLabel}…`, 'info');
      try {
        const payload = {
          subject,
          session: safeRegistryState.sessionId,
        };
        if (requestedVersion) {
          payload.version = requestedVersion;
        }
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
        updateRegistrySchemaSelect(outcome.data, requestedVersion);
        safeRegistryState.selectedSubject = subject;
        return outcome;
      } catch (err) {
        console.error(`Failed to load registry subject ${subject}:`, err);
        setStatus(`Network error while loading subject “${subject}”.`, 'err');
        if (!safeRegistryState.availableVersions.length) {
          resetRegistrySchemaSelect();
        }
        return { ok: false, error: err };
      } finally {
        if (registrySchemaSelect) {
          registrySchemaSelect.disabled = false;
          if (safeRegistryState.selectedVersion) {
            setRegistrySchemaSelectValue(safeRegistryState.selectedVersion);
          }
        }
      }
    }

    function initializeRegistryIntegration() {
      if (!usesRegistryIntegration) return;

      resetRegistrySchemaSelect();
      populateRegistrySubjects([]);
      if (!hasRegistrySession() && initialRegistrySubjects.length > 0) {
        populateRegistrySubjects(initialRegistrySubjects, {
          allowWhenInactive: true,
        });
      }
      ensureRegistrySubjectFilter();
      renderSubjectSchemaSummary({ status: 'idle' });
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

      if (registrySubjectSelect && (isKafkaProducer || isRegistryViewer || isKafkaConsumer)) {
        registrySubjectSelect.addEventListener('change', async (event) => {
          const previousSubject =
            typeof safeRegistryState.selectedSubject === 'string'
              ? safeRegistryState.selectedSubject.trim()
              : '';
          const subject = event.target?.value ? event.target.value.trim() : '';
          safeRegistryState.selectedSubject = subject;
          safeRegistryState.selectedVersion = '';
          safeRegistryState.subjectManuallySelected = Boolean(subject);
          if (isKafkaProducer) {
            if (subject !== previousSubject) {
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
            applyKafkaTopicSuggestionForSubject(subject);
          }
          if (isKafkaConsumer && subject && consumerState) {
            consumerState.partitionManuallySelected = false;
          }
          if (!subject) {
            clearUI();
            resetRegistrySchemaSelect();
            if (!CURRENT?.kind && hasRegistrySession()) {
              setStatus('Select a subject to load its schema.', 'info');
            }
            renderSubjectSchemaSummary({ subject: '', status: 'idle' });
            return;
          }

          clearUI();
          resetRegistrySchemaSelect('Loading schema versions…');
          setStatus(`Loading schema versions for “${subject}”…`, 'info');
          renderSubjectSchemaSummary({ subject, status: 'loading' });

          const result = await fetchRegistrySubjectVersions(subject);
          if (!result || !result.ok) {
            const errorMessage =
              (result && typeof result.error === 'string' && result.error.trim()
                ? result.error.trim()
                : '') || `Failed to load schemas for “${subject}”.`;
            renderSubjectSchemaSummary({ subject, status: 'error', message: errorMessage });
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

          let selectedVersion = registrySchemaSelect.value || '';
          const latestVersion =
            result.versions.length > 0 ? result.versions[result.versions.length - 1] : undefined;
          if (!selectedVersion && latestVersion !== undefined) {
            selectedVersion = String(latestVersion);
          }
          if (selectedVersion === 'latest' && latestVersion !== undefined) {
            selectedVersion = String(latestVersion);
          }
          if (!selectedVersion) {
            return;
          }

          safeRegistryState.selectedVersion = selectedVersion;
          await loadRegistrySubject(subject, selectedVersion);
        });
      }

      if (registrySchemaSelect && (isKafkaProducer || isRegistryViewer)) {
        registrySchemaSelect.addEventListener('change', async (event) => {
          const versionValue = event.target?.value ? event.target.value : '';
          if (!versionValue) {
            return;
          }
          if (!safeRegistryState.selectedSubject) {
            setStatus('Select a subject to load its schema.', 'err');
            return;
          }
          if (
            versionValue === safeRegistryState.selectedVersion &&
            CURRENT?.metadata &&
            CURRENT.metadata.version !== undefined
          ) {
            const currentVersion = String(CURRENT.metadata.version);
            if (currentVersion === versionValue) {
              return;
            }
          }
          safeRegistryState.selectedVersion = versionValue;
          await loadRegistrySubject(safeRegistryState.selectedSubject, versionValue);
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
      ensureSubjectSchemaMetadata,
      findVersionForSchemaId,
      resolveSubjectVersionForSchemaId,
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
