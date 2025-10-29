(function registerSubjectsPaneModule(root) {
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
  const namespace = 'StreamWeaverSubjectsPane';
  const noop = () => {};
  const identity = (value) => value;
  const asyncNoop = async () => ({ ok: false });

  function createSubjectsPane(options = {}) {
    const {
      safeRegistryState = {},
      apiEndpoints = {},
      flags = {},
      elements = {},
      helpers = {},
    } = options;

    const {
      usesKafkaWorkflow = false,
      isKafkaProducer = false,
      isKafkaConsumer = false,
      isRegistryViewer = false,
    } = flags;

    const { registrySubjectSelect = null, registrySchemaSelect = null } = elements;

    const {
      setStatus = noop,
      clearUI = noop,
      removeAttributeIfPossible = noop,
      buildUrlWithParams = identity,
      recordHttpDebugEntry = null,
      resetKafkaTopicSuggestions = noop,
      syncConsumerControls = noop,
      handleLoadResponse = asyncNoop,
    } = helpers;

    const parseSubjectId = (candidate) => {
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
      if (typeof candidate === 'object' && candidate) {
        if (Object.prototype.hasOwnProperty.call(candidate, 'subject_id')) {
          return parseSubjectId(candidate.subject_id);
        }
        if (Object.prototype.hasOwnProperty.call(candidate, 'subjectId')) {
          return parseSubjectId(candidate.subjectId);
        }
      }
      return null;
    };

    const parseSchemaId = (candidate) => {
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
      if (typeof candidate === 'object' && candidate) {
        if (Object.prototype.hasOwnProperty.call(candidate, 'schema_id')) {
          return parseSchemaId(candidate.schema_id);
        }
        if (Object.prototype.hasOwnProperty.call(candidate, 'schemaId')) {
          return parseSchemaId(candidate.schemaId);
        }
        if (Object.prototype.hasOwnProperty.call(candidate, 'id')) {
          return parseSchemaId(candidate.id);
        }
      }
      return null;
    };

    const setSchemaSelectDisabled = (disabled) => {
      if (!registrySchemaSelect) {
        return;
      }
      registrySchemaSelect.disabled = disabled;
      if (disabled) {
        registrySchemaSelect.setAttribute('aria-disabled', 'true');
      } else {
        removeAttributeIfPossible(registrySchemaSelect, 'aria-disabled');
      }
    };

    const populateRegistrySubjects = (subjects, options = {}) => {
      if (!registrySubjectSelect) {
        return;
      }

      const subjectList = subjects ?? [];

      registrySubjectSelect.innerHTML = '';
      const placeholder = document.createElement('option');
      placeholder.value = '';
      placeholder.disabled = true;
      placeholder.selected = true;
      placeholder.textContent =
        subjectList.length > 0 ? 'Select subject…' : 'No subjects available';
      registrySubjectSelect.appendChild(placeholder);

      subjectList.forEach((record) => {
        const subjectId = parseSubjectId(record.subject_id ?? record.subjectId ?? record.subject);
        if (subjectId === null) {
          return;
        }
        const subjectName = record.subject_name;
        const option = document.createElement('option');
        const value = String(subjectId);
        option.value = value;
        const label = subjectName || value;
        option.textContent = label;
        if (option.dataset) {
          option.dataset.subjectId = value;
          option.dataset.name = label;
          option.dataset.subjectName = subjectName || label;
        }
        registrySubjectSelect.appendChild(option);
      });

      const allowWhenInactive = Boolean(options && options.allowWhenInactive);
      const shouldDisable = !allowWhenInactive && subjectList.length === 0;
      registrySubjectSelect.disabled = shouldDisable;
      if (registrySubjectSelect.disabled) {
        registrySubjectSelect.setAttribute('aria-disabled', 'true');
      } else {
        removeAttributeIfPossible(registrySubjectSelect, 'aria-disabled');
      }

      if (usesKafkaWorkflow) {
        if (subjectList.length === 0) {
          resetKafkaTopicSuggestions({ clearInput: true });
          if (isKafkaConsumer) {
            syncConsumerControls();
          }
        } else if (isKafkaConsumer) {
          syncConsumerControls();
        }
      }
    };

    const resetRegistrySchemaSelect = (placeholderText = 'Select schema') => {
      if (!registrySchemaSelect) {
        return;
      }
      registrySchemaSelect.innerHTML = '';
      const placeholder = document.createElement('option');
      placeholder.value = '';
      placeholder.disabled = true;
      placeholder.selected = true;
      placeholder.textContent = placeholderText;
      registrySchemaSelect.appendChild(placeholder);
      setSchemaSelectDisabled(true);
      safeRegistryState.selectedSchemaId = null;
    };

    const setRegistrySchemaSelectValue = (value) => {
      if (!registrySchemaSelect) {
        return;
      }
      const normalized = parseSchemaId(value);
      if (normalized === null) {
        registrySchemaSelect.value = '';
        safeRegistryState.selectedSchemaId = null;
        return;
      }
      const stringValue = String(normalized);
      const optionsList = Array.from(registrySchemaSelect.options || []);
      if (optionsList.some((opt) => opt && opt.value === stringValue)) {
        registrySchemaSelect.value = stringValue;
        safeRegistryState.selectedSchemaId = normalized;
      }
    };

    const buildSubjectSchemasEndpoint = (subjectId) => {
      if (!apiEndpoints.subjectSchemas) {
        return '';
      }
      const encoded = encodeURIComponent(String(subjectId));
      const template = apiEndpoints.subjectSchemas;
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
      if (template.endsWith('/')) {
        return `${template}${encoded}`;
      }
      return `${template}/${encoded}`;
    };

    const populateRegistrySchemas = (schemas) => {
      if (!registrySchemaSelect) {
        return;
      }

      const list = schemas ?? [];
      registrySchemaSelect.innerHTML = '';

      const placeholder = document.createElement('option');
      placeholder.value = '';
      placeholder.disabled = true;
      placeholder.selected = true;
      placeholder.textContent = list.length > 0 ? 'Select schema…' : 'No schemas available';
      registrySchemaSelect.appendChild(placeholder);

      list.forEach((entry) => {
        const schemaId = parseSchemaId(entry.schema_id ?? entry.schemaId ?? entry.id);
        if (schemaId === null) {
          return;
        }
        const option = document.createElement('option');
        const value = String(schemaId);
        option.value = value;
        option.textContent = entry.schema_display_name || value;
        /* IMPORTANT: Data provided by server is indexed by schema_id and are unique */
        if (option.dataset) {
          option.dataset.schemaId = value;
          option.dataset.schemaDisplayName = entry.schema_display_name || value;
        }
        registrySchemaSelect.appendChild(option);
      });

      safeRegistryState.selectedSchemaId = null;
    };

    const fetchRegistrySubjectSchemas = async (subject, options = {}) => {
      const subjectRecord = subject && typeof subject === 'object' ? subject : null;
      const providedSubjectId =
        options && options.subjectId !== undefined && options.subjectId !== null
          ? options.subjectId
          : subjectRecord && subjectRecord.subject_id !== undefined
            ? subjectRecord.subject_id
            : typeof subject === 'string'
              ? subject
              : null;
      const subjectId = parseSubjectId(providedSubjectId);
      if (subjectId === null) {
        return { ok: false, schemas: [], error: 'missing-subject' };
      }

      const displayLabel =
        options && options.displayLabel !== undefined && options.displayLabel !== null
          ? options.displayLabel
          : subjectRecord && subjectRecord.subject_name !== undefined
            ? subjectRecord.subject_name
            : '';

      const endpoint = buildSubjectSchemasEndpoint(subjectId);
      if (!endpoint) {
        return { ok: false, schemas: [], error: 'missing-endpoint' };
      }

      const url = buildUrlWithParams(endpoint, { session: safeRegistryState.sessionId });
      try {
        const response = await fetch(url, { headers: { Accept: 'application/json' } });
        let payload = null;
        try {
          payload = await response.json();
        } catch (err) {
          if (typeof setStatus === 'function') {
            setStatus('Invalid response while fetching schemas.', 'err');
          }
          if (typeof recordHttpDebugEntry === 'function') {
            recordHttpDebugEntry({
              method: 'GET',
              url,
              responseStatus: response.status,
              responseBody: null,
            });
          }
          return { ok: false, schemas: [], error: err };
        }

        if (!response.ok) {
          if (typeof setStatus === 'function') {
            setStatus('Failed to load schema list.', 'err');
          }
          if (typeof recordHttpDebugEntry === 'function') {
            recordHttpDebugEntry({
              method: 'GET',
              url,
              responseStatus: response.status,
              responseBody: payload,
            });
          }
          return { ok: false, schemas: [], error: payload };
        }

        if (!payload) {
          return { ok: false, schemas: [], error: 'empty-response' };
        }

        const schemas = payload.schemas ?? [];

        populateRegistrySchemas(schemas);
        const allowManualSelection = isKafkaProducer || isRegistryViewer;
        setSchemaSelectDisabled(!allowManualSelection || schemas.length === 0);
        const subjectLabel = displayLabel || String(subjectId);
        safeRegistryState.selectedSubjectId = subjectId;
        safeRegistryState.selectedSubject = subjectLabel;
        safeRegistryState.selectedSubjectLabel = subjectLabel;

        return {
          ok: true,
          schemas,
          subjectId,
          subject: subjectLabel,
        };
      } catch (error) {
        if (typeof setStatus === 'function') {
          setStatus('Network error while fetching schemas.', 'err');
        }
        return { ok: false, schemas: [], error };
      }
    };

    const updateRegistrySchemaSelect = (loadData, requestedSchemaId) => {
      if (!registrySchemaSelect) {
        return;
      }
      const targetSchemaId =
        requestedSchemaId !== undefined && requestedSchemaId !== null
          ? parseSchemaId(requestedSchemaId)
          : parseSchemaId(
              loadData && (loadData.schema_id ?? loadData.schemaId ?? loadData.id)
            );
      if (targetSchemaId !== null) {
        setRegistrySchemaSelectValue(targetSchemaId);
      }
    };

    const loadRegistrySubject = async (subject, schemaId, options = {}) => {
      const subjectRecord = subject && typeof subject === 'object' ? subject : null;
      const providedSubjectId =
        options && options.subjectId !== undefined && options.subjectId !== null
          ? options.subjectId
          : subjectRecord && subjectRecord.subject_id !== undefined
            ? subjectRecord.subject_id
            : typeof subject === 'string'
              ? subject
              : null;
      const subjectId = parseSubjectId(providedSubjectId);
      const providedSubjectName =
        options && options.subjectName !== undefined && options.subjectName !== null
          ? options.subjectName
          : subjectRecord && subjectRecord.subject_name !== undefined
            ? subjectRecord.subject_name
            : '';
      const providedSchemaId =
        schemaId !== undefined && schemaId !== null
          ? schemaId
          : options && options.schemaId !== undefined && options.schemaId !== null
            ? options.schemaId
            : safeRegistryState.selectedSchemaId;
      const resolvedSchemaId = parseSchemaId(providedSchemaId);

      if (subjectId === null || resolvedSchemaId === null || !apiEndpoints.load) {
        clearUI();
        setStatus('Select a subject and schema to load.', 'info');
        return { ok: false, reason: 'missing-arguments' };
      }

      const subjectLabel = providedSubjectName || String(subjectId);
      safeRegistryState.selectedSubjectId = subjectId;
      safeRegistryState.selectedSubject = subjectLabel;
      safeRegistryState.selectedSubjectLabel = subjectLabel;
      safeRegistryState.selectedSchemaId = resolvedSchemaId;

      setSchemaSelectDisabled(true);
      clearUI();
      setStatus(`Loading schema for ${subjectLabel}…`, 'info');

      try {
        const payload = {
          schema_id: resolvedSchemaId,
          subject_id: subjectId,
        };
        if (providedSubjectName) {
          payload.subject_name = providedSubjectName;
        }
        if (safeRegistryState.sessionId) {
          payload.session = safeRegistryState.sessionId;
        }

        const response = await fetch(apiEndpoints.load, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload),
        });

        const outcome = await handleLoadResponse(response);
        if (!outcome || !outcome.ok) {
          return outcome || { ok: false };
        }

        updateRegistrySchemaSelect(outcome.data, resolvedSchemaId);
        return outcome;
      } catch (error) {
        setStatus(`Failed to load schema for ${subjectLabel}.`, 'err');
        return { ok: false, error };
      } finally {
        const allowManualSelection = isKafkaProducer || isRegistryViewer;
        setSchemaSelectDisabled(!allowManualSelection);
      }
    };

    return {
      setRegistrySchemaSelectValue,
      fetchRegistrySubjectSchemas,
      resetRegistrySchemaSelect,
      populateRegistrySubjects,
      updateRegistrySchemaSelect,
      loadRegistrySubject,
    };
  }

  const api = { createSubjectsPane };
  if (target) {
    target[namespace] = api;
  }
  if (typeof module === 'object' && module && module.exports) {
    module.exports = api;
  }
})(typeof globalThis !== 'undefined' ? globalThis : this);
