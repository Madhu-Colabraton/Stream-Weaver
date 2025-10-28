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
        const subjectId = record.subject_id;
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
      safeRegistryState.selectedSchemaId = '';
    };

    const setRegistrySchemaSelectValue = (value) => {
      if (!registrySchemaSelect) {
        return;
      }
      const stringValue = value === undefined || value === null ? '' : String(value);
      if (!stringValue) {
        registrySchemaSelect.value = '';
        safeRegistryState.selectedSchemaId = '';
        return;
      }
      const optionsList = Array.from(registrySchemaSelect.options || []);
      if (optionsList.some((opt) => opt && opt.value === stringValue)) {
        registrySchemaSelect.value = stringValue;
        safeRegistryState.selectedSchemaId = stringValue;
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
        const option = document.createElement('option');
        const value = String(entry.schema_id);
        option.value = value;
        option.textContent = entry.schema_display_name || value;
          /* IMPORTANT: Data provided by server is indexed by schema_id and are unique */
        if (option.dataset) {
          option.dataset.schemaId = value;
          option.dataset.schemaDisplayName = entry.schema_display_name || value;
        }
        registrySchemaSelect.appendChild(option);
      });

      safeRegistryState.selectedSchemaId = '';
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
              : '';
      const subjectId =
        providedSubjectId === undefined || providedSubjectId === null
          ? ''
          : String(providedSubjectId);
      if (!subjectId) {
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
        safeRegistryState.selectedSubjectId = subjectId;
        safeRegistryState.selectedSubject = displayLabel || subjectId;
        safeRegistryState.selectedSubjectLabel = displayLabel || subjectId;

        return {
          ok: true,
          schemas,
          subjectId,
          subject: displayLabel || subjectId,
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
        requestedSchemaId !== undefined && requestedSchemaId !== null && requestedSchemaId !== ''
          ? String(requestedSchemaId)
          : loadData && loadData.schema_id !== undefined && loadData.schema_id !== null
            ? String(loadData.schema_id)
            : '';
      if (targetSchemaId) {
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
              : '';
      const subjectId =
        providedSubjectId === undefined || providedSubjectId === null
          ? ''
          : String(providedSubjectId);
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
      const resolvedSchemaId =
        providedSchemaId === undefined || providedSchemaId === null ? '' : String(providedSchemaId);

      if (!subjectId || !resolvedSchemaId || !apiEndpoints.load) {
        clearUI();
        setStatus('Select a subject and schema to load.', 'info');
        return { ok: false, reason: 'missing-arguments' };
      }

      safeRegistryState.selectedSubjectId = subjectId;
      safeRegistryState.selectedSubject = providedSubjectName || subjectId;
      safeRegistryState.selectedSubjectLabel = providedSubjectName || subjectId;
      safeRegistryState.selectedSchemaId = resolvedSchemaId;

      setSchemaSelectDisabled(true);
      clearUI();
      setStatus(`Loading schema for ${providedSubjectName || subjectId}…`, 'info');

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
        setStatus(`Failed to load schema for ${providedSubjectName || subjectId}.`, 'err');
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
