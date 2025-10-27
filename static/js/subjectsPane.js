(function registerSubjectsPaneModule(globalObject) {
  const globalTarget =
    typeof globalObject === 'object' && globalObject !== null
      ? globalObject
      : typeof globalThis === 'object' && globalThis !== null
        ? globalThis
        : typeof window === 'object' && window !== null
          ? window
          : {};

  const NAMESPACE = 'StreamWeaverSubjectsPane';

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
      utilities = {},
      state = {},
    } = options;

    const {
      usesKafkaWorkflow = false,
      isKafkaProducer = false,
      isKafkaConsumer = false,
      isRegistryViewer = false,
    } = flags;

    const { CURRENT = null } = state;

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
      updateSchemaMetadataDisplay = noop,
    } = helpers;

    const {
      toSubjectId = (subject) =>
        subject === undefined || subject === null ? '' : String(subject).trim(),
      normalizeSchemaIdValue = (value) =>
        value === undefined || value === null ? '' : String(value).trim(),
      buildSubjectVersionsEndpoint = () => '',
      buildSubjectSchemasEndpoint = () => '',
      populateRegistrySchemaSelectWithVersions = noop,
      addSubjectOptionIfMissing = noop,
      upsertVersionDetail = noop,
      buildVersionDetailFromMetadata = () => null,
    } = utilities;

    function setRegistrySchemaSelectValue(value) {
      if (!registrySchemaSelect) return;
      const desiredId = normalizeSchemaIdValue(value);
      const options = Array.from(registrySchemaSelect.options || []);
      if (desiredId && options.some((opt) => opt && opt.value === desiredId)) {
        options.forEach((opt) => {
          if (!opt) return;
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
          error: 'Select a subject to view schemas.',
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
      const performFetch = async () => {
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
            console.error('Failed to parse schema versions response JSON:', err);
            setStatus(
              `Invalid response while fetching schema metadata for “${displaySubject}”.`,
              'err'
            );
            if (typeof recordHttpDebugEntry === 'function') {
              recordHttpDebugEntry({
                ...baseDebugEntry,
                responseStatus: res.status,
                responseBody: null,
                durationMs,
                notes: ['invalid-json', `subject_id=${subjectId}`],
              });
            }
            return {
              ok: false,
              versions: [],
              details: [],
              error: 'Invalid schema versions response.',
            };
          }

          const versions = Array.isArray(data?.versions) ? data.versions.slice() : [];
          const details = Array.isArray(data?.details) ? data.details.slice() : [];

          if (!res.ok) {
            const message =
              data && typeof data === 'object' && data.error
                ? data.error
                : `Failed to fetch schema metadata for “${displaySubject}”.`;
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
            return { ok: false, versions, details, error: message };
          }

          const payloadSubjectId = toSubjectId(
            data?.subject_id ?? data?.subjectId ?? data?.subject
          );
          const payloadSubjectName =
            typeof data?.subject === 'string' && data.subject.trim() ? data.subject.trim() : '';

          if (payloadSubjectId) {
            if (!(safeRegistryState.subjectCatalogById instanceof Map)) {
              safeRegistryState.subjectCatalogById = new Map();
            }
            safeRegistryState.subjectCatalogById.set(
              payloadSubjectId,
              payloadSubjectName || payloadSubjectId
            );
            if (!(safeRegistryState.subjectIdByName instanceof Map)) {
              safeRegistryState.subjectIdByName = new Map();
            }
            if (payloadSubjectName) {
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
          setStatus(
            `Network error while fetching schema metadata for “${displaySubject}”.`,
            'err'
          );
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
      };

      return performFetch();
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
      const resolvedPlaceholder = placeholderText || 'Select schema';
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

    function populateRegistrySubjects(subjects, options = {}) {
      if (!registrySubjectSelect) return;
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

      rawSubjects.forEach((subjectEntry) => {
        if (!subjectEntry) return;
        if (typeof subjectEntry === 'string') {
          const nameValue = subjectEntry.trim();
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
        if (typeof subjectEntry === 'object') {
          const candidates = ['name', 'subject', 'subject_name', 'subjectName'];
          let nameValue = '';
          for (const key of candidates) {
            if (Object.prototype.hasOwnProperty.call(subjectEntry, key)) {
              const value = subjectEntry[key];
              if (typeof value === 'string' && value.trim()) {
                nameValue = value.trim();
                break;
              }
            }
          }
          const idValue = (() => {
            const idKeys = ['id', 'subject_id', 'subjectId'];
            for (const key of idKeys) {
              if (Object.prototype.hasOwnProperty.call(subjectEntry, key)) {
                const value = subjectEntry[key];
                if (value !== undefined && value !== null && String(value).trim()) {
                  return String(value).trim();
                }
              }
            }
            return '';
          })();
          rememberRecord({ id: idValue, name: nameValue });
        }
      });

      const uniqueRecords = Array.from(labelToRecord.values());
      uniqueRecords.sort((a, b) => a.label.localeCompare(b.label));

      safeRegistryState.availableSubjects = uniqueRecords
        .map((record) => record.name || record.label)
        .filter((label) => label.length > 0);

      const allowWhenInactive = Boolean(options && options.allowWhenInactive);

      registrySubjectSelect.innerHTML = '';
      const placeholder = document.createElement('option');
      placeholder.value = '';
      placeholder.disabled = true;
      placeholder.selected = true;
      if (uniqueRecords.length === 0) {
        placeholder.textContent = 'No subjects available';
      } else {
        placeholder.textContent = 'Select subject';
      }
      registrySubjectSelect.appendChild(placeholder);

      let matched = '';
      let matchedRecord = null;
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
        registrySubjectSelect.appendChild(opt);
        if (!matched && optionValue === previous) {
          matched = optionValue;
          matchedRecord = record;
        }
      });

      if (matched) {
        placeholder.selected = false;
        registrySubjectSelect.value = matched;
      }

      const allowManualSelection = !isKafkaConsumer;
      const canSelect = uniqueRecords.length > 0 && allowManualSelection;
      const shouldEnable = canSelect || allowWhenInactive;
      registrySubjectSelect.disabled = !shouldEnable;
      if (registrySubjectSelect.disabled) {
        registrySubjectSelect.setAttribute('aria-disabled', 'true');
      } else {
        removeAttributeIfPossible(registrySubjectSelect, 'aria-disabled');
      }
      if (uniqueRecords.length === 0) {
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

      if (usesKafkaWorkflow) {
        if (uniqueRecords.length === 0) {
          resetKafkaTopicSuggestions({ clearInput: true });
          if (isKafkaConsumer) {
            syncConsumerControls();
          }
        } else if (isKafkaConsumer) {
          syncConsumerControls();
        }
      }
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
            : detailFromMetadata?.schemaId ?? detailFromMetadata?.schema_id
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
          setStatus('Select a subject to view schemas.', 'info');
        }
        resetRegistrySchemaSelect();
        safeRegistryState.selectedSubject = '';
        safeRegistryState.selectedSubjectId = '';
        safeRegistryState.selectedSubjectLabel = '';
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
        const payload = {};
        if (safeRegistryState.sessionId) {
          payload.session = safeRegistryState.sessionId;
        }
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

    return {
      setRegistrySchemaSelectValue,
      fetchRegistrySubjectVersions,
      ensureSubjectSchemaMetadata,
      resetRegistrySchemaSelect,
      populateRegistrySubjects,
      updateRegistrySchemaSelect,
      loadRegistrySubject,
    };
  }

  const api = { createSubjectsPane };
  if (globalTarget) {
    globalTarget[NAMESPACE] = api;
  }
})(this);
