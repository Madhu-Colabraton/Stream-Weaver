// ---------- Load triggers ----------
if (btnLoad) {
  btnLoad.addEventListener("click", () => doLoad());
}
if (schemaUrl) {
  schemaUrl.addEventListener("keyup", (e) => { if (e.key === "Enter") doLoad(); });
}

async function doLoad() {
  const file = fileInput && fileInput.files && fileInput.files[0];
  const url  = schemaUrl ? schemaUrl.value.trim() : "";

  try {
    if (file) {
      await loadFromFile(file);
    } else if (url) {
      await loadFromURL(url);
    } else {
      setStatus("Pick a file or enter a URL, then click Load.", "err");
      return;
    }

    // After SUCCESSFUL load: clear both inputs to allow new loads cleanly
    if (fileInput) fileInput.value = "";
    if (schemaUrl) schemaUrl.value = "";
    toggleLoadEnabled(); // will disable Load until user provides one again
  } catch (err) {
    setStatus("Network error while loading schema.", "err");
    console.error(err);
  }
}

async function loadFromURL(url) {
  clearUI();
  setStatus("Loading schema from URL…", "info");
  const res = await fetch(API_ENDPOINTS.load, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ url })
  });
  await handleLoadResponse(res);
}

async function loadFromFile(file) {
  clearUI();
  setStatus(`Loading schema from file “${file.name}”…`, "info");
  const fd = new FormData();
  fd.append("file", file, file.name);
  const res = await fetch(API_ENDPOINTS.load, { method: "POST", body: fd });
  await handleLoadResponse(res);
}

async function handleLoadResponse(res) {
  let data = null;
  let parseError = null;
  try {
    data = await res.json();
  } catch (err) {
    parseError = err;
    console.error("Failed to parse load response JSON:", err);
  }

  if (!res.ok) {
    const message = data && typeof data === "object" && data.error
      ? data.error
      : "Failed to load schema.";
    setStatus(message, "err");
    return { ok: false, data };
  }

  if (!data || typeof data !== "object") {
    const message = parseError
      ? "Schema service returned an unreadable response."
      : "Schema service returned an unexpected response.";
    setStatus(message, "err");
    return { ok: false, data };
  }

  const schemaKind = typeof data.kind === "string" ? data.kind : "";
  if (!schemaKind) {
    setStatus("Schema response is missing the schema type.", "err");
    return { ok: false, data };
  }

  CURRENT.kind = schemaKind;
  CURRENT.ast = data.ast;
  CURRENT.flattened_schema = data.flattened_schema;
  CURRENT.fields = Array.isArray(data.fields) ? data.fields : [];
  const meta = (data.metadata && typeof data.metadata === "object") ? data.metadata : {};
  CURRENT.metadata = { ...meta };
  if (isKafkaProducer) {
    const metadataSession = typeof meta.session === "string" ? meta.session.trim() : "";
    const metadataSubject = typeof meta.subject === "string" ? meta.subject.trim() : "";
    const previousSessionId = registryState.sessionId;

    if (metadataSession && metadataSession !== registryState.sessionId) {
      registryState.sessionId = metadataSession;
    }

    if (metadataSubject) {
      registryState.selectedSubject = metadataSubject;
    }

    const topicMap = registryState.topicBySubject instanceof Map
      ? registryState.topicBySubject
      : new Map();
    const knownTopics = Array.isArray(registryState.availableTopics)
      ? registryState.availableTopics
      : [];
    const hasMappingForSubject = Boolean(metadataSubject && topicMap.has(metadataSubject));
    const shouldRefreshTopics = Boolean(
      metadataSession
      && (
        metadataSession !== previousSessionId
        || !hasMappingForSubject
        || knownTopics.length === 0
      )
    );

    if (shouldRefreshTopics) {
      refreshKafkaTopics(metadataSubject ? [metadataSubject] : undefined).catch((err) => {
        console.error("Failed to refresh Kafka topics:", err);
      });
    } else if (metadataSubject) {
      applyKafkaTopicSuggestionForSubject(metadataSubject);
    }
  }
  CURRENT.seedBase = computeDynamicSeedBase(CURRENT.flattened_schema);
  CURRENT.seedBase = CURRENT.seedBase >>> 0;

  syncTreeDependentActionAvailability(false);
  if (primaryActionButton && !usesLegacyExport) {
    setButtonAvailability(primaryActionButton, isKafkaProducer);
  }

  renderMergedFormTree();  // compact single-line rows

  const providedValues = extractPopulatedValues(data);
  let statusKind = "ok";
  const kindLabel = schemaKind.toUpperCase();
  const baseMessage = `Loaded ${kindLabel} schema.`;
  let statusMessage = isKafkaProducer
    ? `${baseMessage} Prefilled values are ready.`
    : baseMessage;
  if (providedValues) {
    const result = populateFieldsFromProvided(providedValues);
    if (result && result.total > 0) {
      const base = `Loaded ${CURRENT.kind.toUpperCase()} schema.`;
      if (result.missing.length > 0) {
        const appliedLabel = result.applied > 0 ? ` Applied ${result.applied} populated value${result.applied === 1 ? "" : "s"}.` : "";
        const shown = result.missing.slice(0, 5);
        const remaining = result.missing.length - shown.length;
        const missingLabel = ` Could not populate: ${shown.join(", ")}${remaining > 0 ? ` (+${remaining} more)` : ""}.`;
        statusMessage = `${base}${appliedLabel}${missingLabel}`.trim();
        statusKind = result.applied > 0 ? "info" : "err";
      } else {
        const plural = result.applied === 1 ? "" : "s";
        statusMessage = `${base} Applied ${result.applied} populated value${plural}.`;
        statusKind = "ok";
      }
    }
  }

  refreshRecordSummarySnapshots();

  setStatus(statusMessage, statusKind);
  refreshAppPropertiesBindings({ silent: true });
  refreshKafkaPreview();
  return { ok: true, data };
}

function hasRegistrySession() {
  return Boolean(registryState.sessionId);
}

function buildUrlWithParams(base, params) {
  if (!base) return "";
  const search = new URLSearchParams();
  const appendValue = (key, raw) => {
    if (raw === undefined || raw === null) return;
    const text = String(raw).trim();
    if (!text) return;
    search.append(key, text);
  };
  Object.entries(params || {}).forEach(([key, value]) => {
    if (Array.isArray(value)) {
      value.forEach((entry) => appendValue(key, entry));
      return;
    }
    if (value instanceof Set) {
      value.forEach((entry) => appendValue(key, entry));
      return;
    }
    appendValue(key, value);
  });
  const query = search.toString();
  if (!query) return base;
  return `${base}${base.includes("?") ? "&" : "?"}${query}`;
}

function updateSchemaMetadataDisplay(metadata) {
  if (!registrySchemaMeta) return;
  const meta = metadata && typeof metadata === "object" ? metadata : null;
  const rawId = meta && (meta.schema_id ?? meta.schemaId ?? meta.id);
  const rawVersion = meta && (meta.version ?? meta.schema_version ?? meta.schemaVersion);
  const hasId = rawId !== undefined && rawId !== null && rawId !== "";
  const hasVersion = rawVersion !== undefined && rawVersion !== null && rawVersion !== "";
  const idLabel = hasId ? rawId : "Not available";
  const versionLabel = hasVersion ? rawVersion : "Not available";
  const supportsClassList = Boolean(
    registrySchemaMeta.classList
    && typeof registrySchemaMeta.classList.add === "function"
    && typeof registrySchemaMeta.classList.remove === "function"
  );

  const idHtml = `<span class="schema-meta-id">ID: ${escapeHtml(String(idLabel))}</span>`;
  const versionHtml = `<span class="schema-meta-version">Version: ${escapeHtml(String(versionLabel))}</span>`;
  registrySchemaMeta.innerHTML = `${idHtml}${versionHtml}`;

  if (meta) {
    try {
      registrySchemaMeta.dataset.metadata = JSON.stringify(meta);
    } catch (err) {
      console.warn("Failed to serialize schema metadata for dataset attribute:", err);
      registrySchemaMeta.dataset.metadata = "";
    }
  } else {
    delete registrySchemaMeta.dataset.metadata;
  }

  if (!hasId || !hasVersion) {
    if (supportsClassList) {
      registrySchemaMeta.classList.add("missing-metadata");
    }
    registrySchemaMeta.title = meta
      ? `Schema metadata received: ${JSON.stringify(meta)}`
      : "Schema metadata is unavailable. Load a schema to view details.";
    if (meta) {
      console.warn("Schema metadata missing ID or version:", meta);
    }
  } else {
    if (supportsClassList) {
      registrySchemaMeta.classList.remove("missing-metadata");
    }
    registrySchemaMeta.title = `Schema ID ${idLabel}, version ${versionLabel}`;
  }
}

function buildSubjectVersionsEndpoint(subject) {
  if (!subject || !API_ENDPOINTS.subjectVersions) return "";
  const template = API_ENDPOINTS.subjectVersions;
  const encoded = encodeURIComponent(subject);
  if (template.includes("__SUBJECT__")) {
    return template.replace("__SUBJECT__", encoded);
  }
  if (template.includes("{subject}")) {
    return template.replace("{subject}", encoded);
  }
  const trimmed = template.endsWith("/") ? template.slice(0, -1) : template;
  return `${trimmed}/${encoded}/versions`;
}

function normalizeRegistryVersions(raw) {
  if (!Array.isArray(raw)) return [];
  const results = [];
  const seen = new Set();
  raw.forEach((value) => {
    if (value === null || value === undefined) return;
    const num = typeof value === "number" && Number.isFinite(value)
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

function normalizeVersionDetailEntry(detail) {
  if (!detail || typeof detail !== "object") return null;
  const rawVersion = detail.version ?? detail.schema_version ?? detail.schemaVersion ?? detail.id;
  if (rawVersion === undefined || rawVersion === null || rawVersion === "") return null;
  const versionNumber = parseInt(String(rawVersion), 10);
  if (Number.isNaN(versionNumber)) return null;

  const normalized = {
    version: versionNumber,
    schemaId: null,
    schemaType: null,
    name: null,
  };

  const idCandidate = detail.schemaId ?? detail.schema_id ?? detail.id;
  if (idCandidate !== undefined && idCandidate !== null && idCandidate !== "") {
    normalized.schemaId = idCandidate;
  }

  const typeCandidate = detail.schemaType ?? detail.schema_type;
  if (typeof typeCandidate === "string" && typeCandidate.trim()) {
    normalized.schemaType = typeCandidate;
  }

  const nameCandidate = detail.schemaName ?? detail.schema_name ?? detail.name;
  if (typeof nameCandidate === "string" && nameCandidate.trim()) {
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
  } else if (raw && typeof raw === "object") {
    entries = Object.values(raw);
  }

  const merged = mergeRegistryVersionDetails([], entries);
  const fallback = Array.isArray(fallbackVersions)
    ? fallbackVersions.map((version) => ({ version }))
    : [];
  return mergeRegistryVersionDetails(merged, fallback);
}

function populateRegistrySchemaSelectWithVersions(
  versions,
  { selected, defaultToLatest = false, details } = {},
) {
  if (!registrySchemaSelect) return;
  const normalized = normalizeRegistryVersions(versions);
  registryState.availableVersions = normalized.slice();

  const incomingDetails = normalizeRegistryVersionDetails(details, normalized);
  const merged = mergeRegistryVersionDetails(registryState.versionDetails, incomingDetails);
  const fallbackDetails = normalized.map((versionNumber) => ({ version: versionNumber }));
  const finalDetails = mergeRegistryVersionDetails(merged, fallbackDetails).filter((detail) => (
    normalized.includes(detail.version)
  ));
  registryState.versionDetails = finalDetails;

  registrySchemaSelect.innerHTML = "";
  const placeholder = document.createElement("option");
  placeholder.value = "";
  placeholder.disabled = true;
  placeholder.textContent = normalized.length > 0 ? "Select schema…" : "No schemas available";
  placeholder.selected = true;
  registrySchemaSelect.appendChild(placeholder);

  if (normalized.length === 0) {
    registrySchemaSelect.disabled = true;
    registryState.selectedVersion = "";
    return;
  }

  const detailMap = new Map();
  finalDetails.forEach((detail) => {
    detailMap.set(String(detail.version), detail);
  });

  const latestVersion = normalized[normalized.length - 1];
  const latestDetail = detailMap.get(String(latestVersion));
  const latestLabel = latestDetail && latestDetail.name
    ? `Latest – ${latestDetail.name} (v${latestVersion})`
    : `Latest (v${latestVersion})`;
  const latestOption = document.createElement("option");
  latestOption.value = "latest";
  latestOption.textContent = latestLabel;
  if (latestDetail) {
    if (latestDetail.name) latestOption.dataset.schemaName = latestDetail.name;
    if (latestDetail.schemaId !== undefined && latestDetail.schemaId !== null) {
      latestOption.dataset.schemaId = String(latestDetail.schemaId);
    }
    if (latestDetail.schemaType) {
      latestOption.dataset.schemaType = String(latestDetail.schemaType);
    }
  }
  registrySchemaSelect.appendChild(latestOption);

  normalized.forEach((versionNumber) => {
    const key = String(versionNumber);
    const detail = detailMap.get(key);
    const opt = document.createElement("option");
    opt.value = key;
    const schemaName = detail && detail.name ? detail.name : "";
    opt.textContent = schemaName ? `${schemaName} (v${versionNumber})` : `v${versionNumber}`;
    if (schemaName) opt.dataset.schemaName = schemaName;
    if (detail && detail.schemaId !== undefined && detail.schemaId !== null) {
      opt.dataset.schemaId = String(detail.schemaId);
    }
    if (detail && detail.schemaType) {
      opt.dataset.schemaType = String(detail.schemaType);
    }
    registrySchemaSelect.appendChild(opt);
  });

  const allowManualSchemaSelection = isKafkaProducer || isRegistryViewer;
  registrySchemaSelect.disabled = !allowManualSchemaSelection;
  if (registrySchemaSelect.disabled) {
    registrySchemaSelect.setAttribute("aria-disabled", "true");
  } else {
    removeAttributeIfPossible(registrySchemaSelect, "aria-disabled");
  }

  const desired = (() => {
    if (selected !== undefined && selected !== null) {
      return String(selected);
    }
    if (registryState.selectedVersion) {
      return registryState.selectedVersion;
    }
    return defaultToLatest ? "latest" : "";
  })();

  if (desired && Array.from(registrySchemaSelect.options).some((opt) => opt.value === desired)) {
    placeholder.selected = false;
    registrySchemaSelect.value = desired;
    registryState.selectedVersion = desired;
  } else {
    registryState.selectedVersion = "";
  }
}

function setRegistrySchemaSelectValue(value) {
  if (!registrySchemaSelect) return;
  const desired = value === undefined || value === null ? "" : String(value);
  const options = Array.from(registrySchemaSelect.options || []);
  if (desired && options.some((opt) => opt.value === desired)) {
    options.forEach((opt) => {
      opt.selected = opt.value === desired;
    });
    registrySchemaSelect.value = desired;
    registryState.selectedVersion = desired;
  }
}

async function fetchRegistrySubjectVersions(subject) {
  if (!subject) {
    return { ok: false, versions: [], details: [], error: "Select a subject to list versions." };
  }
  if (!hasRegistrySession()) {
    return { ok: false, versions: [], details: [], error: "Connect to the Schema Registry before listing versions." };
  }
  const endpointBase = buildSubjectVersionsEndpoint(subject);
  if (!endpointBase) {
    return { ok: false, versions: [], details: [], error: "Schema versions endpoint is unavailable." };
  }
  const endpoint = buildUrlWithParams(endpointBase, { session: registryState.sessionId });
  try {
    const res = await fetch(endpoint, { headers: { "Accept": "application/json" } });
    let data = null;
    try {
      data = await res.json();
    } catch (err) {
      console.error("Failed to parse schema versions response:", err);
      setStatus("Invalid response while listing schema versions.", "err");
      return { ok: false, versions: [], details: [], error: err };
    }

    if (!res.ok) {
      const message = data && typeof data === "object" && data.error
        ? data.error
        : `Failed to list schema metadata for “${subject}”.`;
      setStatus(message, "err");
      return { ok: false, versions: [], details: [], error: message };
    }

    const versions = normalizeRegistryVersions(data && data.versions);
    const detailSource = data && (
      data.version_details
      ?? data.versionDetails
      ?? data.version_metadata
      ?? data.versionMetadata
      ?? data.schemas
    );
    const details = normalizeRegistryVersionDetails(detailSource, versions);
    if (versions.length === 0) {
      setStatus(`No schemas available for “${subject}”.`, "info");
    }
    return { ok: true, versions, details };
  } catch (err) {
    console.error("Failed to fetch schema versions:", err);
    setStatus(`Network error while fetching schema metadata for “${subject}”.`, "err");
    return { ok: false, versions: [], details: [], error: err };
  }
}

function resetRegistryWorkflow({ keepProperties = false } = {}) {
  registryState.sessionId = null;
  registryState.sessionMeta = null;
  if (!keepProperties) {
    registryState.propertiesText = null;
    registryState.lastLoadedFileName = "";
  }
  registryState.clientProperties = {};
  registryState.subjectManuallySelected = false;
  registryState.selectedSubject = "";
  registryState.selectedVersion = "";
  registryState.availableVersions = [];
  registryState.versionDetails = [];
  populateRegistrySubjects([]);
  resetRegistrySchemaSelect();
  clearUI();
  resetKafkaTopicSuggestions({ clearInput: true });
  if (isKafkaConsumer) {
    clearConsumerNextAutoPollTimer();
    consumerState.subscribed = false;
    consumerState.subscribedTopic = "";
    consumerState.selectedTopic = "";
    consumerState.selectedPartition = "";
    consumerState.partitionManuallySelected = false;
    consumerState.fetchingTopics = false;
    consumerState.isAdvancing = false;
    consumerState.canRequestNext = false;
    consumerState.awaitingNextRecord = false;
    consumerState.awaitingNextTimerId = null;
    consumerState.awaitingNextPollMs = CONSUMER_NEXT_AUTO_POLL_DELAY_MS;
    syncConsumerControls();
  }
}

function populateKafkaTopicDatalist(topics) {
  if (!kafkaTopicInput) return;

  const entries = Array.isArray(topics) ? topics : [];
  const seen = new Set();
  const normalized = [];
  entries.forEach((topic) => {
    if (typeof topic !== "string") return;
    const value = topic.trim();
    if (!value || seen.has(value)) return;
    seen.add(value);
    normalized.push(value);
  });

  if (isKafkaConsumer && consumerState.subscribed && consumerState.subscribedTopic) {
    const subscribed = consumerState.subscribedTopic.trim();
    if (subscribed && !seen.has(subscribed)) {
      normalized.push(subscribed);
      seen.add(subscribed);
    }
  }

  normalized.sort((a, b) => a.localeCompare(b));

  if (kafkaTopicIsSelect) {
    const previousValue = typeof kafkaTopicInput.value === "string"
      ? kafkaTopicInput.value
      : "";
    kafkaTopicInput.innerHTML = "";
    const placeholder = document.createElement("option");
    placeholder.value = "";
    placeholder.disabled = true;
    const consumerPlaceholder = isKafkaConsumer && consumerState
      ? consumerState.topicPlaceholder
      : "";
    placeholder.textContent = consumerPlaceholder || "Select topic…";
    placeholder.dataset.placeholder = "true";
    kafkaTopicInput.appendChild(placeholder);
    if (isKafkaConsumer && consumerState) {
      consumerState.topicPlaceholder = placeholder.textContent || consumerPlaceholder;
    }

    normalized.forEach((topic) => {
      const option = document.createElement("option");
      option.value = topic;
      option.textContent = topic;
      kafkaTopicInput.appendChild(option);
    });

    let desired = "";
    if (isKafkaConsumer && consumerState.subscribed && consumerState.subscribedTopic) {
      desired = consumerState.subscribedTopic;
    }
    if (!desired && previousValue && normalized.includes(previousValue)) {
      desired = previousValue;
    }
    if (desired) {
      kafkaTopicInput.value = desired;
      placeholder.selected = false;
    } else {
      kafkaTopicInput.value = "";
      placeholder.selected = true;
    }
  } else if (kafkaTopicList) {
    kafkaTopicList.innerHTML = "";
    normalized.forEach((topic) => {
      const option = document.createElement("option");
      option.value = topic;
      kafkaTopicList.appendChild(option);
    });
  }

  if (isKafkaConsumer) {
    syncConsumerControls();
  }
}

function resetKafkaPartitionSelect() {
  if (!usesKafkaWorkflow || !kafkaPartitionInput) return;
  kafkaPartitionInput.innerHTML = "";
  const option = document.createElement("option");
  option.value = "";
  option.textContent = "Partition (any)";
  option.selected = true;
  kafkaPartitionInput.appendChild(option);
  kafkaPartitionInput.disabled = true;
  kafkaPartitionInput.value = "";
  kafkaPartitionInput.setAttribute("aria-disabled", "true");
}

function normalisePartitionCount(value) {
  if (value === undefined || value === null) return null;
  if (typeof value === "number" && Number.isFinite(value)) {
    const intValue = Math.trunc(value);
    return intValue >= 0 ? intValue : null;
  }
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (!trimmed) return null;
    const parsed = Number(trimmed);
    if (!Number.isFinite(parsed)) return null;
    const intValue = Math.trunc(parsed);
    return intValue >= 0 ? intValue : null;
  }
  return null;
}

function formatPartitionStatusText(prefix, topic, partition, { ellipsis = false } = {}) {
  const topicLabel = topic ? `“${topic}”` : "the selected topic";
  const suffix = ellipsis ? "…" : ".";
  const normalizedPartition = normalisePartitionCount(partition);
  if (normalizedPartition === null || normalizedPartition === undefined) {
    return `${prefix} ALL partitions of ${topicLabel}${suffix}`;
  }
  return `${prefix} partition ${normalizedPartition} of ${topicLabel}${suffix}`;
}

function populateKafkaPartitionOptionsForTopic(topic, { subject = "", autoSelect = true } = {}) {
  if (!usesKafkaWorkflow || !kafkaPartitionInput) return;
  const topicKey = typeof topic === "string" ? topic.trim() : "";
  if (!topicKey) {
    resetKafkaPartitionSelect();
    return;
  }

  const partitionsMap = registryState.topicPartitions instanceof Map
    ? registryState.topicPartitions
    : new Map();
  const countValue = partitionsMap.get(topicKey);
  const partitionCount = normalisePartitionCount(countValue);
  if (partitionCount === null || partitionCount <= 0) {
    resetKafkaPartitionSelect();
    return;
  }

  const previousValue = typeof kafkaPartitionInput.value === "string"
    ? kafkaPartitionInput.value.trim()
    : "";

  kafkaPartitionInput.innerHTML = "";
  const placeholder = document.createElement("option");
  placeholder.value = "";
  placeholder.textContent = "Partition (any)";
  kafkaPartitionInput.appendChild(placeholder);

  for (let index = 0; index < partitionCount; index += 1) {
    const option = document.createElement("option");
    option.value = String(index);
    option.textContent = `Partition ${index}`;
    kafkaPartitionInput.appendChild(option);
  }

  kafkaPartitionInput.disabled = false;
  removeAttributeIfPossible(kafkaPartitionInput, "aria-disabled");

  const subjectKey = typeof subject === "string" ? subject.trim() : "";
  const partitionMemory = registryState.partitionBySubject instanceof Map
    ? registryState.partitionBySubject
    : new Map();

  let targetValue = "";
  if (subjectKey && partitionMemory.has(subjectKey)) {
    const stored = normalisePartitionCount(partitionMemory.get(subjectKey));
    if (stored !== null && stored < partitionCount) {
      targetValue = String(stored);
    }
  }

  if (!targetValue && previousValue) {
    const previous = normalisePartitionCount(previousValue);
    if (previous !== null && previous < partitionCount) {
      targetValue = String(previous);
    }
  }

    const numericPartitionCount = Number(partitionCount);
    const hasValidPartitionCount = Number.isFinite(numericPartitionCount);
    const shouldAutoSelect = Boolean(autoSelect) && (
    (isKafkaConsumer && hasValidPartitionCount && numericPartitionCount > 0)
    || numericPartitionCount === 1
  );

  let selectedAutomatically = false;
  if (!targetValue && shouldAutoSelect) {
    targetValue = "0";
    selectedAutomatically = true;
  }

  if (targetValue) {
    kafkaPartitionInput.value = targetValue;
  } else {
    kafkaPartitionInput.value = "";
  }

  if (isKafkaConsumer) {
    if (targetValue) {
      consumerState.selectedPartition = targetValue;
      consumerState.partitionManuallySelected = !selectedAutomatically;
    } else {
      consumerState.selectedPartition = "";
      consumerState.partitionManuallySelected = false;
    }
  }

  if (subjectKey) {
    if (targetValue) {
      partitionMemory.set(subjectKey, targetValue);
    } else {
      partitionMemory.delete(subjectKey);
    }
    registryState.partitionBySubject = partitionMemory;
  }
}

function applyKafkaPartitionSuggestionForSubject(subject) {
  if (!usesKafkaWorkflow || !kafkaPartitionInput) return;
  const subjectKey = typeof subject === "string" ? subject.trim() : "";
  if (!subjectKey) {
    resetKafkaPartitionSelect();
    return;
  }

  const mapping = registryState.topicBySubject instanceof Map
    ? registryState.topicBySubject
    : new Map();
  const suggestedTopic = mapping.get(subjectKey);
  if (typeof suggestedTopic === "string" && suggestedTopic.trim()) {
    populateKafkaPartitionOptionsForTopic(suggestedTopic, { subject: subjectKey });
    return;
  }

  const topicValue = kafkaTopicInput && typeof kafkaTopicInput.value === "string"
    ? kafkaTopicInput.value.trim()
    : "";
  if (topicValue) {
    populateKafkaPartitionOptionsForTopic(topicValue, { subject: subjectKey });
    return;
  }

  resetKafkaPartitionSelect();
}

function refreshKafkaPartitionForTopicInput() {
  if (!usesKafkaWorkflow || !kafkaTopicInput) return;
  const topicValue = typeof kafkaTopicInput.value === "string"
    ? kafkaTopicInput.value.trim()
    : "";
  const subjectKey = typeof registryState.selectedSubject === "string"
    ? registryState.selectedSubject.trim()
    : "";
  if (!topicValue) {
    if (subjectKey) {
      applyKafkaPartitionSuggestionForSubject(subjectKey);
    } else {
      resetKafkaPartitionSelect();
    }
    return;
  }
  populateKafkaPartitionOptionsForTopic(topicValue, { subject: subjectKey });
}

function resetKafkaTopicSuggestions({ clearInput = false } = {}) {
  if (!usesKafkaWorkflow) return;
  registryState.topicBySubject = new Map();
  registryState.subjectByTopic = new Map();
  registryState.availableTopics = [];
  registryState.topicPartitions = new Map();
  if (clearInput) {
    registryState.partitionBySubject = new Map();
  }
  populateKafkaTopicDatalist([]);
  resetKafkaPartitionSelect();
  if (!kafkaTopicInput) return;
  if (isKafkaProducer) {
    const dataset = kafkaTopicInput.dataset || {};
    if (clearInput) {
      kafkaTopicInput.value = "";
    }
    if (dataset) {
      dataset.autoTopic = "";
    }
  } else if (isKafkaConsumer) {
    if (clearInput) {
      kafkaTopicInput.value = "";
      consumerState.selectedTopic = "";
      consumerState.subscribedTopic = "";
      consumerState.subscribed = false;
      consumerState.isAdvancing = false;
      consumerState.fetchingTopics = false;
      clearConsumerNextAutoPollTimer();
    }
    syncConsumerControls();
  }
}

function applyKafkaTopicSuggestionForSubject(subject) {
  if (!isKafkaProducer || !kafkaTopicInput) return;
  const target = typeof subject === "string" ? subject.trim() : "";
  const mapping = registryState.topicBySubject instanceof Map
    ? registryState.topicBySubject
    : new Map();
  const suggested = target && mapping.has(target) ? mapping.get(target) : "";
  const dataset = kafkaTopicInput.dataset || {};
  const autoValue = dataset.autoTopic || "";
  const currentValue = typeof kafkaTopicInput.value === "string"
    ? kafkaTopicInput.value.trim()
    : "";
  if (suggested) {
    if (!currentValue || currentValue === autoValue) {
      kafkaTopicInput.value = suggested;
    }
    if (dataset) {
      dataset.autoTopic = suggested;
    }
    applyKafkaPartitionSuggestionForSubject(target);
    return;
  }

  if (autoValue && currentValue === autoValue) {
    kafkaTopicInput.value = "";
  }
  if (dataset) {
    dataset.autoTopic = "";
  }
  applyKafkaPartitionSuggestionForSubject(target);
}

function getRegistrySubjectsForTopic(topic) {
  const topicKey = typeof topic === "string" ? topic.trim() : "";
  if (!topicKey) {
    return [];
  }

  const subjectMapping = registryState.topicBySubject instanceof Map
    ? registryState.topicBySubject
    : null;
  const topicSubjectsMap = registryState.subjectByTopic instanceof Map
    ? registryState.subjectByTopic
    : null;

  const collected = new Set();

  if (topicSubjectsMap && topicSubjectsMap.has(topicKey)) {
    const entry = topicSubjectsMap.get(topicKey);
    if (entry instanceof Set) {
      entry.forEach((value) => {
        if (typeof value === "string") {
          const trimmed = value.trim();
          if (trimmed) {
            collected.add(trimmed);
          }
        }
      });
    } else if (Array.isArray(entry)) {
      entry.forEach((value) => {
        if (typeof value === "string") {
          const trimmed = value.trim();
          if (trimmed) {
            collected.add(trimmed);
          }
        }
      });
    } else if (typeof entry === "string") {
      const trimmed = entry.trim();
      if (trimmed) {
        collected.add(trimmed);
      }
    }
  }

  if (subjectMapping) {
    subjectMapping.forEach((mappedTopic, subjectKey) => {
      if (mappedTopic === topicKey && typeof subjectKey === "string") {
        const trimmed = subjectKey.trim();
        if (trimmed) {
          collected.add(trimmed);
        }
      }
    });
  }

  return Array.from(collected);
}

function inferRegistrySubjectForTopic(topic) {
  const candidates = getRegistrySubjectsForTopic(topic);
  return candidates.length > 0 ? candidates[0] : "";
}

function registrySubjectMatchesTopic(subject, topic) {
  const subjectValue = typeof subject === "string" ? subject.trim() : "";
  const topicValue = typeof topic === "string" ? topic.trim() : "";
  if (!subjectValue || !topicValue) {
    return false;
  }

  const mapping = registryState.topicBySubject instanceof Map
    ? registryState.topicBySubject
    : null;
  if (mapping && mapping.get(subjectValue) === topicValue) {
    return true;
  }

  const candidates = getRegistrySubjectsForTopic(topicValue);
  if (candidates.includes(subjectValue)) {
    return true;
  }

  if (subjectValue === topicValue) {
    return true;
  }
  if (subjectValue === `${topicValue}-value`) {
    return true;
  }
  if (subjectValue === `${topicValue}-key`) {
    return true;
  }

  return false;
}

function storeRegistryTopicsFromResponse(payload) {
  if (!usesKafkaWorkflow) return;
  const mappingSource = payload && typeof payload === "object"
    ? (payload.subject_topics || payload.subjectTopics)
    : null;
  const topicMap = new Map();
  const topicSubjectsMap = new Map();
  if (mappingSource && typeof mappingSource === "object") {
    Object.entries(mappingSource).forEach(([subject, topic]) => {
      if (typeof subject !== "string") return;
      const subjectKey = subject.trim();
      if (!subjectKey) return;
      const topicValue = typeof topic === "string"
        ? topic.trim()
        : String(topic || "").trim();
      if (!topicValue) return;
      topicMap.set(subjectKey, topicValue);
      if (!topicSubjectsMap.has(topicValue)) {
        topicSubjectsMap.set(topicValue, new Set());
      }
      topicSubjectsMap.get(topicValue).add(subjectKey);
    });
  }

  registryState.topicBySubject = topicMap;
  registryState.subjectByTopic = topicSubjectsMap;

  const partitionsSource = payload && typeof payload === "object"
    ? (payload.topic_partitions || payload.topicPartitions)
    : null;
  const partitionsMap = new Map();
  if (partitionsSource && typeof partitionsSource === "object") {
    Object.entries(partitionsSource).forEach(([topic, count]) => {
      if (typeof topic !== "string") return;
      const topicKey = topic.trim();
      if (!topicKey) return;
      const normalisedCount = normalisePartitionCount(count);
      if (normalisedCount === null) return;
      partitionsMap.set(topicKey, normalisedCount);
    });
  }

  registryState.topicPartitions = partitionsMap;

  const uniqueTopics = [];
  const seenTopics = new Set();
  const addTopicCandidate = (candidate) => {
    if (typeof candidate !== "string") return;
    const topicValue = candidate.trim();
    if (!topicValue || seenTopics.has(topicValue)) return;
    seenTopics.add(topicValue);
    uniqueTopics.push(topicValue);
  };

  const topicsList = payload && typeof payload === "object"
    ? (payload.topics || payload.topic_list || payload.topicList)
    : null;

  if (Array.isArray(topicsList)) {
    topicsList.forEach((entry) => addTopicCandidate(entry));
  }

  topicMap.forEach((topic) => addTopicCandidate(topic));

  uniqueTopics.sort((a, b) => a.localeCompare(b));
  registryState.availableTopics = uniqueTopics;
  populateKafkaTopicDatalist(uniqueTopics);
  if (isKafkaProducer) {
    applyKafkaTopicSuggestionForSubject(registryState.selectedSubject);
  } else if (isKafkaConsumer) {
    syncConsumerControls();
  }
}

async function refreshKafkaTopics(subjects) {
  if (!usesKafkaWorkflow || !API_ENDPOINTS.topics) return;
  if (!hasRegistrySession()) {
    resetKafkaTopicSuggestions({ clearInput: true });
    return;
  }

  const subjectList = Array.isArray(subjects) ? subjects : [];
  const normalizedSubjects = subjectList
    .map((entry) => (typeof entry === "string" ? entry.trim() : ""))
    .filter((entry) => entry.length > 0);

  resetKafkaTopicSuggestions({ clearInput: false });

  if (isKafkaConsumer) {
    consumerState.fetchingTopics = true;
    syncConsumerControls();
  }

  const params = { session: registryState.sessionId };
  if (normalizedSubjects.length > 0) {
    params.subject = normalizedSubjects;
  }

  const endpoint = buildUrlWithParams(API_ENDPOINTS.topics, params);
  if (!endpoint) {
    return;
  }

  try {
    const res = await fetch(endpoint, { headers: { "Accept": "application/json" } });
    let data = null;
    try {
      data = await res.json();
    } catch (err) {
      console.error("Failed to parse Kafka topics response JSON:", err);
      return;
    }

    if (!res.ok) {
      const message = data && typeof data === "object" && data.error
        ? data.error
        : "Failed to list Kafka topics.";
      console.error(message);
      return;
    }

    storeRegistryTopicsFromResponse(data);
  } catch (err) {
    console.error("Failed to fetch Kafka topics:", err);
  } finally {
    if (isKafkaConsumer) {
      consumerState.fetchingTopics = false;
      syncConsumerControls();
    }
  }
}

function updateClientLoadButtonState() {
  if (!btnClientLoad) return;
  const hasFile = !!(clientPropsInput && clientPropsInput.files && clientPropsInput.files.length > 0);
  btnClientLoad.disabled = !hasFile;
}

function updateAppPropsUseButtonState({ isLoading = false } = {}) {
  if (!btnAppPropsUse) return;
  if (isLoading) {
    btnAppPropsUse.disabled = true;
    return;
  }
  const hasFile = !!(appPropsFileInput && appPropsFileInput.files && appPropsFileInput.files.length > 0);
  btnAppPropsUse.disabled = !hasFile;
}

async function readClientPropertiesFile(file) {
  return new Promise((resolve, reject) => {
    if (!file) {
      reject(new Error("No client properties file selected."));
      return;
    }
    const reader = new FileReader();
    reader.onload = () => {
      const result = reader.result;
      if (typeof result === "string") {
        resolve(result);
      } else if (result instanceof ArrayBuffer) {
        try {
          if (typeof TextDecoder === "function") {
            const decoder = new TextDecoder("utf-8");
            resolve(decoder.decode(result));
          } else {
            const bytes = new Uint8Array(result);
            let text = "";
            for (let i = 0; i < bytes.length; i += 1) {
              text += String.fromCharCode(bytes[i]);
            }
            resolve(text);
          }
        } catch (err) {
          reject(err);
        }
      } else {
        resolve(String(result || ""));
      }
    };
    reader.onerror = () => {
      reject(reader.error || new Error("Failed to read client properties file."));
    };
    reader.readAsText(file);
  });
}

function parseClientPropertiesText(text) {
  if (typeof text !== "string") {
    return {};
  }
  const result = {};
  const lines = text.split(/\r?\n/);
  lines.forEach((line) => {
    if (typeof line !== "string") return;
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith("#") || trimmed.startsWith("//")) {
      return;
    }
    const delimiterIndex = (() => {
      const eqIndex = trimmed.indexOf("=");
      if (eqIndex >= 0) return eqIndex;
      const colonIndex = trimmed.indexOf(":");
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

function resetRegistrySchemaSelect(placeholderText) {
  if (!registrySchemaSelect) return;
  registryState.availableVersions = [];
  registryState.selectedVersion = "";
  registryState.versionDetails = [];
  const resolvedPlaceholder = placeholderText
    || (hasRegistrySession() ? "Select schema…" : "Connect to load schema…");
  registrySchemaSelect.innerHTML = "";
  const option = document.createElement("option");
  option.value = "";
  option.textContent = resolvedPlaceholder;
  option.disabled = true;
  option.selected = true;
  registrySchemaSelect.appendChild(option);
  registrySchemaSelect.disabled = true;
  registrySchemaSelect.setAttribute("aria-disabled", "true");
  updateSchemaMetadataDisplay(null);
}

function handleClientPropsFileChange() {
  updateClientLoadButtonState();
  resetRegistryWorkflow();
  if (btnConnect) {
    btnConnect.disabled = true;
  }

  const file = clientPropsInput && clientPropsInput.files && clientPropsInput.files[0];
  if (!file) {
    setStatus("Upload Schema Registry client properties to get started.", "info");
    return;
  }

  registryState.lastLoadedFileName = file.name || "";
  setStatus(`Ready to load ${registryState.lastLoadedFileName}. Click Load.`, "info");
}

async function handleClientPropsLoadClick() {
  if (!clientPropsInput || !clientPropsInput.files || clientPropsInput.files.length === 0) {
    setStatus("Pick a client properties file before clicking Load.", "err");
    return;
  }

  const file = clientPropsInput.files[0];
  resetRegistryWorkflow({ keepProperties: true });
  registryState.propertiesText = null;
  registryState.lastLoadedFileName = file.name || "";
  if (btnClientLoad) {
    btnClientLoad.disabled = true;
  }

  if (btnConnect) {
    btnConnect.disabled = true;
  }

  setStatus(`Reading ${file.name || "client.properties"}…`, "info");

  try {
    const text = await readClientPropertiesFile(file);
    if (!text || !text.trim()) {
      registryState.propertiesText = null;
      registryState.clientProperties = {};
      if (btnConnect) btnConnect.disabled = true;
      setStatus("Client properties file was empty.", "err");
      return;
    }

    registryState.propertiesText = text;
    registryState.clientProperties = parseClientPropertiesText(text);
    registryState.sessionId = null;
    registryState.sessionMeta = null;
    if (btnConnect) btnConnect.disabled = false;
    setStatus(`Loaded client properties from ${registryState.lastLoadedFileName}. Click Connect to continue.`, "info");
  } catch (err) {
    console.error("Failed to read client properties file:", err);
    registryState.propertiesText = null;
    registryState.lastLoadedFileName = "";
    if (btnConnect) btnConnect.disabled = true;
    setStatus("Failed to read client properties file.", "err");
  } finally {
    updateClientLoadButtonState();
  }
}

async function handleRegistryConnectClick() {
  if (!API_ENDPOINTS.session) {
    setStatus("Schema Registry session endpoint is unavailable.", "err");
    return;
  }

  const propertiesText = registryState.propertiesText;
  if (!propertiesText || !propertiesText.trim()) {
    setStatus("Load a client properties file before connecting.", "err");
    return;
  }

  if (btnConnect) {
    btnConnect.disabled = true;
  }

  clearUI();
  resetRegistrySchemaSelect();
  registryState.selectedSubject = "";
  setStatus("Connecting to Schema Registry…", "info");

  try {
    const response = await fetch(API_ENDPOINTS.session, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ properties: propertiesText }),
    });

    let payload = null;
    try {
      payload = await response.json();
    } catch (err) {
      console.error("Failed to parse session response JSON:", err);
      setStatus("Invalid response from Schema Registry session endpoint.", "err");
      return;
    }

    if (!response.ok) {
      const message = payload && typeof payload === "object" && payload.error
        ? payload.error
        : "Failed to create Schema Registry session.";
      setStatus(message, "err");
      return;
    }

    const session = payload && typeof payload === "object" ? payload.session : null;
    const subjects = payload && Array.isArray(payload.subjects) ? payload.subjects : [];
    registryState.sessionId = session && typeof session.id === "string" ? session.id : null;
    registryState.sessionMeta = session || null;

    populateRegistrySubjects(subjects);
    resetRegistrySchemaSelect();

    if (registryState.sessionId) {
      const label = (session && session.url) ? session.url : "Schema Registry";
      const clientLabel = (() => {
        const raw = session && typeof session.client_id === "string" ? session.client_id.trim() : "";
        return raw ? ` (client: ${raw})` : "";
      })();
      if (isKafkaConsumer) {
        setStatus(`Connected to ${label}${clientLabel}. Select a topic to subscribe when ready.`, "ok");
      } else {
        setStatus(`Connected to ${label}${clientLabel}. Select a subject to load its schema.`, "ok");
      }
    } else {
      setStatus(isKafkaConsumer
        ? "Connected. Select a topic to subscribe when ready."
        : "Connected. Select a subject to load its schema.", "ok");
    }
  } catch (err) {
    console.error("Failed to create Schema Registry session:", err);
    setStatus("Network error while creating Schema Registry session.", "err");
  } finally {
    if (btnConnect) {
      btnConnect.disabled = false;
    }
  }
}

function populateRegistrySubjects(subjects) {
  if (!registrySubjectSelect) return;
  const previous = registrySubjectSelect.value;
  const candidates = Array.isArray(subjects) ? subjects : [];
  const unique = Array.from(new Set(candidates
    .filter((s) => typeof s === "string")
    .map((s) => s.trim())
    .filter((s) => s.length > 0)));
  unique.sort((a, b) => a.localeCompare(b));

  const sessionActive = hasRegistrySession();

  registrySubjectSelect.innerHTML = "";
  const placeholder = document.createElement("option");
  placeholder.value = "";
  placeholder.disabled = true;
  placeholder.selected = true;
  if (!sessionActive) {
    placeholder.textContent = "Connect to list subjects…";
  } else if (unique.length === 0) {
    placeholder.textContent = "No subjects available";
  } else {
    placeholder.textContent = "Select subject…";
  }
  registrySubjectSelect.appendChild(placeholder);

  let matched = "";
  if (sessionActive) {
    unique.forEach((subject) => {
      const opt = document.createElement("option");
      opt.value = subject;
      opt.textContent = subject;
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
  registrySubjectSelect.disabled = !canSelect;
  if (registrySubjectSelect.disabled) {
    registrySubjectSelect.setAttribute("aria-disabled", "true");
  } else {
    removeAttributeIfPossible(registrySubjectSelect, "aria-disabled");
  }
  if (!sessionActive) {
    resetRegistrySchemaSelect();
    registryState.selectedSubject = "";
  } else if (unique.length === 0) {
    resetRegistrySchemaSelect("No schema available");
    registryState.selectedSubject = "";
  } else if (matched) {
    registryState.selectedSubject = matched;
  } else {
    registryState.selectedSubject = "";
  }

  if (usesKafkaWorkflow) {
    if (!sessionActive || unique.length === 0) {
      resetKafkaTopicSuggestions({ clearInput: true });
      if (isKafkaProducer) {
        applyKafkaTopicSuggestionForSubject("");
      } else if (isKafkaConsumer) {
        syncConsumerControls();
      }
    } else {
      if (isKafkaProducer) {
        applyKafkaTopicSuggestionForSubject(registryState.selectedSubject);
      }
      refreshKafkaTopics(unique).catch((err) => {
        console.error("Failed to refresh Kafka topics:", err);
      });
    }
  }
}

async function refreshRegistrySubjects() {
  if (!usesRegistryIntegration || !API_ENDPOINTS.subjects || !hasRegistrySession()) return;
  try {
    const endpoint = buildUrlWithParams(API_ENDPOINTS.subjects, { session: registryState.sessionId });
    const res = await fetch(endpoint, { headers: { "Accept": "application/json" } });
    let data = null;
    try {
      data = await res.json();
    } catch (err) {
      console.error("Failed to parse subjects response JSON:", err);
      setStatus("Invalid response while listing registry subjects.", "err");
      return;
    }

    if (!res.ok) {
      const message = data && typeof data === "object" && data.error
        ? data.error
        : "Failed to list registry subjects.";
      setStatus(message, "err");
      return;
    }

    if (data && Array.isArray(data.subjects)) {
      populateRegistrySubjects(data.subjects);
    } else {
      setStatus("Registry subjects response missing list.", "err");
    }
  } catch (err) {
    console.error("Failed to fetch registry subjects:", err);
    setStatus("Network error while fetching registry subjects.", "err");
  }
}

function buildVersionDetailFromMetadata(metadata) {
  if (!metadata || typeof metadata !== "object") return null;
  const rawVersion = metadata.version ?? metadata.schema_version ?? metadata.schemaVersion;
  if (rawVersion === undefined || rawVersion === null || rawVersion === "") return null;
  const versionNumber = parseInt(String(rawVersion), 10);
  if (Number.isNaN(versionNumber)) return null;

  const detail = { version: versionNumber };

  const idCandidate = metadata.schema_id ?? metadata.schemaId ?? metadata.id;
  if (idCandidate !== undefined && idCandidate !== null && idCandidate !== "") {
    detail.schemaId = idCandidate;
  }

  const typeCandidate = metadata.schema_type ?? metadata.schemaType;
  if (typeof typeCandidate === "string" && typeCandidate.trim()) {
    detail.schemaType = typeCandidate;
  }

  const nameCandidate = metadata.name;
  if (typeof nameCandidate === "string" && nameCandidate.trim()) {
    detail.name = nameCandidate.trim();
  }

  return detail;
}

function updateRegistrySchemaSelect(loadData, requestedVersion) {
  if (!registrySchemaSelect) return;
  const metadata = loadData && typeof loadData.metadata === "object" ? loadData.metadata : {};
  updateSchemaMetadataDisplay(metadata);

  const resolvedRaw = metadata && metadata.version !== undefined ? metadata.version
    : (metadata && metadata.schema_version !== undefined ? metadata.schema_version : null);
  const resolvedVersion = (resolvedRaw !== undefined && resolvedRaw !== null && resolvedRaw !== "")
    ? String(resolvedRaw)
    : "";

  const detailFromMetadata = buildVersionDetailFromMetadata(metadata);

  if (resolvedVersion) {
    const current = registryState.availableVersions.slice();
    const asNumber = Number.parseInt(resolvedVersion, 10);
    const detailUpdates = detailFromMetadata ? [detailFromMetadata] : [];
    if (!Number.isNaN(asNumber) && !current.includes(asNumber)) {
      current.push(asNumber);
      current.sort((a, b) => a - b);
      populateRegistrySchemaSelectWithVersions(current, { selected: resolvedVersion, details: detailUpdates });
      return;
    }
    if (detailUpdates.length > 0) {
      populateRegistrySchemaSelectWithVersions(current, { selected: resolvedVersion, details: detailUpdates });
      return;
    }
    setRegistrySchemaSelectValue(resolvedVersion);
    return;
  }

  if (requestedVersion) {
    const desired = String(requestedVersion);
    if (detailFromMetadata) {
      populateRegistrySchemaSelectWithVersions(
        registryState.availableVersions.slice(),
        { selected: desired, details: [detailFromMetadata] },
      );
      return;
    }
    if (desired && Array.from(registrySchemaSelect.options).some((opt) => opt.value === desired)) {
      setRegistrySchemaSelectValue(desired);
      return;
    }
    if (desired === "latest" && registryState.availableVersions.length > 0) {
      setRegistrySchemaSelectValue("latest");
    }
    return;
  }

  if (detailFromMetadata) {
    populateRegistrySchemaSelectWithVersions(
      registryState.availableVersions.slice(),
      { details: [detailFromMetadata] },
    );
  }
}

async function loadRegistrySubject(subject, version) {
  if (!subject) {
    clearUI();
    if (!CURRENT.kind) {
      setStatus("Select a subject to load its schema.", "info");
    }
    resetRegistrySchemaSelect();
    registryState.selectedSubject = "";
    return { ok: false };
  }

  if (!hasRegistrySession()) {
    setStatus("Connect to the Schema Registry before selecting a subject.", "err");
    resetRegistrySchemaSelect();
    return { ok: false };
  }

  const requestedVersion = version !== undefined && version !== null
    ? String(version)
    : (registryState.selectedVersion || "");
  if (requestedVersion) {
    registryState.selectedVersion = requestedVersion;
  }

  clearUI();
  if (registrySchemaSelect) {
    registrySchemaSelect.disabled = true;
  }
  const versionLabel = requestedVersion
    ? (requestedVersion === "latest" ? " (latest version)" : ` (version ${requestedVersion})`)
    : "";
  setStatus(`Loading schema for “${subject}”${versionLabel}…`, "info");
  try {
    const payload = {
      subject,
      session: registryState.sessionId,
    };
    if (requestedVersion) {
      payload.version = requestedVersion;
    }
    const res = await fetch(API_ENDPOINTS.load, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload)
    });
    const outcome = await handleLoadResponse(res);
    if (!outcome || !outcome.ok) {
      if (!registryState.availableVersions.length) {
        resetRegistrySchemaSelect();
      }
      return outcome || { ok: false };
    }
    updateRegistrySchemaSelect(outcome.data, requestedVersion);
    registryState.selectedSubject = subject;
    return outcome;
  } catch (err) {
    console.error(`Failed to load registry subject ${subject}:`, err);
    setStatus(`Network error while loading subject “${subject}”.`, "err");
    if (!registryState.availableVersions.length) {
      resetRegistrySchemaSelect();
    }
    return { ok: false, error: err };
  } finally {
    if (registrySchemaSelect) {
      registrySchemaSelect.disabled = false;
      if (registryState.selectedVersion) {
        setRegistrySchemaSelectValue(registryState.selectedVersion);
      }
    }
  }
}

function initializeRegistryIntegration() {
  if (!usesRegistryIntegration) return;

  resetRegistrySchemaSelect();
  populateRegistrySubjects([]);
  updateClientLoadButtonState();

  if (clientPropsInput) {
    clientPropsInput.addEventListener("change", handleClientPropsFileChange);
  }
  if (btnClientLoad) {
    btnClientLoad.addEventListener("click", handleClientPropsLoadClick);
  }
  if (btnConnect) {
    btnConnect.addEventListener("click", handleRegistryConnectClick);
  }

  if (registrySubjectSelect && (isKafkaProducer || isRegistryViewer || isKafkaConsumer)) {
    registrySubjectSelect.addEventListener("change", async (event) => {
      const previousSubject = typeof registryState.selectedSubject === "string"
        ? registryState.selectedSubject.trim()
        : "";
      const subject = event.target && event.target.value ? event.target.value.trim() : "";
      registryState.selectedSubject = subject;
      registryState.selectedVersion = "";
      registryState.subjectManuallySelected = Boolean(subject);
      if (isKafkaProducer) {
        if (subject !== previousSubject) {
          if (kafkaTopicInput) {
            kafkaTopicInput.value = "";
            if (kafkaTopicInput.dataset) {
              kafkaTopicInput.dataset.autoTopic = "";
            }
          }
          if (kafkaPartitionInput) {
            resetKafkaPartitionSelect();
          }
          if (kafkaKeyInput) {
            kafkaKeyInput.value = "";
          }
        }
        applyKafkaTopicSuggestionForSubject(subject);
      }
      if (isKafkaConsumer && subject) {
        consumerState.partitionManuallySelected = false;
      }
      if (!subject) {
        clearUI();
        resetRegistrySchemaSelect();
        if (!CURRENT.kind && hasRegistrySession()) {
          setStatus("Select a subject to load its schema.", "info");
        }
        return;
      }

      clearUI();
      resetRegistrySchemaSelect("Loading schema versions…");
      setStatus(`Loading schema versions for “${subject}”…`, "info");

      const result = await fetchRegistrySubjectVersions(subject);
      if (!result || !result.ok) {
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

      const selectedVersion = registrySchemaSelect.value || (result.versions.length > 0 ? "latest" : "");
      if (!selectedVersion) {
        return;
      }

      registryState.selectedVersion = selectedVersion;
      await loadRegistrySubject(subject, selectedVersion);
    });
  }

  if (registrySchemaSelect && (isKafkaProducer || isRegistryViewer)) {
    registrySchemaSelect.addEventListener("change", async (event) => {
      const versionValue = event.target && event.target.value ? event.target.value : "";
      if (!versionValue) {
        return;
      }
      if (!registryState.selectedSubject) {
        setStatus("Select a subject to load its schema.", "err");
        return;
      }
      if (versionValue === registryState.selectedVersion && CURRENT.metadata && CURRENT.metadata.version !== undefined) {
        const currentVersion = String(CURRENT.metadata.version);
        if (currentVersion === versionValue) {
          return;
        }
      }
      registryState.selectedVersion = versionValue;
      await loadRegistrySubject(registryState.selectedSubject, versionValue);
    });
  }

  if (!CURRENT.kind) {
    setStatus("Upload Schema Registry client properties to get started.", "info");
  }
}

initializeRegistryIntegration();

function clearUI() {
  releaseAppPropsMessageHeaderLocks({ silent: true });
  clearConsumerRenderedMessage({ preserveMetadata: false, clearBuffer: true });
  recordSummaryState.recordPaths = new Set();
  recordSummaryState.descendantsByPath = new Map();
  CURRENT.collapsedPaths = new Set();
  if (consumerState) {
    clearConsumerNextAutoPollTimer();
    consumerState.groupId = "";
    consumerState.partitionManuallySelected = false;
    consumerState.canRequestNext = false;
    consumerState.awaitingNextRecord = false;
  }
  updateSchemaMetadataDisplay(null);
  if (typeof renderMergedFormTree === "function") {
    renderMergedFormTree();
  }
}

function escapeHtml(value) {
  if (value === undefined || value === null) return "";
  return String(value)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

