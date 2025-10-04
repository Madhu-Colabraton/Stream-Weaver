/* app.js loaded */
console.log("app.js loaded v18 (http debug)");

// ---------- State ----------
let CURRENT = {
  kind: null,
  ast: null,
  flattened_schema: null,
  fields: null,
  seedBase: 0,
  metadata: {},
  appProperties: null,
  collapsedPaths: new Set(),
};

// ---------- DOM ----------
const fileInput        = document.getElementById("fileInput");
const schemaUrl        = document.getElementById("schemaUrl");
const btnLoad          = document.getElementById("btnLoad");
const btnRegenerate    = document.getElementById("btnRegenerate");
const btnExport        = document.getElementById("btnExport");
const btnSend          = document.getElementById("btnSend");
const statusMsg        = document.getElementById("statusMsg");
const treePane         = document.getElementById("treePane");
const kafkaMessagePreview = document.getElementById("kafkaMessagePreview");
const kafkaPreviewTooltip = document.getElementById("kafkaPreviewTooltip");
const kafkaMessageIdLabel = document.getElementById("kafkaMessageIdLabel");
const kafkaPreviewSection = (typeof document !== "undefined"
  && typeof document.querySelector === "function")
  ? document.querySelector(".preview-section")
  : null;
const kafkaPreviewToggle = document.getElementById("kafkaPreviewToggle");
const kafkaOffsetModeInput = document.getElementById("kafkaOffsetMode");
let kafkaPreviewToggleHoverActive = false;
let kafkaPreviewTooltipHoverActive = false;
let kafkaPreviewPinnedActive = false;
let consumerState;
const KAFKA_PREVIEW_PLACEHOLDER = "// Kafka payload preview will appear here.";
const KAFKA_PREVIEW_ERROR_TEXT = "Unable to render payload preview.";

function applyKafkaPreviewText(text) {
  if (!kafkaMessagePreview) return;
  kafkaMessagePreview.textContent = text;
  kafkaMessagePreview.scrollTop = 0;
  kafkaMessagePreview.scrollLeft = 0;
}

function normaliseMessageIdValue(messageId) {
  if (Number.isInteger(messageId)) {
    return messageId;
  }
  if (typeof messageId === "bigint") {
    return messageId;
  }
  if (typeof messageId === "string") {
    const trimmed = messageId.trim();
    if (!trimmed) {
      return null;
    }
    const parsed = Number(trimmed);
    if (Number.isInteger(parsed)) {
      return parsed;
    }
    return trimmed;
  }
  return null;
}

function updateKafkaMessageIdLabel(messageId) {
  if (!kafkaMessageIdLabel) {
    return;
  }

  const normalizedId = normaliseMessageIdValue(messageId);

  if (normalizedId === null || normalizedId === undefined || normalizedId === "") {
    kafkaMessageIdLabel.textContent = "";
    if ("hidden" in kafkaMessageIdLabel) {
      kafkaMessageIdLabel.hidden = true;
    }
    kafkaMessageIdLabel.setAttribute("hidden", "");
    kafkaMessageIdLabel.setAttribute("aria-hidden", "true");
    return;
  }

  const labelText = typeof normalizedId === "bigint"
    ? `Message ID: ${normalizedId.toString()}`
    : `Message ID: ${String(normalizedId)}`;
  kafkaMessageIdLabel.textContent = labelText;
  if ("hidden" in kafkaMessageIdLabel) {
    kafkaMessageIdLabel.hidden = false;
  }
  removeAttributeIfPossible(kafkaMessageIdLabel, "hidden");
  kafkaMessageIdLabel.setAttribute("aria-hidden", "false");
}

function clearKafkaPreview() {
  applyKafkaPreviewText(KAFKA_PREVIEW_PLACEHOLDER);
  if (kafkaMessagePreview) {
    if (kafkaMessagePreview.dataset && "tip" in kafkaMessagePreview.dataset) {
      delete kafkaMessagePreview.dataset.tip;
    }
    removeAttributeIfPossible(kafkaMessagePreview, "data-tip");
    if (kafkaMessagePreview.classList && typeof kafkaMessagePreview.classList.remove === "function") {
      kafkaMessagePreview.classList.remove("has-tip");
    }
  }
  updateKafkaMessageIdLabel(null);
  setKafkaPreviewTip("");
}

function removeAttributeIfPossible(element, attribute) {
  if (!element || !attribute) {
    return;
  }
  if (typeof element.removeAttribute === "function") {
    element.removeAttribute(attribute);
    return;
  }
  if (attribute === "hidden") {
    if ("hidden" in element) {
      element.hidden = false;
    }
    return;
  }
  if (attribute === "disabled") {
    if ("disabled" in element) {
      element.disabled = false;
    }
    return;
  }
  if (attribute.startsWith("aria-")) {
    if (typeof element.setAttribute === "function") {
      element.setAttribute(attribute, "false");
    }
  }
}

function clearConsumerRenderedMessage({ preserveMetadata = true, clearBuffer = false } = {}) {
  resetMergedFormState();
  if (treePane) {
    treePane.innerHTML = "";
    treePane.setAttribute("hidden", "");
  }
  CURRENT.kind = null;
  CURRENT.fields = null;
  CURRENT.ast = null;
  CURRENT.flattened_schema = null;
  CURRENT.seedBase = 0;
  if (!preserveMetadata) {
    CURRENT.metadata = {};
  }
  if (clearBuffer) {
    clearConsumerMessageBuffer();
  }
  if (consumerState) {
    consumerState.renderedMessageActive = false;
    consumerState.renderedPreviewText = "";
    consumerState.renderedPreviewTip = "";
    consumerState.renderedMessageValue = null;
    consumerState.renderedMessageId = null;
  }
  refreshRecordSummarySnapshots();
  clearKafkaPreview();
  syncTreeDependentActionAvailability(false);
  refreshAppPropertiesBindings({ silent: true });
}

function updateKafkaPreviewTooltipVisibility() {
  if (!kafkaPreviewTooltip || !kafkaPreviewSection) {
    return;
  }

  const tipText = kafkaPreviewTooltip.textContent || "";
  const hasContent = tipText.trim().length > 0;
  const shouldShow = hasContent && (
    kafkaPreviewPinnedActive
    || kafkaPreviewToggleHoverActive
    || kafkaPreviewTooltipHoverActive
  );

  if (kafkaPreviewToggle) {
    if (typeof kafkaPreviewToggle.disabled === "boolean") {
      kafkaPreviewToggle.disabled = !hasContent;
    } else if (!hasContent && typeof kafkaPreviewToggle.setAttribute === "function") {
      kafkaPreviewToggle.setAttribute("disabled", "");
    } else if (hasContent) {
      removeAttributeIfPossible(kafkaPreviewToggle, "disabled");
    }
    kafkaPreviewToggle.setAttribute("aria-expanded", shouldShow ? "true" : "false");
    if (typeof kafkaPreviewToggle.classList?.toggle === "function") {
      kafkaPreviewToggle.classList.toggle("is-active", shouldShow);
    }
  }

  kafkaPreviewTooltip.setAttribute("aria-hidden", shouldShow ? "false" : "true");
  if (shouldShow) {
    kafkaPreviewSection.classList.add("showing-preview-tip");
  } else {
    kafkaPreviewSection.classList.remove("showing-preview-tip");
  }
}

function setKafkaPreviewPinned(nextState) {
  const desired = Boolean(nextState);
  if (kafkaPreviewPinnedActive === desired) {
    return;
  }
  kafkaPreviewPinnedActive = desired;
  updateKafkaPreviewTooltipVisibility();
}

function syncKafkaPreviewTooltipText(tipText) {
  if (!kafkaPreviewTooltip) {
    return;
  }

  const safeText = typeof tipText === "string" ? tipText : "";
  kafkaPreviewTooltip.textContent = safeText;

  if (!safeText.trim()) {
    setKafkaPreviewPinned(false);
    kafkaPreviewToggleHoverActive = false;
    kafkaPreviewTooltipHoverActive = false;
    if (
      typeof document !== "undefined" &&
      document.activeElement === kafkaPreviewTooltip &&
      kafkaMessagePreview &&
      typeof kafkaMessagePreview.focus === "function"
    ) {
      kafkaMessagePreview.focus();
    }
  }

  updateKafkaPreviewTooltipVisibility();
}

function setKafkaPreviewTip(tipText) {
  syncKafkaPreviewTooltipText(tipText);
}

function cloneConsumerPreviewValue(value, seen) {
  if (value === null || typeof value !== "object") {
    return value;
  }

  if (typeof structuredClone === "function") {
    try {
      return structuredClone(value);
    } catch {
      // Ignore structuredClone failures and fall back to manual cloning.
    }
  }

  const memo = typeof WeakMap === "function" ? new WeakMap() : new Map();
  const hasArrayBuffer = typeof ArrayBuffer !== "undefined";

  const cloneDeep = (input) => {
    if (input === null || typeof input !== "object") {
      return input;
    }

    if (memo.has(input)) {
      return memo.get(input);
    }

    if (Array.isArray(input)) {
      const arr = new Array(input.length);
      memo.set(input, arr);
      for (let i = 0; i < input.length; i += 1) {
        arr[i] = cloneDeep(input[i]);
      }
      return arr;
    }

    if (input instanceof Date) {
      const copy = new Date(input.getTime());
      memo.set(input, copy);
      return copy;
    }

    if (input instanceof RegExp) {
      const copy = new RegExp(input.source, input.flags);
      memo.set(input, copy);
      return copy;
    }

    if (hasArrayBuffer && typeof ArrayBuffer.isView === "function" && ArrayBuffer.isView(input)) {
      const Ctor = input.constructor;
      try {
        const copy = new Ctor(input);
        memo.set(input, copy);
        return copy;
      } catch {
        if (typeof input.slice === "function") {
          try {
            const copy = input.slice();
            memo.set(input, copy);
            return copy;
          } catch {
            // ignore typed array slice failures
          }
        }
      }
    }

    if (hasArrayBuffer && input instanceof ArrayBuffer && typeof input.slice === "function") {
      const copy = input.slice(0);
      memo.set(input, copy);
      return copy;
    }

    if (input instanceof Map) {
      const mapClone = new Map();
      memo.set(input, mapClone);
      input.forEach((mapValue, mapKey) => {
        const clonedKey = (mapKey && typeof mapKey === "object") ? cloneDeep(mapKey) : mapKey;
        mapClone.set(clonedKey, cloneDeep(mapValue));
      });
      return mapClone;
    }

    if (input instanceof Set) {
      const setClone = new Set();
      memo.set(input, setClone);
      input.forEach((item) => {
        setClone.add(cloneDeep(item));
      });
      return setClone;
    }

    const proto = Object.getPrototypeOf(input);
    const objectTag = Object.prototype.toString.call(input);
    const isPlainObject = proto === Object.prototype
      || proto === null
      || objectTag === "[object Object]";
    if (isPlainObject) {
      const obj = {};
      memo.set(input, obj);
      const keys = Object.keys(input);
      for (let i = 0; i < keys.length; i += 1) {
        const key = keys[i];
        obj[key] = cloneDeep(input[key]);
      }
      return obj;
    }

    try {
      const jsonClone = JSON.parse(JSON.stringify(input));
      memo.set(input, jsonClone);
      return jsonClone;
    } catch {
      // ignore JSON clone failures and fall through to returning the original reference
    }

    return input;
  };

  return cloneDeep(value);
}

function stringifyJsonValue(value, space = undefined) {
  if (typeof JSON !== "object" || typeof JSON.stringify !== "function") {
    return null;
  }

  const seen = typeof WeakSet === "function" ? new WeakSet() : new Set();

  const register = (candidate) => {
    if (!candidate || typeof candidate !== "object") {
      return false;
    }
    if (seen.has(candidate)) {
      return true;
    }
    seen.add(candidate);
    return false;
  };

  try {
    return JSON.stringify(value, function stringifyPreviewReplacer(key, nestedValue) {
      if (typeof nestedValue === "bigint") {
        return nestedValue.toString();
      }
      if (nestedValue && typeof nestedValue === "object") {
        if (register(nestedValue)) {
          return "[Circular]";
        }
      }
      return nestedValue;
    }, space);
  } catch {
    return null;
  }
}

function stringifyConsumerPreviewValue(value, space = undefined) {
  return stringifyJsonValue(value, space);
    if (seen.has(input)) {
      return seen.get(input);
    }

    if (input instanceof Date) {
      return new Date(input.getTime());
    }
    if (input instanceof RegExp) {
      return new RegExp(input);
    }
    if (input instanceof Map) {
      const mapClone = new Map();
      seen.set(input, mapClone);
      for (const [key, mapValue] of input.entries()) {
        mapClone.set(key, cloneRecursive(mapValue));
      }
      return mapClone;
    }
    if (input instanceof Set) {
      const setClone = new Set();
      seen.set(input, setClone);
      for (const item of input.values()) {
        setClone.add(cloneRecursive(item));
      }
      return setClone;
    }
    if (Array.isArray(input)) {
      const arrayClone = [];
      seen.set(input, arrayClone);
      for (let index = 0; index < input.length; index += 1) {
        arrayClone[index] = cloneRecursive(input[index]);
      }
      return arrayClone;
    }

    const objectClone = {};
    seen.set(input, objectClone);
    for (const key of Object.keys(input)) {
      objectClone[key] = cloneRecursive(input[key]);
    }
    return objectClone;
  }

  try {
    return cloneRecursive(value);
  } catch {
    return value;
      /* ignore structuredClone failures and fall back to manual cloning */
    }
    if ("value" in descriptor) {
      descriptor.value = cloneConsumerPreviewValue(descriptor.value, visited);
    }
    Object.defineProperty(clonedObject, key, descriptor);
  }

  return clonedObject;
  const seen = new WeakMap();

  function cloneDeep(source) {
    if (source === null || typeof source !== "object") {
      return source;
    }

    if (seen.has(source)) {
      return seen.get(source);
    }

    if (source instanceof Date) {
      const copy = new Date(source.getTime());
      seen.set(source, copy);
      return copy;
    }

    if (source instanceof RegExp) {
      const copy = new RegExp(source);
      seen.set(source, copy);
      return copy;
    }

    if (source instanceof Map) {
      const copy = new Map();
      seen.set(source, copy);
      source.forEach((mapValue, key) => {
        copy.set(key, cloneDeep(mapValue));
      });
      return copy;
    }

    if (source instanceof Set) {
      const copy = new Set();
      seen.set(source, copy);
      source.forEach((setValue) => {
        copy.add(cloneDeep(setValue));
      });
      return copy;
    }

    if (ArrayBuffer.isView(source)) {
      if (typeof source.slice === "function") {
        const copy = source.slice();
        seen.set(source, copy);
        return copy;
      }
      const buffer = source.buffer.slice(0);
      const copy = new source.constructor(buffer, source.byteOffset, source.length ?? source.byteLength);
      seen.set(source, copy);
      return copy;
    }

    if (source instanceof ArrayBuffer) {
      const copy = source.slice(0);
      seen.set(source, copy);
      return copy;
    }

    if (Array.isArray(source)) {
      const copy = [];
      seen.set(source, copy);
      for (let index = 0; index < source.length; index += 1) {
        copy[index] = cloneDeep(source[index]);
      }
      return copy;
    }

    const prototype = Object.getPrototypeOf(source);
    const copy = Object.create(prototype === null ? null : prototype);
    seen.set(source, copy);
    for (const key of Reflect.ownKeys(source)) {
      const descriptor = Object.getOwnPropertyDescriptor(source, key);
      if (!descriptor) {
        continue;
      }
      if ("value" in descriptor) {
        descriptor.value = cloneDeep(descriptor.value);
      }
      Object.defineProperty(copy, key, descriptor);
    }
    return copy;
  }

  return cloneDeep(value);
}

function refreshKafkaConsumerPreview() {
  if (!consumerState || !consumerState.renderedMessageActive) {
    if (consumerState) {
      consumerState.renderedPreviewText = "";
      consumerState.renderedPreviewTip = "";
      consumerState.renderedMessageValue = null;
      consumerState.renderedMessageId = null;
    }
    clearKafkaPreview();
    updateKafkaMessageIdLabel(null);
    return { ok: false, reason: "no-message" };
  }

  const previewText = typeof consumerState.renderedPreviewText === "string"
    ? consumerState.renderedPreviewText
    : "";
  applyKafkaPreviewText(previewText);

  const tipText = typeof consumerState.renderedPreviewTip === "string"
    ? consumerState.renderedPreviewTip
    : "";
  setKafkaPreviewTip(tipText);

  updateKafkaMessageIdLabel(consumerState.renderedMessageId);

  const payloadClone = cloneConsumerPreviewValue(consumerState.renderedMessageValue);

  return {
    ok: true,
    payload: payloadClone,
    messageId: consumerState.renderedMessageId ?? null,
  };
}

function refreshKafkaPreview() {
  if (!usesKafkaWorkflow) {
    return { ok: false, reason: "not-applicable" };
  }

  if (isKafkaConsumer) {
    return refreshKafkaConsumerPreview();
  }

  if (!CURRENT.kind) {
    clearKafkaPreview();
    return { ok: false, reason: "missing-schema" };
  }

  const subjectSource = CURRENT.metadata?.subject || registryState.selectedSubject || "";
  const subject = typeof subjectSource === "string"
    ? subjectSource.trim()
    : String(subjectSource || "").trim();
  if (!subject) {
    clearKafkaPreview();
    return { ok: false, reason: "missing-subject" };
  }

  const sessionSource = CURRENT.metadata?.session || registryState.sessionId || "";
  const sessionId = typeof sessionSource === "string"
    ? sessionSource.trim()
    : String(sessionSource || "").trim();
  if (!sessionId) {
    clearKafkaPreview();
    return { ok: false, reason: "missing-session" };
  }

  let instance;
  try {
    instance = buildInstanceFromForm();
  } catch (err) {
    const coercionErrors = Array.isArray(err?.coercionErrors) ? err.coercionErrors : [];
    const primaryError = coercionErrors.length > 0 ? coercionErrors[0] : null;
    const message = primaryError?.message || "Failed to prepare message payload.";
    applyKafkaPreviewText(KAFKA_PREVIEW_ERROR_TEXT);
    setKafkaPreviewTip(message || "");
    if (coercionErrors.length > 0) {
      return { ok: false, reason: "coercion-error", message, coercionErrors };
    }
    console.error("Failed to build message payload:", err);
    return { ok: false, reason: "build-error", message, error: err };
  }

  const payload = {
    subject,
    instance,
    session: sessionId,
  };

  const versionSource = CURRENT.metadata?.version ?? registryState.selectedVersion;
  if (versionSource !== undefined && versionSource !== null && versionSource !== "") {
    payload.version = versionSource;
  }

  const kafkaOptions = {};
  const topicValue = kafkaTopicInput && typeof kafkaTopicInput.value === "string"
    ? kafkaTopicInput.value.trim()
    : "";
  if (topicValue) {
    kafkaOptions.topic = topicValue;
  }

  const partitionValueRaw = kafkaPartitionInput && typeof kafkaPartitionInput.value === "string"
    ? kafkaPartitionInput.value.trim()
    : "";
  if (partitionValueRaw !== "") {
    const parsedPartition = normalisePartitionCount(partitionValueRaw);
    if (parsedPartition === null) {
      applyKafkaPreviewText(KAFKA_PREVIEW_ERROR_TEXT);
      const errorMessage = "Kafka partition must be a non-negative integer.";
      setKafkaPreviewTip(errorMessage);
      return { ok: false, reason: "invalid-partition", message: errorMessage };
    }
    kafkaOptions.partition = parsedPartition;
  }

  const keyValue = kafkaKeyInput && typeof kafkaKeyInput.value === "string"
    ? kafkaKeyInput.value.trim()
    : "";
  if (keyValue) {
    kafkaOptions.key = keyValue;
  }

  if (Object.keys(kafkaOptions).length > 0) {
    payload.kafka = kafkaOptions;
  }

  try {
    const compactPayload = stringifyJsonValue(payload);
    const prettyPayload = stringifyJsonValue(payload, 2);
    if (typeof compactPayload !== "string" || typeof prettyPayload !== "string") {
      throw new Error("Unable to serialize payload for preview");
    }
    applyKafkaPreviewText(compactPayload);
    setKafkaPreviewTip(prettyPayload);
  } catch (err) {
    applyKafkaPreviewText(KAFKA_PREVIEW_ERROR_TEXT);
    setKafkaPreviewTip("");
    console.error("Failed to render payload preview:", err);
    return { ok: false, reason: "serialization-error", error: err };
  }

  return { ok: true, payload };
}

function buildPayloadForTransport(previewPayload) {
  if (!previewPayload || typeof previewPayload !== "object") {
    return {};
  }

  const payload = { ...previewPayload };
  if (CURRENT && typeof CURRENT.kind === "string" && CURRENT.kind) {
    payload.kind = CURRENT.kind;
  }
  if (CURRENT && CURRENT.flattened_schema && typeof CURRENT.flattened_schema === "object") {
    payload.flattened_schema = CURRENT.flattened_schema;
  }
  if (CURRENT && CURRENT.metadata && typeof CURRENT.metadata === "object") {
    const clonedMetadata = { ...CURRENT.metadata };
    if (Object.keys(clonedMetadata).length > 0) {
      payload.schema_metadata = clonedMetadata;
    }
  }
  const kafkaHeaderProps = getKafkaHeaderAppProperties();

  if (kafkaHeaderProps && typeof kafkaHeaderProps === "object") {
    const cloned = cloneAppProperties(kafkaHeaderProps);
    if (cloned && Object.keys(cloned).length > 0) {
      payload.app_properties = cloned;
    }
  }

  return payload;
}

function dispatchConsumerEvent(eventName, detail = {}) {
  if (!isKafkaConsumer) {
    return;
  }
  if (typeof window === "undefined" || typeof window.dispatchEvent !== "function") {
    return;
  }
  try {
    const event = new CustomEvent(eventName, { detail });
    window.dispatchEvent(event);
  } catch (err) {
    console.error("Failed to dispatch consumer event:", err);
  }
}

function clearConsumerNextAutoPollTimer() {
  if (!isKafkaConsumer) {
    return;
  }
  const timerId = consumerState.awaitingNextTimerId;
  if (timerId === null) {
    return;
  }
  if (typeof window !== "undefined" && typeof window.clearTimeout === "function") {
    window.clearTimeout(timerId);
  }
  consumerState.awaitingNextTimerId = null;
}

function scheduleConsumerNextAutoPollTimer(options = {}) {
  if (!isKafkaConsumer) {
    return;
  }
  const force = Boolean(options && options.force);
  const explicitDelay = (options && Number.isFinite(options.delayMs))
    ? Math.max(0, options.delayMs)
    : null;
  clearConsumerNextAutoPollTimer();
  if (typeof window === "undefined" || typeof window.setTimeout !== "function") {
    return;
  }
  if (!consumerState.subscribed) {
    return;
  }
  if (!force && (!consumerState.awaitingNextRecord || !consumerState.msgNotifiedToJS)) {
    return;
  }
  if (consumerState.pendingRequest) {
    return;
  }
  if (!API_ENDPOINTS.next) {
    return;
  }
  const derivedDelay = explicitDelay !== null
    ? explicitDelay
    : (Number.isFinite(consumerState.awaitingNextPollMs)
      ? Math.max(0, consumerState.awaitingNextPollMs)
      : CONSUMER_NEXT_AUTO_POLL_DELAY_MS);
  consumerState.awaitingNextTimerId = window.setTimeout(() => {
    consumerState.awaitingNextTimerId = null;
    if (!consumerState.subscribed) {
      return;
    }
    if (!force && (!consumerState.awaitingNextRecord || !consumerState.msgNotifiedToJS)) {
      return;
    }
    if (consumerState.pendingRequest) {
      scheduleConsumerNextAutoPollTimer({ force, delayMs: derivedDelay });
      return;
    }
    const overrides = {};
    const topicCandidate = consumerState.subscribedTopic || getSelectedKafkaTopic();
    if (topicCandidate) {
      overrides.topic = topicCandidate;
    }
    const detail = collectConsumerDispatchDetail(overrides);
    if (!detail.session || !detail.topic) {
      scheduleConsumerNextAutoPollTimer({ force, delayMs: derivedDelay });
      return;
    }
    dispatchConsumerEvent(CONSUMER_EVENT_NAMES.next, { ...detail, auto: true });
  }, derivedDelay);
}

function handleConsumerNextErrorResponse(result) {
  if (!isKafkaConsumer) {
    return;
  }

  const statusCode = typeof result?.status === "number" ? result.status : null;
  const message = typeof result?.error === "string"
    ? result.error
    : extractConsumerErrorMessage(result?.body) || "";
  const normalized = typeof message === "string" ? message.toLowerCase() : "";

  if (statusCode === 404 && normalized.includes("no active subscription")) {
    clearConsumerNextAutoPollTimer();
    consumerState.subscribed = false;
    consumerState.subscribedTopic = "";
    consumerState.partitionManuallySelected = false;
    consumerState.canRequestNext = false;
    consumerState.awaitingNextRecord = false;
    consumerState.msgNotifiedToJS = false;
    consumerState.isAdvancing = false;
    clearConsumerRenderedMessage({ preserveMetadata: false, clearBuffer: true });
    syncConsumerControls();
  }
}

function getConsumerMessageBuffer() {
  if (!isKafkaConsumer) {
    return [];
  }
  if (!Array.isArray(consumerState.messageBuffer)) {
    consumerState.messageBuffer = [];
  }
  return consumerState.messageBuffer;
}

function clearConsumerMessageBuffer() {
  if (!isKafkaConsumer) {
    return;
  }
  const buffer = getConsumerMessageBuffer();
  buffer.length = 0;
}

function bufferConsumerMessage(entry) {
  if (!isKafkaConsumer) {
    return;
  }
  if (!entry || typeof entry !== "object") {
    return;
  }
  const buffer = getConsumerMessageBuffer();
  buffer.push(entry);
  if (buffer.length > CONSUMER_MESSAGE_BUFFER_LIMIT) {
    buffer.splice(0, buffer.length - CONSUMER_MESSAGE_BUFFER_LIMIT);
  }
}

function dequeueConsumerMessage() {
  if (!isKafkaConsumer) {
    return null;
  }
  const buffer = getConsumerMessageBuffer();
  if (buffer.length === 0) {
    return null;
  }
  return buffer.shift() || null;
}

function hasBufferedConsumerMessages() {
  if (!isKafkaConsumer) {
    return false;
  }
  return getConsumerMessageBuffer().length > 0;
}

function normalizeConsumerSequence(raw) {
  if (!isKafkaConsumer) {
    return null;
  }
  if (raw === undefined || raw === null) {
    return null;
  }
  const numeric = Number(raw);
  return Number.isFinite(numeric) ? numeric : null;
}

function isConsumerSequenceStale(sequence) {
  if (!isKafkaConsumer) {
    return false;
  }
  const numeric = normalizeConsumerSequence(sequence);
  if (numeric === null) {
    return false;
  }
  const last = Number.isFinite(consumerState.lastHandledRequestSequence)
    ? consumerState.lastHandledRequestSequence
    : 0;
  return numeric < last;
}

function markConsumerSequenceHandled(sequence) {
  if (!isKafkaConsumer) {
    return;
  }
  const numeric = normalizeConsumerSequence(sequence);
  if (numeric === null) {
    return;
  }
  if (!Number.isFinite(consumerState.lastHandledRequestSequence)) {
    consumerState.lastHandledRequestSequence = numeric;
    return;
  }
  if (numeric > consumerState.lastHandledRequestSequence) {
    consumerState.lastHandledRequestSequence = numeric;
  }
}

function normalizeKafkaOffsetMode(value) {
  const raw = typeof value === "string" ? value.trim().toLowerCase() : "";
  if (!raw) {
    return "latest";
  }
  if (raw === "beginning" || raw === "earliest" || raw === "from_beginning" || raw === "from-beginning") {
    return "beginning";
  }
  if (raw === "resume" || raw === "last_committed" || raw === "last-committed") {
    return "resume";
  }
  return "latest";
}

function getSelectedKafkaTopic() {
  if (!kafkaTopicInput || typeof kafkaTopicInput.value !== "string") {
    return "";
  }
  return kafkaTopicInput.value.trim();
}

function getSelectedKafkaPartition() {
  if (!kafkaPartitionInput || typeof kafkaPartitionInput.value !== "string") {
    return "";
  }
  return kafkaPartitionInput.value.trim();
}

function getSelectedKafkaOffsetMode() {
  if (!kafkaOffsetModeInput || typeof kafkaOffsetModeInput.value !== "string") {
    return "latest";
  }
  return normalizeKafkaOffsetMode(kafkaOffsetModeInput.value);
}

function syncConsumerControls() {
  if (!isKafkaConsumer) {
    return;
  }

  const sessionReady = hasRegistrySession();
  const topicValue = getSelectedKafkaTopic();
  consumerState.selectedTopic = topicValue;
  const partitionValue = getSelectedKafkaPartition();
  consumerState.selectedPartition = partitionValue;
  const hasTopics = Array.isArray(registryState.availableTopics)
    && registryState.availableTopics.length > 0;

  if (kafkaTopicInput) {
    const disableTopic = (
      !sessionReady
      || consumerState.fetchingTopics
      || consumerState.subscribed
      || consumerState.pendingRequest
      || !hasTopics
    );
    kafkaTopicInput.disabled = disableTopic;
    if (disableTopic) {
      kafkaTopicInput.setAttribute("aria-disabled", "true");
    } else {
      removeAttributeIfPossible(kafkaTopicInput, "aria-disabled");
    }
  }

  if (kafkaPartitionInput) {
    const disablePartition = (
      !sessionReady
      || consumerState.fetchingTopics
      || !topicValue
      || consumerState.subscribed
      || consumerState.pendingRequest
    );
    kafkaPartitionInput.disabled = disablePartition;
    if (disablePartition) {
      kafkaPartitionInput.setAttribute("aria-disabled", "true");
    } else {
      removeAttributeIfPossible(kafkaPartitionInput, "aria-disabled");
    }
  }

  if (kafkaOffsetModeInput) {
    const disableOffsetMode = consumerState.subscribed;
    kafkaOffsetModeInput.disabled = disableOffsetMode;
    if (disableOffsetMode) {
      kafkaOffsetModeInput.setAttribute("aria-disabled", "true");
    } else {
      removeAttributeIfPossible(kafkaOffsetModeInput, "aria-disabled");
    }
  }

  if (btnSubscribe) {
    const disableSubscribe = (
      !sessionReady
      || consumerState.fetchingTopics
      || !topicValue
      || consumerState.pendingRequest
    );
    btnSubscribe.disabled = disableSubscribe;
    btnSubscribe.setAttribute("aria-pressed", consumerState.subscribed ? "true" : "false");
    const label = consumerState.subscribed ? "Unsubscribe" : "Subscribe";
    btnSubscribe.textContent = label;
    btnSubscribe.setAttribute(
      "aria-label",
      consumerState.subscribed ? "Unsubscribe from selected topic" : "Subscribe to selected topic",
    );
  }

  if (btnNext) {
    const disableNext = (
      !sessionReady
      || !consumerState.subscribed
      || consumerState.isAdvancing
      || consumerState.pendingRequest
      || consumerState.awaitingNextRecord
      || !consumerState.canRequestNext
    );
    btnNext.disabled = disableNext;
    if (disableNext) {
      btnNext.setAttribute("aria-disabled", "true");
    } else {
      removeAttributeIfPossible(btnNext, "aria-disabled");
    }
    const hasQueuedMessages = hasBufferedConsumerMessages()
      || Boolean(consumerState.msgNotifiedToJS);
    if (btnNext.classList) {
      if (hasQueuedMessages) {
        btnNext.classList.add("has-queued-messages");
      } else {
        btnNext.classList.remove("has-queued-messages");
      }
    }
  }
}

function collectConsumerDispatchDetail(overrides = {}) {
  const topicSource = overrides.topic !== undefined ? overrides.topic : getSelectedKafkaTopic();
  const partitionSource = overrides.partition !== undefined ? overrides.partition : getSelectedKafkaPartition();
  const sessionSource = overrides.session !== undefined
    ? overrides.session
    : (registryState.sessionId
      || (CURRENT.metadata && typeof CURRENT.metadata.session === "string" ? CURRENT.metadata.session : ""));
  const subjectSource = overrides.subject !== undefined
    ? overrides.subject
    : (registryState.selectedSubject
      || (CURRENT.metadata && typeof CURRENT.metadata.subject === "string" ? CURRENT.metadata.subject : ""));
  const offsetModeSource = overrides.offsetMode !== undefined
    ? overrides.offsetMode
    : getSelectedKafkaOffsetMode();
  const groupIdSource = overrides.groupId !== undefined
    ? overrides.groupId
    : ((typeof consumerState?.groupId === "string" && consumerState.groupId)
      || (CURRENT.metadata && typeof CURRENT.metadata.group_id === "string" ? CURRENT.metadata.group_id : ""));
  const keyValue = kafkaKeyInput && typeof kafkaKeyInput.value === "string"
    ? kafkaKeyInput.value.trim()
    : "";

  const detail = {
    topic: typeof topicSource === "string" ? topicSource.trim() : "",
    session: typeof sessionSource === "string" ? sessionSource.trim() : "",
    subject: typeof subjectSource === "string" ? subjectSource.trim() : "",
    offsetMode: normalizeKafkaOffsetMode(offsetModeSource),
    groupId: typeof groupIdSource === "string" ? groupIdSource.trim() : "",
    subjectProvided: Object.prototype.hasOwnProperty.call(overrides, "subject")
      ? Boolean(typeof subjectSource === "string" ? subjectSource.trim() : subjectSource)
      : false,
    partitionProvided: false,
  };
  const partitionText = typeof partitionSource === "string" ? partitionSource.trim() : "";
  if (partitionText) {
    detail.partition = partitionText;
    if (Object.prototype.hasOwnProperty.call(overrides, "partition")) {
      detail.partitionProvided = true;
    } else if (consumerState && consumerState.partitionManuallySelected) {
      detail.partitionProvided = true;
    }
  }
  if (keyValue) {
    detail.key = keyValue;
  }
  return detail;
}

async function handleConsumerSubscribeClick(event) {
  if (!isKafkaConsumer) {
    return;
  }
  if (event) {
    event.preventDefault();
  }

  if (consumerState.subscribed) {
    const topic = consumerState.subscribedTopic || getSelectedKafkaTopic();
    if (topic) {
      const detail = collectConsumerDispatchDetail({
        topic,
        partition: consumerState.selectedPartition,
      });
      await handleConsumerUnsubscribeEvent({ detail });
    } else {
      setStatus("No active subscription to cancel.", "info");
    }
    return;
  }

  const topicValue = getSelectedKafkaTopic();
  if (!topicValue) {
    setStatus("Select a topic before subscribing.", "err");
    return;
  }

  consumerState.selectedTopic = topicValue;
  consumerState.selectedPartition = getSelectedKafkaPartition();
  consumerState.isAdvancing = false;
  const overrides = { topic: topicValue };
  if (consumerState.partitionManuallySelected && consumerState.selectedPartition) {
    overrides.partition = consumerState.selectedPartition;
  }
  const detail = collectConsumerDispatchDetail(overrides);
  await handleConsumerSubscribeEvent({ detail });
}

async function handleConsumerNextClick(event) {
  if (!isKafkaConsumer) {
    return;
  }
  if (event) {
    event.preventDefault();
  }
  if (!consumerState.subscribed) {
    return;
  }
  if (hasBufferedConsumerMessages()) {
    if (deliverNextBufferedConsumerMessage()) {
      consumerState.awaitingNextRecord = false;
      consumerState.isAdvancing = false;
      consumerState.pendingRequest = false;
      consumerState.canRequestNext = true;
      syncConsumerControls();
      return;
    }
  }
  const overrides = { topic: consumerState.subscribedTopic };
  if (consumerState.partitionManuallySelected && consumerState.selectedPartition) {
    overrides.partition = consumerState.selectedPartition;
  }
  const detail = collectConsumerDispatchDetail(overrides);
  await handleConsumerNextEvent({ detail });
}

function ensureSelectHasOption(selectEl, value) {
  if (!selectEl || !value) {
    return;
  }
  const options = Array.from(selectEl.options || []);
  if (options.some((opt) => opt.value === value)) {
    return;
  }
  const option = document.createElement("option");
  option.value = value;
  option.textContent = value;
  selectEl.appendChild(option);
}

function resolveConsumerMessageContext(detail, payload) {
  const context = { session: "", topic: "", subject: "" };
  const sources = [];
  const pushSource = (source) => {
    if (source && typeof source === "object" && !sources.includes(source)) {
      sources.push(source);
    }
  };

  pushSource(detail);
  pushSource(payload);
  pushSource(detail && detail.payload);
  pushSource(payload && payload.payload);
  pushSource(detail && detail.metadata);
  pushSource(payload && payload.metadata);
  pushSource(detail && detail.transport);
  pushSource(payload && payload.transport);

  sources.forEach((source) => {
    if (!source || typeof source !== "object") {
      return;
    }
    if (!context.session && typeof source.session === "string") {
      context.session = source.session.trim();
    }
    if (!context.topic && typeof source.topic === "string") {
      context.topic = source.topic.trim();
    }
    if (!context.subject && typeof source.subject === "string") {
      context.subject = source.subject.trim();
    }
  });

  return context;
}

function consumerMessageMatchesActiveSubscription(detail, payload) {
  const context = resolveConsumerMessageContext(detail, payload);

  const activeSession = (() => {
    if (typeof registryState.sessionId === "string" && registryState.sessionId.trim()) {
      return registryState.sessionId.trim();
    }
    if (CURRENT.metadata && typeof CURRENT.metadata.session === "string") {
      return CURRENT.metadata.session.trim();
    }
    return "";
  })();
  if (activeSession && context.session && context.session !== activeSession) {
    return false;
  }

  const activeTopic = (() => {
    if (typeof consumerState.subscribedTopic === "string" && consumerState.subscribedTopic.trim()) {
      return consumerState.subscribedTopic.trim();
    }
    if (typeof consumerState.selectedTopic === "string" && consumerState.selectedTopic.trim()) {
      return consumerState.selectedTopic.trim();
    }
    const selected = getSelectedKafkaTopic();
    if (selected) {
      return selected;
    }
    if (CURRENT.metadata && typeof CURRENT.metadata.topic === "string") {
      return CURRENT.metadata.topic.trim();
    }
    return "";
  })();
  if (activeTopic && context.topic && context.topic !== activeTopic) {
    return false;
  }

  const activeSubject = (() => {
    if (typeof registryState.selectedSubject === "string" && registryState.selectedSubject.trim()) {
      return registryState.selectedSubject.trim();
    }
    if (CURRENT.metadata && typeof CURRENT.metadata.subject === "string") {
      return CURRENT.metadata.subject.trim();
    }
    return "";
  })();
  if (activeSubject && context.subject && context.subject !== activeSubject) {
    return false;
  }

  return true;
}

function shouldProcessStaleConsumerMessage(detail, payload, statusRaw) {
  if (statusRaw !== "ok") {
    return false;
  }
  return consumerMessageMatchesActiveSubscription(detail, payload);
}

function handleConsumerMessageEvent(event) {
  if (!isKafkaConsumer) {
    return;
  }
  const messageDetail = event && typeof event.detail === "object" ? event.detail : null;
  if (!messageDetail) {
    return;
  }

  const payload = messageDetail.payload && typeof messageDetail.payload === "object"
    ? messageDetail.payload
    : messageDetail;
  if (!payload || typeof payload !== "object") {
    return;
  }

  const responseSequence = normalizeConsumerSequence(
    Object.prototype.hasOwnProperty.call(messageDetail, "requestSequence")
      ? messageDetail.requestSequence
      : (Object.prototype.hasOwnProperty.call(payload, "requestSequence")
        ? payload.requestSequence
        : null),
  );

  const statusRaw = (() => {
    if (typeof payload.status === "string") {
      return payload.status.trim().toLowerCase();
    }
    if (typeof messageDetail.status === "string") {
      return messageDetail.status.trim().toLowerCase();
    }
    return "";
  })();

  const sequenceIsStale = isConsumerSequenceStale(responseSequence);
  const isEmptyStatus = statusRaw === "empty";
  const isUnsubscribedStatus = statusRaw === "unsubscribed";
  if (sequenceIsStale) {
    if (isEmptyStatus || isUnsubscribedStatus) {
      markConsumerSequenceHandled(responseSequence);
      return;
    }
    if (!shouldProcessStaleConsumerMessage(messageDetail, payload, statusRaw)) {
      return;
    }
  }

  clearConsumerNextAutoPollTimer();

  const notifiedFlag = (() => {
    if (typeof messageDetail.msgNotifiedToJS === "boolean") {
      return messageDetail.msgNotifiedToJS;
    }
    if (typeof payload.msgNotifiedToJS === "boolean") {
      return payload.msgNotifiedToJS;
    }
    return null;
  })();
  if (notifiedFlag !== null) {
    consumerState.msgNotifiedToJS = Boolean(notifiedFlag);
  }

  if (isEmptyStatus) {
    if (typeof payload.topic === "string" && payload.topic.trim()) {
      consumerState.subscribedTopic = payload.topic.trim();
    }
    if (typeof payload.subject === "string" && payload.subject.trim()) {
      registryState.selectedSubject = payload.subject.trim();
      registryState.subjectManuallySelected = false;
    }
    consumerState.subscribed = true;
    consumerState.awaitingNextRecord = false;
    consumerState.awaitingNextPollMs = CONSUMER_NEXT_AUTO_POLL_DELAY_MS;
    consumerState.canRequestNext = true;
    consumerState.pendingRequest = false;
    consumerState.isAdvancing = false;
    if (!consumerState.renderedMessageActive) {
      clearConsumerRenderedMessage();
    }
    const topicLabel = (() => {
      if (typeof payload.topic === "string" && payload.topic.trim()) {
        return payload.topic.trim();
      }
      if (typeof consumerState.subscribedTopic === "string" && consumerState.subscribedTopic.trim()) {
        return consumerState.subscribedTopic.trim();
      }
      return "";
    })();
    const emptyMessage = topicLabel
      ? `No messages available for “${topicLabel}”.`
      : "No messages available for the current subscription.";
    setStatus(emptyMessage, "info");
    markConsumerSequenceHandled(responseSequence);
    syncConsumerControls();
    if (consumerState.subscribed && consumerState.canRequestNext) {
      scheduleConsumerNextAutoPollTimer({ force: true, delayMs: consumerState.awaitingNextPollMs });
    }
    return;
  }

  if (isUnsubscribedStatus) {
    consumerState.canRequestNext = false;
    consumerState.partitionManuallySelected = false;
    consumerState.awaitingNextRecord = false;
    consumerState.msgNotifiedToJS = Boolean(notifiedFlag);
    clearConsumerRenderedMessage({ preserveMetadata: false });
    markConsumerSequenceHandled(responseSequence);
    syncConsumerControls();
    return;
  }

  consumerState.subscribed = true;
  consumerState.canRequestNext = true;
  consumerState.pendingRequest = false;
  consumerState.isAdvancing = false;
  if (notifiedFlag !== null) {
    consumerState.msgNotifiedToJS = Boolean(notifiedFlag);
  }
  const hasBufferedNotification = Boolean(consumerState.msgNotifiedToJS);
  consumerState.awaitingNextRecord = hasBufferedNotification;
  consumerState.awaitingNextPollMs = hasBufferedNotification
    ? 0
    : CONSUMER_NEXT_AUTO_POLL_DELAY_MS;

  const rendered = renderKafkaConsumerRecord({ detail: messageDetail, payload });
  if (!rendered) {
    clearConsumerRenderedMessage({ preserveMetadata: false });
  }
  markConsumerSequenceHandled(responseSequence);
  syncConsumerControls();
  if (consumerState.subscribed && consumerState.canRequestNext) {
    if (hasBufferedNotification) {
      scheduleConsumerNextAutoPollTimer({ delayMs: consumerState.awaitingNextPollMs });
    } else {
      scheduleConsumerNextAutoPollTimer({ force: true, delayMs: consumerState.awaitingNextPollMs });
    }
  }
}

function extractConsumerMessageValueFromSource(source) {
  if (source === null || source === undefined) {
    return source;
  }
  if (typeof source !== "object") {
    return source;
  }

  const candidateKeys = [
    "validated_instance",
    "validatedInstance",
    "instance",
    "message",
    "value",
  ];

  for (const key of candidateKeys) {
    if (Object.prototype.hasOwnProperty.call(source, key)) {
      return source[key];
    }
  }

  if (Object.prototype.hasOwnProperty.call(source, "payload") && source.payload !== source) {
    return source.payload;
  }

  if (Object.prototype.hasOwnProperty.call(source, "value_base64")) {
    return source.value_base64;
  }
  if (Object.prototype.hasOwnProperty.call(source, "valueBase64")) {
    return source.valueBase64;
  }

  return undefined;
}

function deriveConsumerPreviewValue(payload, eventDetail) {
  const directPayloadValue = extractConsumerMessageValueFromSource(payload);
  if (directPayloadValue !== undefined) {
    return directPayloadValue;
  }

  const payloadBody = payload && typeof payload === "object" ? payload.payload : undefined;
  const bodyValue = extractConsumerMessageValueFromSource(payloadBody);
  if (bodyValue !== undefined) {
    return bodyValue;
  }

  const detailValue = extractConsumerMessageValueFromSource(eventDetail);
  if (detailValue !== undefined) {
    return detailValue;
  }

  const detailBody = eventDetail && typeof eventDetail === "object" ? eventDetail.payload : undefined;
  const bodyDetailValue = extractConsumerMessageValueFromSource(detailBody);
  if (bodyDetailValue !== undefined) {
    return bodyDetailValue;
  }

  if (payloadBody !== undefined) {
    return payloadBody;
  }
  if (detailBody !== undefined) {
    return detailBody;
  }

  return null;
}

function formatConsumerPreviewValue(rawValue) {
  if (rawValue === undefined) {
    return { text: "", tip: "", value: undefined };
  }
  if (rawValue === null) {
    return { text: "null", tip: "null", value: null };
  }
  if (typeof rawValue === "string") {
    const text = rawValue;
    let tip = rawValue;
    const trimmed = rawValue.trim();
    if (trimmed.startsWith("{") || trimmed.startsWith("[") || trimmed.startsWith("\"")) {
      try {
        const parsed = JSON.parse(rawValue);
        if (parsed !== undefined) {
          const pretty = JSON.stringify(parsed, null, 2);
          if (typeof pretty === "string") {
            tip = pretty;
          }
        }
      } catch {
        // ignore malformed JSON bodies
      }
    }
    return { text, tip, value: rawValue };
  }
  if (typeof rawValue === "number" || typeof rawValue === "boolean") {
    const text = String(rawValue);
    return { text, tip: text, value: rawValue };
  }
  if (typeof rawValue === "bigint") {
    const text = rawValue.toString();
    return { text, tip: text, value: rawValue };
  }
  if (typeof rawValue === "object") {
    const compact = stringifyConsumerPreviewValue(rawValue);
    const pretty = stringifyConsumerPreviewValue(rawValue, 2);
    if (typeof compact === "string" && compact.length > 0) {
      const text = compact;
      const tip = typeof pretty === "string" && pretty.length > 0 ? pretty : text;
      return { text, tip, value: cloneConsumerPreviewValue(rawValue) };
    }
    const fallback = String(rawValue);
    return { text: fallback, tip: fallback, value: cloneConsumerPreviewValue(rawValue) };
    try {
      const compact = JSON.stringify(rawValue);
      const pretty = JSON.stringify(rawValue, null, 2);
      const text = typeof compact === "string" ? compact : String(rawValue);
      const tip = typeof pretty === "string" ? pretty : text;
      const cloned = typeof compact === "string"
        ? JSON.parse(compact)
        : cloneConsumerPreviewValue(rawValue);
      return { text, tip, value: cloned };
    } catch {
      const fallback = String(rawValue);
      return { text: fallback, tip: fallback, value: cloneConsumerPreviewValue(rawValue) };
    }
  }

  const fallback = String(rawValue);
  return { text: fallback, tip: fallback, value: rawValue };
}

function resolveConsumerMessageId(payload, eventDetail) {
  const attempt = (...candidates) => {
    for (const candidate of candidates) {
      const normalized = normaliseMessageIdValue(candidate);
      if (normalized !== null && normalized !== undefined && normalized !== "") {
        return normalized;
      }
    }
    return null;
  };

  if (payload && typeof payload === "object") {
    const direct = attempt(payload.message_id, payload.messageId);
    if (direct !== null) {
      return direct;
    }

    const payloadBody = payload.payload && typeof payload.payload === "object"
      ? payload.payload
      : null;
    if (payloadBody) {
      const bodyId = attempt(payloadBody.message_id, payloadBody.messageId, payloadBody.id, payloadBody.offset);
      if (bodyId !== null) {
        return bodyId;
      }
    }

    const meta = payload.metadata && typeof payload.metadata === "object"
      ? payload.metadata
      : null;
    if (meta) {
      const metaId = attempt(meta.message_id, meta.messageId, meta.offset);
      if (metaId !== null) {
        return metaId;
      }
    }
  }

  if (eventDetail && typeof eventDetail === "object") {
    const detailDirect = attempt(eventDetail.message_id, eventDetail.messageId);
    if (detailDirect !== null) {
      return detailDirect;
    }

    const detailBody = eventDetail.payload && typeof eventDetail.payload === "object"
      ? eventDetail.payload
      : null;
    if (detailBody) {
      const detailBodyId = attempt(detailBody.message_id, detailBody.messageId, detailBody.id, detailBody.offset);
      if (detailBodyId !== null) {
        return detailBodyId;
      }
    }
  }

  return null;
}

function renderKafkaConsumerRecord(entry) {
  if (!isKafkaConsumer) {
    return false;
  }
  if (!entry || typeof entry !== "object") {
    return false;
  }

  const payload = entry.payload && typeof entry.payload === "object"
    ? entry.payload
    : entry;
  if (!payload || typeof payload !== "object") {
    return false;
  }

  const eventDetail = entry.detail && typeof entry.detail === "object"
    ? entry.detail
    : (typeof entry === "object" ? entry : {});

  const schemaPayload = (() => {
    if (payload && typeof payload.schema === "object") {
      return payload.schema;
    }
    if (eventDetail && typeof eventDetail.schema === "object") {
      return eventDetail.schema;
    }
    return null;
  })();
  const schemaMetadata = schemaPayload && typeof schemaPayload.metadata === "object"
    ? schemaPayload.metadata
    : null;
  const metadata = {};
  if (schemaMetadata) {
    Object.assign(metadata, schemaMetadata);
  }
  if (eventDetail && typeof eventDetail.metadata === "object") {
    Object.assign(metadata, eventDetail.metadata);
  }
  if (payload.metadata && typeof payload.metadata === "object") {
    Object.assign(metadata, payload.metadata);
  }
  const subject = (() => {
    if (typeof metadata.subject === "string") {
      return metadata.subject.trim();
    }
    if (typeof payload.subject === "string") {
      return payload.subject.trim();
    }
    if (typeof eventDetail.subject === "string") {
      return eventDetail.subject.trim();
    }
    return "";
  })();
  const sessionId = (() => {
    const detailSession = typeof eventDetail.session === "string"
      ? eventDetail.session.trim()
      : "";
    if (detailSession) {
      return detailSession;
    }

    const payloadSession = typeof payload.session === "string"
      ? payload.session.trim()
      : "";
    const metadataSession = typeof metadata.session === "string"
      ? metadata.session.trim()
      : "";
    const activeSession = typeof registryState.sessionId === "string"
      ? registryState.sessionId.trim()
      : "";

    if (payloadSession && (!activeSession || payloadSession === activeSession)) {
      return payloadSession;
    }
    if (metadataSession && (!activeSession || metadataSession === activeSession)) {
      return metadataSession;
    }
    return activeSession;
  })();
  const versionValue = metadata.version
    ?? payload.version
    ?? eventDetail.version
    ?? metadata.schema_version
    ?? metadata.schemaVersion
    ?? (schemaMetadata && schemaMetadata.version);
  const kindValue = (() => {
    if (typeof payload.kind === "string") {
      return payload.kind;
    }
    if (schemaPayload && typeof schemaPayload.kind === "string") {
      return schemaPayload.kind;
    }
    if (typeof eventDetail.kind === "string") {
      return eventDetail.kind;
    }
    return CURRENT.kind;
  })();
  const flattened = payload.flattened_schema
    || payload.flattenedSchema
    || eventDetail.flattened_schema
    || eventDetail.flattenedSchema
    || (schemaPayload ? (schemaPayload.flattened_schema || schemaPayload.flattenedSchema) : null)
    || CURRENT.flattened_schema;
  const fields = (() => {
    if (Array.isArray(payload.fields)) {
      return payload.fields;
    }
    if (Array.isArray(eventDetail.fields)) {
      return eventDetail.fields;
    }
    if (Array.isArray(schemaPayload?.fields)) {
      return schemaPayload.fields;
    }
    return CURRENT.fields || [];
  })();
  const ast = (() => {
    if (payload.ast !== undefined) {
      return payload.ast;
    }
    if (eventDetail.ast !== undefined) {
      return eventDetail.ast;
    }
    if (schemaPayload && Object.prototype.hasOwnProperty.call(schemaPayload, "ast")) {
      return schemaPayload.ast;
    }
    return CURRENT.ast;
  })();
  const instance = payload.validated_instance
    ?? payload.instance
    ?? payload.message
    ?? eventDetail.validated_instance
    ?? eventDetail.instance
    ?? eventDetail.message
    ?? null;
  const previewInstance = cloneConsumerPreviewValue(instance);
  const previewValueSource = cloneConsumerPreviewValue(
    deriveConsumerPreviewValue(payload, eventDetail),
  );
  const transportAck = payload.transport_ack
    || payload.transportAck
    || eventDetail.transport_ack
    || eventDetail.transportAck
    || null;
  const topicCandidate = (() => {
    if (typeof payload.topic === "string") return payload.topic.trim();
    if (typeof eventDetail.topic === "string") return eventDetail.topic.trim();
    const transportInfo = payload.transport && typeof payload.transport === "object" ? payload.transport : null;
    if (transportInfo && typeof transportInfo.topic === "string") return transportInfo.topic.trim();
    const ackTransport = transportAck && typeof transportAck === "object" ? transportAck.transport : null;
    if (ackTransport && typeof ackTransport === "object" && typeof ackTransport.topic === "string") {
      return ackTransport.topic.trim();
    }
    return "";
  })();
  const partitionCandidate = (() => {
    if (typeof payload.partition === "string" || typeof payload.partition === "number") {
      return String(payload.partition).trim();
    }
    if (typeof eventDetail.partition === "string" || typeof eventDetail.partition === "number") {
      return String(eventDetail.partition).trim();
    }
    const transportInfo = payload.transport && typeof payload.transport === "object" ? payload.transport : null;
    if (transportInfo && transportInfo.partition !== undefined && transportInfo.partition !== null) {
      return String(transportInfo.partition).trim();
    }
    const ackTransport = transportAck && typeof transportAck === "object" ? transportAck.transport : null;
    if (ackTransport && ackTransport.partition !== undefined && ackTransport.partition !== null) {
      return String(ackTransport.partition).trim();
    }
    return "";
  })();

  const offsetModeCandidate = (() => {
    if (typeof payload.offset_mode === "string") {
      return payload.offset_mode;
    }
    if (typeof eventDetail.offset_mode === "string") {
      return eventDetail.offset_mode;
    }
    if (typeof eventDetail.offsetMode === "string") {
      return eventDetail.offsetMode;
    }
    if (typeof metadata.offset_mode === "string") {
      return metadata.offset_mode;
    }
    if (CURRENT.metadata && typeof CURRENT.metadata.offset_mode === "string") {
      return CURRENT.metadata.offset_mode;
    }
    return "";
  })();

  const normalizedOffsetMode = normalizeKafkaOffsetMode(offsetModeCandidate);
  if (normalizedOffsetMode) {
    metadata.offset_mode = normalizedOffsetMode;
  }

  if (kafkaOffsetModeInput) {
    const selectValue = normalizedOffsetMode === "beginning" ? "earliest" : normalizedOffsetMode;
    if (selectValue && kafkaOffsetModeInput.value !== selectValue) {
      kafkaOffsetModeInput.value = selectValue;
    }
  }

  if (sessionId) {
    registryState.sessionId = sessionId;
  }

  if (subject) {
    registryState.selectedSubject = subject;
    registryState.subjectManuallySelected = false;
    if (registrySubjectSelect) {
      ensureSelectHasOption(registrySubjectSelect, subject);
      registrySubjectSelect.value = subject;
    }
  }

  if (versionValue !== undefined && registrySchemaSelect) {
    ensureSelectHasOption(registrySchemaSelect, String(versionValue));
    setRegistrySchemaSelectValue(versionValue);
  }

  if (kafkaTopicInput && topicCandidate) {
    if (kafkaTopicIsSelect) {
      ensureSelectHasOption(kafkaTopicInput, topicCandidate);
      kafkaTopicInput.value = topicCandidate;
      consumerState.selectedTopic = topicCandidate;
    } else {
      kafkaTopicInput.value = topicCandidate;
    }
  }

  if (topicCandidate) {
    consumerState.selectedTopic = topicCandidate;
  }

  if (partitionCandidate && kafkaPartitionInput) {
    populateKafkaPartitionOptionsForTopic(topicCandidate || kafkaTopicInput?.value || "", {
      subject,
      autoSelect: false,
    });
    kafkaPartitionInput.value = partitionCandidate;
    consumerState.selectedPartition = partitionCandidate;
    consumerState.partitionManuallySelected = false;
  } else {
    consumerState.selectedPartition = "";
    consumerState.partitionManuallySelected = false;
  }

  CURRENT.kind = kindValue || CURRENT.kind;
  CURRENT.ast = ast;
  if (flattened && typeof flattened === "object") {
    CURRENT.flattened_schema = flattened;
  }
  CURRENT.fields = Array.isArray(fields) ? fields : CURRENT.fields;
  const payloadGroupId = (() => {
    const fromMetadata = typeof metadata.group_id === "string" ? metadata.group_id.trim() : "";
    if (fromMetadata) {
      return fromMetadata;
    }
    if (typeof payload.group_id === "string") {
      return payload.group_id.trim();
    }
    if (typeof payload.groupId === "string") {
      return payload.groupId.trim();
    }
    if (typeof eventDetail.group_id === "string") {
      return eventDetail.group_id.trim();
    }
    if (typeof eventDetail.groupId === "string") {
      return eventDetail.groupId.trim();
    }
    return "";
  })();
  if (payloadGroupId) {
    metadata.group_id = payloadGroupId;
    consumerState.groupId = payloadGroupId;
  }

  CURRENT.metadata = {
    ...((CURRENT.metadata && typeof CURRENT.metadata === "object") ? CURRENT.metadata : {}),
    ...metadata,
  };
  if (subject) {
    CURRENT.metadata.subject = subject;
  }
  if (sessionId) {
    CURRENT.metadata.session = sessionId;
  }
  if (versionValue !== undefined && versionValue !== null && versionValue !== "") {
    CURRENT.metadata.version = versionValue;
  }
  if (payloadGroupId) {
    CURRENT.metadata.group_id = payloadGroupId;
  }

  if (flattened && typeof flattened === "object") {
    try {
      CURRENT.seedBase = computeDynamicSeedBase(CURRENT.flattened_schema);
      CURRENT.seedBase = CURRENT.seedBase >>> 0;
    } catch {
      CURRENT.seedBase = CURRENT.seedBase >>> 0;
    }
  }

  renderMergedFormTree();

  if (instance && typeof instance === "object") {
    populateFieldsFromProvided(instance, { allowPrefillFallbacks: false });
  }

  const previewValue = deriveConsumerPreviewValue(payload, eventDetail);
  let formattedPreview = formatConsumerPreviewValue(previewValue);
  const instanceIsUsable = instance !== null && instance !== undefined;
  const previewLooksEmpty = (() => {
    if (!formattedPreview || typeof formattedPreview.text !== "string") {
      return true;
    }
    const trimmedText = formattedPreview.text.trim();
    if (!trimmedText) {
      return true;
    }
    if (previewValue === null || previewValue === undefined) {
      return trimmedText.toLowerCase() === "null";
    }
    return false;
  })();
  if (instanceIsUsable && (previewValue === null || previewValue === undefined || previewLooksEmpty)) {
    formattedPreview = formatConsumerPreviewValue(instance);
  }
  consumerState.renderedPreviewText = formattedPreview.text;
  consumerState.renderedPreviewTip = formattedPreview.tip;
  consumerState.renderedMessageValue = formattedPreview.value;
  const resolvedMessageId = resolveConsumerMessageId(payload, eventDetail);
  consumerState.renderedMessageId = resolvedMessageId;
  applyKafkaPreviewText(formattedPreview.text);
  setKafkaPreviewTip(formattedPreview.tip);
  updateKafkaMessageIdLabel(resolvedMessageId);

  const ackValue = transportAck;
  if (ackValue && typeof ackValue === "object") {
    const ackMessages = buildAckMessages(ackValue);
    const kafkaAck = ackValue.kafka;
    const statusKind = assessKafkaAckStatus(kafkaAck);
    let prefix = "Message received.";
    if (topicCandidate) {
      prefix = `Message received for “${topicCandidate}”.`;
    }
    let suffix = "";
    if (Array.isArray(ackMessages) && ackMessages.length > 0) {
      suffix = ackMessages.join(" ");
    }
    const finalMessage = suffix ? `${prefix} ${suffix}`.trim() : prefix;
    setStatus(finalMessage, statusKind);
  } else {
    const prefix = topicCandidate ? `Message received for “${topicCandidate}”.` : "Message received.";
    setStatus(prefix, "ok");
  }

  if (consumerState.subscribed && topicCandidate) {
    consumerState.subscribedTopic = topicCandidate;
  }
  if (consumerState.subscribed && partitionCandidate) {
    consumerState.selectedPartition = partitionCandidate;
  }

  refreshRecordSummarySnapshots();
  refreshAppPropertiesBindings({ silent: true });
  updateSchemaMetadataDisplay(CURRENT.metadata);
  if (consumerState) {
    consumerState.renderedMessageActive = true;
  }
  refreshKafkaPreview();
  return true;
}

function deliverNextBufferedConsumerMessage() {
  if (!isKafkaConsumer) {
    return false;
  }
  let delivered = false;
  while (hasBufferedConsumerMessages() && !delivered) {
    const entry = dequeueConsumerMessage();
    if (!entry) {
      continue;
    }
    delivered = Boolean(renderKafkaConsumerRecord(entry));
  }
  return delivered;
}


function normalizeConsumerRequestDetail(rawDetail) {
  const detail = rawDetail && typeof rawDetail === "object" ? rawDetail : {};
  const partitionExplicit = Boolean(detail && detail.partitionProvided === true);
  const normalized = {
    topic: typeof detail.topic === "string" ? detail.topic.trim() : "",
    session: typeof detail.session === "string" ? detail.session.trim() : "",
    subject: typeof detail.subject === "string" ? detail.subject.trim() : "",
    partition: "",
    key: "",
    offsetMode: normalizeKafkaOffsetMode(detail.offsetMode),
    groupId: typeof detail.groupId === "string" ? detail.groupId.trim() : "",
    subjectProvided: Boolean(detail && detail.subjectProvided === true),
    partitionProvided: partitionExplicit,
  };

  if (detail.partition !== undefined && detail.partition !== null) {
    normalized.partition = String(detail.partition).trim();
    if (partitionExplicit) {
      normalized.partitionProvided = normalized.partition !== "";
    }
  }

  if (detail.key !== undefined && detail.key !== null) {
    normalized.key = typeof detail.key === "string" ? detail.key : String(detail.key);
  }

  if (detail.offset_mode !== undefined && detail.offset_mode !== null && !detail.offsetMode) {
    normalized.offsetMode = normalizeKafkaOffsetMode(detail.offset_mode);
  }

  if (!normalized.groupId && typeof detail.group_id === "string") {
    normalized.groupId = detail.group_id.trim();
  }

  if (Object.prototype.hasOwnProperty.call(detail, "subject")) {
    normalized.subjectProvided = normalized.subjectProvided || Boolean(normalized.subject);
  }

  return normalized;
}

function resolveConsumerRequestDetail(rawDetail) {
  const normalized = normalizeConsumerRequestDetail(rawDetail);

  if (!normalized.topic) {
    const activeTopic = typeof consumerState.subscribedTopic === "string"
      ? consumerState.subscribedTopic.trim()
      : "";
    const selectedTopic = typeof consumerState.selectedTopic === "string"
      ? consumerState.selectedTopic.trim()
      : "";
    normalized.topic = activeTopic || selectedTopic;
  }

  if (!normalized.partition) {
    const selectedPartition = typeof consumerState.selectedPartition === "string"
      ? consumerState.selectedPartition.trim()
      : "";
    normalized.partition = selectedPartition;
  }

  if (!normalized.session) {
    const registrySession = typeof registryState.sessionId === "string"
      ? registryState.sessionId.trim()
      : "";
    const metadataSession = CURRENT.metadata && typeof CURRENT.metadata.session === "string"
      ? CURRENT.metadata.session.trim()
      : "";
    normalized.session = registrySession || metadataSession;
  }

  if (!normalized.subject) {
    const registrySubject = typeof registryState.selectedSubject === "string"
      ? registryState.selectedSubject.trim()
      : "";
    const metadataSubject = CURRENT.metadata && typeof CURRENT.metadata.subject === "string"
      ? CURRENT.metadata.subject.trim()
      : "";
    normalized.subject = registrySubject || metadataSubject;
  }

  const subjectMapping = registryState.topicBySubject instanceof Map
    ? registryState.topicBySubject
    : null;
  if (!normalized.subjectProvided && normalized.topic) {
    if (!registrySubjectMatchesTopic(normalized.subject, normalized.topic)) {
      const inferredSubject = inferRegistrySubjectForTopic(normalized.topic);
      normalized.subject = inferredSubject || "";
    }
  }

  if (normalized.subjectProvided && !registrySubjectMatchesTopic(normalized.subject, normalized.topic)) {
    normalized.subjectProvided = false;
  }

  if (!normalized.subjectProvided && registryState.subjectManuallySelected && normalized.subject) {
    if (registrySubjectMatchesTopic(normalized.subject, normalized.topic) || !normalized.topic) {
      normalized.subjectProvided = true;
    }
  }

  if (!normalized.subject && normalized.topic && subjectMapping && !registryState.subjectManuallySelected) {
    for (const [subjectKey, topicValue] of subjectMapping.entries()) {
      if (topicValue === normalized.topic) {
        normalized.subject = subjectKey;
        break;
      }
    }
  }

  if (!normalized.partitionProvided && consumerState.partitionManuallySelected) {
    const manualPartition = typeof consumerState.selectedPartition === "string"
      ? consumerState.selectedPartition.trim()
      : "";
    if (manualPartition) {
      normalized.partition = manualPartition;
      normalized.partitionProvided = true;
    }
  }

  if (!normalized.key && kafkaKeyInput && typeof kafkaKeyInput.value === "string") {
    normalized.key = kafkaKeyInput.value.trim();
  }

  if (!normalized.offsetMode) {
    normalized.offsetMode = getSelectedKafkaOffsetMode();
  }

  if (!normalized.groupId) {
    const metadataGroupId = CURRENT.metadata && typeof CURRENT.metadata.group_id === "string"
      ? CURRENT.metadata.group_id.trim()
      : "";
    normalized.groupId = metadataGroupId;
  }

  if (!normalized.groupId) {
    const stateGroupId = typeof consumerState.groupId === "string" ? consumerState.groupId.trim() : "";
    if (stateGroupId) {
      normalized.groupId = stateGroupId;
    }
  }

  if (!normalized.groupId) {
    const props = registryState && registryState.clientProperties && typeof registryState.clientProperties === "object"
      ? registryState.clientProperties
      : null;
    if (props) {
      const direct = typeof props["group.id"] === "string" ? props["group.id"].trim() : "";
      const alias = typeof props.group_id === "string" ? props.group_id.trim() : "";
      const candidate = direct || alias;
      if (candidate) {
        normalized.groupId = candidate;
      }
    }
  }

  if (!normalized.groupId) {
    const sessionMeta = registryState && typeof registryState === "object" ? registryState.sessionMeta : null;
    const clientId = sessionMeta && typeof sessionMeta.client_id === "string" ? sessionMeta.client_id.trim() : "";
    if (clientId) {
      normalized.groupId = `${clientId}-consumer`;
    }
  }

  if (!normalized.groupId && normalized.session) {
    normalized.groupId = `stream-weaver-${normalized.session}`;
  }

  if (normalized.groupId) {
    consumerState.groupId = normalized.groupId;
  }

  normalized.subjectProvided = Boolean(normalized.subjectProvided && normalized.subject);
  normalized.partitionProvided = Boolean(
    normalized.partitionProvided
    && normalized.partition !== undefined
    && normalized.partition !== null
    && String(normalized.partition).trim() !== ""
  );
  return normalized;
}

function buildConsumerRequestPayload(detail) {
  const payload = {};
  if (detail && typeof detail === "object") {
    if (detail.session) {
      payload.session = detail.session;
    }
    if (detail.subjectProvided && detail.subject) {
      payload.subject = detail.subject;
    }
    if (detail.topic) {
      payload.topic = detail.topic;
    }
    if (
      detail.partitionProvided
      && detail.partition !== undefined
      && detail.partition !== null
      && detail.partition !== ""
    ) {
      const numericPartition = Number(detail.partition);
      if (Number.isFinite(numericPartition) && !Number.isNaN(numericPartition)) {
        payload.partition = numericPartition;
      } else {
        payload.partition = detail.partition;
      }
    }
    if (detail.key) {
      payload.key = detail.key;
    }
    if (detail.offsetMode) {
      payload.offset_mode = detail.offsetMode;
    }
    if (detail.groupId) {
      payload.group_id = detail.groupId;
    }
  }
  return payload;
}

function extractConsumerErrorMessage(responseBody) {
  if (!responseBody) {
    return "";
  }
  if (typeof responseBody === "string") {
    const trimmed = responseBody.trim();
    return trimmed;
  }
  if (typeof responseBody === "object") {
    if (typeof responseBody.error === "string" && responseBody.error.trim()) {
      return responseBody.error.trim();
    }
    if (typeof responseBody.message === "string" && responseBody.message.trim()) {
      return responseBody.message.trim();
    }
  }
  return "";
}

function snapshotForDebugLog(value) {
  if (value === null) {
    return "null";
  }
  if (value === undefined) {
    return "";
  }
  if (typeof value === "string") {
    return value;
  }
  if (typeof value === "number" || typeof value === "boolean" || typeof value === "bigint") {
    try {
      return JSON.stringify(value);
    } catch {
      return String(value);
    }
  }
  if (typeof value === "object") {
    if (typeof structuredClone === "function") {
      try {
        const cloned = structuredClone(value);
        return JSON.stringify(cloned, null, 2);
      } catch {
        /* ignore clone failure and fall back */
      }
    }
    try {
      return JSON.stringify(value, null, 2);
    } catch {
      try {
        return JSON.stringify(JSON.parse(JSON.stringify(value)), null, 2);
      } catch {
        return String(value);
      }
    }
  }
  return String(value);
}

function truncateDebugLogText(text, limit = 4000) {
  if (typeof text !== "string") {
    return "";
  }
  if (text.length <= limit) {
    return text;
  }
  return `${text.slice(0, Math.max(0, limit - 1))}…`;
}

function formatHttpDebugBody(value, contentType) {
  const text = typeof value === "string" ? value : snapshotForDebugLog(value);
  if (typeof text !== "string") {
    return "";
  }
  const trimmed = text.trim();
  if (!trimmed) {
    return "";
  }
  const lowered = typeof contentType === "string" ? contentType.toLowerCase() : "";
  const looksJson = lowered.includes("json") || trimmed.startsWith("{") || trimmed.startsWith("[");
  if (looksJson && trimmed.length <= 200000) {
    try {
      return JSON.stringify(JSON.parse(trimmed), null, 2);
    } catch {
      /* ignore parse failure */
    }
  }
  return trimmed;
}

function deriveHttpDebugDisplayUrl(url) {
  if (typeof url !== "string" || !url) {
    return "";
  }
  if (typeof window === "undefined" || typeof window.location === "undefined") {
    return url;
  }
  try {
    const normalized = new URL(url, window.location.href);
    if (normalized.origin === window.location.origin) {
      const suffix = `${normalized.pathname}${normalized.search}${normalized.hash}`;
      return suffix || normalized.pathname || normalized.href;
    }
    return normalized.href;
  } catch {
    return url;
  }
}

function normalizeHeaderValue(headers, name) {
  if (!headers || !name) {
    return "";
  }
  const target = name.toLowerCase();

  try {
    if (typeof headers.get === "function") {
      const direct = headers.get(name);
      if (direct) {
        return direct;
      }
      if (name.toLowerCase() !== name) {
        const lower = headers.get(name.toLowerCase());
        if (lower) {
          return lower;
        }
      }
      return "";
    }
  } catch {
    /* ignore header access failures */
  }

  if (Array.isArray(headers)) {
    for (const entry of headers) {
      if (!entry) continue;
      if (Array.isArray(entry) && entry.length >= 2) {
        const [key, value] = entry;
        if (typeof key === "string" && key.toLowerCase() === target) {
          return value != null ? String(value) : "";
        }
      } else if (typeof entry === "string") {
        const idx = entry.indexOf(":");
        if (idx !== -1) {
          const key = entry.slice(0, idx).trim().toLowerCase();
          if (key === target) {
            return entry.slice(idx + 1).trim();
          }
        }
      }
    }
    return "";
  }

  if (typeof headers === "object") {
    for (const [key, value] of Object.entries(headers)) {
      if (typeof key === "string" && key.toLowerCase() === target) {
        if (Array.isArray(value)) {
          return value.map((entry) => (entry == null ? "" : String(entry))).join(", ");
        }
        return value != null ? String(value) : "";
      }
    }
  }

  return "";
}

function resolveHttpDebugUrl(input, request) {
  if (request && typeof request.url === "string") {
    return request.url;
  }
  if (typeof input === "string") {
    return input;
  }
  if (typeof URL !== "undefined" && input instanceof URL) {
    return input.href;
  }
  if (input && typeof input.url === "string") {
    return input.url;
  }
  try {
    return String(input || "");
  } catch {
    return "";
  }
}

function resolveRequestContentType(request, init) {
  const fromInit = normalizeHeaderValue(init && init.headers, "content-type");
  if (fromInit) {
    return fromInit;
  }
  if (request && typeof request.headers?.get === "function") {
    try {
      return request.headers.get("content-type") || "";
    } catch {
      return "";
    }
  }
  return "";
}

function serializeFormData(formData) {
  if (!formData) {
    return "";
  }
  const entries = [];
  formData.forEach((value, key) => {
    if (typeof File !== "undefined" && value instanceof File) {
      const label = value.name ? value.name : "blob";
      entries.push(`${key}=[File: ${label}]`);
    } else if (typeof Blob !== "undefined" && value instanceof Blob) {
      entries.push(`${key}=[Blob]`);
    } else {
      entries.push(`${key}=${value}`);
    }
  });
  return entries.join("&");
}

async function readHttpDebugRequestBody(request, init, method) {
  const upperMethod = typeof method === "string" ? method.toUpperCase() : "GET";
  if (upperMethod === "GET") {
    return null;
  }

  const bodyFromInit = init && init.body;
  if (typeof bodyFromInit === "string") {
    return bodyFromInit;
  }

  if (bodyFromInit && typeof URLSearchParams !== "undefined" && bodyFromInit instanceof URLSearchParams) {
    return bodyFromInit.toString();
  }

  if (bodyFromInit && typeof FormData !== "undefined" && bodyFromInit instanceof FormData) {
    return serializeFormData(bodyFromInit);
  }

  if (bodyFromInit && typeof Blob !== "undefined" && bodyFromInit instanceof Blob) {
    return `[Blob length: ${bodyFromInit.size}]`;
  }

  if (request && typeof request.clone === "function") {
    try {
      const clone = request.clone();
      if (typeof clone.text === "function") {
        return await clone.text();
      }
    } catch {
      /* ignore clone failures */
    }
  }

  return null;
}

async function readHttpDebugResponseBody(response) {
  const details = {
    body: null,
    contentType: "",
    status: null,
    statusText: "",
  };

  if (!response) {
    return details;
  }

  if (typeof response.status === "number") {
    details.status = response.status;
  }
  if (typeof response.statusText === "string") {
    details.statusText = response.statusText;
  }
  try {
    if (typeof response.headers?.get === "function") {
      details.contentType = response.headers.get("content-type") || "";
    }
  } catch {
    details.contentType = "";
  }

  if (typeof response.clone === "function") {
    try {
      const clone = response.clone();
      if (typeof clone.text === "function") {
        details.body = await clone.text();
      }
    } catch {
      /* ignore */
    }
  }

  return details;
}

function recordHttpDebugEntry({
  method,
  url,
  requestBody,
  requestContentType,
  responseBody,
  responseContentType,
  ok,
  status,
  statusText,
  error,
  timestamp,
  durationMs,
} = {}) {
  if (!httpDebugState.enabled || !httpDebugTableBody) {
    return;
  }

  const timeValue = timestamp instanceof Date ? timestamp : new Date();
  const normalizedMethod = typeof method === "string" && method.trim()
    ? method.trim().toUpperCase()
    : "GET";
  const rawUrl = typeof url === "string" ? url : (url != null ? String(url) : "");
  const displayUrl = deriveHttpDebugDisplayUrl(rawUrl);

  const entry = {
    id: `${timeValue.getTime()}-${Math.random().toString(36).slice(2, 8)}`,
    timestamp: timeValue,
    method: normalizedMethod,
    url: rawUrl,
    displayUrl,
    requestBody: truncateDebugLogText(formatHttpDebugBody(requestBody, requestContentType)),
    responseBody: truncateDebugLogText(formatHttpDebugBody(responseBody, responseContentType)),
    ok: Boolean(ok),
    status: typeof status === "number" ? status : null,
    statusText: typeof statusText === "string" ? statusText : "",
    error: typeof error === "string" ? error : (error ? String(error) : ""),
    durationMs: typeof durationMs === "number" && Number.isFinite(durationMs)
      ? Math.max(0, Math.round(durationMs))
      : null,
  };

  httpDebugState.entries.unshift(entry);
  if (httpDebugState.entries.length > HTTP_DEBUG_LIMIT) {
    httpDebugState.entries.length = HTTP_DEBUG_LIMIT;
  }
  renderHttpDebugLog();
}

function renderHttpDebugLog() {
  if (!httpDebugState.enabled || !httpDebugTableBody) {
    return;
  }

  httpDebugTableBody.innerHTML = "";
  const entries = Array.isArray(httpDebugState.entries)
    ? httpDebugState.entries
    : [];

  if (entries.length === 0) {
    const emptyRow = document.createElement("tr");
    emptyRow.className = "empty";
    const cell = document.createElement("td");
    cell.colSpan = 4;
    cell.textContent = "No HTTP activity captured yet.";
    emptyRow.appendChild(cell);
    httpDebugTableBody.appendChild(emptyRow);
    return;
  }

  const timeFormatter = (() => {
    try {
      return new Intl.DateTimeFormat(undefined, {
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
      });
    } catch {
      return null;
    }
  })();

  entries.forEach((entry) => {
    const row = document.createElement("tr");
    row.classList.add(entry.ok ? "ok" : "err");

    const timeCell = document.createElement("td");
    const time = entry.timestamp instanceof Date
      ? entry.timestamp
      : new Date(entry.timestamp || Date.now());
    timeCell.textContent = timeFormatter ? timeFormatter.format(time) : time.toLocaleTimeString();
    timeCell.title = time.toISOString();
    row.appendChild(timeCell);

    const requestCell = document.createElement("td");
    const requestCode = document.createElement("code");
    const displayUrl = entry.displayUrl || entry.url || "";
    requestCode.textContent = `${entry.method} ${displayUrl || "/"}`.trim();
    if (entry.url) {
      requestCode.title = entry.url;
    }
    requestCell.appendChild(requestCode);
    row.appendChild(requestCell);

    const requestBodyCell = document.createElement("td");
    if (entry.requestBody) {
      const pre = document.createElement("pre");
      pre.textContent = entry.requestBody;
      requestBodyCell.appendChild(pre);
    } else {
      requestBodyCell.textContent = "—";
    }
    row.appendChild(requestBodyCell);

    const responseCell = document.createElement("td");
    const statusParts = [];
    if (typeof entry.status === "number") {
      statusParts.push(`Status ${entry.status}`);
    }
    if (entry.statusText) {
      statusParts.push(entry.statusText);
    }
    if (typeof entry.durationMs === "number" && entry.durationMs >= 0) {
      statusParts.push(`${entry.durationMs} ms`);
    }
    if (statusParts.length > 0) {
      const statusLine = document.createElement("div");
      statusLine.className = "http-debug-status";
      statusLine.textContent = statusParts.join(" · ");
      responseCell.appendChild(statusLine);
    }

    if (entry.responseBody) {
      const pre = document.createElement("pre");
      pre.textContent = entry.responseBody;
      responseCell.appendChild(pre);
    } else if (entry.error) {
      responseCell.textContent = entry.error;
    } else if (!entry.ok && statusParts.length === 0) {
      responseCell.textContent = "Request failed.";
    } else {
      responseCell.textContent = entry.ok ? "Success" : "";
    }
    row.appendChild(responseCell);

    httpDebugTableBody.appendChild(row);
  });
}

if (kafkaOffsetModeInput && typeof kafkaOffsetModeInput.addEventListener === "function") {
  kafkaOffsetModeInput.addEventListener("change", () => {
    if (isKafkaConsumer) {
      consumerState.awaitingNextRecord = false;
      consumerState.canRequestNext = true;
      syncConsumerControls();
    }
  });
}

function clearHttpDebugLog() {
  httpDebugState.entries = [];
  if (!httpDebugState.enabled || !httpDebugTableBody) {
    return;
  }
  httpDebugTableBody.innerHTML = "";
  const emptyRow = document.createElement("tr");
  emptyRow.className = "empty";
  const cell = document.createElement("td");
  cell.colSpan = 4;
  cell.textContent = "No HTTP activity captured yet.";
  emptyRow.appendChild(cell);
  httpDebugTableBody.appendChild(emptyRow);
}

function installHttpDebugFetchInterceptor() {
  if (!httpDebugState.enabled) {
    return;
  }
  if (typeof window === "undefined" || typeof window.fetch !== "function") {
    return;
  }

  const FLAG = "__streamWeaverHttpDebugWrapped__";
  if (window[FLAG]) {
    return;
  }
  window[FLAG] = true;

  const originalFetch = window.fetch.bind(window);

  window.fetch = async function httpDebugFetch(input, init) {
    const request = typeof Request !== "undefined" && input instanceof Request
      ? input
      : (typeof Request !== "undefined"
        ? (() => {
            try {
              return new Request(input, init);
            } catch {
              return null;
            }
          })()
        : null);

    const methodSource = request ? request.method : init?.method;
    const method = typeof methodSource === "string" && methodSource.trim()
      ? methodSource.trim().toUpperCase()
      : "GET";

    if (!HTTP_DEBUG_CAPTURE_METHODS.has(method)) {
      return originalFetch(input, init);
    }

    const url = resolveHttpDebugUrl(input, request);
    const timestamp = new Date();
    const requestContentType = resolveRequestContentType(request, init);
    const requestBodyPromise = readHttpDebugRequestBody(request, init, method);

    const performanceNow = (typeof performance !== "undefined" && typeof performance.now === "function")
      ? () => performance.now()
      : null;
    const startMark = performanceNow ? performanceNow() : null;

    try {
      const response = await originalFetch(input, init);
      const durationMs = performanceNow && startMark !== null
        ? Math.round(Math.max(0, performanceNow() - startMark))
        : null;
      const requestBody = await requestBodyPromise;
      const responseInfo = await readHttpDebugResponseBody(response);

      recordHttpDebugEntry({
        method,
        url,
        requestBody,
        requestContentType,
        responseBody: responseInfo.body,
        responseContentType: responseInfo.contentType,
        ok: response.ok,
        status: responseInfo.status,
        statusText: responseInfo.statusText,
        timestamp,
        durationMs,
      });

      return response;
    } catch (error) {
      const requestBody = await requestBodyPromise;
      recordHttpDebugEntry({
        method,
        url,
        requestBody,
        requestContentType,
        responseBody: null,
        responseContentType: "",
        ok: false,
        status: null,
        statusText: "",
        error: error && typeof error.message === "string" ? error.message : (error ? String(error) : ""),
        timestamp,
      });
      throw error;
    }
  };
}

async function postConsumerEndpoint(endpoint, payload, actionLabel) {
  const label = actionLabel || "perform this action";
  const startedAt = new Date();

  if (typeof fetch !== "function") {
    const message = `Cannot ${label}; this browser does not support fetch().`;
    setStatus(message, "err");
    recordHttpDebugEntry({
      method: "POST",
      url: endpoint,
      requestBody: payload,
      requestContentType: "application/json",
      responseBody: null,
      ok: false,
      status: null,
      statusText: "",
      error: message,
      timestamp: startedAt,
    });
    return { ok: false, body: null, status: null, statusText: "" };
  }

  try {
    const response = await fetch(endpoint, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload || {}),
    });

    let responseBody = null;
    const contentType = typeof response.headers?.get === "function"
      ? response.headers.get("content-type") || ""
      : "";

    if (contentType.includes("application/json")) {
      try {
        responseBody = await response.json();
      } catch (err) {
        console.error("Failed to parse consumer response JSON:", err);
        responseBody = null;
      }
    } else {
      const text = await response.text();
      responseBody = text && text.trim() ? text : null;
    }

    const statusCode = typeof response.status === "number" ? response.status : null;
    const statusText = typeof response.statusText === "string" ? response.statusText : "";

    if (!response.ok) {
      let message = extractConsumerErrorMessage(responseBody) || `Failed to ${label}.`;
      const normalized = typeof message === "string" ? message.toLowerCase() : "";
      let sessionExpired = false;
      let registryConnectionLost = false;
      if (normalized.includes("unknown schema registry session")) {
        message = `${message} Please reconnect to the Schema Registry.`;
        sessionExpired = true;
      } else if (normalized.includes("schema registry session is no longer active")) {
        message = `${message} Please reconnect to the Schema Registry and subscribe again.`;
        sessionExpired = true;
      } else if (
        normalized.includes("unable to reach the schema registry") ||
        normalized.includes("failed to reach the schema registry")
      ) {
        message = `${message} Please verify the Schema Registry connection and try again.`;
        registryConnectionLost = true;
      } else if (statusCode === 404 && normalized.includes("no active subscription")) {
        message = `${message} Please subscribe again.`;
      }
      if (sessionExpired || registryConnectionLost) {
        resetRegistryWorkflow({ keepProperties: true });
      }
      setStatus(message, "err");
      return {
        ok: false,
        body: responseBody,
        status: statusCode,
        statusText,
        error: message,
      };
    }

    return { ok: true, body: responseBody, status: statusCode, statusText };
  } catch (err) {
    console.error(`Failed to ${label}:`, err);
    const message = `Network error while trying to ${label}.`;
    setStatus(message, "err");
    return { ok: false, body: null, status: null, statusText: "", error: message };
  }
}

async function handleConsumerSubscribeEvent(event) {
  if (!isKafkaConsumer) {
    return;
  }

  consumerState.pendingRequest = true;
  syncConsumerControls();

  try {
    const detail = resolveConsumerRequestDetail(event?.detail);

    if (!detail.topic) {
      setStatus("Select a topic before subscribing.", "err");
      return;
    }
    if (!detail.session) {
      setStatus("Connect to Schema Registry before subscribing.", "err");
      return;
    }
    if (!API_ENDPOINTS.subscribe) {
      setStatus("Subscribe endpoint is unavailable.", "err");
      return;
    }

    const requestSequence = consumerState.nextRequestSequence++;
    setStatus(
      formatPartitionStatusText("Subscribing to", detail.topic, detail.partition, { ellipsis: true }),
      "info",
    );
    const payload = buildConsumerRequestPayload(detail);
    const result = await postConsumerEndpoint(API_ENDPOINTS.subscribe, payload, "subscribe");
    if (!result.ok) {
      return;
    }

    consumerState.subscribed = true;
    consumerState.subscribedTopic = detail.topic;
    consumerState.selectedTopic = detail.topic;
    consumerState.selectedPartition = detail.partition || "";
    consumerState.isAdvancing = false;
    consumerState.msgNotifiedToJS = false;

    if (detail.partition && kafkaPartitionInput && typeof kafkaPartitionInput.value === "string") {
      kafkaPartitionInput.value = detail.partition;
    }

    const body = result.body;
    if (body && typeof body === "object") {
      const messageDetail = { ...body };
      messageDetail.requestSequence = requestSequence;
      if (messageDetail.topic === undefined && detail.topic) {
        messageDetail.topic = detail.topic;
      }
      if (messageDetail.partition === undefined && detail.partition) {
        messageDetail.partition = detail.partition;
      }
      if (typeof messageDetail.msgNotifiedToJS === "boolean") {
        consumerState.msgNotifiedToJS = Boolean(messageDetail.msgNotifiedToJS);
      }
      dispatchConsumerEvent(CONSUMER_EVENT_NAMES.message, messageDetail);
    }

    setStatus(
      formatPartitionStatusText("Subscribed to", detail.topic, detail.partition, { ellipsis: false }),
      "ok",
    );
  } finally {
    consumerState.pendingRequest = false;
    syncConsumerControls();
  }
}

async function handleConsumerUnsubscribeEvent(event) {
  if (!isKafkaConsumer) {
    return;
  }

  clearConsumerNextAutoPollTimer();
  consumerState.pendingRequest = true;
  syncConsumerControls();

  const requestSequence = consumerState.nextRequestSequence++;
  try {
    const detail = resolveConsumerRequestDetail(event?.detail);
    const topic = detail.topic || consumerState.subscribedTopic || "";
    const currentPartition = (() => {
      if (detail.partition) {
        return detail.partition;
      }
      if (consumerState && typeof consumerState.selectedPartition === "string") {
        return consumerState.selectedPartition;
      }
      return "";
    })();

    if (!topic) {
      setStatus("No active subscription to cancel.", "info");
      return;
    }
    if (!detail.session) {
      setStatus("Connect to Schema Registry before unsubscribing.", "err");
      return;
    }
    if (!API_ENDPOINTS.unsubscribe) {
      setStatus("Unsubscribe endpoint is unavailable.", "err");
      return;
    }

    detail.topic = topic;
    detail.partition = currentPartition || detail.partition;
    setStatus(
      formatPartitionStatusText("Unsubscribing from", topic, detail.partition, { ellipsis: true }),
      "info",
    );
    const payload = buildConsumerRequestPayload(detail);
    const result = await postConsumerEndpoint(API_ENDPOINTS.unsubscribe, payload, "unsubscribe");
    if (!result.ok) {
      return;
    }

    consumerState.subscribed = false;
    consumerState.subscribedTopic = "";
    consumerState.isAdvancing = false;
    consumerState.selectedTopic = topic;
    consumerState.selectedPartition = "";
    consumerState.partitionManuallySelected = false;
    consumerState.canRequestNext = false;
    consumerState.awaitingNextRecord = false;
    consumerState.msgNotifiedToJS = false;
    clearConsumerMessageBuffer();

    if (kafkaPartitionInput && typeof kafkaPartitionInput.value === "string") {
      kafkaPartitionInput.value = "";
    }

    const body = result.body;
    if (body && typeof body === "object") {
      const messageDetail = { ...body };
      messageDetail.requestSequence = requestSequence;
      if (messageDetail.topic === undefined && topic) {
        messageDetail.topic = topic;
      }
      dispatchConsumerEvent(CONSUMER_EVENT_NAMES.message, messageDetail);
    }

    if (topic) {
      setStatus(
        formatPartitionStatusText("Unsubscribed from", topic, detail.partition, { ellipsis: false }),
        "info",
      );
    } else {
      setStatus("Unsubscribed.", "info");
    }
  } finally {
    consumerState.pendingRequest = false;
    consumerState.isAdvancing = false;
    if (!consumerState.subscribed) {
      consumerState.canRequestNext = false;
      consumerState.awaitingNextRecord = false;
    }
    syncConsumerControls();
  }
}

async function handleConsumerNextEvent(event) {
  if (!isKafkaConsumer) {
    return;
  }

  const isAutoRequest = Boolean(event && event.detail && event.detail.auto === true);
  clearConsumerNextAutoPollTimer();
  consumerState.pendingRequest = true;
  consumerState.isAdvancing = true;
  syncConsumerControls();

  let requestSequence = null;
  try {
    const detail = resolveConsumerRequestDetail(event?.detail);
    const topic = detail.topic || consumerState.subscribedTopic || "";

    if (!consumerState.subscribed && !topic) {
      setStatus("Subscribe to a topic before requesting the next message.", "err");
      return;
    }
    if (!topic) {
      setStatus("Select a topic before requesting the next message.", "err");
      return;
    }
    if (!detail.session) {
      setStatus("Connect to Schema Registry before requesting the next message.", "err");
      return;
    }
    if (!API_ENDPOINTS.next) {
      setStatus("Next endpoint is unavailable.", "err");
      return;
    }

    requestSequence = consumerState.nextRequestSequence++;
    detail.topic = topic;
    if (!isAutoRequest) {
      setStatus("Requesting next message…", "info");
    }
    const payload = buildConsumerRequestPayload(detail);
    const result = await postConsumerEndpoint(API_ENDPOINTS.next, payload, "fetch the next message");
    if (!result.ok) {
      handleConsumerNextErrorResponse(result);
      return;
    }

    const body = result.body;
    if (body && typeof body === "object") {
      const messageDetail = { ...body };
      messageDetail.requestSequence = requestSequence;
      if (messageDetail.topic === undefined && topic) {
        messageDetail.topic = topic;
      }
      if (detail.partition && messageDetail.partition === undefined) {
        messageDetail.partition = detail.partition;
      }
      const statusText = typeof messageDetail.status === "string"
        ? messageDetail.status.trim().toLowerCase()
        : "";
      if (statusText === "empty") {
        handleConsumerMessageEvent({ detail: messageDetail });
        return;
      }
      dispatchConsumerEvent(CONSUMER_EVENT_NAMES.message, messageDetail);
    } else {
      setStatus("No messages available for the current subscription.", "info");
    }
  } finally {
    consumerState.pendingRequest = false;
    consumerState.isAdvancing = false;
    syncConsumerControls();
  }
}
const clientPropsInput = document.getElementById("clientPropsFile");
const btnClientLoad    = document.getElementById("btnClientLoad");
const btnConnect       = document.getElementById("btnConnect");
const appPropsFileInput   = document.getElementById("appPropsFile");
const btnAppPropsUse      = document.getElementById("btnAppPropsUse");
const appPropsMessageCheckbox = document.getElementById("chkAppPropsMessageHeader");
const appPropsKafkaCheckbox   = document.getElementById("chkAppPropsKafkaHeader");
const kafkaTopicInput   = document.getElementById("kafkaTopic");
const kafkaTopicList    = document.getElementById("kafkaTopicList");
const kafkaPartitionInput = document.getElementById("kafkaPartition");
const kafkaKeyInput     = document.getElementById("kafkaKey");
const btnSubscribe      = document.getElementById("btnSubscribe");
const btnNext           = document.getElementById("btnNext");
const httpDebugTableBody = document.getElementById("httpDebugTableBody");
const HTTP_DEBUG_LIMIT = 10;
const HTTP_DEBUG_CAPTURE_METHODS = new Set(["GET", "POST"]);
const httpDebugState = {
  enabled: false,
  entries: [],
};
const kafkaTopicIsSelect = !!(kafkaTopicInput && typeof kafkaTopicInput.tagName === "string"
  && kafkaTopicInput.tagName.toLowerCase() === "select");
const kafkaTopicPlaceholderText = (() => {
  if (!kafkaTopicIsSelect || !kafkaTopicInput) {
    return "";
  }
  const firstOption = kafkaTopicInput.querySelector("option");
  if (firstOption && typeof firstOption.textContent === "string") {
    const text = firstOption.textContent.trim();
    return text || "Select topic…";
  }
  return "Select topic…";
})();
const appRoot       = document.body || document.documentElement;
const dataset       = appRoot && appRoot.dataset ? appRoot.dataset : {};
const httpDebugEnabledFlag = String(dataset.httpDebug || dataset.httpdebug || "")
  .toLowerCase() === "true";
httpDebugState.enabled = Boolean(httpDebugEnabledFlag && httpDebugTableBody);
if (httpDebugState.enabled) {
  installHttpDebugFetchInterceptor();
} else {
  httpDebugState.entries = [];
}
const API_ENDPOINTS = {
  load: dataset.endpointLoad || "/api/load",
  export: dataset.endpointExport || "/api/export",
  send: dataset.endpointSend || "/kafka-producer/api/send",
  subjects: dataset.endpointSubjects || "",
  session: dataset.endpointSession || "",
  topics: dataset.endpointTopics || "",
  subjectVersions: dataset.endpointVersions || "",
  consume: dataset.endpointConsume || "",
  subscribe: dataset.endpointSubscribe || "",
  unsubscribe: dataset.endpointUnsubscribe || "",
  next: dataset.endpointNext || "",
};
const appFlavor = (dataset.app || "").toString().toLowerCase();
const isKafkaProducer = appFlavor === "kafka-producer";
const isKafkaConsumer = appFlavor === "kafka-consumer";
const isRegistryViewer = appFlavor === "registry-viewer";
const isSchemaStudio = appFlavor === "schema-studio";
const usesRegistryIntegration = isRegistryViewer || isKafkaProducer || isKafkaConsumer;
const usesLegacyExport = isRegistryViewer || isSchemaStudio;
const usesKafkaWorkflow = isKafkaProducer || isKafkaConsumer;
const CONSUMER_EVENT_NAMES = {
  subscribe: "stream-weaver:consumer-subscribe",
  unsubscribe: "stream-weaver:consumer-unsubscribe",
  next: "stream-weaver:consumer-next",
  message: "stream-weaver:consumer-message",
};
const CONSUMER_NEXT_AUTO_POLL_DELAY_MS = 60000;
const CONSUMER_MESSAGE_BUFFER_LIMIT = 100;
consumerState = {
  subscribed: false,
  fetchingTopics: false,
  isAdvancing: false,
  pendingRequest: false,
  subscribedTopic: "",
  selectedTopic: "",
  selectedPartition: "",
  partitionManuallySelected: false,
  groupId: "",
  canRequestNext: false,
  awaitingNextRecord: false,
  awaitingNextTimerId: null,
  awaitingNextPollMs: CONSUMER_NEXT_AUTO_POLL_DELAY_MS,
  topicPlaceholder: kafkaTopicPlaceholderText || "Select topic…",
  messageBuffer: [],
  nextRequestSequence: 1,
  lastHandledRequestSequence: 0,
  msgNotifiedToJS: false,
  renderedMessageActive: false,
  renderedPreviewText: "",
  renderedPreviewTip: "",
  renderedMessageValue: null,
  renderedMessageId: null,
};

if (typeof globalThis === "object" && globalThis !== null) {
  globalThis.consumerState = consumerState;
}

if (kafkaMessagePreview) {
  const initialPreview = (kafkaMessagePreview.textContent || "").trim();
  if (
    !initialPreview ||
    initialPreview === KAFKA_PREVIEW_PLACEHOLDER ||
    initialPreview === KAFKA_PREVIEW_ERROR_TEXT
  ) {
    setKafkaPreviewTip("");
  }
}

  if (kafkaPreviewToggle && kafkaPreviewTooltip && kafkaPreviewSection) {
    const handleToggleEnter = () => {
      if (kafkaPreviewToggle.disabled) {
        return;
      }
    kafkaPreviewToggleHoverActive = true;
    updateKafkaPreviewTooltipVisibility();
  };
  const handleToggleLeave = () => {
    if (kafkaPreviewToggle.disabled) {
      kafkaPreviewToggleHoverActive = false;
      updateKafkaPreviewTooltipVisibility();
      return;
    }
    kafkaPreviewToggleHoverActive = false;
    updateKafkaPreviewTooltipVisibility();
  };
  const handleTooltipEnter = () => {
    kafkaPreviewTooltipHoverActive = true;
    updateKafkaPreviewTooltipVisibility();
  };
  const handleTooltipLeave = () => {
    kafkaPreviewTooltipHoverActive = false;
    updateKafkaPreviewTooltipVisibility();
  };

      kafkaPreviewToggle.addEventListener("mouseenter", handleToggleEnter);
      kafkaPreviewToggle.addEventListener("mouseleave", handleToggleLeave);
      kafkaPreviewToggle.addEventListener("focus", handleToggleEnter);
      kafkaPreviewToggle.addEventListener("blur", handleToggleLeave);

      kafkaPreviewTooltip.addEventListener("mouseenter", handleTooltipEnter);
      kafkaPreviewTooltip.addEventListener("mouseleave", handleTooltipLeave);
      kafkaPreviewTooltip.addEventListener("focus", handleTooltipEnter);
      kafkaPreviewTooltip.addEventListener("blur", handleTooltipLeave);
  kafkaPreviewTooltip.addEventListener("keydown", (event) => {
    if (event.key === "Escape") {
      kafkaPreviewTooltipHoverActive = false;
      kafkaPreviewToggleHoverActive = false;
      setKafkaPreviewPinned(false);
      if (typeof kafkaMessagePreview.focus === "function") {
        if (kafkaPreviewToggle && typeof kafkaPreviewToggle.focus === "function") {
          kafkaPreviewToggle.focus();
        } else {
          kafkaMessagePreview.focus();
        }
      }
    }
  });

  updateKafkaPreviewTooltipVisibility();
}

  if (kafkaPreviewToggle && kafkaPreviewTooltip) {
    kafkaPreviewToggle.addEventListener("click", (event) => {
      event.preventDefault();
      if (kafkaPreviewToggle.disabled) {
        return;
      }
    const tipText = kafkaPreviewTooltip.textContent || "";
    if (!tipText.trim()) {
      setKafkaPreviewPinned(false);
      return;
    }
    const next = !kafkaPreviewPinnedActive;
    setKafkaPreviewPinned(next);
    if (next && typeof kafkaPreviewTooltip.focus === "function") {
      kafkaPreviewTooltip.focus();
    }
    if (!next && kafkaMessagePreview && typeof kafkaMessagePreview.focus === "function") {
      kafkaMessagePreview.focus();
    }
  });
}
const primaryActionButton = usesLegacyExport
  ? (btnExport || btnSend || null)
  : (btnSend || null);

function setButtonAvailability(button, enabled) {
  if (!button) {
    return;
  }
  const shouldEnable = Boolean(enabled);
  button.disabled = !shouldEnable;
  if (shouldEnable) {
    removeAttributeIfPossible(button, "aria-disabled");
    return;
  }
  if (typeof button.setAttribute === "function") {
    button.setAttribute("aria-disabled", "true");
  }
}

function syncTreeDependentActionAvailability(treeReady) {
  const schemaLoaded = Boolean(CURRENT && CURRENT.kind);
  const enableActions = Boolean(schemaLoaded && treeReady);

  if (btnRegenerate) {
    if (isKafkaConsumer) {
      btnRegenerate.disabled = true;
      btnRegenerate.setAttribute("aria-disabled", "true");
    } else {
      setButtonAvailability(btnRegenerate, enableActions);
    }
  }

  if (primaryActionButton) {
    if (usesLegacyExport) {
      setButtonAvailability(primaryActionButton, enableActions);
    } else if (isKafkaConsumer || isKafkaProducer) {
      setButtonAvailability(primaryActionButton, enableActions);
    }
  }
}
const registrySubjectSelect = document.getElementById("registrySubject");
const registrySchemaSelect  = document.getElementById("registrySchema");
const registrySchemaMeta    = document.getElementById("registrySchemaMeta");
const registryState = {
  sessionId: null,
  sessionMeta: null,
  propertiesText: null,
  lastLoadedFileName: "",
  selectedSubject: "",
  selectedVersion: "",
  availableVersions: [],
  versionDetails: [],
  topicBySubject: new Map(),
  subjectByTopic: new Map(),
  availableTopics: [],
  topicPartitions: new Map(),
  partitionBySubject: new Map(),
  clientProperties: {},
  subjectManuallySelected: false,
};

const appPropsState = {
  raw: null,
  index: new Map(),
  fileName: "",
  savedValues: new Map(),
};

const mergedFormState = {
  descendantIndex: new Map(),
  recordInputs: new Map(),
  recordNullToggles: new Map(),
  recordSnapshots: new Map(),
  nullSelectionByPath: new Map(),

};

const recordSummaryState = {
  recordPaths: new Set(),
  descendantsByPath: new Map(),
  listenersBound: false,
};

function ensureRecordSummaryCollections() {
  if (!(recordSummaryState.recordPaths instanceof Set)) {
    recordSummaryState.recordPaths = new Set();
  }
  if (!(recordSummaryState.descendantsByPath instanceof Map)) {
    recordSummaryState.descendantsByPath = new Map();
  }
}

function refreshRecordSummarySnapshots() {
  ensureRecordSummaryCollections();
  recordSummaryState.recordPaths.clear();
  recordSummaryState.descendantsByPath.clear();
  if (mergedFormState.recordInputs instanceof Map) {
    mergedFormState.recordInputs.forEach((_input, path) => {
      recordSummaryState.recordPaths.add(path);
    });
  }
  if (
    mergedFormState.descendantIndex instanceof Map
    && recordSummaryState.descendantsByPath instanceof Map
  ) {
    mergedFormState.descendantIndex.forEach((descendants, path) => {
      if (recordSummaryState.recordPaths.has(path)) {
        recordSummaryState.descendantsByPath.set(path, new Set(descendants));
      }
    });
  }
}

function refreshRecordSnapshotsForPath(path, options = {}) {
  ensureMergedFormStateCollections();
  if (!(mergedFormState.recordInputs instanceof Map) || mergedFormState.recordInputs.size === 0) {
    return;
  }

  const controlsByPath = options.controlsByPath || groupControlsByPath();
  const specByPath = options.specByPath || buildSpecByPath();
  const targets = new Set();

  const canonical = path ? canonicalizePathKey(path) : null;
  const resolvedPath = canonical ? canonical.escaped : path;

  if (!resolvedPath) {
    mergedFormState.recordInputs.forEach((_input, key) => targets.add(key));
  } else {
    const segments = splitPathSegments(resolvedPath);
    for (let i = segments.length; i >= 1; i -= 1) {
      const ancestorKey = segments.slice(0, i).map(escapePathSegment).join(".");
      if (mergedFormState.recordInputs.has(ancestorKey)) {
        targets.add(ancestorKey);
      }
    }
  }

  targets.forEach((recordPath) => {
    const snapshotJson = buildRecordSnapshotJson(recordPath, { controlsByPath, specByPath });
    mergedFormState.recordSnapshots.set(recordPath, snapshotJson);
    const input = mergedFormState.recordInputs.get(recordPath);
    if (input) {
      if (!input.dataset) {
        input.dataset = {};
      }
      input.dataset.snapshot = snapshotJson;
      if (mergedFormState.nullSelectionByPath.get(recordPath) !== "null") {
        input.value = snapshotJson;
      }
    }
  });

  refreshRecordSummarySnapshots();
}

const STATUS_READY_TEXT = "Ready.";

if (kafkaTopicInput && typeof kafkaTopicInput.addEventListener === "function") {
  if (isKafkaProducer && kafkaTopicInput.dataset) {
    if (kafkaTopicInput.dataset.autoTopic === undefined) {
      kafkaTopicInput.dataset.autoTopic = "";
    }
    kafkaTopicInput.addEventListener("input", () => {
      const dataset = kafkaTopicInput.dataset || {};
      const autoValue = dataset.autoTopic || "";
      const currentValue = typeof kafkaTopicInput.value === "string"
        ? kafkaTopicInput.value.trim()
        : "";
      if (autoValue && (!currentValue || currentValue !== autoValue)) {
        dataset.autoTopic = "";
      }
      refreshKafkaPartitionForTopicInput();
    });
  }
  kafkaTopicInput.addEventListener("change", () => {
    refreshKafkaPartitionForTopicInput();
    if (isKafkaConsumer) {
      consumerState.awaitingNextRecord = false;
      const nextTopic = getSelectedKafkaTopic();
      if (!consumerState.subscribed) {
        consumerState.selectedTopic = nextTopic;
      }
      if (nextTopic) {
        const inferredSubject = inferRegistrySubjectForTopic(nextTopic);
        if (inferredSubject) {
          registryState.selectedSubject = inferredSubject;
          registryState.subjectManuallySelected = false;
          if (registrySubjectSelect) {
            ensureSelectHasOption(registrySubjectSelect, inferredSubject);
            registrySubjectSelect.value = inferredSubject;
          }
        } else if (registryState.subjectManuallySelected) {
          if (!registrySubjectMatchesTopic(registryState.selectedSubject, nextTopic)) {
            registryState.selectedSubject = "";
            if (registrySubjectSelect) {
              registrySubjectSelect.value = "";
            }
          }
          registryState.subjectManuallySelected = false;
        }
      } else if (registryState.subjectManuallySelected) {
        registryState.subjectManuallySelected = false;
      }
      syncConsumerControls();
    }
  });
}

if (kafkaPartitionInput && typeof kafkaPartitionInput.addEventListener === "function") {
  kafkaPartitionInput.addEventListener("change", () => {
    if (isKafkaProducer) {
      const subjectKey = typeof registryState.selectedSubject === "string"
        ? registryState.selectedSubject.trim()
        : "";
      if (subjectKey) {
        if (!registryState.partitionBySubject || !(registryState.partitionBySubject instanceof Map)) {
          registryState.partitionBySubject = new Map();
        }
        const mapping = registryState.partitionBySubject;
        const value = typeof kafkaPartitionInput.value === "string"
          ? kafkaPartitionInput.value.trim()
          : "";
        if (!value) {
          mapping.delete(subjectKey);
        } else {
          mapping.set(subjectKey, value);
        }
      }
    }
    if (isKafkaConsumer) {
      const value = typeof kafkaPartitionInput.value === "string"
        ? kafkaPartitionInput.value.trim()
        : "";
      consumerState.selectedPartition = value;
      consumerState.partitionManuallySelected = Boolean(value);
      consumerState.awaitingNextRecord = false;
      if (value) {
        consumerState.canRequestNext = true;
      }
      syncConsumerControls();
    }
  });
}

function buildMemoryAckMessage(ack) {
  if (!ack || typeof ack !== "object") return "";

  if (Number.isInteger(ack.message_id)) {
    const total = Number.isInteger(ack.stored) ? Math.trunc(ack.stored) : null;
    if (total !== null) {
      const plural = total === 1 ? "" : "s";
      return `Stored in in-memory transport as message #${ack.message_id} (${total} message${plural} queued).`;
    }
    return `Stored in in-memory transport as message #${ack.message_id}.`;
  }

  if (Number.isInteger(ack.stored)) {
    const count = Math.trunc(ack.stored);
    const plural = count === 1 ? "" : "s";
    return `Stored in in-memory transport (${count} message${plural} queued).`;
  }

  return "";
}

function summarizeKafkaAck(kafkaAck) {
  if (!kafkaAck || typeof kafkaAck !== "object") return "";

  const status = typeof kafkaAck.status === "string" ? kafkaAck.status.toLowerCase() : "";
  const topic = typeof kafkaAck.topic === "string" && kafkaAck.topic ? kafkaAck.topic : "";
  let partition = null;
  if (Number.isInteger(kafkaAck.partition)) {
    partition = Math.trunc(kafkaAck.partition);
  } else if (typeof kafkaAck.partition === "number" && Number.isFinite(kafkaAck.partition)) {
    partition = Math.trunc(kafkaAck.partition);
  }
  const offset = typeof kafkaAck.offset === "number" && Number.isFinite(kafkaAck.offset)
    ? kafkaAck.offset
    : null;
  const reason = typeof kafkaAck.reason === "string" ? kafkaAck.reason : "";
  const backend = typeof kafkaAck.backend === "string" && kafkaAck.backend ? kafkaAck.backend : "";

  const detailParts = [];
  if (topic) detailParts.push(`topic “${topic}”`);
  if (partition !== null) detailParts.push(`partition ${partition}`);
  if (offset !== null) detailParts.push(`offset ${offset}`);
  const details = detailParts.join(", ");
  const backendText = backend ? ` via ${backend}` : "";

  switch (status) {
    case "delivered":
      if (details) return `Kafka delivery${backendText} to ${details}.`;
      return `Kafka delivery${backendText} succeeded.`;
    case "timeout":
      return `Kafka delivery${backendText} timed out${reason ? ` (${reason})` : ""}.`;
    case "skipped":
    case "disabled":
      return `Kafka delivery skipped${reason ? ` (${reason})` : ""}.`;
    case "error":
      return `Kafka delivery failed${reason ? ` (${reason})` : ""}.`;
    default:
      if (details) return `Kafka delivery details: ${details}.`;
      if (status) return `Kafka delivery status: ${status}.`;
      return "";
  }
}

function buildAckMessages(ack) {
  const messages = [];
  if (!ack || typeof ack !== "object") return messages;

  const memoryMessage = buildMemoryAckMessage(ack);
  if (memoryMessage) messages.push(memoryMessage);

  const kafkaAck = ack && typeof ack === "object" ? ack.kafka : null;
  const kafkaMessage = summarizeKafkaAck(kafkaAck);
  if (kafkaMessage) messages.push(kafkaMessage);

  return messages;
}

function assessKafkaAckStatus(kafkaAck) {
  if (!kafkaAck || typeof kafkaAck !== "object") return "ok";

  const status = typeof kafkaAck.status === "string" ? kafkaAck.status.toLowerCase() : "";
  if (["error", "timeout", "skipped", "disabled"].includes(status)) {
    return "err";
  }
  return "ok";
}

const SVG_ICON_LIBRARY = Object.freeze({
  text: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M3 4h10M3 8h8M3 12h6" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"/></svg>`,
  hash: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M6 3.2v9.6M10 3.2v9.6M3.2 6.4h9.6M3.2 9.6h9.6" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"/></svg>`,
  check: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M4.5 8.5l2.5 2.5 4.5-5.5" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/></svg>`,
  list: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><circle cx="4" cy="4.5" r="1" fill="currentColor"/><circle cx="4" cy="8" r="1" fill="currentColor"/><circle cx="4" cy="11.5" r="1" fill="currentColor"/><path d="M6.5 4.5h6.5M6.5 8h6.5M6.5 11.5h6.5" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"/></svg>`,
  brackets: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M6 3H4v10h2M10 3h2v10h-2" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/></svg>`,
  braces: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M7 3c-1.6 0-2.5 1-2.5 2.5v1.2c0 .8-.7 1.3-1.5 1.3.8 0 1.5.5 1.5 1.3v1.2C4.5 12 5.4 13 7 13M9 3c1.6 0 2.5 1 2.5 2.5v1.2c0 .8.7 1.3 1.5 1.3-.8 0-1.5.5-1.5 1.3v1.2C11.5 12 10.6 13 9 13" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"/></svg>`,
  bits: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><rect x="3.5" y="3.5" width="9" height="9" rx="1.6" ry="1.6" fill="none" stroke="currentColor" stroke-width="1.3"/><path d="M8 3.5v9" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round"/><path d="M3.5 8h9" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round"/></svg>`,
  star: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M8 2.5l1.6 3.3 3.6.5-2.6 2.5.6 3.7L8 11.6l-2.6 1.4.6-3.7-2.6-2.5 3.6-.5z" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round" stroke-linejoin="round"/></svg>`,
  tag: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M4.2 6.6l4.3-4.1H12v3.5l-4.1 4.3-4.3-3.7z" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round" stroke-linejoin="round"/><circle cx="10.6" cy="4.4" r="0.9" fill="currentColor"/></svg>`,
  arrowDown: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M8 4v8M5 9l3 3 3-3" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/></svg>`,
  arrowUp: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M8 12V4M5 7l3-3 3 3" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/></svg>`,
  arrowLeft: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M12 8H4M9 5l-3 3 3 3" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/></svg>`,
  arrowRight: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M4 8h8M7 5l3 3-3 3" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/></svg>`,
  wave: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M2.5 9c1.2-3 2.4 3 3.6 0s2.4 3 3.6 0 2.4 3 3.6 0" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/></svg>`,
  layers: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M4 7l4-3 4 3-4 3-4-3z" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round" stroke-linejoin="round"/><path d="M4.8 9.8l3.2 2.4 3.2-2.4" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round" stroke-linejoin="round"/></svg>`,
  slashCircle: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><circle cx="8" cy="8" r="4.8" fill="none" stroke="currentColor" stroke-width="1.4"/><path d="M5.1 5.1l5.8 5.8" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"/></svg>`,
  question: `<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><circle cx="8" cy="8" r="5.2" fill="none" stroke="currentColor" stroke-width="1.3"/><path d="M8 9.4c0-1.1 1.5-1.2 1.5-2.6 0-.9-.7-1.6-1.5-1.6s-1.5.7-1.5 1.6" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round" stroke-linejoin="round"/><circle cx="8" cy="11.8" r="0.8" fill="currentColor"/></svg>`,
});

const CHIP_ICON_MAP = Object.freeze({
  def: "star",
  fmt: "tag",
  min: "arrowDown",
  max: "arrowUp",
  minL: "arrowLeft",
  maxL: "arrowRight",
  pat: "wave",
  lt: "layers",
  null: "slashCircle",
  const: "tag",
});

const CHIP_LABEL_MAP = Object.freeze({
  def: "Default value",
  fmt: "Format",
  min: "Minimum",
  max: "Maximum",
  minL: "Minimum length",
  maxL: "Maximum length",
  pat: "Pattern",
  lt: "Logical type",
  null: "Nullable",
  const: "Constant value",
});

const COMPOUND_TYPE_NAMES = new Set(["object", "array", "map", "list", "record", "union"]);
const SCHEMA_SUMMARY_MAX_DEPTH = 4;
const SCHEMA_SUMMARY_MAX_CHILDREN = 8;

function injectSvgIcon(target, iconName, fallbackText) {
  if (!target) return;
  let resolved = iconName && SVG_ICON_LIBRARY[iconName] ? iconName : null;
  if (!resolved && SVG_ICON_LIBRARY.question) {
    resolved = "question";
  }
  if (resolved) {
    target.innerHTML = SVG_ICON_LIBRARY[resolved];
    target.setAttribute("data-icon", resolved);
    return;
  }
  target.innerHTML = "";
  target.textContent = fallbackText || "";
  if (fallbackText) {
    target.setAttribute("data-icon", "text");
  }
}

function iconNameForType(primaryType, { isEnum = false, normalizedTypes = [] } = {}) {
  if (isEnum) return "list";
  const type = (primaryType || "").toLowerCase();
  if (type === "string") return "text";
  if (type === "boolean") return "check";
  if (type === "array") return "brackets";
  if (type === "object" || type === "record" || type === "map") return "braces";
  if (type === "bytes" || type === "fixed") return "bits";
  if (type === "null") return "slashCircle";
  if (type === "enum") return "list";
  if (["number", "integer", "int", "long", "float", "double", "decimal"].includes(type)) return "hash";

  const lowerTypes = Array.isArray(normalizedTypes) ? normalizedTypes : [];
  if (lowerTypes.includes("array")) return "brackets";
  if (lowerTypes.some((t) => ["object", "record", "map"].includes(t))) return "braces";
  if (lowerTypes.some((t) => ["number", "integer", "int", "long", "float", "double", "decimal"].includes(t))) return "hash";
  if (lowerTypes.includes("boolean")) return "check";
  if (lowerTypes.some((t) => t === "bytes" || t === "fixed")) return "bits";

  return "question";
}

// ---------- Validation regex defaults ----------
const RX_INTEGER = /^-?(?:0|[1-9]\d*)$/;
const RX_SIGNED_INTEGER = /^[+-]?(?:0|[1-9]\d*)$/;
const BIGINT_MIN_SAFE = BigInt(Number.MIN_SAFE_INTEGER);
const BIGINT_MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);
const RX_NON_NEGATIVE_INTEGER = /^(?:0|[1-9]\d*)$/;
const RX_NUMBER = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/;
const RX_DECIMAL = /^-?(?:0|[1-9]\d*)(?:\.\d+)?$/;
const RX_BOOLEAN = /^(?:true|false)$/;
const RX_BASE64 = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;
const RX_HEX_SPACED = /^(?:[0-9A-Fa-f]{2})(?: [0-9A-Fa-f]{2})*$/;
const RX_HEX_COMPACT = /^[0-9A-Fa-f]+$/;
const RX_UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const RX_DATE = /^(?:\d{4})-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])$/;
const RX_TIME = /^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?$/;
const RX_TIME_MILLIS = /^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,3})?$/;
const RX_TIME_MICROS = /^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,6})?$/;
const RX_TIME_NANOS = /^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,9})?$/;
const RX_DATETIME = /^(?:\d{4})-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/;
const RX_IPV4 = /^(?:25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)(?:\.(?:25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)){3}$/;
const RX_IPV6 = /^((?:[A-Fa-f0-9]{1,4}:){7}[A-Fa-f0-9]{1,4}|(?:[A-Fa-f0-9]{1,4}:){1,7}:|(?:[A-Fa-f0-9]{1,4}:){1,6}:[A-Fa-f0-9]{1,4}|(?:[A-Fa-f0-9]{1,4}:){1,5}(?::[A-Fa-f0-9]{1,4}){1,2}|(?:[A-Fa-f0-9]{1,4}:){1,4}(?::[A-Fa-f0-9]{1,4}){1,3}|(?:[A-Fa-f0-9]{1,4}:){1,3}(?::[A-Fa-f0-9]{1,4}){1,4}|(?:[A-Fa-f0-9]{1,4}:){1,2}(?::[A-Fa-f0-9]{1,4}){1,5}|[A-Fa-f0-9]{1,4}:(?::[A-Fa-f0-9]{1,4}){1,6}|:(?::[A-Fa-f0-9]{1,4}){1,7}|::(?:ffff(?::0{1,4}){0,1}:){0,1}(?:25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)(?:\.(?:25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)){3})$/;
const RX_EMAIL = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const RX_HOSTNAME = /^(?=.{1,253}$)(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)(?:\.(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?))*$/;
const RX_URI = /^[A-Za-z][A-Za-z0-9+.-]*:[^\s]+$/;
const RX_IRI_REFERENCE = /^(?:[A-Za-z][A-Za-z0-9+.-]*:)?(?:\/\/[^\u0000-\u001F\s/?#]*)?[^\u0000-\u001F\s?#]*(?:\?[^\u0000-\u001F\s#]*)?(?:#[^\u0000-\u001F\s]*)?$/u;
const RX_DURATION = /^[-+]?P(?=.*\d)(?:\d+W|(?:(\d+Y)?(\d+M)?(\d+D)?(?:T(\d+H)?(\d+M)?(\d+(?:\.\d+)?S)?)?))$/i;
const RX_UPPER_SNAKE = /^[A-Z]+(?:_[A-Z]+)*$/;
const RX_ULID = /^[0-9A-HJKMNP-TV-Z]{26}$/;

const SUPPORTS_REGEX_V_FLAG = (() => {
  try {
    new RegExp("", "v");
    return true;
  } catch {
    return false;
  }
})();

const SUPPORTS_REGEX_U_FLAG = (() => {
  try {
    new RegExp("", "u");
    return true;
  } catch {
    return false;
  }
})();

const INFO_INTEGER = { regex: RX_INTEGER, description: "an integer" };
const INFO_NUMBER = { regex: RX_NUMBER, description: "a number" };
const INFO_DECIMAL = { regex: RX_DECIMAL, description: "a decimal number" };
const INFO_BOOLEAN = { regex: RX_BOOLEAN, description: "true or false" };
const INFO_BASE64 = { regex: RX_BASE64, description: "a base64-encoded string" };
const INFO_HEX_BYTES = { regex: RX_HEX_SPACED, description: "a spaced hexadecimal string (e.g. \"0A FF\")" };
const INFO_UUID = { regex: RX_UUID, description: "a valid UUID" };
const INFO_DATE = { regex: RX_DATE, description: "a valid calendar date (YYYY-MM-DD)" };
const INFO_TIME = { regex: RX_TIME, description: "a valid time (HH:MM:SS)" };
const INFO_TIME_MILLIS = { regex: RX_TIME_MILLIS, description: "a valid time with millisecond precision" };
const INFO_TIME_MICROS = { regex: RX_TIME_MICROS, description: "a valid time with microsecond precision" };
const INFO_TIME_NANOS = { regex: RX_TIME_NANOS, description: "a valid time with nanosecond precision" };
const INFO_DATETIME = { regex: RX_DATETIME, description: "a valid RFC 3339 timestamp" };
const INFO_IPV4 = { regex: RX_IPV4, description: "a valid IPv4 address" };
const INFO_IPV6 = { regex: RX_IPV6, description: "a valid IPv6 address" };
const INFO_EMAIL = { regex: RX_EMAIL, description: "a valid email address" };
const INFO_HOSTNAME = { regex: RX_HOSTNAME, description: "a valid hostname" };
const INFO_URI = { regex: RX_URI, description: "a valid URI" };
const INFO_URL = { regex: RX_URI, description: "a valid URL" };
const INFO_IRI_REFERENCE = { regex: RX_IRI_REFERENCE, description: "a valid IRI reference" };
const INFO_ULID = { regex: RX_ULID, description: "a valid ULID (26 Crockford base32 characters)" };
const INFO_DURATION = { regex: RX_DURATION, description: "a valid ISO 8601 duration" };
const INFO_INTEGER_TS_MILLIS = { regex: RX_INTEGER, description: "an integer timestamp (milliseconds since epoch)" };
const INFO_INTEGER_TS_MICROS = { regex: RX_INTEGER, description: "an integer timestamp (microseconds since epoch)" };
const INFO_INTEGER_TIME_MILLIS = { regex: RX_NON_NEGATIVE_INTEGER, description: "a non-negative time value in milliseconds" };
const INFO_INTEGER_TIME_MICROS = { regex: RX_NON_NEGATIVE_INTEGER, description: "a non-negative time value in microseconds" };
const INFO_INTEGER_TS_NANOS = { regex: RX_INTEGER, description: "an integer timestamp (nanoseconds since epoch)" };
const INFO_INTEGER_TIME_NANOS = { regex: RX_NON_NEGATIVE_INTEGER, description: "a non-negative time value in nanoseconds" };
const INFO_BASE64_BINARY = { regex: RX_BASE64, description: "a base64-encoded binary string" };
const INFO_BASE64_DECIMAL = { regex: RX_BASE64, description: "a base64-encoded decimal" };
const INFO_BASE64_DURATION = { regex: RX_BASE64, description: "a base64-encoded duration" };
const INFO_HEX_DURATION = { regex: RX_HEX_SPACED, description: "a 12-byte duration (months/days/millis) in spaced hexadecimal" };
const DEFAULT_PATTERN_CATALOG = Object.freeze({
  type: {
    integer: INFO_INTEGER,
    int: INFO_INTEGER,
    long: INFO_INTEGER,
    number: INFO_NUMBER,
    float: INFO_NUMBER,
    double: INFO_NUMBER,
    decimal: INFO_DECIMAL,
    boolean: INFO_BOOLEAN,
    bytes: INFO_HEX_BYTES,
    uuid: INFO_UUID,
  },
  typeFormat: {
    "string:byte": INFO_BASE64,
    "string:binary": INFO_BASE64_BINARY,
    "string:email": INFO_EMAIL,
    "string:uri": INFO_URI,
    "string:url": INFO_URL,
    "string:uri-reference": INFO_URI,
    "string:date-time": INFO_DATETIME,
    "string:datetime": INFO_DATETIME,
    "string:date": INFO_DATE,
    "string:time": INFO_TIME,
    "string:duration": INFO_DURATION,
    "string:hostname": INFO_HOSTNAME,
    "string:ipv4": INFO_IPV4,
    "string:ipv6": INFO_IPV6,
    "string:uuid": INFO_UUID,
    "string:ulid": INFO_ULID,
    "string:iri": INFO_IRI_REFERENCE,
    "string:iri-reference": INFO_IRI_REFERENCE,
  },
  typeLogicalType: {
    "string:uuid": INFO_UUID,
    "string:date": INFO_DATE,
    "int:date": INFO_INTEGER,
    "long:date": INFO_INTEGER,
    "string:time-millis": INFO_TIME_MILLIS,
    "string:time-micros": INFO_TIME_MICROS,
    "string:time-nanos": INFO_TIME_NANOS,
    "int:time-millis": INFO_INTEGER_TIME_MILLIS,
    "long:time-millis": INFO_INTEGER_TIME_MILLIS,
    "int:time-micros": INFO_INTEGER_TIME_MICROS,
    "long:time-micros": INFO_INTEGER_TIME_MICROS,
    "int:time-nanos": INFO_INTEGER_TIME_NANOS,
    "long:time-nanos": INFO_INTEGER_TIME_NANOS,
    "string:timestamp-millis": INFO_DATETIME,
    "string:local-timestamp-millis": INFO_DATETIME,
    "string:timestamp-micros": INFO_DATETIME,
    "string:local-timestamp-micros": INFO_DATETIME,
    "string:timestamp-nanos": INFO_DATETIME,
    "string:local-timestamp-nanos": INFO_DATETIME,
    "long:timestamp-millis": INFO_INTEGER_TS_MILLIS,
    "int:timestamp-millis": INFO_INTEGER_TS_MILLIS,
    "long:local-timestamp-millis": INFO_INTEGER_TS_MILLIS,
    "int:local-timestamp-millis": INFO_INTEGER_TS_MILLIS,
    "long:timestamp-micros": INFO_INTEGER_TS_MICROS,
    "int:timestamp-micros": INFO_INTEGER_TS_MICROS,
    "long:local-timestamp-micros": INFO_INTEGER_TS_MICROS,
    "int:local-timestamp-micros": INFO_INTEGER_TS_MICROS,
    "long:timestamp-nanos": INFO_INTEGER_TS_NANOS,
    "int:timestamp-nanos": INFO_INTEGER_TS_NANOS,
    "long:local-timestamp-nanos": INFO_INTEGER_TS_NANOS,
    "int:local-timestamp-nanos": INFO_INTEGER_TS_NANOS,
    "string:decimal": ({ spec }) => decimalPatternInfoForSpec(spec),
    "bytes:decimal": ({ spec }) => decimalPatternInfoForSpec(spec),
    "fixed:decimal": ({ spec }) => decimalPatternInfoForSpec(spec),
    "decimal:decimal": ({ spec }) => decimalPatternInfoForSpec(spec),
    "string:duration": INFO_DURATION,
    "bytes:duration": INFO_HEX_DURATION,
    "fixed:duration": INFO_HEX_DURATION,
  },
});

function resolveDefaultRegexInfo(spec, type, fmt, logicalType) {
  if (!spec) return null;
  const ctx = { spec, type, format: fmt, logicalType };

  if (logicalType) {
    const ltKey = `${type}:${logicalType}`;
    const ltEntry = DEFAULT_PATTERN_CATALOG.typeLogicalType[ltKey];
    if (ltEntry) {
      return (typeof ltEntry === "function") ? ltEntry(ctx) : ltEntry;
    }
  }

  if (fmt) {
    const fmtKey = `${type}:${fmt}`;
    const fmtEntry = DEFAULT_PATTERN_CATALOG.typeFormat[fmtKey];
    if (fmtEntry) {
      return (typeof fmtEntry === "function") ? fmtEntry(ctx) : fmtEntry;
    }
  }

  const typeEntry = DEFAULT_PATTERN_CATALOG.type[type];
  if (typeEntry) {
    return (typeof typeEntry === "function") ? typeEntry(ctx) : typeEntry;
  }

  return null;
}

function matchesDefaultPattern(info, rawValue, trimmedValue) {
  if (!info) return true;
  if (rawValue !== trimmedValue) return false;
  return info.regex.test(trimmedValue);
}

function safeCompileRegex(pattern) {
  if (typeof pattern !== "string" || pattern === "") return null;
  try {
    return new RegExp(pattern);
  } catch {
    return null;
  }
}

function patternValidForInput(pattern) {
  if (typeof pattern !== "string" || pattern === "") return false;
  if (SUPPORTS_REGEX_V_FLAG) {
    try {
      new RegExp(pattern, "v");
    } catch {
      return false;
    }
  } else if (SUPPORTS_REGEX_U_FLAG) {
    try {
      new RegExp(pattern, "u");
    } catch {
      return false;
    }
  }
  return true;
}

function regexSourceEquals(a, b) {
  if (!a || !b) return false;
  return a.source === b.source;
}

function base64DecodedLength(str) {
  if (typeof str !== "string") return null;
  if (str.length % 4 !== 0) return null;
  let padding = 0;
  if (str.endsWith("==")) padding = 2;
  else if (str.endsWith("=")) padding = 1;
  return (str.length / 4) * 3 - padding;
}

function decodeBase64ToBytes(str) {
  const raw = (typeof str === "string") ? str.trim() : "";
  if (raw === "") return [];
  if (raw.length % 4 !== 0) {
    throw new Error("Invalid base64 length");
  }
  if (!/^[A-Za-z0-9+/]+={0,2}$/.test(raw)) {
    throw new Error("Invalid base64 alphabet");
  }

  if (typeof atob === "function") {
    const binary = atob(raw);
    const out = new Array(binary.length);
    for (let i = 0; i < binary.length; i += 1) {
      out[i] = binary.charCodeAt(i);
    }
    return out;
  }

  if (typeof Buffer !== "undefined") {
    const buf = Buffer.from(raw, "base64");
    return Array.from(buf.values());
  }

  throw new Error("Base64 decoder unavailable");
}

function encodeBytesToBase64(bytes) {
  if (!bytes || bytes.length === 0) return "";

  if (typeof btoa === "function") {
    let binary = "";
    for (let i = 0; i < bytes.length; i += 1) {
      binary += String.fromCharCode(bytes[i] & 0xFF);
    }
    return btoa(binary);
  }

  if (typeof Buffer !== "undefined") {
    return Buffer.from(bytes).toString("base64");
  }

  throw new Error("Base64 encoder unavailable");
}

function normalizeHexInput(raw) {
  if (raw === undefined || raw === null) return "";
  let str = String(raw);
  if (str === "") return "";
  str = str.trim();
  if (str === "") return "";
  return str.replace(/\s+/g, " ").toUpperCase();
}

function hexStringByteLength(str) {
  if (typeof str !== "string") return null;
  const normalized = normalizeHexInput(str);
  if (normalized === "") return 0;
  const compact = normalized.replace(/ /g, "");
  if (compact.length % 2 !== 0) return null;
  if (!RX_HEX_COMPACT.test(compact)) return null;
  return compact.length / 2;
}

function hexStringToBytes(str) {
  const normalized = normalizeHexInput(str);
  if (normalized === "") return [];
  const compact = normalized.replace(/ /g, "");
  if (compact.length % 2 !== 0 || !RX_HEX_COMPACT.test(compact)) {
    throw new Error("Invalid hexadecimal input");
  }
  const out = new Array(compact.length / 2);
  for (let i = 0; i < compact.length; i += 2) {
    out[i / 2] = parseInt(compact.slice(i, i + 2), 16);
  }
  return out;
}

function bytesToHexString(bytes) {
  if (!bytes) return "";
  const iterable = Array.isArray(bytes)
    ? bytes
    : (typeof Buffer !== "undefined" && Buffer.isBuffer && Buffer.isBuffer(bytes))
      ? Array.from(bytes.values())
      : (bytes instanceof ArrayBuffer)
        ? Array.from(new Uint8Array(bytes).values())
        : (ArrayBuffer.isView && ArrayBuffer.isView(bytes))
          ? Array.from(new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength).values())
          : Array.from(bytes);
  if (!iterable || iterable.length === 0) return "";
  return iterable.map((b) => {
    const n = Number(b) & 0xFF;
    return n.toString(16).padStart(2, "0").toUpperCase();
  }).join(" ");
}

function zeroFilledHexString(byteCount) {
  const count = Number(byteCount);
  if (Number.isFinite(count)) {
    if (count <= 0) return "";
    const rounded = Math.trunc(count);
    return Array.from({ length: rounded }, () => "00").join(" ");
  }
  return "00 00 00 00";
}

function randomHexString(byteCount, rnd) {
  const count = Number(byteCount);
  if (!Number.isFinite(count) || count <= 0) return "";
  const bytes = randomByteArray(Math.trunc(count), typeof rnd === "function" ? rnd : Math.random);
  return bytesToHexString(bytes);
}

function encodeDurationToHex(months, days, milliseconds) {
  const buffer = new ArrayBuffer(12);
  const view = new DataView(buffer);
  view.setInt32(0, Math.trunc(months) || 0, true);
  view.setInt32(4, Math.trunc(days) || 0, true);
  view.setInt32(8, Math.trunc(milliseconds) || 0, true);
  return bytesToHexString(new Uint8Array(buffer));
}

function sampleDurationHexString(rnd, byteLength) {
  const generator = typeof rnd === "function" ? rnd : Math.random;
  const size = Number.isFinite(byteLength) ? Number(byteLength) : 12;
  if (!Number.isFinite(size) || size <= 0) {
    return "";
  }
  if (size !== 12) {
    return zeroFilledHexString(size);
  }
  const months = 6 + Math.floor(generator() * 48);   // 6–53 months
  const days = 3 + Math.floor(generator() * 28);      // 3–30 days
  const millisBase = 3600000;                         // one hour
  const millisRange = 604800000;                      // up to seven days
  const millis = millisBase + Math.floor(generator() * millisRange);
  return encodeDurationToHex(months, days, millis);
}

function hexStringFromValue(value) {
  if (value === undefined || value === null) return "";
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (trimmed === "") return "";
    const normalized = normalizeHexInput(trimmed);
    if (normalized && RX_HEX_SPACED.test(normalized)) {
      return normalized;
    }
    const compact = normalized.replace(/ /g, "");
    if (compact && compact.length % 2 === 0 && RX_HEX_COMPACT.test(compact)) {
      return normalized;
    }
    try {
      const decoded = decodeBase64ToBytes(trimmed);
      if (decoded && decoded.length > 0) {
        return bytesToHexString(decoded);
      }
    } catch {
      // ignore and fall through
    }
    return normalized;
  }
  if (Array.isArray(value)) {
    return bytesToHexString(value);
  }
  if (typeof Buffer !== "undefined" && Buffer.isBuffer && Buffer.isBuffer(value)) {
    return bytesToHexString(value);
  }
  if (value instanceof ArrayBuffer) {
    return bytesToHexString(new Uint8Array(value));
  }
  if (ArrayBuffer.isView && ArrayBuffer.isView(value)) {
    return bytesToHexString(new Uint8Array(value.buffer, value.byteOffset, value.byteLength));
  }
  return normalizeHexInput(String(value));
}

function randomByteArray(len, rnd) {
  const out = new Array(Math.max(0, len));
  for (let i = 0; i < out.length; i += 1) {
    out[i] = Math.floor(rnd() * 256) & 0xFF;
  }
  return out;
}

function decimalMetadata(spec) {
  if (!spec) return null;
  const logical = (spec.logicalType || "").toLowerCase();
  if (logical !== "decimal") return null;

  const precisionRaw = Number(spec.precision);
  const hasPrecision = Number.isFinite(precisionRaw) && precisionRaw > 0;
  const precision = hasPrecision ? Math.trunc(precisionRaw) : null;

  const scaleRaw = Number(spec.scale);
  const hasScale = Number.isFinite(scaleRaw) && scaleRaw >= 0;
  let scale = hasScale ? Math.trunc(scaleRaw) : 0;
  if (!Number.isFinite(scale) || scale < 0) scale = 0;
  if (precision !== null && scale > precision) scale = precision;

  const maxWholeDigits = (precision !== null && hasScale)
    ? Math.max(0, precision - scale)
    : (precision !== null ? Math.max(0, precision) : null);

  return {
    precision,
    scale,
    hasPrecision,
    hasScale,
    maxWholeDigits,
  };
}

function decimalExpectation(meta) {
  if (!meta) return "a decimal number";
  const { precision, scale, hasPrecision, hasScale, maxWholeDigits } = meta;
  if (hasPrecision && hasScale && scale > 0 && maxWholeDigits !== null) {
    if (maxWholeDigits > 0) {
      return `a decimal number with up to ${maxWholeDigits} digits before the decimal point and up to ${scale} digits after it`;
    }
    return `a decimal number with up to ${scale} digits after the decimal point`;
  }
  if (hasPrecision && precision !== null) {
    return `a decimal number with up to ${precision} digits`;
  }
  if (hasScale && scale > 0) {
    return `a decimal number with up to ${scale} fractional digits`;
  }
  return "a decimal number";
}

function decimalPatternInfoForSpec(spec) {
  const meta = decimalMetadata(spec);
  let rawType = spec?.type;
  if (Array.isArray(rawType)) {
    rawType = rawType.find((t) => t && String(t).toLowerCase() !== "null") ?? rawType[0];
  }
  const normalizedType = rawType ? String(rawType).toLowerCase() : "";
  if (normalizedType === "bytes" || normalizedType === "fixed") {
    return INFO_HEX_BYTES;
  }
  return {
    regex: RX_DECIMAL,
    description: decimalExpectation(meta),
  };
}

function normalizeDecimalInput(raw, meta) {
  if (raw === undefined || raw === null) return null;
  let str = String(raw).trim();
  if (str === "") return null;

  let negative = false;
  const firstChar = str[0];
  if (firstChar === "+" || firstChar === "-") {
    negative = (firstChar === "-");
    str = str.slice(1);
  }

  if (str === "") return null;

  const parts = str.split(".");
  if (parts.length > 2) return null;

  let whole = parts[0];
  let fraction = parts.length === 2 ? parts[1] : "";
  if (whole === "" && fraction !== "") whole = "0";
  if (whole === "") whole = "0";
  if (!/^\d+$/.test(whole)) return null;
  if (fraction && !/^\d+$/.test(fraction)) return null;

  fraction = fraction || "";
  const scale = Math.max(0, meta?.scale ?? 0);
  const enforceScale = Boolean(meta?.hasScale);

  if (enforceScale && fraction.length > scale) return null;

  let workingFraction = fraction;
  if (enforceScale) {
    workingFraction = scale > 0 ? fraction.padEnd(scale, "0") : "";
  }

  const unscaledDigits = `${whole}${workingFraction}`.replace(/^0+/, "") || "0";
  if (meta?.hasPrecision && meta.precision && unscaledDigits.length > meta.precision) {
    return null;
  }

  let normalizedWhole = whole.replace(/^0+(?=\d)/, "");
  if (normalizedWhole === "") normalizedWhole = "0";

  let normalized = normalizedWhole;
  if (enforceScale) {
    if (scale > 0) {
      normalized += `.${workingFraction}`;
    }
  } else if (workingFraction.length > 0) {
    normalized += `.${workingFraction}`;
  }

  const allZero = unscaledDigits === "0";
  if (negative && !allZero) {
    normalized = `-${normalized}`;
  }

  return {
    normalized,
    numeric: Number(normalized),
    scale,
  };
}

function sampleDecimalString(meta) {
  if (!meta || !meta.hasScale) return "0";
  const scale = Math.max(0, meta.scale ?? 0);
  if (scale === 0) return "0";
  return `0.${"0".repeat(scale)}`;
}

function sampleBase64String({ rnd, byteLength, minChars, maxChars, exactChars }) {
  if (typeof rnd !== "function") return "";

  if (typeof byteLength === "number" && byteLength >= 0) {
    if (byteLength === 0) return "";
    return encodeBytesToBase64(randomByteArray(byteLength, rnd));
  }

  let minGroups = 0;
  if (typeof exactChars === "number") {
    if (exactChars <= 0) return "";
    minGroups = Math.ceil(exactChars / 4);
  } else if (typeof minChars === "number" && minChars > 0) {
    minGroups = Math.ceil(minChars / 4);
  }
  if (minGroups <= 0) minGroups = 1;

  let maxGroups = Number.POSITIVE_INFINITY;
  if (typeof maxChars === "number" && maxChars >= 0) {
    const capped = Math.floor(maxChars / 4);
    if (capped <= 0) return null;
    maxGroups = capped;
  }

  if (typeof exactChars === "number" && exactChars > 0) {
    const exactGroups = Math.ceil(exactChars / 4);
    minGroups = Math.max(minGroups, exactGroups);
    maxGroups = Math.min(maxGroups, exactGroups);
  }

  if (!Number.isFinite(maxGroups)) {
    maxGroups = Math.max(minGroups, 1);
  }

  if (maxGroups < minGroups) {
    // Constraints incompatible with base64 string lengths
    return null;
  }

  const groups = Math.max(1, Math.min(maxGroups, minGroups));
  const byteCount = groups * 3;
  const value = encodeBytesToBase64(randomByteArray(byteCount, rnd));

  if (typeof minChars === "number" && value.length < minChars) {
    const neededGroups = Math.ceil(minChars / 4);
    if (neededGroups > groups) {
      const grownByteCount = neededGroups * 3;
      const grownValue = encodeBytesToBase64(randomByteArray(grownByteCount, rnd));
      if (typeof maxChars === "number" && grownValue.length > maxChars) {
        return null;
      }
      return grownValue;
    }
  }

  if (typeof maxChars === "number" && value.length > maxChars) {
    const reducedGroups = Math.floor(maxChars / 4);
    if (reducedGroups <= 0) return null;
    const reducedValue = encodeBytesToBase64(randomByteArray(reducedGroups * 3, rnd));
    if (reducedValue.length > maxChars) return null;
    return reducedValue;
  }

  return value;
}

// ---------- Status helper ----------
function updateConsumerNextButtonForStatus(text, kind = "info") {
  if (!isKafkaConsumer || !btnNext) {
    return;
  }
  const statusText = typeof text === "string" ? text.trim().toLowerCase() : "";
  const shouldHighlight = statusText.includes("message received");
  const hasClassListApi = Boolean(btnNext.classList && typeof btnNext.classList.toggle === "function");
  if (hasClassListApi) {
    btnNext.classList.toggle("consumer-next-has-message", shouldHighlight);
  } else if (btnNext.classList && typeof btnNext.classList.add === "function") {
    if (shouldHighlight) {
      btnNext.classList.add("consumer-next-has-message");
    } else {
      btnNext.classList.remove("consumer-next-has-message");
    }
  } else if (typeof btnNext.className === "string") {
    const classes = new Set(btnNext.className.split(/\s+/).filter(Boolean));
    if (shouldHighlight) {
      classes.add("consumer-next-has-message");
    } else {
      classes.delete("consumer-next-has-message");
    }
    btnNext.className = Array.from(classes).join(" ");
  }
  if (!shouldHighlight) {
    const shouldRemove = !statusText || kind === "err" || !statusText.includes("message received");
    if (shouldRemove) {
      if (btnNext.classList && typeof btnNext.classList.remove === "function") {
        btnNext.classList.remove("consumer-next-has-message");
      } else if (typeof btnNext.className === "string") {
        const classes = new Set(btnNext.className.split(/\s+/).filter(Boolean));
        classes.delete("consumer-next-has-message");
        btnNext.className = Array.from(classes).join(" ");
      }
    }
  }
}

function setStatus(text, kind = "info") {
  if (!statusMsg) return;
  statusMsg.textContent = text;
  const hasClassListApi = Boolean(
    statusMsg.classList
    && typeof statusMsg.classList.remove === "function"
    && typeof statusMsg.classList.add === "function"
  );
  if (hasClassListApi) {
    statusMsg.classList.remove("ok", "err", "info");
    statusMsg.classList.add(kind);
  }
  updateConsumerNextButtonForStatus(text, kind);
}

function showReadyStatus() {
  setStatus(STATUS_READY_TEXT, "info");
}

// ---------- Enable Load only if file OR URL present ----------
function toggleLoadEnabled() {
  if (!btnLoad) return;
  const hasFile = !!(fileInput && fileInput.files && fileInput.files.length > 0);
  const hasURL  = schemaUrl ? schemaUrl.value.trim().length > 0 : false;
  btnLoad.disabled = !(hasFile || hasURL);
}
function handleSchemaSourceInput() {
  toggleLoadEnabled();
  showReadyStatus();
}

if (fileInput) {
  fileInput.addEventListener("change", handleSchemaSourceInput);
}
if (schemaUrl) {
  schemaUrl.addEventListener("input", handleSchemaSourceInput);
}

// ---------- Deterministic RNG ----------
function hashString(s, initialSeed) {
  const base = Number.isFinite(initialSeed) ? initialSeed : 2166136261;
  let h = base >>> 0;
  for (let i = 0; i < s.length; i++) { h ^= s.charCodeAt(i); h = Math.imul(h, 16777619); }
  return h >>> 0;
}

function computeDynamicSeedBase(schema) {
  const timestampSeed = Date.now();
  let schemaSignature = "";
  if (schema !== undefined) {
    try {
      schemaSignature = JSON.stringify(schema) || "";
    } catch {
      schemaSignature = "";
    }
  }
  const combined = `${schemaSignature}::${timestampSeed}`;
  return hashString(combined, timestampSeed);
}
function rngFor(path) {
  let seed = (CURRENT.seedBase ^ hashString(path)) >>> 0;
  return () => { seed ^= seed << 13; seed ^= seed >>> 17; seed ^= seed << 5; return ((seed >>> 0) / 0xFFFFFFFF); };
}

// Parse possibly-string numbers; return undefined if not finite.
function num(v) {
  const n = Number(v);
  return Number.isFinite(n) ? n : undefined;
}

function logicalDurationByteLength(spec, logicalType) {
  const lt = (logicalType || "").toLowerCase();
  if (lt !== "duration") return undefined;
  const candidate = (spec && Object.prototype.hasOwnProperty.call(spec, "logicalSize"))
    ? num(spec.logicalSize)
    : undefined;
  if (Number.isFinite(candidate) && candidate >= 0) {
    return Math.trunc(candidate);
  }
  const sizeFacet = (spec && Object.prototype.hasOwnProperty.call(spec, "size"))
    ? num(spec.size)
    : undefined;
  if (Number.isFinite(sizeFacet) && sizeFacet >= 0) {
    return Math.trunc(sizeFacet);
  }
  return 12;
}

function isNullLiteral(value) {
  return typeof value === "string" && value.trim().toLowerCase() === "null";
}

function generateUUIDv4(rnd) {
  return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
    const r = Math.floor(rnd() * 16);
    const v = c === "x" ? r : ((r & 0x3) | 0x8);
    return v.toString(16);
  });
}

const ULID_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";

function generateULID(rnd) {
  const alphabet = ULID_ALPHABET;
  const alphabetLength = alphabet.length;

  const encodeTime = (time, length) => {
    let remaining = Math.max(0, Math.trunc(time));
    const chars = Array(length);
    for (let i = length - 1; i >= 0; i -= 1) {
      chars[i] = alphabet[remaining % alphabetLength];
      remaining = Math.floor(remaining / alphabetLength);
    }
    return chars.join("");
  };

  const encodeRandom = (length) => {
    let out = "";
    for (let i = 0; i < length; i += 1) {
      const index = Math.floor(rnd() * alphabetLength);
      out += alphabet[index];
    }
    return out;
  };

  const timestampPart = encodeTime(Date.now(), 10);
  const randomPart = encodeRandom(16);
  return `${timestampPart}${randomPart}`;
}

function isFiniteNumber(value) {
  return typeof value === "number" && Number.isFinite(value);
}

function decimalPlacesFromNumber(num) {
  if (!isFiniteNumber(num)) return 0;
  const str = num.toString().toLowerCase();
  if (str.includes("e-")) {
    const [coeff, exp] = str.split("e-");
    const exponent = Number(exp);
    const fraction = (coeff.split(".")[1] || "").length;
    return exponent + fraction;
  }
  const dot = str.indexOf(".");
  return dot >= 0 ? (str.length - dot - 1) : 0;
}

function alignNumberToMultiple(value, factor, integer) {
  if (!isFiniteNumber(factor) || factor === 0) {
    return integer ? Math.trunc(value) : value;
  }
  const quotient = value / factor;
  const nearest = Math.round(quotient);
  const aligned = nearest * factor;
  return integer ? Math.trunc(aligned) : aligned;
}

function isMultipleWithinTolerance(value, factor) {
  if (!isFiniteNumber(value)) return false;
  if (!isFiniteNumber(factor) || factor === 0) return true;
  const quotient = value / factor;
  const nearest = Math.round(quotient);
  const tolerance = Math.max(1e-9, Math.abs(quotient) * 1e-9);
  return Math.abs(quotient - nearest) <= tolerance;
}

function formatNumberForOutput(value, { integer, multipleOf }) {
  if (integer) {
    return String(Math.trunc(value));
  }
  if (isFiniteNumber(multipleOf) && multipleOf !== 0) {
    const decimals = Math.max(0, decimalPlacesFromNumber(multipleOf));
    const aligned = alignNumberToMultiple(value, multipleOf, false);
    return aligned.toFixed(decimals);
  }
  const rounded = Math.round(value * 1e6) / 1e6;
  return String(rounded);
}

function findValidMultipleCandidate(constraints, multipleOf, integer) {
  if (!isFiniteNumber(multipleOf) || multipleOf === 0) {
    return integer ? 0 : 0.0;
  }

  const step = Math.abs(multipleOf);
  const probes = [];
  const { minimum, maximum, exclusiveMinimum, exclusiveMaximum } = constraints;

  if (isFiniteNumber(minimum)) probes.push(minimum);
  if (isFiniteNumber(exclusiveMinimum)) probes.push(exclusiveMinimum + step);
  if (isFiniteNumber(maximum)) probes.push(maximum);
  if (isFiniteNumber(exclusiveMaximum)) probes.push(exclusiveMaximum - step);
  probes.push(0);
  probes.push(step);
  probes.push(-step);

  const augmented = { ...constraints, multipleOf };

  for (const base of probes) {
    if (!isFiniteNumber(base)) continue;
    let candidate = alignNumberToMultiple(base, multipleOf, integer);
    let attempts = 0;
    while (!respectsNumericConstraints(candidate, augmented) && attempts < 12) {
      if (
        (isFiniteNumber(minimum) && candidate < minimum) ||
        (isFiniteNumber(exclusiveMinimum) && candidate <= exclusiveMinimum)
      ) {
        candidate += step;
      } else if (
        (isFiniteNumber(maximum) && candidate > maximum) ||
        (isFiniteNumber(exclusiveMaximum) && candidate >= exclusiveMaximum)
      ) {
        candidate -= step;
      } else {
        candidate += step;
      }
      attempts += 1;
    }
    if (respectsNumericConstraints(candidate, augmented)) {
      return candidate;
    }
  }

  return alignNumberToMultiple(step, multipleOf, integer);
}

const DEFAULT_INTEGER_RANGE = 1000;
const DEFAULT_FLOAT_RANGE = 1000;
const FALLBACK_RANGE_CAP = 1_000_000;

function fallbackSpan(bound, defaultSpan) {
  if (!Number.isFinite(bound)) {
    return defaultSpan;
  }
  const magnitude = Math.abs(bound);
  if (!magnitude) {
    return defaultSpan;
  }
  return Math.min(FALLBACK_RANGE_CAP, Math.max(defaultSpan, magnitude));
}

function pickNumberWithinConstraints(spec, rnd, { integer, multipleOf }) {
  const minInc = num(spec?.minimum ?? spec?.min);
  const maxInc = num(spec?.maximum ?? spec?.max);
  const minExc = num(spec?.exclusiveMinimum);
  const maxExc = num(spec?.exclusiveMaximum);

  let candidate;

  if (integer) {
    const lows = [];
    if (minInc !== undefined) lows.push(Math.ceil(minInc));
    if (minExc !== undefined) lows.push(Math.floor(minExc) + 1);
    const low = lows.length ? Math.max(...lows) : undefined;

    const highs = [];
    if (maxInc !== undefined) highs.push(Math.floor(maxInc));
    if (maxExc !== undefined) highs.push(Math.ceil(maxExc) - 1);
    const high = highs.length ? Math.min(...highs) : undefined;

    if (low !== undefined && high !== undefined && low > high) {
      candidate = low;
    } else if (low !== undefined && high !== undefined) {
      const span = high - low;
      if (span <= 0) candidate = low;
      else {
        const offset = Math.floor(rnd() * (span + 1));
        candidate = low + offset;
      }
    } else if (low !== undefined) {
      const span = Math.max(1, Math.round(fallbackSpan(low, DEFAULT_INTEGER_RANGE)));
      candidate = low + Math.floor(rnd() * (span + 1));
    } else if (high !== undefined) {
      const span = Math.max(1, Math.round(fallbackSpan(high, DEFAULT_INTEGER_RANGE)));
      candidate = high - Math.floor(rnd() * (span + 1));
    } else {
      candidate = Math.floor(rnd() * (DEFAULT_INTEGER_RANGE + 1));
    }
    candidate = Math.trunc(candidate);
  } else {
    let low = minInc;
    if (minExc !== undefined) {
      const candidateMin = minExc + 1e-6;
      low = (low !== undefined) ? Math.max(low, candidateMin) : candidateMin;
    }

    let high = maxInc;
    if (maxExc !== undefined) {
      const candidateMax = maxExc - 1e-6;
      high = (high !== undefined) ? Math.min(high, candidateMax) : candidateMax;
    }

    if (low !== undefined && high !== undefined) {
      if (low > high) candidate = low;
      else {
        const span = high - low;
        candidate = (span <= 0) ? low : (low + rnd() * span);
      }
    } else if (low !== undefined) {
      const span = fallbackSpan(low, DEFAULT_FLOAT_RANGE);
      candidate = low + rnd() * span;
    } else if (high !== undefined) {
      const span = fallbackSpan(high, DEFAULT_FLOAT_RANGE);
      candidate = high - rnd() * span;
    } else {
      candidate = rnd() * DEFAULT_FLOAT_RANGE;
    }
  }

  if (isFiniteNumber(multipleOf) && multipleOf !== 0) {
    const augmented = { ...spec, multipleOf };
    const aligned = alignNumberToMultiple(candidate, multipleOf, !!integer);
    if (respectsNumericConstraints(aligned, augmented)) {
      return aligned;
    }
    return findValidMultipleCandidate(spec, multipleOf, !!integer);
  }

  return candidate;
}

function respectsNumericConstraints(value, { minimum, maximum, exclusiveMinimum, exclusiveMaximum, multipleOf }) {
  if (typeof value !== "number" || Number.isNaN(value)) return false;
  if (typeof minimum === "number" && value < minimum) return false;
  if (typeof maximum === "number" && value > maximum) return false;
  if (typeof exclusiveMinimum === "number" && value <= exclusiveMinimum) return false;
  if (typeof exclusiveMaximum === "number" && value >= exclusiveMaximum) return false;
  if (multipleOf !== undefined && multipleOf !== null) {
    if (!isMultipleWithinTolerance(value, Number(multipleOf))) return false;
  }
  return true;
}

// Clamp/pad/truncate to [minL, maxL]; if exact length given, enforce it.
function fitLength(s, { minL, maxL, exact }) {
  let out = String(s ?? "");
  if (typeof exact === "number") {
    if (out.length < exact) out = out + "x".repeat(exact - out.length);
    else if (out.length > exact) out = out.slice(0, exact);
    return out;
  }
  if (typeof minL === "number" && out.length < minL) {
    out = out + "x".repeat(minL - out.length);
  }
  if (typeof maxL === "number" && out.length > maxL) {
    out = out.slice(0, maxL);
  }
  return out;
}

function clampLen(s, minL, maxL) {
  let out = String(s ?? "");
  if (typeof minL === "number" && out.length < minL) {
    out = out + "x".repeat(minL - out.length);
  }
  if (typeof maxL === "number" && out.length > maxL) {
    out = out.slice(0, maxL);
  }
  return out;
}

function boundedNumber(rnd, minNum, maxNum, isInt = false) {
  // pick inside [min, max] if provided, else a reasonable default
  if (typeof minNum === "number" && typeof maxNum === "number") {
    const span = maxNum - minNum;
    const v = minNum + rnd() * (span || 1);
    return isInt ? Math.round(v) : v;
  }
  if (typeof minNum === "number") {
    const v = minNum + rnd() * (Math.abs(minNum) + 1000);
    return isInt ? Math.round(v) : v;
  }
  if (typeof maxNum === "number") {
    const v = maxNum - rnd() * (Math.abs(maxNum) + 1000);
    return isInt ? Math.round(v) : v;
  }
  const v = rnd() * 1000;
  return isInt ? Math.round(v) : v;
}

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

  const shouldAutoSelect = Boolean(autoSelect) && partitionCount > 0;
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

// ---------- Path helpers ----------
function splitPathSegments(path) {
  if (path === undefined || path === null) return [];
  const raw = String(path);
  const segments = [];
  let current = "";
  let escaping = false;
  for (let i = 0; i < raw.length; i += 1) {
    const ch = raw[i];
    if (escaping) {
      current += ch;
      escaping = false;
      continue;
    }
    if (ch === "\\") {
      escaping = true;
      continue;
    }
    if (ch === ".") {
      segments.push(current);
      current = "";
      continue;
    }
    current += ch;
  }
  if (escaping) current += "\\";
  segments.push(current);
  return segments
    .filter(segment => segment !== "")
    .map(segment => segment.replace(/~1/g, "/").replace(/~0/g, "~"));
}

function escapePathSegment(segment) {
  const value = segment === undefined || segment === null ? "" : String(segment);
  return value.replace(/\\/g, "\\\\").replace(/\./g, "\\.");
}

function canonicalizePathKey(key) {
  const segments = splitPathSegments(key);
  if (segments.length === 0) return null;
  const display = segments.join(".");
  const escaped = segments.map(escapePathSegment).join(".");
  return { display, escaped };
}

function resetMergedFormState() {
  mergedFormState.descendantIndex = new Map();
  mergedFormState.recordInputs = new Map();
  mergedFormState.recordNullToggles = new Map();
  mergedFormState.recordSnapshots = new Map();
  mergedFormState.nullSelectionByPath = new Map();
}

function fieldPathKey(field) {
  if (!field) return "";
  const raw = field.path || field.name || "";
  if (!raw) return "";
  const canonical = canonicalizePathKey(raw);
  return canonical ? canonical.escaped : raw;
}

function buildFieldDescendantIndex(fields) {
  const index = new Map();
  const list = Array.isArray(fields) ? fields : [];
  list.forEach((field) => {
    const key = fieldPathKey(field);
    if (!key) return;
    const segments = splitPathSegments(key);
    for (let i = 1; i < segments.length; i += 1) {
      const ancestorSegments = segments.slice(0, i);
      const ancestorKey = ancestorSegments.map(escapePathSegment).join(".");
      if (!ancestorKey) continue;
      if (!index.has(ancestorKey)) {
        index.set(ancestorKey, new Set());
      }
      index.get(ancestorKey).add(key);
    }
  });
  return index;
}

function ensureMergedFormStateCollections({ resetRecordCaches = false } = {}) {
  if (!(mergedFormState.descendantIndex instanceof Map)) {
    mergedFormState.descendantIndex = new Map();
  }
  if (!(mergedFormState.recordInputs instanceof Map)) {
    mergedFormState.recordInputs = new Map();
  } else if (resetRecordCaches) {
    mergedFormState.recordInputs.clear();
  }
  if (!(mergedFormState.recordNullToggles instanceof Map)) {
    mergedFormState.recordNullToggles = new Map();
  } else if (resetRecordCaches) {
    mergedFormState.recordNullToggles.clear();
  }
  if (!(mergedFormState.recordSnapshots instanceof Map)) {
    mergedFormState.recordSnapshots = new Map();
  }
  if (!(mergedFormState.nullSelectionByPath instanceof Map)) {
    mergedFormState.nullSelectionByPath = new Map();
  }
}

function registerRecordInput(path, input, { initialSnapshot } = {}) {
  if (!path || !input) {
    return;
  }
  ensureMergedFormStateCollections();
  mergedFormState.recordInputs.set(path, input);
  if (!input.dataset) {
    input.dataset = {};
  }
  input.dataset.snapshotPath = path;
  input.readOnly = true;

  const existingSnapshot = mergedFormState.recordSnapshots.get(path);
  const snapshot = existingSnapshot !== undefined
    ? existingSnapshot
    : (initialSnapshot !== undefined ? initialSnapshot : (input.value || "{}"));
  mergedFormState.recordSnapshots.set(path, snapshot);
  input.dataset.snapshot = snapshot;

  const isNullSelected = mergedFormState.nullSelectionByPath.get(path) === "null";
  input.value = isNullSelected ? "null" : snapshot;
}

function registerRecordNullToggle(path, toggle) {
  if (!path || !toggle) {
    return;
  }
  ensureMergedFormStateCollections();
  if (!toggle.dataset) {
    toggle.dataset = {};
  }
  toggle.dataset.recordPath = path;
  mergedFormState.recordNullToggles.set(path, toggle);
}

function snapshotValueFromControls(rawValue, spec) {
  const value = rawValue;
  if (spec) {
    try {
      return coerceBySpec(value, spec);
    } catch (err) {
      /* fall back to heuristics below */
    }
  }
  if (value === null || value === undefined) {
    return null;
  }
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (!trimmed) {
      return "";
    }
    if (trimmed === "null") {
      return null;
    }
    if (trimmed === "true") {
      return true;
    }
    if (trimmed === "false") {
      return false;
    }
    const numeric = Number(trimmed);
    if (!Number.isNaN(numeric)) {
      return numeric;
    }
  }
  return value;
}

function assignSnapshotValue(target, segments, value) {
  if (!segments || segments.length === 0) {
    return;
  }
  const [head, ...tail] = segments;
  if (tail.length === 0) {
    target[head] = value;
    return;
  }
  if (!isPlainObject(target[head])) {
    target[head] = {};
  }
  assignSnapshotValue(target[head], tail, value);
}

function buildRecordSnapshotJson(recordPath, { controlsByPath, specByPath } = {}) {
  if (!recordPath) {
    return "{}";
  }
  const descendants = mergedFormState.descendantIndex instanceof Map
    ? mergedFormState.descendantIndex.get(recordPath)
    : null;
  if (!descendants || descendants.size === 0) {
    return "{}";
  }
  const controls = controlsByPath || groupControlsByPath();
  const specMap = specByPath || buildSpecByPath();
  const baseSegments = splitPathSegments(recordPath);
  const snapshot = {};
  Array.from(descendants).sort().forEach((descPath) => {
    const controlGroup = controls.get(descPath);
    if (!controlGroup || controlGroup.length === 0) {
      return;
    }
    const relativeSegments = splitPathSegments(descPath).slice(baseSegments.length);
    if (relativeSegments.length === 0) {
      return;
    }
    const rawValue = valueFromControlGroup(controlGroup);
    const spec = specMap[descPath];
    const typedValue = snapshotValueFromControls(rawValue, spec);
    assignSnapshotValue(snapshot, relativeSegments, typedValue);
  });
  try {
    return JSON.stringify(snapshot, null, 2);
  } catch (err) {
    console.warn("Failed to serialize record snapshot for", recordPath, err);
    return "{}";
  }
}

function updateNullGuardForDescendants(path, guardActive, { controlsByPath } = {}) {
  const descendants = mergedFormState.descendantIndex instanceof Map
    ? mergedFormState.descendantIndex.get(path)
    : null;
  if (!descendants || descendants.size === 0) {
    return;
  }
  const controls = controlsByPath || groupControlsByPath();
  descendants.forEach((descPath) => {
    const group = controls.get(descPath);
    if (!group) {
      return;
    }
    group.forEach((ctrl) => {
      if (!ctrl) {
        return;
      }
      if (!ctrl.dataset) {
        ctrl.dataset = {};
      }
      if (guardActive) {
        ctrl.disabled = true;
        ctrl.dataset.nullGuard = "true";
      } else if (ctrl.dataset.nullGuard === "true") {
        delete ctrl.dataset.nullGuard;
        if (!(ctrl.dataset && ctrl.dataset.appPropsLocked === "true")) {
          ctrl.disabled = false;
        }
      }
    });
  });
}

function applyRecordNullState(path, mode, options = {}) {
  if (!path) {
    return;
  }
  ensureMergedFormStateCollections();
  const normalizedMode = mode === "null" ? "null" : "object";
  const controlsByPath = options.controlsByPath || groupControlsByPath();
  const specByPath = options.specByPath || buildSpecByPath();

  if (normalizedMode === "null") {
    mergedFormState.nullSelectionByPath.set(path, "null");
    if (!options.skipSnapshotRefresh) {
      refreshRecordSnapshotsForPath(path, { controlsByPath, specByPath });
    }
  } else {
    mergedFormState.nullSelectionByPath.delete(path);
  }

  const input = mergedFormState.recordInputs.get(path);
  if (input) {
    const snapshot = mergedFormState.recordSnapshots.get(path) || input.dataset?.snapshot || "{}";
    if (!input.dataset) {
      input.dataset = {};
    }
    input.dataset.snapshot = snapshot;
    input.value = normalizedMode === "null" ? "null" : snapshot;
    input.readOnly = true;
  }

  const toggle = mergedFormState.recordNullToggles.get(path);
  if (toggle) {
    toggle.value = normalizedMode;
  }

  updateNullGuardForDescendants(path, normalizedMode === "null", { controlsByPath });
  refreshRecordSummarySnapshots();
  refreshKafkaPreview();
}

function registerControlEvents(control, path) {
  if (!control || typeof control.addEventListener !== "function" || !path) {
    return;
  }
  const handler = () => {
    refreshRecordSnapshotsForPath(path);
    refreshKafkaPreview();
  };
  control.addEventListener("change", handler);
  if (control.tagName === "INPUT" && control.type === "text") {
    control.addEventListener("input", handler);
  }
}

function hasNullAncestor(path) {
  if (!path) return false;
  if (!(mergedFormState.nullSelectionByPath instanceof Map)) {
    return false;
  }
  const segments = splitPathSegments(path);
  for (let i = 1; i < segments.length; i += 1) {
    const ancestorKey = segments.slice(0, i).map(escapePathSegment).join(".");
    if (ancestorKey && mergedFormState.nullSelectionByPath.get(ancestorKey) === "null") {
      return true;
    }
  }
  return false;
}

function hasExplicitNullSelection(path) {
  if (!path) return false;
  if (!(mergedFormState.nullSelectionByPath instanceof Map)) {
    return false;
  }
  return mergedFormState.nullSelectionByPath.get(path) === "null";
}

function isPathNullDisabled(path) {
  if (!path) {
    return false;
  }
  if (hasExplicitNullSelection(path)) {
    return true;
  }
  return hasNullAncestor(path);
}

function buildSpecByPath() {
  const specByPath = {};
  (CURRENT.fields || []).forEach((field) => {
    const key = fieldPathKey(field);
    if (!key) return;
    specByPath[key] = field;
  });
  return specByPath;
}

function extractPopulatedValues(data) {
  if (!data || typeof data !== "object") return null;
  const candidates = [
    "populated",
    "populated_values",
    "populatedFields",
    "populated_fields",
    "values",
    "provided_values",
    "providedValues",
    "initial_values",
    "initialValues",
  ];
  for (const key of candidates) {
    const value = data[key];
    if (isPlainObject(value)) return value;
  }
  if (isPlainObject(data.metadata) && isPlainObject(data.metadata.populated)) {
    return data.metadata.populated;
  }
  return null;
}

function buildPopulatedValueMap(raw) {
  if (!raw || typeof raw !== "object") return null;
  const map = new Map();
  const sourcePriority = { typed: 3, flat: 2, nested: 1 };

  const register = (key, value, source) => {
    if (value === undefined) return;
    const canonical = canonicalizePathKey(key);
    if (!canonical) return;
    const priority = sourcePriority[source] ?? 0;
    const existing = map.get(canonical.escaped);
    if (!existing || priority >= existing.priority) {
      map.set(canonical.escaped, {
        value,
        displayPath: canonical.display,
        priority,
        originalKeys: [String(key)],
      });
    } else if (existing.priority === priority) {
      if (!existing.originalKeys.includes(String(key))) {
        existing.originalKeys.push(String(key));
      }
    }
  };

  const addFromObject = (obj, source) => {
    if (!obj || typeof obj !== "object") return;
    Object.entries(obj).forEach(([key, value]) => register(key, value, source));
  };

  addFromObject(raw.flat, "flat");
  addFromObject(raw.fields, "flat");
  addFromObject(raw.values, "flat");
  addFromObject(raw.escaped, "flat");
  addFromObject(raw.typed, "typed");

  if (map.size === 0) {
    addFromObject(raw, "flat");
  }

  if (isPlainObject(raw.nested)) {
    (CURRENT.fields || []).forEach(field => {
      const key = field && (field.path || field.name);
      if (!key) return;
      const segments = splitPathSegments(key);
      if (segments.length === 0) return;
      let current = raw.nested;
      for (let i = 0; i < segments.length; i += 1) {
        const segment = segments[i];
        if (current && typeof current === "object" && !Array.isArray(current) && Object.prototype.hasOwnProperty.call(current, segment)) {
          current = current[segment];
        } else {
          current = undefined;
          break;
        }
      }
      if (current !== undefined) {
        register(key, current, "nested");
      }
    });
  }

  return map;
}

function formatValueForSpec(value, spec) {
  if (!spec) {
    if (value === undefined) return undefined;
    if (value === null) return "";
    if (typeof value === "object") {
      try { return JSON.stringify(value); } catch { return String(value); }
    }
    return String(value);
  }

  let rawType = spec.type;
  if (Array.isArray(rawType)) {
    rawType = rawType.find((t) => t && String(t).toLowerCase() !== "null") ?? rawType[0];
  }
  let t = rawType ? String(rawType).toLowerCase() : "";
  if (t === "list") t = "array";
  if (t === "dictionary" || t === "dict") t = "map";
  const logicalType = (spec.logicalType || "").toLowerCase();
  const baseType = t;
  const decimalMeta = decimalMetadata(spec);
  const treatAsBinaryDecimal = baseType === "bytes" || baseType === "fixed";
  if (decimalMeta && !treatAsBinaryDecimal) {
    t = "decimal";
  }
  const allowNull = spec.nullable === true || t === "null";

  if (value === null) {
    if (Array.isArray(spec.enum) && allowNull) return "null";
    if (t === "boolean" && allowNull) return "null";
    return "";
  }
  if (value === undefined) {
    return undefined;
  }

  if (Array.isArray(spec.enum) && spec.enum.length > 0) {
    return String(value);
  }

  if (t === "boolean") {
    if (typeof value === "string") {
      const normalized = value.trim().toLowerCase();
      if (["true", "false", "null"].includes(normalized)) {
        return normalized;
      }
    }
    return value ? "true" : "false";
  }

  if (t === "bytes" || (t === "fixed" && logicalType !== "decimal")) {
    const normalized = normalizeHexInput(hexStringFromValue(value));
    return typeof normalized === "string" ? normalized : "";
  }

  if (t === "array" || t === "map" || t === "object") {
    if (typeof value === "string") {
      return value;
    }
    if (typeof value === "object") {
      try { return JSON.stringify(value); } catch { return ""; }
    }
    return "";
  }

  if (value instanceof Date) {
    return value.toISOString();
  }

  if (typeof value === "number" && Number.isFinite(value)) {
    return String(value);
  }
  if (typeof value === "bigint") {
    return value.toString();
  }
  if (typeof value === "object") {
    try { return JSON.stringify(value); } catch { return String(value); }
  }
  return String(value);
}

function setControlGroupValue(controls, value, spec) {
  if (!controls || controls.length === 0) return false;
  const [first] = controls;
  if (!first) return false;

  const normalizedValue = value === undefined || value === null ? "" : String(value);
  const path = first && first.dataset ? first.dataset.path : null;

  if (first.tagName === "SELECT") {
    const options = Array.from(first.options || []);
    if (options.some(opt => opt.value === normalizedValue)) {
      controls.forEach(select => { select.value = normalizedValue; });
      controls.forEach(select => { select.classList && select.classList.remove && select.classList.remove("invalid"); });
      if (path) {
        refreshRecordSnapshotsForPath(path);
      }
      return true;
    }
    return false;
  }

  if (first.tagName === "INPUT" && first.type === "radio") {
    let matched = false;
    controls.forEach(ctrl => {
      const candidate = String(ctrl.value);
      if (candidate === normalizedValue) {
        ctrl.checked = true;
        matched = true;
      } else {
        ctrl.checked = false;
      }
      if (ctrl.classList && typeof ctrl.classList.remove === "function") {
        ctrl.classList.remove("invalid");
      }
    });
    if (matched && path) {
      refreshRecordSnapshotsForPath(path);
    }
    return matched;
  }

  if (first.dataset && first.dataset.byteField === "true") {
    const normalized = normalizeHexInput(normalizedValue);
    if (typeof normalized !== "string") return false;
    controls.forEach(ctrl => {
      ctrl.value = normalized;
      if (ctrl.classList && typeof ctrl.classList.remove === "function") {
        ctrl.classList.remove("invalid");
      }
    });
    if (path) {
      refreshRecordSnapshotsForPath(path);
    }
    return true;
  }

  controls.forEach(ctrl => {
    ctrl.value = normalizedValue;
    if (ctrl.classList && typeof ctrl.classList.remove === "function") {
      ctrl.classList.remove("invalid");
    }
  });
  if (path) {
    refreshRecordSnapshotsForPath(path);
  }
  return true;
}

function populateFieldsFromProvided(raw, options = {}) {
  const { allowPrefillFallbacks = true } = options;
  const builtMap = buildPopulatedValueMap(raw);
  const valueMap = builtMap instanceof Map ? builtMap : new Map();

  const controlsByPath = groupControlsByPath();
  const specByPath = {};
  (CURRENT.fields || []).forEach((f) => {
    if (!f) return;
    const key = f.path || f.name;
    if (!key) return;
    const canonical = canonicalizePathKey(key);
    if (canonical) {
      specByPath[canonical.escaped] = f;
    } else {
      specByPath[key] = f;
    }
  });

  const missing = [];
  let applied = 0;
  let total = 0;
  const assigned = new Set();

  const applyCandidate = (path, rawValue, spec, displayPath, options = {}) => {
    const { force = false, count = true } = options;
    if (!force && assigned.has(path)) {
      return;
    }
    const label = displayPath || path;
    if (count) total += 1;

    const controls = controlsByPath.get(path);
    if (!controls) {
      if (count) missing.push(label);
      return;
    }

    const formatted = formatValueForSpec(rawValue, spec);
    if (formatted === undefined) {
      if (count) missing.push(label);
      return;
    }

    const ok = setControlGroupValue(controls, formatted, spec);
    if (ok) {
      assigned.add(path);
      if (count) applied += 1;
    } else if (count) {
      missing.push(label);
    }
  };

  valueMap.forEach((entry, path) => {
    const spec = specByPath[path];
    const label = entry.displayPath || (entry.originalKeys && entry.originalKeys[0]) || path;
    applyCandidate(path, entry.value, spec, label, { force: false, count: true });
  });

  const fields = Array.isArray(CURRENT.fields) ? CURRENT.fields : [];
  const prefillContext = {};
  fields.forEach((field) => {
    if (!field) return;
    const rawPath = field.path || field.name;
    if (!rawPath) return;
    const canonical = canonicalizePathKey(rawPath);
    const path = canonical ? canonical.escaped : rawPath;
    const display = canonical ? canonical.display : rawPath;
    const spec = specByPath[path] || field;

    if (Object.prototype.hasOwnProperty.call(field, "const")) {
      const shouldCount = !assigned.has(path);
      applyCandidate(path, field.const, spec, display, { force: true, count: shouldCount });
      return;
    }

    if (assigned.has(path)) return;

    if (!allowPrefillFallbacks) {
      return;
    }

    if (typeof field.pattern === "string" && field.pattern !== "") {
      const sample = prefillValue(field, prefillContext);
      if (sample !== undefined && sample !== null) {
        applyCandidate(path, sample, spec, display, { force: true, count: true });
      }
    }
  });

  if (total === 0) {
    return null;
  }

  return { total, applied, missing };
}

function normalizeAppPropKey(key) {
  if (key === undefined || key === null) return "";
  return String(key).trim().toLowerCase();
}

function buildFieldKeyCandidates(field, path) {
  const candidates = new Set();
  if (path) {
    candidates.add(String(path));
    const canonical = canonicalizePathKey(path);
    if (canonical) {
      candidates.add(canonical.display);
      candidates.add(canonical.escaped);
    }
    const segments = splitPathSegments(path);
    if (segments.length > 0) {
      candidates.add(segments[segments.length - 1]);
    }
  }
  if (field && field.name) {
    candidates.add(field.name);
  }
  return Array.from(candidates);
}

function buildAppPropertiesIndex(raw) {
  const index = new Map();
  if (!isPlainObject(raw)) {
    return index;
  }

  const register = (variantKey, sourceKey, value) => {
    if (value === undefined) return;
    const normalized = normalizeAppPropKey(variantKey);
    if (!normalized) return;
    if (!index.has(normalized)) {
      index.set(normalized, { value, sourceKey });
    }
  };

  const registerForKey = (key, value) => {
    if (value === undefined) return;
    const keyString = String(key || "");
    if (!keyString) return;
    const canonical = canonicalizePathKey(keyString);
    const candidates = new Set([keyString]);
    if (canonical) {
      candidates.add(canonical.display);
      candidates.add(canonical.escaped);
    }
    const segments = splitPathSegments(keyString);
    if (segments.length > 0) {
      candidates.add(segments[segments.length - 1]);
    }
    candidates.forEach((candidate) => register(candidate, keyString, value));
  };

  const visit = (value, segments) => {
    if (value === undefined) return;
    if (isPlainObject(value)) {
      const entries = Object.entries(value);
      if (entries.length === 0) {
        const pathKey = segments.join(".");
        registerForKey(pathKey, value);
        return;
      }
      entries.forEach(([childKey, childValue]) => {
        visit(childValue, segments.concat(String(childKey)));
      });
      return;
    }
    const pathKey = segments.join(".");
    registerForKey(pathKey, value);
  };

  Object.entries(raw).forEach(([key, value]) => {
    registerForKey(key, value);
    if (isPlainObject(value)) {
      visit(value, [key]);
    }
  });

  return index;
}

function cloneAppProperties(raw) {
  if (!isPlainObject(raw)) {
    return null;
  }
  if (typeof structuredClone === "function") {
    try {
      return structuredClone(raw);
    } catch (err) {
      console.warn("structuredClone failed for app properties; falling back to JSON copy.", err);
    }
  }
  try {
    return JSON.parse(JSON.stringify(raw));
  } catch (err) {
    console.warn("Failed to JSON-clone app properties; returning shallow copy.", err);
    return { ...raw };
  }
}

function clearAppPropertiesState() {
  releaseAppPropsMessageHeaderLocks({ silent: true });
  appPropsState.raw = null;
  appPropsState.index = new Map();
  appPropsState.fileName = "";
  appPropsState.savedValues.clear();
  CURRENT.appProperties = null;
  if (appPropsMessageCheckbox) {
    appPropsMessageCheckbox.checked = false;
  }
  if (appPropsKafkaCheckbox) {
    appPropsKafkaCheckbox.checked = false;
  }
  updateAppPropsUseButtonState();
  updateAppPropsCheckboxState();
}

function resetAppForFreshNavigation({ preserveSchemaSources = false } = {}) {
  clearAppPropertiesState();
  resetRegistryWorkflow();
  showReadyStatus();

  clearKafkaPreview();
  clearHttpDebugLog();

  if (!preserveSchemaSources) {
    if (fileInput) {
      try {
        fileInput.value = "";
      } catch (err) {
        /* Ignore environments that disallow programmatic clearing. */
      }
    }
    if (schemaUrl) {
      schemaUrl.value = "";
    }
  }
  toggleLoadEnabled();

  if (clientPropsInput) {
    try {
      clientPropsInput.value = "";
    } catch (err) {
      /* Ignore environments that disallow programmatic clearing. */
    }
  }
  updateClientLoadButtonState();
  if (btnClientLoad) {
    btnClientLoad.disabled = true;
  }
  if (btnConnect) {
    btnConnect.disabled = true;
  }

  if (!preserveSchemaSources && appPropsFileInput) {
    try {
      appPropsFileInput.value = "";
    } catch (err) {
      /* Ignore environments that disallow programmatic clearing. */
    }
  }
  updateAppPropsUseButtonState();
  updateAppPropsCheckboxState();

  if (kafkaKeyInput) {
    kafkaKeyInput.value = "";
  }
}

function setAppProperties(raw, { fileName = "" } = {}) {
  appPropsState.raw = raw;
  appPropsState.index = buildAppPropertiesIndex(raw);
  appPropsState.fileName = fileName;
  appPropsState.savedValues.clear();
  CURRENT.appProperties = raw;
  updateAppPropsCheckboxState();
  refreshAppPropertiesBindings({ silent: true });
}

function updateAppPropsCheckboxState() {
  const hasEntries = appPropsState.index instanceof Map && appPropsState.index.size > 0;
  if (appPropsMessageCheckbox) {
    appPropsMessageCheckbox.disabled = !hasEntries;
    if (!hasEntries) {
      appPropsMessageCheckbox.checked = false;
    }
  }
  if (appPropsKafkaCheckbox) {
    appPropsKafkaCheckbox.disabled = !hasEntries;
    if (!hasEntries) {
      appPropsKafkaCheckbox.checked = false;
    }
  }
  if (!hasEntries) {
    releaseAppPropsMessageHeaderLocks({ silent: true });
  }
}

function releaseAppPropsMessageHeaderLocks({ silent = false } = {}) {
  if (!(appPropsState.savedValues instanceof Map) || appPropsState.savedValues.size === 0) {
    appPropsState.savedValues.clear();
    return;
  }
  const controlsByPath = groupControlsByPath();
  appPropsState.savedValues.forEach((record, path) => {
    const controls = controlsByPath.get(path);
    if (!controls || controls.length === 0) {
      return;
    }
    if (record && Object.prototype.hasOwnProperty.call(record, "value")) {
      const spec = record.spec || null;
      setControlGroupValue(controls, record.value, spec);
    }
    controls.forEach((ctrl, index) => {
      if (!ctrl) return;
      const state = record && record.controlStates ? record.controlStates[index] : null;
      if (ctrl.dataset && ctrl.dataset.nullGuard === "true") {
        ctrl.disabled = true;
      } else if (state && Object.prototype.hasOwnProperty.call(state, "disabled")) {
        ctrl.disabled = state.disabled;
      } else {
        ctrl.disabled = false;
      }
      if (ctrl.dataset && Object.prototype.hasOwnProperty.call(ctrl.dataset, "appPropsLocked")) {
        delete ctrl.dataset.appPropsLocked;
      }
      ctrl.classList.remove("app-props-locked");
    });
  });
  appPropsState.savedValues.clear();
  if (!silent) {
    setStatus("Message header overrides disabled.", "info");
  }
  refreshRecordSummarySnapshots();
}

function applyAppPropsMessageHeader({ silent = false } = {}) {
  if (!appPropsMessageCheckbox || !appPropsMessageCheckbox.checked) {
    return { applied: 0 };
  }
  if (!(appPropsState.index instanceof Map) || appPropsState.index.size === 0) {
    if (!silent) {
      setStatus("Load app-properties before applying them to the message header.", "err");
    }
    return { applied: 0 };
  }
  const fields = Array.isArray(CURRENT.fields) ? CURRENT.fields : [];
  if (fields.length === 0) {
    if (!silent) {
      setStatus("Load a schema before applying app-properties to the message header.", "err");
    }
    return { applied: 0 };
  }

  releaseAppPropsMessageHeaderLocks({ silent: true });

  const controlsByPath = groupControlsByPath();
  let applied = 0;

  fields.forEach((field) => {
    if (!field) return;
    const rawPath = field.path || field.name;
    const pathKey = fieldPathKey(field) || rawPath;
    if (!pathKey) return;
    if (isPathNullDisabled(pathKey)) {
      return;
    }
    const candidates = buildFieldKeyCandidates(field, rawPath || pathKey);
    let matchedEntry = null;
    for (const candidate of candidates) {
      const normalized = normalizeAppPropKey(candidate);
      if (!normalized) continue;
      const entry = appPropsState.index.get(normalized);
      if (entry) {
        matchedEntry = entry;
        break;
      }
    }
    if (!matchedEntry) return;

    const controls = controlsByPath.get(pathKey);
    if (!controls || controls.length === 0) return;
    const formatted = formatValueForSpec(matchedEntry.value, field);
    if (formatted === undefined) return;

    const previousValue = valueFromControlGroup(controls);
    const controlStates = controls.map((ctrl) => ({ disabled: Boolean(ctrl && ctrl.disabled) }));

    const ok = setControlGroupValue(controls, formatted, field);
    if (!ok) {
      return;
    }

    controls.forEach((ctrl) => {
      if (!ctrl) return;
      ctrl.disabled = true;
      ctrl.classList.add("app-props-locked");
      if (ctrl.dataset) {
        ctrl.dataset.appPropsLocked = "true";
      }
    });

    appPropsState.savedValues.set(pathKey, {
      value: previousValue,
      spec: field,
      controlStates,
    });
    applied += 1;
  });

  if (!silent) {
    if (applied > 0) {
      const label = appPropsState.fileName || "app-properties.json";
      const plural = applied === 1 ? "" : "s";
      setStatus(`Applied app-properties to ${applied} message header field${plural} from ${label}.`, "ok");
    } else {
      setStatus("No message header fields matched the loaded app-properties.", "info");
    }
  }

  refreshRecordSummarySnapshots();

  return { applied };
}

function refreshAppPropertiesBindings({ silent = false } = {}) {
  if (!appPropsMessageCheckbox) {
    releaseAppPropsMessageHeaderLocks({ silent: true });
    return;
  }
  if (appPropsMessageCheckbox.checked) {
    applyAppPropsMessageHeader({ silent });
  } else {
    releaseAppPropsMessageHeaderLocks({ silent: true });
  }
}

function handleAppPropsFileSelectionChange() {
  updateAppPropsUseButtonState();
}

async function handleAppPropsUseClick() {
  if (!appPropsFileInput || !appPropsFileInput.files || appPropsFileInput.files.length === 0) {
    setStatus("Select an app-properties JSON file before clicking Use.", "err");
    updateAppPropsUseButtonState();
    return;
  }

  updateAppPropsUseButtonState({ isLoading: true });

  const file = appPropsFileInput.files[0];
  const label = file && file.name ? file.name : "app-properties.json";
  setStatus(`Reading ${label}…`, "info");

  try {
    const text = await readClientPropertiesFile(file);
    if (!text || !text.trim()) {
      clearAppPropertiesState();
      setStatus("App-properties file was empty.", "err");
      return;
    }

    let parsed;
    try {
      parsed = JSON.parse(text);
    } catch (err) {
      clearAppPropertiesState();
      setStatus("Failed to parse app-properties JSON.", "err");
      return;
    }

    if (!isPlainObject(parsed)) {
      clearAppPropertiesState();
      setStatus("App-properties JSON must contain an object of key/value pairs.", "err");
      return;
    }

    setAppProperties(parsed, { fileName: label });
    const entryCount = appPropsState.index.size;
    if (entryCount === 0) {
      setStatus(`Loaded ${label}, but no usable entries were found.`, "info");
    } else {
      const plural = entryCount === 1 ? "" : "s";
      setStatus(`Loaded ${label}. ${entryCount} app-propert${plural === "" ? "y" : "ies"} available.`, "ok");
    }
  } catch (err) {
    console.error("Failed to read app-properties file:", err);
    clearAppPropertiesState();
    setStatus("Failed to read app-properties file.", "err");
  } finally {
    updateAppPropsUseButtonState();
  }
}

function handleAppPropsMessageHeaderChange(event) {
  const checked = Boolean(event && event.target && event.target.checked);
  if (!checked) {
    releaseAppPropsMessageHeaderLocks({ silent: false });
    return;
  }
  if (!(appPropsState.index instanceof Map) || appPropsState.index.size === 0) {
    if (appPropsMessageCheckbox) {
      appPropsMessageCheckbox.checked = false;
    }
    setStatus("Load app-properties before applying them to the message header.", "err");
    return;
  }
  applyAppPropsMessageHeader({ silent: false });
}

function handleAppPropsKafkaHeaderChange(event) {
  const checked = Boolean(event && event.target && event.target.checked);
  if (checked && (!(appPropsState.index instanceof Map) || appPropsState.index.size === 0)) {
    if (appPropsKafkaCheckbox) {
      appPropsKafkaCheckbox.checked = false;
    }
    setStatus("Load app-properties before including them in the Kafka headers.", "err");
    return;
  }
  if (checked) {
    setStatus("Kafka headers will include the loaded app-properties.", "info");
  } else {
    setStatus("Kafka header app-properties disabled.", "info");
  }
}

function getKafkaHeaderAppProperties() {
  if (!appPropsKafkaCheckbox || !appPropsKafkaCheckbox.checked) return null;
  return appPropsState.raw;
}

// ---------- Single-line merged renderer (with tooltips) ----------
function renderMergedFormTree(options = {}) {
  if (!treePane) return;
  const hasSchemaLoaded = Boolean(CURRENT && CURRENT.kind);
  removeAttributeIfPossible(treePane, "hidden");

  const schemaName = CURRENT
    && CURRENT.metadata
    && typeof CURRENT.metadata.name === "string"
      ? CURRENT.metadata.name.trim()
      : "";
  const headingSuffix = schemaName ? ` [${escapeHtml(schemaName)}]` : "";
  const schemaKindLabel = typeof CURRENT.kind === "string" ? CURRENT.kind.trim() : "";
  const formatSuffix = schemaKindLabel ? ` [${escapeHtml(schemaKindLabel.toUpperCase())}]` : "";
  const byteFieldHint = "Input area tinted blue - Represent byte fields&rsquo; data entry";
  treePane.innerHTML = `<div class="tree-header"><h3>Schema & Values${headingSuffix}${formatSuffix}</h3><h5 class="schema-hint-inline">${byteFieldHint}</h5></div>`;

  if (!hasSchemaLoaded) {
    syncTreeDependentActionAvailability(false);
    return;
  }

  ensureMergedFormStateCollections({ resetRecordCaches: true });

  const specMap = new Map();
  (CURRENT.fields || []).forEach((field) => {
    if (!field) return;
    const key = field.path || field.name;
    if (!key) return;
    specMap.set(key, field);
  });

  mergedFormState.descendantIndex = buildFieldDescendantIndex(CURRENT.fields || []);

  const collapseState = ensureCollapsedState();
  const autoCollapse = collapseState.size === 0;
  const renderReason = (options && typeof options === "object" && options.reason)
    ? String(options.reason)
    : "";
  const preferRandomNumericDefaults = renderReason === "regenerate";
  const prefillContext = { preferRandomNumericDefaults };
  const tree = buildFieldTree(specMap);
  const list = document.createElement("ul");
  list.className = "merged-list merged-root";

  const context = { collapseState, autoCollapse, prefillContext };
  let renderedCount = 0;
  for (const child of tree.children.values()) {
    const item = renderTreeNode(child, context);
    if (item) {
      list.appendChild(item);
      renderedCount += 1;
    }
  }

  if (renderedCount === 0 && tree.spec) {
    const rootItem = renderTreeNode(tree, context);
    if (rootItem) {
      rootItem.classList.add("merged-root-node");
      list.appendChild(rootItem);
    }
  }

  treePane.appendChild(list);

  syncTreeDependentActionAvailability(true);

  attachPerFieldValidation();
  refreshAppPropertiesBindings({ silent: true });

  const controlsByPath = groupControlsByPath();
  const specByPath = buildSpecByPath();
  const activeRecordPaths = new Set();
  if (mergedFormState.recordInputs instanceof Map) {
    mergedFormState.recordInputs.forEach((_input, path) => {
      activeRecordPaths.add(path);
      refreshRecordSnapshotsForPath(path, { controlsByPath, specByPath });
    });
  }

  if (mergedFormState.recordSnapshots instanceof Map) {
    Array.from(mergedFormState.recordSnapshots.keys()).forEach((path) => {
      if (!activeRecordPaths.has(path)) {
        mergedFormState.recordSnapshots.delete(path);
      }
    });
  }

  if (mergedFormState.nullSelectionByPath instanceof Map) {
    Array.from(mergedFormState.nullSelectionByPath.keys()).forEach((path) => {
      if (!activeRecordPaths.has(path)) {
        mergedFormState.nullSelectionByPath.delete(path);
        return;
      }
      applyRecordNullState(path, mergedFormState.nullSelectionByPath.get(path), {
        controlsByPath,
        specByPath,
        skipSnapshotRefresh: true,
      });
    });
  }

  refreshRecordSummarySnapshots();
}

function ensureCollapsedState() {
  if (!(CURRENT.collapsedPaths instanceof Set)) {
    CURRENT.collapsedPaths = new Set();
  }
  return CURRENT.collapsedPaths;
}

function buildFieldTree(specMap) {
  const createNode = ({ path, displayPath, segment }) => ({
    path,
    displayPath,
    segment,
    spec: null,
    children: new Map(),
  });

  const root = createNode({ path: "", displayPath: "", segment: "" });

  specMap.forEach((spec, key) => {
    if (!key) return;
    const segments = splitPathSegments(key);
    if (segments.length === 0) {
      root.spec = spec;
      return;
    }

    let current = root;
    let pathPrefix = "";
    let displayPrefix = "";

    for (const segment of segments) {
      const escaped = escapePathSegment(segment);
      pathPrefix = pathPrefix ? `${pathPrefix}.${escaped}` : escaped;
      displayPrefix = displayPrefix ? `${displayPrefix}.${segment}` : segment;

      let next = current.children.get(segment);
      if (!next) {
        next = createNode({ path: pathPrefix, displayPath: displayPrefix, segment });
        current.children.set(segment, next);
      }

      current = next;
    }

    current.spec = spec;
  });

  return root;
}

function renderTreeNode(node, context) {
  const { collapseState, autoCollapse, prefillContext } = context;
  const li = document.createElement("li");
  li.className = "merged-node";
  if (node.path) {
    li.dataset.nodePath = node.path;
  }

  const astNode = findAstNodeForPath(node.path);
  let rowInfo = null;
  if (node.spec) {
    rowInfo = createSpecRow(node, astNode, { prefillContext });
  } else if (node.children.size > 0) {
    rowInfo = createStructuralRow(node, astNode);
    li.classList.add("structural-node");
  }

  if (!rowInfo) {
    return null;
  }

  const { row, nameCell, isCompound } = rowInfo;
  li.appendChild(row);

  let hasChildren = false;
  if (node.children.size > 0) {
    const childList = document.createElement("ul");
    childList.className = "merged-list merged-children";
    for (const child of node.children.values()) {
      const childItem = renderTreeNode(child, context);
      if (childItem) {
        childList.appendChild(childItem);
      }
    }
    if (childList.children.length > 0) {
      li.appendChild(childList);
      hasChildren = true;
    }
  }

  const pathKey = node.path;
  const shouldToggle = hasChildren && (isCompound || !node.spec);
  let initiallyCollapsed = Boolean(pathKey && collapseState.has(pathKey));
  if (!initiallyCollapsed && shouldToggle && autoCollapse && pathKey) {
    collapseState.add(pathKey);
    initiallyCollapsed = true;
  }
  if (initiallyCollapsed) {
    li.classList.add("collapsed");
  }

  if (shouldToggle && nameCell) {
    const toggle = createToggleButton(li, pathKey, collapseState, initiallyCollapsed);
    if (toggle) {
      nameCell.classList.add("has-toggle");
      nameCell.prepend(toggle);
    }
  }

  return li;
}

function isAvroRecordPlaceholderSpec(spec) {
  return Boolean(spec && spec.avroRecordPlaceholder === true);
}

function shouldRenderSpecAsStructural(spec, astNode) {
  if (!spec) return false;
  if (isAvroRecordPlaceholderSpec(spec)) {
    return true;
  }
  const schemaKind = typeof CURRENT.kind === "string" ? CURRENT.kind.toLowerCase() : "";
  if (schemaKind !== "avro") return false;
  const specType = typeof spec.type === "string" ? spec.type.toLowerCase() : "";
  if (specType !== "object") return false;
  if (!astNode || typeof astNode !== "object") return false;
  const astKind = typeof astNode.kind === "string" ? astNode.kind.toLowerCase() : "";
  if (astKind === "avro-record") return true;
  if (astKind === "avro-type") {
    const schema = astNode.schema || {};
    const innerType = typeof schema.type === "string" ? schema.type.toLowerCase() : "";
    if (innerType === "record") {
      return true;
    }
  }
  return false;
}

function createSpecRow(node, astNode, renderContext) {
  const spec = node.spec;
  if (shouldRenderSpecAsStructural(spec, astNode)) {
    return createStructuralRow(node, astNode);
  }

  const row = document.createElement("div");
  row.className = "merged-row";

  const label = node.segment || spec.name || spec.path || "";
  const displayPath = node.displayPath || spec.name || label;

  const nameCell = document.createElement("div");
  nameCell.className = "merged-name";

  const nameSpan = document.createElement("span");
  nameSpan.className = "name-text has-tip";
  nameSpan.textContent = label;
  nameSpan.title = displayPath;
  nameSpan.setAttribute("data-tip", displayPath);
  nameCell.appendChild(nameSpan);

  row.appendChild(nameCell);

  const path = spec.path || spec.name;
  const contextPrefill = (renderContext && typeof renderContext === "object")
    ? renderContext.prefillContext
    : undefined;
  const prefilled = prefillValue(spec, contextPrefill);
  const isEnum = Array.isArray(spec.enum) && spec.enum.length > 0;
  const typeValues = Array.isArray(spec.type) ? spec.type : [spec.type];
  const normalizedTypes = typeValues
    .filter((t) => t !== undefined && t !== null)
    .map((t) => String(t).toLowerCase());
  const isBooleanType = normalizedTypes.includes("boolean");
  const isObjectType = normalizedTypes.includes("object");
  const primaryType = normalizedTypes.find((t) => t && t !== "null")
    || (typeof spec.type === "string" ? String(spec.type).toLowerCase() : normalizedTypes[0])
    || "string";
  const fmt = (spec.format || "").toLowerCase();
  const logicalType = (spec.logicalType || "").toLowerCase();
  const decimalMeta = decimalMetadata(spec);
  const patternRegex = safeCompileRegex(spec.pattern);
  const formatInfo = fmt ? resolveDefaultRegexInfo(spec, primaryType, fmt, null) : null;
  const logicalInfo = logicalType ? resolveDefaultRegexInfo(spec, primaryType, null, logicalType) : null;
  const combinedInfo = resolveDefaultRegexInfo(spec, primaryType, fmt, logicalType);
  const prefillExample = (prefilled !== undefined && prefilled !== null) ? String(prefilled) : null;
  const isDecimalLike = Boolean(decimalMeta) && primaryType !== "bytes" && primaryType !== "fixed";
  const isByteField = primaryType === "bytes";
  const isFixedBinary = primaryType === "fixed";
  const expectedFixedSize = isFixedBinary ? num(spec.size) : undefined;
  const logicalByteLengthHint = logicalDurationByteLength(spec, logicalType);
  const typeSummary = isEnum
    ? "enum"
    : (Array.isArray(spec.type) ? (primaryType || "string") : (spec.type || "string"));
  const compoundSummary = buildCompoundTypeSummary(spec, { primaryType, normalizedTypes });
  const typeTooltip = (() => {
    if (compoundSummary) {
      return compoundSummary;
    }
    if (isEnum) {
      return `enum[${spec.enum.join("|")}]`;
    }
    if (Array.isArray(spec.type)) {
      const nonEmpty = typeValues.filter((t) => t !== undefined && t !== null);
      return nonEmpty.length > 0 ? nonEmpty.join(" | ") : typeSummary;
    }
    return String(spec.type || typeSummary);
  })();
  const typeIconName = iconNameForType(primaryType, { isEnum, normalizedTypes });

  const typeCell = document.createElement("div");
  typeCell.className = "merged-type";
  const typeChip = document.createElement("span");
  typeChip.className = "type-chip has-tip";
  const typeAccessible = typeTooltip || typeSummary;
  typeChip.title = typeAccessible;
  typeChip.setAttribute("data-tip", typeAccessible);
  typeChip.setAttribute("aria-label", typeAccessible);
  const typeIcon = document.createElement("span");
  typeIcon.className = "chip-icon";
  injectSvgIcon(typeIcon, typeIconName, typeSummary.slice(0, 1).toUpperCase());
  typeChip.appendChild(typeIcon);
  const typeHiddenLabel = document.createElement("span");
  typeHiddenLabel.className = "visually-hidden";
  typeHiddenLabel.textContent = typeAccessible;
  typeChip.appendChild(typeHiddenLabel);
  typeCell.appendChild(typeChip);

  row.appendChild(typeCell);

  const controlCell = document.createElement("div");
  controlCell.className = "merged-control";
  let control;
  let nullToggle;

  if (isEnum) {
    const select = document.createElement("select");
    select.dataset.path = path;
    select.setAttribute("aria-label", displayPath);
    spec.enum.forEach(opt => {
      const option = document.createElement("option");
      option.value = opt;
      option.textContent = opt;
      select.appendChild(option);
    });
    const pre = prefilled;
    select.value = (pre !== undefined && pre !== null && pre !== "") ? String(pre) : spec.enum[0];
    control = select;
  } else if (isBooleanType) {
    const options = [
      { value: "true", label: "True" },
      { value: "false", label: "False" },
    ];
    if (spec.nullable === true) {
      options.push({ value: "null", label: "Null" });
    }

    const pre = prefilled;
    let normalizedPre = null;
    if (pre === null) {
      normalizedPre = "null";
    } else if (pre !== undefined && pre !== "") {
      normalizedPre = String(pre).trim().toLowerCase();
    }

    const validValues = new Set(options.map(opt => opt.value));
    const defaultValue = (normalizedPre && validValues.has(normalizedPre))
      ? normalizedPre
      : options[0].value;

    const select = document.createElement("select");
    select.dataset.path = path;
    select.setAttribute("aria-label", displayPath);

    options.forEach(opt => {
      const optionEl = document.createElement("option");
      optionEl.value = opt.value;
      optionEl.textContent = opt.label;
      select.appendChild(optionEl);
    });

    select.value = defaultValue;
    control = select;
  } else if (isObjectType && primaryType === "object") {
    const input = document.createElement("input");
    input.type = "text";
    input.dataset.path = path;
    input.setAttribute("aria-label", displayPath);
    input.readOnly = true;
    input.className = "record-json-input";
    let initialSnapshot = "{}";
    if (prefilled && typeof prefilled === "object") {
      try {
        initialSnapshot = JSON.stringify(prefilled, null, 2);
      } catch {
        initialSnapshot = "{}";
      }
    } else if (typeof prefilled === "string" && prefilled.trim()) {
      initialSnapshot = prefilled;
    }
    input.value = initialSnapshot;
    registerRecordInput(path, input, { initialSnapshot });
    if (spec.nullable === true) {
      const toggle = document.createElement("select");
      toggle.className = "null-toggle";
      toggle.dataset.recordPath = path;
      const objectOption = document.createElement("option");
      objectOption.value = "object";
      objectOption.textContent = "Object";
      toggle.appendChild(objectOption);
      const nullOption = document.createElement("option");
      nullOption.value = "null";
      nullOption.textContent = "Null";
      toggle.appendChild(nullOption);
      const currentMode = mergedFormState.nullSelectionByPath.get(path) === "null"
        ? "null"
        : "object";
      toggle.value = currentMode;
      toggle.addEventListener("change", () => {
        const nextMode = toggle.value === "null" ? "null" : "object";
        applyRecordNullState(path, nextMode);
      });
      registerRecordNullToggle(path, toggle);
      nullToggle = toggle;
    }
    control = input;
  } else if (isByteField || isFixedBinary) {
    const input = document.createElement("input");
    input.type = "text";
    input.dataset.path = path;
    input.placeholder = "00 00";
    input.setAttribute("aria-label", displayPath);
    input.className = "byte-input";
    input.dataset.byteField = "true";
    input.autocomplete = "off";
    input.spellcheck = false;
    input.inputMode = "text";

    const byteLength = (Number.isFinite(expectedFixedSize) ? Number(expectedFixedSize) : logicalByteLengthHint);
    if (Number.isFinite(byteLength) && byteLength >= 0) {
      input.dataset.byteLength = String(Math.max(0, Math.trunc(byteLength)));
    }

    const normalizedPrefill = normalizeHexInput(hexStringFromValue(prefilled));
    const expectedLength = Number(input.dataset.byteLength);
    let initialValue = normalizedPrefill;
    if (!initialValue) {
      if (Number.isFinite(expectedLength)) {
        initialValue = zeroFilledHexString(expectedLength);
      } else {
        initialValue = zeroFilledHexString(undefined);
      }
    }
    input.value = normalizeHexInput(initialValue);
    input.addEventListener("blur", () => {
      const normalized = normalizeHexInput(input.value);
      if (input.value !== normalized) input.value = normalized;
    });

    control = input;
  } else {
    const input = document.createElement("input");
    input.type = "text";
    input.dataset.path = path;
    input.setAttribute("aria-label", displayPath);
    const pre = prefilled;
    if (pre !== undefined && pre !== null) input.value = String(pre);
    if (patternRegex && patternValidForInput(patternRegex.source)) {
      input.pattern = patternRegex.source;
    }
    const compoundPlaceholderTypes = new Set(["array", "object", "map"]);
    if (prefillExample && looksLikeJsonStructure(prefillExample) && compoundPlaceholderTypes.has(primaryType)) {
      input.placeholder = prefillExample;
    } else {
      input.placeholder = spec.type || "string";
    }
    control = input;
  }

  if (control) {
    registerControlEvents(control, path);
    controlCell.appendChild(control);
  }
  if (nullToggle) {
    controlCell.appendChild(nullToggle);
  }
  row.appendChild(controlCell);

  const trailing = document.createElement("div");
  trailing.className = "trailing";
  if (spec.required) {
    const star = document.createElement("span");
    star.className = "req-star";
    star.textContent = "*";
    star.title = "Required field";
    trailing.appendChild(star);
  }

  const meta = document.createElement("span");
  meta.className = "meta-inline";
  let metaCount = 0;

  const pushChip = (label, val, opts = {}) => {
    if (val === undefined || val === null || val === "") return;
    const rawValue = String(val);
    const readableLabel = CHIP_LABEL_MAP[label] || label;
    const iconName = CHIP_ICON_MAP[label];
    const tipParts = [`${readableLabel}: ${rawValue}`];
    if (opts.displayValue && opts.displayValue !== rawValue) tipParts.push(opts.displayValue);
    if (opts.description) tipParts.push(opts.description);
    if (opts.example) tipParts.push(`e.g. ${opts.example}`);
    const tip = tipParts.join(" — ");

    const chip = document.createElement("span");
    chip.className = "chip has-tip";
    chip.title = tip;
    chip.setAttribute("data-tip", tip);
    chip.setAttribute("aria-label", tip);

    const iconSpan = document.createElement("span");
    iconSpan.className = "chip-icon";
    injectSvgIcon(iconSpan, iconName, readableLabel.slice(0, 1).toUpperCase());
    chip.appendChild(iconSpan);

    const chipLabel = document.createElement("span");
    chipLabel.className = "chip-label visually-hidden";
    chipLabel.textContent = tip;
    chip.appendChild(chipLabel);

    meta.appendChild(chip);
    metaCount += 1;
  };

  pushChip("const", spec.const);
  pushChip("def", spec.default);
  pushChip("fmt", spec.format, {
    description: formatInfo?.description,
    example: (formatInfo && prefillExample) ? prefillExample : undefined,
  });
  pushChip("min", coalesce(spec.minimum, spec.min));
  pushChip("max", coalesce(spec.maximum, spec.max));
  pushChip("minL", spec.minLength);
  pushChip("maxL", spec.maxLength);
  const patternDescription = (() => {
    if (!spec.pattern || !patternRegex) return null;
    const sources = [combinedInfo, formatInfo, logicalInfo];
    for (const info of sources) {
      if (info && info.description && regexSourceEquals(patternRegex, info.regex)) {
        return info.description;
      }
    }
    return null;
  })();
  pushChip("pat", spec.pattern, {
    description: patternDescription,
    example: patternDescription ? prefillExample : undefined,
    displayValue: patternDescription || undefined,
  });
  if (spec.logicalType) {
    pushChip("lt", spec.logicalType, {
      description: logicalInfo?.description,
      example: (logicalInfo && prefillExample) ? prefillExample : undefined,
    });
  }
  if (spec.nullable === true) pushChip("null", "true");
  if (metaCount > 0) {
    trailing.appendChild(meta);
  }

  row.appendChild(trailing);

  const astCompound = isAstNodeCompound(astNode);
  const isCompoundType = normalizedTypes.some((t) => COMPOUND_TYPE_NAMES.has(t))
    || COMPOUND_TYPE_NAMES.has(primaryType)
    || astCompound;

  return { row, nameCell, isCompound: isCompoundType };
}

function createStructuralRow(node, astNode) {
  const row = document.createElement("div");
  row.className = "merged-row merged-structural"
  const label = node.segment || node.displayPath || node.path || "";
  const tip = node.displayPath || node.path || label;

  const nameCell = document.createElement("div");
  nameCell.className = "merged-name";

  const nameSpan = document.createElement("span");
  nameSpan.className = tip ? "name-text has-tip" : "name-text";
  nameSpan.textContent = label;
  if (tip) {
    nameSpan.title = tip;
    nameSpan.setAttribute("data-tip", tip);
  }
  nameCell.appendChild(nameSpan);
  row.appendChild(nameCell);

  const typeCell = document.createElement("div");
  typeCell.className = "merged-type";
  const typeLabel = typeLabelForStructuralNode(astNode);
  if (typeLabel) {
    const normalized = String(typeLabel);
    const typeChip = document.createElement("span");
    typeChip.className = "type-chip has-tip";
    typeChip.title = normalized;
    typeChip.setAttribute("data-tip", normalized);
    typeChip.setAttribute("aria-label", normalized);
    const iconSpan = document.createElement("span");
    iconSpan.className = "chip-icon";
    injectSvgIcon(iconSpan, iconNameForType(normalized), normalized.slice(0, 1).toUpperCase());
    typeChip.appendChild(iconSpan);
    const hiddenLabel = document.createElement("span");
    hiddenLabel.className = "visually-hidden";
    hiddenLabel.textContent = normalized;
    typeChip.appendChild(hiddenLabel);
    typeCell.appendChild(typeChip);
  }
  row.appendChild(typeCell);

  const controlCell = document.createElement("div");
  controlCell.className = "merged-control";
  const summary = summarizeStructuralNode(astNode, typeLabel);
  if (summary && summary !== typeLabel) {
    const summarySpan = document.createElement("span");
    summarySpan.className = "structural-summary";
    summarySpan.setAttribute("data-summary", summary);
    summarySpan.textContent = "View schema";
    summarySpan.tabIndex = 0;
    summarySpan.setAttribute("aria-label", summary);
    const hiddenSummary = document.createElement("span");
    hiddenSummary.className = "visually-hidden";
    hiddenSummary.textContent = summary;
    summarySpan.appendChild(hiddenSummary);
    controlCell.appendChild(summarySpan);
  }
  row.appendChild(controlCell);

  const trailing = document.createElement("div");
  trailing.className = "trailing";
  row.appendChild(trailing);

  const astCompound = isAstNodeCompound(astNode);
  const normalizedLabel = typeLabel ? String(typeLabel).toLowerCase() : "";
  const isCompoundType = astCompound || (normalizedLabel && COMPOUND_TYPE_NAMES.has(normalizedLabel));
  return { row, nameCell, isCompound: isCompoundType };
}

function createToggleButton(container, pathKey, collapseState, initiallyCollapsed) {
  const button = document.createElement("button");
  button.type = "button";
  button.className = "tree-toggle has-tip";

  const applyState = (collapsed) => {
    const icon = collapsed ? "▸" : "▾";
    const label = collapsed ? "Expand section" : "Collapse section";
    button.textContent = icon;
    button.setAttribute("aria-label", label);
    button.setAttribute("aria-expanded", String(!collapsed));
    button.setAttribute("data-tip", label);
  };

  applyState(initiallyCollapsed);

  button.addEventListener("click", (event) => {
    event.preventDefault();
    event.stopPropagation();
    const collapsed = !container.classList.contains("collapsed");
    container.classList.toggle("collapsed", collapsed);
    applyState(collapsed);
    if (pathKey) {
      if (collapsed) {
        collapseState.add(pathKey);
      } else {
        collapseState.delete(pathKey);
      }
    }
  });
  return button;
}

const EMPTY_SCHEMA_HELPER = {
  root: () => null,
  resolveNode: () => null,
  fallbackLabel: () => null,
  summarize: () => null,
  isCompound: () => false,
};

const SCHEMA_HELPERS = {
  avro: {
    root: () => CURRENT.ast || null,
    resolveNode: (path) => {
      const root = CURRENT.ast || null;
      if (!path) return root;
      if (!root) return null;
      return findAvroAstNode(root, path);
    },
    fallbackLabel: (node) => {
      const label = fallbackAvroLabel(node);
      return typeof label === "string" ? label : null;
    },
    summarize: (node) => {
      const summary = summarizeAvroNode(node, 0);
      return typeof summary === "string" ? summary : null;
    },
    isCompound: (node) => avroNodeIsCompound(node),
  },
  json: {
    root: () => CURRENT.flattened_schema || null,
    resolveNode: (path) => {
      const root = CURRENT.flattened_schema || null;
      if (!path) return root;
      if (!root) return null;
      return findJsonSchemaNode(root, path);
    },
    fallbackLabel: (node) => {
      const label = fallbackJsonTypeLabel(node);
      return typeof label === "string" ? label : null;
    },
    summarize: (node) => {
      const summary = summarizeJsonSchemaNode(node, 0);
      return typeof summary === "string" ? summary : null;
    },
    isCompound: (node) => jsonNodeIsCompound(node),
  },
  protobuf: EMPTY_SCHEMA_HELPER,
};

function normalizeSchemaKind(kind) {
  if (typeof kind !== "string") return "";
  const normalized = kind.toLowerCase();
  if (normalized === "proto" || normalized === "proto3") {
    return "protobuf";
  }
  return normalized;
}

function getSchemaHelper(kind = CURRENT.kind) {
  const normalized = normalizeSchemaKind(kind);
  return SCHEMA_HELPERS[normalized] || EMPTY_SCHEMA_HELPER;
}

function findAstNodeForPath(path) {
  try {
    const helper = getSchemaHelper();
    return helper.resolveNode(path);
  } catch (err) {
    console.warn("Failed to resolve AST node for", path, err);
  }
  return null;
}

function typeLabelForStructuralNode(astNode) {
  if (!astNode) return null;
  const helper = getSchemaHelper();
  const label = helper.fallbackLabel(astNode);
  return typeof label === "string" && label ? label : null;
}

function summarizeStructuralNode(astNode, fallbackLabel) {
  if (!astNode) return fallbackLabel || null;
  const helper = getSchemaHelper();
  const summary = helper.summarize(astNode) || helper.fallbackLabel(astNode);
  if (typeof summary === "string" && summary) {
    return summary;
  }
  return fallbackLabel || null;
}

function isAstNodeCompound(astNode) {
  if (!astNode) return false;
  const helper = getSchemaHelper();
  return helper.isCompound(astNode) === true;
}

function avroSchemaDictIsCompound(schema) {
  if (!schema) return false;
  if (Array.isArray(schema)) {
    return schema.some((branch) => avroSchemaDictIsCompound(branch));
  }
  if (typeof schema === "string") {
    return COMPOUND_TYPE_NAMES.has(schema.toLowerCase());
  }
  if (typeof schema === "object") {
    const typeValue = schema.type;
    if (Array.isArray(typeValue)) {
      return typeValue.some((branch) => avroSchemaDictIsCompound(branch));
    }
    if (typeof typeValue === "string") {
      return COMPOUND_TYPE_NAMES.has(typeValue.toLowerCase());
    }
  }
  return false;
}

function avroNodeIsCompound(node) {
  if (!node) return false;
  const kind = typeof node.kind === "string" ? node.kind : "";
  if (["avro-record", "avro-array", "avro-map", "avro-union"].includes(kind)) {
    return true;
  }
  if (kind === "avro-type") {
    return avroSchemaDictIsCompound(node.schema);
  }
  if (kind === "avro-primitive") {
    return false;
  }

  if (node && typeof node === "object") {
    const directType = node.type;
    if (Array.isArray(directType)) {
      return directType.some((branch) => avroSchemaDictIsCompound(branch));
    }
    if (typeof directType === "string" && COMPOUND_TYPE_NAMES.has(directType.toLowerCase())) {
      return true;
    }
    if (node.schema) {
      return avroSchemaDictIsCompound(node.schema);
    }
  }

  return false;
}

function buildCompoundTypeSummary(field, { primaryType, normalizedTypes } = {}) {
  if (!field) return null;
  try {
    const typeSet = new Set();
    const directType = field.type;
    if (Array.isArray(directType)) {
      directType.forEach((t) => {
        if (typeof t === "string") typeSet.add(t.toLowerCase());
        else if (t && typeof t.type === "string") typeSet.add(t.type.toLowerCase());
      });
    } else if (directType) {
      typeSet.add(String(directType).toLowerCase());
    }
    if (primaryType) typeSet.add(String(primaryType).toLowerCase());
    if (Array.isArray(normalizedTypes)) {
      normalizedTypes.forEach((t) => {
        if (t) typeSet.add(String(t).toLowerCase());
      });
    }
    const hasCompoundType = Array.from(typeSet).some((t) => COMPOUND_TYPE_NAMES.has(t));
    if (!hasCompoundType) return null;

    const path = field.path || field.name || "";
    if (!path) return null;

    const schemaKind = typeof CURRENT.kind === "string" ? CURRENT.kind.toLowerCase() : "";
    const helper = getSchemaHelper(schemaKind);
    const node = helper.resolveNode(path);
    if (!node) return null;
    const summary = helper.summarize(node);
    return typeof summary === "string" && summary.trim() ? summary.trim() : null;
  } catch (err) {
    console.warn("Failed to build schema summary", err);
  }
  return null;
}

function isPlainObject(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

function collectJsonTypeTokens(node) {
  const tokens = [];
  const seen = new Set();

  const visitType = (value) => {
    if (!value) return;
    if (Array.isArray(value)) {
      value.forEach(visitType);
      return;
    }
    if (typeof value === "string") {
      const lower = value.toLowerCase();
      if (!seen.has(lower)) {
        seen.add(lower);
        tokens.push(lower);
      }
      return;
    }
    if (isPlainObject(value)) {
      visitType(value.type);
    }
  };

  if (isPlainObject(node)) {
    visitType(node.type);
    ["anyOf", "oneOf", "allOf"].forEach((key) => {
      const arr = node[key];
      if (Array.isArray(arr)) {
        arr.forEach((branch) => {
          if (isPlainObject(branch)) visitType(branch.type);
        });
      }
    });
  }

  return tokens;
}

function fallbackJsonTypeLabel(node) {
  if (!isPlainObject(node)) {
    if (Array.isArray(node)) return "array";
    if (node === null) return "null";
    if (node === undefined) return "";
    return typeof node;
  }

  const tokens = collectJsonTypeTokens(node);
  if (tokens.length > 0) {
    const primary = tokens.find((t) => t !== "null") || tokens[0];
    return primary || "value";
  }

  if (Array.isArray(node.enum) && node.enum.length > 0) {
    const preview = node.enum.slice(0, 3).map((val) => String(val)).join("|");
    const suffix = node.enum.length > 3 ? "|…" : "";
    return `enum[${preview}${suffix}]`;
  }

  if (node.const !== undefined) {
    return `const ${String(node.const)}`;
  }

  return "value";
}

function isJsonObjectLike(node) {
  if (!isPlainObject(node)) return false;
  const tokens = collectJsonTypeTokens(node);
  if (tokens.includes("object")) return true;
  if (isPlainObject(node.properties)) return true;
  if (isPlainObject(node.patternProperties)) return true;
  if (Object.prototype.hasOwnProperty.call(node, "additionalProperties")) return true;
  return false;
}

function isJsonArrayLike(node) {
  if (!isPlainObject(node)) return false;
  const tokens = collectJsonTypeTokens(node);
  if (tokens.includes("array") || tokens.includes("list")) return true;
  if (node.items !== undefined) return true;
  return false;
}

function jsonNodeIsCompound(node) {
  if (!node) return false;
  if (isJsonObjectLike(node)) return true;
  if (isJsonArrayLike(node)) return true;
  const tokens = collectJsonTypeTokens(node);
  return tokens.some((token) => COMPOUND_TYPE_NAMES.has(token));
}

function findJsonSchemaNode(root, fieldPath) {
  if (!isPlainObject(root)) return null;
  const parts = splitPathSegments(fieldPath).filter(Boolean);
  if (parts.length === 0) return root;

  let current = root;
  for (const part of parts) {
    if (!isPlainObject(current)) return null;
    if (isPlainObject(current.properties) && Object.prototype.hasOwnProperty.call(current.properties, part)) {
      current = current.properties[part];
      continue;
    }
    if (isPlainObject(current.patternProperties) && Object.prototype.hasOwnProperty.call(current.patternProperties, part)) {
      current = current.patternProperties[part];
      continue;
    }
    return null;
  }
  return current;
}

function summarizeJsonSchemaNode(node, depth = 0) {
  if (!isPlainObject(node)) return null;
  if (depth >= SCHEMA_SUMMARY_MAX_DEPTH) {
    return fallbackJsonTypeLabel(node);
  }

  if (isJsonObjectLike(node)) {
    const props = isPlainObject(node.properties) ? node.properties : null;
    const propKeys = props ? Object.keys(props) : [];
    if (propKeys.length > 0) {
      const entries = [];
      for (let idx = 0; idx < propKeys.length; idx += 1) {
        const key = propKeys[idx];
        const child = props[key];
        const summary = summarizeJsonSchemaNode(child, depth + 1) || fallbackJsonTypeLabel(child);
        entries.push(`${key}: ${summary}`);
        if (entries.length >= SCHEMA_SUMMARY_MAX_CHILDREN) {
          if (idx < propKeys.length - 1) entries.push("…");
          break;
        }
      }
      return `object { ${entries.join(", ")} }`;
    }

    const patterns = isPlainObject(node.patternProperties) ? node.patternProperties : null;
    const patternKeys = patterns ? Object.keys(patterns) : [];
    if (patternKeys.length > 0) {
      const entries = [];
      for (let idx = 0; idx < patternKeys.length; idx += 1) {
        const key = patternKeys[idx];
        const child = patterns[key];
        const summary = summarizeJsonSchemaNode(child, depth + 1) || fallbackJsonTypeLabel(child);
        entries.push(`${key}: ${summary}`);
        if (entries.length >= SCHEMA_SUMMARY_MAX_CHILDREN) {
          if (idx < patternKeys.length - 1) entries.push("…");
          break;
        }
      }
      return `object { ${entries.join(", ")} }`;
    }

    if (Object.prototype.hasOwnProperty.call(node, "additionalProperties")) {
      const additional = node.additionalProperties;
      if (additional === true) return "map<any>";
      if (additional === false) return "object { }";
      const summary = summarizeJsonSchemaNode(additional, depth + 1) || fallbackJsonTypeLabel(additional);
      return `map<${summary}>`;
    }

    return "object";
  }

  if (isJsonArrayLike(node)) {
    const items = node.items;
    if (Array.isArray(items)) {
      const entries = [];
      for (let idx = 0; idx < items.length; idx += 1) {
        const item = items[idx];
        const summary = summarizeJsonSchemaNode(item, depth + 1) || fallbackJsonTypeLabel(item);
        if (summary) entries.push(summary);
        if (entries.length >= SCHEMA_SUMMARY_MAX_CHILDREN) {
          if (idx < items.length - 1) entries.push("…");
          break;
        }
      }
      if (entries.length === 0) return "array[]";
      return `array[${entries.join(", ")}]`;
    }
    if (isPlainObject(items)) {
      const summary = summarizeJsonSchemaNode(items, depth + 1) || fallbackJsonTypeLabel(items);
      return `array<${summary}>`;
    }
    return "array";
  }

  return null;
}

function findAvroAstNode(root, fieldPath) {
  if (!root || !fieldPath) return null;
  const parts = splitPathSegments(fieldPath).filter(Boolean);
  if (parts.length === 0) return root;

  let current = root;
  for (let idx = 0; idx < parts.length; idx += 1) {
    const part = parts[idx];
    if (!current) return null;

    if (current.kind === "avro-record") {
      const fields = Array.isArray(current.fields) ? current.fields : [];
      const match = fields.find((f) => f && f.name === part);
      if (!match) return null;
      current = match.schema;
      continue;
    }

    if (current.kind === "avro-union") {
      const branch = selectAvroUnionBranch(current, part);
      if (!branch) return null;
      current = branch;
      idx -= 1; // reprocess this part against the resolved branch
      continue;
    }

    return null;
  }
  return current;
}

function selectAvroUnionBranch(node, fieldName) {
  if (!node || node.kind !== "avro-union") return null;
  const options = Array.isArray(node.options) ? node.options : [];
  for (const option of options) {
    if (!option) continue;
    if (option.kind === "avro-record") {
      const fields = Array.isArray(option.fields) ? option.fields : [];
      if (fields.some((f) => f && f.name === fieldName)) {
        return option;
      }
    } else if (option.kind === "avro-union") {
      const nested = selectAvroUnionBranch(option, fieldName);
      if (nested) return nested;
    }
  }
  return null;
}

function summarizeAvroSchemaDict(schema) {
  if (!schema || typeof schema !== "object") return null;
  const type = typeof schema.type === "string" ? schema.type.toLowerCase() : null;
  if (!type) return null;
  if (type === "enum" && Array.isArray(schema.symbols)) {
    const preview = schema.symbols.slice(0, 3).map((val) => String(val)).join("|");
    const suffix = schema.symbols.length > 3 ? "|…" : "";
    return `enum[${preview}${suffix}]`;
  }
  if (type === "fixed" && typeof schema.size === "number") {
    return `fixed(${schema.size})`;
  }
  if (type === "record") return "object";
  if (type === "array") return "array";
  if (type === "map") return "map";
  return type;
}

function fallbackAvroLabel(node) {
  if (!node) return "";
  switch (node.kind) {
    case "avro-record":
      return "object";
    case "avro-array":
      return "array";
    case "avro-map":
      return "map";
    case "avro-union":
      return "union";
    case "avro-primitive":
      return node.type || "unknown";
    case "avro-type":
      return summarizeAvroSchemaDict(node.schema) || "unknown";
    default:
      if (typeof node === "string") return node;
      if (node && typeof node.type === "string") return node.type;
      return "unknown";
  }
}

function summarizeAvroNode(node, depth = 0) {
  if (!node) return null;
  if (depth >= SCHEMA_SUMMARY_MAX_DEPTH) {
    return fallbackAvroLabel(node);
  }

  switch (node.kind) {
    case "avro-record": {
      const fields = Array.isArray(node.fields) ? node.fields : [];
      if (fields.length === 0) return "object { }";
      const entries = [];
      for (let idx = 0; idx < fields.length; idx += 1) {
        const field = fields[idx];
        if (!field || typeof field.name !== "string") continue;
        const summary = summarizeAvroNode(field.schema, depth + 1) || fallbackAvroLabel(field.schema);
        entries.push(`${field.name}: ${summary}`);
        if (entries.length >= SCHEMA_SUMMARY_MAX_CHILDREN) {
          if (idx < fields.length - 1) entries.push("…");
          break;
        }
      }
      return `object { ${entries.join(", ")} }`;
    }
    case "avro-array": {
      const summary = summarizeAvroNode(node.items, depth + 1) || fallbackAvroLabel(node.items);
      return summary ? `array<${summary}>` : "array";
    }
    case "avro-map": {
      const summary = summarizeAvroNode(node.values, depth + 1) || fallbackAvroLabel(node.values);
      return summary ? `map<${summary}>` : "map";
    }
    case "avro-union": {
      const options = Array.isArray(node.options) ? node.options : [];
      if (options.length === 0) return "union";
      const pieces = [];
      for (const option of options) {
        const summary = summarizeAvroNode(option, depth + 1) || fallbackAvroLabel(option);
        if (summary) pieces.push(summary);
      }
      const unique = [];
      const seen = new Set();
      for (const piece of pieces) {
        if (!seen.has(piece)) {
          seen.add(piece);
          unique.push(piece);
        }
      }
      return unique.join(" | ") || "union";
    }
    case "avro-type":
      return summarizeAvroSchemaDict(node.schema);
    case "avro-primitive":
      return node.type || null;
    default:
      return null;
  }
}

function queryAllTreePane(selector) {
  if (!treePane || typeof treePane.querySelectorAll !== "function") return [];
  const nodes = treePane.querySelectorAll(selector);
  if (!nodes) return [];
  if (Array.isArray(nodes)) return nodes.slice();
  try {
    return Array.from(nodes);
  } catch (err) {
    const out = [];
    const length = typeof nodes.length === "number" ? nodes.length : 0;
    for (let idx = 0; idx < length; idx += 1) {
      out.push(nodes[idx]);
    }
    return out;
  }
}

function groupControlsByPath() {
  const map = new Map();
  const inputs = queryAllTreePane("[data-path]");
  inputs.forEach(el => {
    const key = el.dataset.path;
    if (!map.has(key)) map.set(key, []);
    map.get(key).push(el);
  });
  return map;
}

function valueFromControlGroup(controls) {
  if (!controls || controls.length === 0) return "";
  const [first] = controls;
  if (first && first.tagName === "INPUT" && first.type === "radio") {
    for (const el of controls) {
      if (el.checked) return el.value;
    }
    return "";
  }
  if (first && first.dataset && first.dataset.byteField === "true") {
    const normalized = normalizeHexInput(first.value);
    if (first.value !== normalized) first.value = normalized;
    return normalized;
  }
  return first && typeof first.value !== "undefined" ? first.value : "";
}

function coalesce(a, b) {
  return (a !== undefined && a !== null) ? a : b;
}

const SAMPLE_TEMPORAL_LITERALS = {
  date: "2024-01-01",
  time: "12:34:56",
  timeMillis: "12:34:56.789",
  timeMicros: "12:34:56.789123",
  dateTime: "2024-01-01T12:34:56Z",
  dateTimeMillis: "2024-01-01T12:34:56.789Z",
  dateTimeMicros: "2024-01-01T12:34:56.789123Z",
  dateTimeNanos: "2024-01-01T12:34:56.789123456Z",
};

const SAMPLE_TEMPORAL_NUMBERS = {
  date: 19723,
  timeMillis: 45296789,
  timeMicros: 45296789123,
  timestampMillis: 1704112496789,
  timestampMicros: 1704112496789123,
  timestampNanos: 1704112496789123456,
};

const SAMPLE_FORMAT_VALUES = Object.freeze({
  hostname: "example.com",
  ipv4: "192.0.2.1",
  ipv6: "2001:db8::1",
});

function temporalStringForFormat(fmt) {
  switch (fmt) {
    case "date":
      return SAMPLE_TEMPORAL_LITERALS.date;
    case "time":
      return SAMPLE_TEMPORAL_LITERALS.time;
    case "date-time":
    case "datetime":
      return SAMPLE_TEMPORAL_LITERALS.dateTime;
    default:
      return null;
  }
}

function temporalStringForLogicalType(logicalType) {
  switch (logicalType) {
    case "date":
      return SAMPLE_TEMPORAL_LITERALS.date;
    case "time-millis":
      return SAMPLE_TEMPORAL_LITERALS.timeMillis;
    case "time-micros":
      return SAMPLE_TEMPORAL_LITERALS.timeMicros;
    case "timestamp-millis":
    case "local-timestamp-millis":
      return SAMPLE_TEMPORAL_LITERALS.dateTimeMillis;
    case "timestamp-micros":
    case "local-timestamp-micros":
      return SAMPLE_TEMPORAL_LITERALS.dateTimeMicros;
    case "timestamp-nanos":
    case "local-timestamp-nanos":
      return SAMPLE_TEMPORAL_LITERALS.dateTimeNanos;
    default:
      return null;
  }
}

function sampleTemporalStringLiteral(fmt, logicalType) {
  return temporalStringForFormat(fmt) ?? temporalStringForLogicalType(logicalType);
}

function sampleTemporalNumber(logicalType) {
  switch (logicalType) {
    case "date":
      return SAMPLE_TEMPORAL_NUMBERS.date;
    case "time-millis":
      return SAMPLE_TEMPORAL_NUMBERS.timeMillis;
    case "time-micros":
      return SAMPLE_TEMPORAL_NUMBERS.timeMicros;
    case "timestamp-millis":
    case "local-timestamp-millis":
      return SAMPLE_TEMPORAL_NUMBERS.timestampMillis;
    case "timestamp-micros":
    case "local-timestamp-micros":
      return SAMPLE_TEMPORAL_NUMBERS.timestampMicros;
    case "timestamp-nanos":
    case "local-timestamp-nanos":
      return SAMPLE_TEMPORAL_NUMBERS.timestampNanos;
    default:
      return null;
  }
}

function repeatSequence(chars, targetLength) {
  const length = Math.max(0, Math.trunc(Number(targetLength) || 0));
  if (length === 0) return "";
  const base = String(chars || "x");
  const source = base.length > 0 ? base : "x";
  const repeats = Math.ceil(length / source.length);
  return source.repeat(repeats).slice(0, length);
}

function sampleStringForPattern(patternRegex, { stringLengthOpts = {}, path = "" } = {}) {
  if (!patternRegex) return null;
  const { minL, maxL, exact } = stringLengthOpts || {};
  const matchesLength = (candidate) => {
    if (candidate === undefined || candidate === null) return null;
    const str = String(candidate);
    if (typeof exact === "number" && exact >= 0) {
      if (str.length !== exact) return null;
    } else {
      if (typeof minL === "number" && minL > 0 && str.length < minL) return null;
      if (typeof maxL === "number" && maxL >= 0 && str.length > maxL) return null;
    }
    return str;
  };

  const tryCandidate = (candidate) => {
    const str = matchesLength(candidate);
    if (str === null) return null;
    return patternRegex.test(str) ? str : null;
  };

  const src = patternRegex.source || "";
  const hasDigits = /\d/.test(src);
  const hasWord = /\w/.test(src);
  const hasUpper = /\[A-Z]/.test(src);
  const hasLower = /\[a-z]/.test(src);
  const hasAlpha = /\[A-Za-z]/.test(src) || hasUpper || hasLower;
  const hasHex = /\[0-9A-Fa-f]/.test(src) || /\[A-Fa-f0-9]/.test(src);
  const hasHyphen = src.includes("\\-") || src.includes("-");
  const hasUnderscore = src.includes("_");
  const hasDot = src.includes("\\.") || src.includes(".");
  const hasColon = src.includes(":");
  const hasAt = src.includes("@");
  const hasSlash = src.includes("\\/") || src.includes("/");
  const hasSpaceToken = /\s/.test(src) || src.includes("\\s");
  const allowsMinus = src.includes("-?") || src.includes("\\-?");
  const mentionsDateOrTime = /date|time/i.test(src);
  const mentionsUuid = /uuid/i.test(src) || /[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-/.test(src);

  const candidatePool = [];
  const seen = new Set();
  const addCandidate = (value) => {
    if (value === undefined || value === null) return;
    const str = String(value);
    if (seen.has(str)) return;
    seen.add(str);
    candidatePool.push(str);
  };

  if (path) {
    const segments = splitPathSegments(path);
    const tail = segments.length > 0 ? segments[segments.length - 1] : null;
    if (tail) {
      addCandidate(tail);
      addCandidate(tail.replace(/[^A-Za-z0-9]+/g, "-"));
      addCandidate(tail.replace(/[^A-Za-z0-9]+/g, "_"));
    }
  }

  if (hasDigits) {
    ["0", "1", "00", "01", "10", "11", "123", "007", "12345", "987654"].forEach(addCandidate);
    if (allowsMinus) {
      ["-1", "-12", "-123", "-1.23"].forEach(addCandidate);
    }
  }

  if (hasDigits && hasDot) {
    ["0.0", "0.00", "000.00", "1.23", "-1.23", "123.45", "1234.56", "1.2.3", "1.0.0", "0.1.0"].forEach(addCandidate);
  }

  if (hasHex) {
    ["0A1B", "DEADBEEF", "00FF", "A0B1"].forEach(addCandidate);
  }

  if (hasWord || hasAlpha) {
    ["value_1", "Test123", "sampleValue", "data_42"].forEach(addCandidate);
  }

  if (hasUpper) {
    ["ABC", "XYZ", "VALUE", "CODE", "SCREAMING"].forEach(addCandidate);
  }

  if (hasLower) {
    ["abc", "xyz", "value", "sample", "delta"].forEach(addCandidate);
  }

  if (hasUpper && hasUnderscore) {
    ["SCREAMING_SNAKE", "VALUE_CODE", "DEFAULT_FLAG"].forEach(addCandidate);
  }

  if (hasLower && hasHyphen) {
    ["value-code", "alpha-beta", "foo-bar"].forEach(addCandidate);
  }

  if (hasDigits && hasUpper) {
    ["AB1234", "A1B2C3", "ZX99"].forEach(addCandidate);
  }

  if (hasDigits && hasLower) {
    ["ab123", "value42", "test007"].forEach(addCandidate);
  }

  if (hasHyphen) {
    ["AA-BB", "AA-1234", "123-45-6789"].forEach(addCandidate);
  }

  if (hasUnderscore) {
    ["foo_bar", "sample_value", "data_record"].forEach(addCandidate);
  }

  if (hasDot) {
    ["foo.bar", "example.com", "0.00", "123.45"].forEach(addCandidate);
  }

  if (hasColon) {
    ["12:34:56", "00:00:00", "AA:BB", "2001:db8::1"].forEach(addCandidate);
  }

  if (hasAt) {
    ["user@example.com", "test@sample.org"].forEach(addCandidate);
  }

  if (hasSlash) {
    ["https://example.com/path", "foo/bar"].forEach(addCandidate);
  }

  if (hasSpaceToken) {
    ["foo bar", "AA BB"].forEach(addCandidate);
  }

  if (mentionsDateOrTime) {
    ["2024-01-01", "2024-01-01T12:34:56Z", "12:34:56"].forEach(addCandidate);
  }

  if (mentionsUuid) {
    ["123e4567-e89b-12d3-a456-426614174000"].forEach(addCandidate);
  }

  ["foo", "bar", "baz", "example", "sample", "test", "value", "alpha", "beta"].forEach(addCandidate);
  ["abc123", "ABC123", "A1B2C3", "AB1234", "ZZ9999"].forEach(addCandidate);
  ["CamelCase", "snake_case", "SCREAMING_SNAKE"].forEach(addCandidate);
  ["P1DT2H3M4S", "deadbeef", "dGVzdA==", "true", "false"].forEach(addCandidate);

  const lengths = new Set();
  if (typeof exact === "number" && exact >= 0) lengths.add(Math.trunc(exact));
  if (typeof exact !== "number") {
    if (typeof minL === "number" && minL > 0) lengths.add(Math.trunc(minL));
    if (typeof maxL === "number" && maxL > 0) lengths.add(Math.trunc(maxL));
  }
  if (lengths.size === 0) {
    [1, 2, 3, 4, 5, 6, 8, 10, 12].forEach((len) => lengths.add(len));
  }

  lengths.forEach((len) => {
    if (!Number.isFinite(len) || len < 0) return;
    if (len === 0) {
      addCandidate("");
      return;
    }
    const capped = Math.min(len, 64);
    addCandidate("0".repeat(capped));
    addCandidate("1".repeat(capped));
    addCandidate("9".repeat(capped));
    addCandidate("A".repeat(capped));
    addCandidate("Z".repeat(capped));
    addCandidate("a".repeat(capped));
    addCandidate("z".repeat(capped));
    addCandidate(repeatSequence("0123456789", capped));
    addCandidate(repeatSequence("ABCDEFGHIJKLMNOPQRSTUVWXYZ", capped));
    addCandidate(repeatSequence("abcdefghijklmnopqrstuvwxyz", capped));
    addCandidate(repeatSequence("Aa0Bb1Cc2Dd3Ee4Ff5Gg6Hh7Ii8Jj9Kk", capped));
  });

  for (const candidate of candidatePool) {
    const matched = tryCandidate(candidate);
    if (matched !== null) {
      return matched;
    }
  }

  const fallbackSample = fallbackPatternSample({ patternRegex, source: src, matchesLength });
  if (fallbackSample !== null && fallbackSample !== undefined) {
    return fallbackSample;
  }

  if (patternRegex.test("")) {
    const empty = tryCandidate("");
    if (empty !== null) return empty;
  }

  return null;
}

function fallbackPatternSample({ patternRegex, source, matchesLength }) {
  if (!patternRegex || !source || typeof matchesLength !== "function") return null;

  const canonical = source.replace(/\\\\/g, "\\");
  const anchored = canonical.replace(/^\^/, "").replace(/\$$/, "");

  const decimalSample = fallbackDecimalSample({ patternRegex, anchored, matchesLength });
  if (decimalSample !== null) return decimalSample;

  const literalSample = fallbackLiteralAlternationSample({ patternRegex, anchored, matchesLength });
  if (literalSample !== null) return literalSample;

  return null;
}

function fallbackDecimalSample({ patternRegex, anchored, matchesLength }) {
  const decimalPrefix = "-?(?:0|[1-9]\\d*)\\.";
  if (!anchored.startsWith(decimalPrefix)) return null;

  const fractionalPart = anchored.slice(decimalPrefix.length);
  let fractionalDigits = null;

  const braceMatch = fractionalPart.match(/^\\d\{(\d+)\}$/);
  if (braceMatch) {
    fractionalDigits = Number.parseInt(braceMatch[1], 10);
  } else if (fractionalPart === "\\d+") {
    fractionalDigits = 2;
  } else if (fractionalPart === "\\d*") {
    fractionalDigits = 2;
  }

  if (!Number.isFinite(fractionalDigits) || fractionalDigits === null) {
    return null;
  }

  const zeros = "0".repeat(Math.max(1, fractionalDigits));
  const candidates = [`0.${zeros}`, `1.${zeros}`];

  for (const candidate of candidates) {
    const str = matchesLength(candidate);
    if (str !== null && patternRegex.test(str)) {
      return str;
    }
  }

  return null;
}

function fallbackLiteralAlternationSample({ patternRegex, anchored, matchesLength }) {
  if (!anchored) return null;

  let body = anchored;
  if (body.startsWith("(?:") && body.endsWith(")")) {
    body = body.slice(3, -1);
  } else if (body.startsWith("(") && body.endsWith(")")) {
    body = body.slice(1, -1);
  } else {
    return null;
  }

  const options = [];
  let buffer = "";
  let escaping = false;

  for (let i = 0; i < body.length; i += 1) {
    const ch = body[i];
    if (escaping) {
      buffer += ch;
      escaping = false;
      continue;
    }
    if (ch === "\\") {
      escaping = true;
      buffer += ch;
      continue;
    }
    if (ch === "|") {
      options.push(buffer);
      buffer = "";
      continue;
    }
    if ("()[]{}".includes(ch)) {
      return null;
    }
    buffer += ch;
  }

  if (escaping) return null;
  options.push(buffer);

  for (const opt of options) {
    if (opt.includes("\\")) {
      return null;
    }
  }

  for (const opt of options) {
    const str = matchesLength(opt);
    if (str !== null && patternRegex.test(str)) {
      return str;
    }
  }

  return null;
}

// ---------- Prefill ----------
function prefillValue(f, ctx) {
  const context = (ctx && typeof ctx === "object") ? ctx : {};
  if (!context.visitedPrefill) context.visitedPrefill = new Set();
  const visitKey = (() => {
    if (!f) return null;
    const pathPart = f.path || f.name || "";
    const typePart = Array.isArray(f.type) ? f.type.join("|") : (f.type ?? "");
    return `${pathPart}::${typePart}`;
  })();
  if (visitKey && context.visitedPrefill.has(visitKey)) {
    return undefined;
  }
  if (visitKey) context.visitedPrefill.add(visitKey);

  if (f && Object.prototype.hasOwnProperty.call(f, "const")) {
    const formattedConst = formatValueForSpec(f.const, f);
    if (formattedConst !== undefined) {
      return formattedConst;
    }
    if (f.const === null) {
      return "";
    }
    return String(f.const);
  }

  try {
  const logicalType = (f && f.logicalType !== undefined && f.logicalType !== null)
    ? String(f.logicalType).toLowerCase()
    : "";
  const preferRandomNumericDefaults = context.preferRandomNumericDefaults === true;
  let deferredDefault = null;
  if (f && Object.prototype.hasOwnProperty.call(f, "default")) {
    const def = f.default;
    if (def === null) {
      if (f.nullable === true) return "";
    } else if (def === "") {
      if (!f.required) {
        const validation = validateValueAgainstSpec("", f);
        if (validation && validation.ok) {
          return "";
        }
      }
    } else if (def !== undefined) {
      const primitiveDefault = (typeof def === "string" || typeof def === "number" || typeof def === "boolean")
        ? String(def)
        : null;
      if (primitiveDefault !== null) {
        const validation = validateValueAgainstSpec(primitiveDefault, f);
        if (validation && validation.ok) {
          if (logicalType === "duration") {
            deferredDefault = primitiveDefault;
          } else if (preferRandomNumericDefaults && typeof def === "number" && Number.isFinite(def)) {
            deferredDefault = primitiveDefault;
          } else {
            return def;
          }
        }
      } else {
        if (typeof def === "object") {
          try {
            return JSON.stringify(def);
          } catch {
            return String(def);
          }
        }
        return def;
      }
    }
  }

  const path = f.path || f.name || "field";
  const rnd = rngFor("seed:" + path);
  const genStrBase = () => `${path.replace(/\W+/g, "_")}_${Math.floor(rnd() * 1e6)}`;

  if (Array.isArray(f.enum) && f.enum.length > 0) return f.enum[0];

  let rawType = f.type;
  if (Array.isArray(rawType)) {
    rawType = rawType.find((t) => t && String(t).toLowerCase() !== "null") ?? rawType[0];
  }

  let t = rawType ? String(rawType).toLowerCase() : "string";
  if (t === "list") t = "array";
  if (t === "dictionary" || t === "dict") t = "map";

  const fmt = (f.format || "").toLowerCase();
  const wantsUUID = (fmt === "uuid") || (logicalType === "uuid") || t === "uuid";
  const originalType = t;
  const decimalMeta = decimalMetadata(f);
  const treatAsBinaryDecimal = originalType === "bytes" || originalType === "fixed";
  if (decimalMeta && !treatAsBinaryDecimal) {
    t = "decimal";
  }

  const minL = num(f.minLength);
  const maxL = num(f.maxLength);
  const exactLen = (minL !== undefined && maxL !== undefined && minL === maxL) ? minL : undefined;

  const minimum = num(f.minimum ?? f.min);
  const maximum = num(f.maximum ?? f.max);
  const exclusiveMinimum = num(f.exclusiveMinimum);
  const exclusiveMaximum = num(f.exclusiveMaximum);
  const multipleOf = num(f.multipleOf);
  const numericConstraints = { minimum, maximum, exclusiveMinimum, exclusiveMaximum, multipleOf };

  const avroFixedSize = (t === "fixed" && num(f.size));
  const stringLengthOpts = { minL, maxL, exact: exactLen };

  const combinedPatternInfo = resolveDefaultRegexInfo(f, t, fmt, logicalType);
  const formatPatternInfo = fmt ? resolveDefaultRegexInfo(f, t, fmt, null) : null;
  const logicalPatternInfo = logicalType ? resolveDefaultRegexInfo(f, t, null, logicalType) : null;
  const patternRegex = safeCompileRegex(f.pattern);

  const expectsBase64 = (
    fmt === "byte" || fmt === "binary" ||
    regexSourceEquals(patternRegex, RX_BASE64) ||
    (combinedPatternInfo && regexSourceEquals(combinedPatternInfo.regex, RX_BASE64)) ||
    (formatPatternInfo && regexSourceEquals(formatPatternInfo.regex, RX_BASE64)) ||
    (logicalPatternInfo && regexSourceEquals(logicalPatternInfo.regex, RX_BASE64))
  );

  const expectsDurationString = (
    fmt === "duration" || logicalType === "duration" ||
    regexSourceEquals(patternRegex, RX_DURATION) ||
    (combinedPatternInfo && regexSourceEquals(combinedPatternInfo.regex, RX_DURATION)) ||
    (formatPatternInfo && regexSourceEquals(formatPatternInfo.regex, RX_DURATION)) ||
    (logicalPatternInfo && regexSourceEquals(logicalPatternInfo.regex, RX_DURATION))
  );

  const logicalByteLengthHint = logicalDurationByteLength(f, logicalType);

  const candidates = [];
  const pushCandidate = (value) => {
    if (value === undefined || value === null) return;
    const str = String(value);
    if (!candidates.includes(str)) candidates.push(str);
  };

  switch (t) {
    case "null": {
      pushCandidate("null");
      break;
    }
    case "string": {
      if (wantsUUID) {
        const uuid = generateUUIDv4(rnd);
        pushCandidate(fitLength(uuid, stringLengthOpts));
      }

      if (fmt === "ulid") {
        const ulid = generateULID(rnd);
        pushCandidate(fitLength(ulid, stringLengthOpts));
      }

      if (expectsBase64) {
        const base64Value = sampleBase64String({
          rnd,
          byteLength: logicalByteLengthHint,
          minChars: minL,
          maxChars: maxL,
          exactChars: exactLen,
        });
        if (base64Value !== null && base64Value !== undefined) {
          pushCandidate(base64Value);
        }
      }

      const temporalLiteral = sampleTemporalStringLiteral(fmt, logicalType);
      if (temporalLiteral !== null) {
        pushCandidate(temporalLiteral);
      }

      if (expectsDurationString) {
        pushCandidate("P1DT2H3M4S");
      }

      if (patternRegex && regexSourceEquals(patternRegex, RX_UPPER_SNAKE)) {
        pushCandidate("DEFAULT_CODE");
      }

      if (patternRegex) {
        const patternSample = sampleStringForPattern(patternRegex, { stringLengthOpts, path });
        if (patternSample !== null && patternSample !== undefined) {
          pushCandidate(patternSample);
        }
      }

      if (!expectsBase64) {
        let s = genStrBase();
        if (fmt === "email") {
          s = `user_${Math.floor(rnd() * 1e6)}@example.com`;
        } else if (fmt === "uri" || fmt === "url") {
          s = `https://example.com/${encodeURIComponent(path)}`;
        } else if (fmt && Object.prototype.hasOwnProperty.call(SAMPLE_FORMAT_VALUES, fmt)) {
          s = SAMPLE_FORMAT_VALUES[fmt];
        }
        pushCandidate(fitLength(s, stringLengthOpts));
      }

      pushCandidate(fitLength(genStrBase(), stringLengthOpts));
      break;
    }
    case "integer":
    case "int":
    case "long": {
      const temporalNumber = sampleTemporalNumber(logicalType);
      if (typeof temporalNumber === "number" && respectsNumericConstraints(temporalNumber, numericConstraints)) {
        pushCandidate(String(Math.trunc(temporalNumber)));
      }

      const value = pickNumberWithinConstraints(
        numericConstraints,
        rnd,
        { integer: true, multipleOf }
      );
      pushCandidate(formatNumberForOutput(value, { integer: true, multipleOf }));
      break;
    }
    case "number":
    case "float":
    case "double": {
      const value = pickNumberWithinConstraints(
        numericConstraints,
        rnd,
        { integer: false, multipleOf }
      );
      pushCandidate(formatNumberForOutput(value, { integer: false, multipleOf }));
      break;
    }
    case "decimal": {
      const sample = sampleDecimalString(decimalMeta) ?? "0";
      pushCandidate(sample);
      break;
    }
    case "boolean": {
      pushCandidate(rnd() < 0.5 ? "true" : "false");
      break;
    }
    case "array": {
      const sampleArrayJson = buildCompoundSampleString(f, "array", context);
      if (sampleArrayJson) {
        pushCandidate(sampleArrayJson);
      }
      pushCandidate("[]");
      break;
    }
    case "object":
    case "map": {
      const sampleObjectJson = buildCompoundSampleString(f, t, context);
      if (sampleObjectJson) {
        pushCandidate(sampleObjectJson);
      }
      pushCandidate("{}");
      break;
    }
    case "bytes": {
      const byteCount = Number.isFinite(logicalByteLengthHint) ? Number(logicalByteLengthHint) : undefined;
      if (logicalType === "duration") {
        const durationHex = sampleDurationHexString(rnd, byteCount);
        if (durationHex) pushCandidate(durationHex);
      }
      const zeroHex = zeroFilledHexString(byteCount);
      if (zeroHex) pushCandidate(zeroHex);
      if (logicalType !== "duration") {
        const randomHex = randomHexString(byteCount ?? 4, rnd);
        if (randomHex) pushCandidate(randomHex);
      }
      break;
    }
    case "uuid": {
      pushCandidate(generateUUIDv4(rnd));
      break;
    }
    case "fixed": {
      const size = num(f.size);
      if (Number.isFinite(size) && size > 0) {
        if (logicalType === "duration") {
          const durationHex = sampleDurationHexString(rnd, size);
          if (durationHex) pushCandidate(durationHex);
          const zeroHex = zeroFilledHexString(size);
          if (zeroHex) pushCandidate(zeroHex);
        } else {
          const zeroHex = zeroFilledHexString(size);
          if (zeroHex) pushCandidate(zeroHex);
          const randomHex = randomHexString(size, rnd);
          if (randomHex) pushCandidate(randomHex);
        }
      } else {
        pushCandidate(genStrBase());
      }
      break;
    }
    default: {
      pushCandidate(fitLength(genStrBase(), stringLengthOpts));
      break;
    }
  }

  if (deferredDefault !== null) {
    pushCandidate(deferredDefault);
  }

  for (const candidate of candidates) {
    const validation = validateValueAgainstSpec(candidate, f);
    if (validation && validation.ok) {
      return candidate;
    }
  }

  if (f.nullable === true) {
    const nullable = "null";
    const validation = validateValueAgainstSpec(nullable, f);
    if (validation && validation.ok) {
      return nullable;
    }
  }

  return undefined;
  } finally {
    if (visitKey) context.visitedPrefill.delete(visitKey);
  }
}

function buildCompoundSampleString(spec, type, context) {
  if (!spec) return null;
  let value;
  if (type === "array") {
    value = buildArraySampleValue(spec, context);
    if (!Array.isArray(value) || value.length === 0) return null;
  } else if (type === "map") {
    value = buildMapSampleValue(spec, context);
    if (!value || typeof value !== "object" || Array.isArray(value) || Object.keys(value).length === 0) {
      return null;
    }
  } else {
    value = buildObjectSampleValue(spec, context);
    if (!value || typeof value !== "object" || Array.isArray(value) || Object.keys(value).length === 0) {
      return null;
    }
  }
  try {
    const json = JSON.stringify(value);
    const validation = validateValueAgainstSpec(json, spec);
    if (validation && validation.ok) {
      return json;
    }
  } catch {
    return null;
  }
  return null;
}

function buildArraySampleValue(spec, context) {
  const resolved = resolveSchemaForField(spec);
  if (!resolved) return undefined;
  if (resolved.kind === "avro") {
    const base = selectAvroPrimaryType(resolved.schema);
    if (!base || typeof base !== "object" || base.type !== "array") return undefined;
    const itemResolved = { schema: base.items, kind: "avro", path: `${resolved.path}[]` };
    const itemValue = buildSampleFromSchema(itemResolved, context);
    if (itemValue === undefined) return [];
    return [itemValue];
  }
  if (resolved.kind === "json") {
    const info = extractJsonTypeInfo(resolved.schema);
    if (info.type !== "array") return undefined;
    let items = resolved.schema.items;
    if (Array.isArray(items)) items = items[0];
    if (!items || typeof items !== "object") return [];
    const itemResolved = { schema: items, kind: "json", path: `${resolved.path}[]` };
    const itemValue = buildSampleFromSchema(itemResolved, context);
    if (itemValue === undefined) return [];
    return [itemValue];
  }
  return undefined;
}

function buildMapSampleValue(spec, context) {
  const resolved = resolveSchemaForField(spec);
  if (!resolved) return undefined;
  if (resolved.kind === "avro") {
    const base = selectAvroPrimaryType(resolved.schema);
    if (!base || typeof base !== "object" || base.type !== "map") return undefined;
    const valueResolved = { schema: base.values, kind: "avro", path: `${resolved.path}{}` };
    const valueSample = buildSampleFromSchema(valueResolved, context);
    if (valueSample === undefined) return {};
    return { sample_key: valueSample };
  }
  if (resolved.kind === "json") {
    const sampleObject = buildJsonValueFromSchema(resolved.schema, resolved.path, context);
    if (sampleObject && typeof sampleObject === "object" && !Array.isArray(sampleObject) && Object.keys(sampleObject).length > 0) {
      return sampleObject;
    }
    return {};
  }
  return undefined;
}

function buildObjectSampleValue(spec, context) {
  const resolved = resolveSchemaForField(spec);
  if (!resolved) return undefined;
  const sample = buildSampleFromSchema(resolved, context);
  if (!sample || typeof sample !== "object" || Array.isArray(sample)) return undefined;
  return sample;
}

function resolveSchemaForField(spec) {
  if (!spec || !CURRENT || !CURRENT.flattened_schema) return null;
  const path = spec.path || spec.name;
  if (!path) return null;
  const kind = (CURRENT.kind || "").toLowerCase();
  const segments = splitPathSegments(path);
  if (kind === "avro") {
    const schema = resolveAvroSubschema(CURRENT.flattened_schema, segments);
    if (!schema) return null;
    return { schema, kind: "avro", path };
  }
  if (kind === "json") {
    const schema = resolveJsonSubschema(CURRENT.flattened_schema, segments);
    if (!schema) return null;
    return { schema, kind: "json", path };
  }
  return null;
}

function resolveAvroSubschema(schema, segments) {
  if (!schema || typeof schema !== "object" || !Array.isArray(segments)) return null;
  let node = schema;
  if (segments.length === 0) return node;
  for (const segment of segments) {
    const base = selectAvroPrimaryType(node);
    if (!base || typeof base !== "object" || base.type !== "record" || !Array.isArray(base.fields)) {
      return null;
    }
    const field = base.fields.find((f) => f && f.name === segment);
    if (!field) return null;
    node = field.type;
  }
  return node;
}

function selectAvroPrimaryType(node) {
  if (node === null || node === undefined) return null;
  if (Array.isArray(node)) {
    for (const branch of node) {
      const selected = selectAvroPrimaryType(branch);
      if (!isAvroNullishType(selected)) return selected;
    }
    return node.length > 0 ? selectAvroPrimaryType(node[0]) : null;
  }
  if (typeof node === "object") {
    if (Array.isArray(node.type)) {
      return selectAvroPrimaryType(node.type);
    }
    return node;
  }
  return node;
}

function isAvroNullishType(node) {
  if (node === null || node === undefined) return true;
  if (node === "null") return true;
  if (typeof node === "object") {
    const t = node.type;
    if (t === "null") return true;
    if (Array.isArray(t)) {
      return t.every((branch) => isAvroNullishType(branch));
    }
  }
  return false;
}

function resolveJsonSubschema(schema, segments) {
  if (!schema || typeof schema !== "object" || !Array.isArray(segments)) return null;
  if (segments.length === 0) return schema;
  let node = schema;
  for (const segment of segments) {
    const info = extractJsonTypeInfo(node);
    if (info.type !== "object") return null;
    const props = node.properties;
    if (!props || typeof props !== "object" || !Object.prototype.hasOwnProperty.call(props, segment)) {
      return null;
    }
    node = props[segment];
  }
  return node;
}

function buildSampleFromSchema(resolved, context) {
  if (!resolved || !resolved.schema) return undefined;
  const key = resolved.path ? `${resolved.kind}:${resolved.path}` : null;
  if (!context.schemaVisited) context.schemaVisited = new Set();
  if (key && context.schemaVisited.has(key)) return undefined;
  if (key) context.schemaVisited.add(key);
  try {
    if (resolved.kind === "avro") {
      return buildAvroValueFromSchema(resolved.schema, resolved.path, context);
    }
    if (resolved.kind === "json") {
      return buildJsonValueFromSchema(resolved.schema, resolved.path, context);
    }
    return undefined;
  } finally {
    if (key) context.schemaVisited.delete(key);
  }
}

function buildAvroValueFromSchema(schema, pathHint, context) {
  const base = selectAvroPrimaryType(schema);
  if (base === null || base === undefined) return undefined;
  if (typeof base === "string") {
    const spec = { path: pathHint, name: pathHint, type: base, required: true, nullable: false };
    const value = prefillValue(spec, context);
    if (value === undefined) return undefined;
    try { return coerceBySpec(value, spec); } catch { return value; }
  }
  if (Array.isArray(base)) {
    return buildAvroValueFromSchema(base, pathHint, context);
  }
  if (typeof base !== "object") return undefined;

  if (Array.isArray(base.type)) {
    return buildAvroValueFromSchema(base.type, pathHint, context);
  }

  switch (base.type) {
    case "record": {
      const fields = Array.isArray(base.fields) ? base.fields : [];
      const sample = {};
      fields.forEach((field) => {
        if (!field || typeof field !== "object") return;
        const childPath = pathHint ? `${pathHint}.${field.name}` : field.name;
        const value = buildAvroValueFromSchema(field.type, childPath, context);
        if (value !== undefined) sample[field.name] = value;
      });
      return sample;
    }
    case "array": {
      const itemValue = buildAvroValueFromSchema(base.items, `${pathHint}[]`, context);
      if (itemValue === undefined) return [];
      return [itemValue];
    }
    case "map": {
      const valueSample = buildAvroValueFromSchema(base.values, `${pathHint}{}`, context);
      if (valueSample === undefined) return {};
      return { sample_key: valueSample };
    }
    case "enum": {
      if (Array.isArray(base.symbols) && base.symbols.length > 0) return base.symbols[0];
      const spec = { path: pathHint, name: pathHint, type: "enum", enum: Array.isArray(base.symbols) ? base.symbols.slice() : [] };
      const value = prefillValue(spec, context);
      return value !== undefined ? value : (spec.enum && spec.enum[0]);
    }
    default: {
      const spec = avroSchemaToSpec(base, pathHint);
      if (!spec) return undefined;
      const value = prefillValue(spec, context);
      if (value === undefined) return undefined;
      try { return coerceBySpec(value, spec); } catch { return value; }
    }
  }
}

function avroSchemaToSpec(node, pathHint) {
  if (node === null || node === undefined) return null;
  if (typeof node === "string") {
    return { path: pathHint, name: pathHint, type: node, required: true, nullable: false };
  }
  if (Array.isArray(node)) {
    const primary = selectAvroPrimaryType(node);
    return avroSchemaToSpec(primary, pathHint);
  }
  if (typeof node !== "object") return null;
  if (Array.isArray(node.type)) {
    const primary = selectAvroPrimaryType(node.type);
    return avroSchemaToSpec(primary, pathHint);
  }
  const spec = {
    path: pathHint,
    name: pathHint,
    type: node.type,
    required: true,
    nullable: false,
  };
  if (node.logicalType !== undefined) spec.logicalType = node.logicalType;
  if (node.precision !== undefined) spec.precision = node.precision;
  if (node.scale !== undefined) spec.scale = node.scale;
  if (node.size !== undefined) spec.size = node.size;
  if (node.logicalSize !== undefined) spec.logicalSize = node.logicalSize;
  if (node.min !== undefined) spec.min = node.min;
  if (node.max !== undefined) spec.max = node.max;
  if (node.minLength !== undefined) spec.minLength = node.minLength;
  if (node.maxLength !== undefined) spec.maxLength = node.maxLength;
  if (node.default !== undefined) spec.default = node.default;
  if (node.type === "enum" && Array.isArray(node.symbols)) spec.enum = node.symbols.slice();
  return spec;
}

function buildJsonValueFromSchema(schema, pathHint, context) {
  if (!schema || typeof schema !== "object") return undefined;
  const info = extractJsonTypeInfo(schema);
  if (info.type === "object") {
    const props = (schema.properties && typeof schema.properties === "object") ? schema.properties : {};
    const requiredKeys = Array.isArray(schema.required) ? schema.required.slice() : [];
    const optionalKeys = Object.keys(props).filter((key) => !requiredKeys.includes(key));
    const maxOptional = 2;
    const selectedKeys = [...requiredKeys, ...optionalKeys.slice(0, maxOptional)];
    const sample = {};
    selectedKeys.forEach((key) => {
      const childSchema = props[key];
      if (!childSchema) return;
      const childPath = pathHint ? `${pathHint}.${key}` : key;
      const value = buildSampleFromSchema({ schema: childSchema, kind: "json", path: childPath }, context);
      if (value !== undefined) sample[key] = value;
    });

    if (Object.keys(sample).length === 0) {
      const patternProps = schema.patternProperties;
      if (patternProps && typeof patternProps === "object") {
        const patternKey = Object.keys(patternProps)[0];
        if (patternKey) {
          const patternSchema = patternProps[patternKey];
          const childPath = pathHint ? `${pathHint}.*` : "value";
          const value = buildSampleFromSchema({ schema: patternSchema, kind: "json", path: childPath }, context);
          if (value !== undefined) {
            const keyName = sanitizePatternKey(patternKey);
            sample[keyName] = value;
          }
        }
      } else if (schema.additionalProperties && typeof schema.additionalProperties === "object") {
        const value = buildSampleFromSchema({ schema: schema.additionalProperties, kind: "json", path: pathHint ? `${pathHint}.*` : "value" }, context);
        if (value !== undefined) {
          sample.sample_key = value;
        }
      }
    }

    return sample;
  }

  if (info.type === "array") {
    let items = schema.items;
    if (Array.isArray(items)) items = items[0];
    if (!items || typeof items !== "object") return [];
    const value = buildSampleFromSchema({ schema: items, kind: "json", path: `${pathHint}[]` }, context);
    if (value === undefined) return [];
    return [value];
  }

  const spec = jsonSchemaToSpec(schema, pathHint);
  if (!spec) return undefined;
  const value = prefillValue(spec, context);
  if (value === undefined) return undefined;
  try { return coerceBySpec(value, spec); } catch { return value; }
}

function jsonSchemaToSpec(schema, pathHint) {
  if (!schema) return null;
  const info = extractJsonTypeInfo(schema);
  const spec = {
    path: pathHint,
    name: pathHint,
    type: info.type || "string",
    required: true,
    nullable: false,
  };
  if (Array.isArray(schema.enum)) spec.enum = schema.enum.slice();
  if (schema.default !== undefined) spec.default = schema.default;
  if (schema.format !== undefined) spec.format = schema.format;
  if (schema.pattern !== undefined) spec.pattern = schema.pattern;
  if (schema.minimum !== undefined) spec.minimum = schema.minimum;
  if (schema.maximum !== undefined) spec.maximum = schema.maximum;
  if (schema.exclusiveMinimum !== undefined) spec.exclusiveMinimum = schema.exclusiveMinimum;
  if (schema.exclusiveMaximum !== undefined) spec.exclusiveMaximum = schema.exclusiveMaximum;
  if (schema.multipleOf !== undefined) spec.multipleOf = schema.multipleOf;
  if (schema.minLength !== undefined) spec.minLength = schema.minLength;
  if (schema.maxLength !== undefined) spec.maxLength = schema.maxLength;
  if (schema.logicalType !== undefined) spec.logicalType = schema.logicalType;
  return spec;
}

function extractJsonTypeInfo(schema) {
  let type = schema && schema.type;
  if (Array.isArray(type)) {
    const flattened = type.map((branch) => {
      if (typeof branch === "string") return branch;
      if (branch && typeof branch === "object" && typeof branch.type === "string") return branch.type;
      return branch;
    });
    const nonNull = flattened.find((branch) => branch && branch !== "null");
    type = nonNull || flattened[0];
  } else if (type && typeof type === "object" && typeof type.type === "string") {
    type = type.type;
  }
  if (!type) type = "string";
  return { type };
}

function sanitizePatternKey(pattern) {
  if (typeof pattern !== "string" || pattern === "") return "sample_key";
  if (pattern === "^.*$") return "sample_key";
  const trimmed = pattern.replace(/^[\^]+/, "").replace(/[\$]+$/, "");
  return trimmed || "sample_key";
}

function looksLikeJsonStructure(value) {
  if (typeof value !== "string") return false;
  const trimmed = value.trim();
  if (!trimmed) return false;
  return (trimmed.startsWith("{") && trimmed.endsWith("}")) || (trimmed.startsWith("[") && trimmed.endsWith("]"));
}

// ---------- Per-field validation (on blur/change) ----------
function attachPerFieldValidation() {
  const inputs = queryAllTreePane("[data-path]");
  const specByPath = {};
  (CURRENT.fields || []).forEach(f => { specByPath[f.path || f.name] = f; });
  const controlsByPath = groupControlsByPath();

  const lastErrorByPath = new Map();

  const invalidControls = () => {
    return queryAllTreePane("[data-path].invalid");
  };

  const refreshStatus = (preferredPath) => {
    const invalid = invalidControls();
    if (lastErrorByPath.size > 0) {
      const priorityPaths = [];
      if (preferredPath && lastErrorByPath.has(preferredPath)) {
        priorityPaths.push(preferredPath);
      }
      for (const el of invalid) {
        const path = el?.dataset?.path;
        if (path && lastErrorByPath.has(path) && !priorityPaths.includes(path)) {
          priorityPaths.push(path);
        }
      }
      if (priorityPaths.length === 0) {
        priorityPaths.push(...lastErrorByPath.keys());
      }
      for (const path of priorityPaths) {
        const message = lastErrorByPath.get(path);
        if (message) {
          setStatus(message, "err");
          return;
        }
      }
      if (!statusMsg.classList.contains("err")) {
        setStatus("Please correct the highlighted fields.", "err");
      }
      return;
    }

    if (invalid.length === 0) {
      if (statusMsg.classList.contains("err")) {
        showReadyStatus();
      }
      return;
    }

    const fallback = invalid.find(el => el?.dataset?.path && lastErrorByPath.has(el.dataset.path));
    if (fallback) {
      const msg = lastErrorByPath.get(fallback.dataset.path);
      if (msg) {
        setStatus(msg, "err");
        return;
      }
    }

    if (!statusMsg.classList.contains("err")) {
      setStatus("Please correct the highlighted fields.", "err");
    }
  };

  const validateAndReport = (el) => {
    const path = el.dataset.path;
    const spec = specByPath[path];
    const controls = controlsByPath.get(path) || [el];
    if (hasNullAncestor(path)) {
      controls.forEach((ctrl) => {
        if (ctrl && ctrl.classList && typeof ctrl.classList.remove === "function") {
          ctrl.classList.remove("invalid");
        }
      });
      lastErrorByPath.delete(path);
      return true;
    }
    const value = valueFromControlGroup(controls);

    const validation = validateValueAgainstSpec(value, spec) || {};
    const ok = validation.ok === true;
    const message = validation.msg;
    controls.forEach(ctrl => {
      if (ctrl && ctrl.classList && typeof ctrl.classList.toggle === "function") {
        ctrl.classList.toggle("invalid", !ok);
      }
    });
    if (!ok) {
      const errorMessage = message || `“${spec?.name ?? path ?? "field"}” is invalid.`;
      lastErrorByPath.set(path, errorMessage);
      setStatus(errorMessage, "err");
      // bring focus back after a tick so status is visible
      setTimeout(() => { el.focus(); el.select && el.select(); }, 0);
    } else {
      lastErrorByPath.delete(path);
      refreshStatus();
      refreshRecordSnapshotsForPath(path, { controlsByPath });
      refreshKafkaPreview();
    }
    return ok;
  };

  inputs.forEach(el => {
    el.addEventListener("blur", () => validateAndReport(el));
    el.addEventListener("change", () => validateAndReport(el));
    el.addEventListener("input", () => { el.classList.remove("invalid"); }); // clear red while typing
    el.addEventListener("focus", () => {
      const path = el.dataset.path;
      if (lastErrorByPath.has(path)) {
        refreshStatus(path);
      }
    });
  });

  // Hook export button to block on any invalid fields
  if (primaryActionButton) {
    primaryActionButton.addEventListener("click", (e) => {
      const allInputs = queryAllTreePane("[data-path]");
      let allOk = true;
      for (const el of allInputs) {
        const ok = validateAndReport(el);
        if (!ok) { allOk = false; break; }
      }
      if (!allOk) {
        e.preventDefault();
        e.stopImmediatePropagation();
      }
    }, { capture: true });
  }
}

function parseIntegerLiteral(value) {
  if (typeof value !== "string") {
    return null;
  }
  const literal = value.trim();
  if (!literal) {
    return null;
  }
  if (!RX_SIGNED_INTEGER.test(literal)) {
    return null;
  }
  try {
    const bigIntValue = BigInt(literal);
    const fitsInNumber = bigIntValue >= BIGINT_MIN_SAFE && bigIntValue <= BIGINT_MAX_SAFE;
    return {
      bigIntValue,
      fitsInNumber,
    };
  } catch {
    return null;
  }
}

function parseIntegerLikeToBigInt(value) {
  if (value === null || value === undefined) {
    return null;
  }
  if (typeof value === "bigint") {
    return value;
  }
  if (typeof value === "number") {
    if (!Number.isFinite(value) || !Number.isInteger(value)) {
      return null;
    }
    return BigInt(value);
  }
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (!trimmed) {
      return null;
    }
    if (!RX_SIGNED_INTEGER.test(trimmed)) {
      return null;
    }
    try {
      return BigInt(trimmed);
    } catch {
      return null;
    }
  }
  return null;
}

function buildAvroRangeMessage(name, avroType, min, max) {
  const typeLabel = avroType ? `Avro '${avroType}'` : "Avro";
  const hasMin = min !== undefined && min !== null && String(min) !== "";
  const hasMax = max !== undefined && max !== null && String(max) !== "";
  const minLabel = hasMin ? String(min) : null;
  const maxLabel = hasMax ? String(max) : null;

  if (hasMin && hasMax) {
    return `“${name}” must be between ${minLabel} and ${maxLabel} (${typeLabel}).`;
  }
  if (hasMin) {
    return `“${name}” must be ≥ ${minLabel} (${typeLabel}).`;
  }
  if (hasMax) {
    return `“${name}” must be ≤ ${maxLabel} (${typeLabel}).`;
  }
  return `“${name}” must be ${typeLabel}.`;
}

// Core single-field validation
function validateValueAgainstSpec(raw, spec) {
  // Normalize aliases early
  let t = (spec?.type ? String(spec.type).toLowerCase() : "");
  if (t === "list") t = "array";
  if (t === "dictionary" || t === "dict") t = "map";

  const name = spec?.name ?? "field";
  let s = (raw ?? "").toString();
  let trimmed = s.trim();
  const allowNull = (spec?.nullable === true) || t === "null";
  const isNull = isNullLiteral(s);
  const fmt = (spec?.format || "").toLowerCase();
  const logicalType = (spec?.logicalType || "").toLowerCase();
  const baseType = t;
  const decimalMeta = decimalMetadata(spec);
  const treatAsBinaryDecimal = baseType === "bytes" || baseType === "fixed";
  if (decimalMeta && !treatAsBinaryDecimal) {
    t = "decimal";
  }
  const logicalDurationHint = logicalDurationByteLength(spec, logicalType);
  const defaultPatternInfo = (!spec?.pattern) ? resolveDefaultRegexInfo(spec, t, fmt, logicalType) : null;
  if (defaultPatternInfo && regexSourceEquals(defaultPatternInfo.regex, RX_HEX_SPACED)) {
    const normalized = normalizeHexInput(s);
    if (normalized !== s) {
      s = normalized;
      trimmed = normalized.trim();
    }
  }
  const multipleOf = num(spec?.multipleOf);

  // Required
  if (spec?.required && trimmed === "") {
    return { ok: false, msg: `“${name}” is required.` };
  }

  if (spec && Object.prototype.hasOwnProperty.call(spec, "const")) {
    const constValue = spec.const;
    const formattedConst = formatValueForSpec(constValue, spec);
    const expectedString = formattedConst !== undefined
      ? String(formattedConst)
      : (constValue === null ? "" : String(constValue));

    if (constValue === null) {
      if (trimmed === "" || isNullLiteral(s)) {
        return { ok: true };
      }
      return { ok: false, msg: `“${name}” must be null.` };
    }

    if (typeof constValue === "boolean") {
      const normalizedInput = trimmed.toLowerCase();
      if (normalizedInput === String(constValue)) {
        return { ok: true };
      }
      return { ok: false, msg: `“${name}” must equal “${String(constValue)}”.` };
    }

    if (typeof constValue === "object") {
      try {
        const parsedInput = JSON.parse(s);
        if (JSON.stringify(parsedInput) === JSON.stringify(constValue)) {
          return { ok: true };
        }
      } catch {
        // Fall back to string comparison
      }
    }

    if (s === expectedString || trimmed === expectedString) {
      return { ok: true };
    }
    if (typeof constValue === "string" && trimmed === constValue) {
      return { ok: true };
    }

    const expectation = expectedString === "" ? "be empty" : `equal “${expectedString}”`;
    return { ok: false, msg: `“${name}” must ${expectation}.` };
  }

  if (allowNull && trimmed === "") {
    return { ok: true };
  }

  if (t === "null") {
    return isNull
      ? { ok: true }
      : { ok: false, msg: `“${name}” must be null.` };
  }

  if (allowNull && isNull) {
    return { ok: true };
  }

  // JSON Schema exact length if minLength == maxLength
  const minL = num(spec?.minLength);
  const maxL = num(spec?.maxLength);
  if (minL !== undefined && maxL !== undefined && minL === maxL && t === "string") {
    if (s.length !== minL) return { ok: false, msg: `“${name}” must be exactly ${minL} characters.` };
  }

  // Enum
  if (Array.isArray(spec?.enum) && spec.enum.length > 0) {
    if (!spec.enum.includes(s)) {
      return { ok: false, msg: `“${name}” must be one of: ${spec.enum.join(", ")}.` };
    }
    return { ok: true };
  }

  if (t === "fixed" && typeof spec?.size === "number") {
    const need = Number(spec.size);
    if (regexSourceEquals(defaultPatternInfo?.regex, RX_HEX_SPACED)) {
      const normalized = normalizeHexInput(s);
      const byteLen = hexStringByteLength(normalized);
      if (trimmed === "" || byteLen === null || byteLen !== need) {
        const desc = defaultPatternInfo.description || "a spaced hexadecimal string";
        return { ok: false, msg: `“${name}” must be ${desc} representing exactly ${need} bytes.` };
      }
      s = normalized;
      trimmed = normalized.trim();
    } else if (regexSourceEquals(defaultPatternInfo?.regex, RX_BASE64)) {
      const decodedLen = base64DecodedLength(trimmed);
      if (trimmed === "" || decodedLen === null || decodedLen !== need) {
        const desc = defaultPatternInfo.description || "a base64-encoded string";
        return { ok: false, msg: `“${name}” must be ${desc} representing exactly ${need} bytes.` };
      }
    } else if (s.length !== need) {
      return { ok: false, msg: `“${name}” must be exactly ${need} characters (Avro fixed).` };
    }
  }

  // Numeric bounds (support JSON min/max and shorthand)
  const minNum = (spec?.minimum ?? spec?.min);
  const maxNum = (spec?.maximum ?? spec?.max);
  const exclusiveMin = spec?.exclusiveMinimum;
  const exclusiveMax = spec?.exclusiveMaximum;

  switch (t) {
    case "integer":
    case "int":
    case "long": {
      const avroType = (spec?.avroType ? String(spec.avroType).toLowerCase() : "");
      const fallbackExpected = avroType === "int"
        ? "an Avro int"
        : avroType === "long"
          ? "an Avro long"
          : "an integer";
      const expected = defaultPatternInfo?.description || fallbackExpected;
      const avroRangeMessageText = () => {
        if (avroType === "int" || avroType === "long") {
          const rangeMin = spec?.avroMin ?? minNum;
          const rangeMax = spec?.avroMax ?? maxNum;
          return buildAvroRangeMessage(name, avroType, rangeMin, rangeMax);
        }
        return null;
      };

      if (trimmed === "") {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }

      if (defaultPatternInfo) {
        if (!matchesDefaultPattern(defaultPatternInfo, s, trimmed)) {
          return { ok: false, msg: `“${name}” must be ${expected}.` };
        }
      }

      const parsedInteger = parseIntegerLiteral(trimmed);
      if (!parsedInteger) {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }

      const { bigIntValue, fitsInNumber } = parsedInteger;
      const useBigInt = avroType === "long" || !fitsInNumber;
      const numberValue = fitsInNumber ? Number(bigIntValue) : Number.parseFloat(trimmed);

      if (!useBigInt) {
        if (!Number.isFinite(numberValue) || !Number.isInteger(numberValue)) {
          return { ok: false, msg: `“${name}” must be ${expected}.` };
        }
      }

      if (multipleOf !== undefined && multipleOf !== null) {
        if (useBigInt) {
          const multipleBig = parseIntegerLikeToBigInt(multipleOf);
          if (multipleBig && multipleBig !== 0n) {
            if (bigIntValue % multipleBig !== 0n) {
              return { ok: false, msg: `“${name}” must be a multiple of ${multipleOf}.` };
            }
          } else {
            if (!Number.isFinite(numberValue) || !isMultipleWithinTolerance(numberValue, multipleOf)) {
              return { ok: false, msg: `“${name}” must be a multiple of ${multipleOf}.` };
            }
          }
        } else if (!isMultipleWithinTolerance(numberValue, multipleOf)) {
          return { ok: false, msg: `“${name}” must be a multiple of ${multipleOf}.` };
        }
      }

      if (!useBigInt) {
        if (minNum !== undefined) {
          const minValue = Number(minNum);
          if (Number.isFinite(minValue) && numberValue < minValue) {
            const rangeMsg = avroRangeMessageText();
            return { ok: false, msg: rangeMsg || `“${name}” must be ≥ ${minNum}.` };
          }
        }
        if (maxNum !== undefined) {
          const maxValue = Number(maxNum);
          if (Number.isFinite(maxValue) && numberValue > maxValue) {
            const rangeMsg = avroRangeMessageText();
            return { ok: false, msg: rangeMsg || `“${name}” must be ≤ ${maxNum}.` };
          }
        }
        if (exclusiveMin !== undefined) {
          const exclusiveMinValue = Number(exclusiveMin);
          if (Number.isFinite(exclusiveMinValue) && numberValue <= exclusiveMinValue) {
            return { ok: false, msg: `“${name}” must be > ${exclusiveMin}.` };
          }
        }
        if (exclusiveMax !== undefined) {
          const exclusiveMaxValue = Number(exclusiveMax);
          if (Number.isFinite(exclusiveMaxValue) && numberValue >= exclusiveMaxValue) {
            return { ok: false, msg: `“${name}” must be < ${exclusiveMax}.` };
          }
        }
      } else {
        if (minNum !== undefined) {
          const minBig = parseIntegerLikeToBigInt(minNum);
          if (minBig !== null && bigIntValue < minBig) {
            const rangeMsg = avroRangeMessageText();
            return { ok: false, msg: rangeMsg || `“${name}” must be ≥ ${minNum}.` };
          }
        }
        if (maxNum !== undefined) {
          const maxBig = parseIntegerLikeToBigInt(maxNum);
          if (maxBig !== null && bigIntValue > maxBig) {
            const rangeMsg = avroRangeMessageText();
            return { ok: false, msg: rangeMsg || `“${name}” must be ≤ ${maxNum}.` };
          }
        }
        if (exclusiveMin !== undefined) {
          const exclusiveMinBig = parseIntegerLikeToBigInt(exclusiveMin);
          if (exclusiveMinBig !== null && bigIntValue <= exclusiveMinBig) {
            return { ok: false, msg: `“${name}” must be > ${exclusiveMin}.` };
          }
        }
        if (exclusiveMax !== undefined) {
          const exclusiveMaxBig = parseIntegerLikeToBigInt(exclusiveMax);
          if (exclusiveMaxBig !== null && bigIntValue >= exclusiveMaxBig) {
            return { ok: false, msg: `“${name}” must be < ${exclusiveMax}.` };
          }
        }
      }

      if (avroType === "int" || avroType === "long") {
        const avroMin = spec?.avroMin ?? null;
        const avroMax = spec?.avroMax ?? null;
        const avroMinBig = parseIntegerLikeToBigInt(avroMin);
        if (avroMinBig !== null && bigIntValue < avroMinBig) {
          return { ok: false, msg: buildAvroRangeMessage(name, avroType, avroMin, avroMax) };
        }
        const avroMaxBig = parseIntegerLikeToBigInt(avroMax);
        if (avroMaxBig !== null && bigIntValue > avroMaxBig) {
          return { ok: false, msg: buildAvroRangeMessage(name, avroType, avroMin, avroMax) };
        }
      }

      return { ok: true };
    }
    case "number":
    case "float":
    case "double": {
      const expected = defaultPatternInfo?.description || "a number";
      if (trimmed === "") {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }
      if (defaultPatternInfo) {
        if (!matchesDefaultPattern(defaultPatternInfo, s, trimmed)) {
          return { ok: false, msg: `“${name}” must be ${expected}.` };
        }
      } else {
        const numeric = Number(trimmed);
        if (!Number.isFinite(numeric)) {
          return { ok: false, msg: `“${name}” must be ${expected}.` };
        }
      }
      const n = Number(trimmed);
      if (!Number.isFinite(n)) {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }
      if (multipleOf !== undefined && multipleOf !== null) {
        if (!isMultipleWithinTolerance(n, multipleOf)) {
          return { ok: false, msg: `“${name}” must be a multiple of ${multipleOf}.` };
        }
      }
      if (minNum !== undefined && n < Number(minNum)) return { ok: false, msg: `“${name}” must be ≥ ${minNum}.` };
      if (maxNum !== undefined && n > Number(maxNum)) return { ok: false, msg: `“${name}” must be ≤ ${maxNum}.` };
      if (exclusiveMin !== undefined && n <= Number(exclusiveMin)) return { ok: false, msg: `“${name}” must be > ${exclusiveMin}.` };
      if (exclusiveMax !== undefined && n >= Number(exclusiveMax)) return { ok: false, msg: `“${name}” must be < ${exclusiveMax}.` };
      return { ok: true };
    }
    case "decimal": {
      const expected = decimalExpectation(decimalMeta);
      if (trimmed === "") {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }
      if (defaultPatternInfo) {
        if (!matchesDefaultPattern(defaultPatternInfo, s, trimmed)) {
          return { ok: false, msg: `“${name}” must be ${expected}.` };
        }
      }
      const normalized = normalizeDecimalInput(trimmed, decimalMeta);
      if (!normalized) {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }
      const n = normalized.numeric;
      if (!Number.isFinite(n)) {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }
      if (multipleOf !== undefined && multipleOf !== null) {
        if (!isMultipleWithinTolerance(n, multipleOf)) {
          return { ok: false, msg: `“${name}” must be a multiple of ${multipleOf}.` };
        }
      }
      if (minNum !== undefined && n < Number(minNum)) return { ok: false, msg: `“${name}” must be ≥ ${minNum}.` };
      if (maxNum !== undefined && n > Number(maxNum)) return { ok: false, msg: `“${name}” must be ≤ ${maxNum}.` };
      if (exclusiveMin !== undefined && n <= Number(exclusiveMin)) return { ok: false, msg: `“${name}” must be > ${exclusiveMin}.` };
      if (exclusiveMax !== undefined && n >= Number(exclusiveMax)) return { ok: false, msg: `“${name}” must be < ${exclusiveMax}.` };
      return { ok: true };
    }
    case "bytes": {
      if (trimmed === "") {
        return { ok: true };
      }
      const expected = defaultPatternInfo?.description || "a spaced hexadecimal string";
      const normalized = normalizeHexInput(s);
      const byteLen = hexStringByteLength(normalized);
      if (byteLen === null || normalized === "") {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }
      s = normalized;
      trimmed = normalized.trim();
      const minBytes = num(spec?.minLength);
      const maxBytes = num(spec?.maxLength);
      if (minBytes !== undefined && byteLen < Number(minBytes)) {
        return { ok: false, msg: `“${name}” must contain at least ${minBytes} bytes.` };
      }
      if (maxBytes !== undefined && byteLen > Number(maxBytes)) {
        return { ok: false, msg: `“${name}” must contain at most ${maxBytes} bytes.` };
      }
      if (Number.isFinite(logicalDurationHint) && byteLen !== Number(logicalDurationHint)) {
        return { ok: false, msg: `“${name}” must contain exactly ${logicalDurationHint} bytes.` };
      }
      return { ok: true };
    }
    case "boolean": {
      const expected = defaultPatternInfo?.description || "true or false";
      if (trimmed === "") {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }
      if (defaultPatternInfo) {
        if (!matchesDefaultPattern(defaultPatternInfo, s, trimmed)) {
          return { ok: false, msg: `“${name}” must be ${expected}.` };
        }
      } else {
        const v = trimmed.toLowerCase();
        if (!["true", "false"].includes(v)) return { ok: false, msg: `“${name}” must be true or false.` };
      }
      return { ok: true };
    }
    case "array": {
      if (s === "") return { ok: true };  // allow empty unless required
      try { const arr = JSON.parse(s); if (!Array.isArray(arr)) throw 0; }
      catch { return { ok: false, msg: `“${name}” must be a JSON array, e.g. []` }; }
      return { ok: true };
    }
    case "map":
    case "object": {
      if (s === "") return { ok: true };
      try {
        const obj = JSON.parse(s);
        if (obj === null || Array.isArray(obj) || typeof obj !== "object") throw 0;
      } catch { return { ok: false, msg: `“${name}” must be a JSON object, e.g. {}` }; }
      return { ok: true };
    }
    default: {
      // string-like with length/format/pattern checks
      const minL = spec?.minLength;
      const maxL = spec?.maxLength;
      if (minL !== undefined && s.length < Number(minL)) return { ok: false, msg: `“${name}” length must be ≥ ${minL}.` };
      if (maxL !== undefined && s.length > Number(maxL)) return { ok: false, msg: `“${name}” length must be ≤ ${maxL}.` };

      if (spec?.pattern) {
        try {
          const re = new RegExp(spec.pattern);
          if (!re.test(s)) return { ok: false, msg: `“${name}” does not match pattern ${spec.pattern}.` };
        } catch {
          console.warn("Unusable regex pattern for", name, spec.pattern);
        }
      } else if (defaultPatternInfo) {
        if (trimmed === "" || !matchesDefaultPattern(defaultPatternInfo, s, trimmed)) {
          return { ok: false, msg: `“${name}” must be ${defaultPatternInfo.description}.` };
        }
      }

      if (fmt === "email") {
        const ok = RX_EMAIL.test(trimmed);
        if (!ok) return { ok: false, msg: `“${name}” must be a valid email address.` };
      }
      if (fmt === "uri" || fmt === "url") {
        try { new URL(trimmed); } catch { return { ok: false, msg: `“${name}” must be a valid URL.` }; }
      }
      const needsTemporalValidation = (
        fmt === "date" || fmt === "date-time" || fmt === "datetime" ||
        logicalType === "timestamp-millis" || logicalType === "timestamp-micros" ||
        logicalType === "timestamp-nanos" || logicalType === "local-timestamp-millis" ||
        logicalType === "local-timestamp-micros" || logicalType === "local-timestamp-nanos"
      );
      if (!defaultPatternInfo && needsTemporalValidation) {
        const d = Date.parse(trimmed);
        if (Number.isNaN(d)) return { ok: false, msg: `“${name}” must be a valid date/time.` };
      }

      if (t === "uuid" || fmt === "uuid" || logicalType === "uuid") {
        if (!RX_UUID.test(trimmed)) return { ok: false, msg: `“${name}” must be a valid UUID.` };
      }

      return { ok: true };
    }
  }
}

function validateMergedFormInputs() {
  const specByPath = buildSpecByPath();

  const controlsByPath = groupControlsByPath();
  for (const [path, controls] of controlsByPath.entries()) {
    if (hasNullAncestor(path)) {
      continue;
    }
    const spec = specByPath[path] || null;
    const value = valueFromControlGroup(controls);
    const validation = validateValueAgainstSpec(value, spec) || {};
    const ok = validation.ok === true;
    if (!ok) {
      const message = validation.msg || `“${spec?.name ?? path ?? "field"}” is invalid.`;
      return { ok: false, message, path, controls };
    }
  }

  return { ok: true };
}

function enforceFormValidity() {
  const validation = validateMergedFormInputs();
  if (validation.ok) {
    return { ok: true };
  }

  const message = validation.message || "Please correct the highlighted fields.";
  setStatus(message, "err");

  const controls = Array.isArray(validation.controls)
    ? validation.controls
    : (validation.controls ? [validation.controls] : []);

  controls.forEach((ctrl) => {
    if (ctrl && ctrl.classList) {
      ctrl.classList.add("invalid");
    }
  });

  const first = controls[0];
  if (first) {
    setTimeout(() => {
      first.focus();
      if (typeof first.select === "function") {
        first.select();
      }
    }, 0);
  }

  return { ok: false, validation };
}

// ---------- Build instance (type-safe) ----------
function buildInstanceFromForm() {
  const controlsByPath = groupControlsByPath();
  const specByPath = buildSpecByPath();
  const flatRaw = {};
  controlsByPath.forEach((controls, key) => {
    if (hasNullAncestor(key)) return;
    flatRaw[key] = valueFromControlGroup(controls);
  });

  (CURRENT.fields || []).forEach(f => {
    const key = fieldPathKey(f);
    if (!key || hasNullAncestor(key)) return;
    if (!Object.prototype.hasOwnProperty.call(flatRaw, key)) {
      if (isAvroRecordPlaceholderSpec(f)) {
        return;
      }
      flatRaw[key] = "";
    }
  });

  const flatCoerced = {};
  const coercionErrors = [];
  Object.entries(flatRaw).forEach(([path, raw]) => {
    const spec = specByPath[path];
    try {
      flatCoerced[path] = coerceBySpec(raw, spec);
    } catch (err) {
      const info = err && err.coercion;
      coercionErrors.push({
        path: (info && info.path) || path,
        message: (info && info.message) || (err && err.message) || "Invalid value.",
      });
    }
  });

  if (coercionErrors.length > 0) {
    const top = coercionErrors[0];
    const error = new Error(top.message);
    error.coercionErrors = coercionErrors;
    throw error;
  }

  return expandFlat(flatCoerced);
}

function coerceBySpec(raw, spec) {
  let t = (spec && spec.type ? String(spec.type).toLowerCase() : "");
  if (Array.isArray(spec?.enum) && spec.enum.length > 0) return String(raw);

  if (spec && Object.prototype.hasOwnProperty.call(spec, "const")) {
    return spec.const;
  }

  // normalize aliases
  if (t === "list") t = "array";
  if (t === "dictionary" || t === "dict") t = "map";

  const s = String(raw ?? "").trim();
  const logicalType = (spec?.logicalType || "").toLowerCase();
  const baseType = t;
  const decimalMeta = decimalMetadata(spec);
  const treatAsBinaryDecimal = baseType === "bytes" || baseType === "fixed";
  if (decimalMeta && !treatAsBinaryDecimal) {
    t = "decimal";
  }
  const allowNull = (spec?.nullable === true) || t === "null";
  const fieldLabel = spec?.name ?? "field";
  const logicalDurationHint = logicalDurationByteLength(spec, logicalType);
  const raiseCoercionError = (message) => {
    const err = new Error(message);
    err.coercion = {
      path: spec?.path || spec?.name || "",
      message,
    };
    throw err;
  };

  if (allowNull && (s === "" || isNullLiteral(s))) {
    return null;
  }

  if (t === "null") {
    return null;
  }

  switch (t) {
    case "integer":
    case "int":
    case "long": {
      if (s === "") {
        return 0;
      }

      const parsed = parseIntegerLiteral(s);
      const avroType = (spec?.avroType ? String(spec.avroType).toLowerCase() : "");
      const fallbackExpected = avroType === "int"
        ? "an Avro int"
        : avroType === "long"
          ? "an Avro long"
          : "an integer";
      const expectedMessage = `“${fieldLabel}” must be ${fallbackExpected}.`;

      if (!parsed) {
        raiseCoercionError(expectedMessage);
      }

      const { bigIntValue, fitsInNumber } = parsed;
      const useBigInt = avroType === "long" || !fitsInNumber;
      const minNum = spec?.minimum ?? spec?.min;
      const maxNum = spec?.maximum ?? spec?.max;
      const avroMin = spec?.avroMin ?? null;
      const avroMax = spec?.avroMax ?? null;
      const multipleOf = spec?.multipleOf;

      const rangeMessage = (() => {
        if (avroType === "int" || avroType === "long") {
          return buildAvroRangeMessage(fieldLabel, avroType, avroMin ?? minNum, avroMax ?? maxNum);
        }
        if (minNum !== undefined && maxNum !== undefined) {
          return `“${fieldLabel}” must be between ${minNum} and ${maxNum}.`;
        }
        if (minNum !== undefined) {
          return `“${fieldLabel}” must be ≥ ${minNum}.`;
        }
        if (maxNum !== undefined) {
          return `“${fieldLabel}” must be ≤ ${maxNum}.`;
        }
        return expectedMessage;
      })();

      const enforceMultipleOf = (numericValue, bigValue) => {
        if (multipleOf === undefined || multipleOf === null) {
          return;
        }
        if (useBigInt) {
          const multipleBig = parseIntegerLikeToBigInt(multipleOf);
          if (multipleBig && multipleBig !== 0n) {
            if (bigValue % multipleBig !== 0n) {
              raiseCoercionError(`“${fieldLabel}” must be a multiple of ${multipleOf}.`);
            }
            return;
          }
        }
        if (numericValue === null || !Number.isFinite(numericValue)) {
          raiseCoercionError(`“${fieldLabel}” must be a multiple of ${multipleOf}.`);
        }
        if (!isMultipleWithinTolerance(numericValue, multipleOf)) {
          raiseCoercionError(`“${fieldLabel}” must be a multiple of ${multipleOf}.`);
        }
      };

      if (!useBigInt) {
        const numeric = Number(bigIntValue);
        if (!Number.isFinite(numeric) || !Number.isInteger(numeric)) {
          raiseCoercionError(expectedMessage);
        }

        if (minNum !== undefined) {
          const minValue = Number(minNum);
          if (Number.isFinite(minValue) && numeric < minValue) {
            raiseCoercionError(rangeMessage);
          }
        }
        if (maxNum !== undefined) {
          const maxValue = Number(maxNum);
          if (Number.isFinite(maxValue) && numeric > maxValue) {
            raiseCoercionError(rangeMessage);
          }
        }

        enforceMultipleOf(numeric, bigIntValue);
        return numeric;
      }

      const bigMin = parseIntegerLikeToBigInt(avroMin ?? minNum);
      if (bigMin !== null && bigIntValue < bigMin) {
        raiseCoercionError(rangeMessage);
      }
      const bigMax = parseIntegerLikeToBigInt(avroMax ?? maxNum);
      if (bigMax !== null && bigIntValue > bigMax) {
        raiseCoercionError(rangeMessage);
      }

      const numeric = Number(bigIntValue);
      enforceMultipleOf(Number.isFinite(numeric) ? numeric : null, bigIntValue);
      return numeric;
    }
    case "number":
    case "float":
    case "double": {
      const n = Number(s);
      return Number.isFinite(n) ? n : 0.0;
    }
    case "decimal": {
      const normalized = normalizeDecimalInput(s, decimalMeta);
      if (!normalized) {
        const name = spec?.name ?? "field";
        raiseCoercionError(`“${name}” must be ${decimalExpectation(decimalMeta)}.`);
      }
      return normalized.normalized;
    }
    case "boolean":
      if (typeof raw === "boolean") return raw;
      return s.toLowerCase() === "true";

    case "bytes": {
      if (s === "") {
        if (Number.isFinite(logicalDurationHint) && logicalDurationHint > 0) {
          return Array.from({ length: Math.trunc(logicalDurationHint) }, () => 0);
        }
        return [];
      }
      let parsed;
      try {
        parsed = hexStringToBytes(s);
      } catch {
        raiseCoercionError(`“${fieldLabel}” must be a spaced hexadecimal string.`);
      }
      if (Number.isFinite(logicalDurationHint) && parsed.length !== Math.trunc(logicalDurationHint)) {
        raiseCoercionError(`“${fieldLabel}” must contain exactly ${Math.trunc(logicalDurationHint)} bytes.`);
      }
      return parsed;
    }

    case "fixed": {
      const size = num(spec?.size);
      const fixedSize = Number.isFinite(size) ? Math.trunc(size) : undefined;
      if (s === "") {
        if (Number.isFinite(fixedSize) && fixedSize > 0) {
          return Array.from({ length: fixedSize }, () => 0);
        }
        return [];
      }
      let parsed;
      try {
        parsed = hexStringToBytes(s);
      } catch {
        raiseCoercionError(`“${fieldLabel}” must be a spaced hexadecimal string.`);
      }
      if (Number.isFinite(fixedSize) && parsed.length !== fixedSize) {
        raiseCoercionError(`“${fieldLabel}” must contain exactly ${fixedSize} bytes.`);
      }
      return parsed;
    }

    case "array": {
      if (s === "") return [];                // treat empty as empty array
      try { const v = JSON.parse(s); return Array.isArray(v) ? v : []; }
      catch { return []; }
    }
    case "map":
    case "object": {
      if (s === "") return {};                // treat empty as empty object/map
      try {
        const v = JSON.parse(s);
        return (v && typeof v === "object" && !Array.isArray(v)) ? v : {};
      } catch { return {}; }
    }
    default:
      return s || (spec?.name || "val");
  }
}

function expandFlat(map) {
  const root = {};
  Object.entries(map).forEach(([path, value]) => {
    const parts = splitPathSegments(path);
    let cur = root;
    for (let i = 0; i < parts.length; i++) {
      const p = parts[i];
      const last = (i === parts.length - 1);
      if (last) cur[p] = value;
      else { if (!(p in cur)) cur[p] = {}; cur = cur[p]; }
    }
  });
  return root;
}

// ---------- Regenerate ----------
if (btnRegenerate) {
  btnRegenerate.addEventListener("click", () => {
    if (!CURRENT.flattened_schema) {
      setStatus("Load a schema first.", "err");
      return;
    }

    CURRENT.seedBase = (CURRENT.seedBase + 1) >>> 0;
    renderMergedFormTree({ reason: "regenerate" });

    if (usesKafkaWorkflow) {
      refreshKafkaPreview();
    }

    setStatus("Values regenerated.", "ok");
  });
}

// ---------- Primary action ----------
if (primaryActionButton && usesLegacyExport) {
  primaryActionButton.addEventListener("click", async () => {
    if (!CURRENT.kind) { setStatus("Load a schema first.", "err"); return; }

    // Block action if any field invalid (safety; blur handlers already enforce)
    const inputs = queryAllTreePane("[data-path]");
    const specByPath = {};
    (CURRENT.fields || []).forEach(f => { specByPath[f.path || f.name] = f; });

    for (const el of inputs) {
      const path = el?.dataset?.path;
      if (path && hasNullAncestor(path)) {
        continue;
      }
      const { ok, msg } = validateValueAgainstSpec(el.value, specByPath[path]);
      if (!ok) {
        setStatus(msg, "err");
        el.classList.add("invalid");
        el.focus(); el.select && el.select();
        return;
      }
    }

    let instance;
    try {
      instance = buildInstanceFromForm();
    } catch (err) {
      if (err?.coercionErrors?.length) {
        const first = err.coercionErrors[0];
        setStatus(first.message, "err");
        const target = queryAllTreePane("[data-path]").find((el) => el.dataset.path === first.path);
        if (target) {
          target.classList.add("invalid");
          setTimeout(() => { target.focus(); target.select && target.select(); }, 0);
        }
        return;
      }
      console.error("Failed to build instance:", err);
      setStatus("Failed to prepare payload.", "err");
      return;
    }

    console.log("Export payload ->", { kind: CURRENT.kind, schema: CURRENT.flattened_schema, instance });

    try {
      const exportUrl = API_ENDPOINTS.export;
      const res = await fetch(exportUrl, {
        method: "POST",
        headers: {"Content-Type":"application/json"},
        body: JSON.stringify({
          kind: CURRENT.kind,
          flattened_schema: CURRENT.flattened_schema,
          instance
        })
      });

      if (!res.ok) {
        const data = await res.json().catch(() => ({}));
        setStatus(data.error || `Export failed (${res.status})`, "err");
        console.error("Export failed:", res.status, data);
        return;
      }

      const ctype = (res.headers.get("Content-Type") || "").toLowerCase();
      const blob = await res.blob();

      let filename;
      if (ctype.includes("application/zip")) {
        filename = "export_debug.zip";
        const errHdr = res.headers.get("X-Validation-Error");
        setStatus(errHdr
          ? `Validation failed — ${errHdr}. Downloaded debug ZIP (see error.txt).`
          : `Validation failed. Downloaded debug ZIP (see error.txt).`, "err");
      } else if (ctype.includes("application/avro")) {
        filename = "export.avro";
        setStatus("Avro export complete.", "ok");
      } else {
        filename = "export.json";
        setStatus("JSON export complete.", "ok");
      }

      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = filename;
      a.click();
      URL.revokeObjectURL(url);

    } catch (err) {
      const exportUrl = API_ENDPOINTS.export;
      setStatus(`Network error calling ${exportUrl}`, "err");
      console.error(`Network error calling ${exportUrl}:`, err);
    }
  });
}

// ---------- Send ----------
async function handleSendClick() {
  if (!API_ENDPOINTS.send) {
    setStatus("Send endpoint is unavailable.", "err");
    return;
  }

  if (!CURRENT.kind) {
    setStatus("Load a schema first.", "err");
    return;
  }

  const validity = enforceFormValidity();
  if (!validity.ok) {
    return;
  }

  const previewResult = refreshKafkaPreview();
  if (!previewResult.ok) {
    switch (previewResult.reason) {
      case "missing-subject":
        setStatus("Select a subject before sending a message.", "err");
        return;
      case "missing-session":
        setStatus("Connect to the Schema Registry before sending.", "err");
        return;
      case "invalid-partition":
        setStatus(previewResult.message || "Kafka partition must be a non-negative integer.", "err");
        return;
      case "coercion-error": {
        const firstError = Array.isArray(previewResult.coercionErrors) && previewResult.coercionErrors.length > 0
          ? previewResult.coercionErrors[0]
          : null;
        const message = firstError?.message || previewResult.message || "Failed to prepare message payload.";
        setStatus(message, "err");
        if (firstError?.path) {
          const target = queryAllTreePane("[data-path]").find((el) => el.dataset.path === firstError.path);
          if (target) {
            target.classList.add("invalid");
            setTimeout(() => {
              target.focus();
              if (typeof target.select === "function") {
                target.select();
              }
            }, 0);
          }
        }
        return;
      }
      case "build-error":
      case "serialization-error":
        setStatus(previewResult.message || "Failed to prepare message payload.", "err");
        return;
      case "missing-schema":
        setStatus("Load a schema first.", "err");
        return;
      default:
        if (previewResult.message) {
          setStatus(previewResult.message, "err");
        }
        return;
    }
  }

  const payload = previewResult.payload;
  if (!payload || typeof payload !== "object") {
    setStatus("Failed to prepare message payload.", "err");
    return;
  }

  if (isKafkaProducer) {
    const topicValue = payload.kafka && typeof payload.kafka.topic === "string"
      ? payload.kafka.topic.trim()
      : "";
    if (!topicValue) {
      setStatus("Select or enter a Kafka topic before sending.", "err");
      if (kafkaTopicInput) {
        kafkaTopicInput.focus();
      }
      return;
    }
  }

  try {
    if (btnSend) {
      btnSend.disabled = true;
    }
    setStatus("Sending message…", "info");

    const payloadForSend = buildPayloadForTransport(payload);
    const serializedPayload = stringifyJsonValue(payloadForSend);
    if (typeof serializedPayload !== "string" || serializedPayload.length === 0) {
      setStatus("Failed to prepare message payload.", "err");
      return;
    }

    const res = await fetch(API_ENDPOINTS.send, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: serializedPayload,
    });

    let data = null;
    try {
      data = await res.json();
    } catch (err) {
      console.error("Failed to parse send response JSON:", err);
    }

    if (!res.ok) {
      const message = data && typeof data === "object" && data.error
        ? data.error
        : `Producer send failed (${res.status}).`;
      setStatus(message, "err");
      return;
    }

    const statusLabel = data && typeof data === "object" && data.status ? data.status : "queued";
    const ackValue = data && typeof data === "object" ? data.ack : null;
    const transportDetails = data && typeof data === "object" ? data.transport : null;
    const ackMessages = buildAckMessages(ackValue);

    if (
      Array.isArray(ackMessages)
      && ackMessages.length === 0
      && transportDetails
      && typeof transportDetails === "object"
    ) {
      const extraMessages = [];
      const transportTopic = typeof transportDetails.topic === "string" ? transportDetails.topic.trim() : "";
      if (transportTopic) {
        extraMessages.push(`Kafka target topic “${transportTopic}”.`);
      }
      const transportPartition = Number.isInteger(transportDetails.partition)
        ? Math.trunc(transportDetails.partition)
        : null;
      if (transportPartition !== null) {
        extraMessages.push(`Kafka target partition ${transportPartition}.`);
      }
      if (extraMessages.length > 0) {
        ackMessages.push(...extraMessages);
      }
    }

    const kafkaAck = ackValue && typeof ackValue === "object" ? ackValue.kafka : null;
    const statusKind = assessKafkaAckStatus(kafkaAck);

    let suffix = "";
    if (Array.isArray(ackMessages) && ackMessages.length > 0) {
      suffix = ackMessages.join(" ");
    } else if (ackValue !== undefined && ackValue !== null) {
      let fallback = "";
      if (typeof ackValue === "string") {
        fallback = ackValue;
      } else {
        try {
          fallback = JSON.stringify(ackValue);
        } catch {
          fallback = String(ackValue);
        }
      }
      if (fallback) {
        suffix = `Ack: ${fallback}.`;
      }
    }

    const baseMessage = statusKind === "err"
      ? `Message ${statusLabel}, but delivery failed.`
      : `Message ${statusLabel}.`;
    const finalMessage = suffix ? `${baseMessage} ${suffix}`.trim() : baseMessage;
    setStatus(finalMessage, statusKind);
  } catch (err) {
    console.error("Failed to send message:", err);
    setStatus("Network error while sending message.", "err");
  } finally {
    if (btnSend) {
      btnSend.disabled = false;
    }
  }
}

if (appPropsFileInput) {
  appPropsFileInput.addEventListener("change", handleAppPropsFileSelectionChange);
}

if (btnAppPropsUse) {
  btnAppPropsUse.addEventListener("click", handleAppPropsUseClick);
}

if (appPropsMessageCheckbox) {
  appPropsMessageCheckbox.addEventListener("change", handleAppPropsMessageHeaderChange);
}

if (appPropsKafkaCheckbox) {
  appPropsKafkaCheckbox.addEventListener("change", handleAppPropsKafkaHeaderChange);
}

if (btnSend) {
  btnSend.disabled = true;
  btnSend.setAttribute("aria-disabled", "true");
  if (usesKafkaWorkflow) {
    btnSend.addEventListener("click", handleSendClick);
  }
}

if (isKafkaConsumer) {
  syncConsumerControls();
  if (btnSubscribe) {
    btnSubscribe.addEventListener("click", handleConsumerSubscribeClick);
  }
  if (btnNext) {
    btnNext.addEventListener("click", handleConsumerNextClick);
  }
  if (typeof window !== "undefined" && typeof window.addEventListener === "function") {
    window.addEventListener(CONSUMER_EVENT_NAMES.subscribe, handleConsumerSubscribeEvent);
    window.addEventListener(CONSUMER_EVENT_NAMES.unsubscribe, handleConsumerUnsubscribeEvent);
    window.addEventListener(CONSUMER_EVENT_NAMES.next, handleConsumerNextEvent);
    window.addEventListener(CONSUMER_EVENT_NAMES.message, handleConsumerMessageEvent);
  }
}

const TIP_MAX_WIDTH = 720;
const TIP_MAX_VIEWPORT_RATIO = 0.7;
const TIP_GAP = 12;
const TIP_MIN_WIDTH = 220;
const TIP_APPROX_CHAR_WIDTH = 7;
const TIP_HORIZONTAL_PADDING = 16;

function getTooltipTarget(event) {
  const target = event.target;
  if (!target) {
    return null;
  }

  if (typeof target.closest === "function") {
    return target.closest(".has-tip[data-tip]");
  }

  if (typeof target.matches === "function" && target.matches(".has-tip[data-tip]")) {
    return target;
  }

  return null;
}

function getTooltipMaxWidth() {
  const viewportWidth = window.innerWidth || document.documentElement.clientWidth || TIP_MAX_WIDTH;
  return Math.min(TIP_MAX_WIDTH, viewportWidth * TIP_MAX_VIEWPORT_RATIO);
}

function getTooltipRequiredWidth(element) {
  const tipText = element.getAttribute("data-tip") || "";
  const maxWidth = getTooltipMaxWidth();

  if (!tipText) {
    return Math.min(maxWidth, TIP_MIN_WIDTH);
  }

  const approxWidth = tipText.length * TIP_APPROX_CHAR_WIDTH + TIP_HORIZONTAL_PADDING;
  return Math.min(maxWidth, Math.max(TIP_MIN_WIDTH, approxWidth));
}

function shouldFlipTooltip(element) {
  const rect = element.getBoundingClientRect();
  const availableSpaceLeft = rect.left;
  const requiredSpace = getTooltipRequiredWidth(element) + TIP_GAP;
  return availableSpaceLeft < requiredSpace;
}

function handleTooltipEnter(event) {
  const tipTarget = getTooltipTarget(event);
  if (!tipTarget) {
    return;
  }

  if (shouldFlipTooltip(tipTarget)) {
    tipTarget.classList.add("tip-right");
  } else {
    tipTarget.classList.remove("tip-right");
  }
}

function handleTooltipLeave(event) {
  const tipTarget = getTooltipTarget(event);
  if (!tipTarget) {
    return;
  }

  tipTarget.classList.remove("tip-right");
}

resetAppForFreshNavigation({ preserveSchemaSources: false });

if (typeof window !== "undefined" && typeof window.addEventListener === "function") {
  window.addEventListener("pageshow", (event) => {
    if (event && event.persisted) {
      resetAppForFreshNavigation({ preserveSchemaSources: false });
    }
  });
}

document.addEventListener("pointerenter", handleTooltipEnter, true);
document.addEventListener("pointerleave", handleTooltipLeave, true);
document.addEventListener("focusin", handleTooltipEnter, true);
document.addEventListener("focusout", handleTooltipLeave, true);

window.addEventListener("resize", () => {
  document
    .querySelectorAll(".has-tip[data-tip].tip-right")
    .forEach((element) => {
      if (!shouldFlipTooltip(element)) {
        element.classList.remove("tip-right");
      }
    });
});

updateAppPropsUseButtonState();
updateAppPropsCheckboxState();

