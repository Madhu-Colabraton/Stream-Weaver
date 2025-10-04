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

function cloneConsumerPreviewValue(value) {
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

    try {
      const compactJson = JSON.stringify(rawValue);
      const prettyJson = JSON.stringify(rawValue, null, 2);
      const text = typeof compactJson === "string" ? compactJson : String(rawValue);
      const tip = typeof prettyJson === "string" ? prettyJson : text;
      const cloned = typeof compactJson === "string"
        ? JSON.parse(compactJson)
        : cloneConsumerPreviewValue(rawValue);
      return { text, tip, value: cloned };
    } catch {
      // fall back to generic string conversion below
    }

    const fallback = String(rawValue);
    return { text: fallback, tip: fallback, value: cloneConsumerPreviewValue(rawValue) };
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

