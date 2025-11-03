/* workbenchApp.js loaded */
console.log('workbenchApp.js loaded v18 (http debug)');

const kafkaPreviewModule =
  (typeof globalThis === 'object' && globalThis !== null && globalThis.StreamWeaverKafkaPreview) ||
  (typeof window === 'object' && window && window.StreamWeaverKafkaPreview) ||
  (typeof require === 'function'
    ? (() => {
        try {
          return require('./kafkaPreview');
        } catch (error) {
          return null;
        }
      })()
    : null);

const messageIdUtilsModule =
  (typeof globalThis === 'object' &&
    globalThis !== null &&
    globalThis.StreamWeaverMessageIdUtils) ||
  (typeof window === 'object' && window && window.StreamWeaverMessageIdUtils) ||
  (typeof require === 'function'
    ? (() => {
        try {
          return require('./messageIdUtils');
        } catch (error) {
          return null;
        }
      })()
    : null);

function getSharedNormaliseMessageIdValue() {
  if (messageIdUtilsModule && typeof messageIdUtilsModule.normaliseMessageIdValue === 'function') {
    return messageIdUtilsModule.normaliseMessageIdValue;
  }
  if (kafkaPreviewModule && typeof kafkaPreviewModule.normaliseMessageIdValue === 'function') {
    return kafkaPreviewModule.normaliseMessageIdValue;
  }
  return (messageId) => messageId ?? null;
}

const sharedNormaliseMessageIdValue = getSharedNormaliseMessageIdValue();

const FALLBACK_PREVIEW_PLACEHOLDER = '// Kafka payload preview will appear here.';
const FALLBACK_PREVIEW_ERROR_TEXT = 'Unable to render payload preview.';

const getDocumentElementById = (id) => {
  if (typeof document !== 'object' || document === null) {
    return null;
  }
  if (typeof document.getElementById !== 'function') {
    return null;
  }
  try {
    return document.getElementById(id);
  } catch {
    return null;
  }
};

const fallbackApplyKafkaPreviewText = (value) => {
  const preview = getDocumentElementById('kafkaMessagePreview');
  if (preview && 'textContent' in preview) {
    preview.textContent = value ?? '';
  }
};

const fallbackSetKafkaPreviewTip = (tip) => {
  const tooltip = getDocumentElementById('kafkaPreviewTooltip');
  if (tooltip && 'textContent' in tooltip) {
    tooltip.textContent = tip ?? '';
  }
};

const fallbackUpdateKafkaMessageIdLabel = (value) => {
  const label = getDocumentElementById('kafkaMessageIdLabel');
  if (!label) {
    return;
  }
  const setHiddenState = (hidden) => {
    if (typeof label.setAttribute === 'function') {
      if (hidden) {
        label.setAttribute('hidden', '');
      } else if (typeof label.removeAttribute === 'function') {
        label.removeAttribute('hidden');
      }
      label.setAttribute('aria-hidden', hidden ? 'true' : 'false');
    }
  };

  if (value === null || value === undefined || value === '') {
    label.textContent = '';
    setHiddenState(true);
    return;
  }

  label.textContent = `Message ID: ${value}`;
  setHiddenState(false);
};

const BIGINT_JSON_REPLACER = (_key, rawValue) => {
  if (typeof rawValue === 'bigint') {
    return rawValue.toString();
  }
  return rawValue;
};

const stringifyWithBigIntSupport = (value, space) => {
  try {
    if (space === undefined) {
      return JSON.stringify(value, BIGINT_JSON_REPLACER);
    }
    return JSON.stringify(value, BIGINT_JSON_REPLACER, space);
  } catch (err) {
    console.warn('Failed to stringify value with BigInt support (fallback):', err);
    return null;
  }
};

const kafkaPreviewFallback = {
  KAFKA_PREVIEW_PLACEHOLDER: FALLBACK_PREVIEW_PLACEHOLDER,
  KAFKA_PREVIEW_ERROR_TEXT: FALLBACK_PREVIEW_ERROR_TEXT,
  applyKafkaPreviewText: fallbackApplyKafkaPreviewText,
  normaliseMessageIdValue: sharedNormaliseMessageIdValue,
  updateKafkaMessageIdLabel: fallbackUpdateKafkaMessageIdLabel,
  clearKafkaPreview: () => {
    fallbackApplyKafkaPreviewText(FALLBACK_PREVIEW_PLACEHOLDER);
    fallbackSetKafkaPreviewTip('');
    fallbackUpdateKafkaMessageIdLabel(null);
  },
  updateKafkaPreviewTooltipVisibility: () => {},
  setKafkaPreviewTip: fallbackSetKafkaPreviewTip,
  setKafkaPreviewPinned: () => {},
  cloneConsumerPreviewValue: (value) => value,
  stringifyJsonValue: (value, space) => {
    return stringifyWithBigIntSupport(value, space);
  },
  stringifyConsumerPreviewValue: (value, space) => {
    return stringifyWithBigIntSupport(value, space);
  },
  refreshKafkaConsumerPreview: () => {
    if (!consumerState || !consumerState.renderedMessageActive) {
      return { ok: false, reason: 'inactive' };
    }
    const payload = safeCloneConsumerPreviewValue(consumerState.renderedMessageValue);
    const previewText =
      typeof consumerState.renderedPreviewText === 'string'
        ? consumerState.renderedPreviewText
        : '';
    const previewTip =
      typeof consumerState.renderedPreviewTip === 'string' ? consumerState.renderedPreviewTip : '';
    return {
      ok: true,
      payload,
      messageId: consumerState.renderedMessageId ?? null,
      previewText,
      previewTip,
    };
  },
};

let {
  KAFKA_PREVIEW_PLACEHOLDER,
  KAFKA_PREVIEW_ERROR_TEXT,
  applyKafkaPreviewText,
  normaliseMessageIdValue,
  updateKafkaMessageIdLabel,
  clearKafkaPreview,
  updateKafkaPreviewTooltipVisibility,
  setKafkaPreviewTip,
  setKafkaPreviewPinned,
  cloneConsumerPreviewValue,
  stringifyJsonValue,
  stringifyConsumerPreviewValue,
  refreshKafkaConsumerPreview,
} = kafkaPreviewFallback;

function manualClonePreviewValue(value, memo = new WeakMap()) {
  if (value === null || typeof value !== 'object') {
    return value;
  }
  if (memo.has(value)) {
    return memo.get(value);
  }
  if (Array.isArray(value)) {
    const arr = new Array(value.length);
    memo.set(value, arr);
    for (let index = 0; index < value.length; index += 1) {
      arr[index] = manualClonePreviewValue(value[index], memo);
    }
    return arr;
  }
  if (value instanceof Date) {
    const copy = new Date(value.getTime());
    memo.set(value, copy);
    return copy;
  }
  if (value instanceof RegExp) {
    const copy = new RegExp(value.source, value.flags);
    memo.set(value, copy);
    return copy;
  }
  if (typeof Map !== 'undefined' && value instanceof Map) {
    const mapClone = new Map();
    memo.set(value, mapClone);
    value.forEach((mapValue, mapKey) => {
      const clonedKey = manualClonePreviewValue(mapKey, memo);
      const clonedValue = manualClonePreviewValue(mapValue, memo);
      mapClone.set(clonedKey, clonedValue);
    });
    return mapClone;
  }
  if (typeof Set !== 'undefined' && value instanceof Set) {
    const setClone = new Set();
    memo.set(value, setClone);
    value.forEach((entry) => {
      setClone.add(manualClonePreviewValue(entry, memo));
    });
    return setClone;
  }
  const clone = {};
  memo.set(value, clone);
  Reflect.ownKeys(value).forEach((key) => {
    clone[key] = manualClonePreviewValue(value[key], memo);
  });
  return clone;
}

function safeCloneConsumerPreviewValue(value) {
  if (value === null || typeof value !== 'object') {
    return cloneConsumerPreviewValue(value);
  }
  let clone = cloneConsumerPreviewValue(value);
  if (clone && typeof clone === 'object' && clone === value) {
    try {
      if (typeof structuredClone === 'function') {
        clone = structuredClone(value);
      } else {
        clone = manualClonePreviewValue(value);
      }
    } catch {
      clone = manualClonePreviewValue(value);
    }
  }
  return clone;
}

const registryIntegrationModule =
  typeof globalThis === 'object' && globalThis !== null
    ? globalThis.StreamWeaverRegistryIntegration || null
    : null;

const registryIntegrationFallback = {
  createRegistryIntegration: () => ({
    initializeRegistryIntegration: () => {},
    resetRegistryWorkflow: () => {},
    updateClientLoadButtonState: () => {},
    storeRegistryTopicsFromResponse: () => {},
    setRegistrySchemaSelectValue: () => {},
    loadRegistrySubject: async () => ({ ok: false }),
    fetchRegistrySubjectSchemas: async () => ({ ok: false, schemas: [] }),
    fetchSchemaById: async () => ({ ok: false, reason: 'unsupported' }),
    applyConsumerTopicMetadata: () => ({
      topic: '',
      primarySubject: '',
      records: [],
    }),
    fetchConsumerTopicMetadata: async () => ({ ok: false }),
  }),
};

const { createRegistryIntegration } = registryIntegrationModule || registryIntegrationFallback;

const treePaneModule =
  typeof globalThis === 'object' && globalThis !== null
    ? globalThis.StreamWeaverTreePane || null
    : null;

const treePaneFallback = {
  initTreePane: () => ({
    renderMergedFormTree: () => {},
    queryAllTreePane: () => [],
    isAvroRecordPlaceholderSpec: (spec) => Boolean(spec && spec.avroRecordPlaceholder === true),
  }),
};

const registryUtilsModule =
  (typeof globalThis === 'object' && globalThis !== null && globalThis.StreamWeaverRegistryUtils) ||
  (typeof window === 'object' && window && window.StreamWeaverRegistryUtils) ||
  (typeof require === 'function'
    ? (() => {
        try {
          return require('./registryUtils');
        } catch (error) {
          return null;
        }
      })()
    : null);

const numericNormalizersModule =
  (typeof globalThis === 'object' &&
    globalThis !== null &&
    globalThis.StreamWeaverNumericNormalizers) ||
  (typeof window === 'object' && window && window.StreamWeaverNumericNormalizers) ||
  (typeof require === 'function'
    ? (() => {
        try {
          return require('./numericNormalizers');
        } catch (error) {
          return null;
        }
      })()
    : null);

function resolveCreateNumericNormalizer() {
  if (registryUtilsModule && typeof registryUtilsModule.createNumericNormalizer === 'function') {
    return registryUtilsModule.createNumericNormalizer;
  }

  if (
    numericNormalizersModule &&
    typeof numericNormalizersModule.createNumericNormalizer === 'function'
  ) {
    return numericNormalizersModule.createNumericNormalizer;
  }

  return (candidateKeys = []) => {
    const keys = Array.isArray(candidateKeys) ? candidateKeys : [];

    function fallbackNormalizer(value) {
      if (value === undefined || value === null) {
        return null;
      }
      if (typeof value === 'number') {
        return value;
      }
      if (typeof value === 'bigint') {
        return Number(value);
      }
      if (typeof value === 'string') {
        const trimmed = value.trim();
        if (!trimmed) {
          return null;
        }
        const parsed = Number(trimmed);
        return Number.isNaN(parsed) ? null : parsed;
      }
      if (typeof value === 'object' && value) {
        for (const key of keys) {
          if (Object.prototype.hasOwnProperty.call(value, key)) {
            return fallbackNormalizer(value[key]);
          }
        }
      }
      return null;
    }

    return fallbackNormalizer;
  };
}

function resolveRegistryUtilsHelper(helperName, fallback) {
  if (registryUtilsModule && typeof registryUtilsModule[helperName] === 'function') {
    return registryUtilsModule[helperName];
  }

  if (typeof fallback === 'function') {
    return fallback;
  }

  return () => {
    throw new Error(`StreamWeaverRegistryUtils.${helperName} is not available`);
  };
}

const createNumericNormalizer = resolveCreateNumericNormalizer();

const normalizeSchemaIdValue = resolveRegistryUtilsHelper(
  'normalizeSchemaIdValue',
  createNumericNormalizer(['schema_id', 'schemaId', 'id'])
);

function coerceKafkaText(value) {
  if (value === null || value === undefined) {
    return null;
  }
  if (typeof value === 'string') {
    const trimmed = value.trim();
    return trimmed ? trimmed : null;
  }
  if (typeof value === 'number' || typeof value === 'boolean' || typeof value === 'bigint') {
    return String(value);
  }
  try {
    const text = String(value);
    const trimmed = text.trim();
    return trimmed ? trimmed : null;
  } catch {
    return null;
  }
}

function coerceKafkaPartition(value) {
  if (value === null || value === undefined) {
    return null;
  }
  if (typeof value === 'number' && Number.isFinite(value)) {
    const integer = Math.trunc(value);
    return integer >= 0 ? integer : null;
  }
  if (typeof value === 'string') {
    const trimmed = value.trim();
    if (!trimmed) {
      return null;
    }
    if (!/^\d+$/.test(trimmed)) {
      return null;
    }
    const numeric = Number.parseInt(trimmed, 10);
    return Number.isInteger(numeric) && numeric >= 0 ? numeric : null;
  }
  return null;
}
const normalizeSubjectIdValue = resolveRegistryUtilsHelper(
  'normalizeSubjectId',
  createNumericNormalizer(['subject_id', 'subjectId'])
);
const normalizeTopicIdValueRaw = resolveRegistryUtilsHelper(
  'normalizeTopicIdValue',
  createNumericNormalizer(['topic_id', 'topicId', 'id'])
);
function normalizeTopicIdValue(...args) {
  const normalized = normalizeTopicIdValueRaw(...args);
  return Number.isNaN(normalized) ? null : normalized;
}

let renderMergedFormTree = () => {};
let queryAllTreePane = () => [];
let isAvroRecordPlaceholderSpec = (spec) => Boolean(spec && spec.avroRecordPlaceholder === true);

// ---------- State ----------
const CURRENT = {
  kind: null,
  ast: null,
  flattened_schema: null,
  effective_schema: null,
  original_schema: null,
  dummy_envelope: null,
  fields: null,
  seedBase: 0,
  regenerateHits: 0,
  metadata: {},
  appProperties: null,
  collapsedPaths: new Set(),
};

const SCHEMA_ONLY_ACK_STATUS_SET = new Set([
  'subscribed',
  'schema-only',
  'schema',
  'schema_ack',
  'schema-ack',
  'schema-update',
  'schema-updated',
]);

const prefillModule =
  typeof globalThis === 'object' && globalThis !== null
    ? globalThis.StreamWeaverPrefill || null
    : null;

const hexUtilsModule =
  (typeof globalThis === 'object' && globalThis !== null && globalThis.StreamWeaverHexUtils) ||
  (typeof window === 'object' && window && window.StreamWeaverHexUtils) ||
  null;

const hexUtilsZeroFilledHexString =
  hexUtilsModule && typeof hexUtilsModule.zeroFilledHexString === 'function'
    ? hexUtilsModule.zeroFilledHexString
    : () => '00 00 00 00';

const hexUtilsBytesToHexString =
  hexUtilsModule && typeof hexUtilsModule.bytesToHexString === 'function'
    ? hexUtilsModule.bytesToHexString
    : () => '';

function fallbackHashString(s, initialSeed) {
  const base = Number.isFinite(initialSeed) ? initialSeed : 2166136261;
  let h = base >>> 0;
  for (let i = 0; i < s.length; i += 1) {
    h ^= s.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return h >>> 0;
}

function fallbackComputeDynamicSeedBase(schema) {
  const timestampSeed = Date.now();
  let schemaSignature = '';
  if (schema !== undefined) {
    try {
      schemaSignature = JSON.stringify(schema) || '';
    } catch {
      schemaSignature = '';
    }
  }
  const combined = `${schemaSignature}::${timestampSeed}`;
  return fallbackHashString(combined, timestampSeed);
}

function cloneSchemaValue(value) {
  if (Array.isArray(value)) {
    return value.map((item) => cloneSchemaValue(item));
  }
  if (value && typeof value === 'object') {
    const out = {};
    for (const [key, val] of Object.entries(value)) {
      out[key] = cloneSchemaValue(val);
    }
    return out;
  }
  return value;
}

function buildEffectiveJsonSchema(flattened, dummyEnvelope) {
  if (!flattened || typeof flattened !== 'object' || Array.isArray(flattened)) {
    return flattened;
  }
  if (typeof flattened.type === 'string') {
    return flattened;
  }
  if (flattened.properties && typeof flattened.properties === 'object') {
    const effective = cloneSchemaValue(flattened);
    effective.type = typeof effective.type === 'string' ? effective.type : 'object';
    return effective;
  }
  const fieldNames = Array.isArray(dummyEnvelope?.field_names)
    ? dummyEnvelope.field_names.filter((name) => typeof name === 'string')
    : Object.keys(flattened);
  if (fieldNames.length === 0) {
    return flattened;
  }
  const effective = {};
  for (const [key, value] of Object.entries(flattened)) {
    if (key === 'type') continue;
    if (fieldNames.includes(key)) continue;
    effective[key] = cloneSchemaValue(value);
  }
  effective.type = 'object';
  const properties = {};
  for (const name of fieldNames) {
    if (Object.prototype.hasOwnProperty.call(flattened, name)) {
      properties[name] = cloneSchemaValue(flattened[name]);
    }
  }
  effective.properties = properties;
  return effective;
}

function buildEffectiveAvroSchema(flattened, dummyEnvelope) {
  const recordName =
    dummyEnvelope && typeof dummyEnvelope.record_name === 'string'
      ? dummyEnvelope.record_name
      : 'StreamWeaverRecord';
  if (Array.isArray(flattened)) {
    return {
      type: 'record',
      name: recordName,
      fields: flattened.map((field) => cloneSchemaValue(field)),
    };
  }
  if (!flattened || typeof flattened !== 'object') {
    return flattened;
  }
  if (typeof flattened.type === 'string') {
    return flattened;
  }
  const effective = {};
  for (const [key, value] of Object.entries(flattened)) {
    if (key === 'type' || key === 'fields' || key === 'name') {
      continue;
    }
    effective[key] = cloneSchemaValue(value);
  }
  effective.type = 'record';
  effective.name = recordName;
  const fields = Array.isArray(flattened.fields) ? flattened.fields : [];
  effective.fields = fields.map((field) => cloneSchemaValue(field));
  return effective;
}

function buildEffectiveSchema(kind, flattened, dummyEnvelope) {
  const protocol = (dummyEnvelope?.protocol || kind || '').toLowerCase();
  if (!dummyEnvelope || typeof dummyEnvelope !== 'object' || !dummyEnvelope.active) {
    return flattened;
  }
  if (protocol === 'json') {
    return buildEffectiveJsonSchema(flattened, dummyEnvelope);
  }
  if (protocol === 'avro') {
    return buildEffectiveAvroSchema(flattened, dummyEnvelope);
  }
  return flattened;
}

const prefillFallback = {
  initializePrefillModule: () => {},
  prefillValue: () => undefined,
  computeDynamicSeedBase: fallbackComputeDynamicSeedBase,
  zeroFilledHexString: hexUtilsZeroFilledHexString,
  bytesToHexString: hexUtilsBytesToHexString,
  logicalDurationByteLength: () => undefined,
};

const prefillExports =
  prefillModule && typeof prefillModule === 'object'
    ? { ...prefillFallback, ...prefillModule }
    : prefillFallback;

const {
  initializePrefillModule: initializePrefill,
  prefillValue: prefillValueFromModule,
  computeDynamicSeedBase: computeDynamicSeedBaseFromModule,
  zeroFilledHexString: zeroFilledHexStringFromModule,
  bytesToHexString: bytesToHexStringFromModule,
  logicalDurationByteLength: logicalDurationByteLengthFromModule,
} = prefillExports;

const prefillComputeDynamicSeedBase =
  typeof computeDynamicSeedBaseFromModule === 'function'
    ? computeDynamicSeedBaseFromModule
    : fallbackComputeDynamicSeedBase;

const workbenchPrefillZeroFilledHexString =
  typeof zeroFilledHexStringFromModule === 'function'
    ? zeroFilledHexStringFromModule
    : hexUtilsZeroFilledHexString;

const workbenchPrefillBytesToHexString =
  typeof bytesToHexStringFromModule === 'function'
    ? bytesToHexStringFromModule
    : hexUtilsBytesToHexString;

const logicalDurationByteLength =
  typeof logicalDurationByteLengthFromModule === 'function'
    ? logicalDurationByteLengthFromModule
    : () => undefined;

const prefillValueFn =
  typeof prefillValueFromModule === 'function'
    ? prefillValueFromModule
    : prefillFallback.prefillValue;

const validationModule =
  typeof globalThis === 'object' && globalThis !== null
    ? globalThis.StreamWeaverValidation || null
    : null;

const validationFallback = {
  initializeValidationModule: () => ({
    attachPerFieldValidation: () => {},
    validateValueAgainstSpec: () => ({ ok: true }),
  }),
  attachPerFieldValidation: () => {},
  validateValueAgainstSpec: () => ({ ok: true }),
  parseIntegerLiteral: () => null,
  parseIntegerLikeToBigInt: () => null,
  buildAvroRangeMessage: () => '',
  setCurrentFieldsAccessor: () => {},
};

const validationExports =
  validationModule && typeof validationModule === 'object'
    ? { ...validationFallback, ...validationModule }
    : validationFallback;

const { initializeValidationModule: initializeValidation } = validationExports;

const setCurrentFieldsAccessor =
  typeof validationExports.setCurrentFieldsAccessor === 'function'
    ? validationExports.setCurrentFieldsAccessor
    : () => {};

let attachPerFieldValidation = validationExports.attachPerFieldValidation;
let validateValueAgainstSpec = validationExports.validateValueAgainstSpec;
const parseIntegerLiteral = validationExports.parseIntegerLiteral;
const parseIntegerLikeToBigInt = validationExports.parseIntegerLikeToBigInt;
const buildAvroRangeMessage = validationExports.buildAvroRangeMessage;

setCurrentFieldsAccessor(() => (Array.isArray(CURRENT?.fields) ? CURRENT.fields : []));

if (typeof globalThis === 'object' && globalThis !== null) {
  if (typeof attachPerFieldValidation === 'function') {
    globalThis.attachPerFieldValidation = attachPerFieldValidation;
  }
  if (typeof validateValueAgainstSpec === 'function') {
    globalThis.validateValueAgainstSpec = validateValueAgainstSpec;
  }
}

function serializeExportPayload(payload) {
  if (!payload || typeof payload !== 'object') {
    return null;
  }

  if (typeof stringifyJsonValue === 'function') {
    const serialised = stringifyJsonValue(payload);
    if (typeof serialised === 'string' && serialised.trim() !== '') {
      return serialised;
    }
  }

  try {
    return JSON.stringify(payload, (key, value) =>
      typeof value === 'bigint' ? value.toString() : value
    );
  } catch {
    return null;
  }
}

if (typeof globalThis === 'object' && globalThis !== null) {
  globalThis.serializeExportPayload = serializeExportPayload;
}

// ---------- DOM ----------
const fileInput = document.getElementById('fileInput');
const schemaUrl = document.getElementById('schemaUrl');
const btnLoad = document.getElementById('btnLoad');
const btnRegenerate = document.getElementById('btnRegenerate');
const btnExport = document.getElementById('btnExport');
const btnSend = document.getElementById('btnSend');
const statusMsg = document.getElementById('statusMsg');
const bulkActionCountInput = document.getElementById('bulkActionCount');
const treePane = document.getElementById('treePane');
const kafkaMessagePreview = document.getElementById('kafkaMessagePreview');
const kafkaPreviewTooltip = document.getElementById('kafkaPreviewTooltip');
const kafkaMessageIdLabel = document.getElementById('kafkaMessageIdLabel');
const kafkaPreviewSection =
  typeof document !== 'undefined' && typeof document.querySelector === 'function'
    ? document.querySelector('.preview-section')
    : null;
const kafkaPreviewToggle = document.getElementById('kafkaPreviewToggle');
const kafkaOffsetModeInput = document.getElementById('kafkaOffsetMode');
let consumerState;

const BULK_ACTION_COUNT_MIN = 1;
const BULK_ACTION_COUNT_MAX = 100;
const BULK_ACTION_COUNT_DEFAULT = 1;
const BULK_LEGACY_EXPORT_COUNT_MAX = 99;
const BULK_KAFKA_SEND_COUNT_MAX = 98;

function clampBulkActionCount(value) {
  const numeric = Number.parseInt(value, 10);
  if (!Number.isFinite(numeric)) {
    return BULK_ACTION_COUNT_DEFAULT;
  }
  return Math.max(BULK_ACTION_COUNT_MIN, Math.min(numeric, BULK_ACTION_COUNT_MAX));
}

function sanitizeBulkActionCount(rawValue) {
  if (typeof rawValue === 'number') {
    return clampBulkActionCount(rawValue);
  }
  const digits = String(rawValue ?? '').replace(/\D+/g, '');
  if (!digits) {
    return BULK_ACTION_COUNT_DEFAULT;
  }
  return clampBulkActionCount(digits);
}

function formatBulkActionCount(value) {
  const clamped = clampBulkActionCount(value);
  return clamped.toString();
}

function syncBulkActionCountInputDisplay() {
  if (!bulkActionCountInput) {
    return BULK_ACTION_COUNT_DEFAULT;
  }
  const sanitized = sanitizeBulkActionCount(bulkActionCountInput.value);
  bulkActionCountInput.value = formatBulkActionCount(sanitized);
  return sanitized;
}

function getBulkActionCountValue() {
  if (!bulkActionCountInput) {
    return BULK_ACTION_COUNT_DEFAULT;
  }
  return sanitizeBulkActionCount(bulkActionCountInput.value);
}

function resetBulkActionCountInput() {
  if (!bulkActionCountInput) {
    return;
  }
  bulkActionCountInput.value = formatBulkActionCount(BULK_ACTION_COUNT_DEFAULT);
}

if (typeof globalThis === 'object' && globalThis !== null) {
  globalThis.getBulkActionCountValue = getBulkActionCountValue;
}

function removeAttributeIfPossible(element, attribute) {
  if (!element || !attribute) {
    return;
  }
  if (typeof element.removeAttribute === 'function') {
    element.removeAttribute(attribute);
    return;
  }
  if (attribute === 'hidden') {
    if ('hidden' in element) {
      element.hidden = false;
    }
    return;
  }
  if (attribute === 'disabled') {
    if ('disabled' in element) {
      element.disabled = false;
    }
    return;
  }
  if (attribute.startsWith('aria-')) {
    if (typeof element.setAttribute === 'function') {
      element.setAttribute(attribute, 'false');
    }
  }
}

function clearConsumerRenderedMessage({ preserveMetadata = true, clearBuffer = false } = {}) {
  resetMergedFormState();
  if (treePane) {
    treePane.innerHTML = '';
    treePane.setAttribute('hidden', '');
  }
  CURRENT.kind = null;
  CURRENT.fields = null;
  CURRENT.ast = null;
  CURRENT.flattened_schema = null;
  CURRENT.effective_schema = null;
  CURRENT.original_schema = null;
  CURRENT.dummy_envelope = null;
  CURRENT.seedBase = 0;
  CURRENT.regenerateHits = 0;
  if (!preserveMetadata) {
    CURRENT.metadata = {};
  }
  if (clearBuffer) {
    clearConsumerMessageBuffer();
  }
  if (consumerState) {
    consumerState.renderedMessageActive = false;
    consumerState.renderedPreviewText = '';
    consumerState.renderedPreviewTip = '';
    consumerState.renderedMessageValue = null;
    consumerState.renderedMessageId = null;
  }
  refreshRecordSummarySnapshots();
  clearKafkaPreview();
  syncTreeDependentActionAvailability(false);
  refreshAppPropertiesBindings({ silent: true });
}

function refreshKafkaPreview() {
  if (!usesKafkaWorkflow) {
    return { ok: false, reason: 'not-applicable' };
  }

  if (isKafkaConsumer) {
    return refreshKafkaConsumerPreview();
  }

  if (!CURRENT.kind) {
    clearKafkaPreview();
    return { ok: false, reason: 'missing-schema' };
  }

  const sessionSource = CURRENT.metadata?.session || registryState.sessionId || '';
  const sessionId =
    typeof sessionSource === 'string' ? sessionSource.trim() : String(sessionSource || '').trim();
  const hasSessionId = Boolean(sessionId);

  let instance;
  try {
    instance = buildInstanceFromForm();
  } catch (err) {
    const coercionErrors = Array.isArray(err?.coercionErrors) ? err.coercionErrors : [];
    const primaryError = coercionErrors.length > 0 ? coercionErrors[0] : null;
    const message = primaryError?.message || 'Failed to prepare message payload.';
    applyKafkaPreviewText(KAFKA_PREVIEW_ERROR_TEXT);
    setKafkaPreviewTip(message || '');
    if (coercionErrors.length > 0) {
      return { ok: false, reason: 'coercion-error', message, coercionErrors };
    }
    console.error('Failed to build message payload:', err);
    return { ok: false, reason: 'build-error', message, error: err };
  }

  const payload = {
    instance,
  };

  if (hasSessionId) {
    payload.session = sessionId;
  }

  const kafkaOptions = {};
  const topicValue = getTrimmedInputValue(kafkaTopicInput);
  if (topicValue) {
    kafkaOptions.topic = topicValue;
  }

  const partitionInputState = getTrimmedPartitionValue(
    kafkaPartitionInput,
    normalisePartitionCount
  );
  if (partitionInputState.raw !== '') {
    const parsedPartition = partitionInputState.normalized;
    if (parsedPartition === null) {
      applyKafkaPreviewText(KAFKA_PREVIEW_ERROR_TEXT);
      const errorMessage = 'Kafka partition must be a non-negative integer.';
      setKafkaPreviewTip(errorMessage);
      return { ok: false, reason: 'invalid-partition', message: errorMessage };
    }
    kafkaOptions.partition = parsedPartition;
  }

  const keyValue = getTrimmedInputValue(kafkaKeyInput);
  if (keyValue) {
    kafkaOptions.key = keyValue;
  }

  if (Object.keys(kafkaOptions).length > 0) {
    payload.kafka = kafkaOptions;
  }

  try {
    const compactPayload = stringifyJsonValue(payload);
    const prettyPayload = stringifyJsonValue(payload, 2);
    if (typeof compactPayload !== 'string' || typeof prettyPayload !== 'string') {
      throw new Error('Unable to serialize payload for preview');
    }
    applyKafkaPreviewText(compactPayload);
    setKafkaPreviewTip(prettyPayload);
  } catch (err) {
    applyKafkaPreviewText(KAFKA_PREVIEW_ERROR_TEXT);
    setKafkaPreviewTip('');
    console.error('Failed to render payload preview:', err);
    return { ok: false, reason: 'serialization-error', error: err };
  }

  return { ok: true, payload };
}

function collectKafkaOptionCandidates(...candidateGroups) {
  const candidates = [];
  for (const group of candidateGroups) {
    if (Array.isArray(group)) {
      candidates.push(...group);
      continue;
    }
    candidates.push(group);
  }
  return candidates;
}

function resolveKafkaOption(
  resolver,
  isValid = (value) => value !== null && value !== undefined,
  ...candidateGroups
) {
  const candidates = collectKafkaOptionCandidates(...candidateGroups);
  for (const candidate of candidates) {
    const resolved = resolver(candidate);
    if (isValid(resolved)) {
      return resolved;
    }
  }
  return null;
}

function getTrimmedInputValue(inputElement) {
  if (!inputElement || typeof inputElement.value !== 'string') {
    return '';
  }
  const trimmed = inputElement.value.trim();
  return trimmed;
}

function getTrimmedPartitionValue(inputElement, normaliseFn) {
  const raw = getTrimmedInputValue(inputElement);
  if (raw === '') {
    return { raw: '', normalized: null };
  }
  const normalized = typeof normaliseFn === 'function' ? normaliseFn(raw) : raw;
  return { raw, normalized };
}

function buildPayloadForTransport(previewPayload) {
  const previewIsObject = previewPayload !== null && typeof previewPayload === 'object';

  if (!previewIsObject) {
    return {};
  }

  if (isKafkaConsumer) {
    let payload = { ...previewPayload };

    const previewSchemaMetadata =
      previewPayload &&
      typeof previewPayload.schema_metadata === 'object' &&
      previewPayload.schema_metadata !== null &&
      !Array.isArray(previewPayload.schema_metadata)
        ? previewPayload.schema_metadata
        : null;

    const previewHasEnvelope =
      Object.prototype.hasOwnProperty.call(previewPayload, 'subject') ||
      Object.prototype.hasOwnProperty.call(previewPayload, 'instance');

    if (!previewHasEnvelope) {
      payload = {};
    }

    if (!Object.prototype.hasOwnProperty.call(payload, 'instance')) {
      const instanceSource =
        previewIsObject && Object.prototype.hasOwnProperty.call(previewPayload, 'instance')
          ? previewPayload.instance
          : previewPayload;
      payload.instance = safeCloneConsumerPreviewValue(instanceSource);
    }

    const metadata = CURRENT && typeof CURRENT.metadata === 'object' ? CURRENT.metadata : null;

    const existingKafka =
      previewIsObject &&
      previewPayload &&
      typeof previewPayload.kafka === 'object' &&
      previewPayload.kafka !== null
        ? { ...previewPayload.kafka }
        : {};
    const kafkaOptions = { ...existingKafka };
    const topicValue = getTrimmedInputValue(kafkaTopicInput);
    if (topicValue) {
      kafkaOptions.topic = topicValue;
    }
    const topicDatasetName = (() => {
      if (!kafkaTopicInput || !kafkaTopicInput.dataset) {
        return '';
      }
      const rawName = kafkaTopicInput.dataset.topicName;
      if (typeof rawName === 'string' && rawName.trim()) {
        return rawName.trim();
      }
      return '';
    })();

    const partitionInputState = getTrimmedPartitionValue(
      kafkaPartitionInput,
      normalisePartitionCount
    );
    const partitionFromInput =
      partitionInputState.raw !== '' && partitionInputState.normalized !== null
        ? partitionInputState.normalized
        : null;

    const keyValue = getTrimmedInputValue(kafkaKeyInput);
    if (keyValue) {
      kafkaOptions.key = keyValue;
    }

    const metadataTransport =
      metadata && typeof metadata.transport === 'object' ? metadata.transport : null;
    const schemaMetadataTransport =
      previewSchemaMetadata && typeof previewSchemaMetadata.transport === 'object'
        ? previewSchemaMetadata.transport
        : null;
    const previewTransport =
      previewIsObject && previewPayload && typeof previewPayload.transport === 'object'
        ? previewPayload.transport
        : null;

    const topicCandidates = [
      topicDatasetName,
      topicValue,
      kafkaOptions.topic,
      previewTransport && previewTransport.topic,
      previewSchemaMetadata && previewSchemaMetadata.topic,
      schemaMetadataTransport && schemaMetadataTransport.topic,
      metadata && metadata.topic,
      metadataTransport && metadataTransport.topic,
      consumerState && consumerState.selectedTopic,
      consumerState && consumerState.subscribedTopic,
    ];
    const resolvedTopic = resolveKafkaOption(
      coerceKafkaText,
      (value) => Boolean(value),
      topicCandidates
    );
    if (resolvedTopic) {
      kafkaOptions.topic = resolvedTopic;
      payload.topic = resolvedTopic;
    } else {
      delete kafkaOptions.topic;
      delete payload.topic;
    }

    const partitionCandidates = [
      partitionFromInput,
      kafkaOptions.partition,
      previewTransport && previewTransport.partition,
      previewSchemaMetadata && previewSchemaMetadata.partition,
      schemaMetadataTransport && schemaMetadataTransport.partition,
      metadata && metadata.partition,
      metadataTransport && metadataTransport.partition,
      consumerState && consumerState.selectedPartition,
    ];
    const resolvedPartition = resolveKafkaOption(
      coerceKafkaPartition,
      (value) => value !== null,
      partitionCandidates
    );
    if (resolvedPartition !== null) {
      kafkaOptions.partition = resolvedPartition;
    } else {
      delete kafkaOptions.partition;
    }

    const keyCandidates = [
      keyValue,
      kafkaOptions.key,
      previewTransport && previewTransport.key,
      previewSchemaMetadata && previewSchemaMetadata.key,
      schemaMetadataTransport && schemaMetadataTransport.key,
      metadata && metadata.key,
      metadataTransport && metadataTransport.key,
    ];
    const resolvedKey = resolveKafkaOption(
      coerceKafkaText,
      (value) => Boolean(value),
      keyCandidates
    );
    if (resolvedKey !== null) {
      kafkaOptions.key = resolvedKey;
    } else {
      delete kafkaOptions.key;
    }

    if (Object.keys(kafkaOptions).length > 0) {
      payload.kafka = kafkaOptions;
    } else {
      delete payload.kafka;
    }

    const resolveConsumerString = (...values) => {
      for (const value of values) {
        if (typeof value === 'string') {
          const trimmed = value.trim();
          if (trimmed) {
            return trimmed;
          }
        }
        if (typeof value === 'number' && Number.isFinite(value)) {
          return String(Math.trunc(value));
        }
        if (typeof value === 'bigint') {
          return value.toString();
        }
      }
      return '';
    };

    const sessionCandidate = resolveConsumerString(
      payload.session,
      previewSchemaMetadata?.session,
      metadata?.session,
      registryState?.sessionId
    );
    if (sessionCandidate) {
      payload.session = sessionCandidate;
    } else {
      delete payload.session;
    }
    if (CURRENT && typeof CURRENT.kind === 'string' && CURRENT.kind) {
      payload.kind = CURRENT.kind;
    }
    if (CURRENT?.flattened_schema && typeof CURRENT.flattened_schema === 'object') {
      payload.flattened_schema = CURRENT.flattened_schema;
    }
    if (CURRENT?.dummy_envelope && typeof CURRENT.dummy_envelope === 'object') {
      payload.dummy_envelope = { ...CURRENT.dummy_envelope };
    }
    if (CURRENT?.metadata && typeof CURRENT.metadata === 'object') {
      const clonedMetadata = { ...CURRENT.metadata };
      if (Object.keys(clonedMetadata).length > 0) {
        payload.schema_metadata = clonedMetadata;
      }
      if (
        !Object.prototype.hasOwnProperty.call(payload, 'subject') &&
        typeof clonedMetadata.subject === 'string'
      ) {
        const subjectValue = clonedMetadata.subject.trim();
        if (subjectValue) {
          payload.subject = subjectValue;
        }
      }
      if (
        !Object.prototype.hasOwnProperty.call(payload, 'version') &&
        clonedMetadata.version !== undefined
      ) {
        payload.version = clonedMetadata.version;
      }
    }

    const kafkaHeaderProps = getKafkaHeaderAppProperties();

    if (kafkaHeaderProps && typeof kafkaHeaderProps === 'object') {
      const cloned = cloneAppProperties(kafkaHeaderProps);
      if (hasAppPropertiesContent(cloned)) {
        payload.app_properties = cloned;
      }
    }

    return payload;
  }

  const payload = {};

  if (Object.prototype.hasOwnProperty.call(previewPayload, 'instance')) {
    payload.instance = safeCloneConsumerPreviewValue(previewPayload.instance);
  } else {
    payload.instance = safeCloneConsumerPreviewValue(previewPayload);
  }

  const skippedKeys = new Set([
    'instance',
    'kafka',
    'schema_metadata',
    'schemaMetadata',
    'kind',
    'flattened_schema',
    'flattenedSchema',
    'dummy_envelope',
    'dummyEnvelope',
    'metadata',
    'transport',
    'session',
  ]);
  Object.keys(previewPayload).forEach((key) => {
    if (skippedKeys.has(key)) {
      return;
    }
    if (!Object.prototype.hasOwnProperty.call(payload, key)) {
      payload[key] = previewPayload[key];
    }
  });

  const metadata = CURRENT && typeof CURRENT.metadata === 'object' ? CURRENT.metadata : null;
  const previewSchemaMetadata =
    typeof previewPayload.schema_metadata === 'object' &&
    previewPayload.schema_metadata !== null &&
    !Array.isArray(previewPayload.schema_metadata)
      ? previewPayload.schema_metadata
      : null;

  const schemaId = resolveSchemaIdFromSources(
    previewSchemaMetadata,
    metadata,
    previewPayload,
    CURRENT
  );
  if (schemaId !== null) {
    payload.schema_id = schemaId;
  }

  const existingKafka =
    typeof previewPayload.kafka === 'object' && previewPayload.kafka !== null
      ? { ...previewPayload.kafka }
      : {};

  const kafkaOptions = {};

  const topicValue = getTrimmedInputValue(kafkaTopicInput);
  if (topicValue) {
    kafkaOptions.topic = topicValue;
  }

  const partitionInputState = getTrimmedPartitionValue(
    kafkaPartitionInput,
    normalisePartitionCount
  );
  const partitionFromInput =
    partitionInputState.raw !== '' && partitionInputState.normalized !== null
      ? partitionInputState.normalized
      : null;

  const keyValue = getTrimmedInputValue(kafkaKeyInput);
  if (keyValue) {
    kafkaOptions.key = keyValue;
  }

  const metadataTransport =
    metadata && typeof metadata.transport === 'object' ? metadata.transport : null;
  const schemaMetadataTransport =
    previewSchemaMetadata && typeof previewSchemaMetadata.transport === 'object'
      ? previewSchemaMetadata.transport
      : null;
  const previewTransport =
    typeof previewPayload.transport === 'object' && previewPayload.transport !== null
      ? previewPayload.transport
      : null;

  const resolveTopic = () => {
    const candidates = [
      topicValue,
      kafkaOptions.topic,
      existingKafka.topic,
      previewTransport && previewTransport.topic,
      schemaMetadataTransport && schemaMetadataTransport.topic,
      metadata && metadata.topic,
      metadataTransport && metadataTransport.topic,
      existingKafka.topicName,
      previewPayload.topic,
      consumerState && consumerState.selectedTopic,
      consumerState && consumerState.subscribedTopic,
    ];
    for (const candidate of candidates) {
      const text = coerceKafkaText(candidate);
      if (text) {
        return text;
      }
    }
    return null;
  };

  const resolveTopicId = () => {
    const candidates = [
      getSelectedKafkaTopicId(),
      consumerState && consumerState.selectedTopicId,
      consumerState && consumerState.subscribedTopicId,
      existingKafka.topic_id,
      existingKafka.topicId,
      previewTransport && (previewTransport.topic_id ?? previewTransport.topicId),
      schemaMetadataTransport &&
        (schemaMetadataTransport.topic_id ?? schemaMetadataTransport.topicId),
      metadataTransport && (metadataTransport.topic_id ?? metadataTransport.topicId),
      metadata && (metadata.topic_id ?? metadata.topicId),
      previewPayload.topic_id ?? previewPayload.topicId,
    ];
    for (const candidate of candidates) {
      const normalized = normalizeTopicIdValue(candidate);
      if (normalized !== null) {
        return normalized;
      }
    }
    return null;
  };

  const resolvedTopic = resolveTopic();
  if (resolvedTopic) {
    payload.topic = resolvedTopic;
  }

  const resolvedTopicId = resolveTopicId();
  if (resolvedTopicId !== null) {
    payload.topic_id = resolvedTopicId;
  }

  const partitionCandidates = [
    partitionFromInput,
    existingKafka.partition,
    previewTransport && previewTransport.partition,
    schemaMetadataTransport && schemaMetadataTransport.partition,
    metadata && metadata.partition,
    metadataTransport && metadataTransport.partition,
    previewPayload.partition,
  ];
  const resolvedPartition = resolveKafkaOption(
    coerceKafkaPartition,
    (value) => value !== null,
    partitionCandidates
  );
  payload.partition = resolvedPartition !== null ? resolvedPartition : 0;

  const keyCandidates = [
    keyValue,
    existingKafka.key,
    previewTransport && previewTransport.key,
    schemaMetadataTransport && schemaMetadataTransport.key,
    metadata && metadata.key,
    metadataTransport && metadataTransport.key,
    previewPayload.key,
  ];
  const resolvedKey = resolveKafkaOption(coerceKafkaText, (value) => Boolean(value), keyCandidates);
  if (resolvedKey !== null) {
    payload.key = resolvedKey;
  }

  const kafkaHeaderProps = getKafkaHeaderAppProperties();

  if (kafkaHeaderProps && typeof kafkaHeaderProps === 'object') {
    const cloned = cloneAppProperties(kafkaHeaderProps);
    if (hasAppPropertiesContent(cloned)) {
      payload.headers = cloned;
    }
  }

  return payload;
}

function dispatchConsumerEvent(eventName, detail = {}) {
  if (!isKafkaConsumer) {
    return;
  }
  if (typeof window === 'undefined' || typeof window.dispatchEvent !== 'function') {
    return;
  }
  try {
    const event = new CustomEvent(eventName, { detail });
    window.dispatchEvent(event);
  } catch (err) {
    console.error('Failed to dispatch consumer event:', err);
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
  if (typeof window !== 'undefined' && typeof window.clearTimeout === 'function') {
    window.clearTimeout(timerId);
  }
  consumerState.awaitingNextTimerId = null;
}

function scheduleConsumerNextAutoPollTimer(options = {}) {
  if (!isKafkaConsumer) {
    return;
  }
  const force = Boolean(options?.force);
  const explicitDelay =
    options && Number.isFinite(options.delayMs) ? Math.max(0, options.delayMs) : null;
  clearConsumerNextAutoPollTimer();
  if (typeof window === 'undefined' || typeof window.setTimeout !== 'function') {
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
  const derivedDelay =
    explicitDelay !== null
      ? explicitDelay
      : Number.isFinite(consumerState.awaitingNextPollMs)
        ? Math.max(0, consumerState.awaitingNextPollMs)
        : CONSUMER_NEXT_AUTO_POLL_DELAY_MS;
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

  const statusCode = typeof result?.status === 'number' ? result.status : null;
  const message =
    typeof result?.error === 'string'
      ? result.error
      : extractConsumerErrorMessage(result?.body) || '';
  const normalized = typeof message === 'string' ? message.toLowerCase() : '';

  if (statusCode === 404 && normalized.includes('no active subscription')) {
    clearConsumerNextAutoPollTimer();
    consumerState.subscribed = false;
    consumerState.subscribedTopic = '';
    consumerState.subscribedTopicId = null;
    consumerState.partitionManuallySelected = false;
    consumerState.canRequestNext = false;
    consumerState.awaitingNextRecord = false;
    consumerState.msgNotifiedToJS = false;
    consumerState.isAdvancing = false;
    clearConsumerRenderedMessage({
      preserveMetadata: false,
      clearBuffer: true,
    });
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
  if (!entry || typeof entry !== 'object') {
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
  const raw = typeof value === 'string' ? value.trim().toLowerCase() : '';
  if (!raw) {
    return 'latest';
  }
  if (
    raw === 'beginning' ||
    raw === 'earliest' ||
    raw === 'from_beginning' ||
    raw === 'from-beginning'
  ) {
    return 'beginning';
  }
  if (raw === 'resume' || raw === 'last_committed' || raw === 'last-committed') {
    return 'resume';
  }
  return 'latest';
}

function normalisePartitionCount(value) {
  if (value === null || value === undefined) {
    return null;
  }
  if (typeof value === 'number') {
    return value;
  }
  if (typeof value === 'bigint') {
    return Number(value);
  }
  const text = String(value);
  const trimmed = text.trim();
  return trimmed ? Number(trimmed) : null;
}

function getSelectedKafkaTopic() {
  if (!kafkaTopicInput) {
    return '';
  }
  if (kafkaTopicIsSelect) {
    const option = kafkaTopicInput.selectedOptions?.[0] || null;
    if (!option) {
      return '';
    }
    if (option.dataset && typeof option.dataset.topicName === 'string') {
      const named = option.dataset.topicName.trim();
      if (named) {
        return named;
      }
    }
    if (typeof option.label === 'string' && option.label.trim()) {
      return option.label.trim();
    }
    const text = (option.textContent || '').trim();
    if (text) {
      return text;
    }
    return resolveTopicNameById(option.value);
  }
  const rawValue = typeof kafkaTopicInput.value === 'string' ? kafkaTopicInput.value : '';
  const normalized = normalizeTopicIdValue(rawValue);
  if (normalized !== null) {
    const knownName = resolveTopicNameById(normalized);
    if (knownName) {
      return knownName;
    }
  }
  const trimmed = rawValue.trim();
  if (!trimmed) {
    return '';
  }
  const byName = findTopicEntryByName(trimmed);
  if (byName && typeof byName.topic_name === 'string') {
    return byName.topic_name;
  }
  return '';
}

function getSelectedKafkaTopicId() {
  if (!kafkaTopicInput) {
    return null;
  }
  if (kafkaTopicIsSelect) {
    const option = kafkaTopicInput.selectedOptions?.[0] || null;
    const rawValue = option
      ? option.value
      : typeof kafkaTopicInput.value === 'string'
        ? kafkaTopicInput.value
        : '';
    const normalized = normalizeTopicIdValue(rawValue);
    if (normalized !== null) {
      return normalized;
    }
    const label = option
      ? typeof option.dataset?.topicName === 'string' && option.dataset.topicName.trim()
        ? option.dataset.topicName.trim()
        : (option.textContent || '').trim()
      : '';
    const fallback = label ? findTopicEntryByName(label) : null;
    if (fallback) {
      const fallbackId = normalizeTopicIdValue(fallback.topic_id);
      if (fallbackId !== null) {
        return fallbackId;
      }
    }
    return null;
  }
  const rawValue = typeof kafkaTopicInput.value === 'string' ? kafkaTopicInput.value : '';
  const normalized = normalizeTopicIdValue(rawValue);
  if (normalized !== null) {
    return normalized;
  }
  const fallback = findTopicEntryByName(rawValue);
  if (fallback) {
    const fallbackId = normalizeTopicIdValue(fallback.topic_id);
    if (fallbackId !== null) {
      return fallbackId;
    }
  }
  return null;
}

function getSelectedKafkaPartition() {
  if (!kafkaPartitionInput || typeof kafkaPartitionInput.value !== 'string') {
    return '';
  }
  return kafkaPartitionInput.value.trim();
}

function getSelectedKafkaOffsetMode() {
  if (!kafkaOffsetModeInput || typeof kafkaOffsetModeInput.value !== 'string') {
    return 'latest';
  }
  return normalizeKafkaOffsetMode(kafkaOffsetModeInput.value);
}

function syncConsumerControls() {
  if (!isKafkaConsumer) {
    return;
  }

  const topicValue = getSelectedKafkaTopic();
  consumerState.selectedTopic = topicValue;
  consumerState.selectedTopicId = getSelectedKafkaTopicId();
  const partitionValue = getSelectedKafkaPartition();
  consumerState.selectedPartition = partitionValue;
  const hasTopics =
    Array.isArray(registryState.availableTopics) && registryState.availableTopics.length > 0;
  const metadataPending = Boolean(consumerState.topicMetadataPending);

  if (kafkaTopicInput) {
    const disableTopic =
      consumerState.fetchingTopics ||
      consumerState.subscribed ||
      consumerState.pendingRequest ||
      !hasTopics ||
      metadataPending;
    kafkaTopicInput.disabled = disableTopic;
    if (disableTopic) {
      kafkaTopicInput.setAttribute('aria-disabled', 'true');
    } else {
      removeAttributeIfPossible(kafkaTopicInput, 'aria-disabled');
    }
  }

  if (kafkaPartitionInput) {
    const disablePartition =
      consumerState.fetchingTopics ||
      !topicValue ||
      consumerState.subscribed ||
      consumerState.pendingRequest ||
      metadataPending;
    kafkaPartitionInput.disabled = disablePartition;
    if (disablePartition) {
      kafkaPartitionInput.setAttribute('aria-disabled', 'true');
    } else {
      removeAttributeIfPossible(kafkaPartitionInput, 'aria-disabled');
    }
  }

  if (kafkaOffsetModeInput) {
    const disableOffsetMode = consumerState.subscribed;
    kafkaOffsetModeInput.disabled = disableOffsetMode;
    if (disableOffsetMode) {
      kafkaOffsetModeInput.setAttribute('aria-disabled', 'true');
    } else {
      removeAttributeIfPossible(kafkaOffsetModeInput, 'aria-disabled');
    }
  }

  if (btnSubscribe) {
    const disableSubscribe =
      consumerState.fetchingTopics || !topicValue || consumerState.pendingRequest;
    btnSubscribe.disabled = disableSubscribe;
    btnSubscribe.setAttribute('aria-pressed', consumerState.subscribed ? 'true' : 'false');
    const label = consumerState.subscribed ? 'Unsubscribe' : 'Subscribe';
    btnSubscribe.textContent = label;
    btnSubscribe.setAttribute(
      'aria-label',
      consumerState.subscribed ? 'Unsubscribe from selected topic' : 'Subscribe to selected topic'
    );
  }

  if (btnNext) {
    const disableNext =
      !consumerState.subscribed ||
      consumerState.isAdvancing ||
      consumerState.pendingRequest ||
      consumerState.awaitingNextRecord ||
      !consumerState.canRequestNext;
    btnNext.disabled = disableNext;
    if (disableNext) {
      btnNext.setAttribute('aria-disabled', 'true');
    } else {
      removeAttributeIfPossible(btnNext, 'aria-disabled');
    }
    const hasQueuedMessages =
      hasBufferedConsumerMessages() || Boolean(consumerState.msgNotifiedToJS);
    if (btnNext.classList) {
      if (hasQueuedMessages) {
        btnNext.classList.add('has-queued-messages');
      } else {
        btnNext.classList.remove('has-queued-messages');
      }
    }
  }
}

function normalizeConsumerSubscriptionInput(value) {
  if (value === undefined || value === null) {
    return '';
  }
  if (typeof value === 'string') {
    return value.trim();
  }
  try {
    return String(value).trim();
  } catch {
    return '';
  }
}

function resolveConsumerSubscriptionId(createIfMissing = false) {
  const current =
    consumerState && typeof consumerState.subscriptionId === 'string'
      ? consumerState.subscriptionId.trim()
      : '';
  if (current) {
    return current;
  }
  if (!createIfMissing) {
    return '';
  }

  let identifier = '';
  if (typeof crypto === 'object' && crypto !== null && typeof crypto.randomUUID === 'function') {
    try {
      identifier = crypto.randomUUID();
    } catch (err) {
      console.warn('Failed to generate subscription id with crypto.randomUUID()', err);
    }
  }

  if (!identifier) {
    const timestampComponent = Date.now().toString(36);
    const sequenceComponent = Number.isFinite(consumerState?.nextRequestSequence)
      ? consumerState.nextRequestSequence.toString(36)
      : Math.floor(Math.random() * 1e9).toString(36);
    identifier = `sub-${timestampComponent}-${sequenceComponent}`;
  }

  consumerState.subscriptionId = identifier;
  return identifier;
}

function collectConsumerDispatchDetail(overrides = {}) {
  const topicText =
    overrides.topic !== undefined
      ? overrides.topic
      : consumerState && typeof consumerState.selectedTopic === 'string'
        ? consumerState.selectedTopic
        : getSelectedKafkaTopic();
  const topicIdValue =
    overrides.topic_id !== undefined
      ? overrides.topic_id
      : overrides.topicId !== undefined
        ? overrides.topicId
        : consumerState &&
            consumerState.selectedTopicId !== null &&
            consumerState.selectedTopicId !== undefined
          ? consumerState.selectedTopicId
          : getSelectedKafkaTopicId();
  const partitionSource =
    overrides.partition !== undefined ? overrides.partition : getSelectedKafkaPartition();
  const sessionSource =
    overrides.session !== undefined
      ? overrides.session
      : registryState.sessionId ||
        (CURRENT.metadata && typeof CURRENT.metadata.session === 'string'
          ? CURRENT.metadata.session
          : '');
  const offsetModeSource =
    overrides.offsetMode !== undefined ? overrides.offsetMode : getSelectedKafkaOffsetMode();
  const groupIdSource =
    overrides.groupId !== undefined
      ? overrides.groupId
      : (typeof consumerState?.groupId === 'string' && consumerState.groupId) ||
        (CURRENT.metadata && typeof CURRENT.metadata.group_id === 'string'
          ? CURRENT.metadata.group_id
          : '');
  const keyValue = getTrimmedInputValue(kafkaKeyInput);
  const subscriptionSource =
    overrides.subscription !== undefined
      ? overrides.subscription
      : overrides.subscription_id !== undefined
        ? overrides.subscription_id
        : resolveConsumerSubscriptionId(false);
  const subscriptionId = normalizeConsumerSubscriptionInput(subscriptionSource);

  const detail = {
    topic: typeof topicText === 'string' ? topicText.trim() : '',
    topicId: normalizeTopicIdValue(topicIdValue),
    session: typeof sessionSource === 'string' ? sessionSource.trim() : '',
    offsetMode: normalizeKafkaOffsetMode(offsetModeSource),
    groupId: typeof groupIdSource === 'string' ? groupIdSource.trim() : '',
    partitionProvided: false,
  };
  if (subscriptionId) {
    detail.subscription = subscriptionId;
    consumerState.subscriptionId = subscriptionId;
  }
  const partitionText = typeof partitionSource === 'string' ? partitionSource.trim() : '';
  if (partitionText) {
    detail.partition = partitionText;
    if (Object.prototype.hasOwnProperty.call(overrides, 'partition')) {
      detail.partitionProvided = true;
    } else if (consumerState?.partitionManuallySelected) {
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
        topic_id: consumerState.subscribedTopicId,
        partition: consumerState.selectedPartition,
      });
      await handleConsumerUnsubscribeEvent({ detail });
    } else {
      setStatus('No active subscription to cancel.', 'info');
    }
    return;
  }

  const topicValue = getSelectedKafkaTopic();
  if (!topicValue) {
    setStatus('Select a topic before subscribing.', 'err');
    return;
  }

  consumerState.selectedTopic = topicValue;
  consumerState.selectedTopicId = getSelectedKafkaTopicId();
  consumerState.selectedPartition = getSelectedKafkaPartition();
  consumerState.isAdvancing = false;
  const overrides = { topic: topicValue, topic_id: consumerState.selectedTopicId };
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
    if (await deliverNextBufferedConsumerMessage()) {
      consumerState.awaitingNextRecord = false;
      consumerState.isAdvancing = false;
      consumerState.pendingRequest = false;
      consumerState.canRequestNext = true;
      syncConsumerControls();
      return;
    }
  }
  const overrides = {
    topic: consumerState.subscribedTopic,
    topic_id: consumerState.subscribedTopicId,
  };
  if (consumerState.partitionManuallySelected && consumerState.selectedPartition) {
    overrides.partition = consumerState.selectedPartition;
  }
  const detail = collectConsumerDispatchDetail(overrides);
  await handleConsumerNextEvent({ detail });
}

function ensureSelectHasOption(selectEl, value, config = {}) {
  if (!selectEl || value === undefined || value === null) {
    return;
  }
  const rawValue = String(value);
  if (!rawValue) {
    return;
  }

  let optionValue = rawValue;
  let optionLabel = rawValue;

  const isRegistrySubjectSelect = selectEl === registrySubjectSelect;
  const isKafkaTopicSelect = selectEl === kafkaTopicInput;
  if (isRegistrySubjectSelect) {
    const trimmedLabel = rawValue.trim();
    optionLabel = trimmedLabel || optionValue;
  } else if (isKafkaTopicSelect) {
    const providedLabel =
      typeof config.label === 'string' && config.label.trim() ? config.label.trim() : '';
    if (providedLabel) {
      optionLabel = providedLabel;
    } else {
      const resolved = resolveTopicNameById(value);
      if (resolved) {
        optionLabel = resolved;
      }
    }
  }

  const selectOptions = Array.from(selectEl.options || []);
  const existing = selectOptions.find((opt) => opt && opt.value === optionValue);
  if (existing) {
    if (isRegistrySubjectSelect) {
      existing.textContent = optionLabel;
      existing.dataset.name = optionLabel;
      if (optionValue !== optionLabel) {
        existing.dataset.subjectId = optionValue;
      }
    } else if (isKafkaTopicSelect) {
      existing.textContent = optionLabel;
      if (existing.dataset) {
        existing.dataset.topicName = optionLabel;
      }
    }
    return;
  }

  const option = document.createElement('option');
  option.value = optionValue;
  option.textContent = optionLabel;
  if (isRegistrySubjectSelect) {
    option.dataset.name = optionLabel;
    if (optionValue !== optionLabel) {
      option.dataset.subjectId = optionValue;
    }
  } else if (isKafkaTopicSelect && option.dataset) {
    option.dataset.topicName = optionLabel;
  }
  selectEl.appendChild(option);
}

function resolveSchemaIdFromSources(...sources) {
  const visited = new Set();
  const queue = [];
  sources.forEach((source) => {
    if (source && typeof source === 'object') {
      queue.push(source);
    }
  });
  const keys = ['schema_id', 'schemaId', 'schemaID', 'id'];
  while (queue.length > 0) {
    const current = queue.shift();
    if (!current || typeof current !== 'object' || visited.has(current)) {
      continue;
    }
    visited.add(current);
    for (const key of keys) {
      if (!Object.prototype.hasOwnProperty.call(current, key)) {
        continue;
      }
      const normalized = normalizeSchemaIdValue(current[key]);
      if (normalized !== null) {
        return normalized;
      }
    }
    if (current.metadata && typeof current.metadata === 'object') {
      queue.push(current.metadata);
    }
    if (current.schema && typeof current.schema === 'object') {
      queue.push(current.schema);
    }
    if (current.transport && typeof current.transport === 'object') {
      queue.push(current.transport);
    }
    if (current.headers && typeof current.headers === 'object') {
      queue.push(current.headers);
      const headerValues = Array.isArray(current.headers)
        ? current.headers
        : Object.values(current.headers);
      headerValues.forEach((headerValue) => {
        if (headerValue && typeof headerValue === 'object') {
          queue.push(headerValue);
        }
      });
    }
  }
  return null;
}

function consumerSchemaPayloadHasAst(schemaPayload) {
  if (!schemaPayload || typeof schemaPayload !== 'object') {
    return false;
  }
  const astCandidate = schemaPayload.ast ?? schemaPayload.AST ?? schemaPayload.schemaAst ?? null;
  if (!astCandidate || typeof astCandidate !== 'object') {
    return false;
  }
  if (Array.isArray(astCandidate)) {
    return astCandidate.length > 0;
  }
  return (
    Object.keys(astCandidate).length > 0 ||
    (typeof Object.getOwnPropertySymbols === 'function' &&
      Object.getOwnPropertySymbols(astCandidate).length > 0)
  );
}

function buildSchemaPayloadFromCurrent() {
  if (!CURRENT || !CURRENT.ast || typeof CURRENT.ast !== 'object') {
    return null;
  }
  const flattened =
    CURRENT.flattened_schema && typeof CURRENT.flattened_schema === 'object'
      ? cloneSchemaValue(CURRENT.flattened_schema)
      : CURRENT.flattened_schema;
  const metadata =
    CURRENT.metadata && typeof CURRENT.metadata === 'object' ? { ...CURRENT.metadata } : {};
  return {
    kind: CURRENT.kind,
    fields: Array.isArray(CURRENT.fields) ? CURRENT.fields.slice() : [],
    flattened_schema: flattened,
    dummy_envelope:
      CURRENT.dummy_envelope && typeof CURRENT.dummy_envelope === 'object'
        ? { ...CURRENT.dummy_envelope }
        : null,
    original_schema:
      CURRENT.original_schema && typeof CURRENT.original_schema === 'object'
        ? cloneSchemaValue(CURRENT.original_schema)
        : CURRENT.original_schema,
    ast: CURRENT.ast,
    metadata,
  };
}

async function ensureConsumerSchemaForMessage(options = {}) {
  if (!isKafkaConsumer) {
    return { ok: false, reason: 'not-consumer' };
  }

  const schemaPayload = options.schemaPayload || null;
  if (consumerSchemaPayloadHasAst(schemaPayload)) {
    return { ok: true, reason: 'schema-present', data: schemaPayload };
  }

  const schemaId = normalizeSchemaIdValue(options.schemaId);
  if (schemaId === null) {
    return { ok: false, reason: 'missing-schema-id' };
  }

  const endpoint = API_ENDPOINTS.load;
  if (!endpoint) {
    return { ok: false, reason: 'missing-schema-endpoint' };
  }

  const requestPayload = { schema_id: schemaId };

  const normalizedTopicId = normalizeTopicIdValue(options.topicId ?? options.topic_id);
  if (normalizedTopicId !== null) {
    requestPayload.topic_id = normalizedTopicId;
  }

  const topicText = coerceKafkaText(
    options.topic ?? options.topicName ?? options.topic_name ?? null
  );
  if (topicText) {
    requestPayload.topic = topicText;
  }

  const groupIdText = coerceKafkaText(
    options.groupId ?? options.group_id ?? (consumerState && consumerState.groupId)
  );
  if (groupIdText) {
    requestPayload.group_id = groupIdText;
  }

  const sessionText = coerceKafkaText(
    options.sessionId ??
      options.session ??
      (registryState && typeof registryState.sessionId === 'string'
        ? registryState.sessionId
        : null)
  );
  if (sessionText) {
    requestPayload.session = sessionText;
  }

  const subjectText = coerceKafkaText(options.subject ?? null);
  if (subjectText) {
    requestPayload.subject = subjectText;
  }

  const subscriptionText = coerceKafkaText(
    options.subscriptionId ??
      options.subscription ??
      (consumerState && consumerState.subscriptionId)
  );
  if (subscriptionText) {
    requestPayload.subscription = subscriptionText;
  }

  let response;
  try {
    response = await fetch(endpoint, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(requestPayload),
    });
  } catch (error) {
    console.error('Failed to fetch schema for consumer message:', error);
    return { ok: false, reason: 'network-error', error };
  }

  let payload = null;
  try {
    payload = await response.json();
  } catch (error) {
    console.error('Failed to parse schema response for consumer message:', error);
    return { ok: false, reason: 'invalid-json', error };
  }

  if (!response.ok) {
    const message =
      payload && typeof payload.error === 'string' && payload.error.trim()
        ? payload.error.trim()
        : `Failed to load schema ${schemaId}.`;
    console.warn('Schema lookup failed for consumer message:', message);
    return { ok: false, reason: 'http-error', error: message };
  }

  if (!payload || typeof payload !== 'object') {
    return { ok: false, reason: 'invalid-payload', error: payload };
  }

  return { ok: true, reason: 'schema-fetched', data: payload };
}

function resolveConsumerMessageContext(detail, payload) {
  const context = { session: '', topic: '', subject: '' };
  const sources = [];
  const pushSource = (source) => {
    if (source && typeof source === 'object' && !sources.includes(source)) {
      sources.push(source);
    }
  };

  pushSource(detail);
  pushSource(payload);
  pushSource(detail?.payload);
  pushSource(payload?.payload);
  pushSource(detail?.metadata);
  pushSource(payload?.metadata);
  pushSource(detail?.transport);
  pushSource(payload?.transport);

  sources.forEach((source) => {
    if (!source || typeof source !== 'object') {
      return;
    }
    if (!context.session && typeof source.session === 'string') {
      context.session = source.session.trim();
    }
    if (!context.topic && typeof source.topic === 'string') {
      context.topic = source.topic.trim();
    }
  });

  return context;
}

function consumerMessageMatchesActiveSubscription(detail, payload) {
  const context = resolveConsumerMessageContext(detail, payload);

  const activeSession = (() => {
    if (typeof registryState.sessionId === 'string' && registryState.sessionId.trim()) {
      return registryState.sessionId.trim();
    }
    if (CURRENT.metadata && typeof CURRENT.metadata.session === 'string') {
      return CURRENT.metadata.session.trim();
    }
    return '';
  })();
  if (activeSession && context.session && context.session !== activeSession) {
    return false;
  }

  const activeTopic = (() => {
    if (typeof consumerState.subscribedTopic === 'string' && consumerState.subscribedTopic.trim()) {
      return consumerState.subscribedTopic.trim();
    }
    if (typeof consumerState.selectedTopic === 'string' && consumerState.selectedTopic.trim()) {
      return consumerState.selectedTopic.trim();
    }
    const selected = getSelectedKafkaTopic();
    if (selected) {
      return selected;
    }
    if (CURRENT.metadata && typeof CURRENT.metadata.topic === 'string') {
      return CURRENT.metadata.topic.trim();
    }
    return '';
  })();
  if (activeTopic && context.topic && context.topic !== activeTopic) {
    return false;
  }

  return true;
}

function shouldProcessStaleConsumerMessage(detail, payload, statusRaw) {
  if (statusRaw !== 'ok') {
    return false;
  }
  return consumerMessageMatchesActiveSubscription(detail, payload);
}

async function handleConsumerMessageEvent(event) {
  if (!isKafkaConsumer) {
    return;
  }
  const messageDetail = event && typeof event.detail === 'object' ? event.detail : null;
  if (!messageDetail) {
    return;
  }

  const payload =
    messageDetail.payload && typeof messageDetail.payload === 'object'
      ? messageDetail.payload
      : messageDetail;
  if (!payload || typeof payload !== 'object') {
    return;
  }

  const subscriptionFromPayload = (() => {
    const payloadSubscription = normalizeConsumerSubscriptionInput(
      payload.subscription ?? payload.subscription_id
    );
    if (payloadSubscription) {
      return payloadSubscription;
    }
    return normalizeConsumerSubscriptionInput(
      messageDetail.subscription ?? messageDetail.subscription_id
    );
  })();
  if (subscriptionFromPayload) {
    consumerState.subscriptionId = subscriptionFromPayload;
  }

  const responseSequence = normalizeConsumerSequence(
    Object.prototype.hasOwnProperty.call(messageDetail, 'requestSequence')
      ? messageDetail.requestSequence
      : Object.prototype.hasOwnProperty.call(payload, 'requestSequence')
        ? payload.requestSequence
        : null
  );

  const statusRaw = (() => {
    if (typeof payload.status === 'string') {
      return payload.status.trim().toLowerCase();
    }
    if (typeof messageDetail.status === 'string') {
      return messageDetail.status.trim().toLowerCase();
    }
    return '';
  })();

  const sequenceIsStale = isConsumerSequenceStale(responseSequence);
  const isEmptyStatus = statusRaw === 'empty';
  const isUnsubscribedStatus = statusRaw === 'unsubscribed';
  const isSchemaOnlyAckStatus = SCHEMA_ONLY_ACK_STATUS_SET.has(statusRaw);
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
    if (typeof messageDetail.msgNotifiedToJS === 'boolean') {
      return messageDetail.msgNotifiedToJS;
    }
    if (typeof payload.msgNotifiedToJS === 'boolean') {
      return payload.msgNotifiedToJS;
    }
    return null;
  })();
  if (notifiedFlag !== null) {
    consumerState.msgNotifiedToJS = Boolean(notifiedFlag);
  }

  if (isEmptyStatus) {
    if (typeof payload.topic === 'string' && payload.topic.trim()) {
      consumerState.subscribedTopic = payload.topic.trim();
    }
    consumerState.subscribed = true;
    consumerState.awaitingNextRecord = false;
    consumerState.awaitingNextPollMs = CONSUMER_NEXT_AUTO_POLL_DELAY_MS;
    consumerState.canRequestNext = true;
    consumerState.pendingRequest = false;
    consumerState.isAdvancing = false;
    if (!consumerState.renderedMessageActive) {
      clearConsumerRenderedMessage();
    } else if (
      typeof consumerState.renderedPreviewText === 'string' &&
      consumerState.renderedPreviewText.trim()
    ) {
      consumerState.renderedMessageActive = true;
    }
    const topicLabel = (() => {
      if (typeof payload.topic === 'string' && payload.topic.trim()) {
        return payload.topic.trim();
      }
      if (
        typeof consumerState.subscribedTopic === 'string' &&
        consumerState.subscribedTopic.trim()
      ) {
        return consumerState.subscribedTopic.trim();
      }
      return '';
    })();
    const emptyMessage = topicLabel
      ? `No messages available for “${topicLabel}”.`
      : 'No messages available for the current subscription.';
    setStatus(emptyMessage, 'info');
    markConsumerSequenceHandled(responseSequence);
    syncConsumerControls();
    if (consumerState.subscribed && consumerState.canRequestNext) {
      scheduleConsumerNextAutoPollTimer({
        force: true,
        delayMs: consumerState.awaitingNextPollMs,
      });
    }
    return;
  }

  if (isUnsubscribedStatus) {
    consumerState.canRequestNext = false;
    consumerState.partitionManuallySelected = false;
    consumerState.awaitingNextRecord = false;
    consumerState.msgNotifiedToJS = Boolean(notifiedFlag);
    consumerState.subscriptionId = '';
    clearConsumerRenderedMessage({ preserveMetadata: false });
    markConsumerSequenceHandled(responseSequence);
    syncConsumerControls();
    return;
  }

  if (isSchemaOnlyAckStatus) {
    processConsumerSchemaOnlyAcknowledgement({
      payload,
      eventDetail: messageDetail,
    });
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
  consumerState.awaitingNextPollMs = hasBufferedNotification ? 0 : CONSUMER_NEXT_AUTO_POLL_DELAY_MS;

  const rendered = await renderKafkaConsumerRecord({
    detail: messageDetail,
    payload,
  });
  if (!rendered) {
    clearConsumerRenderedMessage({ preserveMetadata: false });
    clearKafkaPreview();
    if (treePane) {
      treePane.innerHTML = '';
      treePane.setAttribute('hidden', '');
    }
  }
  markConsumerSequenceHandled(responseSequence);
  syncConsumerControls();
  if (consumerState.subscribed && consumerState.canRequestNext) {
    if (hasBufferedNotification) {
      scheduleConsumerNextAutoPollTimer({
        delayMs: consumerState.awaitingNextPollMs,
      });
    } else {
      scheduleConsumerNextAutoPollTimer({
        force: true,
        delayMs: consumerState.awaitingNextPollMs,
      });
    }
  }
}

function processConsumerSchemaOnlyAcknowledgement({ payload, eventDetail }) {
  if (!isKafkaConsumer) {
    return;
  }
  const detail = eventDetail && typeof eventDetail === 'object' ? eventDetail : {};

  const schemaPayload = (() => {
    if (payload && typeof payload.schema === 'object') {
      return payload.schema;
    }
    if (detail && typeof detail.schema === 'object') {
      return detail.schema;
    }
    return null;
  })();

  const schemaMetadata =
    schemaPayload && typeof schemaPayload.metadata === 'object' ? schemaPayload.metadata : null;
  const metadata = {};
  if (schemaMetadata) {
    Object.assign(metadata, schemaMetadata);
  }
  if (detail && typeof detail.metadata === 'object') {
    Object.assign(metadata, detail.metadata);
  }
  if (payload && typeof payload.metadata === 'object') {
    Object.assign(metadata, payload.metadata);
  }

  const topicCandidate = (() => {
    if (typeof payload?.topic === 'string') {
      const trimmed = payload.topic.trim();
      if (trimmed) {
        return trimmed;
      }
    }
    if (typeof detail.topic === 'string') {
      const trimmed = detail.topic.trim();
      if (trimmed) {
        return trimmed;
      }
    }
    return '';
  })();

  const subjectCandidate = (() => {
    if (typeof payload?.subject === 'string') {
      const trimmed = payload.subject.trim();
      if (trimmed) {
        return trimmed;
      }
    }
    if (typeof detail.subject === 'string') {
      const trimmed = detail.subject.trim();
      if (trimmed) {
        return trimmed;
      }
    }
    if (typeof metadata.subject === 'string') {
      const trimmed = metadata.subject.trim();
      if (trimmed) {
        return trimmed;
      }
    }
    return '';
  })();

  const sessionCandidate = (() => {
    if (typeof payload?.session === 'string') {
      const trimmed = payload.session.trim();
      if (trimmed) {
        return trimmed;
      }
    }
    if (typeof detail.session === 'string') {
      const trimmed = detail.session.trim();
      if (trimmed) {
        return trimmed;
      }
    }
    if (typeof metadata.session === 'string') {
      const trimmed = metadata.session.trim();
      if (trimmed) {
        return trimmed;
      }
    }
    return '';
  })();

  const groupIdCandidate = (() => {
    if (typeof payload?.group_id === 'string') {
      const trimmed = payload.group_id.trim();
      if (trimmed) {
        return trimmed;
      }
    }
    if (typeof payload?.groupId === 'string') {
      const trimmed = payload.groupId.trim();
      if (trimmed) {
        return trimmed;
      }
    }
    if (typeof metadata.group_id === 'string') {
      const trimmed = metadata.group_id.trim();
      if (trimmed) {
        return trimmed;
      }
    }
    if (typeof metadata.groupId === 'string') {
      const trimmed = metadata.groupId.trim();
      if (trimmed) {
        return trimmed;
      }
    }
    return '';
  })();

  const offsetModeCandidate = (() => {
    if (typeof payload?.offset_mode === 'string') {
      return payload.offset_mode;
    }
    if (typeof payload?.offsetMode === 'string') {
      return payload.offsetMode;
    }
    if (typeof detail.offset_mode === 'string') {
      return detail.offset_mode;
    }
    if (typeof detail.offsetMode === 'string') {
      return detail.offsetMode;
    }
    if (typeof metadata.offset_mode === 'string') {
      return metadata.offset_mode;
    }
    if (typeof metadata.offsetMode === 'string') {
      return metadata.offsetMode;
    }
    return '';
  })();

  const normalizedOffsetMode = normalizeKafkaOffsetMode(offsetModeCandidate);

  const partitionCandidate = (() => {
    const source = payload?.partition ?? detail.partition ?? metadata.partition ?? null;
    if (typeof source === 'string') {
      const trimmed = source.trim();
      return trimmed;
    }
    if (Number.isFinite(source)) {
      return String(Math.trunc(source));
    }
    if (source !== null && source !== undefined) {
      try {
        const coerced = String(source).trim();
        return coerced;
      } catch {
        return '';
      }
    }
    return '';
  })();

  const schemaKind = (() => {
    if (typeof schemaPayload?.kind === 'string') {
      return schemaPayload.kind;
    }
    if (typeof payload?.kind === 'string') {
      return payload.kind;
    }
    if (typeof detail.kind === 'string') {
      return detail.kind;
    }
    return null;
  })();

  const flattenedSchema = schemaPayload?.flattened_schema ?? schemaPayload?.flattenedSchema ?? null;
  const originalSchema = schemaPayload?.original_schema ?? schemaPayload?.originalSchema ?? null;
  const dummyEnvelope = schemaPayload?.dummy_envelope ?? schemaPayload?.dummyEnvelope ?? null;
  const schemaFields = Array.isArray(schemaPayload?.fields) ? schemaPayload.fields : [];
  const schemaAst = (() => {
    if (schemaPayload && Object.prototype.hasOwnProperty.call(schemaPayload, 'ast')) {
      return schemaPayload.ast;
    }
    if (Object.prototype.hasOwnProperty.call(detail, 'ast')) {
      return detail.ast;
    }
    return null;
  })();

  clearConsumerRenderedMessage({ preserveMetadata: false, clearBuffer: true });

  CURRENT.kind = schemaKind || null;
  CURRENT.ast = schemaAst;
  if (flattenedSchema !== undefined) {
    CURRENT.flattened_schema =
      flattenedSchema && typeof flattenedSchema === 'object'
        ? cloneSchemaValue(flattenedSchema)
        : flattenedSchema;
  } else {
    CURRENT.flattened_schema = null;
  }
  CURRENT.original_schema =
    originalSchema && typeof originalSchema === 'object'
      ? cloneSchemaValue(originalSchema)
      : originalSchema || null;
  CURRENT.dummy_envelope =
    dummyEnvelope && typeof dummyEnvelope === 'object' ? { ...dummyEnvelope } : null;
  CURRENT.effective_schema = buildEffectiveSchema(
    CURRENT.kind,
    CURRENT.flattened_schema,
    CURRENT.dummy_envelope
  );
  CURRENT.fields = Array.isArray(schemaFields) ? schemaFields : [];
  CURRENT.regenerateHits = 0;

  if (normalizedOffsetMode) {
    metadata.offset_mode = normalizedOffsetMode;
  }
  const subject = subjectCandidate;
  const sessionId = sessionCandidate;
  const groupId = groupIdCandidate;
  if (subject) {
    metadata.subject = subject;
  }
  if (sessionId) {
    metadata.session = sessionId;
  }
  if (groupId) {
    metadata.group_id = groupId;
  }
  CURRENT.metadata = { ...metadata };

  if (
    CURRENT.flattened_schema &&
    typeof CURRENT.flattened_schema === 'object' &&
    !Array.isArray(CURRENT.flattened_schema)
  ) {
    try {
      const seedTarget = CURRENT.effective_schema || CURRENT.flattened_schema;
      CURRENT.seedBase = prefillComputeDynamicSeedBase(seedTarget) >>> 0;
    } catch {
      CURRENT.seedBase = CURRENT.seedBase >>> 0;
    }
  } else {
    CURRENT.seedBase = CURRENT.seedBase >>> 0;
  }

  if (sessionId) {
    registryState.sessionId = sessionId;
  }

  if (normalizedOffsetMode && kafkaOffsetModeInput) {
    const selectValue = normalizedOffsetMode === 'beginning' ? 'earliest' : normalizedOffsetMode;
    if (selectValue && kafkaOffsetModeInput.value !== selectValue) {
      kafkaOffsetModeInput.value = selectValue;
    }
  }

  const topicIdCandidate = (() => {
    const candidates = [
      payload?.topic_id,
      payload?.topicId,
      detail.topic_id,
      detail.topicId,
      metadata.topic_id,
      metadata.topicId,
    ];
    for (const candidate of candidates) {
      const normalized = normalizeTopicIdValue(candidate);
      if (normalized !== null) {
        return normalized;
      }
    }
    if (topicCandidate) {
      const entry = findTopicEntryByName(topicCandidate);
      if (entry) {
        const normalized = normalizeTopicIdValue(entry.topic_id);
        if (normalized !== null) {
          return normalized;
        }
      }
    }
    return null;
  })();

  if (topicCandidate) {
    consumerState.subscribedTopic = topicCandidate;
    consumerState.selectedTopic = topicCandidate;
  } else {
    consumerState.subscribedTopic = consumerState.subscribedTopic || '';
    if (!consumerState.selectedTopic) {
      consumerState.selectedTopic = '';
    }
  }

  if (kafkaTopicInput) {
    if (topicIdCandidate !== null) {
      if (kafkaTopicIsSelect) {
        ensureSelectHasOption(kafkaTopicInput, topicIdCandidate, { label: topicCandidate });
        kafkaTopicInput.value = String(topicIdCandidate);
      } else {
        kafkaTopicInput.value = String(topicIdCandidate);
        if (kafkaTopicInput.dataset) {
          kafkaTopicInput.dataset.topicName = topicCandidate || '';
        }
      }
    } else if (kafkaTopicIsSelect && topicCandidate) {
      ensureSelectHasOption(kafkaTopicInput, topicCandidate, { label: topicCandidate });
    }
  }

  if (topicIdCandidate !== null) {
    consumerState.subscribedTopicId = topicIdCandidate;
    consumerState.selectedTopicId = topicIdCandidate;
  }

  if (kafkaPartitionInput) {
    if (partitionCandidate) {
      populateKafkaPartitionOptionsForTopic(topicIdCandidate);
      kafkaPartitionInput.value = partitionCandidate;
    } else {
      kafkaPartitionInput.value = '';
    }
  }
  consumerState.selectedPartition = partitionCandidate || '';
  consumerState.partitionManuallySelected = false;

  consumerState.groupId = groupId || '';
  consumerState.subscribed = true;
  consumerState.canRequestNext = Boolean(API_ENDPOINTS?.next);
  consumerState.pendingRequest = false;
  consumerState.isAdvancing = false;
  consumerState.awaitingNextRecord = false;
  consumerState.awaitingNextPollMs = CONSUMER_NEXT_AUTO_POLL_DELAY_MS;

  refreshAppPropertiesBindings({ silent: true });
  refreshKafkaPreview();
}

function extractConsumerMessageValueFromSource(source) {
  if (source === null || source === undefined) {
    return source;
  }
  if (typeof source !== 'object') {
    return source;
  }

  const candidateKeys = ['validated_instance', 'validatedInstance', 'instance', 'message', 'value'];

  for (const key of candidateKeys) {
    if (Object.prototype.hasOwnProperty.call(source, key)) {
      return source[key];
    }
  }

  if (Object.prototype.hasOwnProperty.call(source, 'payload') && source.payload !== source) {
    return source.payload;
  }

  if (Object.prototype.hasOwnProperty.call(source, 'value_base64')) {
    return source.value_base64;
  }
  if (Object.prototype.hasOwnProperty.call(source, 'valueBase64')) {
    return source.valueBase64;
  }

  return undefined;
}

function collectBase64PreviewValuesFromSource(source, targetSet, seen = new Set()) {
  if (!source || typeof source !== 'object') {
    return;
  }
  if (seen.has(source)) {
    return;
  }
  seen.add(source);

  const registerCandidate = (candidate) => {
    if (typeof candidate !== 'string') {
      return;
    }
    const trimmed = candidate.trim();
    if (!trimmed) {
      return;
    }
    targetSet.add(candidate);
    targetSet.add(trimmed);
  };

  registerCandidate(source.value_base64);
  registerCandidate(source.valueBase64);

  if (Object.prototype.hasOwnProperty.call(source, 'payload')) {
    const nested = source.payload;
    if (nested && typeof nested === 'object' && nested !== source) {
      collectBase64PreviewValuesFromSource(nested, targetSet, seen);
    }
  }
}

function previewSourceMatchesKnownBase64(value, ...sources) {
  if (typeof value !== 'string') {
    return false;
  }
  const trimmed = value.trim();
  if (!trimmed) {
    return false;
  }
  if (/^base64:/i.test(trimmed)) {
    return true;
  }

  const candidates = new Set();
  sources.forEach((source) => collectBase64PreviewValuesFromSource(source, candidates));
  return candidates.has(value) || candidates.has(trimmed);
}

function deriveConsumerPreviewValue(payload, eventDetail) {
  const directPayloadValue = extractConsumerMessageValueFromSource(payload);
  if (directPayloadValue !== undefined) {
    return directPayloadValue;
  }

  const payloadBody = payload && typeof payload === 'object' ? payload.payload : undefined;
  const bodyValue = extractConsumerMessageValueFromSource(payloadBody);
  if (bodyValue !== undefined) {
    return bodyValue;
  }

  const detailValue = extractConsumerMessageValueFromSource(eventDetail);
  if (detailValue !== undefined) {
    return detailValue;
  }

  const detailBody =
    eventDetail && typeof eventDetail === 'object' ? eventDetail.payload : undefined;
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

function buildConsumerPreviewFromString(raw) {
  const text = typeof raw === 'string' ? raw : String(raw ?? '');
  let tip = text;
  const trimmed = text.trim();
  if (trimmed.startsWith('{') || trimmed.startsWith('[') || trimmed.startsWith('"')) {
    try {
      const parsed = JSON.parse(text);
      if (parsed !== undefined) {
        const pretty = JSON.stringify(parsed, null, 2);
        if (typeof pretty === 'string') {
          tip = pretty;
        }
      }
    } catch {
      // ignore malformed JSON bodies
    }
  }
  return { text, tip, value: text };
}

function isPreviewByteValueNumber(value) {
  return (
    typeof value === 'number' &&
    Number.isFinite(value) &&
    value >= 0 &&
    value <= 255
  );
}

function extractBinaryPreviewBytes(value) {
  if (typeof Uint8Array === 'undefined') {
    return null;
  }
  if (!value) {
    return null;
  }

  if (typeof Buffer !== 'undefined' && Buffer.isBuffer && Buffer.isBuffer(value)) {
    return Uint8Array.from(value);
  }

  if (typeof Uint8Array !== 'undefined' && value instanceof Uint8Array) {
    return Uint8Array.from(value);
  }

  if (typeof ArrayBuffer !== 'undefined') {
    if (value instanceof ArrayBuffer) {
      return Uint8Array.from(new Uint8Array(value));
    }
    if (typeof ArrayBuffer.isView === 'function' && ArrayBuffer.isView(value)) {
      return Uint8Array.from(value);
    }
  }

  if (Array.isArray(value) && value.every(isPreviewByteValueNumber)) {
    return Uint8Array.from(value, (num) => num & 0xff);
  }

  if (value && typeof value === 'object') {
    const type = typeof value.type === 'string' ? value.type.toLowerCase() : '';
    const data = value.data;
    if (type === 'buffer' && Array.isArray(data) && data.every(isPreviewByteValueNumber)) {
      return Uint8Array.from(data, (num) => num & 0xff);
    }
  }

  return null;
}

function decodeBinaryPreviewBytesToText(bytes) {
  if (!bytes) {
    return null;
  }
  if (bytes.length === 0) {
    return '';
  }

  if (typeof TextDecoder === 'function') {
    try {
      const decoder = new TextDecoder('utf-8', { fatal: false });
      return decoder.decode(bytes);
    } catch {
      // ignore decode failures and fall back below
    }
  }

  if (typeof Buffer !== 'undefined') {
    try {
      return Buffer.from(bytes).toString('utf8');
    } catch {
      // ignore decode failures and fall back below
    }
  }

  try {
    let result = '';
    for (let index = 0; index < bytes.length; index += 1) {
      result += String.fromCharCode(bytes[index] & 0xff);
    }
    return result;
  } catch {
    return null;
  }
}

function stringAppearsBinary(text) {
  if (!text) {
    return false;
  }

  let suspicious = 0;
  let length = 0;

  for (let index = 0; index < text.length; index += 1) {
    const code = text.codePointAt(index);
    if (typeof code !== 'number') {
      continue;
    }

    length += 1;

    if (code === 0xfffd) {
      return true;
    }

    if (code < 0x20 && code !== 0x09 && code !== 0x0a && code !== 0x0d) {
      suspicious += 1;
      if (suspicious * 5 >= length) {
        return true;
      }
    }

    if (code > 0xffff) {
      index += 1;
    }
  }

  if (length === 0) {
    return false;
  }

  return suspicious * 5 >= length;
}

function formatBinaryConsumerPreview(rawValue) {
  const bytes = extractBinaryPreviewBytes(rawValue);
  if (!bytes) {
    return null;
  }

  const decodedText = decodeBinaryPreviewBytesToText(bytes);
  if (decodedText !== null && !stringAppearsBinary(decodedText)) {
    return buildConsumerPreviewFromString(decodedText);
  }

  const base64Value = encodeBytesToBase64(bytes) || '';
  const base64Text = `base64:${base64Value}`;
  const payload = {
    value_base64: base64Text,
    value: base64Text,
  };

  const compact = stringifyConsumerPreviewValue(payload);
  const pretty = stringifyConsumerPreviewValue(payload, 2);

  const text =
    typeof compact === 'string' && compact.length > 0
      ? compact
      : JSON.stringify(payload);
  const tip =
    typeof pretty === 'string' && pretty.length > 0
      ? pretty
      : JSON.stringify(payload, null, 2);

  return { text, tip, value: payload };
}

function formatConsumerPreviewValue(rawValue) {
  if (rawValue === undefined) {
    return { text: '', tip: '', value: undefined };
  }
  if (rawValue === null) {
    return { text: 'null', tip: 'null', value: null };
  }

  const binaryPreview = formatBinaryConsumerPreview(rawValue);
  if (binaryPreview) {
    return binaryPreview;
  }

  if (typeof rawValue === 'string') {
    return buildConsumerPreviewFromString(rawValue);
  }
  if (typeof rawValue === 'number' || typeof rawValue === 'boolean') {
    const text = String(rawValue);
    return { text, tip: text, value: rawValue };
  }

  if (typeof rawValue === 'bigint') {
    const text = rawValue.toString();
    return { text, tip: text, value: rawValue };
  }

  if (typeof rawValue === 'object') {
    const compact = stringifyConsumerPreviewValue(rawValue);
    const pretty = stringifyConsumerPreviewValue(rawValue, 2);
    if (typeof compact === 'string' && compact.length > 0) {
      const text = compact;
      const tip = typeof pretty === 'string' && pretty.length > 0 ? pretty : text;
      return { text, tip, value: safeCloneConsumerPreviewValue(rawValue) };
    }

    try {
      const compactJson = JSON.stringify(rawValue);
      const prettyJson = JSON.stringify(rawValue, null, 2);
      const text = typeof compactJson === 'string' ? compactJson : String(rawValue);
      const tip = typeof prettyJson === 'string' ? prettyJson : text;
      let cloned = safeCloneConsumerPreviewValue(rawValue);
      if (typeof compactJson === 'string') {
        try {
          cloned = JSON.parse(compactJson);
        } catch {
          cloned = safeCloneConsumerPreviewValue(rawValue);
        }
      }
      return { text, tip, value: cloned };
    } catch {
      // fall back to generic string conversion below
    }

    const fallback = String(rawValue);
    return {
      text: fallback,
      tip: fallback,
      value: safeCloneConsumerPreviewValue(rawValue),
    };
  }

  const fallback = String(rawValue);
  return { text: fallback, tip: fallback, value: rawValue };
}

function consumerPreviewValueAppearsEmpty(value) {
  if (value === null || value === undefined) {
    return true;
  }
  if (typeof value === 'string') {
    return value.trim() === '';
  }
  if (typeof value === 'number' || typeof value === 'boolean' || typeof value === 'bigint') {
    return false;
  }
  if (typeof value === 'object') {
    if (Array.isArray(value)) {
      return value.length === 0;
    }
    if (value instanceof Map || value instanceof Set) {
      return value.size === 0;
    }
    if (typeof value.byteLength === 'number' && Number.isFinite(value.byteLength)) {
      return value.byteLength === 0;
    }
    try {
      return Object.keys(value).length === 0;
    } catch {
      return false;
    }
  }
  return false;
}

function resolveConsumerMessageId(payload, eventDetail) {
  const attempt = (...candidates) => {
    for (const candidate of candidates) {
      const normalized = normaliseMessageIdValue(candidate);
      if (normalized !== null && normalized !== undefined && normalized !== '') {
        return normalized;
      }
    }
    return null;
  };

  if (payload && typeof payload === 'object') {
    const direct = attempt(payload.message_id, payload.messageId);
    if (direct !== null) {
      return direct;
    }

    const payloadBody =
      payload.payload && typeof payload.payload === 'object' ? payload.payload : null;
    if (payloadBody) {
      const bodyId = attempt(
        payloadBody.message_id,
        payloadBody.messageId,
        payloadBody.id,
        payloadBody.offset
      );
      if (bodyId !== null) {
        return bodyId;
      }
    }

    const meta = payload.metadata && typeof payload.metadata === 'object' ? payload.metadata : null;
    if (meta) {
      const metaId = attempt(meta.message_id, meta.messageId, meta.offset);
      if (metaId !== null) {
        return metaId;
      }
    }
  }

  if (eventDetail && typeof eventDetail === 'object') {
    const detailDirect = attempt(eventDetail.message_id, eventDetail.messageId);
    if (detailDirect !== null) {
      return detailDirect;
    }

    const detailBody =
      eventDetail.payload && typeof eventDetail.payload === 'object' ? eventDetail.payload : null;
    if (detailBody) {
      const detailBodyId = attempt(
        detailBody.message_id,
        detailBody.messageId,
        detailBody.id,
        detailBody.offset
      );
      if (detailBodyId !== null) {
        return detailBodyId;
      }
    }
  }

  return null;
}

async function renderKafkaConsumerRecord(entry) {
  if (!isKafkaConsumer) {
    return false;
  }
  if (!entry || typeof entry !== 'object') {
    return false;
  }

  const payload = entry.payload && typeof entry.payload === 'object' ? entry.payload : entry;
  if (!payload || typeof payload !== 'object') {
    return false;
  }

  const eventDetail =
    entry.detail && typeof entry.detail === 'object'
      ? entry.detail
      : typeof entry === 'object'
        ? entry
        : {};

  let schemaPayload = (() => {
    if (payload && typeof payload.schema === 'object') {
      return payload.schema;
    }
    if (eventDetail && typeof eventDetail.schema === 'object') {
      return eventDetail.schema;
    }
    return null;
  })();
  let schemaMetadata =
    schemaPayload && typeof schemaPayload.metadata === 'object' ? schemaPayload.metadata : null;
  const metadata = {};
  if (schemaMetadata) {
    Object.assign(metadata, schemaMetadata);
  }
  if (eventDetail && typeof eventDetail.metadata === 'object') {
    Object.assign(metadata, eventDetail.metadata);
  }
  if (payload.metadata && typeof payload.metadata === 'object') {
    Object.assign(metadata, payload.metadata);
  }
  const entryHeaders = entry && typeof entry.headers === 'object' ? entry.headers : null;
  const payloadHeaders = payload && typeof payload.headers === 'object' ? payload.headers : null;
  const detailHeaders =
    eventDetail && typeof eventDetail.headers === 'object' ? eventDetail.headers : null;
  const schemaIdValue = resolveSchemaIdFromSources(
    schemaMetadata,
    schemaPayload,
    metadata,
    payload,
    eventDetail,
    entry,
    entryHeaders,
    payloadHeaders,
    detailHeaders
  );
  let subject = (() => {
    if (typeof metadata.subject === 'string') {
      return metadata.subject.trim();
    }
    if (typeof payload.subject === 'string') {
      return payload.subject.trim();
    }
    if (typeof eventDetail.subject === 'string') {
      return eventDetail.subject.trim();
    }
    return '';
  })();
  const sessionId = (() => {
    const detailSession = typeof eventDetail.session === 'string' ? eventDetail.session.trim() : '';
    if (detailSession) {
      return detailSession;
    }

    const payloadSession = typeof payload.session === 'string' ? payload.session.trim() : '';
    const metadataSession = typeof metadata.session === 'string' ? metadata.session.trim() : '';
    const activeSession =
      typeof registryState.sessionId === 'string' ? registryState.sessionId.trim() : '';

    if (payloadSession && (!activeSession || payloadSession === activeSession)) {
      return payloadSession;
    }
    if (metadataSession && (!activeSession || metadataSession === activeSession)) {
      return metadataSession;
    }
    return activeSession;
  })();
  const schemaLookupTopic = (() => {
    const candidates = [
      metadata.topic,
      metadata.topic_name,
      payload.topic,
      eventDetail.topic,
      payload.transport && payload.transport.topic,
      eventDetail.transport && eventDetail.transport.topic,
    ];
    for (const candidate of candidates) {
      if (typeof candidate === 'string' && candidate.trim()) {
        return candidate.trim();
      }
    }
    return '';
  })();
  const schemaLookupTopicId = (() => {
    const candidates = [
      metadata.topic_id,
      metadata.topicId,
      payload.topic_id,
      payload.topicId,
      eventDetail.topic_id,
      eventDetail.topicId,
      payload.transport && (payload.transport.topic_id ?? payload.transport.topicId),
      eventDetail.transport && (eventDetail.transport.topic_id ?? eventDetail.transport.topicId),
    ];
    for (const candidate of candidates) {
      const normalized = normalizeTopicIdValue(candidate);
      if (normalized !== null) {
        return normalized;
      }
    }
    return null;
  })();
  const schemaLookupGroupId =
    metadata.group_id ??
    metadata.groupId ??
    payload.group_id ??
    payload.groupId ??
    eventDetail.group_id ??
    eventDetail.groupId ??
    null;
  const schemaLookupSubscription =
    normalizeConsumerSubscriptionInput(
      payload.subscription ??
        payload.subscription_id ??
        eventDetail.subscription ??
        eventDetail.subscription_id ??
        metadata.subscription ??
        metadata.subscription_id
    ) || null;

  let instance =
    payload.validated_instance ??
    payload.instance ??
    payload.message ??
    eventDetail.validated_instance ??
    eventDetail.instance ??
    eventDetail.message ??
    null;

  const parseStructuredInstanceCandidate = (candidate) => {
    if (candidate === null || candidate === undefined) {
      return null;
    }
    if (typeof candidate === 'string') {
      const trimmed = candidate.trim();
      if (!trimmed) {
        return null;
      }
      const firstChar = trimmed[0];
      if (firstChar !== '{' && firstChar !== '[') {
        return null;
      }
      try {
        const parsed = JSON.parse(trimmed);
        if (parsed && typeof parsed === 'object') {
          return parsed;
        }
      } catch {
        return null;
      }
      return null;
    }
    if (typeof candidate !== 'object') {
      return null;
    }
    if (
      Object.prototype.hasOwnProperty.call(candidate, 'value') &&
      typeof candidate.value === 'string'
    ) {
      const parsed = parseStructuredInstanceCandidate(candidate.value);
      if (parsed && typeof parsed === 'object') {
        return parsed;
      }
    }
    if (
      Object.prototype.hasOwnProperty.call(candidate, 'payload') &&
      typeof candidate.payload === 'string'
    ) {
      const parsed = parseStructuredInstanceCandidate(candidate.payload);
      if (parsed && typeof parsed === 'object') {
        return parsed;
      }
    }
    return safeCloneConsumerPreviewValue(candidate);
  };

  const propagateDerivedInstance = (derivedInstance) => {
    if (!derivedInstance || typeof derivedInstance !== 'object') {
      return;
    }

    const assignDerivedInstance = (target, key = 'instance') => {
      if (!target || typeof target !== 'object') {
        return;
      }
      const existing = target[key];
      if (existing && typeof existing === 'object') {
        return;
      }

      const clone = safeCloneConsumerPreviewValue(derivedInstance);
      if (clone === undefined) {
        return;
      }
      if (clone && typeof clone === 'object' && clone === target) {
        const manual = manualClonePreviewValue(derivedInstance);
        if (manual && manual !== target) {
          target[key] = manual;
          return;
        }
      }
      target[key] = clone;
    };

    if (payload && typeof payload === 'object') {
      assignDerivedInstance(payload, 'instance');
      assignDerivedInstance(payload, 'validated_instance');
      const nestedPayload =
        payload.payload && typeof payload.payload === 'object' ? payload.payload : null;
      if (nestedPayload) {
        assignDerivedInstance(nestedPayload, 'instance');
        assignDerivedInstance(nestedPayload, 'validated_instance');
      }
    }

    if (eventDetail && typeof eventDetail === 'object') {
      assignDerivedInstance(eventDetail, 'instance');
      assignDerivedInstance(eventDetail, 'validated_instance');
      const detailPayload =
        eventDetail.payload && typeof eventDetail.payload === 'object' ? eventDetail.payload : null;
      if (detailPayload) {
        assignDerivedInstance(detailPayload, 'instance');
        assignDerivedInstance(detailPayload, 'validated_instance');
      }
    }
  };

  const adoptInstanceFromCandidate = (candidate) => {
    const normalized = parseStructuredInstanceCandidate(candidate);
    if (!normalized || typeof normalized !== 'object') {
      return false;
    }
    instance = safeCloneConsumerPreviewValue(normalized);
    propagateDerivedInstance(instance);
    return true;
  };

  const derivedPreviewValue = deriveConsumerPreviewValue(payload, eventDetail);
  let previewValueSource = safeCloneConsumerPreviewValue(derivedPreviewValue);
  const previewValueDerivedFromBinary = previewSourceMatchesKnownBase64(
    derivedPreviewValue,
    payload,
    eventDetail
  );

  if (previewValueDerivedFromBinary && typeof previewValueSource === 'string') {
    try {
      const decodedBytes = decodeBase64ToBytes(previewValueSource);
      if (Array.isArray(decodedBytes)) {
        const byteArray = Uint8Array.from(decodedBytes, (num) => num & 0xff);
        const decodedText = decodeBinaryPreviewBytesToText(byteArray);
        if (decodedText !== null) {
          previewValueSource = decodedText;
        }
      }
    } catch (error) {
      console.debug('Failed to decode base64 consumer preview payload:', error);
    }
  }

  let instanceAdopted = adoptInstanceFromCandidate(instance);
  if (!instanceAdopted) {
    const nestedSources = [
      payload,
      payload && payload.payload,
      payload && payload.payload && payload.payload.payload,
      eventDetail,
      eventDetail && eventDetail.payload,
      eventDetail && eventDetail.payload && eventDetail.payload.payload,
    ];
    for (const source of nestedSources) {
      const candidate = extractConsumerMessageValueFromSource(source);
      if (adoptInstanceFromCandidate(candidate)) {
        instanceAdopted = true;
        break;
      }
    }
  }

  if (!instanceAdopted) {
    instanceAdopted = adoptInstanceFromCandidate(previewValueSource);
  }

  const resolvedMessageId = resolveConsumerMessageId(payload, eventDetail);

  let hasInstance = Boolean(instance && typeof instance === 'object');
  let instanceValueMap = buildPopulatedValueMap(instance);
  let hasPopulatedInstance = instanceValueMap instanceof Map && instanceValueMap.size > 0;

  const derivedPreviewAppearsEmpty = consumerPreviewValueAppearsEmpty(previewValueSource);
  const instanceAppearsEmpty = hasPopulatedInstance
    ? false
    : consumerPreviewValueAppearsEmpty(instance);

  if (derivedPreviewAppearsEmpty && instanceAppearsEmpty) {
    if (consumerState) {
      consumerState.renderedPreviewText = '';
      consumerState.renderedPreviewTip = '';
      consumerState.renderedMessageValue = null;
      consumerState.renderedMessageId = null;
      consumerState.renderedMessageActive = false;
    }
    clearKafkaPreview();
    updateKafkaMessageIdLabel(null);
    setKafkaPreviewTip('');
    return false;
  }

  let formattedPreview = formatConsumerPreviewValue(previewValueSource);
  const instanceIsUsable = instance !== null && instance !== undefined;
  const previewLooksEmpty = (() => {
    if (!formattedPreview || typeof formattedPreview.text !== 'string') {
      return true;
    }
    const trimmedText = formattedPreview.text.trim();
    if (!trimmedText) {
      return true;
    }
    if (previewValueSource === null || previewValueSource === undefined) {
      return trimmedText.toLowerCase() === 'null';
    }
    return false;
  })();

  if (
    instanceIsUsable &&
    (previewValueSource === null ||
      previewValueSource === undefined ||
      previewLooksEmpty ||
      previewValueDerivedFromBinary)
  ) {
    formattedPreview = formatConsumerPreviewValue(instance);
  }

  if (consumerState) {
    consumerState.renderedPreviewText = formattedPreview.text;
    consumerState.renderedPreviewTip = formattedPreview.tip;
    consumerState.renderedMessageValue = formattedPreview.value;
    consumerState.renderedMessageId = resolvedMessageId;
    consumerState.renderedMessageActive = true;
  }
  applyKafkaPreviewText(formattedPreview.text);
  setKafkaPreviewTip(formattedPreview.tip);
  updateKafkaMessageIdLabel(resolvedMessageId);

  const schemaFetchResult = ensureConsumerSchemaForMessage({
    schemaPayload,
    schemaId: schemaIdValue,
    subject,
    sessionId,
    topic: schemaLookupTopic,
    topicId: schemaLookupTopicId,
    groupId: schemaLookupGroupId,
    subscriptionId: schemaLookupSubscription,
  });
  const ensureSchemaResult =
    schemaFetchResult && typeof schemaFetchResult.then === 'function'
      ? await schemaFetchResult
      : schemaFetchResult;

  if (ensureSchemaResult && ensureSchemaResult.ok && ensureSchemaResult.data) {
    schemaPayload = ensureSchemaResult.data;
    if (ensureSchemaResult.data && typeof ensureSchemaResult.data.metadata === 'object') {
      schemaMetadata = ensureSchemaResult.data.metadata;
    }
  } else if (!consumerSchemaPayloadHasAst(schemaPayload)) {
    const currentSchemaId = normalizeSchemaIdValue(
      CURRENT?.metadata?.schema_id ?? CURRENT?.metadata?.schemaId ?? CURRENT?.metadata?.id
    );
    if (schemaIdValue !== null && currentSchemaId !== null && schemaIdValue === currentSchemaId) {
      const fallbackSchema = buildSchemaPayloadFromCurrent();
      if (fallbackSchema) {
        schemaPayload = fallbackSchema;
        schemaMetadata =
          fallbackSchema && typeof fallbackSchema.metadata === 'object'
            ? fallbackSchema.metadata
            : null;
      }
    }
    if (ensureSchemaResult && !ensureSchemaResult.ok) {
      console.warn(
        'Unable to ensure schema for consumer message:',
        ensureSchemaResult.reason || ensureSchemaResult.error || ensureSchemaResult
      );
    }
  }

  if (schemaMetadata && typeof schemaMetadata === 'object') {
    Object.assign(metadata, schemaMetadata);
  }
  if (!subject && typeof metadata.subject === 'string' && metadata.subject.trim()) {
    subject = metadata.subject.trim();
  }
  if (
    schemaIdValue !== null &&
    !Object.prototype.hasOwnProperty.call(metadata, 'schema_id') &&
    !Object.prototype.hasOwnProperty.call(metadata, 'schemaId')
  ) {
    metadata.schema_id = schemaIdValue;
  }

  hasInstance = Boolean(instance && typeof instance === 'object');
  instanceValueMap = buildPopulatedValueMap(instance);
  hasPopulatedInstance = instanceValueMap instanceof Map && instanceValueMap.size > 0;

  const payloadDummyEnvelope = payload.dummy_envelope || payload.dummyEnvelope || null;
  const detailDummyEnvelope = eventDetail.dummy_envelope || eventDetail.dummyEnvelope || null;
  const schemaDummyEnvelope = schemaPayload
    ? schemaPayload.dummy_envelope || schemaPayload.dummyEnvelope
    : null;
  const currentDummyEnvelope = CURRENT && CURRENT.dummy_envelope ? CURRENT.dummy_envelope : null;

  const kindValue = (() => {
    if (typeof payload.kind === 'string') {
      return payload.kind;
    }
    if (schemaPayload && typeof schemaPayload.kind === 'string') {
      return schemaPayload.kind;
    }
    if (typeof eventDetail.kind === 'string') {
      return eventDetail.kind;
    }
    return CURRENT.kind;
  })();
  const flattened =
    payload.flattened_schema ||
    payload.flattenedSchema ||
    eventDetail.flattened_schema ||
    eventDetail.flattenedSchema ||
    (schemaPayload ? schemaPayload.flattened_schema || schemaPayload.flattenedSchema : null) ||
    CURRENT.flattened_schema;
  const originalSchema =
    payload.original_schema ||
    payload.originalSchema ||
    eventDetail.original_schema ||
    eventDetail.originalSchema ||
    (schemaPayload ? schemaPayload.original_schema || schemaPayload.originalSchema : null) ||
    CURRENT.original_schema;
  const dummyEnvelope =
    payloadDummyEnvelope || detailDummyEnvelope || schemaDummyEnvelope || currentDummyEnvelope;
  const isValidSchemaFieldDescriptor = (candidate) => {
    if (!candidate || typeof candidate !== 'object') {
      return false;
    }
    if (typeof candidate.path !== 'string' || !candidate.path.trim()) {
      return false;
    }
    if (typeof candidate.name !== 'string' || !candidate.name.trim()) {
      return false;
    }
    return true;
  };

  const extractSchemaFieldsFromCandidate = (candidate, sourceName) => {
    if (!Array.isArray(candidate)) {
      return null;
    }
    if (candidate.every(isValidSchemaFieldDescriptor)) {
      return candidate;
    }
    console.debug(
      'Ignoring consumer fields from',
      sourceName,
      'because entries are missing schema metadata.'
    );
    return null;
  };

  const fields = (() => {
    const payloadFields = extractSchemaFieldsFromCandidate(payload.fields, 'payload');
    if (payloadFields) {
      return payloadFields;
    }
    const detailFields = extractSchemaFieldsFromCandidate(eventDetail.fields, 'event detail');
    if (detailFields) {
      return detailFields;
    }
    const schemaFields = extractSchemaFieldsFromCandidate(
      schemaPayload?.fields,
      'schema payload'
    );
    if (schemaFields) {
      return schemaFields;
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
    if (schemaPayload && Object.prototype.hasOwnProperty.call(schemaPayload, 'ast')) {
      return schemaPayload.ast;
    }
    return CURRENT.ast;
  })();
  const transportAck =
    payload.transport_ack ||
    payload.transportAck ||
    eventDetail.transport_ack ||
    eventDetail.transportAck ||
    null;
  let topicCandidate = (() => {
    if (typeof payload.topic === 'string') return payload.topic.trim();
    if (typeof eventDetail.topic === 'string') return eventDetail.topic.trim();
    const transportInfo =
      payload.transport && typeof payload.transport === 'object' ? payload.transport : null;
    if (transportInfo && typeof transportInfo.topic === 'string') {
      return transportInfo.topic.trim();
    }
    if (transportAck && typeof transportAck === 'object') {
      if (typeof transportAck.topic === 'string' && transportAck.topic.trim()) {
        return transportAck.topic.trim();
      }
      const ackTransport =
        typeof transportAck.transport === 'object' ? transportAck.transport : null;
      if (ackTransport && typeof ackTransport.topic === 'string' && ackTransport.topic.trim()) {
        return ackTransport.topic.trim();
      }
    }
    return '';
  })();
  if (!topicCandidate) {
    const subscribedTopic =
      typeof consumerState?.subscribedTopic === 'string'
        ? consumerState.subscribedTopic.trim()
        : '';
    if (subscribedTopic) {
      topicCandidate = subscribedTopic;
    }
  }
  const topicIdCandidate = (() => {
    const transportInfo =
      payload.transport && typeof payload.transport === 'object' ? payload.transport : null;
    const ackTransport =
      transportAck && typeof transportAck.transport === 'object' ? transportAck.transport : null;
    const candidates = [
      payload.topic_id,
      payload.topicId,
      eventDetail.topic_id,
      eventDetail.topicId,
      metadata.topic_id,
      metadata.topicId,
      transportInfo && (transportInfo.topic_id ?? transportInfo.topicId),
      transportAck && (transportAck.topic_id ?? transportAck.topicId),
      ackTransport && (ackTransport.topic_id ?? ackTransport.topicId),
    ];
    for (const candidate of candidates) {
      const normalized = normalizeTopicIdValue(candidate);
      if (normalized !== null) {
        return normalized;
      }
    }
    if (topicCandidate) {
      const entry = findTopicEntryByName(topicCandidate);
      if (entry) {
        const normalized = normalizeTopicIdValue(entry.topic_id);
        if (normalized !== null) {
          return normalized;
        }
      }
    }
    if (
      consumerState &&
      consumerState.subscribedTopicId !== undefined &&
      consumerState.subscribedTopicId !== null
    ) {
      const normalized = normalizeTopicIdValue(consumerState.subscribedTopicId);
      if (normalized !== null) {
        return normalized;
      }
    }
    return null;
  })();
  const partitionCandidate = (() => {
    if (typeof payload.partition === 'string' || typeof payload.partition === 'number') {
      return String(payload.partition).trim();
    }
    if (typeof eventDetail.partition === 'string' || typeof eventDetail.partition === 'number') {
      return String(eventDetail.partition).trim();
    }
    const transportInfo =
      payload.transport && typeof payload.transport === 'object' ? payload.transport : null;
    if (
      transportInfo &&
      transportInfo.partition !== undefined &&
      transportInfo.partition !== null
    ) {
      return String(transportInfo.partition).trim();
    }
    if (transportAck && typeof transportAck === 'object') {
      if (transportAck.partition !== undefined && transportAck.partition !== null) {
        return String(transportAck.partition).trim();
      }
      const ackTransport =
        typeof transportAck.transport === 'object' ? transportAck.transport : null;
      if (ackTransport && ackTransport.partition !== undefined && ackTransport.partition !== null) {
        return String(ackTransport.partition).trim();
      }
    }
    return '';
  })();

  const offsetModeCandidate = (() => {
    if (typeof payload.offset_mode === 'string') {
      return payload.offset_mode;
    }
    if (typeof eventDetail.offset_mode === 'string') {
      return eventDetail.offset_mode;
    }
    if (typeof eventDetail.offsetMode === 'string') {
      return eventDetail.offsetMode;
    }
    if (typeof metadata.offset_mode === 'string') {
      return metadata.offset_mode;
    }
    if (CURRENT.metadata && typeof CURRENT.metadata.offset_mode === 'string') {
      return CURRENT.metadata.offset_mode;
    }
    return '';
  })();

  const normalizedOffsetMode = normalizeKafkaOffsetMode(offsetModeCandidate);
  if (normalizedOffsetMode) {
    metadata.offset_mode = normalizedOffsetMode;
  }

  if (kafkaOffsetModeInput) {
    const selectValue = normalizedOffsetMode === 'beginning' ? 'earliest' : normalizedOffsetMode;
    if (selectValue && kafkaOffsetModeInput.value !== selectValue) {
      kafkaOffsetModeInput.value = selectValue;
    }
  }

  if (sessionId) {
    registryState.sessionId = sessionId;
  }

  if (kafkaTopicInput) {
    if (topicIdCandidate !== null) {
      if (kafkaTopicIsSelect) {
        ensureSelectHasOption(kafkaTopicInput, topicIdCandidate, { label: topicCandidate });
        kafkaTopicInput.value = String(topicIdCandidate);
      } else {
        kafkaTopicInput.value = String(topicIdCandidate);
      }
      if (kafkaTopicInput.dataset) {
        kafkaTopicInput.dataset.topicName = topicCandidate || '';
      }
      consumerState.selectedTopicId = topicIdCandidate;
    } else if (kafkaTopicIsSelect && topicCandidate) {
      ensureSelectHasOption(kafkaTopicInput, topicCandidate, { label: topicCandidate });
      kafkaTopicInput.value = String(topicCandidate);
      if (kafkaTopicInput.dataset) {
        kafkaTopicInput.dataset.topicName = topicCandidate;
      }
      consumerState.selectedTopicId = null;
    }
  }

  if (topicCandidate) {
    consumerState.selectedTopic = topicCandidate;
  }

  const resolvedTopicId = topicIdCandidate !== null ? topicIdCandidate : getSelectedKafkaTopicId();
  if (resolvedTopicId !== null) {
    consumerState.selectedTopicId = resolvedTopicId;
  }

  if (partitionCandidate && kafkaPartitionInput) {
    populateKafkaPartitionOptionsForTopic(resolvedTopicId);
    kafkaPartitionInput.value = partitionCandidate;
    consumerState.selectedPartition = partitionCandidate;
    consumerState.partitionManuallySelected = false;
  } else {
    consumerState.selectedPartition = '';
    consumerState.partitionManuallySelected = false;
  }

  const normalizeSchemaKindCandidate = (value) => {
    if (value === null || value === undefined) {
      return null;
    }
    if (typeof value === 'string') {
      const trimmed = value.trim();
      return trimmed ? trimmed : null;
    }
    try {
      const coerced = String(value).trim();
      return coerced ? coerced : null;
    } catch {
      return null;
    }
  };

  const normalizedKind = normalizeSchemaKindCandidate(kindValue);
  const fallbackKindCandidates = [
    metadata.schema_type,
    metadata.schemaType,
    schemaMetadata && schemaMetadata.schema_type,
    schemaMetadata && schemaMetadata.schemaType,
    payloadDummyEnvelope && payloadDummyEnvelope.protocol,
    detailDummyEnvelope && detailDummyEnvelope.protocol,
    schemaDummyEnvelope && schemaDummyEnvelope.protocol,
    currentDummyEnvelope && currentDummyEnvelope.protocol,
    CURRENT?.metadata?.schema_type,
    CURRENT?.metadata?.schemaType,
  ];
  let fallbackKind = null;
  for (const candidate of fallbackKindCandidates) {
    const normalized = normalizeSchemaKindCandidate(candidate);
    if (normalized) {
      fallbackKind = normalized;
      break;
    }
  }
  const resolvedKind = normalizedKind ?? fallbackKind ?? normalizeSchemaKindCandidate(CURRENT.kind);

  const finalKind = resolvedKind ?? null;
  const ensureSchemaTypeMetadata = (target) => {
    if (!finalKind || !target || typeof target !== 'object') {
      return;
    }
    if (!normalizeSchemaKindCandidate(target.schema_type)) {
      target.schema_type = finalKind;
    }
    if (!normalizeSchemaKindCandidate(target.schemaType)) {
      target.schemaType = finalKind;
    }
  };
  ensureSchemaTypeMetadata(metadata);
  ensureSchemaTypeMetadata(schemaMetadata);
  CURRENT.kind = finalKind;
  CURRENT.ast = ast;
  if (flattened !== undefined) {
    CURRENT.flattened_schema = cloneSchemaValue(flattened);
    if (flattened && typeof flattened === 'object') {
      CURRENT.regenerateHits = 0;
    }
  }
  CURRENT.original_schema = cloneSchemaValue(originalSchema);
  CURRENT.dummy_envelope =
    dummyEnvelope && typeof dummyEnvelope === 'object' ? { ...dummyEnvelope } : null;
  CURRENT.effective_schema = buildEffectiveSchema(
    CURRENT.kind,
    CURRENT.flattened_schema,
    CURRENT.dummy_envelope
  );
  CURRENT.fields = Array.isArray(fields) ? fields : CURRENT.fields;
  const payloadGroupId = (() => {
    const fromMetadata = typeof metadata.group_id === 'string' ? metadata.group_id.trim() : '';
    if (fromMetadata) {
      return fromMetadata;
    }
    if (typeof payload.group_id === 'string') {
      return payload.group_id.trim();
    }
    if (typeof payload.groupId === 'string') {
      return payload.groupId.trim();
    }
    if (typeof eventDetail.group_id === 'string') {
      return eventDetail.group_id.trim();
    }
    if (typeof eventDetail.groupId === 'string') {
      return eventDetail.groupId.trim();
    }
    return '';
  })();
  if (payloadGroupId) {
    metadata.group_id = payloadGroupId;
    consumerState.groupId = payloadGroupId;
  }

  CURRENT.metadata = {
    ...(CURRENT.metadata && typeof CURRENT.metadata === 'object' ? CURRENT.metadata : {}),
    ...metadata,
  };
  ensureSchemaTypeMetadata(CURRENT.metadata);
  if (subject) {
    CURRENT.metadata.subject = subject;
  }
  if (sessionId) {
    CURRENT.metadata.session = sessionId;
  }
  if (payloadGroupId) {
    CURRENT.metadata.group_id = payloadGroupId;
  }

  if (flattened && typeof flattened === 'object') {
    try {
      const seedTarget = CURRENT.effective_schema || CURRENT.flattened_schema;
      CURRENT.seedBase = prefillComputeDynamicSeedBase(seedTarget);
      CURRENT.seedBase = CURRENT.seedBase >>> 0;
    } catch {
      CURRENT.seedBase = CURRENT.seedBase >>> 0;
    }
  }

  const previewHasCandidateData = Boolean(
    (typeof previewValueSource === 'string' && previewValueSource.trim()) ||
      (previewValueSource && typeof previewValueSource === 'object')
  );
  const shouldRenderTree = (() => {
    if (consumerSchemaPayloadHasAst(schemaPayload)) {
      return true;
    }
    if (ast && typeof ast === 'object') {
      if (Array.isArray(ast)) {
        return ast.length > 0;
      }
      if (Object.keys(ast).length > 0) {
        return true;
      }
      if (typeof Object.getOwnPropertySymbols === 'function') {
        return Object.getOwnPropertySymbols(ast).length > 0;
      }
    }
    if (Array.isArray(fields) && fields.length > 0) {
      return true;
    }
    if (flattened && typeof flattened === 'object') {
      if (typeof flattened.size === 'number' && Number.isFinite(flattened.size)) {
        return flattened.size > 0;
      }
      return Object.keys(flattened).length > 0;
    }
    return false;
  })();

  if (shouldRenderTree) {
    if (hasInstance || hasPopulatedInstance) {
      const renderOptions = {};
      if (hasInstance) {
        renderOptions.disablePrefill = true;
      }
      if (hasPopulatedInstance) {
        renderOptions.skipPrefill = true;
        renderOptions.prefillMode = 'skip';
      }
      renderMergedFormTree(renderOptions);
    } else {
      // Schema-only acknowledgements (for example "subscribed") should have been
      // short-circuited by the caller. Keep this guard so future edits do not
      // accidentally revive auto-prefill when no payload data is present.
      renderMergedFormTree({
        skipPrefill: true,
        prefillMode: 'skip',
      });
    }
  }

  if (hasInstance) {
    const populateResult = populateFieldsFromProvided(instance, {
      allowPrefillFallbacks: false,
      populatedMap: instanceValueMap,
    });
    const valuePathCount = instanceValueMap instanceof Map ? instanceValueMap.size : 0;
    if (!populateResult || populateResult.total === 0) {
      console.debug('Kafka consumer: populated values were not applied to tree', {
        messageId: resolvedMessageId ?? null,
        schemaId: metadata.schema_id ?? metadata.schemaId ?? null,
        valuePaths: valuePathCount,
      });
    } else if (populateResult.applied < populateResult.total) {
      console.debug('Kafka consumer: some populated values could not be applied to tree', {
        messageId: resolvedMessageId ?? null,
        schemaId: metadata.schema_id ?? metadata.schemaId ?? null,
        applied: populateResult.applied,
        missing: populateResult.total - populateResult.applied,
      });
    }
  } else if (previewHasCandidateData) {
    console.debug('Kafka consumer: no structured instance found for tree population', {
      messageId: resolvedMessageId ?? null,
      schemaId: metadata.schema_id ?? metadata.schemaId ?? null,
    });
  }

  const ackValue = transportAck;
  if (ackValue && typeof ackValue === 'object') {
    const ackMessages = buildAckMessages(ackValue);
    const kafkaAck = ackValue.kafka;
    const statusKind = assessKafkaAckStatus(kafkaAck);
    let prefix = 'Message received.';
    if (topicCandidate) {
      prefix = `Message received for “${topicCandidate}”.`;
    }
    let suffix = '';
    if (Array.isArray(ackMessages) && ackMessages.length > 0) {
      suffix = ackMessages.join(' ');
    }
    const finalMessage = suffix ? `${prefix} ${suffix}`.trim() : prefix;
    setStatus(finalMessage, statusKind);
  } else {
    const prefix = topicCandidate
      ? `Message received for “${topicCandidate}”.`
      : 'Message received.';
    setStatus(prefix, 'ok');
  }

  if (consumerState.subscribed && topicCandidate) {
    consumerState.subscribedTopic = topicCandidate;
  }
  if (consumerState.subscribed && partitionCandidate) {
    consumerState.selectedPartition = partitionCandidate;
  }

  refreshRecordSummarySnapshots();
  refreshAppPropertiesBindings({ silent: true });
  if (consumerState) {
    consumerState.renderedMessageActive = true;
  }
  refreshKafkaPreview();
  return true;
}

async function deliverNextBufferedConsumerMessage() {
  if (!isKafkaConsumer) {
    return false;
  }
  let delivered = false;
  while (hasBufferedConsumerMessages() && !delivered) {
    const entry = dequeueConsumerMessage();
    if (!entry) {
      continue;
    }
    delivered = Boolean(await renderKafkaConsumerRecord(entry));
  }
  return delivered;
}

function normalizeConsumerRequestDetail(rawDetail) {
  const detail = rawDetail && typeof rawDetail === 'object' ? rawDetail : {};
  const partitionExplicit = Boolean(detail && detail.partitionProvided === true);
  const subscriptionCandidate =
    detail.subscription !== undefined && detail.subscription !== null
      ? detail.subscription
      : detail.subscription_id !== undefined && detail.subscription_id !== null
        ? detail.subscription_id
        : undefined;
  const subscriptionText = normalizeConsumerSubscriptionInput(subscriptionCandidate);
  const subscriptionExplicit =
    Object.prototype.hasOwnProperty.call(detail, 'subscription') ||
    Object.prototype.hasOwnProperty.call(detail, 'subscription_id');
  const normalized = {
    topic: typeof detail.topic === 'string' ? detail.topic.trim() : '',
    topicId: normalizeTopicIdValue(detail.topicId ?? detail.topic_id),
    session: typeof detail.session === 'string' ? detail.session.trim() : '',
    partition: '',
    key: '',
    offsetMode: normalizeKafkaOffsetMode(detail.offsetMode),
    groupId: typeof detail.groupId === 'string' ? detail.groupId.trim() : '',
    partitionProvided: partitionExplicit,
    subscription: subscriptionText,
    subscriptionProvided: Boolean(subscriptionExplicit && subscriptionText),
  };

  if (detail.partition !== undefined && detail.partition !== null) {
    normalized.partition = String(detail.partition).trim();
    if (partitionExplicit) {
      normalized.partitionProvided = normalized.partition !== '';
    }
  }

  if (detail.key !== undefined && detail.key !== null) {
    normalized.key = typeof detail.key === 'string' ? detail.key : String(detail.key);
  }

  if (detail.offset_mode !== undefined && detail.offset_mode !== null && !detail.offsetMode) {
    normalized.offsetMode = normalizeKafkaOffsetMode(detail.offset_mode);
  }

  if (!normalized.groupId && typeof detail.group_id === 'string') {
    normalized.groupId = detail.group_id.trim();
  }

  if (!normalized.subscription) {
    const storedId = resolveConsumerSubscriptionId(false);
    if (storedId) {
      normalized.subscription = storedId;
    }
  }

  if (normalized.subscription) {
    consumerState.subscriptionId = normalized.subscription;
  }

  return normalized;
}

function resolveConsumerRequestDetail(rawDetail) {
  const normalized = normalizeConsumerRequestDetail(rawDetail);

  if (!normalized.topic) {
    const activeTopic =
      typeof consumerState.subscribedTopic === 'string' ? consumerState.subscribedTopic.trim() : '';
    const selectedTopic =
      typeof consumerState.selectedTopic === 'string' ? consumerState.selectedTopic.trim() : '';
    normalized.topic = activeTopic || selectedTopic;
  }

  if (!normalized.topicId) {
    const subscribedId = consumerState?.subscribedTopicId;
    const selectedId = consumerState?.selectedTopicId;
    const candidateId =
      subscribedId !== null && subscribedId !== undefined
        ? subscribedId
        : selectedId !== null && selectedId !== undefined
          ? selectedId
          : getSelectedKafkaTopicId();
    normalized.topicId = candidateId;
  }

  if (!normalized.partition) {
    const selectedPartition =
      typeof consumerState.selectedPartition === 'string'
        ? consumerState.selectedPartition.trim()
        : '';
    normalized.partition = selectedPartition;
  }

  if (!normalized.session) {
    const registrySession =
      typeof registryState.sessionId === 'string' ? registryState.sessionId.trim() : '';
    const metadataSession =
      CURRENT.metadata && typeof CURRENT.metadata.session === 'string'
        ? CURRENT.metadata.session.trim()
        : '';
    normalized.session = registrySession || metadataSession;
  }

  if (!normalized.partitionProvided && consumerState.partitionManuallySelected) {
    const manualPartition =
      typeof consumerState.selectedPartition === 'string'
        ? consumerState.selectedPartition.trim()
        : '';
    if (manualPartition) {
      normalized.partition = manualPartition;
      normalized.partitionProvided = true;
    }
  }

  if (!normalized.key) {
    const keyFromInput = getTrimmedInputValue(kafkaKeyInput);
    if (keyFromInput) {
      normalized.key = keyFromInput;
    }
  }

  if (!normalized.offsetMode) {
    normalized.offsetMode = getSelectedKafkaOffsetMode();
  }

  if (!normalized.groupId) {
    const metadataGroupId =
      CURRENT.metadata && typeof CURRENT.metadata.group_id === 'string'
        ? CURRENT.metadata.group_id.trim()
        : '';
    normalized.groupId = metadataGroupId;
  }

  if (!normalized.groupId) {
    const stateGroupId =
      typeof consumerState.groupId === 'string' ? consumerState.groupId.trim() : '';
    if (stateGroupId) {
      normalized.groupId = stateGroupId;
    }
  }

  if (!normalized.groupId) {
    const props =
      registryState?.clientProperties && typeof registryState.clientProperties === 'object'
        ? registryState.clientProperties
        : null;
    if (props) {
      const direct = typeof props['group.id'] === 'string' ? props['group.id'].trim() : '';
      const alias = typeof props.group_id === 'string' ? props.group_id.trim() : '';
      const candidate = direct || alias;
      if (candidate) {
        normalized.groupId = candidate;
      }
    }
  }

  if (!normalized.groupId) {
    const sessionMeta =
      registryState && typeof registryState === 'object' ? registryState.sessionMeta : null;
    const clientId =
      sessionMeta && typeof sessionMeta.client_id === 'string' ? sessionMeta.client_id.trim() : '';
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

  if (!normalized.subscription) {
    const storedSubscription = resolveConsumerSubscriptionId(false);
    if (storedSubscription) {
      normalized.subscription = storedSubscription;
    }
  } else if (!consumerState.subscriptionId) {
    consumerState.subscriptionId = normalized.subscription;
  }

  normalized.partitionProvided = Boolean(
    normalized.partitionProvided &&
      normalized.partition !== undefined &&
      normalized.partition !== null &&
      String(normalized.partition).trim() !== ''
  );
  return normalized;
}

function formatPartitionStatusText(baseText, topic, partition, options = {}) {
  const action = typeof baseText === 'string' && baseText.trim() ? baseText.trim() : '';
  const topicText = typeof topic === 'string' ? topic.trim() : '';
  let partitionText = '';
  if (typeof partition === 'number' && Number.isFinite(partition)) {
    partitionText = String(Math.trunc(partition));
  } else if (typeof partition === 'string' && partition.trim()) {
    partitionText = partition.trim();
  }
  const punctuation = options && options.ellipsis ? '…' : '.';

  if (partitionText && topicText) {
    if (action) {
      return `${action} partition ${partitionText} of “${topicText}”${punctuation}`;
    }
    return `Partition ${partitionText} of “${topicText}”${punctuation}`;
  }

  if (topicText) {
    if (action) {
      return `${action} “${topicText}”${punctuation}`;
    }
    return `“${topicText}”${punctuation}`;
  }

  if (partitionText) {
    if (action) {
      return `${action} partition ${partitionText}${punctuation}`;
    }
    return `Partition ${partitionText}${punctuation}`;
  }

  if (action) {
    return `${action}${punctuation}`;
  }

  return punctuation;
}

function buildConsumerRequestPayload(detail) {
  const subscriptionInput =
    detail && typeof detail === 'object'
      ? (detail.subscription ?? detail.subscription_id ?? resolveConsumerSubscriptionId(false))
      : resolveConsumerSubscriptionId(false);
  const subscriptionId = normalizeConsumerSubscriptionInput(subscriptionInput);
  if (subscriptionId) {
    consumerState.subscriptionId = subscriptionId;
  }
  const payload = {
    subscription: subscriptionId,
    subscription_id: subscriptionId,
  };
  if (detail && typeof detail === 'object') {
    if (detail.session) {
      payload.session = detail.session;
    }
    if (detail.topic) {
      payload.topic = detail.topic;
    }
    const topicIdValue = normalizeTopicIdValue(detail.topicId ?? detail.topic_id);
    if (topicIdValue !== null) {
      payload.topic_id = topicIdValue;
    }
    if (
      detail.partitionProvided &&
      detail.partition !== undefined &&
      detail.partition !== null &&
      detail.partition !== ''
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
    return '';
  }
  if (typeof responseBody === 'string') {
    const trimmed = responseBody.trim();
    return trimmed;
  }
  if (typeof responseBody === 'object') {
    if (typeof responseBody.error === 'string' && responseBody.error.trim()) {
      return responseBody.error.trim();
    }
    if (typeof responseBody.message === 'string' && responseBody.message.trim()) {
      return responseBody.message.trim();
    }
  }
  return '';
}

function snapshotForDebugLog(value) {
  if (value === null) {
    return 'null';
  }
  if (value === undefined) {
    return '';
  }
  if (typeof value === 'string') {
    return value;
  }
  if (typeof value === 'number' || typeof value === 'boolean' || typeof value === 'bigint') {
    try {
      return JSON.stringify(value);
    } catch {
      return String(value);
    }
  }
  if (typeof value === 'object') {
    if (typeof structuredClone === 'function') {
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
  if (typeof text !== 'string') {
    return '';
  }
  if (text.length <= limit) {
    return text;
  }
  return `${text.slice(0, Math.max(0, limit - 1))}…`;
}

function formatHttpDebugBody(value, contentType) {
  const text = typeof value === 'string' ? value : snapshotForDebugLog(value);
  if (typeof text !== 'string') {
    return '';
  }
  const trimmed = text.trim();
  if (!trimmed) {
    return '';
  }
  const lowered = typeof contentType === 'string' ? contentType.toLowerCase() : '';
  const looksJson = lowered.includes('json') || trimmed.startsWith('{') || trimmed.startsWith('[');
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
  if (typeof url !== 'string' || !url) {
    return '';
  }
  if (typeof window === 'undefined' || typeof window.location === 'undefined') {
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
    return '';
  }
  const target = name.toLowerCase();

  try {
    if (typeof headers.get === 'function') {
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
      return '';
    }
  } catch {
    /* ignore header access failures */
  }

  if (Array.isArray(headers)) {
    for (const entry of headers) {
      if (!entry) continue;
      if (Array.isArray(entry) && entry.length >= 2) {
        const [key, value] = entry;
        if (typeof key === 'string' && key.toLowerCase() === target) {
          return value != null ? String(value) : '';
        }
      } else if (typeof entry === 'string') {
        const idx = entry.indexOf(':');
        if (idx !== -1) {
          const key = entry.slice(0, idx).trim().toLowerCase();
          if (key === target) {
            return entry.slice(idx + 1).trim();
          }
        }
      }
    }
    return '';
  }

  if (typeof headers === 'object') {
    for (const [key, value] of Object.entries(headers)) {
      if (typeof key === 'string' && key.toLowerCase() === target) {
        if (Array.isArray(value)) {
          return value.map((entry) => (entry == null ? '' : String(entry))).join(', ');
        }
        return value != null ? String(value) : '';
      }
    }
  }

  return '';
}

function resolveHttpDebugUrl(input, request) {
  if (request && typeof request.url === 'string') {
    return request.url;
  }
  if (typeof input === 'string') {
    return input;
  }
  if (typeof URL !== 'undefined' && input instanceof URL) {
    return input.href;
  }
  if (input && typeof input.url === 'string') {
    return input.url;
  }
  try {
    return String(input || '');
  } catch {
    return '';
  }
}

function resolveRequestContentType(request, init) {
  const fromInit = normalizeHeaderValue(init?.headers, 'content-type');
  if (fromInit) {
    return fromInit;
  }
  if (request && typeof request.headers?.get === 'function') {
    try {
      return request.headers.get('content-type') || '';
    } catch {
      return '';
    }
  }
  return '';
}

function serializeFormData(formData) {
  if (!formData) {
    return '';
  }
  const entries = [];
  formData.forEach((value, key) => {
    if (typeof File !== 'undefined' && value instanceof File) {
      const label = value.name ? value.name : 'blob';
      entries.push(`${key}=[File: ${label}]`);
    } else if (typeof Blob !== 'undefined' && value instanceof Blob) {
      entries.push(`${key}=[Blob]`);
    } else {
      entries.push(`${key}=${value}`);
    }
  });
  return entries.join('&');
}

async function readHttpDebugRequestBody(request, init, method) {
  const upperMethod = typeof method === 'string' ? method.toUpperCase() : 'GET';
  if (upperMethod === 'GET') {
    return null;
  }

  const bodyFromInit = init?.body;
  if (typeof bodyFromInit === 'string') {
    return bodyFromInit;
  }

  if (
    bodyFromInit &&
    typeof URLSearchParams !== 'undefined' &&
    bodyFromInit instanceof URLSearchParams
  ) {
    return bodyFromInit.toString();
  }

  if (bodyFromInit && typeof FormData !== 'undefined' && bodyFromInit instanceof FormData) {
    return serializeFormData(bodyFromInit);
  }

  if (bodyFromInit && typeof Blob !== 'undefined' && bodyFromInit instanceof Blob) {
    return `[Blob length: ${bodyFromInit.size}]`;
  }

  if (request && typeof request.clone === 'function') {
    try {
      const clone = request.clone();
      if (typeof clone.text === 'function') {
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
    contentType: '',
    status: null,
    statusText: '',
  };

  if (!response) {
    return details;
  }

  if (typeof response.status === 'number') {
    details.status = response.status;
  }
  if (typeof response.statusText === 'string') {
    details.statusText = response.statusText;
  }
  try {
    if (typeof response.headers?.get === 'function') {
      details.contentType = response.headers.get('content-type') || '';
    }
  } catch {
    details.contentType = '';
  }

  if (typeof response.clone === 'function') {
    try {
      const clone = response.clone();
      if (typeof clone.text === 'function') {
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
  const normalizedMethod =
    typeof method === 'string' && method.trim() ? method.trim().toUpperCase() : 'GET';
  const rawUrl = typeof url === 'string' ? url : url != null ? String(url) : '';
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
    status: typeof status === 'number' ? status : null,
    statusText: typeof statusText === 'string' ? statusText : '',
    error: typeof error === 'string' ? error : error ? String(error) : '',
    durationMs:
      typeof durationMs === 'number' && Number.isFinite(durationMs)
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

  httpDebugTableBody.innerHTML = '';
  const entries = Array.isArray(httpDebugState.entries) ? httpDebugState.entries : [];

  if (entries.length === 0) {
    const emptyRow = document.createElement('tr');
    emptyRow.className = 'empty';
    const cell = document.createElement('td');
    cell.colSpan = 4;
    cell.textContent = 'No HTTP activity captured yet.';
    emptyRow.appendChild(cell);
    httpDebugTableBody.appendChild(emptyRow);
    return;
  }

  const timeFormatter = (() => {
    try {
      return new Intl.DateTimeFormat(undefined, {
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
      });
    } catch {
      return null;
    }
  })();

  entries.forEach((entry) => {
    const row = document.createElement('tr');
    row.classList.add(entry.ok ? 'ok' : 'err');

    const timeCell = document.createElement('td');
    const time =
      entry.timestamp instanceof Date ? entry.timestamp : new Date(entry.timestamp || Date.now());
    timeCell.textContent = timeFormatter ? timeFormatter.format(time) : time.toLocaleTimeString();
    timeCell.title = time.toISOString();
    row.appendChild(timeCell);

    const requestCell = document.createElement('td');
    const requestCode = document.createElement('code');
    const displayUrl = entry.displayUrl || entry.url || '';
    requestCode.textContent = `${entry.method} ${displayUrl || '/'}`.trim();
    if (entry.url) {
      requestCode.title = entry.url;
    }
    requestCell.appendChild(requestCode);
    row.appendChild(requestCell);

    const requestBodyCell = document.createElement('td');
    if (entry.requestBody) {
      const pre = document.createElement('pre');
      pre.textContent = entry.requestBody;
      requestBodyCell.appendChild(pre);
    } else {
      requestBodyCell.textContent = '—';
    }
    row.appendChild(requestBodyCell);

    const responseCell = document.createElement('td');
    const statusParts = [];
    if (typeof entry.status === 'number') {
      statusParts.push(`Status ${entry.status}`);
    }
    if (entry.statusText) {
      statusParts.push(entry.statusText);
    }
    if (typeof entry.durationMs === 'number' && entry.durationMs >= 0) {
      statusParts.push(`${entry.durationMs} ms`);
    }
    if (statusParts.length > 0) {
      const statusLine = document.createElement('div');
      statusLine.className = 'http-debug-status';
      statusLine.textContent = statusParts.join(' · ');
      responseCell.appendChild(statusLine);
    }

    if (entry.responseBody) {
      const pre = document.createElement('pre');
      pre.textContent = entry.responseBody;
      responseCell.appendChild(pre);
    } else if (entry.error) {
      responseCell.textContent = entry.error;
    } else if (!entry.ok && statusParts.length === 0) {
      responseCell.textContent = 'Request failed.';
    } else {
      responseCell.textContent = entry.ok ? 'Success' : '';
    }
    row.appendChild(responseCell);

    httpDebugTableBody.appendChild(row);
  });
}

if (kafkaOffsetModeInput && typeof kafkaOffsetModeInput.addEventListener === 'function') {
  kafkaOffsetModeInput.addEventListener('change', () => {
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
  httpDebugTableBody.innerHTML = '';
  const emptyRow = document.createElement('tr');
  emptyRow.className = 'empty';
  const cell = document.createElement('td');
  cell.colSpan = 4;
  cell.textContent = 'No HTTP activity captured yet.';
  emptyRow.appendChild(cell);
  httpDebugTableBody.appendChild(emptyRow);
}

function installHttpDebugFetchInterceptor() {
  if (!httpDebugState.enabled) {
    return;
  }
  if (typeof window === 'undefined' || typeof window.fetch !== 'function') {
    return;
  }

  const FLAG = '__streamWeaverHttpDebugWrapped__';
  if (window[FLAG]) {
    return;
  }
  window[FLAG] = true;

  const originalFetch = window.fetch.bind(window);

  window.fetch = async function httpDebugFetch(input, init) {
    const request =
      typeof Request !== 'undefined' && input instanceof Request
        ? input
        : typeof Request !== 'undefined'
          ? (() => {
              try {
                return new Request(input, init);
              } catch {
                return null;
              }
            })()
          : null;

    const methodSource = request ? request.method : init?.method;
    const method =
      typeof methodSource === 'string' && methodSource.trim()
        ? methodSource.trim().toUpperCase()
        : 'GET';

    if (!HTTP_DEBUG_CAPTURE_METHODS.has(method)) {
      return originalFetch(input, init);
    }

    const url = resolveHttpDebugUrl(input, request);
    const timestamp = new Date();
    const requestContentType = resolveRequestContentType(request, init);
    const requestBodyPromise = readHttpDebugRequestBody(request, init, method);

    const performanceNow =
      typeof performance !== 'undefined' && typeof performance.now === 'function'
        ? () => performance.now()
        : null;
    const startMark = performanceNow ? performanceNow() : null;

    try {
      const response = await originalFetch(input, init);
      const durationMs =
        performanceNow && startMark !== null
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
        responseContentType: '',
        ok: false,
        status: null,
        statusText: '',
        error:
          error && typeof error.message === 'string' ? error.message : error ? String(error) : '',
        timestamp,
      });
      throw error;
    }
  };
}

async function postConsumerEndpoint(endpoint, payload, actionLabel) {
  const label = actionLabel || 'perform this action';
  const startedAt = new Date();

  if (typeof fetch !== 'function') {
    const message = `Cannot ${label}; this browser does not support fetch().`;
    setStatus(message, 'err');
    recordHttpDebugEntry({
      method: 'POST',
      url: endpoint,
      requestBody: payload,
      requestContentType: 'application/json',
      responseBody: null,
      ok: false,
      status: null,
      statusText: '',
      error: message,
      timestamp: startedAt,
    });
    return { ok: false, body: null, status: null, statusText: '' };
  }

  try {
    const response = await fetch(endpoint, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload || {}),
    });

    let responseBody = null;
    const contentType =
      typeof response.headers?.get === 'function' ? response.headers.get('content-type') || '' : '';

    if (contentType.includes('application/json')) {
      try {
        responseBody = await response.json();
      } catch (err) {
        console.error('Failed to parse consumer response JSON:', err);
        responseBody = null;
      }
    } else {
      const text = await response.text();
      responseBody = text?.trim() ? text : null;
    }

    const statusCode = typeof response.status === 'number' ? response.status : null;
    const statusText = typeof response.statusText === 'string' ? response.statusText : '';

    if (!response.ok) {
      let message = extractConsumerErrorMessage(responseBody) || `Failed to ${label}.`;
      const normalized = typeof message === 'string' ? message.toLowerCase() : '';
      let sessionExpired = false;
      let registryConnectionLost = false;
      if (normalized.includes('unknown schema registry session')) {
        message = `${message} Please reconnect to the Schema Registry.`;
        sessionExpired = true;
      } else if (normalized.includes('schema registry session is no longer active')) {
        message = `${message} Please reconnect to the Schema Registry and subscribe again.`;
        sessionExpired = true;
      } else if (
        normalized.includes('unable to reach the schema registry') ||
        normalized.includes('failed to reach the schema registry')
      ) {
        message = `${message} Please verify the Schema Registry connection and try again.`;
        registryConnectionLost = true;
      } else if (statusCode === 404 && normalized.includes('no active subscription')) {
        message = `${message} Please subscribe again.`;
      }
      if (sessionExpired || registryConnectionLost) {
        resetRegistryWorkflow({ keepProperties: true });
      }
      setStatus(message, 'err');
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
    setStatus(message, 'err');
    return {
      ok: false,
      body: null,
      status: null,
      statusText: '',
      error: message,
    };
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
      setStatus('Select a topic before subscribing.', 'err');
      return;
    }
    if (!API_ENDPOINTS.subscribe) {
      setStatus('Subscribe endpoint is unavailable.', 'err');
      return;
    }

    const providedSubscription = normalizeConsumerSubscriptionInput(
      detail.subscription ?? detail.subscription_id
    );
    const subscriptionId = providedSubscription || resolveConsumerSubscriptionId(true);
    consumerState.subscriptionId = subscriptionId;
    detail.subscription = subscriptionId;

    const requestSequence = consumerState.nextRequestSequence++;
    setStatus(
      formatPartitionStatusText('Subscribing to', detail.topic, detail.partition, {
        ellipsis: true,
      }),
      'info'
    );
    const payload = buildConsumerRequestPayload(detail);
    const result = await postConsumerEndpoint(API_ENDPOINTS.subscribe, payload, 'subscribe');
    if (!result.ok) {
      return;
    }

    consumerState.subscribed = true;
    consumerState.subscribedTopic = detail.topic;
    const subscribedTopicId = normalizeTopicIdValue(detail.topicId ?? detail.topic_id);
    consumerState.subscribedTopicId =
      subscribedTopicId !== null ? subscribedTopicId : (consumerState.selectedTopicId ?? null);
    consumerState.selectedTopic = detail.topic;
    if (consumerState.subscribedTopicId !== null) {
      consumerState.selectedTopicId = consumerState.subscribedTopicId;
    }
    consumerState.selectedPartition = detail.partition || '';
    consumerState.isAdvancing = false;
    consumerState.msgNotifiedToJS = false;

    if (detail.partition && kafkaPartitionInput && typeof kafkaPartitionInput.value === 'string') {
      kafkaPartitionInput.value = detail.partition;
    }

    const body = result.body;

    if (body && typeof body === 'object') {
      const responseTopicId = normalizeTopicIdValue(body.topic_id ?? body.topicId);
      if (responseTopicId !== null) {
        consumerState.subscribedTopicId = responseTopicId;
        consumerState.selectedTopicId = responseTopicId;
      }
      const messageDetail = { ...body };
      messageDetail.requestSequence = requestSequence;
      if (messageDetail.topic === undefined && detail.topic) {
        messageDetail.topic = detail.topic;
      }
      if (messageDetail.topic_id === undefined && responseTopicId) {
        messageDetail.topic_id = responseTopicId;
      }
      if (messageDetail.partition === undefined && detail.partition) {
        messageDetail.partition = detail.partition;
      }
      if (typeof messageDetail.msgNotifiedToJS === 'boolean') {
        consumerState.msgNotifiedToJS = Boolean(messageDetail.msgNotifiedToJS);
      }
      dispatchConsumerEvent(CONSUMER_EVENT_NAMES.message, messageDetail);
    }

    setStatus(
      formatPartitionStatusText('Subscribed to', detail.topic, detail.partition, {
        ellipsis: false,
      }),
      'ok'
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
    const topic = detail.topic || consumerState.subscribedTopic || '';
    const currentPartition = (() => {
      if (detail.partition) {
        return detail.partition;
      }
      if (consumerState && typeof consumerState.selectedPartition === 'string') {
        return consumerState.selectedPartition;
      }
      return '';
    })();

    if (!topic) {
      setStatus('No active subscription to cancel.', 'info');
      return;
    }
    if (!API_ENDPOINTS.unsubscribe) {
      setStatus('Unsubscribe endpoint is unavailable.', 'err');
      return;
    }

    const subscriptionId =
      normalizeConsumerSubscriptionInput(detail.subscription ?? detail.subscription_id) ||
      resolveConsumerSubscriptionId(false);
    if (subscriptionId) {
      detail.subscription = subscriptionId;
      consumerState.subscriptionId = subscriptionId;
    }

    detail.topic = topic;
    const normalizedTopicId = normalizeTopicIdValue(
      detail.topic_id ?? detail.topicId ?? consumerState.subscribedTopicId
    );
    detail.topic_id = normalizedTopicId;
    if (normalizedTopicId !== null) {
      consumerState.selectedTopicId = normalizedTopicId;
    }
    detail.partition = currentPartition || detail.partition;
    setStatus(
      formatPartitionStatusText('Unsubscribing from', topic, detail.partition, {
        ellipsis: true,
      }),
      'info'
    );
    const payload = buildConsumerRequestPayload(detail);
    const result = await postConsumerEndpoint(API_ENDPOINTS.unsubscribe, payload, 'unsubscribe');
    if (!result.ok) {
      return;
    }

    consumerState.subscribed = false;
    consumerState.subscribedTopic = '';
    consumerState.subscribedTopicId = null;
    consumerState.isAdvancing = false;
    consumerState.selectedTopic = topic;
    consumerState.selectedPartition = '';
    consumerState.partitionManuallySelected = false;
    consumerState.canRequestNext = false;
    consumerState.awaitingNextRecord = false;
    consumerState.msgNotifiedToJS = false;
    consumerState.topicMetadataPending = false;
    consumerState.subscriptionId = '';
    clearConsumerMessageBuffer();

    if (kafkaPartitionInput && typeof kafkaPartitionInput.value === 'string') {
      kafkaPartitionInput.value = '';
    }

    const body = result.body;
    if (body && typeof body === 'object') {
      const messageDetail = { ...body };
      messageDetail.requestSequence = requestSequence;
      if (messageDetail.topic === undefined && topic) {
        messageDetail.topic = topic;
      }
      dispatchConsumerEvent(CONSUMER_EVENT_NAMES.message, messageDetail);
    }

    if (topic) {
      setStatus(
        formatPartitionStatusText('Unsubscribed from', topic, detail.partition, {
          ellipsis: false,
        }),
        'info'
      );
    } else {
      setStatus('Unsubscribed.', 'info');
    }
  } finally {
    consumerState.pendingRequest = false;
    consumerState.isAdvancing = false;
    if (!consumerState.subscribed) {
      consumerState.canRequestNext = false;
      consumerState.awaitingNextRecord = false;
      consumerState.topicMetadataPending = false;
    }
    syncConsumerControls();
  }
}

async function handleConsumerNextEvent(event) {
  if (!isKafkaConsumer) {
    return;
  }

  const isAutoRequest = Boolean(event?.detail && event.detail.auto === true);
  clearConsumerNextAutoPollTimer();
  consumerState.pendingRequest = true;
  consumerState.isAdvancing = true;
  syncConsumerControls();

  let requestSequence = null;
  try {
    const detail = resolveConsumerRequestDetail(event?.detail);
    const topic = detail.topic || consumerState.subscribedTopic || '';

    if (!consumerState.subscribed && !topic) {
      setStatus('Subscribe to a topic before requesting the next message.', 'err');
      return;
    }
    if (!topic) {
      setStatus('Select a topic before requesting the next message.', 'err');
      return;
    }
    if (!API_ENDPOINTS.next) {
      setStatus('Next endpoint is unavailable.', 'err');
      return;
    }

    const subscriptionId =
      normalizeConsumerSubscriptionInput(detail.subscription ?? detail.subscription_id) ||
      resolveConsumerSubscriptionId(false);
    if (subscriptionId) {
      detail.subscription = subscriptionId;
      consumerState.subscriptionId = subscriptionId;
    }

    requestSequence = consumerState.nextRequestSequence++;
    detail.topic = topic;
    if (!isAutoRequest) {
      setStatus('Requesting next message…', 'info');
    }
    const payload = buildConsumerRequestPayload(detail);
    const result = await postConsumerEndpoint(
      API_ENDPOINTS.next,
      payload,
      'fetch the next message'
    );
    if (!result.ok) {
      handleConsumerNextErrorResponse(result);
      return;
    }

    const body = result.body;
    if (body && typeof body === 'object') {
      const messageDetail = { ...body };
      messageDetail.requestSequence = requestSequence;
      if (messageDetail.topic === undefined && topic) {
        messageDetail.topic = topic;
      }
      if (detail.partition && messageDetail.partition === undefined) {
        messageDetail.partition = detail.partition;
      }
      const statusText =
        typeof messageDetail.status === 'string' ? messageDetail.status.trim().toLowerCase() : '';
      if (statusText === 'empty') {
        await handleConsumerMessageEvent({ detail: messageDetail });
        return;
      }
      dispatchConsumerEvent(CONSUMER_EVENT_NAMES.message, messageDetail);
    } else {
      setStatus('No messages available for the current subscription.', 'info');
    }
  } finally {
    consumerState.pendingRequest = false;
    consumerState.isAdvancing = false;
    syncConsumerControls();
  }
}
const clientPropsInput = document.getElementById('clientPropsFile');
const btnClientLoad = document.getElementById('btnClientLoad');
const btnConnect = document.getElementById('btnConnect');
const appPropsFileInput = document.getElementById('appPropsFile');
const btnAppPropsUse = document.getElementById('btnAppPropsUse');
const appPropsMessageCheckbox = document.getElementById('chkAppPropsMessageHeader');
const appPropsKafkaCheckbox = document.getElementById('chkAppPropsKafkaHeader');
const kafkaTopicInput = document.getElementById('kafkaTopic');
const kafkaTopicList = document.getElementById('kafkaTopicList');
const kafkaPartitionInput = document.getElementById('kafkaPartition');
const kafkaKeyInput = document.getElementById('kafkaKey');
const btnSubscribe = document.getElementById('btnSubscribe');
const btnNext = document.getElementById('btnNext');
const httpDebugTableBody = document.getElementById('httpDebugTableBody');
const HTTP_DEBUG_LIMIT = 10;
const HTTP_DEBUG_CAPTURE_METHODS = new Set(['GET', 'POST']);
const httpDebugState = {
  enabled: false,
  entries: [],
};
const kafkaTopicIsSelect = !!(
  kafkaTopicInput &&
  typeof kafkaTopicInput.tagName === 'string' &&
  kafkaTopicInput.tagName.toLowerCase() === 'select'
);
const kafkaTopicPlaceholderText = (() => {
  if (!kafkaTopicIsSelect || !kafkaTopicInput) {
    return '';
  }
  if (typeof kafkaTopicInput.querySelector === 'function') {
    const firstOption = kafkaTopicInput.querySelector('option');
    if (firstOption && typeof firstOption.textContent === 'string') {
      const text = firstOption.textContent.trim();
      return text || 'Select topic…';
    }
  }
  if (Array.isArray(kafkaTopicInput.options) && kafkaTopicInput.options.length > 0) {
    const first = kafkaTopicInput.options[0];
    if (first && typeof first.text === 'string' && first.text.trim()) {
      return first.text.trim();
    }
    if (first && typeof first.textContent === 'string' && first.textContent.trim()) {
      return first.textContent.trim();
    }
  }
  return 'Select topic…';
})();
const kafkaPartitionPlaceholderText = (() => {
  if (!kafkaPartitionInput) {
    return 'Partition (any)';
  }
  if (typeof kafkaPartitionInput.querySelector === 'function') {
    const firstOption = kafkaPartitionInput.querySelector('option');
    if (firstOption && typeof firstOption.textContent === 'string') {
      const text = firstOption.textContent.trim();
      return text || 'Partition (any)';
    }
  }
  if (Array.isArray(kafkaPartitionInput.options) && kafkaPartitionInput.options.length > 0) {
    const first = kafkaPartitionInput.options[0];
    if (first && typeof first.text === 'string' && first.text.trim()) {
      return first.text.trim();
    }
    if (first && typeof first.textContent === 'string' && first.textContent.trim()) {
      return first.textContent.trim();
    }
  }
  return 'Partition (any)';
})();
const appRoot = document.body || document.documentElement;
const dataset = appRoot?.dataset ? appRoot.dataset : {};
const httpDebugEnabledFlag =
  String(dataset.httpDebug || dataset.httpdebug || '').toLowerCase() === 'true';
httpDebugState.enabled = Boolean(httpDebugEnabledFlag && httpDebugTableBody);
if (httpDebugState.enabled) {
  installHttpDebugFetchInterceptor();
} else {
  httpDebugState.entries = [];
}
const API_ENDPOINTS = {
  load: dataset.endpointLoad || '/api/load',
  export: dataset.endpointExport || '/api/export',
  send: dataset.endpointSend || '/kafka-producer/api/send',
  appProperties: dataset.endpointAppProperties || '/kafka-producer/api/app-properties',
  subjects: dataset.endpointSubjects || '',
  session: dataset.endpointSession || '',
  topics: dataset.endpointTopics || '',
  topicDetails: dataset.endpointTopicDetails || '',
  subjectSchemas: dataset.endpointSubjectSchemas || '',
  schema: dataset.endpointSchema || '',
  consume: dataset.endpointConsume || '',
  subscribe: dataset.endpointSubscribe || '',
  unsubscribe: dataset.endpointUnsubscribe || '',
  next: dataset.endpointNext || '',
};
const appFlavor = (dataset.app || '').toString().toLowerCase();
const isKafkaProducer = appFlavor === 'kafka-producer';
const isKafkaConsumer = appFlavor === 'kafka-consumer';
const isRegistryViewer = appFlavor === 'registry-viewer';
const isSchemaStudio = appFlavor === 'schema-studio';
const usesRegistryIntegration = isRegistryViewer || isKafkaProducer || isKafkaConsumer;
const usesLegacyExport = isRegistryViewer || isSchemaStudio;
const usesKafkaWorkflow = isKafkaProducer || isKafkaConsumer;

if (bulkActionCountInput && !isKafkaConsumer) {
  const handleBulkActionCountInput = () => {
    syncBulkActionCountInputDisplay();
  };
  bulkActionCountInput.addEventListener('input', handleBulkActionCountInput);
  bulkActionCountInput.addEventListener('blur', handleBulkActionCountInput);
  syncBulkActionCountInputDisplay();
}

if (isKafkaProducer && kafkaTopicInput) {
  kafkaTopicInput.disabled = false;
  removeAttributeIfPossible(kafkaTopicInput, 'aria-disabled');
}
const CONSUMER_EVENT_NAMES = {
  subscribe: 'stream-weaver:consumer-subscribe',
  unsubscribe: 'stream-weaver:consumer-unsubscribe',
  next: 'stream-weaver:consumer-next',
  message: 'stream-weaver:consumer-message',
};
const CONSUMER_NEXT_AUTO_POLL_DELAY_MS = 60000;
const CONSUMER_MESSAGE_BUFFER_LIMIT = 100;
consumerState = {
  subscribed: false,
  fetchingTopics: false,
  isAdvancing: false,
  pendingRequest: false,
  topicMetadataPending: false,
  subscribedTopic: '',
  subscribedTopicId: null,
  selectedTopic: '',
  selectedTopicId: null,
  selectedPartition: '',
  partitionManuallySelected: false,
  groupId: '',
  canRequestNext: false,
  awaitingNextRecord: false,
  awaitingNextTimerId: null,
  awaitingNextPollMs: CONSUMER_NEXT_AUTO_POLL_DELAY_MS,
  topicPlaceholder: kafkaTopicPlaceholderText || 'Select topic…',
  messageBuffer: [],
  nextRequestSequence: 1,
  lastHandledRequestSequence: 0,
  msgNotifiedToJS: false,
  renderedMessageActive: false,
  renderedPreviewText: '',
  renderedPreviewTip: '',
  renderedMessageValue: null,
  renderedMessageId: null,
  subscriptionId: '',
};

if (typeof globalThis === 'object' && globalThis !== null) {
  globalThis.consumerState = consumerState;
}

if (kafkaPreviewModule && typeof kafkaPreviewModule.initKafkaPreview === 'function') {
  ({
    KAFKA_PREVIEW_PLACEHOLDER,
    KAFKA_PREVIEW_ERROR_TEXT,
    applyKafkaPreviewText,
    normaliseMessageIdValue,
    updateKafkaMessageIdLabel,
    clearKafkaPreview,
    updateKafkaPreviewTooltipVisibility,
    setKafkaPreviewTip,
    setKafkaPreviewPinned,
    cloneConsumerPreviewValue,
    stringifyJsonValue,
    stringifyConsumerPreviewValue,
    refreshKafkaConsumerPreview,
  } = kafkaPreviewModule.initKafkaPreview({
    kafkaMessagePreview,
    kafkaPreviewTooltip,
    kafkaMessageIdLabel,
    kafkaPreviewSection,
    kafkaPreviewToggle,
    consumerState,
    CURRENT,
    removeAttributeIfPossible,
  }));
}

if (typeof globalThis === 'object' && globalThis !== null) {
  globalThis.applyKafkaPreviewText = applyKafkaPreviewText;
  globalThis.clearKafkaPreview = clearKafkaPreview;
  globalThis.updateKafkaMessageIdLabel = updateKafkaMessageIdLabel;
  globalThis.setKafkaPreviewTip = setKafkaPreviewTip;
}

const primaryActionButton = usesLegacyExport ? btnExport || btnSend || null : btnSend || null;

function setButtonAvailability(button, enabled) {
  if (!button) {
    return;
  }
  const shouldEnable = Boolean(enabled);
  button.disabled = !shouldEnable;
  if (shouldEnable) {
    removeAttributeIfPossible(button, 'aria-disabled');
    return;
  }
  if (typeof button.setAttribute === 'function') {
    button.setAttribute('aria-disabled', 'true');
  }
}

function syncTreeDependentActionAvailability(treeReady) {
  const schemaLoaded = Boolean(CURRENT?.kind);
  const enableActions = Boolean(schemaLoaded && treeReady);

  if (btnRegenerate) {
    if (isKafkaConsumer) {
      btnRegenerate.disabled = true;
      btnRegenerate.setAttribute('aria-disabled', 'true');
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
const registrySubjectSelect = document.getElementById('registrySubject');
const registrySchemaSelect = document.getElementById('registrySchema');
const registryState = {
  sessionId: null,
  sessionMeta: null,
  propertiesText: null,
  lastLoadedFileName: '',
  availableTopics: [],
  topicPartitions: new Map(),
  topicDetailsByTopic: new Map(),
  clientProperties: {},
};

// ---------- Kafka topic & partition helpers ----------
function getKnownTopics() {
  return Array.isArray(registryState.availableTopics) ? registryState.availableTopics : [];
}

function findTopicEntryById(candidate) {
  const normalized = normalizeTopicIdValue(candidate);
  if (normalized === null) {
    return null;
  }
  const topics = getKnownTopics();
  return (
    topics.find((entry) => normalizeTopicIdValue(entry && entry.topic_id) === normalized) || null
  );
}

function findTopicEntryByName(name) {
  if (typeof name !== 'string') {
    return null;
  }
  const trimmed = name.trim();
  if (!trimmed) {
    return null;
  }
  const topics = getKnownTopics();
  return (
    topics.find((entry) => typeof entry?.topic_name === 'string' && entry.topic_name === trimmed) ||
    null
  );
}

function resolveTopicNameById(candidate) {
  const entry = findTopicEntryById(candidate);
  if (entry && typeof entry.topic_name === 'string') {
    return entry.topic_name;
  }
  return '';
}

function registrySubjectMatchesTopic(subject, topic) {
  const subjectIdValue = normalizeSubjectIdValue(subject);
  const topicKey = typeof topic === 'string' ? topic.trim() : '';
  if (subjectIdValue === null || !topicKey || !registrySubjectSelect) {
    return false;
  }

  const options = Array.from(registrySubjectSelect.options || []);
  const targetValue = String(subjectIdValue);
  return options.some((option) => option && option.value === targetValue);
}

function getSelectedRegistrySubjectOption() {
  return registrySubjectSelect?.selectedOptions?.[0] || null;
}

function getSelectedRegistrySubjectId() {
  const option = getSelectedRegistrySubjectOption();
  if (option) {
    const datasetId = option.dataset?.subjectId ?? option.value;
    const parsed = normalizeSubjectIdValue(datasetId);
    if (parsed !== null) {
      return parsed;
    }
  }
  if (registrySubjectSelect && typeof registrySubjectSelect.value === 'string') {
    const parsed = normalizeSubjectIdValue(registrySubjectSelect.value);
    if (parsed !== null) {
      return parsed;
    }
  }
  return null;
}

function getSelectedRegistrySubjectLabel() {
  const option = getSelectedRegistrySubjectOption();
  if (!option) {
    return '';
  }
  if (typeof option.dataset?.subjectName === 'string' && option.dataset.subjectName.trim()) {
    return option.dataset.subjectName.trim();
  }
  const text = (option.textContent || '').trim();
  return text || option.value || '';
}

function getSelectedRegistrySchemaOption() {
  return registrySchemaSelect?.selectedOptions?.[0] || null;
}

function getSelectedRegistrySchemaId() {
  const option = getSelectedRegistrySchemaOption();
  if (option && option.value) {
    return option.value.trim();
  }
  const value = typeof registrySchemaSelect?.value === 'string' ? registrySchemaSelect.value : '';
  return value.trim();
}

function getRegistrySchemaDisplayName(option) {
  if (!option) {
    return '';
  }
  if (
    typeof option.dataset?.schemaDisplayName === 'string' &&
    option.dataset.schemaDisplayName.trim()
  ) {
    return option.dataset.schemaDisplayName.trim();
  }
  return (option.textContent || '').trim();
}

function markSubjectManualSelection(isManual) {
  if (registrySubjectSelect && registrySubjectSelect.dataset) {
    registrySubjectSelect.dataset.manualSelection = isManual ? 'true' : 'false';
  }
}

function isRegistrySubjectManuallySelected() {
  if (!registrySubjectSelect || !registrySubjectSelect.dataset) {
    return false;
  }
  return registrySubjectSelect.dataset.manualSelection === 'true';
}

if (registrySubjectSelect && registrySubjectSelect.dataset) {
  if (registrySubjectSelect.dataset.manualSelection === undefined) {
    markSubjectManualSelection(false);
  }
}

function setRegistrySubjectDataset(key, value) {
  if (!registrySubjectSelect || !registrySubjectSelect.dataset) {
    return;
  }
  if (value === undefined || value === null || value === '') {
    delete registrySubjectSelect.dataset[key];
  } else {
    let normalized;
    if (Number.isFinite(value)) {
      normalized = String(Math.trunc(value));
    } else if (typeof value === 'bigint') {
      normalized = value.toString();
    } else {
      normalized = String(value);
    }
    registrySubjectSelect.dataset[key] = normalized;
  }
}

Object.defineProperty(registryState, 'selectedSubjectId', {
  configurable: true,
  enumerable: true,
  get() {
    const datasetId = registrySubjectSelect?.dataset?.selectedSubjectId;
    if (typeof datasetId === 'string') {
      const parsed = normalizeSubjectIdValue(datasetId);
      if (parsed !== null) {
        return parsed;
      }
    }
    return getSelectedRegistrySubjectId();
  },
  set(value) {
    setRegistrySubjectDataset('selectedSubjectId', value);
  },
});

Object.defineProperty(registryState, 'selectedSubject', {
  configurable: true,
  enumerable: true,
  get() {
    const datasetName = registrySubjectSelect?.dataset?.selectedSubjectName;
    if (typeof datasetName === 'string') {
      return datasetName;
    }
    return getSelectedRegistrySubjectLabel();
  },
  set(value) {
    setRegistrySubjectDataset('selectedSubjectName', value);
  },
});

Object.defineProperty(registryState, 'selectedSubjectLabel', {
  configurable: true,
  enumerable: true,
  get() {
    const datasetLabel = registrySubjectSelect?.dataset?.selectedSubjectName;
    if (typeof datasetLabel === 'string') {
      return datasetLabel;
    }
    return getSelectedRegistrySubjectLabel();
  },
  set(value) {
    setRegistrySubjectDataset('selectedSubjectName', value);
  },
});

Object.defineProperty(registryState, 'subjectByTopic', {
  configurable: true,
  enumerable: false,
  get() {
    return new Map();
  },
  set() {},
});

Object.defineProperty(registryState, 'topicSubjectsByTopic', {
  configurable: true,
  enumerable: false,
  get() {
    return new Map();
  },
  set() {},
});

function inferRegistrySubjectForTopic(topic) {
  const topicKey = typeof topic === 'string' ? topic.trim() : '';
  if (!topicKey || !registrySubjectSelect) {
    return '';
  }

  const options = Array.from(registrySubjectSelect.options || []).filter(
    (option) => option && option.value
  );
  if (options.length === 0) {
    return '';
  }

  const selected = registrySubjectSelect.selectedOptions?.[0];
  if (selected && selected.value) {
    return selected.value;
  }

  return options[0].value;
}

function resetKafkaPartitionSelect() {
  if (!kafkaPartitionInput) {
    return;
  }
  kafkaPartitionInput.innerHTML = '';
  const option = document.createElement('option');
  option.value = '';
  option.textContent = kafkaPartitionPlaceholderText || 'Partition (any)';
  option.selected = true;
  kafkaPartitionInput.appendChild(option);
  kafkaPartitionInput.value = '';
  kafkaPartitionInput.disabled = true;
  kafkaPartitionInput.setAttribute('aria-disabled', 'true');
  if (isKafkaConsumer && consumerState) {
    consumerState.selectedPartition = '';
    consumerState.partitionManuallySelected = false;
  }
}

function populateKafkaTopicDatalist(topics) {
  if (!kafkaTopicInput) {
    return;
  }
  const source = Array.isArray(topics) ? topics : [];
  const seenIds = new Set();
  const normalizedTopics = [];

  source.forEach((entry) => {
    if (!entry) {
      return;
    }
    if (typeof entry === 'object') {
      const topicId = normalizeTopicIdValue(entry.topic_id ?? entry.topicId ?? entry.id);
      if (topicId === null || seenIds.has(topicId)) {
        return;
      }
      seenIds.add(topicId);
      const topicName =
        typeof entry.topic_name === 'string' && entry.topic_name.trim()
          ? entry.topic_name.trim()
          : typeof entry.name === 'string' && entry.name.trim()
            ? entry.name.trim()
            : '';
      normalizedTopics.push({ id: topicId, name: topicName });
      return;
    }
    if (typeof entry === 'string') {
      const byName = findTopicEntryByName(entry);
      if (byName) {
        const topicId = normalizeTopicIdValue(byName.topic_id);
        if (topicId !== null && !seenIds.has(topicId)) {
          seenIds.add(topicId);
          normalizedTopics.push({ id: topicId, name: byName.topic_name || '' });
        }
        return;
      }
      const topicId = normalizeTopicIdValue(entry);
      if (topicId !== null && !seenIds.has(topicId)) {
        seenIds.add(topicId);
        normalizedTopics.push({ id: topicId, name: resolveTopicNameById(topicId) });
      }
    }
  });

  if (kafkaTopicIsSelect) {
    const previousId = normalizeTopicIdValue(kafkaTopicInput.value);
    kafkaTopicInput.innerHTML = '';
    const placeholderOption = document.createElement('option');
    placeholderOption.value = '';
    placeholderOption.disabled = true;
    placeholderOption.selected = true;
    const placeholderText =
      consumerState && typeof consumerState.topicPlaceholder === 'string'
        ? consumerState.topicPlaceholder
        : kafkaTopicPlaceholderText || 'Select topic…';
    placeholderOption.textContent = placeholderText;
    kafkaTopicInput.appendChild(placeholderOption);

    let matchedValue = null;
    normalizedTopics.forEach((topic) => {
      const opt = document.createElement('option');
      opt.value = String(topic.id);
      opt.textContent = topic.name || `Topic ${topic.id}`;
      opt.dataset.topicName = topic.name || '';
      kafkaTopicInput.appendChild(opt);
      if (previousId !== null && topic.id === previousId) {
        matchedValue = String(topic.id);
      }
    });

    if (matchedValue !== null) {
      kafkaTopicInput.value = matchedValue;
      placeholderOption.selected = false;
    } else if (
      consumerState &&
      consumerState.selectedTopicId !== null &&
      consumerState.selectedTopicId !== undefined
    ) {
      const desiredValue = String(consumerState.selectedTopicId);
      const matchingOption = Array.from(kafkaTopicInput.options || []).find(
        (opt) => opt && opt.value === desiredValue
      );
      if (matchingOption) {
        kafkaTopicInput.value = desiredValue;
        placeholderOption.selected = false;
      }
    }
    return;
  }

  if (!kafkaTopicList) {
    return;
  }
  kafkaTopicList.innerHTML = '';
  normalizedTopics.forEach((topic) => {
    const opt = document.createElement('option');
    opt.value = String(topic.id);
    if (topic.name) {
      opt.label = topic.name;
      opt.dataset.topicName = topic.name;
    }
    kafkaTopicList.appendChild(opt);
  });
}

function resetKafkaTopicSuggestions({ clearInput = false } = {}) {
  if (!kafkaTopicInput) {
    return;
  }

  const topics = Array.isArray(registryState.availableTopics) ? registryState.availableTopics : [];
  const hasTopics = topics.length > 0;

  if (!hasTopics) {
    populateKafkaTopicDatalist([]);
    resetKafkaPartitionSelect();
  } else if (clearInput && kafkaPartitionInput) {
    kafkaPartitionInput.value = '';
    kafkaPartitionInput.disabled = true;
    kafkaPartitionInput.setAttribute('aria-disabled', 'true');
  }

  if (kafkaTopicIsSelect) {
    if (clearInput) {
      kafkaTopicInput.value = '';
    }
    if (isKafkaConsumer && consumerState) {
      consumerState.selectedTopic = '';
      consumerState.selectedTopicId = null;
    }
    return;
  }

  if (clearInput) {
    kafkaTopicInput.value = '';
    if (isKafkaConsumer && consumerState) {
      consumerState.selectedTopic = '';
      consumerState.selectedTopicId = null;
    }
  }
}

function populateKafkaPartitionOptionsForTopic(topic) {
  if (!kafkaPartitionInput) {
    return;
  }

  const topicKey = normalizeTopicIdValue(topic);
  const partitionsMap =
    registryState && registryState.topicPartitions instanceof Map
      ? registryState.topicPartitions
      : null;
  const resolvedPartitionCount = (() => {
    if (topicKey === null || !partitionsMap || !partitionsMap.has(topicKey)) {
      return null;
    }
    const rawCount = partitionsMap.get(topicKey);
    if (Number.isInteger(rawCount)) {
      return rawCount;
    }
    const parsed = Number(rawCount);
    return Number.isInteger(parsed) ? parsed : null;
  })();

  const previousValue =
    typeof kafkaPartitionInput.value === 'string' ? kafkaPartitionInput.value : '';

  kafkaPartitionInput.innerHTML = '';
  const placeholder = document.createElement('option');
  placeholder.value = '';
  placeholder.textContent = kafkaPartitionPlaceholderText || 'Partition (any)';
  placeholder.selected = true;
  kafkaPartitionInput.appendChild(placeholder);

  const disablePartitionSelect = () => {
    kafkaPartitionInput.disabled = true;
    kafkaPartitionInput.setAttribute('aria-disabled', 'true');
    kafkaPartitionInput.value = '';
    placeholder.selected = true;
    if (isKafkaConsumer && consumerState) {
      consumerState.selectedPartition = '';
      consumerState.partitionManuallySelected = false;
    }
  };

  if (
    topicKey === null ||
    !Number.isInteger(resolvedPartitionCount) ||
    resolvedPartitionCount <= 1
  ) {
    disablePartitionSelect();
    return;
  }

  for (let index = 0; index < resolvedPartitionCount; index += 1) {
    const opt = document.createElement('option');
    opt.value = String(index);
    opt.textContent = `Partition ${index}`;
    kafkaPartitionInput.appendChild(opt);
  }

  kafkaPartitionInput.disabled = false;
  removeAttributeIfPossible(kafkaPartitionInput, 'aria-disabled');

  let desiredValue = '';
  if (
    previousValue &&
    Array.from(kafkaPartitionInput.options || []).some((opt) => opt && opt.value === previousValue)
  ) {
    desiredValue = previousValue;
  }

  if (desiredValue) {
    kafkaPartitionInput.value = desiredValue;
    placeholder.selected = false;
  } else {
    kafkaPartitionInput.value = '';
    placeholder.selected = true;
  }

  if (isKafkaConsumer && consumerState) {
    consumerState.selectedPartition = kafkaPartitionInput.value.trim();
    if (!desiredValue) {
      consumerState.partitionManuallySelected = false;
    }
  }
}

function refreshKafkaPartitionForTopicInput() {
  if (!kafkaPartitionInput) {
    return;
  }
  const topicIdValue = getSelectedKafkaTopicId();
  populateKafkaPartitionOptionsForTopic(topicIdValue);
}

const appPropsState = {
  raw: null,
  json: null,
  avro: null,
  sourceFormat: '',
  index: new Map(),
  fileName: '',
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
    mergedFormState.descendantIndex instanceof Map &&
    recordSummaryState.descendantsByPath instanceof Map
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
      const ancestorKey = segments.slice(0, i).map(escapePathSegment).join('.');
      if (mergedFormState.recordInputs.has(ancestorKey)) {
        targets.add(ancestorKey);
      }
    }
  }

  targets.forEach((recordPath) => {
    const snapshotJson = buildRecordSnapshotJson(recordPath, {
      controlsByPath,
      specByPath,
    });
    mergedFormState.recordSnapshots.set(recordPath, snapshotJson);
    const input = mergedFormState.recordInputs.get(recordPath);
    if (input) {
      if (!input.dataset) {
        input.dataset = {};
      }
      input.dataset.snapshot = snapshotJson;
      if (mergedFormState.nullSelectionByPath.get(recordPath) !== 'null') {
        input.value = snapshotJson;
      }
    }
  });

  refreshRecordSummarySnapshots();
}

const STATUS_READY_TEXT = 'Ready.';
const CONSUMER_LOCAL_EDIT_STATUS_TEXT = 'Message content altered locally';

if (kafkaTopicInput && typeof kafkaTopicInput.addEventListener === 'function') {
  if (isKafkaProducer) {
    kafkaTopicInput.addEventListener('input', () => {
      refreshKafkaPartitionForTopicInput();
    });
  }
  kafkaTopicInput.addEventListener('change', async () => {
    const nextTopic = getSelectedKafkaTopic();
    const nextTopicId = getSelectedKafkaTopicId();
    try {
      await updateSubjectsForTopic(nextTopicId);
    } catch (err) {
      console.error('Failed to prepare subjects for topic:', err);
      const topicLabel = nextTopic ? ` “${nextTopic}”` : '';
      setStatus(`Failed to load topic metadata${topicLabel}.`, 'err');
    }

    populateKafkaPartitionOptionsForTopic(nextTopicId);
    if (isKafkaConsumer) {
      consumerState.awaitingNextRecord = false;
      if (!consumerState.subscribed) {
        consumerState.selectedTopic = nextTopic;
        if (Number.isFinite(nextTopicId)) {
          consumerState.selectedTopicId = nextTopicId;
        }
      }

      if (isRegistrySubjectManuallySelected()) {
        const selectedSubjectId = getSelectedRegistrySubjectId();
        if (!registrySubjectMatchesTopic(selectedSubjectId, nextTopic)) {
          if (registrySubjectSelect) {
            registrySubjectSelect.value = '';
            markSubjectManualSelection(false);
          }
        }
      }
    } else if (isRegistrySubjectManuallySelected()) {
      if (registrySubjectSelect) {
        registrySubjectSelect.value = '';
        markSubjectManualSelection(false);
      }
    }

    syncConsumerControls();
  });
}

if (kafkaPartitionInput && typeof kafkaPartitionInput.addEventListener === 'function') {
  kafkaPartitionInput.addEventListener('change', () => {
    if (isKafkaConsumer) {
      const value =
        typeof kafkaPartitionInput.value === 'string' ? kafkaPartitionInput.value.trim() : '';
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

function summarizeKafkaAck(kafkaAck) {
  if (!kafkaAck || typeof kafkaAck !== 'object') return '';

  const status = typeof kafkaAck.status === 'string' ? kafkaAck.status.toLowerCase() : '';
  const topic = typeof kafkaAck.topic === 'string' && kafkaAck.topic ? kafkaAck.topic : '';
  let partition = null;
  if (Number.isInteger(kafkaAck.partition)) {
    partition = Math.trunc(kafkaAck.partition);
  } else if (typeof kafkaAck.partition === 'number' && Number.isFinite(kafkaAck.partition)) {
    partition = Math.trunc(kafkaAck.partition);
  }
  const offset =
    typeof kafkaAck.offset === 'number' && Number.isFinite(kafkaAck.offset)
      ? kafkaAck.offset
      : null;
  const reason = typeof kafkaAck.reason === 'string' ? kafkaAck.reason : '';
  const backend = typeof kafkaAck.backend === 'string' && kafkaAck.backend ? kafkaAck.backend : '';

  const detailParts = [];
  if (topic) detailParts.push(`topic “${topic}”`);
  if (partition !== null) detailParts.push(`partition ${partition}`);
  if (offset !== null) detailParts.push(`offset ${offset}`);
  const details = detailParts.join(', ');
  const backendText = backend ? ` via ${backend}` : '';

  switch (status) {
    case 'delivered':
      if (details) return `Kafka delivery${backendText} to ${details}.`;
      return `Kafka delivery${backendText} succeeded.`;
    case 'timeout':
      return `Kafka delivery${backendText} timed out${reason ? ` (${reason})` : ''}.`;
    case 'skipped':
    case 'disabled':
      return `Kafka delivery skipped${reason ? ` (${reason})` : ''}.`;
    case 'error':
      return `Kafka delivery failed${reason ? ` (${reason})` : ''}.`;
    default:
      if (details) return `Kafka delivery details: ${details}.`;
      if (status) return `Kafka delivery status: ${status}.`;
      return '';
  }
}

function buildAckMessages(ack) {
  const messages = [];
  if (!ack || typeof ack !== 'object') return messages;

  const kafkaSource = ack && typeof ack.kafka === 'object' && ack.kafka !== null ? ack.kafka : ack;
  const kafkaMessage = summarizeKafkaAck(kafkaSource);
  if (kafkaMessage) messages.push(kafkaMessage);

  return messages;
}

function assessKafkaAckStatus(kafkaAck) {
  if (!kafkaAck || typeof kafkaAck !== 'object') return 'ok';

  const status = typeof kafkaAck.status === 'string' ? kafkaAck.status.toLowerCase() : '';
  if (['error', 'timeout', 'skipped', 'disabled'].includes(status)) {
    return 'err';
  }
  return 'ok';
}

const SVG_ICON_LIBRARY = Object.freeze({
  text: '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M3 4h10M3 8h8M3 12h6" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"/></svg>',
  hash: '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M6 3.2v9.6M10 3.2v9.6M3.2 6.4h9.6M3.2 9.6h9.6" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"/></svg>',
  check:
    '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M4.5 8.5l2.5 2.5 4.5-5.5" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/></svg>',
  list: '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><circle cx="4" cy="4.5" r="1" fill="currentColor"/><circle cx="4" cy="8" r="1" fill="currentColor"/><circle cx="4" cy="11.5" r="1" fill="currentColor"/><path d="M6.5 4.5h6.5M6.5 8h6.5M6.5 11.5h6.5" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"/></svg>',
  brackets:
    '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M6 3H4v10h2M10 3h2v10h-2" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/></svg>',
  braces:
    '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M7 3c-1.6 0-2.5 1-2.5 2.5v1.2c0 .8-.7 1.3-1.5 1.3.8 0 1.5.5 1.5 1.3v1.2C4.5 12 5.4 13 7 13M9 3c1.6 0 2.5 1 2.5 2.5v1.2c0 .8.7 1.3 1.5 1.3-.8 0-1.5.5-1.5 1.3v1.2C11.5 12 10.6 13 9 13" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"/></svg>',
  bits: '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><rect x="3.5" y="3.5" width="9" height="9" rx="1.6" ry="1.6" fill="none" stroke="currentColor" stroke-width="1.3"/><path d="M8 3.5v9" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round"/><path d="M3.5 8h9" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round"/></svg>',
  star: '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M8 2.5l1.6 3.3 3.6.5-2.6 2.5.6 3.7L8 11.6l-2.6 1.4.6-3.7-2.6-2.5 3.6-.5z" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round" stroke-linejoin="round"/></svg>',
  tag: '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M4.2 6.6l4.3-4.1H12v3.5l-4.1 4.3-4.3-3.7z" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round" stroke-linejoin="round"/><circle cx="10.6" cy="4.4" r="0.9" fill="currentColor"/></svg>',
  arrowDown:
    '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M8 4v8M5 9l3 3 3-3" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/></svg>',
  arrowUp:
    '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M8 12V4M5 7l3-3 3 3" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/></svg>',
  arrowLeft:
    '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M12 8H4M9 5l-3 3 3 3" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/></svg>',
  arrowRight:
    '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M4 8h8M7 5l3 3-3 3" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/></svg>',
  wave: '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M2.5 9c1.2-3 2.4 3 3.6 0s2.4 3 3.6 0 2.4 3 3.6 0" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/></svg>',
  layers:
    '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M4 7l4-3 4 3-4 3-4-3z" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round" stroke-linejoin="round"/><path d="M4.8 9.8l3.2 2.4 3.2-2.4" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round" stroke-linejoin="round"/></svg>',
  slashCircle:
    '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><circle cx="8" cy="8" r="4.8" fill="none" stroke="currentColor" stroke-width="1.4"/><path d="M5.1 5.1l5.8 5.8" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"/></svg>',
  question:
    '<svg viewBox="0 0 16 16" aria-hidden="true" focusable="false"><circle cx="8" cy="8" r="5.2" fill="none" stroke="currentColor" stroke-width="1.3"/><path d="M8 9.4c0-1.1 1.5-1.2 1.5-2.6 0-.9-.7-1.6-1.5-1.6s-1.5.7-1.5 1.6" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round" stroke-linejoin="round"/><circle cx="8" cy="11.8" r="0.8" fill="currentColor"/></svg>',
});

const CHIP_ICON_MAP = Object.freeze({
  def: 'star',
  fmt: 'tag',
  min: 'arrowDown',
  max: 'arrowUp',
  minL: 'arrowLeft',
  maxL: 'arrowRight',
  pat: 'wave',
  lt: 'layers',
  null: 'slashCircle',
  const: 'tag',
});

const CHIP_LABEL_MAP = Object.freeze({
  def: 'Default value',
  fmt: 'Format',
  min: 'Minimum',
  max: 'Maximum',
  minL: 'Minimum length',
  maxL: 'Maximum length',
  pat: 'Pattern',
  lt: 'Logical type',
  null: 'Nullable',
  const: 'Constant value',
});

const COMPOUND_TYPE_NAMES = new Set(['object', 'array', 'map', 'list', 'record', 'union']);
const SCHEMA_SUMMARY_MAX_DEPTH = 4;
const SCHEMA_SUMMARY_MAX_CHILDREN = 8;

function injectSvgIcon(target, iconName, fallbackText) {
  if (!target) return;
  let resolved = iconName && SVG_ICON_LIBRARY[iconName] ? iconName : null;
  if (!resolved && SVG_ICON_LIBRARY.question) {
    resolved = 'question';
  }
  if (resolved) {
    target.innerHTML = SVG_ICON_LIBRARY[resolved];
    target.setAttribute('data-icon', resolved);
    return;
  }
  target.innerHTML = '';
  target.textContent = fallbackText || '';
  if (fallbackText) {
    target.setAttribute('data-icon', 'text');
  }
}

function iconNameForType(primaryType, { isEnum = false, normalizedTypes = [] } = {}) {
  if (isEnum) return 'list';
  const type = (primaryType || '').toLowerCase();
  if (type === 'string') return 'text';
  if (type === 'boolean') return 'check';
  if (type === 'array') return 'brackets';
  if (type === 'object' || type === 'record' || type === 'map') return 'braces';
  if (type === 'bytes' || type === 'fixed') return 'bits';
  if (type === 'null') return 'slashCircle';
  if (type === 'enum') return 'list';
  if (['number', 'integer', 'int', 'long', 'float', 'double', 'decimal'].includes(type)) {
    return 'hash';
  }

  const lowerTypes = Array.isArray(normalizedTypes) ? normalizedTypes : [];
  if (lowerTypes.includes('array')) return 'brackets';
  if (lowerTypes.some((t) => ['object', 'record', 'map'].includes(t))) {
    return 'braces';
  }
  if (
    lowerTypes.some((t) =>
      ['number', 'integer', 'int', 'long', 'float', 'double', 'decimal'].includes(t)
    )
  ) {
    return 'hash';
  }
  if (lowerTypes.includes('boolean')) return 'check';
  if (lowerTypes.some((t) => t === 'bytes' || t === 'fixed')) return 'bits';

  return 'question';
}

// ---------- Validation regex defaults ----------
const RX_INTEGER = /^-?(?:0|[1-9]\d*)$/;
const RX_SIGNED_INTEGER = /^[+-]?(?:0|[1-9]\d*)$/;
const BIGINT_MIN_SAFE = BigInt(Number.MIN_SAFE_INTEGER);
const BIGINT_MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);
const RX_NON_NEGATIVE_INTEGER = /^(?:0|[1-9]\d*)$/;
const RX_NUMBER = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/;
const RX_DECIMAL = /^-?(?:0|[1-9]\d*)(?:\.\d+)?$/;
const RX_DECIMAL_OR_HEX = /^(?:-?(?:0|[1-9]\d*)(?:\.\d+)?|(?:[0-9A-Fa-f]{2})(?: [0-9A-Fa-f]{2})*)$/;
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
const RX_DATETIME =
  /^(?:\d{4})-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/;
const RX_IPV4 =
  /^(?:25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)(?:\.(?:25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)){3}$/;
const RX_IPV6 =
  /^((?:[A-Fa-f0-9]{1,4}:){7}[A-Fa-f0-9]{1,4}|(?:[A-Fa-f0-9]{1,4}:){1,7}:|(?:[A-Fa-f0-9]{1,4}:){1,6}:[A-Fa-f0-9]{1,4}|(?:[A-Fa-f0-9]{1,4}:){1,5}(?::[A-Fa-f0-9]{1,4}){1,2}|(?:[A-Fa-f0-9]{1,4}:){1,4}(?::[A-Fa-f0-9]{1,4}){1,3}|(?:[A-Fa-f0-9]{1,4}:){1,3}(?::[A-Fa-f0-9]{1,4}){1,4}|(?:[A-Fa-f0-9]{1,4}:){1,2}(?::[A-Fa-f0-9]{1,4}){1,5}|[A-Fa-f0-9]{1,4}:(?::[A-Fa-f0-9]{1,4}){1,6}|:(?::[A-Fa-f0-9]{1,4}){1,7}|::(?:ffff(?::0{1,4}){0,1}:){0,1}(?:25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)(?:\.(?:25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)){3})$/;
const RX_EMAIL = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const RX_HOSTNAME =
  /^(?=.{1,253}$)(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)(?:\.(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?))*$/;
const RX_URI = /^[A-Za-z][A-Za-z0-9+.-]*:[^\s]+$/;
const RX_IRI_REFERENCE =
  /^(?:[A-Za-z][A-Za-z0-9+.-]*:)?(?:\/\/[^\u0000-\u001F\s/?#]*)?[^\u0000-\u001F\s?#]*(?:\?[^\u0000-\u001F\s#]*)?(?:#[^\u0000-\u001F\s]*)?$/u;
const RX_DURATION =
  /^[-+]?P(?=.*\d)(?:\d+W|(?:(\d+Y)?(\d+M)?(\d+D)?(?:T(\d+H)?(\d+M)?(\d+(?:\.\d+)?S)?)?))$/i;
const RX_UPPER_SNAKE = /^[A-Z]+(?:_[A-Z]+)*$/;
const RX_ULID = /^[0-9A-HJKMNP-TV-Z]{26}$/;

const SUPPORTS_REGEX_V_FLAG = (() => {
  try {
    new RegExp('', 'v');
    return true;
  } catch {
    return false;
  }
})();

const SUPPORTS_REGEX_U_FLAG = (() => {
  try {
    new RegExp('', 'u');
    return true;
  } catch {
    return false;
  }
})();

const INFO_INTEGER = { regex: RX_INTEGER, description: 'an integer' };
const INFO_NUMBER = { regex: RX_NUMBER, description: 'a number' };
const INFO_DECIMAL = { regex: RX_DECIMAL, description: 'a decimal number' };
const INFO_BOOLEAN = { regex: RX_BOOLEAN, description: 'true or false' };
const INFO_BASE64 = {
  regex: RX_BASE64,
  description: 'a base64-encoded string',
};
const INFO_HEX_BYTES = {
  regex: RX_HEX_SPACED,
  description: 'a spaced hexadecimal string (e.g. "0A FF")',
};
const INFO_UUID = { regex: RX_UUID, description: 'a valid UUID' };
const INFO_DATE = {
  regex: RX_DATE,
  description: 'a valid calendar date (YYYY-MM-DD)',
};
const INFO_TIME = { regex: RX_TIME, description: 'a valid time (HH:MM:SS)' };
const INFO_TIME_MILLIS = {
  regex: RX_TIME_MILLIS,
  description: 'a valid time with millisecond precision',
};
const INFO_TIME_MICROS = {
  regex: RX_TIME_MICROS,
  description: 'a valid time with microsecond precision',
};
const INFO_TIME_NANOS = {
  regex: RX_TIME_NANOS,
  description: 'a valid time with nanosecond precision',
};
const INFO_DATETIME = {
  regex: RX_DATETIME,
  description: 'a valid RFC 3339 timestamp',
};
const INFO_IPV4 = { regex: RX_IPV4, description: 'a valid IPv4 address' };
const INFO_IPV6 = { regex: RX_IPV6, description: 'a valid IPv6 address' };
const INFO_EMAIL = { regex: RX_EMAIL, description: 'a valid email address' };
const INFO_HOSTNAME = { regex: RX_HOSTNAME, description: 'a valid hostname' };
const INFO_URI = { regex: RX_URI, description: 'a valid URI' };
const INFO_URL = { regex: RX_URI, description: 'a valid URL' };
const INFO_IRI_REFERENCE = {
  regex: RX_IRI_REFERENCE,
  description: 'a valid IRI reference',
};
const INFO_ULID = {
  regex: RX_ULID,
  description: 'a valid ULID (26 Crockford base32 characters)',
};
const INFO_DURATION = {
  regex: RX_DURATION,
  description: 'a valid ISO 8601 duration',
};
const INFO_INTEGER_TS_MILLIS = {
  regex: RX_INTEGER,
  description: 'an integer timestamp (milliseconds since epoch)',
};
const INFO_INTEGER_TS_MICROS = {
  regex: RX_INTEGER,
  description: 'an integer timestamp (microseconds since epoch)',
};
const INFO_INTEGER_TIME_MILLIS = {
  regex: RX_NON_NEGATIVE_INTEGER,
  description: 'a non-negative time value in milliseconds',
};
const INFO_INTEGER_TIME_MICROS = {
  regex: RX_NON_NEGATIVE_INTEGER,
  description: 'a non-negative time value in microseconds',
};
const INFO_INTEGER_TS_NANOS = {
  regex: RX_INTEGER,
  description: 'an integer timestamp (nanoseconds since epoch)',
};
const INFO_INTEGER_TIME_NANOS = {
  regex: RX_NON_NEGATIVE_INTEGER,
  description: 'a non-negative time value in nanoseconds',
};
const INFO_BASE64_BINARY = {
  regex: RX_BASE64,
  description: 'a base64-encoded binary string',
};
const INFO_BASE64_DECIMAL = {
  regex: RX_BASE64,
  description: 'a base64-encoded decimal',
};
const INFO_BASE64_DURATION = {
  regex: RX_BASE64,
  description: 'a base64-encoded duration',
};
const INFO_HEX_DURATION = {
  regex: RX_HEX_SPACED,
  description: 'a 12-byte duration (months/days/millis) in spaced hexadecimal',
};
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
    'string:byte': INFO_BASE64,
    'string:binary': INFO_BASE64_BINARY,
    'string:email': INFO_EMAIL,
    'string:uri': INFO_URI,
    'string:url': INFO_URL,
    'string:uri-reference': INFO_URI,
    'string:date-time': INFO_DATETIME,
    'string:datetime': INFO_DATETIME,
    'string:date': INFO_DATE,
    'string:time': INFO_TIME,
    'string:duration': INFO_DURATION,
    'string:hostname': INFO_HOSTNAME,
    'string:ipv4': INFO_IPV4,
    'string:ipv6': INFO_IPV6,
    'string:uuid': INFO_UUID,
    'string:ulid': INFO_ULID,
    'string:iri': INFO_IRI_REFERENCE,
    'string:iri-reference': INFO_IRI_REFERENCE,
  },
  typeLogicalType: {
    'string:uuid': INFO_UUID,
    'string:date': INFO_DATE,
    'int:date': INFO_INTEGER,
    'long:date': INFO_INTEGER,
    'string:time-millis': INFO_TIME_MILLIS,
    'string:time-micros': INFO_TIME_MICROS,
    'string:time-nanos': INFO_TIME_NANOS,
    'int:time-millis': INFO_INTEGER_TIME_MILLIS,
    'long:time-millis': INFO_INTEGER_TIME_MILLIS,
    'int:time-micros': INFO_INTEGER_TIME_MICROS,
    'long:time-micros': INFO_INTEGER_TIME_MICROS,
    'int:time-nanos': INFO_INTEGER_TIME_NANOS,
    'long:time-nanos': INFO_INTEGER_TIME_NANOS,
    'string:timestamp-millis': INFO_DATETIME,
    'string:local-timestamp-millis': INFO_DATETIME,
    'string:timestamp-micros': INFO_DATETIME,
    'string:local-timestamp-micros': INFO_DATETIME,
    'string:timestamp-nanos': INFO_DATETIME,
    'string:local-timestamp-nanos': INFO_DATETIME,
    'long:timestamp-millis': INFO_INTEGER_TS_MILLIS,
    'int:timestamp-millis': INFO_INTEGER_TS_MILLIS,
    'long:local-timestamp-millis': INFO_INTEGER_TS_MILLIS,
    'int:local-timestamp-millis': INFO_INTEGER_TS_MILLIS,
    'long:timestamp-micros': INFO_INTEGER_TS_MICROS,
    'int:timestamp-micros': INFO_INTEGER_TS_MICROS,
    'long:local-timestamp-micros': INFO_INTEGER_TS_MICROS,
    'int:local-timestamp-micros': INFO_INTEGER_TS_MICROS,
    'long:timestamp-nanos': INFO_INTEGER_TS_NANOS,
    'int:timestamp-nanos': INFO_INTEGER_TS_NANOS,
    'long:local-timestamp-nanos': INFO_INTEGER_TS_NANOS,
    'int:local-timestamp-nanos': INFO_INTEGER_TS_NANOS,
    'string:decimal': ({ spec }) => decimalPatternInfoForSpec(spec),
    'bytes:decimal': ({ spec }) => decimalPatternInfoForSpec(spec),
    'fixed:decimal': ({ spec }) => decimalPatternInfoForSpec(spec),
    'decimal:decimal': ({ spec }) => decimalPatternInfoForSpec(spec),
    'string:duration': INFO_DURATION,
    'bytes:duration': INFO_HEX_DURATION,
    'fixed:duration': INFO_HEX_DURATION,
  },
});

function resolveDefaultRegexInfo(spec, type, fmt, logicalType) {
  if (!spec) return null;
  const ctx = { spec, type, format: fmt, logicalType };

  if (logicalType) {
    const ltKey = `${type}:${logicalType}`;
    const ltEntry = DEFAULT_PATTERN_CATALOG.typeLogicalType[ltKey];
    if (ltEntry) {
      return typeof ltEntry === 'function' ? ltEntry(ctx) : ltEntry;
    }
  }

  if (fmt) {
    const fmtKey = `${type}:${fmt}`;
    const fmtEntry = DEFAULT_PATTERN_CATALOG.typeFormat[fmtKey];
    if (fmtEntry) {
      return typeof fmtEntry === 'function' ? fmtEntry(ctx) : fmtEntry;
    }
  }

  const typeEntry = DEFAULT_PATTERN_CATALOG.type[type];
  if (typeEntry) {
    return typeof typeEntry === 'function' ? typeEntry(ctx) : typeEntry;
  }

  return null;
}

function matchesDefaultPattern(info, rawValue, trimmedValue) {
  if (!info) return true;
  if (rawValue !== trimmedValue) return false;
  return info.regex.test(trimmedValue);
}

function safeCompileRegex(pattern) {
  if (typeof pattern !== 'string' || pattern === '') return null;
  try {
    return new RegExp(pattern);
  } catch {
    return null;
  }
}

function patternValidForInput(pattern) {
  if (typeof pattern !== 'string' || pattern === '') return false;
  if (SUPPORTS_REGEX_V_FLAG) {
    try {
      new RegExp(pattern, 'v');
    } catch {
      return false;
    }
  } else if (SUPPORTS_REGEX_U_FLAG) {
    try {
      new RegExp(pattern, 'u');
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
  if (typeof str !== 'string') return null;
  if (str.length % 4 !== 0) return null;
  let padding = 0;
  if (str.endsWith('==')) padding = 2;
  else if (str.endsWith('=')) padding = 1;
  return (str.length / 4) * 3 - padding;
}

const RX_ASCII_WHITESPACE = /[\t\n\f\r\v ]+/g;

function decodeBase64ToBytes(str) {
  const raw = typeof str === 'string' ? str.trim() : '';
  if (raw === '') return [];

  const segments = [];
  if (/base64:/i.test(raw)) {
    const sanitized = raw.replace(RX_ASCII_WHITESPACE, '');
    if (sanitized === '') {
      throw new Error('Invalid base64 alphabet');
    }
    const lower = sanitized.toLowerCase();
    let cursor = 0;
    while (cursor < sanitized.length) {
      const prefixIndex = lower.indexOf('base64:', cursor);
      if (prefixIndex === -1) {
        const leftover = sanitized.slice(cursor);
        if (leftover !== '') {
          throw new Error('Invalid base64 alphabet');
        }
        break;
      }
      if (prefixIndex !== cursor) {
        throw new Error('Invalid base64 alphabet');
      }
      const segmentStart = prefixIndex + 7;
      const nextPrefix = lower.indexOf('base64:', segmentStart);
      const segment =
        nextPrefix === -1
          ? sanitized.slice(segmentStart)
          : sanitized.slice(segmentStart, nextPrefix);
      if (segment === '') {
        throw new Error('Invalid base64 alphabet');
      }
      segments.push(segment);
      if (nextPrefix === -1) {
        cursor = sanitized.length;
      } else {
        cursor = nextPrefix;
      }
    }
  } else {
    const collapsed = raw.replace(RX_ASCII_WHITESPACE, '');
    if (collapsed !== '') {
      segments.push(collapsed);
    }
  }

  if (segments.length === 0) {
    return [];
  }

  const output = [];
  segments.forEach((payload) => {
    if (payload.length % 4 !== 0) {
      throw new Error('Invalid base64 length');
    }
    if (!/^[A-Za-z0-9+/]+={0,2}$/.test(payload)) {
      throw new Error('Invalid base64 alphabet');
    }

    if (typeof atob === 'function') {
      const binary = atob(payload);
      for (let i = 0; i < binary.length; i += 1) {
        output.push(binary.charCodeAt(i));
      }
      return;
    }

    if (typeof Buffer !== 'undefined') {
      const buf = Buffer.from(payload, 'base64');
      buf.forEach((byte) => output.push(byte));
      return;
    }

    throw new Error('Base64 decoder unavailable');
  });

  return output;
}

function encodeBytesToBase64(bytes) {
  if (!bytes || bytes.length === 0) return '';

  if (typeof btoa === 'function') {
    let binary = '';
    for (let i = 0; i < bytes.length; i += 1) {
      binary += String.fromCharCode(bytes[i] & 0xff);
    }
    return btoa(binary);
  }

  if (typeof Buffer !== 'undefined') {
    return Buffer.from(bytes).toString('base64');
  }

  throw new Error('Base64 encoder unavailable');
}

function normalizeHexInput(raw) {
  if (raw === undefined || raw === null) return '';
  let str = String(raw);
  if (str === '') return '';
  str = str.trim();
  if (str === '') return '';
  return str.replace(/\s+/g, ' ').toUpperCase();
}

function hexStringByteLength(str) {
  if (typeof str !== 'string') return null;
  const normalized = normalizeHexInput(str);
  if (normalized === '') return 0;
  const compact = normalized.replace(/ /g, '');
  if (compact.length % 2 !== 0) return null;
  if (!RX_HEX_COMPACT.test(compact)) return null;
  return compact.length / 2;
}

function hexStringToBytes(str) {
  const normalized = normalizeHexInput(str);
  if (normalized === '') return [];
  const compact = normalized.replace(/ /g, '');
  if (compact.length % 2 !== 0 || !RX_HEX_COMPACT.test(compact)) {
    throw new Error('Invalid hexadecimal input');
  }
  const out = new Array(compact.length / 2);
  for (let i = 0; i < compact.length; i += 2) {
    out[i / 2] = parseInt(compact.slice(i, i + 2), 16);
  }
  return out;
}

function workbenchBytesToHexString(bytes) {
  if (!bytes) return '';
  const iterable = Array.isArray(bytes)
    ? bytes
    : typeof Buffer !== 'undefined' && Buffer.isBuffer && Buffer.isBuffer(bytes)
      ? Array.from(bytes.values())
      : bytes instanceof ArrayBuffer
        ? Array.from(new Uint8Array(bytes).values())
        : ArrayBuffer.isView && ArrayBuffer.isView(bytes)
          ? Array.from(new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength).values())
          : Array.from(bytes);
  if (!iterable || iterable.length === 0) return '';
  return iterable
    .map((b) => {
      const n = Number(b) & 0xff;
      return n.toString(16).padStart(2, '0').toUpperCase();
    })
    .join(' ');
}

function zeroFilledHexString(byteCount) {
  const count = Number(byteCount);
  if (Number.isFinite(count)) {
    if (count <= 0) return '';
    const rounded = Math.trunc(count);
    return Array.from({ length: rounded }, () => '00').join(' ');
  }
  return '00 00 00 00';
}

function randomHexString(byteCount, rnd) {
  const count = Number(byteCount);
  if (!Number.isFinite(count) || count <= 0) return '';
  const bytes = randomByteArray(Math.trunc(count), typeof rnd === 'function' ? rnd : Math.random);
  return workbenchBytesToHexString(bytes);
}

function hexStringFromValue(value) {
  if (value === undefined || value === null) return '';
  if (typeof value === 'string') {
    const trimmed = value.trim();
    if (trimmed === '') return '';
    const normalized = normalizeHexInput(trimmed);
    if (normalized && RX_HEX_SPACED.test(normalized)) {
      return normalized;
    }
    const compact = normalized.replace(/ /g, '');
    if (compact && compact.length % 2 === 0 && RX_HEX_COMPACT.test(compact)) {
      return normalized;
    }
    try {
      const decoded = decodeBase64ToBytes(trimmed);
      if (decoded && decoded.length > 0) {
        return workbenchPrefillBytesToHexString(decoded);
      }
    } catch {
      // ignore and fall through
    }
    const containsBinary = /[\u0000-\u001F\u007F-\u009F]/.test(trimmed);
    if (containsBinary) {
      const byteValues = Array.from(trimmed, (ch) => ch.charCodeAt(0) & 0xff);
      return workbenchPrefillBytesToHexString(byteValues);
    }
    return normalized;
  }
  if (Array.isArray(value)) {
    return workbenchPrefillBytesToHexString(value);
  }
  if (typeof Buffer !== 'undefined' && Buffer.isBuffer && Buffer.isBuffer(value)) {
    return workbenchPrefillBytesToHexString(value);
  }
  if (value instanceof ArrayBuffer) {
    return workbenchPrefillBytesToHexString(new Uint8Array(value));
  }
  if (ArrayBuffer.isView && ArrayBuffer.isView(value)) {
    return workbenchPrefillBytesToHexString(
      new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
    );
  }
  return normalizeHexInput(String(value));
}

function decimalMetadata(spec) {
  if (!spec) return null;
  const logical = (spec.logicalType || '').toLowerCase();
  if (logical !== 'decimal') return null;

  const precisionRaw = Number(spec.precision);
  const hasPrecision = Number.isFinite(precisionRaw) && precisionRaw > 0;
  const precision = hasPrecision ? Math.trunc(precisionRaw) : null;

  const scaleRaw = Number(spec.scale);
  const hasScale = Number.isFinite(scaleRaw) && scaleRaw >= 0;
  let scale = hasScale ? Math.trunc(scaleRaw) : 0;
  if (!Number.isFinite(scale) || scale < 0) scale = 0;
  if (precision !== null && scale > precision) scale = precision;

  const maxWholeDigits =
    precision !== null && hasScale
      ? Math.max(0, precision - scale)
      : precision !== null
        ? Math.max(0, precision)
        : null;

  return {
    precision,
    scale,
    hasPrecision,
    hasScale,
    maxWholeDigits,
  };
}

function decimalExpectation(meta) {
  if (!meta) return 'a decimal number';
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
  return 'a decimal number';
}

function decimalPatternInfoForSpec(spec) {
  const meta = decimalMetadata(spec);
  let rawType = spec?.type;
  if (Array.isArray(rawType)) {
    rawType = rawType.find((t) => t && String(t).toLowerCase() !== 'null') ?? rawType[0];
  }
  const normalizedType = rawType ? String(rawType).toLowerCase() : '';
  if (normalizedType === 'bytes' || normalizedType === 'fixed') {
    const details = decimalBytesSpecDetails(spec, meta);
    if (!details) {
      return INFO_HEX_BYTES;
    }
    return {
      regex: RX_DECIMAL_OR_HEX,
      description: decimalBytesExpectation(details),
    };
  }
  return {
    regex: RX_DECIMAL,
    description: decimalExpectation(meta),
  };
}

function normalizeDecimalInput(raw, meta) {
  if (raw === undefined || raw === null) return null;
  let str = String(raw).trim();
  if (str === '') return null;

  let negative = false;
  const firstChar = str[0];
  if (firstChar === '+' || firstChar === '-') {
    negative = firstChar === '-';
    str = str.slice(1);
  }

  if (str === '') return null;

  const parts = str.split('.');
  if (parts.length > 2) return null;

  let whole = parts[0];
  let fraction = parts.length === 2 ? parts[1] : '';
  if (whole === '' && fraction !== '') whole = '0';
  if (whole === '') whole = '0';
  if (!/^\d+$/.test(whole)) return null;
  if (fraction && !/^\d+$/.test(fraction)) return null;

  fraction = fraction || '';
  const scale = Math.max(0, meta?.scale ?? 0);
  const enforceScale = Boolean(meta?.hasScale);

  if (enforceScale && fraction.length > scale) return null;

  let workingFraction = fraction;
  if (enforceScale) {
    workingFraction = scale > 0 ? fraction.padEnd(scale, '0') : '';
  }

  const unscaledDigits = `${whole}${workingFraction}`.replace(/^0+/, '') || '0';
  if (meta?.hasPrecision && meta.precision && unscaledDigits.length > meta.precision) {
    return null;
  }

  let normalizedWhole = whole.replace(/^0+(?=\d)/, '');
  if (normalizedWhole === '') normalizedWhole = '0';

  let normalized = normalizedWhole;
  if (enforceScale) {
    if (scale > 0) {
      normalized += `.${workingFraction}`;
    }
  } else if (workingFraction.length > 0) {
    normalized += `.${workingFraction}`;
  }

  const allZero = unscaledDigits === '0';
  if (negative && !allZero) {
    normalized = `-${normalized}`;
  }

  return {
    normalized,
    numeric: Number(normalized),
    scale,
  };
}

function hexPairsToArray(hex) {
  const length = Math.max(0, Math.trunc(hex.length / 2));
  const out = new Array(length);
  for (let i = 0; i < hex.length; i += 2) {
    out[i / 2] = parseInt(hex.slice(i, i + 2), 16);
  }
  return out;
}

function twosComplementMinimalBytes(value) {
  if (value === 0n) return [0];
  if (value > 0n) {
    let hex = value.toString(16);
    if (hex.length % 2) hex = `0${hex}`;
    let bytes = hexPairsToArray(hex);
    if (bytes.length > 0 && (bytes[0] & 0x80) !== 0) {
      bytes = [0, ...bytes];
    }
    return bytes;
  }

  let byteLength = Math.max(1, Math.ceil((-value).toString(2).length / 8));
  while (true) {
    const bits = BigInt(byteLength * 8);
    const min = -(1n << (bits - 1n));
    const max = (1n << (bits - 1n)) - 1n;
    if (value < min || value > max) {
      byteLength += 1;
      continue;
    }
    const maxValue = 1n << bits;
    const representation = maxValue + value;
    let hex = representation.toString(16);
    if (hex.length % 2) hex = `0${hex}`;
    hex = hex.padStart(byteLength * 2, 'f');
    let bytes = hexPairsToArray(hex);
    if (bytes.length > byteLength) {
      bytes = bytes.slice(bytes.length - byteLength);
    }
    if (bytes.length > 0 && (bytes[0] & 0x80) === 0) {
      byteLength += 1;
      continue;
    }
    return bytes;
  }
}

function bigIntToTwosComplementBytes(value, targetLength) {
  const minimal = twosComplementMinimalBytes(value);
  if (targetLength === undefined || targetLength === null) {
    return minimal;
  }
  const length = Number(targetLength);
  if (!Number.isFinite(length) || length <= 0) {
    return minimal;
  }
  const rounded = Math.trunc(length);
  if (minimal.length > rounded) {
    return null;
  }
  if (minimal.length === rounded) {
    return minimal;
  }
  const padByte = value < 0n ? 0xff : 0x00;
  const padding = Array.from({ length: rounded - minimal.length }, () => padByte);
  return padding.concat(minimal);
}

function decimalBytesSpecDetails(spec, existingMeta) {
  if (!spec) return null;
  let rawType = spec?.type;
  if (Array.isArray(rawType)) {
    rawType = rawType.find((t) => t && String(t).toLowerCase() !== 'null') ?? rawType[0];
  }
  const typeName = rawType ? String(rawType).toLowerCase() : '';
  if (typeName !== 'bytes' && typeName !== 'fixed') {
    return null;
  }
  const decimalMeta = existingMeta || decimalMetadata(spec);
  if (!decimalMeta) {
    return null;
  }
  const sizeRaw = Number(spec?.size);
  const fixedSize =
    typeName === 'fixed' && Number.isFinite(sizeRaw) && sizeRaw > 0 ? Math.trunc(sizeRaw) : null;
  return { typeName, decimalMeta, fixedSize };
}

function decimalNumberToLiteral(num, meta) {
  if (!Number.isFinite(num)) return String(num);
  if (Number.isInteger(num)) return num.toString();
  const decimals = decimalPlacesFromNumber(num);
  const targetScale = meta?.hasScale ? Math.max(meta.scale ?? 0, decimals) : decimals;
  const precision = Math.min(Math.max(targetScale, decimals), 20);
  return num.toFixed(precision);
}

function decimalNormalizedToBytes(normalized, details) {
  if (!details || typeof normalized !== 'string') return null;
  let working = normalized.trim();
  if (working === '') return null;
  let negative = false;
  if (working[0] === '+' || working[0] === '-') {
    negative = working[0] === '-';
    working = working.slice(1);
  }
  if (working === '') return null;
  const parts = working.split('.');
  if (parts.length > 2) return null;
  const whole = parts[0] || '0';
  let fraction = parts[1] || '';
  const { decimalMeta, fixedSize } = details;
  const enforceScale = decimalMeta?.hasScale;
  const targetScale = enforceScale ? Math.max(0, decimalMeta.scale ?? 0) : fraction.length;
  if (enforceScale) {
    if (fraction.length < targetScale) {
      fraction = fraction.padEnd(targetScale, '0');
    } else if (fraction.length > targetScale) {
      fraction = fraction.slice(0, targetScale);
    }
  }
  const digits = `${whole}${fraction}`.replace(/^0+/, '') || '0';
  let big = BigInt(digits);
  if (negative && big !== 0n) {
    big = -big;
  }
  return bigIntToTwosComplementBytes(big, fixedSize);
}

function parseDecimalByteInputFromString(literal, details) {
  if (!details || literal === undefined || literal === null) return null;
  const str = String(literal);
  const trimmed = str.trim();
  if (trimmed === '') {
    return { bytes: [], hex: '', source: 'empty' };
  }
  const normalizedHex = normalizeHexInput(trimmed);
  if (normalizedHex && RX_HEX_SPACED.test(normalizedHex)) {
    try {
      const bytes = hexStringToBytes(normalizedHex);
      return { bytes, hex: normalizedHex, source: 'hex' };
    } catch {
      // Ignore invalid hex input and attempt decimal parsing.
    }
  }
  const normalizedDecimal = normalizeDecimalInput(trimmed, details.decimalMeta);
  if (!normalizedDecimal) {
    try {
      const bytes = decodeBase64ToBytes(trimmed);
      if (bytes && bytes.length > 0) {
        return {
          bytes,
          hex: workbenchPrefillBytesToHexString(bytes),
          source: 'base64',
        };
      }
    } catch {
      // Ignore invalid base64 input and fall back to decimal parsing failure.
    }
    return null;
  }
  const bytes = decimalNormalizedToBytes(normalizedDecimal.normalized, details);
  if (!bytes) {
    return null;
  }
  return {
    bytes,
    hex: workbenchPrefillBytesToHexString(bytes),
    source: 'decimal',
    decimal: normalizedDecimal.normalized,
  };
}

function formatDecimalBytesValue(value, details) {
  if (!details) return '';
  if (value === undefined || value === null) return '';
  if (typeof value === 'string') {
    const parsed = parseDecimalByteInputFromString(value, details);
    if (parsed && typeof parsed.hex === 'string') {
      return parsed.hex;
    }
    const normalized = normalizeHexInput(value);
    return typeof normalized === 'string' ? normalized : '';
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) return '';
    const literal = decimalNumberToLiteral(value, details.decimalMeta);
    return formatDecimalBytesValue(literal, details);
  }
  if (typeof value === 'bigint') {
    const bytes = bigIntToTwosComplementBytes(value, details.fixedSize);
    if (!bytes) {
      return '';
    }
    return workbenchPrefillBytesToHexString(bytes);
  }
  if (
    Array.isArray(value) ||
    (typeof Buffer !== 'undefined' && Buffer.isBuffer && Buffer.isBuffer(value))
  ) {
    return workbenchPrefillBytesToHexString(value);
  }
  if (value instanceof ArrayBuffer) {
    return workbenchPrefillBytesToHexString(new Uint8Array(value));
  }
  if (ArrayBuffer.isView && ArrayBuffer.isView(value)) {
    return workbenchPrefillBytesToHexString(
      new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
    );
  }
  return normalizeHexInput(String(value));
}

function decimalBytesExpectation(details) {
  const base = decimalExpectation(details?.decimalMeta);
  if (!details) return base;
  if (details.typeName === 'fixed' && Number.isFinite(details.fixedSize) && details.fixedSize > 0) {
    return `${base} or a spaced hexadecimal string with exactly ${details.fixedSize} bytes`;
  }
  return `${base} or a spaced hexadecimal string`;
}

function updateConsumerNextButtonForStatus(text, kind = 'info') {
  if (!isKafkaConsumer || !btnNext) {
    return;
  }
  const statusText = typeof text === 'string' ? text.trim().toLowerCase() : '';
  const shouldHighlight = statusText.includes('message received');
  const hasClassListApi = Boolean(
    btnNext.classList && typeof btnNext.classList.toggle === 'function'
  );
  if (hasClassListApi) {
    btnNext.classList.toggle('consumer-next-has-message', shouldHighlight);
  } else if (btnNext.classList && typeof btnNext.classList.add === 'function') {
    if (shouldHighlight) {
      btnNext.classList.add('consumer-next-has-message');
    } else {
      btnNext.classList.remove('consumer-next-has-message');
    }
  } else if (typeof btnNext.className === 'string') {
    const classes = new Set(btnNext.className.split(/\s+/).filter(Boolean));
    if (shouldHighlight) {
      classes.add('consumer-next-has-message');
    } else {
      classes.delete('consumer-next-has-message');
    }
    btnNext.className = Array.from(classes).join(' ');
  }
  if (!shouldHighlight) {
    const shouldRemove = !statusText || kind === 'err' || !statusText.includes('message received');
    if (shouldRemove) {
      if (btnNext.classList && typeof btnNext.classList.remove === 'function') {
        btnNext.classList.remove('consumer-next-has-message');
      } else if (typeof btnNext.className === 'string') {
        const classes = new Set(btnNext.className.split(/\s+/).filter(Boolean));
        classes.delete('consumer-next-has-message');
        btnNext.className = Array.from(classes).join(' ');
      }
    }
  }
}

function setStatus(text, kind = 'info') {
  if (!statusMsg) return;
  statusMsg.textContent = text;
  const hasClassListApi = Boolean(
    statusMsg.classList &&
      typeof statusMsg.classList.remove === 'function' &&
      typeof statusMsg.classList.add === 'function'
  );
  if (hasClassListApi) {
    statusMsg.classList.remove('ok', 'err', 'info');
    statusMsg.classList.add(kind);
  }
  updateConsumerNextButtonForStatus(text, kind);
}

function showReadyStatus() {
  setStatus(STATUS_READY_TEXT, 'info');
}

// ---------- Enable Load only if file OR URL present ----------
function toggleLoadEnabled() {
  if (!btnLoad) return;
  const hasFile = !!(fileInput?.files && fileInput.files.length > 0);
  const hasURL = schemaUrl ? schemaUrl.value.trim().length > 0 : false;
  btnLoad.disabled = !(hasFile || hasURL);
}
function handleSchemaSourceInput() {
  toggleLoadEnabled();
  showReadyStatus();
}

if (fileInput) {
  fileInput.addEventListener('change', handleSchemaSourceInput);
}
if (schemaUrl) {
  schemaUrl.addEventListener('input', handleSchemaSourceInput);
}

// ---------- Deterministic RNG ----------
function fitLength(s, { minL, maxL, exact }) {
  let out = String(s ?? '');
  if (typeof exact === 'number') {
    if (out.length < exact) out = out + 'x'.repeat(exact - out.length);
    else if (out.length > exact) out = out.slice(0, exact);
    return out;
  }
  if (typeof minL === 'number' && out.length < minL) {
    out = out + 'x'.repeat(minL - out.length);
  }
  if (typeof maxL === 'number' && out.length > maxL) {
    out = out.slice(0, maxL);
  }
  return out;
}

function clampLen(s, minL, maxL) {
  let out = String(s ?? '');
  if (typeof minL === 'number' && out.length < minL) {
    out = out + 'x'.repeat(minL - out.length);
  }
  if (typeof maxL === 'number' && out.length > maxL) {
    out = out.slice(0, maxL);
  }
  return out;
}

function boundedNumber(rnd, minNum, maxNum, isInt = false) {
  // pick inside [min, max] if provided, else a reasonable default
  if (typeof minNum === 'number' && typeof maxNum === 'number') {
    const span = maxNum - minNum;
    const v = minNum + rnd() * (span || 1);
    return isInt ? Math.round(v) : v;
  }
  if (typeof minNum === 'number') {
    const v = minNum + rnd() * (Math.abs(minNum) + 1000);
    return isInt ? Math.round(v) : v;
  }
  if (typeof maxNum === 'number') {
    const v = maxNum - rnd() * (Math.abs(maxNum) + 1000);
    return isInt ? Math.round(v) : v;
  }
  const v = rnd() * 1000;
  return isInt ? Math.round(v) : v;
}

// ---------- Load triggers ----------
if (btnLoad) {
  btnLoad.addEventListener('click', () => doLoad());
}
if (schemaUrl) {
  schemaUrl.addEventListener('keyup', (e) => {
    if (e.key === 'Enter') doLoad();
  });
}

async function doLoad() {
  const file = fileInput?.files && fileInput.files[0];
  const url = schemaUrl ? schemaUrl.value.trim() : '';

  try {
    if (file) {
      await loadFromFile(file);
    } else if (url) {
      await loadFromURL(url);
    } else {
      setStatus('Pick a file or enter a URL, then click Load.', 'err');
      return;
    }

    // After SUCCESSFUL load: clear both inputs to allow new loads cleanly
    if (fileInput) fileInput.value = '';
    if (schemaUrl) schemaUrl.value = '';
    toggleLoadEnabled(); // will disable Load until user provides one again
  } catch (err) {
    setStatus('Network error while loading schema.', 'err');
    console.error(err);
  }
}

async function loadFromURL(url) {
  clearUI();
  setStatus('Loading schema from URL…', 'info');
  const res = await fetch(API_ENDPOINTS.load, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ url }),
  });
  await handleLoadResponse(res);
}

async function loadFromFile(file) {
  clearUI();
  setStatus(`Loading schema from file “${file.name}”…`, 'info');
  const fd = new FormData();
  fd.append('file', file, file.name);
  const res = await fetch(API_ENDPOINTS.load, { method: 'POST', body: fd });
  await handleLoadResponse(res);
}

async function handleLoadResponse(res) {
  let data = null;
  let parseError = null;
  try {
    data = await res.json();
  } catch (err) {
    parseError = err;
    console.error('Failed to parse load response JSON:', err);
  }

  if (!res.ok) {
    const message =
      data && typeof data === 'object' && data.error ? data.error : 'Failed to load schema.';
    setStatus(message, 'err');
    return { ok: false, data };
  }

  if (!data || typeof data !== 'object') {
    const message = parseError
      ? 'Schema service returned an unreadable response.'
      : 'Schema service returned an unexpected response.';
    setStatus(message, 'err');
    return { ok: false, data };
  }

  const schemaKind = typeof data.kind === 'string' ? data.kind : '';
  if (!schemaKind) {
    setStatus('Schema response is missing the schema type.', 'err');
    return { ok: false, data };
  }

  CURRENT.kind = schemaKind;
  CURRENT.ast = data.ast;
  CURRENT.flattened_schema = cloneSchemaValue(data.flattened_schema);
  const dummyEnvelope =
    data.dummy_envelope && typeof data.dummy_envelope === 'object'
      ? { ...data.dummy_envelope }
      : null;
  CURRENT.dummy_envelope = dummyEnvelope;
  const originalCandidate = Object.prototype.hasOwnProperty.call(data, 'original_schema')
    ? data.original_schema
    : null;
  CURRENT.original_schema = cloneSchemaValue(originalCandidate);
  CURRENT.effective_schema = buildEffectiveSchema(
    schemaKind,
    CURRENT.flattened_schema,
    dummyEnvelope
  );
  CURRENT.fields = Array.isArray(data.fields) ? data.fields : [];
  const meta = data.metadata && typeof data.metadata === 'object' ? data.metadata : {};
  CURRENT.metadata = { ...meta };
  if (isKafkaProducer) {
    const metadataSession = typeof meta.session === 'string' ? meta.session.trim() : '';
    const metadataSubjectId = normalizeSubjectIdValue(
      meta.subject_id ?? meta.subjectId ?? meta.subject
    );
    const metadataSubjectName =
      typeof meta.subject_name === 'string' && meta.subject_name.trim()
        ? meta.subject_name.trim()
        : typeof meta.subject === 'string' && meta.subject.trim()
          ? meta.subject.trim()
          : '';
    const previousSessionId = registryState.sessionId;

    if (metadataSession && metadataSession !== registryState.sessionId) {
      registryState.sessionId = metadataSession;
    }

    if (metadataSubjectId !== null) {
      if (registrySubjectSelect) {
        registrySubjectSelect.value = String(metadataSubjectId);
        markSubjectManualSelection(false);
        if (metadataSubjectName && registrySubjectSelect.selectedOptions?.[0]?.dataset) {
          registrySubjectSelect.selectedOptions[0].dataset.subjectName = metadataSubjectName;
        }
      }
    }

    const knownTopics = Array.isArray(registryState.availableTopics)
      ? registryState.availableTopics
      : [];
    const shouldRefreshTopics = Boolean(
      metadataSession && (metadataSession !== previousSessionId || knownTopics.length === 0)
    );

    if (shouldRefreshTopics) {
      const outcome = await refreshKafkaTopics();
      if (!outcome || !outcome.ok) {
        console.warn('Kafka topic bundle was not available for refresh.');
      }
      if (metadataSubjectId && kafkaTopicInput) {
        refreshKafkaPartitionForTopicInput();
      }
    } else if (metadataSubjectId && kafkaTopicInput) {
      refreshKafkaPartitionForTopicInput();
    }
  }
  const seedSource = CURRENT.effective_schema || CURRENT.flattened_schema;
  CURRENT.seedBase = prefillComputeDynamicSeedBase(seedSource);
  CURRENT.seedBase = CURRENT.seedBase >>> 0;

  syncTreeDependentActionAvailability(false);
  if (primaryActionButton && !usesLegacyExport) {
    setButtonAvailability(primaryActionButton, isKafkaProducer);
  }

  const providedValues = extractPopulatedValues(data);
  const providedValueMap = buildPopulatedValueMap(providedValues);
  const hasPopulatedValues = providedValueMap instanceof Map && providedValueMap.size > 0;
  const disablePrefill = Boolean(providedValues);
  const renderOptions = {};
  if (disablePrefill) {
    renderOptions.disablePrefill = true;
  }
  if (hasPopulatedValues) {
    renderOptions.skipPrefill = true;
    renderOptions.prefillMode = 'skip';
  }

  if (Object.keys(renderOptions).length > 0) {
    renderMergedFormTree(renderOptions); // compact single-line rows
  } else {
    renderMergedFormTree();
  }
  if (
    treePane &&
    typeof treePane.innerHTML === 'string' &&
    !treePane.innerHTML.trim()
  ) {
    const schemaName =
      CURRENT?.metadata && typeof CURRENT.metadata.name === 'string'
        ? CURRENT.metadata.name.trim()
        : '';
    const schemaKindLabel =
      typeof CURRENT?.kind === 'string' && CURRENT.kind.trim()
        ? CURRENT.kind.trim()
        : '';
    if (schemaName || schemaKindLabel) {
      const headingSuffix = schemaName ? ` [${escapeHtml(schemaName)}]` : '';
      const formatSuffix = schemaKindLabel
        ? ` [${escapeHtml(schemaKindLabel.toUpperCase())}]`
        : '';
      const byteFieldHint =
        'Input area tinted blue - Represent byte fields&rsquo; data entry';
      treePane.innerHTML = `<div class="tree-header"><h3>Schema & Values${headingSuffix}${formatSuffix}</h3><h5 class="schema-hint-inline">${byteFieldHint}</h5></div>`;
      removeAttributeIfPossible(treePane, 'hidden');
    }
  }
  let statusKind = 'ok';
  const kindLabel = schemaKind.toUpperCase();
  const baseMessage = `Loaded ${kindLabel} schema.`;
  let statusMessage = isKafkaProducer ? `${baseMessage} Prefilled values are ready.` : baseMessage;
  if (providedValues) {
    const result = populateFieldsFromProvided(providedValues, {
      allowPrefillFallbacks: false,
      populatedMap: providedValueMap,
    });
    if (result && result.total > 0) {
      const base = `Loaded ${CURRENT.kind.toUpperCase()} schema.`;
      if (result.missing.length > 0) {
        const appliedLabel =
          result.applied > 0
            ? ` Applied ${result.applied} populated value${result.applied === 1 ? '' : 's'}.`
            : '';
        const shown = result.missing.slice(0, 5);
        const remaining = result.missing.length - shown.length;
        const missingLabel = ` Could not populate: ${shown.join(', ')}${remaining > 0 ? ` (+${remaining} more)` : ''}.`;
        statusMessage = `${base}${appliedLabel}${missingLabel}`.trim();
        statusKind = result.applied > 0 ? 'info' : 'err';
      } else {
        const plural = result.applied === 1 ? '' : 's';
        statusMessage = `${base} Applied ${result.applied} populated value${plural}.`;
        statusKind = 'ok';
      }
    }
  }

  refreshRecordSummarySnapshots();

  setStatus(statusMessage, statusKind);
  refreshAppPropertiesBindings({ silent: true });
  refreshKafkaPreview();
  return { ok: true, data };
}

function buildUrlWithParams(base, params) {
  if (!base) return '';
  const supportsSearchParams = typeof URLSearchParams === 'function';
  const search = supportsSearchParams ? new URLSearchParams() : [];
  const appendValue = (key, raw) => {
    if (raw === undefined || raw === null) return;
    const text = String(raw).trim();
    if (!text) return;
    if (supportsSearchParams) {
      search.append(key, text);
    } else {
      search.push(`${encodeURIComponent(key)}=${encodeURIComponent(text)}`);
    }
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
  const query = supportsSearchParams ? search.toString() : search.join('&');
  if (!query) return base;
  return `${base}${base.includes('?') ? '&' : '?'}${query}`;
}

const {
  initializeRegistryIntegration,
  resetRegistryWorkflow,
  refreshKafkaTopics,
  fetchTopicDetails,
  updateSubjectsForTopic,
  updateClientLoadButtonState,
  storeRegistryTopicsFromResponse,
  setRegistrySchemaSelectValue,
  loadRegistrySubject,
  fetchRegistrySubjectSchemas,
  fetchSchemaById,
  applyConsumerTopicMetadata,
  fetchConsumerTopicMetadata,
} = createRegistryIntegration({
  apiEndpoints: API_ENDPOINTS,
  registryState,
  consumerState,
  CURRENT,
  elements: {
    registrySubjectSelect,
    registrySchemaSelect,
    clientPropsInput,
    btnClientLoad,
    btnConnect,
    kafkaTopicInput,
    kafkaPartitionInput,
    kafkaKeyInput,
  },
  flags: {
    usesRegistryIntegration,
    usesKafkaWorkflow,
    isKafkaProducer,
    isKafkaConsumer,
    isRegistryViewer,
  },
  helpers: {
    setStatus,
    removeAttributeIfPossible,
    buildUrlWithParams,
    clearUI,
    resetKafkaTopicSuggestions,
    syncConsumerControls, // keep consumer controls aligned with topic availability
    populateKafkaTopicDatalist,
    normalisePartitionCount,
    clearConsumerNextAutoPollTimer,
    resetKafkaPartitionSelect,
    handleLoadResponse,
    escapeHtml,
    recordHttpDebugEntry,
  },
  constants: {
    CONSUMER_NEXT_AUTO_POLL_DELAY_MS,
  },
});

if (typeof globalThis === 'object' && globalThis !== null) {
  globalThis.resetRegistryWorkflow = resetRegistryWorkflow;
  globalThis.refreshKafkaTopics = refreshKafkaTopics;
  globalThis.updateClientLoadButtonState = updateClientLoadButtonState;
  globalThis.storeRegistryTopicsFromResponse = storeRegistryTopicsFromResponse;
  globalThis.setRegistrySchemaSelectValue = setRegistrySchemaSelectValue;
  globalThis.applyConsumerTopicMetadata = applyConsumerTopicMetadata;
  globalThis.fetchConsumerTopicMetadata = fetchConsumerTopicMetadata;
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
    consumerState.groupId = '';
    consumerState.partitionManuallySelected = false;
    consumerState.canRequestNext = false;
    consumerState.awaitingNextRecord = false;
    consumerState.topicMetadataPending = false;
    consumerState.subscribedTopic = '';
    consumerState.subscribedTopicId = null;
    consumerState.selectedTopic = '';
    consumerState.selectedTopicId = null;
  }
  if (typeof renderMergedFormTree === 'function') {
    renderMergedFormTree();
  }
}

function escapeHtml(value) {
  if (value === undefined || value === null) return '';
  return String(value)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function isPlainObject(value) {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

// ---------- Path helpers ----------
function splitPathSegments(path) {
  if (path === undefined || path === null) return [];
  const raw = String(path);
  const segments = [];
  let current = '';
  let escaping = false;
  for (let i = 0; i < raw.length; i += 1) {
    const ch = raw[i];
    if (escaping) {
      current += ch;
      escaping = false;
      continue;
    }
    if (ch === '\\') {
      escaping = true;
      continue;
    }
    if (ch === '.') {
      segments.push(current);
      current = '';
      continue;
    }
    current += ch;
  }
  if (escaping) current += '\\';
  segments.push(current);
  return segments
    .filter((segment) => segment !== '')
    .map((segment) => segment.replace(/~1/g, '/').replace(/~0/g, '~'));
}

function escapePathSegment(segment) {
  const value = segment === undefined || segment === null ? '' : String(segment);
  return value.replace(/\\/g, '\\\\').replace(/\./g, '\\.');
}

function canonicalizePathKey(key) {
  const segments = splitPathSegments(key);
  if (segments.length === 0) return null;
  const display = segments.join('.');
  const escaped = segments.map(escapePathSegment).join('.');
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
  if (!field) return '';
  const raw = field.path || field.name || '';
  if (!raw) return '';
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
      const ancestorKey = ancestorSegments.map(escapePathSegment).join('.');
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
  const snapshot =
    existingSnapshot !== undefined
      ? existingSnapshot
      : initialSnapshot !== undefined
        ? initialSnapshot
        : input.value || '{}';
  mergedFormState.recordSnapshots.set(path, snapshot);
  input.dataset.snapshot = snapshot;

  const isNullSelected = mergedFormState.nullSelectionByPath.get(path) === 'null';
  input.value = isNullSelected ? 'null' : snapshot;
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
  if (typeof value === 'string') {
    const trimmed = value.trim();
    if (!trimmed) {
      return '';
    }
    if (trimmed === 'null') {
      return null;
    }
    if (trimmed === 'true') {
      return true;
    }
    if (trimmed === 'false') {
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
    return '{}';
  }
  const descendants =
    mergedFormState.descendantIndex instanceof Map
      ? mergedFormState.descendantIndex.get(recordPath)
      : null;
  if (!descendants || descendants.size === 0) {
    return '{}';
  }
  const controls = controlsByPath || groupControlsByPath();
  const specMap = specByPath || buildSpecByPath();
  const baseSegments = splitPathSegments(recordPath);
  const snapshot = {};
  Array.from(descendants)
    .sort()
    .forEach((descPath) => {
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
    console.warn('Failed to serialize record snapshot for', recordPath, err);
    return '{}';
  }
}

function updateNullGuardForDescendants(path, guardActive, { controlsByPath } = {}) {
  const descendants =
    mergedFormState.descendantIndex instanceof Map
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
        ctrl.dataset.nullGuard = 'true';
      } else if (ctrl.dataset.nullGuard === 'true') {
        delete ctrl.dataset.nullGuard;
        if (!(ctrl.dataset && ctrl.dataset.appPropsLocked === 'true')) {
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
  const normalizedMode = mode === 'null' ? 'null' : 'object';
  const controlsByPath = options.controlsByPath || groupControlsByPath();
  const specByPath = options.specByPath || buildSpecByPath();

  if (normalizedMode === 'null') {
    mergedFormState.nullSelectionByPath.set(path, 'null');
    if (!options.skipSnapshotRefresh) {
      refreshRecordSnapshotsForPath(path, { controlsByPath, specByPath });
    }
  } else {
    mergedFormState.nullSelectionByPath.delete(path);
  }

  const input = mergedFormState.recordInputs.get(path);
  if (input) {
    const snapshot = mergedFormState.recordSnapshots.get(path) || input.dataset?.snapshot || '{}';
    if (!input.dataset) {
      input.dataset = {};
    }
    input.dataset.snapshot = snapshot;
    input.value = normalizedMode === 'null' ? 'null' : snapshot;
    input.readOnly = true;
  }

  const toggle = mergedFormState.recordNullToggles.get(path);
  if (toggle) {
    toggle.value = normalizedMode;
  }

  updateNullGuardForDescendants(path, normalizedMode === 'null', {
    controlsByPath,
  });
  refreshRecordSummarySnapshots();
  refreshKafkaPreview();
}

function refreshConsumerPreviewFromTreeEdit() {
  if (!isKafkaConsumer || !consumerState?.renderedMessageActive) {
    return { ok: false, reason: 'unavailable' };
  }

  let instance;
  try {
    instance = buildInstanceFromForm();
  } catch (err) {
    const coercionErrors = Array.isArray(err?.coercionErrors) ? err.coercionErrors : [];
    const primaryError = coercionErrors.length > 0 ? coercionErrors[0] : null;
    const message = primaryError?.message || 'Failed to prepare message payload.';
    consumerState.renderedPreviewText = KAFKA_PREVIEW_ERROR_TEXT;
    consumerState.renderedPreviewTip = message;
    consumerState.renderedMessageValue = null;
    return { ok: false, reason: 'coercion-error', message, error: err };
  }

  const formatted = formatConsumerPreviewValue(instance);
  consumerState.renderedPreviewText = formatted.text;
  consumerState.renderedPreviewTip = formatted.tip;
  consumerState.renderedMessageValue = formatted.value;
  return { ok: true };
}

function registerControlEvents(control, path) {
  if (!control || typeof control.addEventListener !== 'function' || !path) {
    return;
  }
  const handler = () => {
    refreshRecordSnapshotsForPath(path);
    if (isKafkaConsumer && consumerState?.renderedMessageActive) {
      const previewResult = refreshConsumerPreviewFromTreeEdit();
      refreshKafkaPreview();
      if (previewResult.ok) {
        setStatus(CONSUMER_LOCAL_EDIT_STATUS_TEXT, 'info');
      } else if (previewResult.reason === 'coercion-error') {
        setStatus(previewResult.message || 'Failed to prepare message payload.', 'err');
      }
      return;
    }
    refreshKafkaPreview();
  };
  control.addEventListener('change', handler);
  if (control.tagName === 'INPUT' && control.type === 'text') {
    control.addEventListener('input', handler);
  }
}

function hasNullAncestor(path) {
  if (!path) return false;
  if (!(mergedFormState.nullSelectionByPath instanceof Map)) {
    return false;
  }
  const segments = splitPathSegments(path);
  for (let i = 1; i < segments.length; i += 1) {
    const ancestorKey = segments.slice(0, i).map(escapePathSegment).join('.');
    if (ancestorKey && mergedFormState.nullSelectionByPath.get(ancestorKey) === 'null') {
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
  return mergedFormState.nullSelectionByPath.get(path) === 'null';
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

const AVRO_UNION_PRIMITIVE_BRANCHES = new Set([
  'boolean',
  'bytes',
  'double',
  'fixed',
  'float',
  'int',
  'long',
  'map',
  'null',
  'record',
  'string',
]);

function unwrapAvroUnionEnvelope(candidate, prefixSegments = []) {
  if (!isPlainObject(candidate)) {
    return { matched: false };
  }

  const entries = Object.entries(candidate);
  if (entries.length === 0) {
    return { matched: false };
  }

  const nonNullEntries = entries.filter(([, child]) => child !== null && child !== undefined);
  if (nonNullEntries.length === 0) {
    return { matched: true, value: null };
  }
  if (nonNullEntries.length > 1) {
    return { matched: false };
  }

  const [branchKeyRaw, branchValue] = nonNullEntries[0];
  const branchKey = String(branchKeyRaw);
  const primitiveBranch = AVRO_UNION_PRIMITIVE_BRANCHES.has(branchKey.toLowerCase());
  const namespacedBranch = branchKey.includes('.') || branchKey.includes('::');
  const capitalisedBranch =
    prefixSegments.length > 0 && branchKey && branchKey[0] === branchKey[0].toUpperCase();

  if (!primitiveBranch && !namespacedBranch && !capitalisedBranch) {
    return { matched: false };
  }

  return { matched: true, value: branchValue };
}

function flattenRecordForPrefill(value, prefix = [], out = {}) {
  if (!Array.isArray(prefix)) prefix = [];

  const isObject = value && typeof value === 'object';
  if (Array.isArray(value)) {
    if (prefix.length > 0 && value.length === 0) {
      out[prefix.join('.')] = [];
    }
    value.forEach((item, index) => {
      flattenRecordForPrefill(item, prefix.concat(String(index)), out);
    });
    return out;
  }

  if (isObject) {
    const union = unwrapAvroUnionEnvelope(value, prefix);
    if (union.matched) {
      if (union.value === null || union.value === undefined) {
        if (prefix.length > 0) {
          out[prefix.join('.')] = null;
        }
        return out;
      }
      return flattenRecordForPrefill(union.value, prefix, out);
    }
  }

  if (isObject && !Array.isArray(value)) {
    const entries = Object.entries(value);
    if (prefix.length > 0 && entries.length === 0) {
      out[prefix.join('.')] = {};
    }
    entries.forEach(([key, child]) => {
      flattenRecordForPrefill(child, prefix.concat(String(key)), out);
    });
    return out;
  }

  if (prefix.length > 0) {
    out[prefix.join('.')] = value;
  }

  return out;
}

function normalizePopulatedPayload(raw) {
  if (raw === null || raw === undefined) return null;

  if (isPlainObject(raw)) {
    const hasStructuredKeys = ['flat', 'fields', 'values', 'typed', 'escaped', 'nested'].some(
      (key) => isPlainObject(raw[key])
    );
    if (hasStructuredKeys) {
      return raw;
    }

    const nested = raw;
    const flat = flattenRecordForPrefill(nested);
    return { nested, flat };
  }

  return null;
}

function extractPopulatedValues(data) {
  if (!data || typeof data !== 'object') return null;
  const candidates = [
    'populated',
    'populated_values',
    'populatedFields',
    'populated_fields',
    'values',
    'provided_values',
    'providedValues',
    'initial_values',
    'initialValues',
  ];
  for (const key of candidates) {
    const value = data[key];
    const normalized = normalizePopulatedPayload(value);
    if (normalized) return normalized;
  }
  if (isPlainObject(data.metadata)) {
    const normalized = normalizePopulatedPayload(data.metadata.populated);
    if (normalized) return normalized;
  }
  return null;
}

function resolveValueForSegments(source, segments) {
  if (!segments || segments.length === 0) {
    return source;
  }

  let current = source;
  for (const segment of segments) {
    if (current === undefined || current === null) {
      return undefined;
    }

    if (typeof Map !== 'undefined' && current instanceof Map) {
      if (!current.has(segment)) {
        return undefined;
      }
      current = current.get(segment);
      continue;
    }

    if (typeof current !== 'object') {
      return undefined;
    }

    if (Array.isArray(current) && !Object.prototype.hasOwnProperty.call(current, segment)) {
      const index = Number.parseInt(segment, 10);
      if (Number.isNaN(index) || index < 0 || index >= current.length) {
        return undefined;
      }
      current = current[index];
      continue;
    }

    if (!Object.prototype.hasOwnProperty.call(current, segment)) {
      return undefined;
    }

    current = current[segment];
  }

  return current;
}

function buildPopulatedValueMap(raw) {
  if (!raw || typeof raw !== 'object') return null;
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
    if (!obj || typeof obj !== 'object') return;
    Object.entries(obj).forEach(([key, value]) => register(key, value, source));
  };

  addFromObject(raw.flat, 'flat');
  addFromObject(raw.fields, 'flat');
  addFromObject(raw.values, 'flat');
  addFromObject(raw.escaped, 'flat');
  addFromObject(raw.typed, 'typed');

  if (map.size === 0) {
    addFromObject(raw, 'flat');
  }

  const nestedSources = (() => {
    const sources = [];
    const seen = new Set();

    const addSource = (candidate) => {
      if (!candidate || typeof candidate !== 'object') {
        return;
      }
      if (seen.has(candidate)) {
        return;
      }
      seen.add(candidate);
      sources.push(candidate);
    };

    if (raw.payload && typeof raw.payload === 'object') {
      addSource(raw.payload);
    }
    if (raw.instance && typeof raw.instance === 'object') {
      addSource(raw.instance);
    }
    if (raw.value && typeof raw.value === 'object') {
      addSource(raw.value);
    }
    addSource(raw.nested);
    addSource(raw);

    return sources;
  })();

  const extractNestedValue = (source, segments) => {
    if (!source || typeof source !== 'object') {
      return undefined;
    }
    let current = source;
    for (let i = 0; i < segments.length; i += 1) {
      if (current === undefined || current === null) {
        return undefined;
      }
      const segment = segments[i];
      const isStringSegment = typeof segment === 'string';
      const indexOnlyMatch = isStringSegment ? segment.match(/^(?:\[(\d+)\]|(\d+))$/) : null;
      const propertyWithIndexMatch = isStringSegment ? segment.match(/^(.*?)(?:\[(\d+)\])$/) : null;

      if (Array.isArray(current)) {
        if (!indexOnlyMatch) {
          return undefined;
        }
        const indexText = indexOnlyMatch[1] ?? indexOnlyMatch[2];
        const index = Number(indexText);
        if (!Number.isInteger(index) || index < 0 || index >= current.length) {
          return undefined;
        }
        current = current[index];
        continue;
      }

      if (typeof current !== 'object') {
        return undefined;
      }

      if (propertyWithIndexMatch) {
        const propertyKey = propertyWithIndexMatch[1];
        const indexText = propertyWithIndexMatch[2];
        if (propertyKey) {
          if (!Object.prototype.hasOwnProperty.call(current, propertyKey)) {
            return undefined;
          }
          current = current[propertyKey];
        }
        if (!Array.isArray(current)) {
          return undefined;
        }
        const index = Number(indexText);
        if (!Number.isInteger(index) || index < 0 || index >= current.length) {
          return undefined;
        }
        current = current[index];
        continue;
      }

      if (indexOnlyMatch) {
        const key = indexOnlyMatch[0];
        const altKey = indexOnlyMatch[1];
        if (Object.prototype.hasOwnProperty.call(current, key)) {
          current = current[key];
          continue;
        }
        if (altKey && Object.prototype.hasOwnProperty.call(current, altKey)) {
          current = current[altKey];
          continue;
        }
      }

      const directKey = segment;
      if (Object.prototype.hasOwnProperty.call(current, directKey)) {
        current = current[directKey];
        continue;
      }
      return undefined;
    }
    return current;
  };

  if (nestedSources.length > 0) {
    const fields = Array.isArray(CURRENT.fields) ? CURRENT.fields : [];
    fields.forEach((field) => {
      const key = field && (field.path || field.name);
      if (!key) return;
      const canonical = canonicalizePathKey(key);
      if (!canonical) return;
      if (map.has(canonical.escaped)) {
        return;
      }
      const segments = splitPathSegments(canonical.escaped);
      if (segments.length === 0) {
        return;
      }
      for (let i = 0; i < nestedSources.length; i += 1) {
        const source = nestedSources[i];
        const value = extractNestedValue(source, segments);
        if (value !== undefined) {
          register(canonical.display, value, 'nested');
          break;
        }
      }
    });
  }

  return map;
}

function formatValueForSpec(value, spec) {
  if (!spec) {
    if (value === undefined) return undefined;
    if (value === null) return '';
    if (typeof value === 'object') {
      try {
        return JSON.stringify(value);
      } catch {
        return String(value);
      }
    }
    return String(value);
  }

  let rawType = spec.type;
  if (Array.isArray(rawType)) {
    rawType = rawType.find((t) => t && String(t).toLowerCase() !== 'null') ?? rawType[0];
  }
  let t = rawType ? String(rawType).toLowerCase() : '';
  if (t === 'list') t = 'array';
  if (t === 'dictionary' || t === 'dict') t = 'map';
  const logicalType = (spec.logicalType || '').toLowerCase();
  const baseType = t;
  const decimalMeta = decimalMetadata(spec);
  const decimalBytesDetails = decimalBytesSpecDetails(spec, decimalMeta);
  const treatAsBinaryDecimal = Boolean(decimalBytesDetails);
  if (decimalMeta && !treatAsBinaryDecimal) {
    t = 'decimal';
  }
  const allowNull = spec.nullable === true || t === 'null';

  if (value === null) {
    if (Array.isArray(spec.enum) && allowNull) return 'null';
    if (t === 'boolean' && allowNull) return 'null';
    return '';
  }
  if (value === undefined) {
    return undefined;
  }

  if (Array.isArray(spec.enum) && spec.enum.length > 0) {
    return String(value);
  }

  if (t === 'boolean') {
    if (typeof value === 'string') {
      const normalized = value.trim().toLowerCase();
      if (['true', 'false', 'null'].includes(normalized)) {
        return normalized;
      }
    }
    return value ? 'true' : 'false';
  }

  if (t === 'bytes') {
    if (decimalBytesDetails) {
      const formatted = formatDecimalBytesValue(value, decimalBytesDetails);
      return typeof formatted === 'string' ? formatted : '';
    }
    const normalized = normalizeHexInput(hexStringFromValue(value));
    return typeof normalized === 'string' ? normalized : '';
  }

  if (t === 'fixed') {
    if (decimalBytesDetails) {
      const formatted = formatDecimalBytesValue(value, decimalBytesDetails);
      return typeof formatted === 'string' ? formatted : '';
    }
    const normalized = normalizeHexInput(hexStringFromValue(value));
    return typeof normalized === 'string' ? normalized : '';
  }

  if (t === 'array' || t === 'map' || t === 'object') {
    if (typeof value === 'string') {
      return value;
    }
    if (typeof value === 'object') {
      try {
        return JSON.stringify(value);
      } catch {
        return '';
      }
    }
    return '';
  }

  const isDateValue =
    value instanceof Date || Object.prototype.toString.call(value) === '[object Date]';
  if (isDateValue) {
    const logicalTimestamp = (() => {
      switch (logicalType) {
        case 'timestamp-millis':
        case 'local-timestamp-millis':
          return String(Math.trunc(value.getTime()));
        case 'timestamp-micros':
        case 'local-timestamp-micros': {
          const millis = BigInt(Math.trunc(value.getTime()));
          return (millis * 1000n).toString();
        }
        case 'timestamp-nanos':
        case 'local-timestamp-nanos': {
          const millis = BigInt(Math.trunc(value.getTime()));
          return (millis * 1_000_000n).toString();
        }
        default:
          return null;
      }
    })();

    if (logicalTimestamp !== null && ['int', 'integer', 'long', 'number'].includes(baseType)) {
      return logicalTimestamp;
    }

    return value.toISOString();
  }

  if (typeof value === 'number' && Number.isFinite(value)) {
    return String(value);
  }
  if (typeof value === 'bigint') {
    return value.toString();
  }
  if (typeof value === 'object') {
    try {
      return JSON.stringify(value);
    } catch {
      return String(value);
    }
  }
  return String(value);
}

function setControlGroupValue(controls, value, spec) {
  if (!controls || controls.length === 0) return false;
  const [first] = controls;
  if (!first) return false;

  const normalizedValue = value === undefined || value === null ? '' : String(value);
  const path = first?.dataset ? first.dataset.path : null;

  if (first.tagName === 'SELECT') {
    const options = Array.from(first.options || []);
    if (options.some((opt) => opt.value === normalizedValue)) {
      controls.forEach((select) => {
        select.value = normalizedValue;
      });
      controls.forEach((select) => {
        select.classList?.remove && select.classList.remove('invalid');
      });
      if (path) {
        refreshRecordSnapshotsForPath(path);
      }
      return true;
    }
    return false;
  }

  if (first.tagName === 'INPUT' && first.type === 'radio') {
    let matched = false;
    controls.forEach((ctrl) => {
      const candidate = String(ctrl.value);
      if (candidate === normalizedValue) {
        ctrl.checked = true;
        matched = true;
      } else {
        ctrl.checked = false;
      }
      if (ctrl.classList && typeof ctrl.classList.remove === 'function') {
        ctrl.classList.remove('invalid');
      }
    });
    if (matched && path) {
      refreshRecordSnapshotsForPath(path);
    }
    return matched;
  }

  if (first.dataset && first.dataset.byteField === 'true') {
    const normalized = normalizeHexInput(normalizedValue);
    if (typeof normalized !== 'string') return false;
    controls.forEach((ctrl) => {
      ctrl.value = normalized;
      if (ctrl.classList && typeof ctrl.classList.remove === 'function') {
        ctrl.classList.remove('invalid');
      }
    });
    if (path) {
      refreshRecordSnapshotsForPath(path);
    }
    return true;
  }

  controls.forEach((ctrl) => {
    ctrl.value = normalizedValue;
    if (ctrl.classList && typeof ctrl.classList.remove === 'function') {
      ctrl.classList.remove('invalid');
    }
  });
  if (path) {
    refreshRecordSnapshotsForPath(path);
  }
  return true;
}

function populateFieldsFromProvided(raw, options = {}) {
  const providedMap =
    options && typeof options === 'object' && options.populatedMap instanceof Map
      ? options.populatedMap
      : null;
  const builtMap = providedMap || buildPopulatedValueMap(raw);
  const valueMap = builtMap instanceof Map ? builtMap : new Map();
  const allowPrefillFallbacks =
    options && Object.prototype.hasOwnProperty.call(options, 'allowPrefillFallbacks')
      ? Boolean(options.allowPrefillFallbacks)
      : valueMap.size === 0;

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

    let candidateValue = rawValue;
    if (spec !== undefined && spec !== null) {
      let typeLabel = spec.type;
      if (Array.isArray(typeLabel)) {
        typeLabel = typeLabel.find((t) => t && String(t).toLowerCase() !== 'null') ?? typeLabel[0];
      }
      typeLabel = typeLabel ? String(typeLabel).toLowerCase() : '';
      if (typeLabel === 'list') typeLabel = 'array';
      if (typeLabel === 'dictionary' || typeLabel === 'dict') typeLabel = 'map';
      const allowsNull = spec.nullable === true || typeLabel === 'null';
      const enumValues = Array.isArray(spec.enum) ? spec.enum : null;
      const allowsLiteralNullString = Array.isArray(enumValues)
        ? enumValues.some((value) => value === 'null') &&
          !enumValues.some((value) => value === null)
        : false;
      const avroNullDefault = spec?.avroNullDefault === true;
      if (allowsNull && candidateValue === 'null' && !allowsLiteralNullString && !avroNullDefault) {
        candidateValue = null;
      }
    }

    const formatted = formatValueForSpec(candidateValue, spec);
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
    const label = entry.displayPath || entry.originalKeys?.[0] || path;
    applyCandidate(path, entry.value, spec, label, {
      force: false,
      count: true,
    });
  });

  const fields = Array.isArray(CURRENT.fields) ? CURRENT.fields : [];
  const shouldInjectFallbacks = allowPrefillFallbacks === true;
  const prefillContext = shouldInjectFallbacks ? {} : undefined;
  fields.forEach((field) => {
    if (!field) return;
    const rawPath = field.path || field.name;
    if (!rawPath) return;
    const canonical = canonicalizePathKey(rawPath);
    const path = canonical ? canonical.escaped : rawPath;
    const display = canonical ? canonical.display : rawPath;
    const spec = specByPath[path] || field;

    if (Object.prototype.hasOwnProperty.call(field, 'const')) {
      const shouldCount = !assigned.has(path);
      applyCandidate(path, field.const, spec, display, {
        force: true,
        count: shouldCount,
      });
      return;
    }

    if (assigned.has(path)) return;

    if (!shouldInjectFallbacks) {
      return;
    }

    if (typeof field.pattern === 'string' && field.pattern !== '') {
      const sample = prefillValueFn(field, prefillContext);
      if (sample !== undefined && sample !== null) {
        applyCandidate(path, sample, spec, display, {
          force: true,
          count: true,
        });
      }
    }
  });

  if (total === 0) {
    return null;
  }

  return { total, applied, missing };
}

function normalizeAppPropKey(key) {
  if (key === undefined || key === null) return '';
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
  if (field?.name) {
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
    const keyString = String(key || '');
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
        const pathKey = segments.join('.');
        registerForKey(pathKey, value);
        return;
      }
      entries.forEach(([childKey, childValue]) => {
        visit(childValue, segments.concat(String(childKey)));
      });
      return;
    }
    const pathKey = segments.join('.');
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
  if (typeof structuredClone === 'function') {
    try {
      return structuredClone(raw);
    } catch (err) {
      console.warn('structuredClone failed for app properties; falling back to JSON copy.', err);
    }
  }
  try {
    return JSON.parse(JSON.stringify(raw));
  } catch (err) {
    console.warn('Failed to JSON-clone app properties; returning shallow copy.', err);
    return { ...raw };
  }
}

function clearAppPropertiesState() {
  releaseAppPropsMessageHeaderLocks({ silent: true });
  appPropsState.raw = null;
  appPropsState.json = null;
  appPropsState.avro = null;
  appPropsState.sourceFormat = '';
  appPropsState.index = new Map();
  appPropsState.fileName = '';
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
        fileInput.value = '';
      } catch (err) {
        /* Ignore environments that disallow programmatic clearing. */
      }
    }
    if (schemaUrl) {
      schemaUrl.value = '';
    }
  }
  toggleLoadEnabled();

  if (clientPropsInput) {
    try {
      clientPropsInput.value = '';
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
      appPropsFileInput.value = '';
    } catch (err) {
      /* Ignore environments that disallow programmatic clearing. */
    }
  }
  updateAppPropsUseButtonState();
  updateAppPropsCheckboxState();

  if (kafkaKeyInput) {
    kafkaKeyInput.value = '';
  }
}

function setAppProperties({ json, avro, format = '', fileName = '' } = {}) {
  const jsonPayload = isPlainObject(json) ? json : {};
  appPropsState.raw = jsonPayload;
  appPropsState.json = jsonPayload;
  appPropsState.avro = avro && typeof avro === 'object' ? avro : null;
  appPropsState.sourceFormat = typeof format === 'string' ? format : '';
  appPropsState.index = buildAppPropertiesIndex(jsonPayload);
  appPropsState.fileName = fileName;
  appPropsState.savedValues.clear();
  CURRENT.appProperties = {
    json: jsonPayload,
    avro: appPropsState.avro,
    format: appPropsState.sourceFormat,
  };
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
    if (record && Object.prototype.hasOwnProperty.call(record, 'value')) {
      const spec = record.spec || null;
      setControlGroupValue(controls, record.value, spec);
    }
    controls.forEach((ctrl, index) => {
      if (!ctrl) return;
      const state = record?.controlStates ? record.controlStates[index] : null;
      if (ctrl.dataset && ctrl.dataset.nullGuard === 'true') {
        ctrl.disabled = true;
      } else if (state && Object.prototype.hasOwnProperty.call(state, 'disabled')) {
        ctrl.disabled = state.disabled;
      } else {
        ctrl.disabled = false;
      }
      if (ctrl.dataset && Object.prototype.hasOwnProperty.call(ctrl.dataset, 'appPropsLocked')) {
        delete ctrl.dataset.appPropsLocked;
      }
      ctrl.classList.remove('app-props-locked');
    });
  });
  appPropsState.savedValues.clear();
  if (!silent) {
    setStatus('Message header overrides disabled.', 'info');
  }
  refreshRecordSummarySnapshots();
}

function applyAppPropsMessageHeader({ silent = false } = {}) {
  if (!appPropsMessageCheckbox || !appPropsMessageCheckbox.checked) {
    return { applied: 0 };
  }
  if (!(appPropsState.index instanceof Map) || appPropsState.index.size === 0) {
    if (!silent) {
      setStatus('Load app-properties before applying them to the message header.', 'err');
    }
    return { applied: 0 };
  }
  const fields = Array.isArray(CURRENT.fields) ? CURRENT.fields : [];
  if (fields.length === 0) {
    if (!silent) {
      setStatus('Load a schema before applying app-properties to the message header.', 'err');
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
    const controlStates = controls.map((ctrl) => ({
      disabled: Boolean(ctrl?.disabled),
    }));

    const ok = setControlGroupValue(controls, formatted, field);
    if (!ok) {
      return;
    }

    controls.forEach((ctrl) => {
      if (!ctrl) return;
      ctrl.disabled = true;
      ctrl.classList.add('app-props-locked');
      if (ctrl.dataset) {
        ctrl.dataset.appPropsLocked = 'true';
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
      const label = appPropsState.fileName || 'app-properties.json';
      const plural = applied === 1 ? '' : 's';
      setStatus(
        `Applied app-properties to ${applied} message header field${plural} from ${label}.`,
        'ok'
      );
    } else {
      setStatus('No message header fields matched the loaded app-properties.', 'info');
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

async function readFileAsText(file) {
  return new Promise((resolve, reject) => {
    if (!file) {
      reject(new Error('No file provided.'));
      return;
    }
    const reader = new FileReader();
    reader.onload = () => {
      const { result } = reader;
      if (typeof result === 'string') {
        resolve(result);
        return;
      }
      if (result instanceof ArrayBuffer) {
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
        return;
      }
      resolve(String(result ?? ''));
    };
    reader.onerror = () => {
      reject(reader.error || new Error('Failed to read file.'));
    };
    try {
      reader.readAsText(file);
    } catch (err) {
      reject(err);
    }
  });
}

async function requestAppPropertiesConversion({ jsonData, file, fileName, format } = {}) {
  if (!API_ENDPOINTS.appProperties) {
    throw new Error('App-properties conversion endpoint is unavailable.');
  }

  let response;
  if (file instanceof File || file instanceof Blob) {
    const form = new FormData();
    if (fileName) {
      form.append('file', file, fileName);
    } else {
      form.append('file', file);
    }
    response = await fetch(API_ENDPOINTS.appProperties, {
      method: 'POST',
      body: form,
    });
  } else if (isPlainObject(jsonData)) {
    response = await fetch(API_ENDPOINTS.appProperties, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ json: jsonData, format }),
    });
  } else {
    throw new Error('Provide JSON data or a file to convert app-properties.');
  }

  let payload;
  try {
    payload = await response.json();
  } catch (err) {
    throw new Error('Failed to parse app-properties conversion response.');
  }

  if (!response.ok) {
    const message =
      payload && typeof payload === 'object' && payload.error
        ? payload.error
        : 'Failed to convert app-properties.';
    throw new Error(message);
  }

  const jsonPayload =
    payload && typeof payload === 'object' && payload.json && typeof payload.json === 'object'
      ? payload.json
      : {};
  const avroPayload =
    payload && typeof payload === 'object' && payload.avro && typeof payload.avro === 'object'
      ? payload.avro
      : null;
  const source =
    payload && typeof payload === 'object' && payload.source && typeof payload.source === 'object'
      ? payload.source
      : null;
  const resolvedFormat =
    source && typeof source.format === 'string'
      ? source.format.trim()
      : typeof format === 'string'
        ? format
        : '';

  return { json: jsonPayload, avro: avroPayload, format: resolvedFormat };
}

function updateAppPropsUseButtonState({ isLoading = false } = {}) {
  if (!btnAppPropsUse) {
    return;
  }
  const hasFileSelected = Boolean(appPropsFileInput?.files && appPropsFileInput.files.length > 0);
  const disableButton = !hasFileSelected || Boolean(isLoading);
  btnAppPropsUse.disabled = disableButton;
  if (disableButton) {
    btnAppPropsUse.setAttribute('aria-disabled', 'true');
  } else {
    removeAttributeIfPossible(btnAppPropsUse, 'aria-disabled');
  }

  if (appPropsFileInput) {
    appPropsFileInput.disabled = Boolean(isLoading);
    if (isLoading) {
      appPropsFileInput.setAttribute('aria-disabled', 'true');
    } else {
      removeAttributeIfPossible(appPropsFileInput, 'aria-disabled');
    }
  }
}

function handleAppPropsFileSelectionChange() {
  updateAppPropsUseButtonState();
}

async function handleAppPropsUseClick() {
  if (!appPropsFileInput || !appPropsFileInput.files || appPropsFileInput.files.length === 0) {
    setStatus('Select an app-properties file before clicking Use.', 'err');
    updateAppPropsUseButtonState();
    return;
  }

  updateAppPropsUseButtonState({ isLoading: true });

  const file = appPropsFileInput.files[0];
  const label = file?.name ? file.name : 'app-properties.json';
  const extension = label.includes('.') ? label.split('.').pop().toLowerCase() : '';
  const mimeType = typeof file.type === 'string' ? file.type.toLowerCase() : '';
  const isAvroFile = extension === 'avro' || mimeType.includes('avro');

  try {
    let conversionResult;

    if (isAvroFile) {
      setStatus(`Uploading ${label}…`, 'info');
      conversionResult = await requestAppPropertiesConversion({
        file,
        fileName: label,
      });
    } else {
      setStatus(`Reading ${label}…`, 'info');
      const text = await readFileAsText(file);
      if (!text || !text.trim()) {
        clearAppPropertiesState();
        setStatus('App-properties file was empty.', 'err');
        return;
      }

      let parsed;
      try {
        parsed = JSON.parse(text);
      } catch (err) {
        clearAppPropertiesState();
        setStatus('Failed to parse app-properties JSON.', 'err');
        return;
      }

      if (!isPlainObject(parsed)) {
        clearAppPropertiesState();
        setStatus('App-properties JSON must contain an object of key/value pairs.', 'err');
        return;
      }

      setStatus(`Converting ${label}…`, 'info');
      conversionResult = await requestAppPropertiesConversion({
        jsonData: parsed,
        format: 'json',
      });
    }

    const { json, avro, format } = conversionResult || {};
    setAppProperties({ json, avro, format, fileName: label });
    const entryCount = appPropsState.index.size;
    if (entryCount === 0) {
      setStatus(`Loaded ${label}, but no usable entries were found.`, 'info');
    } else {
      const plural = entryCount === 1 ? '' : 's';
      const formatLabel =
        typeof format === 'string' && format.trim() ? ` (${format.trim().toUpperCase()})` : '';
      setStatus(
        `Loaded ${label}${formatLabel}. ${entryCount} app-propert${plural === '' ? 'y' : 'ies'} available.`,
        'ok'
      );
    }
  } catch (err) {
    console.error('Failed to process app-properties file:', err);
    clearAppPropertiesState();
    const message = err?.message ? err.message : 'Failed to read app-properties file.';
    setStatus(message, 'err');
  } finally {
    updateAppPropsUseButtonState();
  }
}

function handleAppPropsMessageHeaderChange(event) {
  const checked = Boolean(event?.target && event.target.checked);
  if (!checked) {
    releaseAppPropsMessageHeaderLocks({ silent: false });
    return;
  }
  if (!(appPropsState.index instanceof Map) || appPropsState.index.size === 0) {
    if (appPropsMessageCheckbox) {
      appPropsMessageCheckbox.checked = false;
    }
    setStatus('Load app-properties before applying them to the message header.', 'err');
    return;
  }
  applyAppPropsMessageHeader({ silent: false });
}

function handleAppPropsKafkaHeaderChange(event) {
  const checked = Boolean(event?.target && event.target.checked);
  if (checked && (!(appPropsState.index instanceof Map) || appPropsState.index.size === 0)) {
    if (appPropsKafkaCheckbox) {
      appPropsKafkaCheckbox.checked = false;
    }
    setStatus('Load app-properties before including them in the Kafka headers.', 'err');
    return;
  }
  if (checked) {
    setStatus('Kafka headers will include the loaded app-properties.', 'info');
  } else {
    setStatus('Kafka header app-properties disabled.', 'info');
  }
}

function getKafkaHeaderAppProperties() {
  if (!appPropsKafkaCheckbox || !appPropsKafkaCheckbox.checked) return null;

  const activeKind = typeof CURRENT?.kind === 'string' ? CURRENT.kind.toLowerCase() : '';

  const hasJson = isPlainObject(appPropsState.json) && Object.keys(appPropsState.json).length > 0;
  const hasAvro = appPropsState.avro && typeof appPropsState.avro === 'object';

  if (activeKind === 'avro' && hasAvro) {
    const payload = { format: 'avro' };

    if (typeof appPropsState.avro.binary === 'string' && appPropsState.avro.binary) {
      payload.binary = appPropsState.avro.binary;
    }

    if (isPlainObject(appPropsState.avro.schema)) {
      payload.schema = appPropsState.avro.schema;
    }

    if (
      isPlainObject(appPropsState.avro.entries) &&
      Object.keys(appPropsState.avro.entries).length > 0
    ) {
      payload.entries = appPropsState.avro.entries;
    }

    if (hasJson) {
      payload.json = appPropsState.json;
    }

    return payload;
  }

  if (hasJson) {
    return {
      format: 'json',
      entries: appPropsState.json,
    };
  }

  return null;
}

function hasAppPropertiesContent(candidate) {
  if (!candidate || typeof candidate !== 'object') {
    return false;
  }

  const jsonEntries = isPlainObject(candidate.json)
    ? candidate.json
    : isPlainObject(candidate.entries)
      ? candidate.entries
      : null;
  if (jsonEntries && Object.keys(jsonEntries).length > 0) {
    return true;
  }

  if (typeof candidate.binary === 'string' && candidate.binary) {
    return true;
  }

  const avro = isPlainObject(candidate.avro) ? candidate.avro : null;
  if (avro) {
    if (typeof avro.binary === 'string' && avro.binary) {
      return true;
    }
    if (isPlainObject(avro.entries) && Object.keys(avro.entries).length > 0) {
      return true;
    }
  }

  return false;
}

// ---------- Tree pane integration ----------
{
  const treePaneInitializerSource =
    treePaneModule && typeof treePaneModule.initTreePane === 'function'
      ? treePaneModule
      : treePaneFallback;

  const treePaneContext =
    treePaneInitializerSource.initTreePane({
      dom: {
        treePane,
        statusMsg,
      },
      state: {
        CURRENT,
        mergedFormState,
      },
      constants: {
        CHIP_LABEL_MAP,
        CHIP_ICON_MAP,
        COMPOUND_TYPE_NAMES,
        SCHEMA_SUMMARY_MAX_DEPTH,
        SCHEMA_SUMMARY_MAX_CHILDREN,
      },
      dependencies: {
        ensureMergedFormStateCollections,
        buildFieldDescendantIndex,
        removeAttributeIfPossible,
        escapeHtml,
        syncTreeDependentActionAvailability,
        initializeValidation,
        groupControlsByPath,
        buildSpecByPath,
        setStatus,
        showReadyStatus,
        hasNullAncestor,
        valueFromControlGroup,
        refreshRecordSnapshotsForPath,
        refreshRecordSummarySnapshots,
        refreshKafkaPreview,
        primaryActionButton,
        refreshAppPropertiesBindings,
        applyRecordNullState,
        registerRecordInput,
        registerRecordNullToggle,
        registerControlEvents,
        prefillValueFn,
        decimalMetadata,
        safeCompileRegex,
        resolveDefaultRegexInfo,
        logicalDurationByteLength,
        iconNameForType,
        injectSvgIcon,
        workbenchPrefillZeroFilledHexString,
        normalizeHexInput,
        hexStringFromValue,
        patternValidForInput,
        regexSourceEquals,
      },
      validation: {
        initializeValidation,
        getAttachPerFieldValidation: () => attachPerFieldValidation,
        setAttachPerFieldValidation: (fn) => {
          attachPerFieldValidation = typeof fn === 'function' ? fn : () => {};
          if (typeof globalThis === 'object' && globalThis !== null) {
            globalThis.attachPerFieldValidation = attachPerFieldValidation;
          }
        },
        getValidateValueAgainstSpec: () => validateValueAgainstSpec,
        setValidateValueAgainstSpec: (fn) => {
          validateValueAgainstSpec = typeof fn === 'function' ? fn : () => ({ ok: true });
          if (typeof globalThis === 'object' && globalThis !== null) {
            globalThis.validateValueAgainstSpec = validateValueAgainstSpec;
          }
        },
      },
    }) || {};

  if (typeof treePaneContext.renderMergedFormTree === 'function') {
    renderMergedFormTree = treePaneContext.renderMergedFormTree;
  }
  if (typeof treePaneContext.queryAllTreePane === 'function') {
    queryAllTreePane = treePaneContext.queryAllTreePane;
  }
  if (typeof treePaneContext.isAvroRecordPlaceholderSpec === 'function') {
    isAvroRecordPlaceholderSpec = treePaneContext.isAvroRecordPlaceholderSpec;
  }
  if (typeof globalThis === 'object' && globalThis !== null) {
    globalThis.renderMergedFormTree = renderMergedFormTree;
    globalThis.queryAllTreePane = queryAllTreePane;
    globalThis.isAvroRecordPlaceholderSpec = isAvroRecordPlaceholderSpec;
  }
}
function groupControlsByPath() {
  const map = new Map();
  const inputs = queryAllTreePane('[data-path]');
  inputs.forEach((el) => {
    const key = el.dataset.path;
    if (!map.has(key)) map.set(key, []);
    map.get(key).push(el);
  });
  return map;
}

function valueFromControlGroup(controls) {
  if (!controls || controls.length === 0) return '';
  const [first] = controls;
  if (first && first.tagName === 'INPUT' && first.type === 'radio') {
    for (const el of controls) {
      if (el.checked) return el.value;
    }
    return '';
  }
  if (first?.dataset && first.dataset.byteField === 'true') {
    const normalized = normalizeHexInput(first.value);
    if (first.value !== normalized) first.value = normalized;
    return normalized;
  }
  return first && typeof first.value !== 'undefined' ? first.value : '';
}

const ISO_DATE_PARTS = /^([+-]?\d{4,})-(\d{2})-(\d{2})$/;
const ISO_TIME_PARTS = /^(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?$/;
const ISO_TIMESTAMP_PARTS =
  /^([+-]?\d{4,})-(\d{2})-(\d{2})[Tt ](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})?$/;

const MILLIS_PER_SECOND = 1000n;
const MICROS_PER_MILLI = 1000n;
const MICROS_PER_SECOND = MILLIS_PER_SECOND * MICROS_PER_MILLI;
const NANOS_PER_MICRO = 1000n;
const NANOS_PER_SECOND = MICROS_PER_SECOND * NANOS_PER_MICRO;

function bigIntFromDigits(text) {
  const trimmed = typeof text === 'string' ? text.trim() : '';
  if (!trimmed) {
    return 0n;
  }
  try {
    return BigInt(trimmed);
  } catch {
    return 0n;
  }
}

function validateUtcComponents(year, month, day, hour = 0, minute = 0, second = 0) {
  if (!Number.isFinite(year) || !Number.isFinite(month) || !Number.isFinite(day)) {
    return null;
  }
  if (!Number.isFinite(hour) || !Number.isFinite(minute) || !Number.isFinite(second)) {
    return null;
  }
  const millis = Date.UTC(year, month - 1, day, hour, minute, second);
  if (!Number.isFinite(millis)) {
    return null;
  }
  const check = new Date(millis);
  if (
    check.getUTCFullYear() !== year ||
    check.getUTCMonth() !== month - 1 ||
    check.getUTCDate() !== day ||
    check.getUTCHours() !== hour ||
    check.getUTCMinutes() !== minute ||
    check.getUTCSeconds() !== second
  ) {
    return null;
  }
  return millis;
}

function parseIsoDateToDays(value) {
  const match = ISO_DATE_PARTS.exec(value);
  if (!match) {
    return null;
  }
  const year = Number.parseInt(match[1], 10);
  const month = Number.parseInt(match[2], 10);
  const day = Number.parseInt(match[3], 10);
  const baseMillis = validateUtcComponents(year, month, day);
  if (baseMillis === null) {
    return null;
  }
  const days = Math.trunc(baseMillis / 86_400_000);
  if (!Number.isFinite(days)) {
    return null;
  }
  return BigInt(days).toString();
}

function parseIsoTimeToUnit(value, precision) {
  const match = ISO_TIME_PARTS.exec(value);
  if (!match) {
    return null;
  }
  const hour = Number.parseInt(match[1], 10);
  const minute = Number.parseInt(match[2], 10);
  const second = Number.parseInt(match[3], 10);
  if (
    !Number.isFinite(hour) ||
    !Number.isFinite(minute) ||
    !Number.isFinite(second) ||
    hour < 0 ||
    hour > 23 ||
    minute < 0 ||
    minute > 59 ||
    second < 0 ||
    second > 59
  ) {
    return null;
  }
  const fractionDigits = (match[4] || '').slice(0, 9).padEnd(9, '0');
  const totalSeconds = BigInt(hour * 3600 + minute * 60 + second);
  if (precision === 3) {
    const baseMillis = totalSeconds * MILLIS_PER_SECOND;
    const millisPart = bigIntFromDigits(fractionDigits.slice(0, 3));
    return (baseMillis + millisPart).toString();
  }
  if (precision === 6) {
    const baseMicros = totalSeconds * MICROS_PER_SECOND;
    const microsPart = bigIntFromDigits(fractionDigits.slice(0, 6));
    return (baseMicros + microsPart).toString();
  }
  if (precision === 9) {
    const baseNanos = totalSeconds * NANOS_PER_SECOND;
    const nanosPart = bigIntFromDigits(fractionDigits);
    return (baseNanos + nanosPart).toString();
  }
  return null;
}

function parseIsoTimestampToUnit(value, precision, treatAsLocal) {
  const match = ISO_TIMESTAMP_PARTS.exec(value);
  if (!match) {
    return null;
  }
  const year = Number.parseInt(match[1], 10);
  const month = Number.parseInt(match[2], 10);
  const day = Number.parseInt(match[3], 10);
  const hour = Number.parseInt(match[4], 10);
  const minute = Number.parseInt(match[5], 10);
  const second = Number.parseInt(match[6], 10);
  const baseMillis = validateUtcComponents(year, month, day, hour, minute, second);
  if (baseMillis === null) {
    return null;
  }
  let adjustedMillis = baseMillis;
  const zone = match[8] || '';
  if (!treatAsLocal && zone && zone !== 'Z') {
    const sign = zone[0] === '-' ? -1 : 1;
    const offsetHour = Number.parseInt(zone.slice(1, 3), 10);
    const offsetMinute = Number.parseInt(zone.slice(4, 6), 10);
    if (!Number.isFinite(offsetHour) || !Number.isFinite(offsetMinute)) {
      return null;
    }
    const offsetMinutes = sign * (offsetHour * 60 + offsetMinute);
    adjustedMillis -= offsetMinutes * 60_000;
  }
  const baseMillisBig = BigInt(Math.trunc(adjustedMillis));
  const normalizedFraction = (match[7] || '').slice(0, 9).padEnd(9, '0');
  const millisPart = bigIntFromDigits(normalizedFraction.slice(0, 3));
  const microsPart = bigIntFromDigits(normalizedFraction.slice(0, 6));
  const nanosPart = bigIntFromDigits(normalizedFraction);

  if (precision === 3) {
    return (baseMillisBig + millisPart).toString();
  }
  if (precision === 6) {
    return (baseMillisBig * MICROS_PER_MILLI + microsPart).toString();
  }
  if (precision === 9) {
    return (baseMillisBig * MICROS_PER_MILLI * NANOS_PER_MICRO + nanosPart).toString();
  }
  return null;
}

function normalizeTemporalIntegerLiteral(rawValue, logicalType) {
  if (typeof rawValue !== 'string') {
    return null;
  }
  const trimmed = rawValue.trim();
  if (!trimmed || RX_SIGNED_INTEGER.test(trimmed)) {
    return null;
  }

  switch (logicalType) {
    case 'date':
      return parseIsoDateToDays(trimmed);
    case 'time-millis':
      return parseIsoTimeToUnit(trimmed, 3);
    case 'time-micros':
      return parseIsoTimeToUnit(trimmed, 6);
    case 'time-nanos':
      return parseIsoTimeToUnit(trimmed, 9);
    case 'timestamp-millis':
      return parseIsoTimestampToUnit(trimmed, 3, false);
    case 'timestamp-micros':
      return parseIsoTimestampToUnit(trimmed, 6, false);
    case 'timestamp-nanos':
      return parseIsoTimestampToUnit(trimmed, 9, false);
    case 'local-timestamp-millis':
      return parseIsoTimestampToUnit(trimmed, 3, true);
    case 'local-timestamp-micros':
      return parseIsoTimestampToUnit(trimmed, 6, true);
    case 'local-timestamp-nanos':
      return parseIsoTimestampToUnit(trimmed, 9, true);
    default:
      return null;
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
      const message = validation.msg || `“${spec?.name ?? path ?? 'field'}” is invalid.`;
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

  const message = validation.message || 'Please correct the highlighted fields.';
  setStatus(message, 'err');

  const controls = Array.isArray(validation.controls)
    ? validation.controls
    : validation.controls
      ? [validation.controls]
      : [];

  controls.forEach((ctrl) => {
    if (ctrl?.classList) {
      ctrl.classList.add('invalid');
    }
  });

  const first = controls[0];
  if (first) {
    setTimeout(() => {
      first.focus();
      if (typeof first.select === 'function') {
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

  (CURRENT.fields || []).forEach((f) => {
    const key = fieldPathKey(f);
    if (!key || hasNullAncestor(key)) return;
    if (!Object.prototype.hasOwnProperty.call(flatRaw, key)) {
      if (isAvroRecordPlaceholderSpec(f)) {
        return;
      }
      flatRaw[key] = '';
    }
  });

  const flatCoerced = {};
  const coercionErrors = [];
  Object.entries(flatRaw).forEach(([path, raw]) => {
    const spec = specByPath[path];
    try {
      flatCoerced[path] = coerceBySpec(raw, spec);
    } catch (err) {
      const info = err?.coercion;
      coercionErrors.push({
        path: info?.path || path,
        message: info?.message || err?.message || 'Invalid value.',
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
  let t = spec?.type ? String(spec.type).toLowerCase() : '';
  if (Array.isArray(spec?.enum) && spec.enum.length > 0) return String(raw);

  if (spec && Object.prototype.hasOwnProperty.call(spec, 'const')) {
    return spec.const;
  }

  // normalize aliases
  if (t === 'list') t = 'array';
  if (t === 'dictionary' || t === 'dict') t = 'map';

  const s = String(raw ?? '').trim();
  const logicalType = (spec?.logicalType || '').toLowerCase();
  const baseType = t;
  const decimalMeta = decimalMetadata(spec);
  const decimalBytesDetails = decimalBytesSpecDetails(spec, decimalMeta);
  const treatAsBinaryDecimal = Boolean(decimalBytesDetails);
  if (decimalMeta && !treatAsBinaryDecimal) {
    t = 'decimal';
  }
  const allowNull = spec?.nullable === true || t === 'null';
  const fieldLabel = spec?.name ?? 'field';
  const logicalDurationHint = logicalDurationByteLength(spec, logicalType);
  const raiseCoercionError = (message) => {
    const err = new Error(message);
    err.coercion = {
      path: spec?.path || spec?.name || '',
      message,
    };
    throw err;
  };

  if (allowNull && (s === '' || isNullLiteral(s))) {
    const schemaKind = typeof CURRENT?.kind === 'string' ? CURRENT.kind.toLowerCase() : '';
    const isEmptyPlaceholder = s === '';
    const isNullOnlySpec = (() => {
      if (baseType === 'null') {
        return true;
      }
      const declaredType = spec?.type;
      if (typeof declaredType === 'string') {
        return declaredType.toLowerCase() === 'null';
      }
      if (Array.isArray(declaredType)) {
        if (declaredType.length !== 1) {
          return false;
        }
        const [firstType] = declaredType;
        if (typeof firstType === 'string') {
          return firstType.toLowerCase() === 'null';
        }
        if (firstType && typeof firstType === 'object' && typeof firstType.type === 'string') {
          return firstType.type.toLowerCase() === 'null';
        }
        return false;
      }
      if (
        declaredType &&
        typeof declaredType === 'object' &&
        typeof declaredType.type === 'string'
      ) {
        return declaredType.type.toLowerCase() === 'null';
      }
      return false;
    })();

    if (schemaKind === 'json' && isEmptyPlaceholder && isNullOnlySpec) {
      return '';
    }

    return null;
  }

  if (t === 'null') {
    return null;
  }

  switch (t) {
    case 'integer':
    case 'int':
    case 'long': {
      if (s === '') {
        return 0;
      }

      let literal = s;
      if (logicalType) {
        const normalizedTemporal = normalizeTemporalIntegerLiteral(raw, logicalType);
        if (typeof normalizedTemporal === 'string' && normalizedTemporal.trim() !== '') {
          literal = normalizedTemporal;
        }
      }

      const parsed = parseIntegerLiteral(literal);
      const avroType = spec?.avroType ? String(spec.avroType).toLowerCase() : '';
      const fallbackExpected =
        avroType === 'int' ? 'an Avro int' : avroType === 'long' ? 'an Avro long' : 'an integer';
      const expectedMessage = `“${fieldLabel}” must be ${fallbackExpected}.`;

      if (!parsed) {
        raiseCoercionError(expectedMessage);
      }

      const { bigIntValue, fitsInNumber } = parsed;
      const useBigInt = avroType === 'long' || !fitsInNumber;
      const minNum = spec?.minimum ?? spec?.min;
      const maxNum = spec?.maximum ?? spec?.max;
      const avroMin = spec?.avroMin ?? null;
      const avroMax = spec?.avroMax ?? null;
      const multipleOf = spec?.multipleOf;

      const rangeMessage = (() => {
        if (avroType === 'int' || avroType === 'long') {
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
    case 'number':
    case 'float':
    case 'double': {
      const n = Number(s);
      return Number.isFinite(n) ? n : 0.0;
    }
    case 'decimal': {
      const normalized = normalizeDecimalInput(s, decimalMeta);
      if (!normalized) {
        const name = spec?.name ?? 'field';
        raiseCoercionError(`“${name}” must be ${decimalExpectation(decimalMeta)}.`);
      }
      return normalized.normalized;
    }
    case 'boolean':
      if (typeof raw === 'boolean') return raw;
      return s.toLowerCase() === 'true';

    case 'bytes': {
      if (s === '') {
        if (Number.isFinite(logicalDurationHint) && logicalDurationHint > 0) {
          return Array.from({ length: Math.trunc(logicalDurationHint) }, () => 0);
        }
        return [];
      }
      if (decimalBytesDetails) {
        const parsedDecimalBytes = parseDecimalByteInputFromString(s, decimalBytesDetails);
        if (!parsedDecimalBytes) {
          raiseCoercionError(
            `“${fieldLabel}” must be ${decimalBytesExpectation(decimalBytesDetails)}.`
          );
        }
        return parsedDecimalBytes.bytes;
      }
      let parsed;
      try {
        parsed = hexStringToBytes(s);
      } catch {
        raiseCoercionError(`“${fieldLabel}” must be a spaced hexadecimal string.`);
      }
      if (
        Number.isFinite(logicalDurationHint) &&
        parsed.length !== Math.trunc(logicalDurationHint)
      ) {
        raiseCoercionError(
          `“${fieldLabel}” must contain exactly ${Math.trunc(logicalDurationHint)} bytes.`
        );
      }
      return parsed;
    }

    case 'fixed': {
      const size = num(spec?.size);
      const fixedSize = Number.isFinite(size) ? Math.trunc(size) : undefined;
      if (s === '') {
        if (Number.isFinite(fixedSize) && fixedSize > 0) {
          return Array.from({ length: fixedSize }, () => 0);
        }
        return [];
      }
      if (decimalBytesDetails) {
        const parsedDecimalBytes = parseDecimalByteInputFromString(s, decimalBytesDetails);
        if (!parsedDecimalBytes) {
          raiseCoercionError(
            `“${fieldLabel}” must be ${decimalBytesExpectation(decimalBytesDetails)}.`
          );
        }
        if (Number.isFinite(fixedSize) && parsedDecimalBytes.bytes.length !== fixedSize) {
          raiseCoercionError(`“${fieldLabel}” must contain exactly ${fixedSize} bytes.`);
        }
        return parsedDecimalBytes.bytes;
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

    case 'array': {
      if (s === '') return []; // treat empty as empty array
      try {
        const v = JSON.parse(s);
        return Array.isArray(v) ? v : [];
      } catch {
        return [];
      }
    }
    case 'map':
    case 'object': {
      if (s === '') return {}; // treat empty as empty object/map
      try {
        const v = JSON.parse(s);
        return v && typeof v === 'object' && !Array.isArray(v) ? v : {};
      } catch {
        return {};
      }
    }
    default:
      return s || spec?.name || 'val';
  }
}

function expandFlat(map) {
  const root = {};
  Object.entries(map).forEach(([path, value]) => {
    const parts = splitPathSegments(path);
    let cur = root;
    for (let i = 0; i < parts.length; i++) {
      const p = parts[i];
      const last = i === parts.length - 1;
      if (last) {
        const existing = cur[p];
        if (
          existing &&
          typeof existing === 'object' &&
          existing !== null &&
          !Array.isArray(existing) &&
          (typeof value !== 'object' || value === null || Array.isArray(value))
        ) {
          continue;
        }
        cur[p] = value;
      } else {
        const existing = cur[p];
        if (
          !existing ||
          typeof existing !== 'object' ||
          existing === null ||
          Array.isArray(existing)
        ) {
          cur[p] = {};
        }
        cur = cur[p];
      }
    }
  });
  return root;
}

async function regenerateFormValues(options = {}) {
  const { silentOnSuccess = false } = options || {};
  const seedSchema = CURRENT.effective_schema || CURRENT.flattened_schema;
  if (!seedSchema) {
    setStatus('Load a schema first.', 'err');
    return { ok: false, reason: 'missing-schema' };
  }

  const validation = enforceFormValidity();
  if (!validation?.ok) {
    return { ok: false, reason: 'invalid-form' };
  }

  CURRENT.regenerateHits = (CURRENT.regenerateHits + 1) >>> 0;
  try {
    CURRENT.seedBase = prefillComputeDynamicSeedBase({
      schema: seedSchema,
      hits: CURRENT.regenerateHits,
      timestamp: Date.now(),
    });
    CURRENT.seedBase = CURRENT.seedBase >>> 0;
  } catch {
    CURRENT.seedBase = (CURRENT.seedBase + 1) >>> 0;
  }
  renderMergedFormTree({ reason: 'regenerate' });

  if (usesKafkaWorkflow) {
    try {
      const maybePromise = refreshKafkaPreview();
      if (maybePromise && typeof maybePromise.then === 'function') {
        await maybePromise;
      }
    } catch (err) {
      console.error('Failed to refresh Kafka preview:', err);
    }
  }

  if (!silentOnSuccess) {
    setStatus('Values regenerated.', 'ok');
  }

  return { ok: true };
}

function tryBuildInstanceFromForm() {
  try {
    return { ok: true, instance: buildInstanceFromForm() };
  } catch (err) {
    if (err?.coercionErrors?.length) {
      const first = err.coercionErrors[0];
      setStatus(first.message, 'err');
      const target = queryAllTreePane('[data-path]').find((el) => el.dataset.path === first.path);
      if (target) {
        target.classList.add('invalid');
        setTimeout(() => {
          target.focus();
          target.select && target.select();
        }, 0);
      }
      return { ok: false, reason: 'coercion-error' };
    }
    console.error('Failed to build instance:', err);
    setStatus('Failed to prepare payload.', 'err');
    return { ok: false, reason: 'build-error' };
  }
}

function cloneExportInstance(value) {
  if (typeof structuredClone === 'function') {
    try {
      return structuredClone(value);
    } catch {
      // Fallback to JSON copy below.
    }
  }
  try {
    return JSON.parse(JSON.stringify(value));
  } catch {
    if (!value || typeof value !== 'object') {
      return value;
    }
    if (Array.isArray(value)) {
      return value.map((item) => cloneExportInstance(item));
    }
    const out = {};
    for (const [key, entry] of Object.entries(value)) {
      out[key] = cloneExportInstance(entry);
    }
    return out;
  }
}

// ---------- Regenerate ----------
if (btnRegenerate) {
  btnRegenerate.addEventListener('click', async () => {
    await regenerateFormValues();
  });
}

// ---------- Primary action ----------
function formatLegacyExportSuccessStatus(bulkCount) {
  if (!isSchemaStudio && !isRegistryViewer) {
    return null;
  }

  const metadataCandidate =
    CURRENT && typeof CURRENT.metadata === 'object' && CURRENT.metadata !== null
      ? CURRENT.metadata
      : null;

  const schemaName =
    metadataCandidate && typeof metadataCandidate.name === 'string'
      ? metadataCandidate.name.trim()
      : '';
  const schemaSubject =
    metadataCandidate && typeof metadataCandidate.subject === 'string'
      ? metadataCandidate.subject.trim()
      : '';
  const schemaLabel = schemaName || schemaSubject || 'Schema';

  const kindLabel = typeof CURRENT?.kind === 'string' ? CURRENT.kind.trim().toUpperCase() : '';

  const parsedCount = Number.parseInt(bulkCount, 10);
  const normalizedCount = Number.isFinite(parsedCount) && parsedCount > 0 ? parsedCount : 1;

  const schemaWithFormat = kindLabel ? `${schemaLabel} ${kindLabel}` : schemaLabel;

  return `${schemaWithFormat} exported with ${normalizedCount} generated record(s)`;
}

if (primaryActionButton && usesLegacyExport) {
  primaryActionButton.addEventListener('click', async () => {
    if (!CURRENT.kind) {
      setStatus('Load a schema first.', 'err');
      return;
    }

    // Block action if any field invalid (safety; blur handlers already enforce)
    const inputs = queryAllTreePane('[data-path]');
    const specByPath = {};
    (CURRENT.fields || []).forEach((f) => {
      specByPath[f.path || f.name] = f;
    });

    for (const el of inputs) {
      const path = el?.dataset?.path;
      if (path && hasNullAncestor(path)) {
        continue;
      }
      const { ok, msg } = validateValueAgainstSpec(el.value, specByPath[path]);
      if (!ok) {
        setStatus(msg, 'err');
        el.classList.add('invalid');
        el.focus();
        el.select && el.select();
        return;
      }
    }

    const buildResult = tryBuildInstanceFromForm();
    if (!buildResult.ok) {
      return;
    }
    const instance = buildResult.instance;

    const bulkExportCount = syncBulkActionCountInputDisplay();
    if (
      !Number.isInteger(bulkExportCount) ||
      bulkExportCount < BULK_ACTION_COUNT_MIN ||
      bulkExportCount > BULK_LEGACY_EXPORT_COUNT_MAX
    ) {
      setStatus(
        `Enter a bulk export count from ${BULK_ACTION_COUNT_MIN} to ${BULK_LEGACY_EXPORT_COUNT_MAX}.`,
        'err'
      );
      if (bulkActionCountInput) {
        if (typeof bulkActionCountInput.focus === 'function') {
          bulkActionCountInput.focus();
        }
        if (typeof bulkActionCountInput.select === 'function') {
          bulkActionCountInput.select();
        }
      }
      return;
    }

    resetBulkActionCountInput();

    const isBulkExport = bulkExportCount > 1;
    const collectedInstances = isBulkExport ? [cloneExportInstance(instance)] : null;

    if (isBulkExport) {
      primaryActionButton.disabled = true;
      for (let i = 1; i < bulkExportCount; i += 1) {
        const regenResult = await regenerateFormValues({
          silentOnSuccess: true,
        });
        if (!regenResult?.ok) {
          primaryActionButton.disabled = false;
          return;
        }
        const nextBuild = tryBuildInstanceFromForm();
        if (!nextBuild.ok) {
          primaryActionButton.disabled = false;
          return;
        }
        collectedInstances.push(cloneExportInstance(nextBuild.instance));
      }
    }

    console.log('Export payload ->', {
      kind: CURRENT.kind,
      schema: CURRENT.flattened_schema,
      dummy_envelope: CURRENT.dummy_envelope,
      instance,
      bulk_count: bulkExportCount,
      instances: collectedInstances || undefined,
    });

    try {
      const exportUrl = API_ENDPOINTS.export;
      const payload = {
        kind: CURRENT.kind,
        flattened_schema: CURRENT.flattened_schema,
        dummy_envelope:
          CURRENT.dummy_envelope && typeof CURRENT.dummy_envelope === 'object'
            ? { ...CURRENT.dummy_envelope }
            : null,
        instance,
        bulk_count: bulkExportCount,
      };
      if (isBulkExport && collectedInstances) {
        payload.instances = collectedInstances.map((record) => cloneExportInstance(record));
      }
      const serializedBody = serializeExportPayload(payload);
      if (typeof serializedBody !== 'string' || serializedBody.length === 0) {
        if (isBulkExport) {
          primaryActionButton.disabled = false;
        }
        setStatus('Failed to prepare export payload.', 'err');
        console.error('Failed to serialise export payload', payload);
        return;
      }
      const res = await fetch(exportUrl, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: serializedBody,
      });

      if (!res.ok) {
        const data = await res.json().catch(() => ({}));
        setStatus(data.error || `Export failed (${res.status})`, 'err');
        console.error('Export failed:', res.status, data);
        return;
      }

      const ctype = (res.headers.get('Content-Type') || '').toLowerCase();
      const blob = await res.blob();

      let filename;
      if (ctype.includes('application/zip')) {
        filename = 'export_debug.zip';
        const errHdr = res.headers.get('X-Validation-Error');
        setStatus(
          errHdr
            ? `Validation failed — ${errHdr}. Downloaded debug ZIP (see error.txt).`
            : 'Validation failed. Downloaded debug ZIP (see error.txt).',
          'err'
        );
      } else if (ctype.includes('application/avro')) {
        filename = 'export.avro';
        const statusMessage =
          formatLegacyExportSuccessStatus(bulkExportCount) || 'Avro export complete.';
        setStatus(statusMessage, 'ok');
      } else {
        filename = 'export.json';
        const statusMessage =
          formatLegacyExportSuccessStatus(bulkExportCount) || 'JSON export complete.';
        setStatus(statusMessage, 'ok');
      }

      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url;
      a.download = filename;
      a.click();
      URL.revokeObjectURL(url);

      primaryActionButton.disabled = false;
    } catch (err) {
      const exportUrl = API_ENDPOINTS.export;
      setStatus(`Network error calling ${exportUrl}`, 'err');
      console.error(`Network error calling ${exportUrl}:`, err);
    } finally {
      if (isBulkExport) {
        primaryActionButton.disabled = false;
      }
    }
  });
}

function ensureSendPayloadFromPreview(previewResult) {
  if (!previewResult || typeof previewResult !== 'object') {
    setStatus('Failed to prepare message payload.', 'err');
    return { ok: false };
  }

  if (!previewResult.ok) {
    switch (previewResult.reason) {
      case 'invalid-partition':
        setStatus(
          previewResult.message || 'Kafka partition must be a non-negative integer.',
          'err'
        );
        return { ok: false };
      case 'coercion-error': {
        const firstError =
          Array.isArray(previewResult.coercionErrors) && previewResult.coercionErrors.length > 0
            ? previewResult.coercionErrors[0]
            : null;
        const message =
          firstError?.message || previewResult.message || 'Failed to prepare message payload.';
        setStatus(message, 'err');
        if (firstError?.path) {
          const target = queryAllTreePane('[data-path]').find(
            (el) => el.dataset.path === firstError.path
          );
          if (target) {
            target.classList.add('invalid');
            setTimeout(() => {
              target.focus();
              if (typeof target.select === 'function') {
                target.select();
              }
            }, 0);
          }
        }
        return { ok: false };
      }
      case 'build-error':
      case 'serialization-error':
        setStatus(previewResult.message || 'Failed to prepare message payload.', 'err');
        return { ok: false };
      case 'missing-schema':
        setStatus('Load a schema first.', 'err');
        return { ok: false };
      case 'uninitialized': {
        if (
          consumerState &&
          consumerState.renderedMessageActive &&
          consumerState.renderedMessageValue !== null &&
          consumerState.renderedMessageValue !== undefined
        ) {
          const fallbackPayload = safeCloneConsumerPreviewValue(consumerState.renderedMessageValue);
          return { ok: true, payload: fallbackPayload };
        }
        setStatus('Load a message before sending.', 'err');
        return { ok: false };
      }
      default:
        if (previewResult.message) {
          setStatus(previewResult.message, 'err');
        }
        return { ok: false };
    }
  }

  const payload = previewResult.payload;
  if (!payload || typeof payload !== 'object') {
    setStatus('Failed to prepare message payload.', 'err');
    return { ok: false };
  }

  if (isKafkaProducer) {
    const topicValueCandidate = (() => {
      if (typeof payload.topic === 'string') {
        return payload.topic.trim();
      }
      if (payload.kafka && typeof payload.kafka.topic === 'string') {
        return payload.kafka.topic.trim();
      }
      return '';
    })();
    const topicValue = topicValueCandidate || '';
    if (!topicValue) {
      setStatus('Select or enter a Kafka topic before sending.', 'err');
      if (kafkaTopicInput) {
        kafkaTopicInput.focus();
      }
      return { ok: false };
    }
  }

  return { ok: true, payload };
}

function extractKafkaMetadataFromPayload(previewPayload) {
  if (!previewPayload || typeof previewPayload !== 'object') {
    return null;
  }

  const metadata = {
    hasTopic: false,
    hasKey: false,
    hasPartition: false,
    hasTopicId: false,
  };

  if (Object.prototype.hasOwnProperty.call(previewPayload, 'topic')) {
    metadata.hasTopic = true;
    metadata.topic = previewPayload.topic;
  } else if (
    previewPayload.kafka &&
    typeof previewPayload.kafka === 'object' &&
    Object.prototype.hasOwnProperty.call(previewPayload.kafka, 'topic')
  ) {
    metadata.hasTopic = true;
    metadata.topic = previewPayload.kafka.topic;
  }

  if (Object.prototype.hasOwnProperty.call(previewPayload, 'topic_id')) {
    metadata.hasTopicId = true;
    metadata.topic_id = previewPayload.topic_id;
  }

  if (Object.prototype.hasOwnProperty.call(previewPayload, 'key')) {
    metadata.hasKey = true;
    metadata.key = previewPayload.key;
  } else if (
    previewPayload.kafka &&
    typeof previewPayload.kafka === 'object' &&
    Object.prototype.hasOwnProperty.call(previewPayload.kafka, 'key')
  ) {
    metadata.hasKey = true;
    metadata.key = previewPayload.kafka.key;
  }

  if (Object.prototype.hasOwnProperty.call(previewPayload, 'partition')) {
    metadata.hasPartition = true;
    metadata.partition = previewPayload.partition;
  } else if (
    previewPayload.kafka &&
    typeof previewPayload.kafka === 'object' &&
    Object.prototype.hasOwnProperty.call(previewPayload.kafka, 'partition')
  ) {
    metadata.hasPartition = true;
    metadata.partition = previewPayload.kafka.partition;
  }

  if (!metadata.hasTopic && !metadata.hasKey && !metadata.hasPartition && !metadata.hasTopicId) {
    return null;
  }

  return metadata;
}

function applyKafkaMetadataToPayload(previewPayload, kafkaMetadata) {
  if (!previewPayload || typeof previewPayload !== 'object') {
    return previewPayload;
  }

  const payloadCopy = { ...previewPayload };

  if (!kafkaMetadata) {
    return payloadCopy;
  }

  if (kafkaMetadata.hasTopic) {
    payloadCopy.topic = kafkaMetadata.topic;
  } else {
    delete payloadCopy.topic;
  }

  if (kafkaMetadata.hasTopicId) {
    payloadCopy.topic_id = kafkaMetadata.topic_id;
  } else {
    delete payloadCopy.topic_id;
  }

  if (kafkaMetadata.hasKey) {
    payloadCopy.key = kafkaMetadata.key;
  } else {
    delete payloadCopy.key;
  }

  if (kafkaMetadata.hasPartition) {
    payloadCopy.partition = kafkaMetadata.partition;
  } else {
    delete payloadCopy.partition;
  }

  return payloadCopy;
}

async function sendKafkaPayload(previewPayload) {
  const payloadForSend = buildPayloadForTransport(previewPayload);
  const serializedPayload = stringifyJsonValue(payloadForSend);
  if (typeof serializedPayload !== 'string' || serializedPayload.length === 0) {
    return {
      ok: false,
      statusKind: 'err',
      statusLabel: 'failed',
      ackMessages: [],
      ackValue: null,
      errorMessage: 'Failed to prepare message payload.',
    };
  }

  const res = await fetch(API_ENDPOINTS.send, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: serializedPayload,
  });

  let data = null;
  try {
    data = await res.json();
  } catch (err) {
    console.error('Failed to parse send response JSON:', err);
  }

  if (!res.ok) {
    const message =
      data && typeof data === 'object' && data.error
        ? data.error
        : `Producer send failed (${res.status}).`;
    return {
      ok: false,
      statusKind: 'err',
      statusLabel: 'failed',
      ackMessages: [],
      ackValue: null,
      errorMessage: message,
    };
  }

  const statusLabel = data && typeof data === 'object' && data.status ? data.status : 'queued';
  const ackValue = data && typeof data === 'object' ? data.ack : null;
  const transportDetails = data && typeof data === 'object' ? data.transport : null;
  const ackMessages = buildAckMessages(ackValue);

  if (
    Array.isArray(ackMessages) &&
    ackMessages.length === 0 &&
    transportDetails &&
    typeof transportDetails === 'object'
  ) {
    const extraMessages = [];
    const transportTopic =
      typeof transportDetails.topic === 'string' ? transportDetails.topic.trim() : '';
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

  const kafkaAck = ackValue && typeof ackValue === 'object' ? ackValue.kafka : null;
  const statusKind = assessKafkaAckStatus(kafkaAck);

  return { ok: true, statusKind, statusLabel, ackMessages, ackValue };
}

// ---------- Send ----------
function buildSendAckSuffix({ ackMessages, ackValue }) {
  if (Array.isArray(ackMessages) && ackMessages.length > 0) {
    return ackMessages.join(' ');
  }

  if (ackValue !== undefined && ackValue !== null) {
    let fallback = '';
    if (typeof ackValue === 'string') {
      fallback = ackValue;
    } else {
      try {
        fallback = JSON.stringify(ackValue);
      } catch {
        fallback = String(ackValue);
      }
    }
    if (fallback) {
      return `Ack: ${fallback}.`;
    }
  }

  return '';
}

function formatSendSuccessMessage(sentCount, suffix = '') {
  const count = Number.isInteger(sentCount) && sentCount > 0 ? sentCount : 1;
  const plural = count === 1 ? '' : 's';
  const baseMessage = `Sent ${count} message${plural}.`;
  return suffix ? `${baseMessage} ${suffix}`.trim() : baseMessage;
}

async function executeSequentialKafkaSends(payloads) {
  const sequence = Array.isArray(payloads) ? payloads.filter(Boolean) : [];
  let sentCount = 0;
  let finalResult = null;

  for (const previewPayload of sequence) {
    const sendResult = await sendKafkaPayload(previewPayload);
    if (!sendResult.ok) {
      return { ok: false, sentCount, finalResult, errorResult: sendResult };
    }
    sentCount += 1;
    finalResult = sendResult;
  }

  return { ok: true, sentCount, finalResult };
}

async function handleSendClick() {
  if (!API_ENDPOINTS.send) {
    setStatus('Send endpoint is unavailable.', 'err');
    return;
  }

  if (!CURRENT.kind) {
    setStatus('Load a schema first.', 'err');
    return;
  }

  const bulkSendCount = syncBulkActionCountInputDisplay();
  if (
    !Number.isInteger(bulkSendCount) ||
    bulkSendCount < BULK_ACTION_COUNT_MIN ||
    bulkSendCount > BULK_KAFKA_SEND_COUNT_MAX
  ) {
    setStatus(
      `Enter a bulk send count from ${BULK_ACTION_COUNT_MIN} to ${BULK_KAFKA_SEND_COUNT_MAX}.`,
      'err'
    );
    if (bulkActionCountInput) {
      if (typeof bulkActionCountInput.focus === 'function') {
        bulkActionCountInput.focus();
      }
      if (typeof bulkActionCountInput.select === 'function') {
        bulkActionCountInput.select();
      }
    }
    return;
  }

  resetBulkActionCountInput();

  const validity = enforceFormValidity();
  if (!validity.ok) {
    return;
  }

  const previewResolution = ensureSendPayloadFromPreview(refreshKafkaPreview());
  if (!previewResolution.ok) {
    return;
  }

  const payload = previewResolution.payload;
  const kafkaMetadata = extractKafkaMetadataFromPayload(payload);
  const payloads = [applyKafkaMetadataToPayload(payload, kafkaMetadata)];

  try {
    if (btnSend) {
      btnSend.disabled = true;
    }
    setStatus('Sending message…', 'info');

    if (bulkSendCount > 1) {
      for (let i = 1; i < bulkSendCount; i += 1) {
        const regenerateResult = await regenerateFormValues({
          silentOnSuccess: true,
        });
        if (!regenerateResult?.ok) {
          setStatus('Unable to regenerate values for bulk send.', 'err');
          return;
        }
        const nextPreview = ensureSendPayloadFromPreview(refreshKafkaPreview());
        if (!nextPreview.ok) {
          return;
        }
        payloads.push(applyKafkaMetadataToPayload(nextPreview.payload, kafkaMetadata));
      }
    }

    const sequenceResult = await executeSequentialKafkaSends(payloads);

    if (!sequenceResult.ok) {
      const failure = sequenceResult.errorResult || {};
      const errorStatusKind = failure.statusKind || 'err';
      const errorMessage = failure.errorMessage || 'Producer send failed.';
      setStatus(errorMessage, errorStatusKind);
      return;
    }

    const { sentCount, finalResult } = sequenceResult;

    if (!finalResult) {
      setStatus('Failed to send message payload.', 'err');
      return;
    }

    const { statusKind, ackMessages, ackValue } = finalResult;

    const suffix = buildSendAckSuffix({ ackMessages, ackValue });
    const finalMessage = formatSendSuccessMessage(sentCount, suffix);
    setStatus(finalMessage, statusKind);
  } catch (err) {
    console.error('Failed to send message:', err);
    setStatus('Network error while sending message.', 'err');
  } finally {
    if (btnSend) {
      btnSend.disabled = false;
    }
  }
}

if (appPropsFileInput) {
  appPropsFileInput.addEventListener('change', handleAppPropsFileSelectionChange);
}

if (btnAppPropsUse) {
  btnAppPropsUse.addEventListener('click', handleAppPropsUseClick);
}

if (appPropsMessageCheckbox) {
  appPropsMessageCheckbox.addEventListener('change', handleAppPropsMessageHeaderChange);
}

if (appPropsKafkaCheckbox) {
  appPropsKafkaCheckbox.addEventListener('change', handleAppPropsKafkaHeaderChange);
}

if (btnSend) {
  btnSend.disabled = true;
  btnSend.setAttribute('aria-disabled', 'true');
  if (usesKafkaWorkflow) {
    btnSend.addEventListener('click', handleSendClick);
  }
}

if (isKafkaConsumer) {
  syncConsumerControls();
  if (btnSubscribe) {
    btnSubscribe.addEventListener('click', handleConsumerSubscribeClick);
  }
  if (btnNext) {
    btnNext.addEventListener('click', handleConsumerNextClick);
  }
  if (typeof window !== 'undefined' && typeof window.addEventListener === 'function') {
    window.addEventListener(CONSUMER_EVENT_NAMES.subscribe, handleConsumerSubscribeEvent);
    window.addEventListener(CONSUMER_EVENT_NAMES.unsubscribe, handleConsumerUnsubscribeEvent);
    window.addEventListener(CONSUMER_EVENT_NAMES.next, handleConsumerNextEvent);
    window.addEventListener(CONSUMER_EVENT_NAMES.message, (messageEvent) => {
      Promise.resolve(handleConsumerMessageEvent(messageEvent)).catch((err) => {
        console.error('Failed to handle consumer message event:', err);
      });
    });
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

  if (typeof target.closest === 'function') {
    return target.closest('.has-tip[data-tip]');
  }

  if (typeof target.matches === 'function' && target.matches('.has-tip[data-tip]')) {
    return target;
  }

  return null;
}

function getTooltipMaxWidth() {
  const viewportWidth = window.innerWidth || document.documentElement.clientWidth || TIP_MAX_WIDTH;
  return Math.min(TIP_MAX_WIDTH, viewportWidth * TIP_MAX_VIEWPORT_RATIO);
}

function getTooltipRequiredWidth(element) {
  const tipText = element.getAttribute('data-tip') || '';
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
    tipTarget.classList.add('tip-right');
  } else {
    tipTarget.classList.remove('tip-right');
  }
}

function handleTooltipLeave(event) {
  const tipTarget = getTooltipTarget(event);
  if (!tipTarget) {
    return;
  }

  tipTarget.classList.remove('tip-right');
}

resetAppForFreshNavigation({ preserveSchemaSources: false });

if (typeof window !== 'undefined' && typeof window.addEventListener === 'function') {
  window.addEventListener('pageshow', (event) => {
    if (event?.persisted) {
      resetAppForFreshNavigation({ preserveSchemaSources: false });
    }
  });
}

document.addEventListener('pointerenter', handleTooltipEnter, true);
document.addEventListener('pointerleave', handleTooltipLeave, true);
document.addEventListener('focusin', handleTooltipEnter, true);
document.addEventListener('focusout', handleTooltipLeave, true);

window.addEventListener('resize', () => {
  document.querySelectorAll('.has-tip[data-tip].tip-right').forEach((element) => {
    if (!shouldFlipTooltip(element)) {
      element.classList.remove('tip-right');
    }
  });
});

if (prefillModule && typeof prefillModule.initializePrefillModule === 'function') {
  const normalizeSeed = (value) => {
    const seed = Number(value);
    if (Number.isFinite(seed)) {
      return seed >>> 0;
    }
    return 0;
  };
  prefillModule.initializePrefillModule({
    getSeedBase: () => CURRENT.seedBase >>> 0,
    setSeedBase: (value) => {
      CURRENT.seedBase = normalizeSeed(value);
    },
    validators: {
      validateValueAgainstSpec,
    },
  });
}

updateAppPropsUseButtonState();
updateAppPropsCheckboxState();
