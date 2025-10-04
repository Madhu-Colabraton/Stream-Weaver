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

