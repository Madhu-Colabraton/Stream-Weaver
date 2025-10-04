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

