(function registerTreePaneModule(globalObject) {
  const moduleAccess = (function getAccess(rootScope) {
    const namespace =
      typeof rootScope === 'object' &&
      rootScope &&
      typeof rootScope.StreamWeaverModuleAccess === 'object'
        ? rootScope.StreamWeaverModuleAccess
        : null;

    if (namespace && typeof namespace.getModuleAccess === 'function') {
      return namespace.getModuleAccess(rootScope);
    }

    if (namespace && typeof namespace.loadSharedGlobals === 'function') {
      return namespace;
    }

    if (typeof require === 'function') {
      try {
        const module = require('./moduleAccess');
        if (module && typeof module.getModuleAccess === 'function') {
          return module.getModuleAccess(rootScope);
        }
        if (module && typeof module.ensureModuleAccess === 'function') {
          return module.ensureModuleAccess(rootScope);
        }
        if (module && typeof module.resolveModuleAccess === 'function') {
          return module.resolveModuleAccess(rootScope);
        }
        if (module && typeof module.loadSharedGlobals === 'function') {
          return module;
        }
      } catch (error) {
        // ignore module resolution errors and fall through to throwing below
      }
    }

    throw new Error('StreamWeaverModuleAccess.getModuleAccess is not available');
  })(globalObject);

  const sharedGlobals = moduleAccess.loadSharedGlobals(globalObject);

  const globalTarget = sharedGlobals.getGlobalTarget(globalObject);

  const NAMESPACE = 'StreamWeaverTreePane';
  const noop = () => {};

  function initTreePane(options = {}) {
    const {
      dom = {},
      state = {},
      constants = {},
      dependencies = {},
      validation = {},
    } = options || {};

    const treePane = dom.treePane || null;
    const statusMsg = dom.statusMsg || null;

    const CURRENT = state && state.CURRENT ? state.CURRENT : {};
    const mergedFormState = state && state.mergedFormState ? state.mergedFormState : {};

    const {
      CHIP_LABEL_MAP = {},
      CHIP_ICON_MAP = {},
      COMPOUND_TYPE_NAMES = new Set(),
      SCHEMA_SUMMARY_MAX_DEPTH = 4,
      SCHEMA_SUMMARY_MAX_CHILDREN = 8,
    } = constants || {};

    const {
      ensureMergedFormStateCollections = noop,
      buildFieldDescendantIndex = () => new Map(),
      removeAttributeIfPossible = noop,
      escapeHtml = (value) => String(value ?? ''),
      syncTreeDependentActionAvailability = noop,
      initializeValidation: initValidationOverride = null,
      groupControlsByPath = () => new Map(),
      buildSpecByPath = () => ({}),
      setStatus = noop,
      showReadyStatus = noop,
      hasNullAncestor = () => false,
      valueFromControlGroup = () => '',
      refreshRecordSnapshotsForPath = noop,
      refreshRecordSummarySnapshots = noop,
      refreshKafkaPreview = noop,
      primaryActionButton = null,
      refreshAppPropertiesBindings = noop,
      applyRecordNullState = noop,
      registerRecordInput = noop,
      registerRecordNullToggle = noop,
      registerControlEvents = noop,
      prefillValueFn = () => undefined,
      decimalMetadata = () => null,
      safeCompileRegex = () => null,
      resolveDefaultRegexInfo = () => null,
      logicalDurationByteLength = () => undefined,
      iconNameForType = () => 'type',
      injectSvgIcon = noop,
      prefillZeroFilledHexString = () => '',
      normalizeHexInput = (value) => value,
      hexStringFromValue = () => '',
      patternValidForInput = () => false,
      regexSourceEquals = () => false,
      num: numOverride = null,
    } = dependencies || {};

    const numFn =
      typeof numOverride === 'function'
        ? numOverride
        : typeof globalTarget.num === 'function'
          ? globalTarget.num
          : (value) => {
              const parsed = Number(value);
              return Number.isFinite(parsed) ? parsed : undefined;
            };

    const initializeValidation =
      typeof initValidationOverride === 'function'
        ? initValidationOverride
        : typeof validation.initializeValidation === 'function'
          ? validation.initializeValidation
          : null;

    let attachPerFieldValidation =
      typeof validation.getAttachPerFieldValidation === 'function'
        ? validation.getAttachPerFieldValidation()
        : typeof validation.attachPerFieldValidation === 'function'
          ? validation.attachPerFieldValidation
          : () => {};

    let validateValueAgainstSpec =
      typeof validation.getValidateValueAgainstSpec === 'function'
        ? validation.getValidateValueAgainstSpec()
        : typeof validation.validateValueAgainstSpec === 'function'
          ? validation.validateValueAgainstSpec
          : () => ({ ok: true });

    const setAttachPerFieldValidation =
      typeof validation.setAttachPerFieldValidation === 'function'
        ? validation.setAttachPerFieldValidation
        : () => {};

    const setValidateValueAgainstSpec =
      typeof validation.setValidateValueAgainstSpec === 'function'
        ? validation.setValidateValueAgainstSpec
        : () => {};

    function updateAttachPerFieldValidation(next) {
      attachPerFieldValidation = typeof next === 'function' ? next : () => {};
      setAttachPerFieldValidation(attachPerFieldValidation);
    }

    function updateValidateValueAgainstSpec(next) {
      validateValueAgainstSpec = typeof next === 'function' ? next : () => ({ ok: true });
      setValidateValueAgainstSpec(validateValueAgainstSpec);
    }

    function ensureCollapsedState({ validPaths } = {}) {
      if (!(CURRENT.collapsedPaths instanceof Set)) {
        CURRENT.collapsedPaths = new Set();
      }

      if (validPaths) {
        const normalized = new Set();
        try {
          for (const value of validPaths) {
            if (value === undefined || value === null) continue;
            normalized.add(String(value));
          }
        } catch (err) {
          console.warn('Failed to normalize collapse state paths', err);
        }
        if (normalized.size > 0) {
          for (const entry of CURRENT.collapsedPaths) {
            if (!normalized.has(entry)) {
              CURRENT.collapsedPaths.delete(entry);
            }
          }
        } else {
          CURRENT.collapsedPaths.clear();
        }
      }

      return CURRENT.collapsedPaths;
    }

    const queueAppPropertiesRefresh = (() => {
      let pending = null;
      let scheduled = false;

      const dispatch = () => {
        scheduled = false;
        const options = pending || { silent: true };
        pending = null;
        try {
          const silent = options.silent !== false;
          refreshAppPropertiesBindings({ silent });
        } catch (err) {
          console.error('Failed to refresh app-properties bindings', err);
        }
      };

      function schedule() {
        if (scheduled) return;
        scheduled = true;
        const run = () => {
          dispatch();
        };
        if (typeof queueMicrotask === 'function') {
          queueMicrotask(run);
        } else if (typeof Promise === 'function' && Promise.resolve) {
          Promise.resolve().then(run, (err) => {
            scheduled = false;
            console.error('Failed to refresh app-properties bindings', err);
          });
        } else {
          setTimeout(run, 0);
        }
      }

      return function queueRefresh(options = {}) {
        const silent = options.silent !== false;
        if (pending) {
          pending.silent = pending.silent && silent;
        } else {
          pending = { silent };
        }
        schedule();
      };
    })();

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

    function buildFieldTree(specMap) {
      const createNode = ({ path, displayPath, segment }) => ({
        path,
        displayPath,
        segment,
        spec: null,
        children: new Map(),
      });

      const root = createNode({ path: '', displayPath: '', segment: '' });

      specMap.forEach((spec, key) => {
        if (!key) return;
        const segments = splitPathSegments(key);
        if (segments.length === 0) {
          root.spec = spec;
          return;
        }

        let current = root;
        let pathPrefix = '';
        let displayPrefix = '';

        for (const segment of segments) {
          const escaped = escapePathSegment(segment);
          pathPrefix = pathPrefix ? `${pathPrefix}.${escaped}` : escaped;
          displayPrefix = displayPrefix ? `${displayPrefix}.${segment}` : segment;

          let next = current.children.get(segment);
          if (!next) {
            next = createNode({
              path: pathPrefix,
              displayPath: displayPrefix,
              segment,
            });
            current.children.set(segment, next);
          }

          current = next;
        }

        current.spec = spec;
      });

      return root;
    }

    function createToggleButton(container, pathKey, collapseState, initiallyCollapsed) {
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'tree-toggle has-tip';

      const applyState = (collapsed) => {
        const icon = collapsed ? '▸' : '▾';
        const label = collapsed ? 'Expand section' : 'Collapse section';
        button.textContent = icon;
        button.setAttribute('aria-label', label);
        button.setAttribute('aria-expanded', String(!collapsed));
        button.setAttribute('data-tip', label);
      };

      applyState(initiallyCollapsed);

      button.addEventListener('click', (event) => {
        event.preventDefault();
        event.stopPropagation();
        const collapsed = !container.classList.contains('collapsed');
        container.classList.toggle('collapsed', collapsed);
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

    function isAvroRecordPlaceholderSpec(spec) {
      return Boolean(spec && spec.avroRecordPlaceholder === true);
    }

    function shouldRenderSpecAsStructural(spec, astNode) {
      if (!spec) return false;
      if (isAvroRecordPlaceholderSpec(spec)) {
        return true;
      }
      const schemaKind = typeof CURRENT.kind === 'string' ? CURRENT.kind.toLowerCase() : '';
      if (schemaKind !== 'avro') return false;
      const specType = typeof spec.type === 'string' ? spec.type.toLowerCase() : '';
      if (specType !== 'object') return false;
      if (!astNode || typeof astNode !== 'object') return false;
      const astKind = typeof astNode.kind === 'string' ? astNode.kind.toLowerCase() : '';
      if (astKind === 'avro-record') return true;
      if (astKind === 'avro-type') {
        const schema = astNode.schema || {};
        const innerType = typeof schema.type === 'string' ? schema.type.toLowerCase() : '';
        if (innerType === 'record') {
          return true;
        }
      }
      return false;
    }

    function looksLikeJsonStructure(value) {
      if (typeof value !== 'string') {
        return false;
      }
      const trimmed = value.trim();
      if (!trimmed) {
        return false;
      }
      if (
        (trimmed.startsWith('{') && trimmed.endsWith('}')) ||
        (trimmed.startsWith('[') && trimmed.endsWith(']'))
      ) {
        return true;
      }
      if (
        (trimmed.startsWith('"') && trimmed.endsWith('"')) ||
        (trimmed.startsWith("'") && trimmed.endsWith("'"))
      ) {
        return true;
      }
      return false;
    }

    function coalesce(a, b) {
      return a !== undefined && a !== null ? a : b;
    }

    function typeLabelForStructuralNode(astNode) {
      if (!astNode) return null;
      const helper = getSchemaHelper();
      const label = helper.fallbackLabel(astNode);
      return typeof label === 'string' && label ? label : null;
    }

    function summarizeStructuralNode(astNode, fallbackLabel) {
      if (!astNode) return fallbackLabel || null;
      const helper = getSchemaHelper();
      const summary = helper.summarize(astNode) || helper.fallbackLabel(astNode);
      if (typeof summary === 'string' && summary) {
        return summary;
      }
      return fallbackLabel || null;
    }

    function avroSchemaDictIsCompound(schema) {
      if (!schema) return false;
      if (Array.isArray(schema)) {
        return schema.some((branch) => avroSchemaDictIsCompound(branch));
      }
      if (typeof schema === 'string') {
        return COMPOUND_TYPE_NAMES.has(schema.toLowerCase());
      }
      if (typeof schema === 'object') {
        const typeValue = schema.type;
        if (Array.isArray(typeValue)) {
          return typeValue.some((branch) => avroSchemaDictIsCompound(branch));
        }
        if (typeof typeValue === 'string') {
          return COMPOUND_TYPE_NAMES.has(typeValue.toLowerCase());
        }
      }
      return false;
    }

    function avroNodeIsCompound(node) {
      if (!node) return false;
      const kind = typeof node.kind === 'string' ? node.kind : '';
      if (['avro-record', 'avro-array', 'avro-map', 'avro-union'].includes(kind)) {
        return true;
      }
      if (kind === 'avro-type') {
        return avroSchemaDictIsCompound(node.schema);
      }
      if (kind === 'avro-primitive') {
        return false;
      }

      if (node && typeof node === 'object') {
        const directType = node.type;
        if (Array.isArray(directType)) {
          return directType.some((branch) => avroSchemaDictIsCompound(branch));
        }
        if (typeof directType === 'string' && COMPOUND_TYPE_NAMES.has(directType.toLowerCase())) {
          return true;
        }
        if (node.schema) {
          return avroSchemaDictIsCompound(node.schema);
        }
      }

      return false;
    }

    function normalizeSchemaKind(kind) {
      if (typeof kind !== 'string') return '';
      const normalized = kind.toLowerCase();
      if (normalized === 'proto' || normalized === 'proto3') {
        return 'protobuf';
      }
      return normalized;
    }

    const EMPTY_SCHEMA_HELPER = {
      root: () => null,
      resolveNode: () => null,
      fallbackLabel: () => null,
      summarize: () => null,
      isCompound: () => false,
    };

    function findAvroAstNode(root, fieldPath) {
      if (!root || !fieldPath) return null;
      const parts = splitPathSegments(fieldPath).filter(Boolean);
      if (parts.length === 0) return root;

      let current = root;
      for (let idx = 0; idx < parts.length; idx += 1) {
        const part = parts[idx];
        if (!current) return null;

        if (current.kind === 'avro-record') {
          const fields = Array.isArray(current.fields) ? current.fields : [];
          const match = fields.find((f) => f && f.name === part);
          if (!match) return null;
          current = match.schema;
          continue;
        }

        if (current.kind === 'avro-union') {
          const branch = selectAvroUnionBranch(current, part);
          if (!branch) return null;
          current = branch;
          idx -= 1;
          continue;
        }

        return null;
      }
      return current;
    }

    // Limit Avro union branch recursion to avoid runaway traversal on deeply nested unions.
    const MAX_UNION_BRANCH_DEPTH = 5;

    function selectAvroUnionBranch(node, fieldName, depth = 0) {
      if (!node || node.kind !== 'avro-union') return null;
      if (depth >= MAX_UNION_BRANCH_DEPTH) {
        console.warn(
          'Reached Avro union branch selection depth limit while resolving field',
          fieldName
        );
        return null;
      }
      const options = Array.isArray(node.options) ? node.options : [];
      for (const option of options) {
        if (!option) continue;
        if (option.kind === 'avro-record') {
          const fields = Array.isArray(option.fields) ? option.fields : [];
          if (fields.some((f) => f && f.name === fieldName)) {
            return option;
          }
        } else if (option.kind === 'avro-union') {
          const nested = selectAvroUnionBranch(option, fieldName, depth + 1);
          if (nested) return nested;
        }
      }
      return null;
    }

    function summarizeAvroSchemaDict(schema) {
      if (!schema || typeof schema !== 'object') return null;
      const type = typeof schema.type === 'string' ? schema.type.toLowerCase() : null;
      if (!type) return null;
      if (type === 'enum' && Array.isArray(schema.symbols)) {
        const preview = schema.symbols
          .slice(0, 3)
          .map((val) => String(val))
          .join('|');
        const suffix = schema.symbols.length > 3 ? '|…' : '';
        return `enum[${preview}${suffix}]`;
      }
      if (type === 'fixed' && typeof schema.size === 'number') {
        return `fixed(${schema.size})`;
      }
      if (type === 'record') return 'object';
      if (type === 'array') return 'array';
      if (type === 'map') return 'map';
      return type;
    }

    function fallbackAvroLabel(node) {
      if (!node) return '';
      switch (node.kind) {
        case 'avro-record':
          return 'object';
        case 'avro-array':
          return 'array';
        case 'avro-map':
          return 'map';
        case 'avro-union':
          return 'union';
        case 'avro-primitive':
          return node.type || 'unknown';
        case 'avro-type':
          return summarizeAvroSchemaDict(node.schema) || 'unknown';
        default:
          if (typeof node === 'string') return node;
          if (node && typeof node.type === 'string') return node.type;
          return 'unknown';
      }
    }

    function summarizeAvroNode(node, depth = 0) {
      if (!node) return null;
      if (depth >= SCHEMA_SUMMARY_MAX_DEPTH) {
        return fallbackAvroLabel(node);
      }

      switch (node.kind) {
        case 'avro-record': {
          const fields = Array.isArray(node.fields) ? node.fields : [];
          if (fields.length === 0) return 'object { }';
          const entries = [];
          for (let idx = 0; idx < fields.length; idx += 1) {
            const field = fields[idx];
            if (!field || typeof field.name !== 'string') continue;
            const summary =
              summarizeAvroNode(field.schema, depth + 1) || fallbackAvroLabel(field.schema);
            entries.push(`${field.name}: ${summary}`);
            if (entries.length >= SCHEMA_SUMMARY_MAX_CHILDREN) {
              if (idx < fields.length - 1) entries.push('…');
              break;
            }
          }
          return `object { ${entries.join(', ')} }`;
        }
        case 'avro-array': {
          const summary = summarizeAvroNode(node.items, depth + 1) || fallbackAvroLabel(node.items);
          return summary ? `array<${summary}>` : 'array';
        }
        case 'avro-map': {
          const summary =
            summarizeAvroNode(node.values, depth + 1) || fallbackAvroLabel(node.values);
          return summary ? `map<${summary}>` : 'map';
        }
        case 'avro-union': {
          const options = Array.isArray(node.options) ? node.options : [];
          if (options.length === 0) return 'union';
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
          return unique.join(' | ') || 'union';
        }
        case 'avro-type':
          return summarizeAvroSchemaDict(node.schema);
        case 'avro-primitive':
          return node.type || null;
        default:
          return null;
      }
    }

    function normalizeSchemaHelper(kind = CURRENT.kind) {
      const normalized = normalizeSchemaKind(kind);
      const helpers = {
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
            return typeof label === 'string' ? label : null;
          },
          summarize: (node) => {
            const summary = summarizeAvroNode(node, 0);
            return typeof summary === 'string' ? summary : null;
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
            return typeof label === 'string' ? label : null;
          },
          summarize: (node) => {
            const summary = summarizeJsonSchemaNode(node, 0);
            return typeof summary === 'string' ? summary : null;
          },
          isCompound: (node) => jsonNodeIsCompound(node),
        },
        protobuf: EMPTY_SCHEMA_HELPER,
      };
      return helpers[normalized] || EMPTY_SCHEMA_HELPER;
    }

    function getSchemaHelper(kind = CURRENT.kind) {
      return normalizeSchemaHelper(kind);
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
        if (typeof value === 'string') {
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
        ['anyOf', 'oneOf', 'allOf'].forEach((key) => {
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
        if (Array.isArray(node)) return 'array';
        if (node === null) return 'null';
        if (node === undefined) return '';
        return typeof node;
      }

      const tokens = collectJsonTypeTokens(node);
      if (tokens.length > 0) {
        const primary = tokens.find((t) => t !== 'null') || tokens[0];
        return primary || 'value';
      }

      if (Array.isArray(node.enum) && node.enum.length > 0) {
        const preview = node.enum
          .slice(0, 3)
          .map((val) => String(val))
          .join('|');
        const suffix = node.enum.length > 3 ? '|…' : '';
        return `enum[${preview}${suffix}]`;
      }

      if (node.const !== undefined) {
        return `const ${String(node.const)}`;
      }

      return 'value';
    }

    function isPlainObject(value) {
      return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
    }

    function isJsonObjectLike(node) {
      if (!isPlainObject(node)) return false;
      const tokens = collectJsonTypeTokens(node);
      if (tokens.includes('object')) return true;
      if (isPlainObject(node.properties)) return true;
      if (isPlainObject(node.patternProperties)) return true;
      if (Object.prototype.hasOwnProperty.call(node, 'additionalProperties')) {
        return true;
      }
      return false;
    }

    function isJsonArrayLike(node) {
      if (!isPlainObject(node)) return false;
      const tokens = collectJsonTypeTokens(node);
      if (tokens.includes('array') || tokens.includes('list')) return true;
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
        if (
          isPlainObject(current.properties) &&
          Object.prototype.hasOwnProperty.call(current.properties, part)
        ) {
          current = current.properties[part];
          continue;
        }
        if (
          isPlainObject(current.patternProperties) &&
          Object.prototype.hasOwnProperty.call(current.patternProperties, part)
        ) {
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
            const summary =
              summarizeJsonSchemaNode(child, depth + 1) || fallbackJsonTypeLabel(child);
            entries.push(`${key}: ${summary}`);
            if (entries.length >= SCHEMA_SUMMARY_MAX_CHILDREN) {
              if (idx < propKeys.length - 1) entries.push('…');
              break;
            }
          }
          return `object { ${entries.join(', ')} }`;
        }

        if (Object.prototype.hasOwnProperty.call(node, 'additionalProperties')) {
          const additional = node.additionalProperties;
          if (additional === true) return 'map<any>';
          if (additional === false) return 'object { }';
          const summary =
            summarizeJsonSchemaNode(additional, depth + 1) || fallbackJsonTypeLabel(additional);
          return `map<${summary}>`;
        }

        return 'object';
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
              if (idx < items.length - 1) entries.push('…');
              break;
            }
          }
          if (entries.length === 0) return 'array[]';
          return `array[${entries.join(', ')}]`;
        }
        if (isPlainObject(items)) {
          const summary = summarizeJsonSchemaNode(items, depth + 1) || fallbackJsonTypeLabel(items);
          return `array<${summary}>`;
        }
        return 'array';
      }

      return null;
    }

    function buildCompoundTypeSummary(field, { primaryType, normalizedTypes } = {}) {
      if (!field) return null;
      try {
        const typeSet = new Set();
        const directType = field.type;
        if (Array.isArray(directType)) {
          directType.forEach((t) => {
            if (typeof t === 'string') typeSet.add(t.toLowerCase());
            else if (t && typeof t.type === 'string') {
              typeSet.add(t.type.toLowerCase());
            }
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

        const path = field.path || field.name || '';
        if (!path) return null;

        const schemaKind = typeof CURRENT.kind === 'string' ? CURRENT.kind.toLowerCase() : '';
        const helper = getSchemaHelper(schemaKind);
        const node = helper.resolveNode(path);
        if (!node) return null;
        const summary = helper.summarize(node);
        return typeof summary === 'string' && summary.trim() ? summary.trim() : null;
      } catch (err) {
        console.warn('Failed to build schema summary', err);
      }
      return null;
    }

    function renderTreeNode(node, context) {
      try {
        const { collapseState, autoCollapse, prefillContext, disablePrefill, prefillMode } =
          context;
        const li = document.createElement('li');
        li.className = 'merged-node';
        if (node.path) {
          li.dataset.nodePath = node.path;
        }

        const astNode = findAstNodeForPath(node.path);
        let rowInfo = null;
        if (node.spec) {
          rowInfo = createSpecRow(node, astNode, {
            prefillContext,
            disablePrefill,
            prefillMode,
          });
        } else if (node.children.size > 0) {
          rowInfo = createStructuralRow(node, astNode);
          li.classList.add('structural-node');
        }

        if (!rowInfo) {
          return null;
        }

        const { row, nameCell, isCompound } = rowInfo;
        li.appendChild(row);

        let hasChildren = false;
        if (node.children.size > 0) {
          const childList = document.createElement('ul');
          childList.className = 'merged-list merged-children';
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
          li.classList.add('collapsed');
        }

        if (shouldToggle && nameCell) {
          const toggle = createToggleButton(li, pathKey, collapseState, initiallyCollapsed);
          if (toggle) {
            nameCell.classList.add('has-toggle');
            nameCell.prepend(toggle);
          }
        }

        return li;
      } catch (err) {
        console.error('Failed to render merged form tree node', node?.path, err);
        const fallback = document.createElement('li');
        fallback.className = 'merged-node render-error';
        const message = document.createElement('div');
        message.className = 'merged-row error-row';
        message.textContent = `Unable to render ${node?.path || 'field'}; see console for details.`;
        fallback.appendChild(message);
        return fallback;
      }
    }

    function createStructuralRow(node, astNode) {
      const row = document.createElement('div');
      row.className = 'merged-row merged-structural';
      const label = node.segment || node.displayPath || node.path || '';
      const tip = node.displayPath || node.path || label;

      const nameCell = document.createElement('div');
      nameCell.className = 'merged-name';

      const nameSpan = document.createElement('span');
      nameSpan.className = tip ? 'name-text has-tip' : 'name-text';
      nameSpan.textContent = label;
      if (tip) {
        nameSpan.title = tip;
        nameSpan.setAttribute('data-tip', tip);
      }
      nameCell.appendChild(nameSpan);
      row.appendChild(nameCell);

      const typeCell = document.createElement('div');
      typeCell.className = 'merged-type';
      const typeLabel = typeLabelForStructuralNode(astNode);
      if (typeLabel) {
        const normalized = String(typeLabel);
        const typeChip = document.createElement('span');
        typeChip.className = 'type-chip has-tip';
        typeChip.title = normalized;
        typeChip.setAttribute('data-tip', normalized);
        typeChip.setAttribute('aria-label', normalized);
        const iconSpan = document.createElement('span');
        iconSpan.className = 'chip-icon';
        injectSvgIcon(iconSpan, iconNameForType(normalized), normalized.slice(0, 1).toUpperCase());
        typeChip.appendChild(iconSpan);
        const hiddenLabel = document.createElement('span');
        hiddenLabel.className = 'visually-hidden';
        hiddenLabel.textContent = normalized;
        typeChip.appendChild(hiddenLabel);
        typeCell.appendChild(typeChip);
      }
      row.appendChild(typeCell);

      const controlCell = document.createElement('div');
      controlCell.className = 'merged-control';
      const summary = summarizeStructuralNode(astNode, typeLabel);
      if (summary && summary !== typeLabel) {
        const summarySpan = document.createElement('span');
        summarySpan.className = 'structural-summary';
        summarySpan.setAttribute('data-summary', summary);
        summarySpan.textContent = 'View schema';
        summarySpan.tabIndex = 0;
        summarySpan.setAttribute('aria-label', summary);
        const hiddenSummary = document.createElement('span');
        hiddenSummary.className = 'visually-hidden';
        hiddenSummary.textContent = summary;
        summarySpan.appendChild(hiddenSummary);
        controlCell.appendChild(summarySpan);
      }
      row.appendChild(controlCell);

      const trailing = document.createElement('div');
      trailing.className = 'trailing';
      row.appendChild(trailing);

      const astCompound = isAstNodeCompound(astNode);
      const normalizedLabel = typeLabel ? String(typeLabel).toLowerCase() : '';
      const isCompoundType =
        astCompound || (normalizedLabel && COMPOUND_TYPE_NAMES.has(normalizedLabel));
      return { row, nameCell, isCompound: isCompoundType };
    }

    function createSpecRow(node, astNode, renderContext) {
      const spec = node.spec;
      if (shouldRenderSpecAsStructural(spec, astNode)) {
        return createStructuralRow(node, astNode);
      }

      const row = document.createElement('div');
      row.className = 'merged-row';

      const label = node.segment || spec.name || spec.path || '';
      const displayPath = node.displayPath || spec.name || label;

      const nameCell = document.createElement('div');
      nameCell.className = 'merged-name';

      const nameSpan = document.createElement('span');
      nameSpan.className = 'name-text has-tip';
      nameSpan.textContent = label;
      nameSpan.title = displayPath;
      nameSpan.setAttribute('data-tip', displayPath);
      nameCell.appendChild(nameSpan);

      row.appendChild(nameCell);

      const path = spec.path || spec.name;
      const legacyDisablePrefill = Boolean(
        renderContext && typeof renderContext === 'object' && renderContext.disablePrefill
      );
      const requestedPrefillMode = (() => {
        if (!renderContext || typeof renderContext !== 'object') {
          return 'auto';
        }
        const raw = renderContext.prefillMode;
        if (typeof raw === 'string' && raw.trim()) {
          return raw.trim().toLowerCase();
        }
        return legacyDisablePrefill ? 'disabled' : 'auto';
      })();
      const prefillMode = ['auto', 'skip', 'disabled'].includes(requestedPrefillMode)
        ? requestedPrefillMode
        : legacyDisablePrefill
          ? 'disabled'
          : 'auto';
      const prefillDisabled = prefillMode === 'skip' || prefillMode === 'disabled';
      const skipPrefill = prefillMode === 'skip';
      const allowPrefillFallbacks = !skipPrefill;
      const contextPrefillCandidate =
        renderContext && typeof renderContext === 'object'
          ? renderContext.prefillContext
          : undefined;
      const contextPrefill = prefillDisabled ? undefined : contextPrefillCandidate;
      const prefilled = prefillDisabled ? undefined : prefillValueFn(spec, contextPrefill);
      const isEnum = Array.isArray(spec.enum) && spec.enum.length > 0;
      const typeValues = Array.isArray(spec.type) ? spec.type : [spec.type];
      const normalizedTypes = typeValues
        .filter((t) => t !== undefined && t !== null)
        .map((t) => String(t).toLowerCase());
      const isBooleanType = normalizedTypes.includes('boolean');
      const isObjectType = normalizedTypes.includes('object');
      const primaryType =
        normalizedTypes.find((t) => t && t !== 'null') ||
        (typeof spec.type === 'string' ? String(spec.type).toLowerCase() : normalizedTypes[0]) ||
        'string';
      const fmt = (spec.format || '').toLowerCase();
      const logicalType = (spec.logicalType || '').toLowerCase();
      const decimalMeta = decimalMetadata(spec);
      const patternRegex = safeCompileRegex(spec.pattern);
      const formatInfo = fmt ? resolveDefaultRegexInfo(spec, primaryType, fmt, null) : null;
      const logicalInfo = logicalType
        ? resolveDefaultRegexInfo(spec, primaryType, null, logicalType)
        : null;
      const combinedInfo = resolveDefaultRegexInfo(spec, primaryType, fmt, logicalType);
      const prefillExample =
        prefilled !== undefined && prefilled !== null ? String(prefilled) : null;
      const isDecimalLike =
        Boolean(decimalMeta) && primaryType !== 'bytes' && primaryType !== 'fixed';
      const isByteField = primaryType === 'bytes';
      const isFixedBinary = primaryType === 'fixed';
      const expectedFixedSize = isFixedBinary ? numFn(spec.size) : undefined;
      const logicalByteLengthHint = logicalDurationByteLength(spec, logicalType);
      const typeSummary = isEnum
        ? 'enum'
        : Array.isArray(spec.type)
          ? primaryType || 'string'
          : spec.type || 'string';
      const compoundSummary = buildCompoundTypeSummary(spec, {
        primaryType,
        normalizedTypes,
      });
      const typeTooltip = (() => {
        if (compoundSummary) {
          return compoundSummary;
        }
        if (isEnum) {
          return `enum[${spec.enum.join('|')}]`;
        }
        if (Array.isArray(spec.type)) {
          const nonEmpty = typeValues.filter((t) => t !== undefined && t !== null);
          return nonEmpty.length > 0 ? nonEmpty.join(' | ') : typeSummary;
        }
        return String(spec.type || typeSummary);
      })();
      const typeIconName = iconNameForType(primaryType, {
        isEnum,
        normalizedTypes,
      });

      const typeCell = document.createElement('div');
      typeCell.className = 'merged-type';
      const typeChip = document.createElement('span');
      typeChip.className = 'type-chip has-tip';
      const typeAccessible = typeTooltip || typeSummary;
      typeChip.title = typeAccessible;
      typeChip.setAttribute('data-tip', typeAccessible);
      typeChip.setAttribute('aria-label', typeAccessible);
      const typeIcon = document.createElement('span');
      typeIcon.className = 'chip-icon';
      injectSvgIcon(typeIcon, typeIconName, typeSummary.slice(0, 1).toUpperCase());
      typeChip.appendChild(typeIcon);
      const typeHiddenLabel = document.createElement('span');
      typeHiddenLabel.className = 'visually-hidden';
      typeHiddenLabel.textContent = typeAccessible;
      typeChip.appendChild(typeHiddenLabel);
      typeCell.appendChild(typeChip);

      row.appendChild(typeCell);

      const controlCell = document.createElement('div');
      controlCell.className = 'merged-control';
      let control;
      let nullToggle;

      if (isEnum) {
        const select = document.createElement('select');
        select.dataset.path = path;
        select.setAttribute('aria-label', displayPath);
        spec.enum.forEach((opt) => {
          const option = document.createElement('option');
          option.value = opt;
          option.textContent = opt;
          select.appendChild(option);
        });
        const pre = prefilled;
        select.value = pre !== undefined && pre !== null && pre !== '' ? String(pre) : spec.enum[0];
        control = select;
      } else if (isBooleanType) {
        const options = [
          { value: 'true', label: 'True' },
          { value: 'false', label: 'False' },
        ];
        if (spec.nullable === true) {
          options.push({ value: 'null', label: 'Null' });
        }

        const pre = prefilled;
        let normalizedPre = null;
        if (pre === null) {
          normalizedPre = 'null';
        } else if (pre !== undefined && pre !== '') {
          normalizedPre = String(pre).trim().toLowerCase();
        }

        const validValues = new Set(options.map((opt) => opt.value));
        const defaultValue =
          normalizedPre && validValues.has(normalizedPre) ? normalizedPre : options[0].value;

        const select = document.createElement('select');
        select.dataset.path = path;
        select.setAttribute('aria-label', displayPath);

        options.forEach((opt) => {
          const optionEl = document.createElement('option');
          optionEl.value = opt.value;
          optionEl.textContent = opt.label;
          select.appendChild(optionEl);
        });

        select.value = defaultValue;
        control = select;
      } else if (isObjectType && primaryType === 'object') {
        const input = document.createElement('input');
        input.type = 'text';
        input.dataset.path = path;
        input.setAttribute('aria-label', displayPath);
        input.readOnly = true;
        input.className = 'record-json-input';
        let initialSnapshot = '{}';
        if (prefilled && typeof prefilled === 'object') {
          try {
            initialSnapshot = JSON.stringify(prefilled, null, 2);
          } catch {
            initialSnapshot = '{}';
          }
        } else if (typeof prefilled === 'string' && prefilled.trim()) {
          initialSnapshot = prefilled;
        }
        input.value = initialSnapshot;
        registerRecordInput(path, input, { initialSnapshot });
        if (spec.nullable === true) {
          const toggle = document.createElement('select');
          toggle.className = 'null-toggle';
          toggle.dataset.recordPath = path;
          const objectOption = document.createElement('option');
          objectOption.value = 'object';
          objectOption.textContent = 'Object';
          toggle.appendChild(objectOption);
          const nullOption = document.createElement('option');
          nullOption.value = 'null';
          nullOption.textContent = 'Null';
          toggle.appendChild(nullOption);
          const currentMode =
            mergedFormState.nullSelectionByPath?.get(path) === 'null' ? 'null' : 'object';
          toggle.value = currentMode;
          toggle.onchange = () => {
            const nextMode = toggle.value === 'null' ? 'null' : 'object';
            applyRecordNullState(path, nextMode);
          };
          registerRecordNullToggle(path, toggle);
          nullToggle = toggle;
        }
        control = input;
      } else if (isByteField || isFixedBinary) {
        const input = document.createElement('input');
        input.type = 'text';
        input.dataset.path = path;
        input.placeholder = '00 00';
        input.setAttribute('aria-label', displayPath);
        input.className = 'byte-input';
        input.dataset.byteField = 'true';
        input.autocomplete = 'off';
        input.spellcheck = false;
        input.inputMode = 'text';

        const byteLength = Number.isFinite(expectedFixedSize)
          ? Number(expectedFixedSize)
          : logicalByteLengthHint;
        if (Number.isFinite(byteLength) && byteLength >= 0) {
          input.dataset.byteLength = String(Math.max(0, Math.trunc(byteLength)));
        }

        const normalizedPrefill = normalizeHexInput(hexStringFromValue(prefilled));
        const expectedLength = Number(input.dataset.byteLength);
        let initialValue = normalizedPrefill;
        if (!initialValue && allowPrefillFallbacks) {
          if (Number.isFinite(expectedLength)) {
            initialValue = prefillZeroFilledHexString(expectedLength);
          } else {
            initialValue = prefillZeroFilledHexString(undefined);
          }
        }
        const normalizedInitial = normalizeHexInput(initialValue);
        input.value = typeof normalizedInitial === 'string' ? normalizedInitial : '';
        input.addEventListener('blur', () => {
          const normalized = normalizeHexInput(input.value);
          if (input.value !== normalized) input.value = normalized;
        });

        control = input;
      } else {
        const input = document.createElement('input');
        input.type = 'text';
        input.dataset.path = path;
        input.setAttribute('aria-label', displayPath);
        const pre = prefilled;
        if (pre !== undefined && pre !== null) input.value = String(pre);
        if (patternRegex && patternValidForInput(patternRegex.source)) {
          input.pattern = patternRegex.source;
        }
        const compoundPlaceholderTypes = new Set(['array', 'object', 'map']);
        if (
          prefillExample &&
          looksLikeJsonStructure(prefillExample) &&
          compoundPlaceholderTypes.has(primaryType)
        ) {
          input.placeholder = prefillExample;
        } else {
          input.placeholder = spec.type || 'string';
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

      const trailing = document.createElement('div');
      trailing.className = 'trailing';
      if (spec.required) {
        const star = document.createElement('span');
        star.className = 'req-star';
        star.textContent = '*';
        star.title = 'Required field';
        trailing.appendChild(star);
      }

      const meta = document.createElement('span');
      meta.className = 'meta-inline';
      let metaCount = 0;

      const pushChip = (labelKey, val, opts = {}) => {
        if (val === undefined || val === null || val === '') return;
        const rawValue = String(val);
        const readableLabel = CHIP_LABEL_MAP[labelKey] || labelKey;
        const iconName = CHIP_ICON_MAP[labelKey];
        const tipParts = [`${readableLabel}: ${rawValue}`];
        if (opts.displayValue && opts.displayValue !== rawValue) {
          tipParts.push(opts.displayValue);
        }
        if (opts.description) tipParts.push(opts.description);
        if (opts.example) tipParts.push(`e.g. ${opts.example}`);
        const tip = tipParts.join(' — ');

        const chip = document.createElement('span');
        chip.className = 'chip has-tip';
        chip.title = tip;
        chip.setAttribute('data-tip', tip);
        chip.setAttribute('aria-label', tip);

        const iconSpan = document.createElement('span');
        iconSpan.className = 'chip-icon';
        injectSvgIcon(iconSpan, iconName, readableLabel.slice(0, 1).toUpperCase());
        chip.appendChild(iconSpan);

        const chipLabel = document.createElement('span');
        chipLabel.className = 'chip-label visually-hidden';
        chipLabel.textContent = tip;
        chip.appendChild(chipLabel);

        meta.appendChild(chip);
        metaCount += 1;
      };

      pushChip('const', spec.const);
      pushChip('def', spec.default);
      pushChip('fmt', spec.format, {
        description: formatInfo?.description,
        example: formatInfo && prefillExample ? prefillExample : undefined,
      });
      pushChip('min', coalesce(spec.minimum, spec.min));
      pushChip('max', coalesce(spec.maximum, spec.max));
      pushChip('minL', spec.minLength);
      pushChip('maxL', spec.maxLength);
      const patternDescription = (() => {
        if (!spec.pattern || !patternRegex) return null;
        const sources = [combinedInfo, formatInfo, logicalInfo];
        for (const info of sources) {
          if (info?.description && regexSourceEquals(patternRegex, info.regex)) {
            return info.description;
          }
        }
        return null;
      })();
      pushChip('pat', spec.pattern, {
        description: patternDescription,
        example: patternDescription ? prefillExample : undefined,
        displayValue: patternDescription || undefined,
      });
      if (spec.logicalType) {
        pushChip('lt', spec.logicalType, {
          description: logicalInfo?.description,
          example: logicalInfo && prefillExample ? prefillExample : undefined,
        });
      }
      if (spec.nullable === true) pushChip('null', 'true');
      if (metaCount > 0) {
        trailing.appendChild(meta);
      }

      row.appendChild(trailing);

      const astCompound = isAstNodeCompound(astNode);
      const isCompoundType =
        normalizedTypes.some((t) => COMPOUND_TYPE_NAMES.has(t)) ||
        COMPOUND_TYPE_NAMES.has(primaryType) ||
        astCompound;

      return { row, nameCell, isCompound: isCompoundType };
    }

    function findAstNodeForPath(path) {
      try {
        const helper = getSchemaHelper();
        return helper.resolveNode(path);
      } catch (err) {
        console.warn('Failed to resolve AST node for', path, err);
      }
      return null;
    }

    function isAstNodeCompound(astNode) {
      if (!astNode) return false;
      const helper = getSchemaHelper();
      return helper.isCompound(astNode) === true;
    }

    function queryAllTreePane(selector) {
      if (!treePane || typeof treePane.querySelectorAll !== 'function') return [];
      const nodes = treePane.querySelectorAll(selector);
      if (!nodes) return [];
      if (Array.isArray(nodes)) return nodes.slice();
      try {
        return Array.from(nodes);
      } catch (err) {
        const out = [];
        const length = typeof nodes.length === 'number' ? nodes.length : 0;
        for (let idx = 0; idx < length; idx += 1) {
          out.push(nodes[idx]);
        }
        return out;
      }
    }

    function renderMergedFormTree(options = {}) {
      if (!treePane) return;
      const hasSchemaLoaded = (() => {
        const fields = CURRENT?.fields;
        if (Array.isArray(fields) && fields.length > 0) {
          return true;
        }

        const ast = CURRENT?.ast;
        if (ast && typeof ast === 'object') {
          if (Array.isArray(ast)) {
            if (ast.length > 0) {
              return true;
            }
          } else if (Object.keys(ast).length > 0) {
            return true;
          } else if (typeof Object.getOwnPropertySymbols === 'function') {
            if (Object.getOwnPropertySymbols(ast).length > 0) {
              return true;
            }
          }
        }

        const flattened = CURRENT?.flattened_schema || CURRENT?.effective_schema;
        if (flattened && typeof flattened === 'object') {
          if (
            typeof flattened.size === 'number' &&
            Number.isFinite(flattened.size) &&
            flattened.size > 0
          ) {
            return true;
          }
          if (Array.isArray(flattened)) {
            return flattened.length > 0;
          }
          if (Object.keys(flattened).length > 0) {
            return true;
          }
          if (typeof Object.getOwnPropertySymbols === 'function') {
            return Object.getOwnPropertySymbols(flattened).length > 0;
          }
        }

        const metadata = CURRENT?.metadata;
        if (metadata && typeof metadata === 'object') {
          if (typeof metadata.name === 'string' && metadata.name.trim()) {
            return true;
          }
          if (
            typeof metadata.schema_type === 'string' && metadata.schema_type.trim()
          ) {
            return true;
          }
        }

        return false;
      })();

      if (!hasSchemaLoaded) {
        treePane.innerHTML = '';
        treePane.setAttribute('hidden', '');
        syncTreeDependentActionAvailability(false);
        return;
      }

      removeAttributeIfPossible(treePane, 'hidden');

      const schemaName =
        CURRENT?.metadata && typeof CURRENT.metadata.name === 'string'
          ? CURRENT.metadata.name.trim()
          : '';
      const headingSuffix = schemaName ? ` [${escapeHtml(schemaName)}]` : '';
      const schemaKindLabel = (() => {
        if (typeof CURRENT?.kind === 'string' && CURRENT.kind.trim()) {
          return CURRENT.kind.trim();
        }
        if (
          CURRENT?.metadata &&
          typeof CURRENT.metadata.schema_type === 'string' &&
          CURRENT.metadata.schema_type.trim()
        ) {
          return CURRENT.metadata.schema_type.trim();
        }
        return '';
      })();
      const formatSuffix = schemaKindLabel ? ` [${escapeHtml(schemaKindLabel.toUpperCase())}]` : '';
      const byteFieldHint = 'Input area tinted blue - Represent byte fields&rsquo; data entry';
      treePane.innerHTML = `<div class="tree-header"><h3>Schema & Values${headingSuffix}${formatSuffix}</h3><h5 class="schema-hint-inline">${byteFieldHint}</h5></div>`;

      ensureMergedFormStateCollections({ resetRecordCaches: true });

      const specMap = new Map();
      (CURRENT.fields || []).forEach((field) => {
        if (!field) return;
        const key = field.path || field.name;
        if (!key) return;
        specMap.set(key, field);
      });

      mergedFormState.descendantIndex = buildFieldDescendantIndex(CURRENT.fields || []);

      const collapseState = ensureCollapsedState({ validPaths: specMap.keys() });
      const autoCollapse = collapseState.size === 0;
      const disablePrefillOption = Boolean(
        options && typeof options === 'object' && options.disablePrefill
      );
      const skipPrefillOption = Boolean(
        options && typeof options === 'object' && options.skipPrefill
      );
      let prefillMode = (() => {
        if (!options || typeof options !== 'object') {
          return 'auto';
        }
        const raw = options.prefillMode;
        if (typeof raw === 'string' && raw.trim()) {
          return raw.trim().toLowerCase();
        }
        if (skipPrefillOption) {
          return 'skip';
        }
        if (disablePrefillOption) {
          return 'disabled';
        }
        return 'auto';
      })();
      if (
        !prefillMode ||
        (prefillMode !== 'skip' && prefillMode !== 'disabled' && prefillMode !== 'auto')
      ) {
        prefillMode = disablePrefillOption ? 'disabled' : 'auto';
      }
      const disablePrefill = prefillMode === 'skip' || prefillMode === 'disabled';
      const renderReason = (() => {
        if (!options || typeof options !== 'object' || !options.reason) {
          return '';
        }
        try {
          return String(options.reason).trim().toLowerCase();
        } catch {
          return '';
        }
      })();
      const isRegenerate = renderReason === 'regenerate';
      const preferRandomNumericDefaults = isRegenerate;
      const skipSchemaDefaults = isRegenerate;
      const regenerateHitCount = isRegenerate
        ? Number.isFinite(CURRENT?.regenerateHits)
          ? CURRENT.regenerateHits >>> 0
          : 0
        : 0;
      const prefillContext = {
        preferRandomNumericDefaults,
        skipSchemaDefaults,
        renderReason,
        regenerateHitCount,
      };
      const tree = buildFieldTree(specMap);
      const list = document.createElement('ul');
      list.className = 'merged-list merged-root';

      const context = {
        collapseState,
        autoCollapse,
        prefillContext,
        disablePrefill,
        prefillMode,
        skipSchemaDefaults,
      };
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
          rootItem.classList.add('merged-root-node');
          list.appendChild(rootItem);
        }
      }

      treePane.appendChild(list);

      syncTreeDependentActionAvailability(true);

      const validationApi = initializeValidation
        ? initializeValidation({
            queryAllTreePane,
            groupControlsByPath,
            status: {
              setStatus,
              showReadyStatus,
              statusElement: statusMsg,
            },
            fields: Array.isArray(CURRENT?.fields) ? CURRENT.fields : [],
            fieldsAccessor: () => (Array.isArray(CURRENT?.fields) ? CURRENT.fields : []),
            helpers: {
              hasNullAncestor,
              valueFromControlGroup,
              refreshRecordSnapshotsForPath,
              refreshKafkaPreview,
              primaryActionButton,
            },
          }) || {}
        : {};

      if (typeof validationApi.attachPerFieldValidation === 'function') {
        updateAttachPerFieldValidation(validationApi.attachPerFieldValidation);
      }

      if (typeof validationApi.validateValueAgainstSpec === 'function') {
        updateValidateValueAgainstSpec(validationApi.validateValueAgainstSpec);
      }

      attachPerFieldValidation();
      queueAppPropertiesRefresh({ silent: true });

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

    return {
      renderMergedFormTree,
      queryAllTreePane,
      isAvroRecordPlaceholderSpec,
    };
  }

  const existing = globalTarget[NAMESPACE];
  if (!existing || typeof existing !== 'object') {
    globalTarget[NAMESPACE] = { initTreePane };
  } else {
    existing.initTreePane = initTreePane;
  }
})(typeof globalThis !== 'undefined' ? globalThis : this);
