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

