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

