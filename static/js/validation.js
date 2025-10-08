(function registerValidationModule(globalObject) {
  const globalTarget =
    typeof globalObject === "object" && globalObject !== null
      ? globalObject
      : typeof globalThis === "object" && globalThis !== null
        ? globalThis
        : typeof window === "object" && window !== null
          ? window
          : {};
  const NAMESPACE = "StreamWeaverValidation";

  const noop = () => {};
  const noopFalse = () => false;
  const noopString = () => "";
  const defaultQueryAll = () => [];
  const defaultGroupControls = () => new Map();

  const STATE = {
    queryAllTreePane: defaultQueryAll,
    groupControlsByPath: defaultGroupControls,
    setStatus: noop,
    showReadyStatus: noop,
    statusElement: null,
    fields: [],
    hasNullAncestor: noopFalse,
    valueFromControlGroup: noopString,
    refreshRecordSnapshotsForPath: noop,
    refreshKafkaPreview: noop,
    primaryActionButton: null,
    getCurrentFields: null,
  };

  function normalizeFields(source) {
    if (!Array.isArray(source)) {
      return [];
    }
    return source.filter(Boolean);
  }

  function initializeValidationModule(options = {}) {
    const opts = options && typeof options === "object" ? options : {};

    if (typeof opts.queryAllTreePane === "function") {
      STATE.queryAllTreePane = opts.queryAllTreePane;
    }
    if (typeof opts.groupControlsByPath === "function") {
      STATE.groupControlsByPath = opts.groupControlsByPath;
    }

    const statusOpts =
      opts.status && typeof opts.status === "object" ? opts.status : {};
    if (typeof statusOpts.setStatus === "function") {
      STATE.setStatus = statusOpts.setStatus;
    } else if (typeof opts.setStatus === "function") {
      STATE.setStatus = opts.setStatus;
    }

    if (typeof statusOpts.showReadyStatus === "function") {
      STATE.showReadyStatus = statusOpts.showReadyStatus;
    } else if (typeof opts.showReadyStatus === "function") {
      STATE.showReadyStatus = opts.showReadyStatus;
    }

    if (Object.prototype.hasOwnProperty.call(statusOpts, "statusElement")) {
      STATE.statusElement = statusOpts.statusElement || null;
    } else if (Object.prototype.hasOwnProperty.call(opts, "statusElement")) {
      STATE.statusElement = opts.statusElement || null;
    }

    const fieldsSource = Array.isArray(opts.fields)
      ? opts.fields
      : Array.isArray(opts.currentFields)
        ? opts.currentFields
        : opts.CURRENT && Array.isArray(opts.CURRENT.fields)
          ? opts.CURRENT.fields
          : [];

    STATE.fields = normalizeFields(fieldsSource);

    const helpers =
      opts.helpers && typeof opts.helpers === "object" ? opts.helpers : {};

    const hasNullAncestor = helpers.hasNullAncestor || opts.hasNullAncestor;
    STATE.hasNullAncestor =
      typeof hasNullAncestor === "function" ? hasNullAncestor : noopFalse;

    const valueFromControlGroup =
      helpers.valueFromControlGroup || opts.valueFromControlGroup;
    STATE.valueFromControlGroup =
      typeof valueFromControlGroup === "function"
        ? valueFromControlGroup
        : noopString;

    const refreshSnapshots =
      helpers.refreshRecordSnapshotsForPath ||
      opts.refreshRecordSnapshotsForPath;
    STATE.refreshRecordSnapshotsForPath =
      typeof refreshSnapshots === "function" ? refreshSnapshots : noop;

    const refreshKafka =
      helpers.refreshKafkaPreview || opts.refreshKafkaPreview;
    STATE.refreshKafkaPreview =
      typeof refreshKafka === "function" ? refreshKafka : noop;

    if (Object.prototype.hasOwnProperty.call(helpers, "primaryActionButton")) {
      STATE.primaryActionButton = helpers.primaryActionButton || null;
    } else if (
      Object.prototype.hasOwnProperty.call(opts, "primaryActionButton")
    ) {
      STATE.primaryActionButton = opts.primaryActionButton || null;
    }

    if (typeof opts.fieldsAccessor === "function") {
      STATE.getCurrentFields = opts.fieldsAccessor;
    } else if (typeof opts.getFields === "function") {
      STATE.getCurrentFields = opts.getFields;
    }

    return {
      attachPerFieldValidation,
      validateValueAgainstSpec,
      parseIntegerLiteral,
      parseIntegerLikeToBigInt,
      buildAvroRangeMessage,
    };
  }

  function setCurrentFieldsAccessor(accessor) {
    if (typeof accessor === "function") {
      STATE.getCurrentFields = accessor;
    } else {
      STATE.getCurrentFields = null;
    }
  }

  function attachPerFieldValidation() {
    const queryAll =
      typeof STATE.queryAllTreePane === "function" &&
      STATE.queryAllTreePane !== defaultQueryAll
        ? STATE.queryAllTreePane
        : typeof globalTarget.queryAllTreePane === "function"
          ? globalTarget.queryAllTreePane
          : defaultQueryAll;

    const groupControls =
      typeof STATE.groupControlsByPath === "function" &&
      STATE.groupControlsByPath !== defaultGroupControls
        ? STATE.groupControlsByPath
        : typeof globalTarget.groupControlsByPath === "function"
          ? globalTarget.groupControlsByPath
          : defaultGroupControls;

    const setStatus =
      typeof STATE.setStatus === "function" && STATE.setStatus !== noop
        ? STATE.setStatus
        : typeof globalTarget.setStatus === "function"
          ? globalTarget.setStatus
          : noop;

    const showReadyStatus =
      typeof STATE.showReadyStatus === "function" &&
      STATE.showReadyStatus !== noop
        ? STATE.showReadyStatus
        : typeof globalTarget.showReadyStatus === "function"
          ? globalTarget.showReadyStatus
          : noop;

    const hasNullAncestor =
      typeof STATE.hasNullAncestor === "function" &&
      STATE.hasNullAncestor !== noopFalse
        ? STATE.hasNullAncestor
        : typeof globalTarget.hasNullAncestor === "function"
          ? globalTarget.hasNullAncestor
          : noopFalse;

    const valueFromControlGroup =
      typeof STATE.valueFromControlGroup === "function" &&
      STATE.valueFromControlGroup !== noopString
        ? STATE.valueFromControlGroup
        : typeof globalTarget.valueFromControlGroup === "function"
          ? globalTarget.valueFromControlGroup
          : noopString;

    const refreshRecordSnapshotsForPath =
      typeof STATE.refreshRecordSnapshotsForPath === "function" &&
      STATE.refreshRecordSnapshotsForPath !== noop
        ? STATE.refreshRecordSnapshotsForPath
        : typeof globalTarget.refreshRecordSnapshotsForPath === "function"
          ? globalTarget.refreshRecordSnapshotsForPath
          : noop;

    const refreshKafkaPreview =
      typeof STATE.refreshKafkaPreview === "function" &&
      STATE.refreshKafkaPreview !== noop
        ? STATE.refreshKafkaPreview
        : typeof globalTarget.refreshKafkaPreview === "function"
          ? globalTarget.refreshKafkaPreview
          : noop;

    const statusElement =
      STATE.statusElement ||
      (typeof globalTarget.statusMsg === "object" && globalTarget.statusMsg) ||
      (globalTarget.document &&
      typeof globalTarget.document.getElementById === "function"
        ? globalTarget.document.getElementById("statusMsg")
        : null);

    const inputs = queryAll("[data-path]");
    const specByPath = {};
    const accessorFieldsRaw =
      typeof STATE.getCurrentFields === "function"
        ? STATE.getCurrentFields()
        : null;
    const accessorFields = normalizeFields(accessorFieldsRaw);
    const stateFields = normalizeFields(STATE.fields);
    const fieldSpecs = accessorFields.length > 0 ? accessorFields : stateFields;
    fieldSpecs.forEach((field) => {
      if (!field) return;
      const key = field.path || field.name;
      if (!key) return;
      specByPath[key] = field;
    });

    const controlsByPath = groupControls();
    const lastErrorByPath = new Map();

    const invalidControls = () => queryAll("[data-path].invalid");

    const hasStatusError = () =>
      Boolean(
        statusElement &&
          statusElement.classList &&
          typeof statusElement.classList.contains === "function" &&
          statusElement.classList.contains("err"),
      );

    const refreshStatus = (preferredPath) => {
      const invalid = invalidControls();
      if (lastErrorByPath.size > 0) {
        const priorityPaths = [];
        if (preferredPath && lastErrorByPath.has(preferredPath)) {
          priorityPaths.push(preferredPath);
        }
        for (const el of invalid) {
          const path = el && el.dataset ? el.dataset.path : undefined;
          if (
            path &&
            lastErrorByPath.has(path) &&
            !priorityPaths.includes(path)
          ) {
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
        if (!hasStatusError()) {
          setStatus("Please correct the highlighted fields.", "err");
        }
        return;
      }

      if (invalid.length === 0) {
        if (hasStatusError()) {
          showReadyStatus();
        }
        return;
      }

      const fallback = invalid.find((el) => {
        const path = el && el.dataset ? el.dataset.path : undefined;
        return path && lastErrorByPath.has(path);
      });
      if (fallback) {
        const path = fallback.dataset ? fallback.dataset.path : undefined;
        if (path) {
          const msg = lastErrorByPath.get(path);
          if (msg) {
            setStatus(msg, "err");
            return;
          }
        }
      }

      if (!hasStatusError()) {
        setStatus("Please correct the highlighted fields.", "err");
      }
    };

    const validateAndReport = (el) => {
      if (!el || !el.dataset) {
        return true;
      }
      const path = el.dataset.path;
      const spec = specByPath[path];
      const controls =
        controlsByPath && typeof controlsByPath.get === "function"
          ? controlsByPath.get(path) || [el]
          : [el];

      if (hasNullAncestor(path)) {
        controls.forEach((ctrl) => {
          if (
            ctrl &&
            ctrl.classList &&
            typeof ctrl.classList.remove === "function"
          ) {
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

      controls.forEach((ctrl) => {
        if (
          ctrl &&
          ctrl.classList &&
          typeof ctrl.classList.toggle === "function"
        ) {
          ctrl.classList.toggle("invalid", !ok);
        }
      });

      if (!ok) {
        const errorMessage =
          message || `“${spec?.name ?? path ?? "field"}” is invalid.`;
        lastErrorByPath.set(path, errorMessage);
        setStatus(errorMessage, "err");
        setTimeout(() => {
          if (typeof el.focus === "function") {
            el.focus();
          }
          if (typeof el.select === "function") {
            el.select();
          }
        }, 0);
      } else {
        lastErrorByPath.delete(path);
        refreshStatus();
        refreshRecordSnapshotsForPath(path, { controlsByPath });
        refreshKafkaPreview();
      }

      return ok;
    };

    inputs.forEach((el) => {
      if (!el || typeof el.addEventListener !== "function") {
        return;
      }
      el.addEventListener("blur", () => validateAndReport(el));
      el.addEventListener("change", () => validateAndReport(el));
      el.addEventListener("input", () => {
        if (el.classList && typeof el.classList.remove === "function") {
          el.classList.remove("invalid");
        }
      });
      el.addEventListener("focus", () => {
        if (!el.dataset) {
          return;
        }
        const path = el.dataset.path;
        if (lastErrorByPath.has(path)) {
          refreshStatus(path);
        }
      });
    });

    const button = STATE.primaryActionButton;
    if (button && typeof button.addEventListener === "function") {
      button.addEventListener(
        "click",
        (event) => {
          const allInputs = queryAll("[data-path]");
          let allOk = true;
          for (const input of allInputs) {
            const ok = validateAndReport(input);
            if (!ok) {
              allOk = false;
              break;
            }
          }
          if (!allOk && event) {
            if (typeof event.preventDefault === "function") {
              event.preventDefault();
            }
            if (typeof event.stopImmediatePropagation === "function") {
              event.stopImmediatePropagation();
            }
          }
        },
        { capture: true },
      );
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
      const fitsInNumber =
        bigIntValue >= BIGINT_MIN_SAFE && bigIntValue <= BIGINT_MAX_SAFE;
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

  function validateValueAgainstSpec(raw, spec) {
    // Normalize aliases early
    let t = spec?.type ? String(spec.type).toLowerCase() : "";
    if (t === "list") t = "array";
    if (t === "dictionary" || t === "dict") t = "map";

    const name = spec?.name ?? "field";
    let s = (raw ?? "").toString();
    let trimmed = s.trim();
    const allowNull = spec?.nullable === true || t === "null";
    const isNull = isNullLiteral(s);
    const fmt = (spec?.format || "").toLowerCase();
    const logicalType = (spec?.logicalType || "").toLowerCase();
    const baseType = t;
    const decimalMeta = decimalMetadata(spec);
    const decimalBytesDetails = decimalBytesSpecDetails(spec, decimalMeta);
    const treatAsBinaryDecimal = Boolean(decimalBytesDetails);
    if (decimalMeta && !treatAsBinaryDecimal) {
      t = "decimal";
    }
    const logicalDurationHint = logicalDurationByteLength(spec, logicalType);
    const defaultPatternInfo = !spec?.pattern
      ? resolveDefaultRegexInfo(spec, t, fmt, logicalType)
      : null;
    const hexLikePattern =
      defaultPatternInfo &&
      (regexSourceEquals(defaultPatternInfo.regex, RX_HEX_SPACED) ||
        regexSourceEquals(defaultPatternInfo.regex, RX_DECIMAL_OR_HEX));
    if (hexLikePattern) {
      const normalized = normalizeHexInput(s);
      if (normalized && RX_HEX_SPACED.test(normalized) && normalized !== s) {
        s = normalized;
        trimmed = normalized.trim();
      }
    }
    const multipleOf = num(spec?.multipleOf);

    // Required
    const satisfiesNullRequirement = allowNull && (trimmed === "" || isNull);
    const hasAnyValue = trimmed !== "" || satisfiesNullRequirement;
    if (spec?.required && !hasAnyValue) {
      return { ok: false, msg: `“${name}” is required.` };
    }

    if (spec && Object.prototype.hasOwnProperty.call(spec, "const")) {
      const constValue = spec.const;
      const formattedConst = formatValueForSpec(constValue, spec);
      const expectedString =
        formattedConst !== undefined
          ? String(formattedConst)
          : constValue === null
            ? ""
            : String(constValue);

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
        return {
          ok: false,
          msg: `“${name}” must equal “${String(constValue)}”.`,
        };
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

      const expectation =
        expectedString === "" ? "be empty" : `equal “${expectedString}”`;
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
    if (
      minL !== undefined &&
      maxL !== undefined &&
      minL === maxL &&
      t === "string"
    ) {
      if (s.length !== minL) {
        return {
          ok: false,
          msg: `“${name}” must be exactly ${minL} characters.`,
        };
      }
    }

    // Enum
    if (Array.isArray(spec?.enum) && spec.enum.length > 0) {
      if (!spec.enum.includes(s)) {
        return {
          ok: false,
          msg: `“${name}” must be one of: ${spec.enum.join(", ")}.`,
        };
      }
      return { ok: true };
    }

    if (t === "fixed" && typeof spec?.size === "number") {
      const need = Number(spec.size);
      if (decimalBytesDetails) {
        if (trimmed === "") {
          return { ok: true };
        }
        const parsedDecimalBytes = parseDecimalByteInputFromString(
          s,
          decimalBytesDetails,
        );
        if (!parsedDecimalBytes) {
          return {
            ok: false,
            msg: `“${name}” must be ${decimalBytesExpectation(decimalBytesDetails)}.`,
          };
        }
        if (parsedDecimalBytes.bytes.length !== need) {
          return {
            ok: false,
            msg: `“${name}” must contain exactly ${need} bytes.`,
          };
        }
        s = parsedDecimalBytes.hex || trimmed;
        trimmed = String(s).trim();
      } else if (regexSourceEquals(defaultPatternInfo?.regex, RX_HEX_SPACED)) {
        const normalized = normalizeHexInput(s);
        const byteLen = hexStringByteLength(normalized);
        if (trimmed === "" || byteLen === null || byteLen !== need) {
          const desc =
            defaultPatternInfo.description || "a spaced hexadecimal string";
          return {
            ok: false,
            msg: `“${name}” must be ${desc} representing exactly ${need} bytes.`,
          };
        }
        s = normalized;
        trimmed = normalized.trim();
      } else if (regexSourceEquals(defaultPatternInfo?.regex, RX_BASE64)) {
        const decodedLen = base64DecodedLength(trimmed);
        if (trimmed === "" || decodedLen === null || decodedLen !== need) {
          const desc =
            defaultPatternInfo.description || "a base64-encoded string";
          return {
            ok: false,
            msg: `“${name}” must be ${desc} representing exactly ${need} bytes.`,
          };
        }
      } else if (s.length !== need) {
        return {
          ok: false,
          msg: `“${name}” must be exactly ${need} characters (Avro fixed).`,
        };
      }
    }

    // Numeric bounds (support JSON min/max and shorthand)
    const minNum = spec?.minimum ?? spec?.min;
    const maxNum = spec?.maximum ?? spec?.max;
    const exclusiveMin = spec?.exclusiveMinimum;
    const exclusiveMax = spec?.exclusiveMaximum;

    switch (t) {
      case "integer":
      case "int":
      case "long": {
        const avroType = spec?.avroType
          ? String(spec.avroType).toLowerCase()
          : "";
        const fallbackExpected =
          avroType === "int"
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
        const numberValue = fitsInNumber
          ? Number(bigIntValue)
          : Number.parseFloat(trimmed);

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
                return {
                  ok: false,
                  msg: `“${name}” must be a multiple of ${multipleOf}.`,
                };
              }
            } else {
              if (
                !Number.isFinite(numberValue) ||
                !isMultipleWithinTolerance(numberValue, multipleOf)
              ) {
                return {
                  ok: false,
                  msg: `“${name}” must be a multiple of ${multipleOf}.`,
                };
              }
            }
          } else if (!isMultipleWithinTolerance(numberValue, multipleOf)) {
            return {
              ok: false,
              msg: `“${name}” must be a multiple of ${multipleOf}.`,
            };
          }
        }

        if (!useBigInt) {
          if (minNum !== undefined) {
            const minValue = Number(minNum);
            if (Number.isFinite(minValue) && numberValue < minValue) {
              const rangeMsg = avroRangeMessageText();
              return {
                ok: false,
                msg: rangeMsg || `“${name}” must be ≥ ${minNum}.`,
              };
            }
          }
          if (maxNum !== undefined) {
            const maxValue = Number(maxNum);
            if (Number.isFinite(maxValue) && numberValue > maxValue) {
              const rangeMsg = avroRangeMessageText();
              return {
                ok: false,
                msg: rangeMsg || `“${name}” must be ≤ ${maxNum}.`,
              };
            }
          }
          if (exclusiveMin !== undefined) {
            const exclusiveMinValue = Number(exclusiveMin);
            if (
              Number.isFinite(exclusiveMinValue) &&
              numberValue <= exclusiveMinValue
            ) {
              return { ok: false, msg: `“${name}” must be > ${exclusiveMin}.` };
            }
          }
          if (exclusiveMax !== undefined) {
            const exclusiveMaxValue = Number(exclusiveMax);
            if (
              Number.isFinite(exclusiveMaxValue) &&
              numberValue >= exclusiveMaxValue
            ) {
              return { ok: false, msg: `“${name}” must be < ${exclusiveMax}.` };
            }
          }
        } else {
          if (minNum !== undefined) {
            const minBig = parseIntegerLikeToBigInt(minNum);
            if (minBig !== null && bigIntValue < minBig) {
              const rangeMsg = avroRangeMessageText();
              return {
                ok: false,
                msg: rangeMsg || `“${name}” must be ≥ ${minNum}.`,
              };
            }
          }
          if (maxNum !== undefined) {
            const maxBig = parseIntegerLikeToBigInt(maxNum);
            if (maxBig !== null && bigIntValue > maxBig) {
              const rangeMsg = avroRangeMessageText();
              return {
                ok: false,
                msg: rangeMsg || `“${name}” must be ≤ ${maxNum}.`,
              };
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
            return {
              ok: false,
              msg: buildAvroRangeMessage(name, avroType, avroMin, avroMax),
            };
          }
          const avroMaxBig = parseIntegerLikeToBigInt(avroMax);
          if (avroMaxBig !== null && bigIntValue > avroMaxBig) {
            return {
              ok: false,
              msg: buildAvroRangeMessage(name, avroType, avroMin, avroMax),
            };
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
            return {
              ok: false,
              msg: `“${name}” must be a multiple of ${multipleOf}.`,
            };
          }
        }
        if (minNum !== undefined && n < Number(minNum)) {
          return { ok: false, msg: `“${name}” must be ≥ ${minNum}.` };
        }
        if (maxNum !== undefined && n > Number(maxNum)) {
          return { ok: false, msg: `“${name}” must be ≤ ${maxNum}.` };
        }
        if (exclusiveMin !== undefined && n <= Number(exclusiveMin)) {
          return { ok: false, msg: `“${name}” must be > ${exclusiveMin}.` };
        }
        if (exclusiveMax !== undefined && n >= Number(exclusiveMax)) {
          return { ok: false, msg: `“${name}” must be < ${exclusiveMax}.` };
        }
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
            return {
              ok: false,
              msg: `“${name}” must be a multiple of ${multipleOf}.`,
            };
          }
        }
        if (minNum !== undefined && n < Number(minNum)) {
          return { ok: false, msg: `“${name}” must be ≥ ${minNum}.` };
        }
        if (maxNum !== undefined && n > Number(maxNum)) {
          return { ok: false, msg: `“${name}” must be ≤ ${maxNum}.` };
        }
        if (exclusiveMin !== undefined && n <= Number(exclusiveMin)) {
          return { ok: false, msg: `“${name}” must be > ${exclusiveMin}.` };
        }
        if (exclusiveMax !== undefined && n >= Number(exclusiveMax)) {
          return { ok: false, msg: `“${name}” must be < ${exclusiveMax}.` };
        }
        return { ok: true };
      }
      case "bytes": {
        if (decimalBytesDetails) {
          if (trimmed === "") {
            return { ok: true };
          }
          const parsedDecimalBytes = parseDecimalByteInputFromString(
            s,
            decimalBytesDetails,
          );
          if (!parsedDecimalBytes) {
            return {
              ok: false,
              msg: `“${name}” must be ${decimalBytesExpectation(decimalBytesDetails)}.`,
            };
          }
          const byteLength = parsedDecimalBytes.bytes.length;
          const minBytes = num(spec?.minLength);
          const maxBytes = num(spec?.maxLength);
          if (minBytes !== undefined && byteLength < Number(minBytes)) {
            return {
              ok: false,
              msg: `“${name}” must contain at least ${minBytes} bytes.`,
            };
          }
          if (maxBytes !== undefined && byteLength > Number(maxBytes)) {
            return {
              ok: false,
              msg: `“${name}” must contain at most ${maxBytes} bytes.`,
            };
          }
          return { ok: true };
        }
        if (trimmed === "") {
          return { ok: true };
        }
        const expected =
          defaultPatternInfo?.description || "a spaced hexadecimal string";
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
          return {
            ok: false,
            msg: `“${name}” must contain at least ${minBytes} bytes.`,
          };
        }
        if (maxBytes !== undefined && byteLen > Number(maxBytes)) {
          return {
            ok: false,
            msg: `“${name}” must contain at most ${maxBytes} bytes.`,
          };
        }
        if (
          Number.isFinite(logicalDurationHint) &&
          byteLen !== Number(logicalDurationHint)
        ) {
          return {
            ok: false,
            msg: `“${name}” must contain exactly ${logicalDurationHint} bytes.`,
          };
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
          if (!["true", "false"].includes(v)) {
            return { ok: false, msg: `“${name}” must be true or false.` };
          }
        }
        return { ok: true };
      }
      case "array": {
        if (s === "") return { ok: true }; // allow empty unless required
        try {
          const arr = JSON.parse(s);
          if (!Array.isArray(arr)) throw 0;
        } catch {
          return { ok: false, msg: `“${name}” must be a JSON array, e.g. []` };
        }
        return { ok: true };
      }
      case "map":
      case "object": {
        if (s === "") return { ok: true };
        try {
          const obj = JSON.parse(s);
          if (obj === null || Array.isArray(obj) || typeof obj !== "object") {
            throw 0;
          }
        } catch {
          return { ok: false, msg: `“${name}” must be a JSON object, e.g. {}` };
        }
        return { ok: true };
      }
      default: {
        // string-like with length/format/pattern checks
        const minL = spec?.minLength;
        const maxL = spec?.maxLength;
        if (minL !== undefined && s.length < Number(minL)) {
          return { ok: false, msg: `“${name}” length must be ≥ ${minL}.` };
        }
        if (maxL !== undefined && s.length > Number(maxL)) {
          return { ok: false, msg: `“${name}” length must be ≤ ${maxL}.` };
        }

        if (spec?.pattern) {
          try {
            const re = new RegExp(spec.pattern);
            if (!re.test(s)) {
              return {
                ok: false,
                msg: `“${name}” does not match pattern ${spec.pattern}.`,
              };
            }
          } catch {
            console.warn("Unusable regex pattern for", name, spec.pattern);
          }
        } else if (defaultPatternInfo) {
          if (
            trimmed === "" ||
            !matchesDefaultPattern(defaultPatternInfo, s, trimmed)
          ) {
            return {
              ok: false,
              msg: `“${name}” must be ${defaultPatternInfo.description}.`,
            };
          }
        }

        if (fmt === "email") {
          const ok = RX_EMAIL.test(trimmed);
          if (!ok) {
            return {
              ok: false,
              msg: `“${name}” must be a valid email address.`,
            };
          }
        }
        if (fmt === "uri" || fmt === "url") {
          try {
            new URL(trimmed);
          } catch {
            return { ok: false, msg: `“${name}” must be a valid URL.` };
          }
        }
        const needsTemporalValidation =
          fmt === "date" ||
          fmt === "date-time" ||
          fmt === "datetime" ||
          logicalType === "timestamp-millis" ||
          logicalType === "timestamp-micros" ||
          logicalType === "timestamp-nanos" ||
          logicalType === "local-timestamp-millis" ||
          logicalType === "local-timestamp-micros" ||
          logicalType === "local-timestamp-nanos";
        if (!defaultPatternInfo && needsTemporalValidation) {
          const d = Date.parse(trimmed);
          if (Number.isNaN(d)) {
            return { ok: false, msg: `“${name}” must be a valid date/time.` };
          }
        }

        if (t === "uuid" || fmt === "uuid" || logicalType === "uuid") {
          if (!RX_UUID.test(trimmed)) {
            return { ok: false, msg: `“${name}” must be a valid UUID.` };
          }
        }

        return { ok: true };
      }
    }
  }

  const exports = {
    initializeValidationModule,
    attachPerFieldValidation,
    validateValueAgainstSpec,
    parseIntegerLiteral,
    parseIntegerLikeToBigInt,
    buildAvroRangeMessage,
    setCurrentFieldsAccessor,
  };

  if (!globalTarget[NAMESPACE]) {
    globalTarget[NAMESPACE] = {};
  }
  Object.assign(globalTarget[NAMESPACE], exports);

  if (typeof globalTarget.attachPerFieldValidation !== "function") {
    globalTarget.attachPerFieldValidation = exports.attachPerFieldValidation;
  }
  if (typeof globalTarget.validateValueAgainstSpec !== "function") {
    globalTarget.validateValueAgainstSpec = exports.validateValueAgainstSpec;
  }
  if (typeof globalTarget.setCurrentFieldsAccessor !== "function") {
    globalTarget.setCurrentFieldsAccessor = exports.setCurrentFieldsAccessor;
  }
})(typeof globalThis === "object" && globalThis !== null ? globalThis : this);
