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

