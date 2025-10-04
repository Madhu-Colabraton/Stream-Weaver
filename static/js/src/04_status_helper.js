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

