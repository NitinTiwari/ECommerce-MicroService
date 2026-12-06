(() => {
  const API_BASE = window.dashboardConfig?.apiBaseUrl || "http://localhost:5111";
  const byId = (id) => document.getElementById(id);
  const state = { users: [], products: [], orders: [], events: [], deadLetters: [], toastTimer: null };

  // Escapes values before inserting them into HTML.
  function escapeHtml(value) {
    return String(value ?? "").replace(/[&<>"']/g, (character) => ({
      "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
    })[character]);
  }

  // Sends an API request and turns unsuccessful responses into readable errors.
  async function api(path, options = {}) {
    const response = await fetch(`${API_BASE}${path}`, {
      ...options,
      headers: { ...(options.body ? { "Content-Type": "application/json" } : {}), ...options.headers }
    });
    const body = await response.text();
    let data = null;
    if (body) {
      try { data = JSON.parse(body); } catch { data = body; }
    }
    if (!response.ok) {
      const details = data?.errors ? Object.values(data.errors).flat().join(" ") : data?.message || data?.title || body;
      throw new Error(details || `Request failed (${response.status})`);
    }
    return data;
  }

  // Shows a temporary success or error message.
  function showToast(message, isError = false) {
    const toast = byId("toast");
    toast.textContent = message;
    toast.classList.toggle("error", isError);
    toast.classList.add("show");
    clearTimeout(state.toastTimer);
    state.toastTimer = setTimeout(() => toast.classList.remove("show"), 3600);
  }

  // Updates a connection indicator and its status text.
  function markConnection(id, statusId, isUp, text) {
    byId(id).className = `status-dot ${isUp ? "up" : "down"}`;
    byId(statusId).textContent = text;
    byId(statusId).style.color = isUp ? "var(--green)" : "var(--red)";
  }

  // Checks gateway health and updates the dashboard indicator.
  async function checkGateway() {
    try {
      await api("/health");
      markConnection("gateway-dot", "gateway-status", true, "Online");
    } catch (error) {
      markConnection("gateway-dot", "gateway-status", false, "Offline");
      console.warn("API gateway is unavailable", error);
    }
  }

  // Rebuilds a dropdown while keeping its current selection when possible.
  function updateSelect(select, placeholder, items, getValue, getLabel) {
    const selected = select.value;
    select.innerHTML = `<option value="">${placeholder}</option>` + items.map((item) =>
      `<option value="${escapeHtml(getValue(item))}">${escapeHtml(getLabel(item))}</option>`
    ).join("");
    if (items.some((item) => String(getValue(item)) === selected)) select.value = selected;
  }

  // Renders products and refreshes the product dropdowns.
  function renderInventory() {
    byId("product-count").textContent = state.products.length;
    byId("inventory-table").innerHTML = state.products.length ? state.products.map((product) => `
      <tr><td class="product-name">${escapeHtml(product.name)}</td>
      <td class="stock-value">${Number(product.availableStock ?? 0)}</td>
      <td class="id-cell" title="${escapeHtml(product.id)}">${escapeHtml(String(product.id).slice(0, 8))}…</td></tr>
    `).join("") : '<tr><td colspan="3" class="empty">No products yet. Add one above.</td></tr>';
    updateSelect(byId("stock-product"), "Select product", state.products, (p) => p.id, (p) => `${p.name} · ${p.availableStock} available`);
    updateSelect(byId("order-product"), "Select product", state.products, (p) => p.id, (p) => `${p.name} · ${p.availableStock} available`);
  }

  // Renders customer choices for order creation.
  function renderUsers() {
    byId("user-count").textContent = state.users.length;
    updateSelect(byId("order-user"), "Select customer", state.users, (u) => u.id, (u) => `${u.fullName} · ${u.email}`);
    byId("user-selection").textContent = state.users.length
      ? `${state.users.length} customer${state.users.length === 1 ? "" : "s"} available for orders`
      : "Create a customer before placing an order";
  }

  // Converts the API's order status value into display text.
  function statusLabel(status) {
    if (status === 0 || status === "0") return "Pending";
    if (status === 1 || status === "1") return "Confirmed";
    if (status === 2 || status === "2") return "Cancelled";
    return String(status ?? "Pending");
  }

  // Maps an order status to its visual style.
  function statusClass(status) {
    const normalized = statusLabel(status).toLowerCase();
    if (normalized.includes("confirm")) return "confirmed";
    if (normalized.includes("cancel")) return "cancelled";
    return "pending";
  }

  // Renders recent orders and their current status.
  function renderOrders() {
    byId("order-count").textContent = state.orders.length;
    byId("orders-table").innerHTML = state.orders.length ? state.orders.slice(0, 20).map((order) => {
      const status = statusLabel(order.status);
      return `<tr><td class="order-id" title="${escapeHtml(order.id)}">#${escapeHtml(String(order.id).slice(0, 8))}</td>
        <td class="item-cell">${escapeHtml(String(order.productId).slice(0, 8))}…<small>Qty ${Number(order.quantity)}</small></td>
        <td><span class="status-badge status-${statusClass(order.status)}">${escapeHtml(status)}</span>${order.cancellationReason ? `<small class="reason">${escapeHtml(order.cancellationReason)}</small>` : ""}</td></tr>`;
    }).join("") : '<tr><td colspan="3" class="empty">No orders yet. Place one to watch the flow.</td></tr>';
  }

  // Reloads users, products, and orders, then updates their views.
  async function refreshData(showErrors = false) {
    const results = await Promise.allSettled([
      api("/api/users"), api("/api/inventory"), api("/api/orders")
    ]);
    const names = ["users", "products", "orders"];
    results.forEach((result, index) => {
      if (result.status === "fulfilled") state[names[index]] = Array.isArray(result.value) ? result.value : [];
      else if (showErrors) showToast(`${names[index]}: ${result.reason.message}`, true);
    });
    renderUsers();
    renderInventory();
    renderOrders();
  }

  // Submits a form, shows the result, and refreshes dashboard data.
  async function submitForm(form, path, body, successMessage, reset = true) {
    const button = form.querySelector("button[type=submit]");
    button.disabled = true;
    try {
      const result = await api(path, { method: "POST", body: JSON.stringify(body) });
      if (reset) form.reset();
      showToast(successMessage);
      await refreshData();
      return result;
    } catch (error) {
      showToast(error.message, true);
      throw error;
    } finally {
      button.disabled = false;
    }
  }

  byId("user-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    const form = event.currentTarget;
    const data = new FormData(form);
    try {
      const user = await submitForm(form, "/api/users", { fullName: data.get("fullName"), email: data.get("email") }, "Customer created. UserCreatedEvent will appear when the outbox publishes.");
      byId("order-user").value = user.id;
    } catch { /* The error is shown in the dashboard toast. */ }
  });

  byId("product-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    try {
      const product = await submitForm(event.currentTarget, "/api/inventory", {
        name: data.get("name"), initialStock: Number(data.get("initialStock"))
      }, "Product created. ProductCreatedEvent will appear in the inventory event stream.");
      byId("order-product").value = product.id;
      byId("stock-product").value = product.id;
    } catch { /* The error is shown in the dashboard toast. */ }
  });

  byId("stock-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    try {
      await api(`/api/inventory/${encodeURIComponent(data.get("productId"))}/stock`, {
        method: "POST", body: JSON.stringify({ quantity: Number(data.get("quantity")) })
      });
      showToast("Inventory restocked.");
      await refreshData();
    } catch (error) { showToast(error.message, true); }
  });

  byId("order-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    const form = event.currentTarget;
    const data = new FormData(form);
    try {
      await submitForm(form, "/api/orders", {
        userId: data.get("userId"), productId: data.get("productId"), quantity: Number(data.get("quantity"))
      }, "Order accepted. Follow order-events and inventory-events in the live stream.");
      form.elements.quantity.value = "1";
    } catch { /* The error is shown in the dashboard toast. */ }
  });

  byId("refresh-button").addEventListener("click", () => refreshData(true));
  byId("dlq-refresh-button").addEventListener("click", () => refreshDeadLetters(true));

  // Renders quarantined inventory replies and their replay controls.
  function renderDeadLetters() {
    byId("dlq-count").textContent = `${state.deadLetters.length} message${state.deadLetters.length === 1 ? "" : "s"} · replay limit applies per record`;
    const list = byId("dlq-list");
    if (!state.deadLetters.length) {
      list.innerHTML = '<div class="event-empty"><strong>DLQ is clear</strong><span>Failed inventory replies will appear here.</span></div>';
      return;
    }

    list.innerHTML = state.deadLetters.map((message) => `
      <article class="dlq-card">
        <div class="dlq-card-header"><div><strong>${escapeHtml(message.eventType)}</strong><span class="event-topic">inventory-events-dlq</span></div>
          <button class="button replay-button" type="button" data-partition="${Number(message.partition)}" data-offset="${Number(message.offset)}" ${Number(message.replayCount) >= 3 ? "disabled" : ""}>Replay</button></div>
        <div class="dlq-source">Source ${escapeHtml(message.sourceTopic)} [${Number(message.sourcePartition)}] @ ${Number(message.sourceOffset)} · attempts ${Number(message.processingAttempts)} · replays ${Number(message.replayCount)}</div>
        <div class="dlq-reason">${escapeHtml(message.failureType)}: ${escapeHtml(message.failureReason)}</div>
        <pre class="event-body">${escapeHtml(message.originalPayload)}</pre>
        <div class="event-time">DLQ ${escapeHtml(new Date(message.deadLetteredAtUtc).toLocaleString())} · DLQ partition ${Number(message.partition)} · offset ${Number(message.offset)}</div>
      </article>`).join("");
  }

  // Loads recent DLQ records from the OrderService admin API.
  async function refreshDeadLetters(showErrors = false) {
    try {
      const messages = await api("/api/admin/inventory-events/dlq?limit=100");
      state.deadLetters = Array.isArray(messages) ? messages : [];
      renderDeadLetters();
    } catch (error) {
      if (showErrors) showToast(`DLQ: ${error.message}`, true);
      byId("dlq-count").textContent = "Unable to load DLQ";
    }
  }

  byId("dlq-list").addEventListener("click", async (event) => {
    const button = event.target.closest("button[data-partition][data-offset]");
    if (!button) return;
    button.disabled = true;
    try {
      const result = await api(`/api/admin/inventory-events/dlq/${button.dataset.partition}/${button.dataset.offset}/replay`, { method: "POST" });
      showToast(`Replayed ${result.eventType} to ${result.topic} at ${result.partition}:${result.offset}.`);
      await refreshDeadLetters();
    } catch (error) {
      showToast(`Replay failed: ${error.message}`, true);
      button.disabled = false;
    }
  });

  // Adds a Kafka event to the top of the live event list.
  function addEvent(event) {
    state.events.unshift(event);
    state.events = state.events.slice(0, 60);
    byId("event-count").textContent = state.events.length;
    const list = byId("event-list");
    const empty = list.querySelector(".event-empty");
    if (empty) empty.remove();
    const topicClass = event.topic.includes("dlq") ? "dlq" : event.topic === "user-events" ? "user" : event.topic === "order-events" ? "order" : "inventory";
    const card = document.createElement("article");
    card.className = `event-card ${topicClass}`;
    const time = new Date(event.receivedAtUtc).toLocaleTimeString();
    let formattedPayload = event.payload;
    try { formattedPayload = JSON.stringify(JSON.parse(event.payload), null, 2); } catch { /* Keep raw Kafka payload. */ }
    card.innerHTML = `<div class="event-meta"><span class="event-type">${escapeHtml(event.eventType)}</span><span class="event-topic">${escapeHtml(event.topic)}</span></div>
      <pre class="event-body">${escapeHtml(formattedPayload)}</pre>
      <div class="event-meta"><span class="event-time">${escapeHtml(time)} · partition ${Number(event.partition)} · offset ${Number(event.offset)}</span></div>`;
    list.prepend(card);
  }

  // Opens the server-sent event stream and tracks reconnect state.
  function connectEventStream() {
    const streamState = byId("stream-state");
    const source = new EventSource("/api/events/stream");
    source.onopen = () => {
      markConnection("kafka-dot", "kafka-status", true, "Connected");
      streamState.textContent = "LIVE";
      streamState.classList.remove("offline");
    };
    source.onmessage = (message) => {
      try { addEvent(JSON.parse(message.data)); }
      catch (error) { console.error("Invalid Kafka event sent to dashboard", error); }
    };
    source.onerror = () => {
      markConnection("kafka-dot", "kafka-status", false, "Reconnecting");
      streamState.textContent = "RETRYING";
      streamState.classList.add("offline");
    };
  }

  checkGateway();
  refreshData(true);
  refreshDeadLetters(true);
  connectEventStream();
  setInterval(refreshData, 4000);
  setInterval(refreshDeadLetters, 10000);
  setInterval(checkGateway, 15000);
})();
