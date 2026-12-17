const filtersForm = document.querySelector("#filters");
const dateInput = document.querySelector("#busi-date");
const orderInput = document.querySelector("#entrust-no");
const refreshButton = document.querySelector("#refresh");
const autoRefresh = document.querySelector("#auto-refresh");
const connection = document.querySelector("#connection");
const updated = document.querySelector("#updated");
const reminders = document.querySelector("#reminders");
const listError = document.querySelector("#list-error");
const rowCount = document.querySelector("#count");
const pageLabel = document.querySelector("#page");
const previousButton = document.querySelector("#previous");
const nextButton = document.querySelector("#next");
const detail = document.querySelector("#detail");
const detailEmpty = document.querySelector("#detail-empty");
const detailContent = document.querySelector("#detail-content");
const detailOrder = document.querySelector("#detail-order");
const detailClient = document.querySelector("#detail-client");
const detailDate = document.querySelector("#detail-date");
const detailStored = document.querySelector("#detail-stored");
const detailBody = document.querySelector("#detail-body");

const pageSize = 10;
const refreshInterval = 5000;
const clockFormat = new Intl.DateTimeFormat("zh-CN", {
  timeZone: "Asia/Shanghai", hourCycle: "h23", hour: "2-digit", minute: "2-digit", second: "2-digit",
});
const storedFormat = new Intl.DateTimeFormat("zh-CN", {
  timeZone: "Asia/Shanghai", hourCycle: "h23", year: "numeric", month: "2-digit", day: "2-digit",
  hour: "2-digit", minute: "2-digit", second: "2-digit",
});

let filters = new URLSearchParams();
let pageCursors = [null];
let pageIndex = 0;
let nextCursor = null;
let selectedID = null;
let visibleIDs = null;
let activeRequest = null;

function formatBusinessDate(value) {
  return `${value.slice(0, 4)}-${value.slice(4, 6)}-${value.slice(6, 8)}`;
}

function selectReminder(reminder) {
  selectedID = reminder?.id ?? null;
  detailEmpty.hidden = reminder !== null;
  detailContent.hidden = reminder === null;
  if (!reminder) return;

  detailOrder.textContent = reminder.entrust_no;
  detailClient.textContent = reminder.client_id;
  detailDate.textContent = formatBusinessDate(reminder.busi_date);
  detailStored.textContent = storedFormat.format(new Date(reminder.stored_at));
  detailBody.textContent = reminder.body;
  for (const row of reminders.querySelectorAll("tr[data-id]")) {
    const selected = row.dataset.id === String(selectedID);
    row.classList.toggle("selected", selected);
    row.querySelector("button").setAttribute("aria-pressed", String(selected));
  }
}

function showTableMessage(message) {
  const row = document.createElement("tr");
  const cell = row.insertCell();
  cell.colSpan = 4;
  cell.className = "list-state";
  cell.textContent = message;
  reminders.replaceChildren(row);
  rowCount.textContent = "";
  visibleIDs = null;
  selectReminder(null);
}

function reminderRow(reminder) {
  const row = document.createElement("tr");
  row.dataset.id = reminder.id;
  const order = document.createElement("button");
  order.type = "button";
  order.className = "order-button mono";
  order.textContent = reminder.entrust_no;
  order.title = reminder.entrust_no;
  row.insertCell().append(order);

  const type = document.createElement("span");
  if (reminder.body.startsWith("【成交汇总提醒】")) {
    type.className = "pill summary";
    type.textContent = "汇总";
  } else {
    type.className = "pill";
    type.textContent = reminder.body.startsWith("【成交提醒】") ? "单笔" : "提醒";
  }
  row.insertCell().append(type);

  const date = row.insertCell();
  date.className = "date-column";
  date.textContent = formatBusinessDate(reminder.busi_date);

  const storedAt = document.createElement("time");
  storedAt.dateTime = reminder.stored_at;
  storedAt.textContent = clockFormat.format(new Date(reminder.stored_at));
  storedAt.title = storedFormat.format(new Date(reminder.stored_at));
  row.insertCell().append(storedAt);

  row.addEventListener("click", () => {
    selectReminder(reminder);
    if (window.matchMedia("(max-width: 940px)").matches) {
      detail.scrollIntoView({ block: "start" });
    }
  });
  return row;
}

function renderReminders(items) {
  // 已入库的提醒正文固定。刷新结果相同时保留当前列表和文本选择。
  const ids = items.map((item) => item.id).join(",");
  if (ids === visibleIDs) return;
  if (items.length === 0) {
    showTableMessage(filters.size > 0 ? "没有匹配的提醒" : "暂无提醒");
  } else {
    const focusedID = reminders.contains(document.activeElement) ? document.activeElement.closest("tr")?.dataset.id : null;
    const rows = items.map(reminderRow);
    reminders.replaceChildren(...rows);
    rowCount.textContent = `本页 ${items.length} 条`;
    selectReminder(items.find((item) => item.id === selectedID) ?? items[0]);
    rows.find((row) => row.dataset.id === focusedID)?.querySelector("button").focus({ preventScroll: true });
  }
  visibleIDs = ids;
}

function updateControls() {
  const loading = activeRequest !== null;
  pageLabel.textContent = `第 ${pageIndex + 1} 页`;
  previousButton.disabled = loading || pageIndex === 0;
  nextButton.disabled = loading || nextCursor === null;
  refreshButton.disabled = loading;
  reminders.setAttribute("aria-busy", String(loading));
}

async function loadReminders(resetList = false) {
  activeRequest?.abort();
  const request = new AbortController();
  activeRequest = request;
  if (resetList) {
    nextCursor = null;
    listError.hidden = true;
    showTableMessage("正在查询提醒…");
  }
  updateControls();

  const params = new URLSearchParams(filters);
  params.set("limit", pageSize);
  const before = pageCursors[pageIndex];
  if (before !== null) params.set("before_id", before);
  const timeout = window.setTimeout(() => request.abort(), 10000);
  try {
    const response = await fetch(`/api/reminders?${params}`, { signal: request.signal, cache: "no-store" });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    const data = await response.json();
    if (activeRequest !== request) return;
    renderReminders(data.items);
    nextCursor = data.next_before_id ?? null;
    listError.hidden = true;
    connection.dataset.state = "ready";
    connection.textContent = "已连接";
    updated.textContent = `上次更新 ${clockFormat.format(new Date())}`;
    updated.hidden = false;
  } catch {
    if (activeRequest !== request) return;
    if (visibleIDs === null) showTableMessage("暂时无法加载提醒");
    listError.hidden = false;
    connection.dataset.state = "error";
    connection.textContent = "查询失败";
  } finally {
    window.clearTimeout(timeout);
    if (activeRequest === request) {
      activeRequest = null;
      updateControls();
    }
  }
}

filtersForm.addEventListener("submit", (event) => {
  event.preventDefault();
  filters = new URLSearchParams();
  if (dateInput.value) filters.set("busi_date", dateInput.value.replaceAll("-", ""));
  if (orderInput.value.trim()) filters.set("entrust_no", orderInput.value.trim());
  pageCursors = [null];
  pageIndex = 0;
  loadReminders(true);
});

document.querySelector("#clear").addEventListener("click", () => {
  filtersForm.reset();
  filtersForm.requestSubmit();
});
previousButton.addEventListener("click", () => {
  pageIndex--;
  loadReminders(true);
});
nextButton.addEventListener("click", () => {
  pageIndex++;
  pageCursors[pageIndex] = nextCursor;
  loadReminders(true);
});
refreshButton.addEventListener("click", () => loadReminders());
autoRefresh.addEventListener("change", () => {
  if (autoRefresh.checked && !activeRequest) loadReminders();
});
window.setInterval(() => {
  if (autoRefresh.checked && !activeRequest && !document.hidden) loadReminders();
}, refreshInterval);

loadReminders(true);
