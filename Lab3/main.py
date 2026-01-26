from __future__ import annotations

import csv
import io
import json
import logging
import math
import os
import re
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from dotenv import load_dotenv
from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field, field_validator

# Kafka client
from confluent_kafka import Producer as KafkaProducer
from confluent_kafka import KafkaException


# ---------------------------
# Config / Logging
# ---------------------------
load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "syap")

MAX_FILE_MB = int(os.getenv("MAX_FILE_MB", "5"))
MAX_ROWS_PER_REQUEST = int(os.getenv("MAX_ROWS_PER_REQUEST", "100000"))
DEFAULT_CHUNK_ROWS = int(os.getenv("DEFAULT_CHUNK_ROWS", "1000"))
MAX_MESSAGE_BYTES = int(os.getenv("MAX_MESSAGE_BYTES", "800000"))  # < 1MB с запасом

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
log = logging.getLogger("producer")


# ---------------------------
# Validation helpers
# ---------------------------
TABLE_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,62}$")
COL_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,62}$")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def validate_table_name(table: str) -> None:
    if not table or not TABLE_RE.match(table):
        raise HTTPException(
            status_code=400,
            detail=f"Invalid table name '{table}'. Allowed: ^[a-zA-Z_][a-zA-Z0-9_]{{0,62}}$",
        )


def validate_columns(columns: List[str]) -> None:
    if not columns:
        raise HTTPException(status_code=400, detail="Columns must not be empty.")
    seen = set()
    for c in columns:
        c = c.strip()
        if not c or not COL_RE.match(c):
            raise HTTPException(
                status_code=400,
                detail=f"Invalid column name '{c}'. Allowed: ^[a-zA-Z_][a-zA-Z0-9_]{{0,62}}$",
            )
        if c in seen:
            raise HTTPException(status_code=400, detail=f"Duplicate column name '{c}'.")
        seen.add(c)


def normalize_rows(columns: List[str], rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    - запрещаем лишние поля (чтобы Consumer не гадал)
    - недостающие -> None
    """
    norm: List[Dict[str, Any]] = []
    col_set = set(columns)
    for i, r in enumerate(rows, start=1):
        if not isinstance(r, dict):
            raise HTTPException(status_code=400, detail=f"Row #{i} must be an object/dict.")
        extra = set(r.keys()) - col_set
        if extra:
            raise HTTPException(
                status_code=400,
                detail=f"Row #{i} has extra fields not in columns: {sorted(extra)}",
            )
        norm.append({c: r.get(c, None) for c in columns})
    return norm


# ---------------------------
# (Optional) schema inference for Consumer convenience
# ---------------------------
ISO_DT_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}"
    r"(?:[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})?)?$"
)


def infer_pg_type(values: List[Any]) -> str:
    cleaned = [v for v in values if v not in (None, "")]
    if not cleaned:
        return "text"

    def is_bool(x: Any) -> bool:
        return isinstance(x, bool) or (isinstance(x, str) and x.lower() in ("true", "false"))

    def is_int(x: Any) -> bool:
        if isinstance(x, int) and not isinstance(x, bool):
            return True
        if isinstance(x, str):
            try:
                int(x)
                return True
            except ValueError:
                return False
        return False

    def is_float(x: Any) -> bool:
        if isinstance(x, float):
            return True
        if isinstance(x, str):
            try:
                float(x)
                return True
            except ValueError:
                return False
        return False

    def is_iso_dt(x: Any) -> bool:
        return isinstance(x, str) and bool(ISO_DT_RE.match(x))

    if all(is_bool(v) for v in cleaned):
        return "boolean"
    if all(is_int(v) for v in cleaned):
        return "bigint"
    if all(is_float(v) for v in cleaned):
        return "double precision"
    if all(is_iso_dt(v) for v in cleaned):
        return "timestamp"
    return "text"


def infer_schema(columns: List[str], rows: List[Dict[str, Any]], sample: int = 200) -> Dict[str, str]:
    sampled = rows[:sample]
    schema: Dict[str, str] = {}
    for c in columns:
        vals = [r.get(c) for r in sampled]
        schema[c] = infer_pg_type(vals)
    return schema


# ---------------------------
# Kafka producer
# ---------------------------
def delivery_cb(err, msg):
    if err is not None:
        log.error("Delivery failed: %s", err)
    else:
        log.debug("Delivered to %s [%s] offset %s", msg.topic(), msg.partition(), msg.offset())


kafka = KafkaProducer(
    {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": "all",
        "enable.idempotence": True,
        "retries": 10,
        "message.timeout.ms": 10000,
        "linger.ms": 5,
    }
)


def _json_bytes(obj: Any) -> bytes:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def send_table_to_kafka(
    table: str,
    columns: List[str],
    rows: List[Dict[str, Any]],
    source: str,
    request_id: str,
    chunk_rows: int,
    include_schema: bool,
) -> Dict[str, Any]:
    validate_table_name(table)
    validate_columns(columns)

    if len(rows) > MAX_ROWS_PER_REQUEST:
        raise HTTPException(status_code=400, detail=f"Too many rows: {len(rows)} > {MAX_ROWS_PER_REQUEST}")

    rows = normalize_rows(columns, rows)
    schema = infer_schema(columns, rows) if include_schema else None

    # чанки по rows + контроль размера сообщения
    chunk_rows = max(1, int(chunk_rows))
    total_chunks = max(1, math.ceil(len(rows) / chunk_rows))

    sent_chunks = 0
    sent_rows = 0

    i = 0
    chunk_index = 0
    while i < len(rows):
        batch = rows[i : i + chunk_rows]
        payload = {
            "request_id": request_id,
            "table": table,
            "columns": columns,
            "schema": schema,
            "rows": batch,
            "chunk_index": chunk_index,
            "chunk_total": total_chunks,
            "source": source,
            "sent_at": utc_now_iso(),
        }

        value = _json_bytes(payload)

        # если слишком большое сообщение — уменьшим чанк динамически
        if len(value) > MAX_MESSAGE_BYTES and len(batch) > 1:
            chunk_rows = max(1, chunk_rows // 2)
            total_chunks = max(1, math.ceil(len(rows) / chunk_rows))
            log.warning("Message too big (%d). Reduce chunk_rows -> %d", len(value), chunk_rows)
            continue

        try:
            kafka.produce(
                topic=KAFKA_TOPIC,
                key=f"{request_id}:{table}".encode("utf-8"),
                value=value,
                on_delivery=delivery_cb,
            )
        except BufferError:
            kafka.poll(1)
            kafka.produce(
                topic=KAFKA_TOPIC,
                key=f"{request_id}:{table}".encode("utf-8"),
                value=value,
                on_delivery=delivery_cb,
            )
        except KafkaException as e:
            raise HTTPException(status_code=503, detail=f"Kafka error: {e}")

        kafka.poll(0)

        sent_chunks += 1
        sent_rows += len(batch)
        chunk_index += 1
        i += len(batch)

    remaining = kafka.flush(10)
    if remaining > 0:
        raise HTTPException(status_code=503, detail="Kafka flush timeout. Messages may be undelivered.")

    return {"table": table, "rows": sent_rows, "chunks": sent_chunks, "schema_included": include_schema}


# ---------------------------
# API models
# ---------------------------
class TableData(BaseModel):
    table: str = Field(..., min_length=1)
    columns: List[str] = Field(..., min_items=1)
    rows: List[Dict[str, Any]] = Field(default_factory=list)

    @field_validator("table")
    @classmethod
    def _v_table(cls, v: str) -> str:
        if not TABLE_RE.match(v):
            raise ValueError("Invalid table name format.")
        return v

    @field_validator("columns")
    @classmethod
    def _v_columns(cls, v: List[str]) -> List[str]:
        if not v:
            raise ValueError("columns must not be empty")
        if len(set(v)) != len(v):
            raise ValueError("columns must be unique")
        for c in v:
            if not COL_RE.match(c.strip()):
                raise ValueError(f"Invalid column name: {c}")
        return [c.strip() for c in v]


class MultiIngestRequest(BaseModel):
    tables: List[TableData] = Field(..., min_items=1)
    source: str = Field(default="manual")
    chunk_rows: int = Field(default=DEFAULT_CHUNK_ROWS, ge=1, le=100000)
    include_schema: bool = Field(default=True)


# ---------------------------
# FastAPI app
# ---------------------------
app = FastAPI(title="Kafka Producer API (with GUI)", version="2.0")


# ---------------------------
# USER-FRIENDLY GUI
# ---------------------------
GUI_HTML = r"""
<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8"/>
  <meta name="viewport" content="width=device-width,initial-scale=1"/>
  <title>Producer GUI</title>
  <style>
    body { font-family: system-ui, Arial, sans-serif; margin: 24px; max-width: 980px; }
    h1 { margin: 0 0 8px 0; }
    .muted { color:#666; margin-bottom: 16px; }
    .tabs { display:flex; gap:8px; margin: 16px 0; }
    .tab { padding:10px 12px; border:1px solid #ddd; border-radius:10px; cursor:pointer; user-select:none; }
    .tab.active { background:#111; color:#fff; border-color:#111; }
    .panel { border:1px solid #eee; border-radius:14px; padding:16px; display:none; }
    .panel.active { display:block; }
    label { display:block; font-weight:600; margin-top:12px; }
    input[type=text], input[type=number], textarea { width:100%; padding:10px; border:1px solid #ddd; border-radius:10px; font:inherit; }
    textarea { min-height: 140px; }
    .row { display:flex; gap:12px; }
    .row > div { flex:1; }
    button { padding:10px 14px; border-radius:10px; border:1px solid #111; background:#111; color:#fff; cursor:pointer; }
    button.secondary { background:#fff; color:#111; }
    button:disabled { opacity:.6; cursor:not-allowed; }
    pre { background:#0b1020; color:#e8e8e8; padding:12px; border-radius:12px; overflow:auto; }
    .hint { font-size: 13px; color:#555; margin-top:6px; }
    .pill { display:inline-block; padding:4px 10px; border-radius:999px; background:#f2f2f2; font-size:12px; }
    .tablecard { border:1px solid #eee; border-radius:14px; padding:12px; margin-top:10px; }
    .tablecard h3 { margin:0 0 6px 0; }
    .danger { color:#b00020; font-weight:600; }
  </style>
</head>
<body>
  <h1>Producer GUI</h1>
  <div class="muted">
  </div>

  <div class="tabs">
    <div class="tab active" data-tab="manual">Ручной ввод</div>
    <div class="tab" data-tab="csv">CSV upload</div>
    <div class="tab" data-tab="json">JSON upload</div>
  </div>

  <!-- MANUAL -->
  <div class="panel active" id="panel-manual">
    <h2>Ручной ввод</h2>

    <div class="row">
      <div>
        <label>Chunk rows (сколько строк в одном сообщении)</label>
        <input id="chunkRows" type="number" value="1000" min="1"/>
      </div>
      <div>
        <label>Include schema (передавать типы для Consumer)</label>
        <select id="includeSchema" style="width:100%;padding:10px;border:1px solid #ddd;border-radius:10px;">
          <option value="true" selected>true</option>
          <option value="false">false</option>
        </select>
      </div>
    </div>

    <hr style="border:none;border-top:1px solid #eee;margin:16px 0;"/>

    <h3>Добавить таблицу</h3>

    <label>Название таблицы</label>
    <input id="mTable" type="text" placeholder="например: users"/>

    <label>Колонки (через запятую)</label>
    <input id="mCols" type="text" placeholder="например: id,name,email"/>

    <label>Данные</label>
    <textarea id="mRows" placeholder="Вариант 1:
1,Ann,ann@mail.com
2,Bob,bob@mail.com

Вариант 2 (JSON): массив объектов:
[
  {&quot;id&quot;:1,&quot;name&quot;:&quot;Ann&quot;,&quot;email&quot;:&quot;ann@mail.com&quot;},
  {&quot;id&quot;:2,&quot;name&quot;:&quot;Bob&quot;,&quot;email&quot;:&quot;bob@mail.com&quot;}
]"></textarea>

    <div class="hint">
      Если вводишь строки “1,Ann,...” — количество значений в строке должно совпадать с количеством колонок.
      Если вводишь JSON — ключи объектов должны совпадать с колонками.
    </div>

    <div style="display:flex; gap:10px; margin-top:12px;">
      <button class="secondary" id="btnAdd">Добавить таблицу в пакет</button>
      <button class="secondary" id="btnClear">Очистить пакет</button>
      <button id="btnSend">Отправить пакет в Kafka</button>
    </div>

    <div id="manualError" class="danger" style="margin-top:10px; display:none;"></div>

    <h3 style="margin-top:18px;">Текущий пакет (что будет отправлено)</h3>
    <div id="tablesList"></div>

    <h3>Ответ</h3>
    <pre id="manualResp">{}</pre>
  </div>

  <!-- CSV -->
  <div class="panel" id="panel-csv">
  <h2>CSV upload</h2>

  <form id="csvForm" action="/ingest/csv" method="post" enctype="multipart/form-data">
    <label>Название таблицы</label>
    <input name="table" type="text" required placeholder="например: users"/>

    <label>CSV файл</label>
    <input name="file" type="file" accept=".csv" required/>

    <label>Delimiter (необязательно)</label>
    <input name="delimiter" type="text" placeholder="например: , или ;"/>

    <label>Chunk rows</label>
    <input name="chunk_rows" type="number" value="1000" min="1"/>

    <label>Include schema</label>
    <select name="include_schema" style="width:100%;padding:10px;border:1px solid #ddd;border-radius:10px;">
      <option value="true" selected>true</option>
      <option value="false">false</option>
    </select>

    <div style="margin-top:12px;">
      <button type="submit">Отправить CSV в Kafka</button>
    </div>
  </form>

  <div id="csvError" class="danger" style="margin-top:10px; display:none;"></div>
  <h3 style="margin-top:12px;">Ответ</h3>
  <pre id="csvResp">{}</pre>
</div>

  <!-- JSON -->
  <div class="panel" id="panel-json">
  <h2>JSON upload</h2>

  <form id="jsonForm" action="/ingest/json" method="post" enctype="multipart/form-data">
    <label>Название таблицы (нужно, если JSON = список объектов)</label>
    <input name="table" type="text" placeholder="например: users"/>

    <label>JSON файл</label>
    <input name="file" type="file" accept=".json" required/>

    <label>Chunk rows</label>
    <input name="chunk_rows" type="number" value="1000" min="1"/>

    <label>Include schema</label>
    <select name="include_schema" style="width:100%;padding:10px;border:1px solid #ddd;border-radius:10px;">
      <option value="true" selected>true</option>
      <option value="false">false</option>
    </select>

    <div style="margin-top:12px;">
      <button type="submit">Отправить JSON в Kafka</button>
    </div>

    <div class="hint">
      Форматы JSON:
      1) list[object] + поле table
      2) {table, columns, rows}
      3) {tables:[...]} (несколько таблиц)
    </div>
  </form>

  <div id="jsonError" class="danger" style="margin-top:10px; display:none;"></div>
  <h3 style="margin-top:12px;">Ответ</h3>
  <pre id="jsonResp">{}</pre>
</div>

<script>
  const tabs = document.querySelectorAll(".tab");
  const panels = {
    manual: document.getElementById("panel-manual"),
    csv: document.getElementById("panel-csv"),
    json: document.getElementById("panel-json"),
  };

  tabs.forEach(t => {
    t.addEventListener("click", () => {
      tabs.forEach(x => x.classList.remove("active"));
      t.classList.add("active");
      Object.values(panels).forEach(p => p.classList.remove("active"));
      panels[t.dataset.tab].classList.add("active");
    });
  });

  let packet = []; // массив таблиц

  const elList = document.getElementById("tablesList");
  const elResp = document.getElementById("manualResp");
  const elErr  = document.getElementById("manualError");

  function showError(msg) {
    elErr.style.display = "block";
    elErr.textContent = msg;
  }
  function clearError() {
    elErr.style.display = "none";
    elErr.textContent = "";
  }

  function renderPacket() {
    elList.innerHTML = "";
    if (packet.length === 0) {
      elList.innerHTML = "<div class='muted'>Пакет пуст. Добавь хотя бы одну таблицу.</div>";
      return;
    }
    packet.forEach((t, idx) => {
      const div = document.createElement("div");
      div.className = "tablecard";
      div.innerHTML = `
        <h3>#${idx+1}: ${t.table}</h3>
        <div><b>columns:</b> ${t.columns.join(", ")}</div>
        <div><b>rows:</b> ${t.rows.length}</div>
        <div style="margin-top:8px; display:flex; gap:8px;">
          <button class="secondary" type="button" data-del="${idx}">Удалить</button>
        </div>
        <pre style="margin-top:10px;">${escapeHtml(JSON.stringify(t, null, 2))}</pre>
      `;
      elList.appendChild(div);
    });

    elList.querySelectorAll("button[data-del]").forEach(btn => {
      btn.addEventListener("click", () => {
        const i = parseInt(btn.getAttribute("data-del"));
        packet.splice(i, 1);
        renderPacket();
      });
    });
  }

  function escapeHtml(str) {
    return str.replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;");
  }

  function parseColumns(text) {
    const cols = text.split(",").map(x => x.trim()).filter(Boolean);
    return cols;
  }

  function parseRows(cols, raw) {
    const s = raw.trim();
    if (!s) return [];

    // JSON mode
    if (s.startsWith("[") || s.startsWith("{")) {
      const data = JSON.parse(s);
      if (Array.isArray(data)) return data;
      // если это объект {rows:[...]} — поддержим тоже
      if (data && typeof data === "object" && Array.isArray(data.rows)) return data.rows;
      throw new Error("JSON должен быть массивом объектов (или объектом с полем rows).");
    }

    // simple lines: each line = row, values separated by comma
    const lines = s.split(/\r?\n/).map(x => x.trim()).filter(Boolean);
    const rows = [];
    for (let i = 0; i < lines.length; i++) {
      const parts = lines[i].split(",").map(x => x.trim());
      if (parts.length !== cols.length) {
        throw new Error(`Строка #${i+1}: значений ${parts.length}, но колонок ${cols.length}.`);
      }
      const obj = {};
      cols.forEach((c, j) => obj[c] = parts[j]);
      rows.push(obj);
    }
    return rows;
  }

  document.getElementById("btnAdd").addEventListener("click", () => {
    clearError();
    try {
      const table = document.getElementById("mTable").value.trim();
      const cols = parseColumns(document.getElementById("mCols").value);
      const rawRows = document.getElementById("mRows").value;

      if (!table) throw new Error("Введите название таблицы.");
      if (cols.length === 0) throw new Error("Введите колонки через запятую.");

      const rows = parseRows(cols, rawRows);

      packet.push({ table, columns: cols, rows });
      renderPacket();
      elResp.textContent = "{}";
    } catch (e) {
      showError(e.message || String(e));
    }
  });

  document.getElementById("btnClear").addEventListener("click", () => {
    packet = [];
    renderPacket();
    elResp.textContent = "{}";
    clearError();
  });

  document.getElementById("btnSend").addEventListener("click", async () => {
    clearError();
    if (packet.length === 0) {
      showError("Пакет пуст. Добавь хотя бы одну таблицу.");
      return;
    }

    const chunkRows = parseInt(document.getElementById("chunkRows").value || "1000");
    const includeSchema = document.getElementById("includeSchema").value === "true";

    const payload = {
      tables: packet,
      source: "manual",
      chunk_rows: chunkRows,
      include_schema: includeSchema
    };

    elResp.textContent = "Отправляю...";
    try {
      const r = await fetch("/ingest/multi", {
        method: "POST",
        headers: {"Content-Type":"application/json"},
        body: JSON.stringify(payload)
      });
      const txt = await r.text();
      let obj;
      try { obj = JSON.parse(txt); } catch { obj = {raw: txt}; }
      elResp.textContent = JSON.stringify(obj, null, 2);
      if (!r.ok) showError("Ошибка: смотри ответ ниже.");
    } catch (e) {
      showError("Не удалось отправить запрос: " + (e.message || String(e)));
      elResp.textContent = "{}";
    }
  });

  async function submitMultipart(formEl, respEl, errEl) {
    errEl.style.display = "none";
    errEl.textContent = "";
    respEl.textContent = "Отправляю...";

    try {
      const fd = new FormData(formEl);

      const r = await fetch(formEl.action, {
        method: "POST",
        body: fd
      });

      const txt = await r.text();
      let obj;
      try { obj = JSON.parse(txt); } catch { obj = { raw: txt }; }

      respEl.textContent = JSON.stringify(obj, null, 2);

      if (!r.ok) {
        errEl.style.display = "block";
        errEl.textContent = "Ошибка: смотри ответ ниже.";
      }
    } catch (e) {
      errEl.style.display = "block";
      errEl.textContent = "Не удалось отправить: " + (e.message || String(e));
      respEl.textContent = "{}";
    }
  }

  const csvForm = document.getElementById("csvForm");
  const csvResp = document.getElementById("csvResp");
  const csvErr  = document.getElementById("csvError");

  if (csvForm) {
    csvForm.addEventListener("submit", (e) => {
      e.preventDefault();
      submitMultipart(csvForm, csvResp, csvErr);
    });
  }

  const jsonForm = document.getElementById("jsonForm");
  const jsonResp = document.getElementById("jsonResp");
  const jsonErr  = document.getElementById("jsonError");

  if (jsonForm) {
    jsonForm.addEventListener("submit", (e) => {
      e.preventDefault();
      submitMultipart(jsonForm, jsonResp, jsonErr);
    });
  }
  renderPacket();
</script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
def gui():
    return GUI_HTML


# ---------------------------
# API endpoints (Producer)
# ---------------------------
@app.get("/health")
def health():
    return {
        "status": "ok",
        "kafka_bootstrap": KAFKA_BOOTSTRAP_SERVERS,
        "kafka_topic": KAFKA_TOPIC,
        "limits": {
            "max_file_mb": MAX_FILE_MB,
            "max_rows_per_request": MAX_ROWS_PER_REQUEST,
            "default_chunk_rows": DEFAULT_CHUNK_ROWS,
            "max_message_bytes": MAX_MESSAGE_BYTES,
        },
        "ui": "/",
        "docs": "/docs",
    }


@app.post("/ingest/multi")
def ingest_multi(req: MultiIngestRequest):
    request_id = str(uuid.uuid4())
    results = []
    total_rows = 0

    for t in req.tables:
        res = send_table_to_kafka(
            table=t.table,
            columns=t.columns,
            rows=t.rows,
            source=req.source,
            request_id=request_id,
            chunk_rows=req.chunk_rows,
            include_schema=req.include_schema,
        )
        results.append(res)
        total_rows += res["rows"]

    return {"status": "ok", "request_id": request_id, "tables": results, "total_rows": total_rows}


@app.post("/ingest/csv")
async def ingest_csv(
    table: str = Form(...),
    file: UploadFile = File(...),
    delimiter: Optional[str] = Form(None),
    chunk_rows: int = Form(DEFAULT_CHUNK_ROWS),
    include_schema: str = Form("true"),
):
    validate_table_name(table)

    if not file.filename.lower().endswith(".csv"):
        raise HTTPException(status_code=400, detail="Only .csv files are allowed.")

    content = await file.read()
    if len(content) > MAX_FILE_MB * 1024 * 1024:
        raise HTTPException(status_code=400, detail=f"File too large. Limit: {MAX_FILE_MB} MB.")

    try:
        text = content.decode("utf-8")
    except UnicodeDecodeError:
        raise HTTPException(status_code=400, detail="CSV must be UTF-8 encoded.")

    if delimiter is None or delimiter == "":
        try:
            dialect = csv.Sniffer().sniff(text[:4096])
            delimiter = dialect.delimiter
        except Exception:
            delimiter = ","

    reader = csv.DictReader(io.StringIO(text), delimiter=delimiter)
    if not reader.fieldnames:
        raise HTTPException(status_code=400, detail="CSV must have a header row.")

    columns = [c.strip() for c in reader.fieldnames]
    validate_columns(columns)

    rows: List[Dict[str, Any]] = []
    for idx, row in enumerate(reader, start=1):
        if None in row:
            raise HTTPException(status_code=400, detail=f"Bad CSV format at row #{idx}: column count mismatch.")
        rows.append({c: row.get(c, None) for c in columns})

    request_id = str(uuid.uuid4())
    res = send_table_to_kafka(
        table=table,
        columns=columns,
        rows=rows,
        source="csv",
        request_id=request_id,
        chunk_rows=int(chunk_rows),
        include_schema=(include_schema.lower() == "true"),
    )
    return {"status": "ok", "request_id": request_id, "result": res}


@app.post("/ingest/json")
async def ingest_json(
    table: Optional[str] = Form(None),
    file: UploadFile = File(...),
    chunk_rows: int = Form(DEFAULT_CHUNK_ROWS),
    include_schema: str = Form("true"),
):
    if not file.filename.lower().endswith(".json"):
        raise HTTPException(status_code=400, detail="Only .json files are allowed.")

    content = await file.read()
    if len(content) > MAX_FILE_MB * 1024 * 1024:
        raise HTTPException(status_code=400, detail=f"File too large. Limit: {MAX_FILE_MB} MB.")

    try:
        data = json.loads(content.decode("utf-8"))
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON or not UTF-8 encoded JSON.")

    # 1) {tables:[...]}  (несколько таблиц)
    if isinstance(data, dict) and "tables" in data:
        req = MultiIngestRequest.model_validate(
            {
                "tables": data["tables"],
                "source": "json",
                "chunk_rows": int(chunk_rows),
                "include_schema": (include_schema.lower() == "true"),
            }
        )
        return ingest_multi(req)

    # 2) {table, columns, rows}
    if isinstance(data, dict) and "table" in data and "columns" in data and "rows" in data:
        req = MultiIngestRequest.model_validate(
            {
                "tables": [data],
                "source": "json",
                "chunk_rows": int(chunk_rows),
                "include_schema": (include_schema.lower() == "true"),
            }
        )
        return ingest_multi(req)

    # 3) list[object] + form table
    if isinstance(data, list):
        if not table:
            raise HTTPException(status_code=400, detail="When JSON is a list of rows, 'table' field is required.")
        validate_table_name(table)

        if not data or not all(isinstance(x, dict) for x in data):
            raise HTTPException(status_code=400, detail="JSON must be a non-empty list of objects.")

        columns = list(data[0].keys())
        validate_columns(columns)

        for i, obj in enumerate(data, start=1):
            if set(obj.keys()) != set(columns):
                raise HTTPException(status_code=400, detail=f"Bad JSON item #{i}: keys mismatch with first row.")

        request_id = str(uuid.uuid4())
        res = send_table_to_kafka(
            table=table,
            columns=columns,
            rows=data,
            source="json",
            request_id=request_id,
            chunk_rows=int(chunk_rows),
            include_schema=(include_schema.lower() == "true"),
        )
        return {"status": "ok", "request_id": request_id, "result": res}

    raise HTTPException(
        status_code=400,
        detail="Unsupported JSON format. Send either {tables:[...]}, {table,columns,rows}, or list[object] + table.",
    )
