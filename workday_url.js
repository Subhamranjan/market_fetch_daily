"use strict";

let outFormat = "sql";
const DATA = { d: null, h: null, s: null };
const OUTNAME = { d: "market_daily", h: "index_history", s: "stock_history" };
document.getElementById("start").value = new Date().toLocaleDateString("en-GB");


// ============================================================
// CORE UI / TAB NAVIGATION
// ============================================================

function showTab(name) {
    const tabs = ["Daily", "Hist", "Stock", "Commodity", "Database"];
    for (const n of tabs) {
        const panel = document.getElementById("panel" + n);
        const button = document.getElementById("tabBtn" + n);
        panel.classList.toggle("active", n === name);
        button.classList.toggle("active", n === name);
    }
    // Load database statistics when opening Database Monitor.
    if (name === "Database") {
        loadDatabaseStats();
    }
}


// ============================================================
// DATABASE INVENTORY HELPERS
// ============================================================

function formatInventoryCell(data) {
    if (!data || data.count === 0) {
        return `<span class="zero-value">—</span>`;
    }

    const count = Number(data.count).toLocaleString("en-IN");
    const formatDate = value => {
        if (!value) return "";
        const raw = String(value);
        if (/^\\d{2}-\\d{2}-\\d{4}$/.test(raw)) return raw;
        const date = new Date(raw);
        return Number.isNaN(date.getTime())
            ? raw
            : `${String(date.getDate()).padStart(2, "0")}-${String(date.getMonth() + 1).padStart(2, "0")}-${date.getFullYear()}`;
    };
    const firstDate = formatDate(data.first_date || data.start_date || data.min_date);
    const latestDate = formatDate(data.latest_date || data.end_date || data.max_date);
    const range = firstDate && latestDate
        ? `${firstDate} - ${latestDate}`
        : (data.start_year && data.end_year ? `${data.start_year} - ${data.end_year}` : "");
    return `${count}${range ? ` <span class="inventory-date-range">(${range})</span>` : ""}`;
}

function formatBytes(bytes) {
    if (bytes < 1024) return bytes + " B";
    if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(1) + " KB";
    return (bytes / (1024 * 1024)).toFixed(2) + " MB";
}

function formatRows(value) {
    return Number(value || 0).toLocaleString("en-IN");
}

function renderInventory(elementId, rows) {

    const tbody = document.getElementById(elementId);

    if (!Array.isArray(rows) || rows.length === 0) {
        tbody.innerHTML = `
            <tr>
                <td colspan="8" class="db-empty">
                    No historical data available.
                </td>
            </tr>
        `;
        return;
    }

    tbody.innerHTML = rows.map(item => `
        <tr>
            <td>${esc(item.exchange_id)}</td>
            <td>${esc(item.instrument)}</td>
            <td>${formatInventoryCell(item.daily)}</td>
            <td>${formatInventoryCell(item["60m"])}</td>
            <td>${formatInventoryCell(item["25m"])}</td>
            <td>${formatInventoryCell(item["15m"])}</td>
            <td>${formatInventoryCell(item["5m"])}</td>
            <td>${formatInventoryCell(item["1m"])}</td>
        </tr>
    `).join("");
}

function renderInventory(elementId, rows) {
    const tbody = document.getElementById(elementId);

    if (!Array.isArray(rows) || rows.length === 0) {
        tbody.innerHTML = `<tr><td colspan="9" class="db-empty">No historical data available.</td></tr>`;
        return;
    }

    tbody.innerHTML = rows.map((item, i) => `
        <tr>
            <td>${i + 1}</td>
            <td>${esc(item.exchange_id)}</td>
            <td>${esc(item.instrument)}</td>
            <td>${formatInventoryCell(item.daily)}</td>
            <td>${formatInventoryCell(item["60m"])}</td>
            <td>${formatInventoryCell(item["25m"])}</td>
            <td>${formatInventoryCell(item["15m"])}</td>
            <td>${formatInventoryCell(item["5m"])}</td>
            <td>${formatInventoryCell(item["1m"])}</td>
        </tr>
    `).join("");
}

// Stocks: one numbered group per stock, row "a" = NSE, row "b" = BSE.
function renderStockInventory(elementId, rows) {
    const tbody = document.getElementById(elementId);

    if (!Array.isArray(rows) || rows.length === 0) {
        tbody.innerHTML = `<tr><td colspan="9" class="db-empty">No historical data available.</td></tr>`;
        return;
    }

    // Group NSE and BSE rows of the same stock by normalised name.
    const groups = new Map();
    for (const item of rows) {
        const key = String(item.instrument || "").toLowerCase().replace(/[^a-z0-9]+/g, "");
        if (!groups.has(key)) {
            groups.set(key, { name: item.instrument, NSE: null, BSE: null });
        }
        const exchange = String(item.exchange || "").toUpperCase();
        if (exchange === "NSE" || exchange === "BSE") {
            groups.get(key)[exchange] = item;
        }
    }

    const sorted = [...groups.values()]
        .sort((a, b) => String(a.name).localeCompare(String(b.name)));

    const cells = item => ["daily", "60m", "25m", "15m", "5m", "1m"]
        .map(tf => `<td>${formatInventoryCell(item[tf])}</td>`).join("");

    let html = "";
    sorted.forEach((group, index) => {
        const no = index + 1;
        for (const [exchange, suffix] of [["NSE", "a"], ["BSE", "b"]]) {
            const item = group[exchange];
            if (item) {
                html += `
                    <tr>
                        <td>${no}.${suffix}</td>
                        <td>${exchange}</td>
                        <td>${esc(item.instrument)}</td>
                        ${cells(item)}
                    </tr>`;
            } else {
                // Not downloaded yet for this exchange: show a dimmed placeholder row.
                html += `
                    <tr style="opacity:0.45">
                        <td>${no}.${suffix}</td>
                        <td>${exchange}</td>
                        <td>${esc(group.name)}</td>
                        <td colspan="6"><span class="zero-value">not downloaded</span></td>
                    </tr>`;
            }
        }
    });

    tbody.innerHTML = html;
}

function renderCommodityInventory(elementId, rows) {
    const tbody = document.getElementById(elementId);

    if (!Array.isArray(rows) || rows.length === 0) {
        tbody.innerHTML = `<tr><td colspan="11" class="db-empty">No commodity data available.</td></tr>`;
        return;
    }

    let group = 0, sub = 0, last = null;

    tbody.innerHTML = rows.map(item => {
        if (item.commodity !== last) { group++; sub = 0; last = item.commodity; }
        sub++;
        const letter = sub <= 26 ? String.fromCharCode(96 + sub) : sub;

        return `
        <tr>
            <td>${group}.${letter}</td>
            <td>${esc(item.exchange_id)}</td>
            <td>${esc(item.commodity)}</td>
            <td>${esc(item.contract)}</td>
            <td>${esc(item.expiry || "—")}</td>
            <td>${formatInventoryCell(item.daily)}</td>
            <td>${formatInventoryCell(item["60m"])}</td>
            <td>${formatInventoryCell(item["25m"])}</td>
            <td>${formatInventoryCell(item["15m"])}</td>
            <td>${formatInventoryCell(item["5m"])}</td>
            <td>${formatInventoryCell(item["1m"])}</td>
        </tr>`;
    }).join("");
}

// Commodities: Exchange ID, Commodity, Contract, Expiry, then the six timeframes.
function renderCommodityInventory(elementId, rows) {
    const tbody = document.getElementById(elementId);

    if (!Array.isArray(rows) || rows.length === 0) {
        tbody.innerHTML = `<tr><td colspan="10" class="db-empty">No commodity data available.</td></tr>`;
        return;
    }

    tbody.innerHTML = rows.map(item => `
        <tr>
            <td>${esc(item.exchange_id)}</td>
            <td>${esc(item.commodity)}</td>
            <td>${esc(item.contract)}</td>
            <td>${esc(item.expiry || "—")}</td>
            <td>${formatInventoryCell(item.daily)}</td>
            <td>${formatInventoryCell(item["60m"])}</td>
            <td>${formatInventoryCell(item["25m"])}</td>
            <td>${formatInventoryCell(item["15m"])}</td>
            <td>${formatInventoryCell(item["5m"])}</td>
            <td>${formatInventoryCell(item["1m"])}</td>
        </tr>
    `).join("");
}


// ============================================================
// DATABASE MONITOR
// ============================================================

async function loadDatabaseStats() {

    const status = document.getElementById("db-status");
    const storageBody = document.getElementById("db-table-body");

    status.className = "status";
    status.textContent = "Fetching database statistics...";

    storageBody.innerHTML = `
        <tr>
            <td colspan="5">Loading...</td>
        </tr>
    `;

    document.getElementById("db-commodity-inventory").innerHTML =
        `<tr><td colspan="10">Loading commodity inventory...</td></tr>`;

    try {

        const response = await fetch("/db-stats");

        if (!response.ok) {
            throw new Error(await errText(response));
        }

        const data = await response.json();

        // --------------------------------
        // DATABASE SUMMARY
        // --------------------------------

        document.getElementById("db-name").textContent =
            data.database;

        document.getElementById("db-tables").textContent =
            formatRows(data.total_tables);

        document.getElementById("db-size").textContent =
            data.database_size;

        // --------------------------------
        // HISTORICAL DATA INVENTORY
        // --------------------------------

        const inventory = data.historical_inventory || {};

        renderInventory("db-index-inventory", inventory.indices || []);
        renderStockInventory("db-stock-inventory", inventory.stocks || []);
        renderCommodityInventory("db-commodity-inventory", inventory.commodities || []);

        // --------------------------------
        // DATABASE STORAGE MONITOR
        // Only estimated_rows > 0
        // --------------------------------

        const tables = (data.tables || [])
            .filter(t => Number(t.estimated_rows) > 0)
            .sort((a, b) =>
                Number(b.estimated_rows) - Number(a.estimated_rows)
            );

        if (tables.length === 0) {

            storageBody.innerHTML = `
                <tr>
                    <td colspan="5" class="db-empty">
                        No tables contain data.
                    </td>
                </tr>
            `;

            status.textContent =
                "Database statistics loaded. No tables contain rows.";

            return;
        }

        storageBody.innerHTML = tables.map((t, index) => {

            // Only show partitions with rows > 0.
            const partitions = (Array.isArray(t.partitions)
                ? t.partitions
                : []
            ).filter(p => Number(p.estimated_rows) > 0);

            const hasPartitions = partitions.length > 0;

            const parentRow = `
                <tr class="db-parent">
                    <td>
                        ${hasPartitions
                    ? `
                                <button
                                    class="db-expand-btn"
                                    id="db-btn-${index}"
                                    onclick="togglePartitions(${index})"
                                >
                                    + Expand
                                </button>
                            `
                    : `
                                <span style="display:inline-block;width:76px">
                                    —
                                </span>
                            `
                }

                        ${esc(t.table)}
                    </td>

                    <td>${formatRows(t.estimated_rows)}</td>
                    <td>${esc(t.data_size)}</td>
                    <td>${esc(t.index_size)}</td>
                    <td><strong>${esc(t.total_size)}</strong></td>
                </tr>
            `;

            let partitionRow = "";

            if (hasPartitions) {

                partitionRow = `
                    <tr
                        class="db-partition-row"
                        id="db-partitions-${index}"
                    >
                        <td colspan="5">

                            <table class="db-partition-table">

                                <thead>
                                    <tr>
                                        <th>Partition Table</th>
                                        <th>Estimated Rows</th>
                                        <th>Data Size</th>
                                        <th>Index Size</th>
                                        <th>Total Size</th>
                                    </tr>
                                </thead>

                                <tbody>
                                    ${partitions.map(p => `
                                        <tr>
                                            <td class="db-partition-name">
                                                └ ${esc(p.table)}
                                            </td>

                                            <td>${formatRows(p.estimated_rows)}</td>
                                            <td>${esc(p.data_size)}</td>
                                            <td>${esc(p.index_size)}</td>
                                            <td>
                                                <strong>${esc(p.total_size)}</strong>
                                            </td>
                                        </tr>
                                    `).join("")}
                                </tbody>

                            </table>

                        </td>
                    </tr>
                `;
            }

            return parentRow + partitionRow;

        }).join("");

        status.textContent =
            `Loaded ${tables.length} tables containing data successfully.`;

    } catch (error) {

        console.error("Database monitor error:", error);

        status.className = "status err";
        status.textContent = "Error: " + error.message;

        storageBody.innerHTML = `
            <tr>
                <td colspan="5">
                    Failed to load database statistics.
                </td>
            </tr>
        `;
    }
}


// ============================================================
// DOWNLOAD PROGRESS
// ============================================================

async function readResponseWithProgress(response, prefix, label = "Downloading") {
    const progress = document.getElementById(prefix + "Progress");
    const text = document.getElementById(prefix + "ProgressText");
    const pct = document.getElementById(prefix + "ProgressPct");
    const wrap = document.getElementById(prefix + "ProgressWrap");

    wrap.hidden = false;

    const total = Number(response.headers.get("Content-Length")) || 0;
    const reader = response.body.getReader();
    const decoder = new TextDecoder("utf-8");

    let received = 0;
    let result = "";

    while (true) {
        const { done, value } = await reader.read();

        if (done) break;

        received += value.length;
        result += decoder.decode(value, { stream: true });

        if (total > 0) {
            const percentage = Math.min(100, Math.round(received / total * 100));

            progress.max = 100;
            progress.value = percentage;
            pct.textContent = percentage + "%";

            text.textContent =
                `${label}: ${formatBytes(received)} / ${formatBytes(total)}`;
        } else {
            // Content-Length is missing: show downloaded bytes,
            // but don't display a misleading percentage.
            progress.removeAttribute("value");
            pct.textContent = formatBytes(received);
            text.textContent = `${label}: ${formatBytes(received)} received`;
        }
    }

    result += decoder.decode();

    // The response has finished downloading.
    progress.max = 100;
    progress.value = 100;
    pct.textContent = "100%";
    text.textContent = `Downloaded ${formatBytes(received)}`;

    return result;
}


// ============================================================
// DAILY / INDEX DATA TRANSFORMATIONS
// ============================================================

function addChangeColumns(rows, minDate) {
    if (!rows || rows.length < 2) return rows;

    // Tab 1 name -> Tab 2 name (first match in the source wins)
    const MAP = [
        ["Date", ["index_date", "date"]],
        ["Open", ["open_index_value", "open"]],
        ["High", ["high_index_value", "high"]],
        ["Low", ["low_index_value", "low"]],
        ["Close", ["closing_index_value", "close"]],
        ["Shares Traded", ["volume", "shares_traded"]],
        ["Turnover (Rs Cr)", ["turnover_rs_cr", "turnover"]],
        ["P/E", ["p_e"]],
        ["P/B", ["p_b"]],
        ["Div Yield", ["div_yield"]]
    ];
    const PT = ["points_change", "point_change"];
    const PCT = ["change", "change_percent", "change_percentage"];

    const src = rows[0].map(colName);
    const find = c => { for (const x of c) { const i = src.indexOf(x); if (i !== -1) return i; } return -1; };

    const used = new Set();
    const cols = [];                                   // [header, sourceIndex]
    for (const [name, cands] of MAP) {
        const i = find(cands);
        if (i !== -1) { cols.push([name, i]); used.add(i); }
    }
    const iPt = find(PT), iPct = find(PCT);
    if (iPt !== -1) used.add(iPt);
    if (iPct !== -1) used.add(iPct);
    const iName = src.indexOf("index_name");
    if (iName !== -1) used.add(iName);
    // keep any other unmapped columns (Index Name is dropped)
    src.forEach((_, i) => { if (!used.has(i)) cols.push([String(rows[0][i]).trim(), i]); });

    const headers = [...cols.map(c => c[0]), "Point Change", "Change %"];
    const iDate = headers.indexOf("Date");
    const iClose = headers.indexOf("Close");
    const iP = headers.length - 2, iC = headers.length - 1;

    const fixNum = v => {                              // "-.44" -> "-0.44"
        v = String(v ?? "").trim();
        return /^-?\.\d+$/.test(v) ? v.replace(".", "0.") : v;
    };

    const body = rows.slice(1).map(r => [
        ...cols.map(([, i]) => String(r[i] ?? "").trim()),
        iPt !== -1 ? fixNum(r[iPt]) : "",
        iPct !== -1 ? fixNum(r[iPct]) : ""
    ]);

    // chronological order so previous close is correct
    const dk = s => {
        const value = String(s).trim();

        let m = value.match(/^(\d{2})-(\d{2})-(\d{4})(?:[T\s].*)?$/);
        if (m) return +(m[3] + m[2] + m[1]);

        m = value.match(/^(\d{4})-(\d{2})-(\d{2})(?:[T\s].*)?$/);
        return m ? +(m[1] + m[2] + m[3]) : NaN;
    };
    const order = body.map((_, i) => i);
    if (iDate !== -1) order.sort((a, b) => dk(body[a][iDate]) - dk(body[b][iDate]) || a - b);

    let prev = null;
    for (const idx of order) {
        const row = body[idx];
        const close = Number(row[iClose]);
        if (Number.isFinite(close) && row[iClose] !== "") {
            if (prev !== null) {
                if (row[iP] === "") row[iP] = (close - prev).toFixed(2);
                if (row[iC] === "" && prev !== 0) row[iC] = (((close - prev) / prev) * 100).toFixed(2);
            }
            prev = close;
        }
    }
    if (minDate && iDate !== -1) {
        const mk = +minDate.replace(/-/g, "");
        return [headers, ...body.filter(r => dk(r[iDate]) >= mk)];
    }
    return [headers, ...body];
}


// ============================================================
// OUTPUT FORMAT / SQL / JSON
// ============================================================

function toggleFormat() {
    outFormat = outFormat === "sql" ? "json" : "sql";
    ["d", "h", "s"].forEach(refreshOut);
    refreshCommodityOutput();
}
const colName = h => String(h ?? "").trim().replace(/^\uFEFF/, "").toLowerCase().replace(/[^a-z0-9]+/g, "_").replace(/^_+|_+$/g, "");
const normName = x => String(x ?? "").toLowerCase().replace(/\s+/g, " ").trim();

function sqlValue(value) {
    const v = String(value ?? "").trim();
    if (v === "" || v === "-") return "NULL";
    const m = v.match(/^(\d{2})-(\d{2})-(\d{4})$/);
    if (m) return `'${m[3]}-${m[2]}-${m[1]}'`;
    if (/^-?\d+(\.\d+)?$/.test(v)) return v;
    return "'" + v.replace(/'/g, "''") + "'";
}
function quoteIdentifier(name) {
    return '"' + String(name).replace(/"/g, '""') + '"';
}
function toSQL(rows, table) {
    if (!Array.isArray(rows) || rows.length < 2) return "-- No data rows available.";
    const cols = rows[0].map(colName);
    if (cols.some(c => !c)) throw new Error("Empty or invalid column name.");
    if (new Set(cols).size !== cols.length) throw new Error("Duplicate column names found.");
    const t = String(table ?? "").trim();
    if (!/^[a-z_][a-z0-9_]*$/.test(t)) {
        throw new Error("Invalid table name. Use lowercase letters, digits and underscores.");
    }
    const values = rows.slice(1).map(row => {
        if (row.length !== rows[0].length) throw new Error("CSV row column count mismatch.");
        return "(" + row.map(sqlValue).join(", ") + ")";
    }).join(",\n");
    return `INSERT INTO ${quoteIdentifier(t)} (${cols.map(quoteIdentifier).join(", ")}) VALUES\n${values};`;
}
function toJSON(rows) {
    if (!rows || !rows.length) return [];
    const keys = rows[0].map(k => String(k ?? "").trim().replace(/^\uFEFF/, ""));
    return rows.slice(1).map(row => {
        const obj = {};
        keys.forEach((k, i) => {
            const v = String(row[i] ?? "").trim();
            obj[k] = v !== "" && Number.isFinite(Number(v)) ? Number(v) : v;
        });
        return obj;
    });
}
function stockTableFor(ticker) {
    let t = String(ticker).toLowerCase().replace(/[^a-z0-9]+/g, "_").replace(/^_+|_+$/g, "");
    if (!t || /^[0-9]/.test(t)) t = "stock_" + t;
    return t;
}
function tableFor(name) {
    const t = colName(name);
    return /^[0-9]/.test(t) ? "i_" + t : t;
}
function selectedNames() {
    return INDEX_LIST.filter(n => sel.has(normName(n)));
}


// Historical indices are selected only through the checkbox list.
function historyIndexNames() {
    return selectedNames().map(n => n.toUpperCase());
}
function onlySelected(rows) {
    if (!rows?.length) return [];
    const i = rows[0].findIndex(h => colName(h) === "index_name");
    if (i < 0) return rows;
    return [rows[0], ...rows.slice(1).filter(r => sel.has(normName(r[i])))];
}
function outText(p) {
    let rows = DATA[p];
    if (!rows) return "";
    if (p === "d" && document.getElementById("dOnly").checked) {
        rows = onlySelected(rows);
        if (rows.length < 2) return "-- None of the selected indices were found.";
    }
    if (p === "h") {
        const valid = Object.entries(rows).filter(([, data]) => data && data.length > 1);
        if (outFormat === "json") {
            return JSON.stringify(valid.flatMap(([name, data]) =>
                toJSON(data).map(row => ({ ticker: name, ...row }))
            ), null, 2);
        }
        const first = valid[0]?.[1];
        if (!first) return "-- No data rows available.";
        const combined = [
            ["ticker", ...first[0]],
            ...valid.flatMap(([name, data]) => data.slice(1).map(row => [name, ...row]))
        ];
        return toSQL(combined, document.getElementById("hTbl").value);
    }
    if (p === "s") {
        return Object.entries(rows).map(([name, data]) => {
            if (!data || data.length < 2) return "";
            if (outFormat === "json") return JSON.stringify({ [name]: toJSON(data).map(o => ({ exchange: SEXCH, ...o })) }, null, 2);
            const withTicker = [
                ["ticker", "exchange", ...data[0]],
                ...data.slice(1).map(r => [name, SEXCH, ...r])
            ];
            return toSQL(withTicker, document.getElementById("sTbl").value);
        }).filter(Boolean).join("\n\n");
    }
    if (outFormat === "json") return JSON.stringify(toJSON(rows), null, 2);
    const table = document.getElementById("dTbl").value.trim() || OUTNAME.d;
    return toSQL(rows, table);
}
function refreshOut(p) {
    const box = document.getElementById(p + "OutBox");
    if (!box) return;
    box.style.display = DATA[p] ? "block" : "none";
    const title = document.getElementById(p + "OutTitle");
    if (title) title.textContent = outFormat === "sql" ? "SQL" : "JSON";
    for (const id of ["dTblWrap", "hTblWrap", "sTblWrap"]) {
        const tableWrap = document.getElementById(id);
        if (tableWrap) tableWrap.style.display = outFormat === "sql" ? "inline" : "none";
    }
    const output = document.getElementById(p + "Out");
    if (output) {
        try { output.value = outText(p); }
        catch (e) { output.value = "-- Generation error: " + e.message; }
    }
    document.getElementById("fmtBtn").textContent = "Output: " + outFormat.toUpperCase() + " ⇄";
}
async function copyText(text) {
    try {
        await navigator.clipboard.writeText(text);
    } catch (e) {
        window.prompt("Copy the text below:", text);
    }
}
function copyOut(p) { return copyText(document.getElementById(p + "Out").value); }
function downloadBlob(content, filename, type) {
    const blob = new Blob([content], { type });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url; a.download = filename;
    document.body.appendChild(a); a.click(); a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
}
function downloadOut(p) {
    const text = document.getElementById(p + "Out").value;
    const ext = outFormat === "sql" ? "sql" : "json";
    let name = p === "d" ? "ind_close_all" : p === "h" ? "indices_history" : "stocks_history";
    const data = DATA[p];
    if (p === "h" && data && Object.keys(data).length === 1) name = tableFor(Object.keys(data)[0]);
    if (p === "s" && data && Object.keys(data).length === 1) name = stockTableFor(Object.keys(data)[0]);
    downloadBlob(text, name + "." + ext, ext === "sql" ? "text/plain;charset=utf-8" : "application/json");
}


// ============================================================
// CSV / HTML TABLE UTILITIES
// ============================================================

function parseCSV(text) {
    text = String(text ?? "").replace(/^\uFEFF/, "");
    const rows = []; let row = [], field = "", quoted = false;
    for (let i = 0; i < text.length; i++) {
        const c = text[i];
        if (quoted) {
            if (c === '"' && text[i + 1] === '"') { field += '"'; i++; }
            else if (c === '"') quoted = false;
            else field += c;
        } else if (c === '"') quoted = true;
        else if (c === ",") { row.push(field); field = ""; }
        else if (c === "\n" || c === "\r") {
            if (c === "\r" && text[i + 1] === "\n") i++;
            row.push(field); field = "";
            if (row.some(x => x.trim() !== "")) rows.push(row);
            row = [];
        } else field += c;
    }
    row.push(field);
    if (row.some(x => x.trim() !== "")) rows.push(row);
    return rows;
}
const esc = s => String(s ?? "").replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
function tableHTML(rows) {
    if (!rows?.length) return "";

    return "<table><thead><tr>" +
        rows[0].map(c => `<th>${esc(c)}</th>`).join("") +
        "</tr></thead><tbody>" +
        rows.slice(1).map(r =>
            "<tr>" +
            rows[0].map((_, i) => `<td>${esc(r[i] ?? "")}</td>`).join("") +
            "</tr>"
        ).join("") +
        "</tbody></table>";
}


// ============================================================
// DATE / WORKDAY UTILITIES
// ============================================================

const pad = n => String(n).padStart(2, "0");
const fmtDMY = d => pad(d.getDate()) + "/" + pad(d.getMonth() + 1) + "/" + d.getFullYear();
const key = d => d.getFullYear() * 10000 + (d.getMonth() + 1) * 100 + d.getDate();
const isoDate = d => d.getFullYear() + "-" + pad(d.getMonth() + 1) + "-" + pad(d.getDate());
function parseDMY(s) {
    const m = String(s ?? "").trim().match(/^(\d{1,2})\/(\d{1,2})\/(\d{4})$/);
    if (!m) return null;
    const day = +m[1], month = +m[2], year = +m[3];
    const d = new Date(year, month - 1, day);
    return d.getFullYear() === year && d.getMonth() === month - 1 && d.getDate() === day ? d : null;
}
function workday(start, days, holidays) {
    let left = Math.abs(days), step = days >= 0 ? 1 : -1;
    const cur = new Date(start);
    while (left > 0) {
        cur.setDate(cur.getDate() + step);
        const wd = cur.getDay();
        if (wd !== 0 && wd !== 6 && !holidays.has(key(cur))) left--;
    }
    return cur;
}
const textDate = d => pad(d.getDate()) + pad(d.getMonth() + 1) + d.getFullYear();
function holidaySet() {
    const hs = new Set();
    for (const line of document.getElementById("hol").value.split(/[\n,]+/)) {
        const d = parseDMY(line); if (d) hs.add(key(d));
    }
    return hs;
}
function run() {
    const out = document.getElementById("out");
    const input = document.getElementById("start").value.trim();
    const start = input ? parseDMY(input) : new Date();
    if (!start) { out.textContent = "Invalid start date. Use a valid dd/mm/yyyy date."; return; }
    const daysRaw = document.getElementById("days").value;
    const days = daysRaw === "" ? 0 : Number(daysRaw);
    if (!Number.isInteger(days) || Math.abs(days) > 10000) { out.textContent = "Enter a whole number of days between -10000 and 10000."; return; }
    const result = workday(start, days, holidaySet());
    const url = document.getElementById("tpl").value.replace("{date}", textDate(result));
    window._dailyUrl = url;
    out.innerHTML = `<b>Start:</b> ${fmtDMY(start)}<br><b>Workday:</b> ${fmtDMY(result)}<br><b>Text date:</b> ${textDate(result)}<br><b>URL:</b> <a href="${esc(url)}" target="_blank" rel="noopener">${esc(url)}</a>`;
    loadCsv(url);
}

// ============================================================
// DAILY CSV FETCH / CACHE
// ============================================================

function showCSV(text) {
    const rows = parseCSV(text), wrap = document.getElementById("csvwrap"), st = document.getElementById("status");
    if (rows.length < 2) {
        DATA.d = null; wrap.innerHTML = ""; wrap.style.display = "none"; refreshOut("d");
        st.className = "status err"; st.textContent = "CSV has no data rows.";
        return false;
    }
    wrap.innerHTML = tableHTML(rows); wrap.style.display = "block";
    DATA.d = rows; refreshOut("d");
    return rows.length - 1;
}
async function fetchText(url) {
    const r = await fetch(url);
    if (!r.ok) throw new Error("HTTP " + r.status);
    return await r.text();
}

async function cacheDailyCsv(url, text) {
    // /csv already saves server-fetched files. This also persists direct/CORS fallback results.
    try {
        const response = await fetch("/cache-daily", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ url, text })
        });
        if (!response.ok) {
            const message = await response.text();
            console.warn("NSE daily cache save failed:", message);
        }
    } catch (error) {
        console.warn("NSE daily cache endpoint unavailable:", error);
    }
}
async function loadCsv(url) {
    const st = document.getElementById("status"), fb = document.getElementById("fallback");
    document.getElementById("csvwrap").style.display = "none";
    DATA.d = null; refreshOut("d"); fb.style.display = "none";
    st.className = "status"; st.textContent = "Fetching CSV...";
    const attempts = ["/csv?url=" + encodeURIComponent(url), url, "https://api.allorigins.win/raw?url=" + encodeURIComponent(url)];
    const errors = [];
    for (const u of attempts) {
        try {
            const text = await fetchText(u);
            if (text.trim().startsWith("<")) throw new Error("Response is HTML, not CSV.");
            const count = showCSV(text);
            if (count === false) throw new Error("CSV contains no records.");
            await cacheDailyCsv(url, text);
            st.className = "status"; st.textContent = "Loaded " + count + " rows."; return;
        } catch (e) { errors.push(e.message); }
    }
    st.className = "status err";
    st.textContent = "Could not load the CSV. Check server.py, the date, or network access.";
    fb.style.display = "block";
}
document.getElementById("file").addEventListener("change", e => {
    const f = e.target.files?.[0]; if (!f) return;
    const reader = new FileReader();
    reader.onload = () => {
        const n = showCSV(reader.result);
        const st = document.getElementById("status");
        if (n !== false) {
            st.className = "status";
            st.textContent = `Loaded ${n} rows from ${f.name}`;
            const match = f.name.match(/^ind_close_all_(\d{8})\.csv$/i);
            if (match) {
                const url = "https://archives.nseindia.com/content/indices/" + f.name;
                cacheDailyCsv(url, reader.result);
            }
        }
    };
    reader.onerror = () => { const st = document.getElementById("status"); st.className = "status err"; st.textContent = "Could not read the selected file."; };
    reader.readAsText(f);
});

// HISTORICAL INDEX DATA

// ============================================================
// INDEX HISTORY
// ============================================================

let INDEX_LIST = [
    "NIFTY 50", "NIFTY NEXT 50", "NIFTY 100", "NIFTY 200", "NIFTY 500",
    "NIFTY MIDCAP 50", "NIFTY MIDCAP 100", "NIFTY MIDCAP 150",
    "NIFTY SMALLCAP 50", "NIFTY SMALLCAP 100", "NIFTY SMALLCAP 250",
    "NIFTY BANK", "NIFTY PRIVATE BANK", "NIFTY PSU BANK", "NIFTY FINANCIAL SERVICES",
    "NIFTY AUTO", "NIFTY FMCG", "NIFTY IT", "NIFTY MEDIA", "NIFTY METAL", "NIFTY PHARMA",
    "NIFTY HEALTHCARE INDEX", "NIFTY CONSUMER DURABLES", "NIFTY OIL & GAS", "NIFTY REALTY",
    "NIFTY ENERGY", "NIFTY INFRASTRUCTURE", "NIFTY COMMODITIES", "NIFTY CPSE", "NIFTY PSE",
    "NIFTY MNC", "NIFTY SERVICES SECTOR"
];
const sel = new Set([normName("NIFTY 50")]), HDATA = {};
let hView = null;
const hStatus = (msg, isErr = false) => { const e = document.getElementById("hStatus"); e.className = "status" + (isErr ? " err" : ""); e.textContent = msg; };
function updateCount() {
    const f = normName(document.getElementById("idxFilter").value);
    const shown = INDEX_LIST.filter(n => !f || normName(n).includes(f)).length;
    document.getElementById("idxCount").textContent = `(${shown} shown; ${selectedNames().length} selected)`;
}
function renderIndexList() {
    const f = normName(document.getElementById("idxFilter").value);
    const shown = INDEX_LIST.filter(n => !f || normName(n).includes(f));
    document.getElementById("idxList").innerHTML = shown.map(n =>
        `<label><input type="checkbox" ${sel.has(normName(n)) ? "checked" : ""} onchange="toggleIndex('${esc(n).replace(/'/g, "&#39;")}',this.checked)">${esc(n)}</label>`
    ).join("") || "<i>No match</i>";
    updateCount();
}
function toggleIndex(n, on) { if (on) sel.add(normName(n)); else sel.delete(normName(n)); renderIndexList(); refreshOut("d"); }
function pickAll(on) {
    const f = normName(document.getElementById("idxFilter").value);
    INDEX_LIST.filter(n => !f || normName(n).includes(f)).forEach(n => on ? sel.add(normName(n)) : sel.delete(normName(n)));
    renderIndexList(); refreshOut("d");
}
function rowsToCSV(rows) {
    const q = c => { const s = String(c ?? ""); return /[",\r\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s; };
    return rows.map(r => r.map(q).join(",")).join("\r\n") + "\r\n";
}
function dropTimestampCols(rows) {
    if (!rows.length) return rows;
    const keep = rows[0].map(h => !/timestamp/i.test(h) || colName(h) === "date");
    return rows.map(r => r.filter((_, i) => keep[i]));
}
function clearH() { Object.keys(HDATA).forEach(k => delete HDATA[k]); }
function finishH(msg, isErr = false) {
    const names = Object.keys(HDATA);
    DATA.h = names.length ? HDATA : null;
    if (!names.includes(hView)) hView = names[0] || null;
    document.getElementById("hViewSel").innerHTML = names.map(n => `<option value="${esc(n)}" ${n === hView ? "selected" : ""}>${esc(n)}</option>`).join("");
    document.getElementById("hTools").style.display = names.length ? "block" : "none";
    renderHTable(); refreshOut("h"); hStatus(msg, isErr);
}
function renderHTable() {
    const w = document.getElementById("hWrap");
    if (!hView || !HDATA[hView]) { w.style.display = "none"; return; }
    w.innerHTML = tableHTML(HDATA[hView]); w.style.display = "block";
}
const hCSV = () => hView && HDATA[hView] ? rowsToCSV(HDATA[hView]) : "";
function hDownloadCSV() { if (hView && HDATA[hView]) downloadBlob(hCSV(), tableFor(hView) + "_history.csv", "text/csv;charset=utf-8"); }
function chosenDay() {
    const v = document.getElementById("hDay").value; if (!v) return null;
    const [y, m, d] = v.split("-").map(Number);
    const date = new Date(y, m - 1, d);
    return date.getFullYear() === y && date.getMonth() === m - 1 && date.getDate() === d ? date : null;
}
async function dailyRowsFor(maxBack = 0) {
    let d = chosenDay(); if (!d) throw new Error("Choose a valid daily file date.");
    const first = new Date(d), hs = holidaySet();
    for (let i = 0; i <= maxBack; i++) {
        const url = document.getElementById("tpl").value.replace("{date}", textDate(d));
        for (const u of ["/csv?url=" + encodeURIComponent(url), url]) {
            try {
                const text = await fetchText(u);
                if (text.trim().startsWith("<")) continue;
                const rows = parseCSV(text);
                if (rows.length > 1) {
                    await cacheDailyCsv(url, text);
                    window._dailyDayUsed = new Date(d);
                    return rows;
                }
            } catch (e) { }
        }
        d = workday(d, -1, hs);
    }
    throw new Error("No daily CSV found for " + fmtDMY(first) + " or the previous " + maxBack + " working days.");
}
async function loadIndexNames() {
    try {
        const rows = await dailyRowsFor(7);
        const c = rows[0].findIndex(h => colName(h) === "index_name");
        if (c < 0) throw new Error("No Index Name column in daily CSV.");
        INDEX_LIST = [...new Set(rows.slice(1).map(r => (r[c] || "").trim()).filter(Boolean))];
        renderIndexList();
        hStatus(`Loaded ${INDEX_LIST.length} index names from ${fmtDMY(window._dailyDayUsed)}.`);
    } catch (e) { hStatus(e.message, true); }
}
const shiftISO = (iso, days) => {
    const [y, m, d] = iso.split("-").map(Number);
    const x = new Date(y, m - 1, d + days);
    return x.getFullYear() + "-" + pad(x.getMonth() + 1) + "-" + pad(x.getDate());
};
async function loadHistory() {
    const names = historyIndexNames();

    const f = document.getElementById("hFrom").value;
    const t = document.getElementById("hTo").value;
    const interval = document.getElementById("hInterval").value;

    if (!names.length) {
        return hStatus("Select at least one index.", true);
    }

    if (!f || !t) {
        return hStatus("Choose both dates.", true);
    }

    if (t < f) {
        return hStatus("To date must not be before From date.", true);
    }

    clearH();
    finishH("Starting downloads...");

    const failed = [];
    const warnings = [];
    const fetchFrom = shiftISO(f, -10);

    updateDownloadProgress("h", 0, names.length, "Preparing downloads...");

    for (let i = 0; i < names.length; i++) {
        const n = names[i];

        hStatus(`Downloading ${i + 1}/${names.length}: ${n} (${interval})...`);

        try {
            const url = "/history?index=" + encodeURIComponent(n.toUpperCase())
                + "&from=" + encodeURIComponent(fetchFrom.split("-").reverse().join("-"))
                + "&to=" + encodeURIComponent(t.split("-").reverse().join("-"))
                + "&interval=" + encodeURIComponent(interval);

            const response = await fetch(url);

            if (!response.ok) {
                throw new Error("HTTP " + response.status + ": " + await errText(response));
            }

            const warning = response.headers.get("X-Valuation-Warning");

            if (warning) {
                warnings.push(n + ": " + warning);
            }

            const rows = addChangeColumns(
                dropTimestampCols(parseCSV(await response.text())),
                f
            );

            if (rows.length < 2) {
                throw new Error("No data returned");
            }

            HDATA[n] = rows;

            finishH(`Downloaded ${Object.keys(HDATA).length}/${names.length}...`);

        } catch (e) {
            failed.push(n + ": " + e.message);
        }

        // Update after every index, successful or failed.
        updateDownloadProgress(
            "h",
            i + 1,
            names.length,
            i + 1 < names.length ? "Preparing next index..." : "Finishing..."
        );
    }

    const ok = Object.keys(HDATA).length;

    finishH(
        `Loaded ${ok} of ${names.length} indices.` +
        (failed.length ? " Failed: " + failed.join("; ") : "") +
        (warnings.length ? " Warnings: " + warnings.join("; ") : ""),
        ok === 0
    );

    updateDownloadProgress("h", names.length, names.length, "Completed");
}
const findIndexRow = (rows, name) => {
    const i = rows[0].findIndex(h => colName(h) === "index_name");
    if (i < 0) return null;
    return rows.slice(1).find(r => normName(r[i]) === normName(name));
};
async function loadTodayOnly() {
    const names = historyIndexNames();

    if (!names.length) {
        return hStatus("Select at least one index.", true);
    }

    const interval = document.getElementById("hInterval").value;

    clearH();
    finishH("Starting today's downloads...");

    const failed = [];
    const missing = [];

    updateDownloadProgress("h", 0, names.length, "Preparing downloads...");

    // Daily data comes from the NSE daily CSV.
    if (interval === "1d") {
        let rows;

        try {
            rows = await dailyRowsFor();
        } catch (e) {
            hStatus(e.message, true);
            updateDownloadProgress("h", 0, names.length, "Failed");
            return;
        }

        let date = "";

        for (let i = 0; i < names.length; i++) {
            const n = names[i];

            try {
                const hit = findIndexRow(rows, n);

                if (!hit) {
                    missing.push(n);
                } else {
                    const standardized = addChangeColumns([rows[0], hit]);

                    date = standardized[1][0];
                    HDATA[n] = standardized;
                }
            } catch (e) {
                failed.push(n + ": " + e.message);
            }

            updateDownloadProgress(
                "h",
                i + 1,
                names.length,
                i + 1 < names.length ? "Processing next index..." : "Finishing..."
            );
        }

        const count = Object.keys(HDATA).length;

        finishH(
            `Loaded ${date || ""} for ${count}/${names.length} indices.` +
            (missing.length ? " Missing: " + missing.join(", ") : "") +
            (failed.length ? " Failed: " + failed.join("; ") : ""),
            count === 0
        );

        updateDownloadProgress("h", names.length, names.length, "Completed");
        return;
    }

    // Intraday data.
    const today = isoDate(new Date());

    for (let i = 0; i < names.length; i++) {
        const n = names[i];

        hStatus(
            `Downloading ${i + 1}/${names.length}: ${n} (${interval} minutes)...`
        );

        try {
            const url = "/history?index=" + encodeURIComponent(n)
                + "&from=" + encodeURIComponent(today.split("-").reverse().join("-"))
                + "&to=" + encodeURIComponent(today.split("-").reverse().join("-"))
                + "&interval=" + encodeURIComponent(interval);

            const response = await fetch(url);

            if (!response.ok) {
                throw new Error(
                    (await response.text()).slice(0, 200) || "HTTP " + response.status
                );
            }

            const rows = dropTimestampCols(
                parseCSV(await response.text())
            );

            if (rows.length < 2) {
                throw new Error("No data returned");
            }

            HDATA[n] = rows;

            finishH(`Downloaded ${Object.keys(HDATA).length}/${names.length}...`);

        } catch (e) {
            failed.push(n + ": " + e.message);
        }

        // Always advance, even when the download fails.
        updateDownloadProgress(
            "h",
            i + 1,
            names.length,
            i + 1 < names.length ? "Preparing next index..." : "Finishing..."
        );
    }

    const count = Object.keys(HDATA).length;

    finishH(
        `Loaded today's data for ${count}/${names.length} indices.` +
        (failed.length ? " Failed: " + failed.join("; ") : ""),
        count === 0
    );

    updateDownloadProgress("h", names.length, names.length, "Completed");
}

const DAILY_TO_HIST = {
    date: ["index_date", "date"],
    open: ["open_index_value", "open"],
    high: ["high_index_value", "high"],
    low: ["low_index_value", "low"],
    close: ["closing_index_value", "close"],
    shares_traded: ["volume", "shares_traded"],
    turnover_rs_cr: ["turnover_rs_cr", "turnover"],
    point_change: ["points_change", "point_change"],
    change: ["change", "change_percent", "change_percentage"],
    change_percent: ["change", "change_percent", "change_percentage"],
    p_e: ["p_e"],
    p_b: ["p_b"],
    div_yield: ["div_yield"]
};
async function appendToday() {
    const names = Object.keys(HDATA);

    if (!names.length) {
        return hStatus("Download history first.", true);
    }

    let rows;

    try {
        rows = await dailyRowsFor();
    } catch (e) {
        return hStatus(e.message, true);
    }

    const dailyHeaders = rows[0].map(colName);
    const added = [];
    const had = [];
    const missing = [];

    let date = "";

    for (const n of names) {
        const hit = findIndexRow(rows, n);

        if (!hit) {
            missing.push(n);
            continue;
        }

        const headers = HDATA[n][0];
        const normalizedHeaders = headers.map(colName);

        const values = normalizedHeaders.map(c => {
            const candidates = DAILY_TO_HIST[c] || [c];

            for (const candidate of candidates) {
                const i = dailyHeaders.indexOf(candidate);

                if (i >= 0) {
                    return (hit[i] ?? "").trim();
                }
            }

            return "";
        });

        const dateIndex = normalizedHeaders.indexOf("date");
        date = dateIndex >= 0 ? values[dateIndex] : "";

        if (
            dateIndex >= 0 &&
            HDATA[n].slice(1).some(r =>
                (r[dateIndex] || "").trim() === date
            )
        ) {
            had.push(n);
            continue;
        }

        HDATA[n].push(values);
        added.push(n);
    }

    finishH(
        `Appended ${date || "selected date"} to ${added.length} indices.` +
        ` Already present: ${had.length}.` +
        (missing.length ? " Missing: " + missing.join(", ") : "")
    );
}

// DHAN STOCK DATA

// ============================================================
// DATABASE UPLOAD
// ============================================================

function cellValue(v) {
    v = String(v ?? "").trim();
    if (v === "" || v === "-") return null;
    const m = v.match(/^(\d{2})-(\d{2})-(\d{4})$/);
    if (m) return `${m[3]}-${m[2]}-${m[1]}`;
    if (/^-?(\d+\.?\d*|\.\d+)$/.test(v)) return Number(v);   // also accepts "-.44"
    return v;
}

function uploadPayload(p) {
    const source = DATA[p];
    if (!source) return [];

    const jobs = [];

    if (p === "d") {
        const rows = document.getElementById("dOnly").checked
            ? onlySelected(source)
            : source;

        if (rows.length < 2) return [];

        jobs.push({
            kind: "daily_indices",
            exchange: "NSE",
            timeframe: "1d",
            columns: rows[0],
            rows: rows.slice(1).map(r => r.map(cellValue))
        });

    } else {
        for (const [name, data] of Object.entries(source)) {
            if (!data || data.length < 2) continue;

            const ticker = String(name).trim().toUpperCase();

            jobs.push({
                kind: p === "h" ? "index" : "stock",
                ticker: ticker,
                exchange: p === "h" ? "NSE" : SEXCH,
                timeframe: p === "h"
                    ? (document.getElementById("hInterval").value === "1d"
                        ? "1d"
                        : document.getElementById("hInterval").value + "m")
                    : (document.getElementById("sInterval").value === "1d"
                        ? "1d"
                        : document.getElementById("sInterval").value + "m"),
                columns: data[0],
                rows: data.slice(1).map(r => r.map(cellValue))
            });
        }
    }

    console.log("UPLOAD JOBS:", jobs);
    return jobs;
}

async function uploadDB(p) {
    const st = document.getElementById(p === "d" ? "status" : p + "Status");
    const jobs = uploadPayload(p);
    console.log("Upload jobs:", JSON.stringify(jobs, null, 2));
    if (!jobs.length) { st.className = "status err"; st.textContent = "Nothing to upload."; return; }
    const total = jobs.reduce((a, j) => a + j.rows.length, 0);
    if (!confirm(`Upload ${total} rows into ${jobs.length} table(s)?`)) return;
    st.className = "status"; st.textContent = "Uploading...";
    try {
        const r = await fetch("/upload", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ jobs })
        });
        st.className = "status" + (r.ok ? "" : " err");
        st.textContent = await r.text();
    } catch (e) {
        st.className = "status err"; st.textContent = "Upload failed: " + e.message;
    }
}


// ============================================================
// STOCK HISTORY
// ============================================================

const SDATA = {}; let sView = null; let SEXCH = "NSE";
const sStatus = (msg, isErr = false) => { const e = document.getElementById("sStatus"); e.className = "status" + (isErr ? " err" : ""); e.textContent = msg; };

function updateDownloadProgress(prefix, completed, total, current = "") {
    const wrap = document.getElementById(prefix + "ProgressWrap");
    const progress = document.getElementById(prefix + "Progress");
    const text = document.getElementById(prefix + "ProgressText");
    const pct = document.getElementById(prefix + "ProgressPct");

    const percentage = total > 0
        ? Math.round((completed / total) * 100)
        : 0;

    wrap.hidden = false;

    progress.max = 100;
    progress.value = percentage;

    text.textContent = current
        ? `${completed}/${total} completed — ${current}`
        : `${completed}/${total} completed`;

    pct.textContent = percentage + "%";
}

function renderSTable() {
    const w = document.getElementById("sWrap");
    if (!sView || !SDATA[sView]) { w.style.display = "none"; return; }
    w.innerHTML = tableHTML(SDATA[sView]); w.style.display = "block";
}
const sCSV = () => sView && SDATA[sView] ? rowsToCSV(SDATA[sView]) : "";
function sDownloadCSV() { if (sView && SDATA[sView]) downloadBlob(sCSV(), stockTableFor(sView) + "_history.csv", "text/csv;charset=utf-8"); }
function finishS(msg, isErr = false) {
    const names = Object.keys(SDATA); DATA.s = names.length ? SDATA : null;
    if (!names.includes(sView)) sView = names[0] || null;
    document.getElementById("sViewSel").innerHTML = names.map(n => `<option value="${esc(n)}" ${n === sView ? "selected" : ""}>${esc(n)}</option>`).join("");
    document.getElementById("sTools").style.display = names.length ? "block" : "none";
    renderSTable(); refreshOut("s"); sStatus(msg, isErr);
}

// Turns an error response (plain text or an HTML error page) into a short readable message.
async function errText(response) {
    const raw = await response.text();
    const text = raw
        .replace(/<head[\s\S]*?<\/head>/gi, " ")
        .replace(/<style[\s\S]*?<\/style>/gi, " ")
        .replace(/<[^>]+>/g, " ")
        .replace(/\s+/g, " ")
        .trim();
    return (text || "no details returned").slice(0, 300);
}

// Shared helper: parse the ticker box into a unique, upper-case list.
// A trailing .NS or .BO is removed; the Exchange dropdown decides NSE or BSE.
function stockTickers() {
    return [
        ...new Set(
            document.getElementById("sTickers").value
                .split(",")
                .map(x => x.trim().toUpperCase().replace(/\.(NS|BO)$/, ""))
                .filter(Boolean)
        )
    ];
}

// Shared helper: download a date range for every ticker.
// todayMode = true calls /stock-today (today's candle built from 1-minute data).
// The exchange (NSE/BSE) is kept in SEXCH and added as a column to SQL, JSON and uploads.
async function downloadStocks(tickers, from, to, interval, label, todayMode = false) {
    Object.keys(SDATA).forEach(k => delete SDATA[k]);

    const exchange = document.getElementById("sExchange").value;
    SEXCH = exchange;

    const failed = [];

    finishS("Starting " + label + " download...");

    for (let i = 0; i < tickers.length; i++) {
        const ticker = tickers[i];

        // Reset byte progress for this stock.
        updateDownloadProgress("s", 0, 1, "Preparing " + ticker + "...");

        sStatus(`Downloading ${label}: ${ticker} (${exchange})...`);

        try {
            const url = todayMode
                ? "/stock-today?ticker=" + encodeURIComponent(ticker) +
                "&exchange=" + encodeURIComponent(exchange) +
                "&interval=" + encodeURIComponent(interval)

                : "/stock-history?ticker=" + encodeURIComponent(ticker) +
                "&from=" + encodeURIComponent(from) +
                "&to=" + encodeURIComponent(to) +
                "&interval=" + encodeURIComponent(interval) +
                "&exchange=" + encodeURIComponent(exchange);

            const response = await fetch(url);

            if (!response.ok) {
                throw new Error(
                    "HTTP " + response.status + ": " + await errText(response)
                );
            }

            // Read the response while tracking actual downloaded bytes.
            const csvText = await readResponseWithProgress(
                response,
                "s",
                ticker
            );

            const rows = parseCSV(csvText);

            if (rows.length < 2) {
                throw new Error("No data returned.");
            }

            SDATA[ticker] = rows;

        } catch (e) {
            failed.push(ticker + ": " + e.message);
        }
    }

    const loaded = Object.keys(SDATA).length;

    finishS(
        `Loaded ${label} for ${loaded}/${tickers.length} stocks (${exchange}).` +
        (failed.length ? " Failed: " + failed.join("; ") : ""),
        loaded === 0
    );
}

async function loadStockHistory() {
    const tickers = stockTickers();
    const from = document.getElementById("sFrom").value;
    const to = document.getElementById("sTo").value;
    const interval = document.getElementById("sInterval").value;

    if (!tickers.length) return sStatus("Enter at least one ticker.", true);
    if (!from || !to) return sStatus("Choose both dates.", true);
    if (to < from) return sStatus("To date must not be before From date.", true);

    await downloadStocks(tickers, from, to, interval, "history");
}

async function loadStockTodayOnly() {
    const tickers = stockTickers();

    if (!tickers.length) {
        return sStatus("Enter at least one ticker.", true);
    }

    const today = isoDate(new Date());
    const interval = document.getElementById("sInterval").value;

    await downloadStocks(tickers, today, today, interval, "today's data", true);
}



// =====================================================
// MCX COMMODITY FUTURES
// =====================================================

// ============================================================
// MCX COMMODITY FUTURES
// ============================================================

let COMMODITY_CONTRACTS = [];
let COMMODITY_ROWS = null;
let COMMODITY_SELECTED = null;

function commodityStatus(message, isError = false) {
    const el = document.getElementById("cStatus");
    el.className = "status" + (isError ? " err" : "");
    el.textContent = message;
}

async function loadCommodityContracts() {
    const search = document.getElementById("cSearch").value.trim();
    commodityStatus("Loading active MCX futures contracts...");
    try {
        const response = await fetch("/commodity-contracts?search=" + encodeURIComponent(search));
        if (!response.ok) throw new Error(await errText(response));
        COMMODITY_CONTRACTS = await response.json();
        const select = document.getElementById("cContract");
        select.innerHTML = COMMODITY_CONTRACTS.map(c => {
            const label = `${c.name} | ${c.symbol} | Expiry: ${c.expiry || "N/A"} | ID: ${c.security_id}`;
            return `<option value="${esc(c.security_id)}">${esc(label)}</option>`;
        }).join("");
        if (COMMODITY_CONTRACTS.length) {
            select.selectedIndex = 0;
            COMMODITY_SELECTED = COMMODITY_CONTRACTS[0];
            commodityStatus(`Loaded ${COMMODITY_CONTRACTS.length} active MCX futures contracts.`);
        } else {
            COMMODITY_SELECTED = null;
            commodityStatus("No active MCX futures matched the search.", true);
        }
    } catch (error) {
        commodityStatus("Contract lookup failed: " + error.message, true);
    }
}

function selectedCommodity() {
    const id = document.getElementById("cContract").value;
    return COMMODITY_CONTRACTS.find(c => c.security_id === id) || null;
}

function renderCommodityTable() {
    const wrap = document.getElementById("cWrap");
    if (!COMMODITY_ROWS || COMMODITY_ROWS.length < 2) {
        wrap.style.display = "none";
        return;
    }
    wrap.innerHTML = tableHTML(COMMODITY_ROWS);
    wrap.style.display = "block";
}

function commodityCsv() {
    return COMMODITY_ROWS ? rowsToCSV(COMMODITY_ROWS) : "";
}

function refreshCommodityOutput() {
    const box = document.getElementById("cOutBox");
    if (!box) return;
    box.style.display = COMMODITY_ROWS && COMMODITY_ROWS.length > 1 ? "block" : "none";
    document.getElementById("cOutTitle").textContent = outFormat === "sql" ? "SQL" : "JSON";
    document.getElementById("cTblWrap").style.display = outFormat === "sql" ? "inline" : "none";
    const rows = COMMODITY_ROWS || [];
    const contract = COMMODITY_SELECTED;
    if (!rows.length || !contract) {
        document.getElementById("cOut").value = "";
        return;
    }
    const headers = ["ticker", "exchange", "security_id", "expiry", ...rows[0]];
    const data = rows.slice(1).map(r => [
        contract.symbol, "MCX", contract.security_id, contract.expiry, ...r
    ]);
    const combined = [headers, ...data];
    try {
        document.getElementById("cOut").value = outFormat === "sql"
            ? toSQL(combined, document.getElementById("cTbl").value)
            : JSON.stringify(toJSON(combined), null, 2);
    } catch (error) {
        document.getElementById("cOut").value = "-- Generation error: " + error.message;
    }
}

async function downloadCommodity(todayOnly = false) {
    const contract = selectedCommodity();
    if (!contract) return commodityStatus("Select an MCX futures contract first.", true);

    const from = todayOnly ? isoDate(new Date()) : document.getElementById("cFrom").value;
    const to = todayOnly ? from : document.getElementById("cTo").value;
    const interval = document.getElementById("cInterval").value;
    if (!from || !to) return commodityStatus("Choose both dates.", true);
    if (to < from) return commodityStatus("To date must not be before From date.", true);

    COMMODITY_SELECTED = contract;
    COMMODITY_ROWS = null;
    document.getElementById("cOutBox").style.display = "none";
    document.getElementById("cWrap").style.display = "none";
    commodityStatus(`Downloading ${contract.symbol} (${contract.expiry}) from Dhan...`);

    const endpoint = todayOnly ? "/commodity-today" : "/commodity-history";
    const params = new URLSearchParams({
        symbol: contract.symbol,
        security_id: contract.security_id,
        interval
    });
    if (!todayOnly) {
        params.set("from", from);
        params.set("to", to);
    }
    try {
        const response = await fetch(endpoint + "?" + params.toString());
        if (!response.ok) throw new Error(await errText(response));
        const csv = await response.text();
        const rows = parseCSV(csv);
        if (rows.length < 2) throw new Error("No candle rows returned.");
        COMMODITY_ROWS = rows;
        renderCommodityTable();
        refreshCommodityOutput();
        commodityStatus(`Downloaded ${rows.length - 1} candles for ${contract.symbol} (${contract.expiry}).`);
    } catch (error) {
        commodityStatus("Commodity download failed: " + error.message, true);
    }
}

function downloadCommodityCSV() {
    if (COMMODITY_ROWS) {
        const contract = COMMODITY_SELECTED;
        downloadBlob(
            commodityCsv(),
            stockTableFor(contract?.symbol || "commodity") + "_history.csv",
            "text/csv;charset=utf-8"
        );
    }
}

async function uploadCommodityDB() {
    const contract = COMMODITY_SELECTED;
    if (!contract || !COMMODITY_ROWS || COMMODITY_ROWS.length < 2) {
        return commodityStatus("Download commodity data before uploading.", true);
    }
    const timeframe = document.getElementById("cInterval").value === "1d"
        ? "1d" : document.getElementById("cInterval").value + "m";
    const job = {
        kind: "commodity",
        ticker: contract.symbol,
        exchange: "MCX",
        timeframe,
        provider_symbol: contract.security_id,
        instrument_name: contract.name,
        columns: COMMODITY_ROWS[0],
        rows: COMMODITY_ROWS.slice(1).map(r => r.map(cellValue))
    };
    if (!confirm(`Upload ${job.rows.length} ${timeframe} candles for ${contract.symbol} to PostgreSQL?`)) return;
    commodityStatus("Uploading commodity candles to PostgreSQL...");
    try {
        const response = await fetch("/upload", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ jobs: [job] })
        });
        const message = await response.text();
        commodityStatus(message, !response.ok);
    } catch (error) {
        commodityStatus("Upload failed: " + error.message, true);
    }
}

(function init() {
    const today = new Date();
    let d = new Date(today);
    while (d.getDay() === 0 || d.getDay() === 6) d.setDate(d.getDate() - 1);
    document.getElementById("hDay").value = isoDate(d);

    // Default stock range: last 5 years up to today (EMA 200 needs a long history).
    const from = new Date(today);
    from.setFullYear(from.getFullYear() - 5);
    document.getElementById("sTo").value = isoDate(today);
    document.getElementById("sFrom").value = isoDate(from);

    renderIndexList();
    const commodityFrom = new Date(today);
    commodityFrom.setFullYear(commodityFrom.getFullYear() - 1);
    document.getElementById("cTo").value = isoDate(today);
    document.getElementById("cFrom").value = isoDate(commodityFrom);
    refreshOut("d"); refreshOut("h"); refreshOut("s");
    refreshCommodityOutput();
})();
