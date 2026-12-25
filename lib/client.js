/**
 * dsh-plugin-ssh — client half: settings page + right-sidebar GPU panel.
 *
 * Four contributions, all through the slots service:
 *
 * 1. `settings.section` — the SSH GPU 服务器 settings page: scalar config plus
 *    a full server-list editor (add / edit / remove / probe / write credential).
 * 2. `sidebar.right.pane.tab` (+ `.title`) — the live GPU panel: per-server
 *    occupancy, per-GPU rows with their compute processes, and each server's
 *    usage notes.
 * 3. `sidebar.panellist` + `main` — the always-visible left-rail doorway that
 *    opens the same panel as a full page.
 * 4. `conversation.session.header.actions` — the header button that opens the
 *    right-sidebar tab.
 *
 * Transport is a plain fetch to this plugin's own fenced host route
 * (`/ssh/<endpoint>`, the Connection RPC envelope). `document.baseURI` anchoring
 * keeps reverse-proxy prefixes working.
 *
 * Hand-authored, no bundler: the wrapper is the same `window.__ModuleLoader__`
 * shape the shipped client plugins use, `react` and nothing else is required,
 * and every control is a plain HTML element styled with `--dsw-*` theme tokens.
 */
window.__ModuleLoader__.load({
  id: "dsh-plugin-ssh",
  factory: (require) => {
    const module = { exports: {} };
    const exports = module.exports;
    Object.defineProperty(exports, Symbol.toStringTag, { value: "Module" });

    const React = require("react");
    const h = React.createElement;

    /** Short label for a non-default route mode, shown on the server card. */
    const ROUTE_LABELS = { direct: "直连", jump: "经跳板", socks5: "经 SOCKS5", command: "自定义路由" };
    const routeLabel = (route) => ROUTE_LABELS[String(route)] ?? String(route);

    /*
     * The right-sidebar seat wraps a tab body in `height:100%; overflow:hidden`
     * (ui-sidebar-right `.tabBody`), and it adds no padding of its own: a body
     * that grows past the pane is clipped with no scrollbar and no reach. So the
     * panel owns both: a fixed head row (tabs + controls) and one scrolling
     * body with real padding. The scrollbar is styled because macOS overlay
     * scrollbars stay invisible until scrolled, which reads as "cannot scroll".
     */
    const PANEL_CSS = `
.ssh-panel-scroll, .ssh-panel-hscroll {
  scrollbar-width: thin;
  scrollbar-color: var(--dsw-alias-border-l2) transparent;
}
.ssh-panel-scroll::-webkit-scrollbar { width: 10px; height: 10px; }
.ssh-panel-hscroll::-webkit-scrollbar { height: 8px; }
.ssh-panel-scroll::-webkit-scrollbar-track,
.ssh-panel-hscroll::-webkit-scrollbar-track { background: transparent; }
.ssh-panel-scroll::-webkit-scrollbar-thumb,
.ssh-panel-hscroll::-webkit-scrollbar-thumb {
  background: var(--dsw-alias-border-l2);
  background-clip: content-box;
  border: 3px solid transparent;
  border-radius: 6px;
}
.ssh-panel-scroll::-webkit-scrollbar-thumb:hover,
.ssh-panel-hscroll::-webkit-scrollbar-thumb:hover {
  background: var(--dsw-alias-label-tertiary);
  background-clip: content-box;
}
`;

    const T = {
      page: { display: "flex", flexDirection: "column", gap: 16, maxWidth: 860, paddingBottom: 24 },
      panel: {
        display: "flex",
        flexDirection: "column",
        gap: 0,
        fontSize: 12,
        height: "100%",
        minHeight: 0,
        minWidth: 0,
        boxSizing: "border-box",
        overflow: "hidden",
      },
      head: {
        display: "flex",
        alignItems: "center",
        gap: 8,
        flexWrap: "wrap",
        flex: "0 0 auto",
        padding: "12px 14px 10px",
        borderBottom: "1px solid var(--dsw-alias-border-l1)",
      },
      tabs: { display: "flex", alignItems: "center", gap: 6, flexWrap: "wrap", flex: "1 1 auto", minWidth: 0 },
      headRight: { display: "flex", alignItems: "center", gap: 8, flex: "0 0 auto", marginLeft: "auto" },
      body: {
        display: "flex",
        flexDirection: "column",
        gap: 10,
        flex: "1 1 auto",
        minHeight: 0,
        overflowY: "auto",
        overflowX: "hidden",
        padding: "12px 14px 16px",
        overscrollBehavior: "contain",
      },
      h1: { fontSize: 15, fontWeight: 600, color: "var(--dsw-alias-label-primary)" },
      sub: { fontSize: 12, lineHeight: 1.7, color: "var(--dsw-alias-label-secondary)" },
      card: {
        display: "flex",
        flexDirection: "column",
        gap: 12,
        background: "var(--dsw-alias-bg-layer-1)",
        border: "1px solid var(--dsw-alias-border-l1)",
        borderRadius: 10,
        padding: 14,
      },
      serverCard: {
        display: "flex",
        flexDirection: "column",
        gap: 10,
        background: "var(--dsw-alias-bg-layer-2)",
        border: "1px solid var(--dsw-alias-border-l1)",
        borderRadius: 8,
        padding: 12,
      },
      field: { display: "flex", flexDirection: "column", gap: 5 },
      grid: { display: "grid", gridTemplateColumns: "1fr 1fr", gap: 10 },
      label: { fontSize: 12, fontWeight: 600, color: "var(--dsw-alias-label-primary)" },
      hint: { fontSize: 11, lineHeight: 1.6, color: "var(--dsw-alias-label-tertiary)" },
      input: {
        background: "var(--dsw-alias-bg-layer-1)",
        color: "var(--dsw-alias-label-primary)",
        border: "1px solid var(--dsw-alias-border-l1)",
        borderRadius: 6,
        padding: "6px 8px",
        fontSize: 12,
        fontFamily: "inherit",
        width: "100%",
        boxSizing: "border-box",
      },
      textarea: {
        background: "var(--dsw-alias-bg-layer-1)",
        color: "var(--dsw-alias-label-primary)",
        border: "1px solid var(--dsw-alias-border-l1)",
        borderRadius: 6,
        padding: "6px 8px",
        fontSize: 12,
        fontFamily: "ui-monospace, SFMono-Regular, Menlo, monospace",
        width: "100%",
        boxSizing: "border-box",
        minHeight: 90,
        resize: "vertical",
      },
      select: {
        background: "var(--dsw-alias-bg-layer-1)",
        color: "var(--dsw-alias-label-primary)",
        border: "1px solid var(--dsw-alias-border-l1)",
        borderRadius: 6,
        padding: "6px 8px",
        fontSize: 12,
        fontFamily: "inherit",
      },
      checkRow: { display: "flex", alignItems: "center", gap: 8 },
      actions: { display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap" },
      button: {
        background: "var(--dsw-alias-bg-layer-2)",
        color: "var(--dsw-alias-label-primary)",
        border: "1px solid var(--dsw-alias-border-l2)",
        borderRadius: 6,
        padding: "6px 12px",
        fontSize: 12,
        cursor: "pointer",
      },
      primary: {
        background: "var(--dsw-alias-brand-primary)",
        color: "#fff",
        border: "1px solid var(--dsw-alias-brand-primary)",
        borderRadius: 6,
        padding: "6px 12px",
        fontSize: 12,
        cursor: "pointer",
      },
      danger: {
        background: "transparent",
        color: "var(--dsw-alias-state-error-primary)",
        border: "1px solid var(--dsw-alias-border-l1)",
        borderRadius: 6,
        padding: "6px 12px",
        fontSize: 12,
        cursor: "pointer",
      },
      ok: { fontSize: 12, lineHeight: 1.7, color: "var(--dsw-alias-state-success-primary)", whiteSpace: "pre-wrap" },
      err: { fontSize: 12, lineHeight: 1.7, color: "var(--dsw-alias-state-error-primary)", whiteSpace: "pre-wrap" },
      warn: { fontSize: 12, lineHeight: 1.7, color: "var(--dsw-alias-state-warn-primary)" },
      table: { width: "100%", borderCollapse: "collapse", fontSize: 11 },
      th: { textAlign: "left", padding: "4px 6px", borderBottom: "1px solid var(--dsw-alias-border-l1)", color: "var(--dsw-alias-label-secondary)", fontWeight: 600 },
      td: { padding: "4px 6px", borderBottom: "1px solid var(--dsw-alias-border-l1)", color: "var(--dsw-alias-label-primary)" },
      mono: { fontFamily: "ui-monospace, SFMono-Regular, Menlo, monospace", fontSize: 11 },
      empty: { fontSize: 12, color: "var(--dsw-alias-label-tertiary)", lineHeight: 1.7 },
      pill: {
        display: "inline-block", padding: "1px 6px", borderRadius: 999, fontSize: 10,
        border: "1px solid var(--dsw-alias-border-l1)", color: "var(--dsw-alias-label-secondary)",
      },
      jobRow: {
        display: "flex",
        flexDirection: "column",
        gap: 4,
        padding: "8px 0",
        borderBottom: "1px solid var(--dsw-alias-border-l1)",
      },
    };

    const RPC = "/ssh";
    const TAB_ID = "ssh-gpu-panel";
    const TAB_KIND = "ssh-gpu-panel";
    const PANEL_ID = "ssh-gpu-panel-main";

    /** Resolve a channel path against the page the UI is served from. */
    function channelUrl(endpoint) {
      const relative = `${RPC}/${endpoint}`.replace(/^\/+/, "");
      if (typeof document === "undefined" || !document.baseURI) return `/${relative}`;
      return new URL(relative, document.baseURI).pathname;
    }

    /** One channel call; never throws, so pages can always show a reason. */
    function call(endpoint, payload) {
      const rpcId = `ssh-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
      const body = JSON.stringify({ type: "client-request", rpcId, method: endpoint, payload: payload || {} });
      return fetch(channelUrl(endpoint), {
        method: "POST",
        headers: { "content-type": "application/json" },
        body,
      })
        .then((response) => {
          if (!response.ok) throw new Error(`HTTP ${response.status}：${response.statusText || "请求被拒绝"}`);
          return response.json();
        })
        .then((message) => {
          const result = message && message.result;
          if (result === undefined || result === null) throw new Error("主机响应缺少 result");
          return result.ok ? result : { ok: false, error: result.error || { message: "RPC failed" } };
        })
        .catch((error) => ({ ok: false, error: { code: "ssh/transport", message: String((error && error.message) || error) } }));
    }

    const failureText = (error) =>
      error === undefined || error === null ? "未知错误" : `${error.code ? `${error.code}: ` : ""}${error.message || ""}`;

    function coerce(field, raw) {
      if (field.kind === "number") {
        const n = Number(raw);
        return Number.isFinite(n) ? n : raw;
      }
      return raw;
    }

    const gb = (mb) => (mb === undefined || mb === null ? "?" : `${(mb / 1024).toFixed(1)}G`);

    /** A labelled text/number input driven by the host's field table. */
    function Field(props) {
      const field = props.field;
      const value = props.value;
      const onChange = props.onChange;
      if (field.kind === "boolean") {
        return h(
          "label",
          { style: T.checkRow },
          h("input", { type: "checkbox", checked: value === true, onChange: (e) => onChange(e.target.checked) }),
          h("span", null,
            h("span", { style: T.label }, field.label),
            h("span", { style: T.hint }, ` — ${field.hint}`),
          ),
        );
      }
      const isMulti = field.multiline === true;
      const common = {
        style: isMulti ? T.textarea : T.input,
        value: value === undefined || value === null ? "" : String(value),
        spellCheck: false,
        onChange: (e) => onChange(coerce(field, e.target.value)),
        placeholder: field.hint,
      };
      const control = field.choices !== undefined
        ? h("select", { style: T.select, value: String(value ?? ""), onChange: (e) => onChange(e.target.value) },
            field.choices.map((c) => h("option", { key: c, value: c }, c)))
        : isMulti
          ? h("textarea", common)
          : h("input", { ...common, type: field.kind === "number" ? "number" : "text" });
      return h(
        "label",
        { style: T.field },
        h("span", { style: T.label }, field.label),
        control,
        h("span", { style: T.hint }, field.hint),
      );
    }

    /* ================================================================== *
     * Settings page
     * ================================================================== */

    /** One server's editor: every field from the host table, plus its actions. */
    function ServerEditor(props) {
      const server = props.server;
      const fields = props.fields;
      const onPatch = props.onPatch;
      const status = props.status;

      return h("div", { style: T.serverCard },
        h("div", { style: T.actions },
          h("span", { style: T.label }, server.name || server.host || `服务器 #${server.index + 1}`),
          h("span", { style: T.pill }, server.auth === "password" ? "密码认证" : "密钥/agent"),
          // A non-default route is the one setting that changes WHICH path a
          // connection takes, so it belongs on the card, not only in the form.
          server.route !== undefined && server.route !== "" && server.route !== "ssh-config"
            ? h("span", { style: T.pill }, routeLabel(server.route))
            : null,
          server.complete === false ? h("span", { style: { ...T.pill, color: "var(--dsw-alias-state-warn-primary)" } }, "配置不完整") : null,
          server.custom_gpu_command ? h("span", { style: T.pill }, "自定义 GPU 命令") : null,
        ),
        h("div", { style: T.grid },
          fields.map((f) => h(Field, {
            key: f.key,
            field: f,
            value: server[f.key],
            onChange: (v) => onPatch({ [f.key]: v }),
          })),
        ),
        h("div", { style: T.actions },
          h("button", { type: "button", style: T.primary, onClick: props.onSave, disabled: props.busy }, props.busy ? "保存中…" : "保存"),
          h("span", { style: T.pill }, `id: ${server.resolved_id || server.id || "（自动）"}`),
          h("button", {
            type: "button", style: T.button, disabled: props.busy,
            onClick: props.onCheck,
            title: "SSH 登录并读取显卡数量，验证配置",
          }, props.checking ? "检测中…" : "连通检测"),
          h("button", {
            type: "button", style: T.button, disabled: props.busy,
            onClick: props.onSetSecret,
            title: `把密钥写入凭据存储的 ${server.credentialRef || "（未命名）"}`,
          }, "写入密码/口令"),
          h("span", { style: { flex: 1 } }),
          h("button", { type: "button", style: T.danger, disabled: props.busy, onClick: props.onRemove }, "删除"),
        ),
        status === null || status === undefined ? null : h("div", { style: status.ok ? T.ok : T.err }, status.text),
      );
    }

    function SettingsPage() {
      const [snapshot, setSnapshot] = React.useState(null);
      const [error, setError] = React.useState(null);
      const [draft, setDraft] = React.useState({});
      const [serverDraft, setServerDraft] = React.useState({});
      const [busy, setBusy] = React.useState(null);
      const [message, setMessage] = React.useState(null);
      const [statuses, setStatuses] = React.useState({});

      const load = React.useCallback(() => {
        call("settings.read", {})
          .then((result) => {
            if (!result.ok) throw new Error(failureText(result.error));
            setSnapshot(result.value);
            setDraft({});
            setServerDraft({});
            setError(null);
          })
          .catch((reason) => setError(String((reason && reason.message) || reason)));
      }, []);

      React.useEffect(() => { load(); }, [load]);

      if (error !== null) {
        return h("div", { style: T.page }, h("div", { style: T.err }, `读取设置失败：${error}`));
      }
      if (snapshot === null) {
        return h("div", { style: T.page }, h("div", { style: T.empty }, "读取设置中…"));
      }

      const scalarValue = (f) => (f.key in draft ? draft[f.key] : f.value);
      const serverFields = snapshot.server_fields ?? [];
      const servers = snapshot.servers ?? [];
      const existingKeys = new Set(serverFields.map((f) => f.key));

      /** Merge one patch into a server's local draft (index-keyed). */
      const patchServer = (index, patch) => {
        setServerDraft((prev) => {
          const current = prev[index] ?? {};
          return { ...prev, [index]: { ...current, ...patch } };
        });
      };
      /** Draft-merged view of a server row. */
      const mergedServer = (row) => {
        const d = serverDraft[row.index] ?? {};
        return { ...row, ...d };
      };
      /** Only the changed keys travel up, so an untouched field is never rewritten. */
      const changeSet = (row) => {
        const d = serverDraft[row.index] ?? {};
        const out = {};
        for (const key of Object.keys(d)) {
          if (d[key] !== row[key]) out[key] = d[key];
        }
        return out;
      };

      const saveScalars = () => {
        if (Object.keys(draft).length === 0) {
          setMessage({ ok: true, text: "没有改动。" });
          return;
        }
        setBusy("scalars");
        setMessage(null);
        call("settings.save", { change: draft }).then((result) => {
          setBusy(null);
          if (!result.ok) { setMessage({ ok: false, text: failureText(result.error) }); return; }
          setMessage({ ok: true, text: result.value.message });
          load();
        });
      };

      const saveServer = (row) => {
        const change = changeSet(row);
        if (Object.keys(change).length === 0) {
          setMessage({ ok: true, text: `${row.name || row.host}：没有改动。` });
          return;
        }
        setBusy(`s${row.index}`);
        setMessage(null);
        call("host.update", { index: row.index, server: change }).then((result) => {
          setBusy(null);
          if (!result.ok) { setMessage({ ok: false, text: failureText(result.error) }); return; }
          setMessage({ ok: true, text: result.value.message });
          load();
        });
      };

      const removeServer = (row) => {
        if (typeof window !== "undefined" && !window.confirm(`删除服务器「${row.name || row.host}」？这只删除插件配置，不影响服务器本身。`)) return;
        setBusy(`s${row.index}`);
        setMessage(null);
        call("host.remove", { index: row.index, expect_host: row.host }).then((result) => {
          setBusy(null);
          if (!result.ok) { setMessage({ ok: false, text: failureText(result.error) }); return; }
          setMessage({ ok: true, text: result.value.message });
          load();
        });
      };

      const addServer = () => {
        const patch = serverDraft.NEW ?? {};
        const key = String(patch.credentialRef ?? "").trim();
        setBusy("add");
        setMessage(null);
        call("host.add", { server: patch, ...(key.length > 0 ? { id: key.replace(/[^A-Za-z0-9_-]+/g, "-").toLowerCase() } : {}) }).then((result) => {
          setBusy(null);
          if (!result.ok) { setMessage({ ok: false, text: failureText(result.error) }); return; }
          setMessage({ ok: true, text: result.value.message });
          load();
        });
      };

      const checkServer = (row) => {
        if (row.complete === false) {
          setStatuses((p) => ({ ...p, [row.index]: { ok: false, text: "配置不完整：host 与 user 都必填，并且要保存后再检测。" } }));
          return;
        }
        setBusy(`c${row.index}`);
        setStatuses((p) => ({ ...p, [row.index]: null }));
        call("hosts.check", { server: row.resolved_id || row.id }).then((result) => {
          setBusy(null);
          if (!result.ok) {
            setStatuses((p) => ({ ...p, [row.index]: { ok: false, text: failureText(result.error) } }));
            return;
          }
          setStatuses((p) => ({ ...p, [row.index]: { ok: result.value.ok === true, text: result.value.message } }));
        });
      };

      const setSecret = (row) => {
        const ref = String(row.credentialRef ?? "").trim();
        if (ref.length === 0) {
          setStatuses((p) => ({ ...p, [row.index]: { ok: false, text: "先填写「凭据 ref 名」并保存，再写入密钥。" } }));
          return;
        }
        if (typeof window === "undefined") return;
        const secret = window.prompt(`写入凭据 ${ref} 的值（密码或私钥口令）。\n它只提交给本机 DSH 凭据存储，不会回显，也不会进入对话。`);
        if (secret === null || secret.length === 0) return;
        setBusy(`k${row.index}`);
        setStatuses((p) => ({ ...p, [row.index]: null }));
        call("credential.set", { ref, secret }).then((result) => {
          setBusy(null);
          if (!result.ok) {
            setStatuses((p) => ({ ...p, [row.index]: { ok: false, text: failureText(result.error) } }));
            return;
          }
          setStatuses((p) => ({ ...p, [row.index]: { ok: true, text: result.value.message } }));
        });
      };

      return h("div", { style: T.page },
        h("div", { style: T.h1 }, "SSH GPU 服务器"),
        h("div", { style: T.sub },
          "服务器清单写入本插件配置；SSH 密钥本体只进 DSH 凭据存储，配置文件与对话里都只有 ref 名。",
        ),

        message === null ? null : h("div", { style: message.ok ? T.ok : T.err }, message.text),

        h("div", { style: T.card },
          h("div", { style: T.label }, "全局设置"),
          Object.keys(snapshot.fields).length === 0 ? null : null,
          (snapshot.fields ?? []).map((f) => h(Field, {
            key: f.key,
            field: f,
            value: scalarValue(f),
            onChange: (v) => setDraft((prev) => ({ ...prev, [f.key]: v })),
          })),
          h("div", { style: T.actions },
            h("button", { type: "button", style: T.primary, onClick: saveScalars, disabled: busy === "scalars" }, busy === "scalars" ? "保存中…" : "保存全局设置"),
            Object.keys(draft).length === 0 ? null : h("span", { style: T.hint }, `待保存：${Object.keys(draft).join(", ")}`),
          ),
        ),

        h("div", { style: T.card },
          h("div", { style: T.label }, `服务器清单（${servers.length}）`),
          servers.length === 0
            ? h("div", { style: T.empty }, "还没有服务器。在下面添加第一台，保存后即可在右侧「SSH GPU」面板看到它的显卡占用。")
            : servers.map((row) => h(ServerEditor, {
                key: `${row.index}-${row.host}`,
                server: mergedServer(row),
                fields: serverFields,
                status: statuses[row.index],
                busy: busy === `s${row.index}` || busy === `k${row.index}`,
                checking: busy === `c${row.index}`,
                onPatch: (patch) => patchServer(row.index, patch),
                onSave: () => saveServer(row),
                onRemove: () => removeServer(row),
                onCheck: () => checkServer(mergedServer(row)),
                onSetSecret: () => setSecret(mergedServer(row)),
              })),
        ),

        h("div", { style: T.card },
          h("div", { style: T.label }, "添加服务器"),
          h("div", { style: T.sub }, "填 host 与 user 即可；需要密码登录时把「认证方式」设为 password 并命名一个凭据 ref，保存后用上面的「写入密码/口令」写入密钥。"),
          h("div", { style: T.grid },
            serverFields.map((f) => h(Field, {
              key: f.key,
              field: f,
              value: (serverDraft.NEW ?? {})[f.key],
              onChange: (v) => patchServer("NEW", { [f.key]: v }),
            })),
          ),
          h("div", { style: T.actions },
            h("button", { type: "button", style: T.primary, onClick: addServer, disabled: busy === "add" }, busy === "add" ? "添加中…" : "添加服务器"),
          ),
        ),

        h("div", { style: T.sub }, snapshot.profile_note ?? ""),
      );
    }

    /* ================================================================== *
     * Right-sidebar GPU panel
     * ================================================================== */

    /** One GPU row plus its compute processes. */
    function GpuRows(props) {
      const gpus = props.gpus ?? [];
      if (gpus.length === 0) return h("div", { style: T.empty }, "未识别到显卡。");
      const busyColor = (g) =>
        (g.utilization_gpu ?? 0) >= 50 ? "var(--dsw-alias-state-error-primary)"
          : (g.utilization_gpu ?? 0) >= 10 ? "var(--dsw-alias-state-warn-primary)"
            : "var(--dsw-alias-state-success-primary)";
      // A narrow pane must not clip the five columns: the table gets its own
      // horizontal scroll container (styled, so the thumb is visible).
      return h("div", { className: "ssh-panel-hscroll", style: { overflowX: "auto", margin: "0 -2px" } }, h("table", { style: T.table },
        h("thead", null, h("tr", null,
          h("th", { style: T.th }, "卡"),
          h("th", { style: T.th }, "型号"),
          h("th", { style: T.th }, "显存"),
          h("th", { style: T.th }, "利用"),
          h("th", { style: T.th }, "温度"),
        )),
        h("tbody", null, gpus.map((g, i) =>
          h(React.Fragment, { key: `${g.index ?? i}` },
            h("tr", null,
              // Two identities in one row: the index you type into a command,
              // and the uuid prefix a bound run reports back. The full uuid is
              // this cell's title (and the tool JSON).
              h("td", { style: { ...T.td, ...T.mono }, title: g.uuid ?? undefined },
                String(g.index ?? i),
                g.uuid === undefined
                  ? null
                  : h("span", { style: { ...T.hint, display: "block" } }, String(g.uuid).replace(/^GPU-/, "").slice(0, 8)),
              ),
              h("td", { style: T.td }, g.name ?? "?"),
              h("td", { style: { ...T.td, ...T.mono } },
                `${gb(g.memory_used_mb)}/${gb(g.memory_total_mb)}`,
                g.memory_free_mb === undefined ? null : h("span", { style: T.hint }, ` (空闲 ${gb(g.memory_free_mb)})`),
              ),
              h("td", { style: { ...T.td, ...T.mono, color: busyColor(g) } }, g.utilization_gpu === undefined ? "?" : `${g.utilization_gpu}%`),
              h("td", { style: { ...T.td, ...T.mono } }, g.temperature_c === undefined ? "?" : `${g.temperature_c}°C`),
            ),
            (g.processes ?? []).length === 0 ? null : h("tr", { key: `${g.index ?? i}-p` },
              h("td", { colSpan: 5, style: { ...T.td, paddingLeft: 20, ...T.hint } },
                (g.processes ?? []).map((p) => `${p.process_name ?? "?"}(pid ${p.pid}) ${gb(p.used_memory_mb)}`).join(" · ")),
            ),
          ),
        )),
      ));
    }

    /** One server's collapsible section in the panel. */
    function ServerSection(props) {
      const server = props.server;
      const [open, setOpen] = React.useState(props.defaultOpen === true);
      const summary = server.summary;
      const head = server.connected === true
        ? `${summary?.gpu_idle ?? "?"}/${summary?.gpu_total ?? "?"} 空闲`
        : "连接失败";
      return h("div", { style: T.card },
        h("div", { style: { ...T.actions, cursor: "pointer" }, onClick: () => setOpen(!open) },
          h("span", { style: { ...T.label, flex: 1 } }, `${open ? "▾" : "▸"} ${server.server_name ?? server.server_id}`),
          h("span", {
            style: {
              ...T.pill,
              color: server.connected === true
                ? ((summary?.gpu_idle ?? 0) > 0 ? "var(--dsw-alias-state-success-primary)" : "var(--dsw-alias-state-warn-primary)")
                : "var(--dsw-alias-state-error-primary)",
              borderColor: "currentColor",
            },
          }, head),
        ),
        h("div", { style: T.hint }, server.host ?? ""),
        server.connected === true
          ? h("div", { style: T.hint },
              `共 ${summary?.gpu_total ?? 0} 卡 · 忙 ${summary?.gpu_busy ?? 0} · 空闲 ${summary?.gpu_idle ?? 0}`
              + (summary?.utilization_avg === undefined ? "" : ` · 平均利用 ${summary.utilization_avg}%`)
              + (summary?.processes ? ` · ${summary.processes} 个计算进程` : "")
              + (server.cached === true ? " · 缓存" : ""),
            )
          : h("div", { style: T.err }, `${server.error?.code ?? "error"}: ${server.error?.message ?? "连接失败"}`),
        server.missing_driver === true && server.connected === true
          ? h("div", { style: T.warn }, "该服务器上未找到 nvidia-smi（已尝试回退解析表格）。可在设置里为它指定自定义 GPU 查询命令。")
          : null,
        server.connected === true && open
          ? h(GpuRows, { gpus: server.gpus })
          : null,
        server.connected === true && open && (server.unattributed_processes ?? []).length > 0
          ? h("div", { style: T.hint }, `另有 ${server.unattributed_processes.length} 个进程未能归属到具体卡。`)
          : null,
      );
    }

    /** Per-server usage notes, reachable from the same panel. */
    function NotesView(props) {
      const servers = props.servers ?? [];
      if (servers.length === 0) return h("div", { style: T.empty }, "还没有可显示的使用说明（先在设置页添加服务器并填写 notes）。");
      return h("div", { style: { display: "flex", flexDirection: "column", gap: 12 } },
        servers.map((s) => h("div", { key: s.index, style: T.card },
          h("div", { style: T.label }, `${s.name || s.host} 的使用说明`),
          h("div", { style: T.hint },
            `${s.user}@${s.host}:${s.port}`
            + (String(s.notes ?? "").trim().length === 0 ? " · 尚未填写" : ""),
          ),
          String(s.notes ?? "").trim().length === 0
            ? h("div", { style: T.empty }, "在设置页为该服务器补充：登录方式、分区/队列约定、数据盘路径、注意事项。模型操作该服务器前会用 ssh_notes 读取它。")
            : h("pre", {
                style: {
                  ...T.mono,
                  whiteSpace: "pre-wrap",
                  wordBreak: "break-word",
                  background: "var(--dsw-alias-bg-layer-2)",
                  borderRadius: 6,
                  padding: 10,
                  margin: 0,
                  color: "var(--dsw-alias-label-primary)",
                },
              }, String(s.notes)),
        )),
      );
    }

    /** `2026-12-12T03:42:00Z` → local time; never throws on a bad string. */
    function whenText(stamp) {
      if (typeof stamp !== "string" || stamp.length === 0) return "?";
      const date = new Date(stamp);
      return Number.isNaN(date.getTime()) ? stamp : date.toLocaleString();
    }

    /** Shorten an id for a narrow pane while keeping it recognisable. */
    function shortId(id, keep = 10) {
      const text = String(id ?? "");
      return text.length > keep + 1 ? `${text.slice(0, keep)}…` : text;
    }

    function jobStatusColor(status) {
      if (status === "completed") return "var(--dsw-alias-state-success-primary)";
      if (status === "failed" || status === "killed") return "var(--dsw-alias-state-error-primary)";
      if (status === "stopping") return "var(--dsw-alias-state-warn-primary)";
      return "var(--dsw-alias-label-secondary)";
    }

    /** GPU scheduling facts: mode, cards, estimate, sampled peak. */
    function gpuText(gpu) {
      if (gpu === null || gpu === undefined || typeof gpu !== "object") return undefined;
      const cards = (gpu.cards ?? []).map((card) => `#${card.index}`).join(", ");
      const parts = [gpu.mode === "exclusive" ? "独占" : "共享"];
      if (cards.length > 0) parts.push(cards);
      if (Number(gpu.vram_mb) > 0) parts.push(`估计 ${gpu.vram_mb}MB`);
      const usage = gpu.usage;
      if (usage !== undefined && usage !== null) {
        if (usage.peak_mb !== undefined) parts.push(`峰值 ${usage.peak_mb}MB`);
        else if (usage.samples === 0) parts.push("采样中");
      }
      return parts.join(" · ");
    }

    /** The newest training step/loss from the ledger or the live mirror. */
    function metricsText(metrics) {
      if (metrics === null || metrics === undefined || typeof metrics !== "object") return undefined;
      const values = metrics.values ?? {};
      const keys = Object.keys(values);
      if (keys.length === 0 && (metrics.step === null || metrics.step === undefined)) return undefined;
      const ordered = keys.filter((key) => /loss/i.test(key)).concat(keys.filter((key) => !/loss/i.test(key)));
      const body = ordered.slice(0, 3).map((key) => {
        const value = values[key];
        return `${key}=${typeof value === "number" ? Number(value.toPrecision(4)) : value}`;
      }).join(" ");
      const step = metrics.step === null || metrics.step === undefined ? "" : `step ${metrics.step}`;
      return [step, body].filter((part) => part.length > 0).join(" · ") || undefined;
    }

    function opStateColor(state) {
      if (state === "applied") return "var(--dsw-alias-state-success-primary)";
      if (state === "failed") return "var(--dsw-alias-state-error-primary)";
      if (state === "uncertain") return "var(--dsw-alias-state-warn-primary)";
      return "var(--dsw-alias-label-secondary)";
    }

    /** One mirrored job row: live state from `jobs.read`, facts from the ledger. */
    function JobRow(props) {
      const job = props.job;
      const record = props.record;
      const sessionId = props.sessionId;
      const [openOutput, setOpenOutput] = React.useState(false);
      const [output, setOutput] = React.useState(null);
      const [outputBusy, setOutputBusy] = React.useState(false);
      const loadOutput = () => {
        setOutputBusy(true);
        call("jobs.output", {
          job_id: job.job_id,
          ...(sessionId === undefined ? {} : { session_id: sessionId }),
          tail_bytes: 32768
        }).then((result) => {
          setOutputBusy(false);
          if (!result.ok) {
            setOutput({ ok: false, text: "", note: failureText(result.error) });
            return;
          }
          setOutput({ ok: true, ...result.value });
        });
      };
      const alerts = Array.isArray(record?.alerts) ? record.alerts : [];
      const provenance = record?.provenance;
      const facts = [];
      if (provenance !== undefined && provenance !== null) {
        if (typeof provenance.head === "string" && provenance.head.length > 0) facts.push(`HEAD ${shortId(provenance.head, 8)}`);
        const dirty = provenance.dirty;
        if (dirty !== undefined && dirty !== null) {
          const changed = (dirty.staged ?? 0) + (dirty.unstaged ?? 0) + (dirty.untracked ?? 0);
          facts.push(changed === 0 ? "工作树干净" : `${changed} 个改动文件`);
        }
        if (provenance.checkpoint?.clean === false) facts.push(`checkpoint ${shortId(provenance.checkpoint.commit, 8)}`);
        if (provenance.seed !== undefined && provenance.seed !== null) facts.push(`seed ${provenance.seed}`);
      }
      const timing = [];
      if (job.running_seconds !== undefined) timing.push(`${job.running_seconds}s`);
      if (job.detail !== undefined) timing.push(job.detail);
      if (job.progress !== undefined) timing.push(String(job.progress));
      const metrics = job.metrics ?? record?.metrics;
      const metricsLine = metricsText(metrics);
      const gpuLine = gpuText(job.gpu ?? record?.gpu);

      return h("div", { style: T.jobRow },
        h("div", { style: T.actions },
          h("span", { style: { ...T.label, flex: 1, minWidth: 0, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }, title: job.label ?? job.job_id },
            job.label ?? job.job_id),
          job.server_id === undefined ? null : h("span", { style: T.pill }, job.server_id),
          h("button", {
            type: "button",
            style: { ...T.button, padding: "2px 8px", fontSize: 11 },
            onClick: () => {
              const next = !openOutput;
              setOpenOutput(next);
              if (next) loadOutput();
            }
          }, openOutput ? "收起输出" : "查看输出"),
          h("span", { style: { ...T.pill, color: jobStatusColor(job.status), borderColor: "currentColor" } }, job.status),
        ),
        timing.length === 0 ? null : h("div", { style: T.hint }, timing.join(" · ")),
        metricsLine === undefined ? null : h("div", { style: T.mono }, metricsLine),
        gpuLine === undefined ? null : h("div", { style: { ...T.mono, color: "var(--dsw-alias-label-secondary)" } }, gpuLine),
        facts.length === 0 ? null : h("div", { style: T.hint }, facts.join(" · ")),
        alerts.length === 0 ? null : h("div", { style: T.warn },
          `告警：${alerts.slice(0, 3).map((alert) => {
            const kind = alert?.kind ?? "alert";
            const line = typeof alert?.line === "string" ? alert.line : "";
            const times = alert?.count > 1 ? ` ×${alert.count}` : "";
            return `${kind}${times}${line.length === 0 ? "" : ` — ${line}`}`;
          }).join("；")}`,
        ),
        openOutput
          ? h("div", { style: { display: "flex", flexDirection: "column", gap: 6, marginTop: 4 } },
              h("div", { style: T.actions },
                h("button", { type: "button", style: { ...T.button, padding: "2px 8px", fontSize: 11 }, disabled: outputBusy, onClick: loadOutput },
                  outputBusy ? "读取中…" : "刷新输出"),
                h("span", { style: { ...T.hint, flex: 1 } },
                  output === null
                    ? (outputBusy ? "读取输出中…" : "")
                    : (output.ok === false
                        ? output.note
                        : (output.note ?? "") + (output.lossy === true ? " ·（含尾部截断）" : ""))),
              ),
              output === null
                ? null
                : h("pre", {
                    style: {
                      ...T.mono,
                      whiteSpace: "pre-wrap",
                      wordBreak: "break-word",
                      background: "var(--dsw-alias-bg-layer-2)",
                      border: "1px solid var(--dsw-alias-border-l1)",
                      borderRadius: 6,
                      padding: 8,
                      margin: 0,
                      maxHeight: 240,
                      overflow: "auto",
                      color: "var(--dsw-alias-label-primary)",
                    },
                  }, output.text.length === 0 ? "（暂无输出）" : output.text),
            )
          : null,
      );
    }

    /** One bound workspace: identity, root, and the drafts waiting to apply. */
    function WorkspaceCard(props) {
      const workspace = props.workspace;
      const drafts = Array.isArray(workspace.drafts) ? workspace.drafts : [];
      // Reconnect check: reuses the same GPU collection the settings page's
      // probe uses — a server that answers it has working credentials, route
      // and driver, which is the only connectivity claim worth showing.
      const [probe, setProbe] = React.useState(null);
      const [probing, setProbing] = React.useState(false);
      const runProbe = () => {
        setProbing(true);
        call("hosts.check", { server: workspace.server }).then((result) => {
          setProbing(false);
          if (!result.ok) {
            setProbe({ ok: false, text: failureText(result.error) });
            return;
          }
          setProbe({
            ok: result.value?.ok === true,
            text: result.value?.message ?? "已探活",
          });
        });
      };
      const [confirming, setConfirming] = React.useState(false);
      const [busy, setBusy] = React.useState(false);
      const [actionError, setActionError] = React.useState(null);
      const runUnbind = () => {
        setBusy(true);
        call("remote.unbind", { workspace: workspace.workspace_id, session: workspace.session ?? null }).then((result) => {
          setBusy(false);
          if (!result.ok) {
            setActionError(failureText(result.error));
            return;
          }
          setConfirming(false);
          if (typeof props.onChanged === "function") props.onChanged();
        });
      };
      return h("div", { style: T.card },
        h("div", { style: T.actions },
          h("span", { style: { ...T.label, flex: 1, minWidth: 0, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }, title: workspace.label },
            workspace.label ?? workspace.workspace_id),
          h("span", { style: T.pill }, workspace.server_name || workspace.server),
          h("button", { type: "button", style: T.button, disabled: probing, onClick: runProbe },
            probing ? "检测中…" : "重连"),
          confirming
            ? h(React.Fragment, null,
                h("button", { type: "button", style: T.dangerButton ?? T.button, disabled: busy, onClick: runUnbind },
                  busy ? "解绑中…" : "确认解绑"),
                h("button", { type: "button", style: T.button, disabled: busy, onClick: () => setConfirming(false) }, "取消"),
              )
            : h("button", { type: "button", style: T.button, disabled: busy, title: "只删除这条绑定记录，不删远端文件", onClick: () => setConfirming(true) }, "解绑"),
        ),
        actionError === null ? null : h("div", { style: T.err }, actionError),
        confirming ? h("div", { style: T.hint }, "解绑只移除这条工作区记录，不会删除远端任何文件；之后仍可重新绑定。") : null,
        probe === null ? null : h("div", { style: probe.ok ? T.ok : T.err }, probe.text),
        h("div", { style: { ...T.mono, wordBreak: "break-all" } }, workspace.root),
        h("div", { style: T.hint },
          `${workspace.server_name || workspace.server} · ${shortId(workspace.workspace_id, 12)} · 绑定于 ${whenText(workspace.created)}`
          + (workspace.session === null || workspace.session === undefined ? "" : ` · 会话 ${shortId(workspace.session, 14)}`),
        ),
        drafts.length === 0
          ? h("div", { style: T.hint }, "没有待应用草稿。")
          : h("div", { style: { display: "flex", flexDirection: "column", gap: 6 } },
              h("div", { style: { ...T.label, color: "var(--dsw-alias-state-warn-primary)" } }, `${drafts.length} 份待应用草稿`),
              drafts.map((draft) => h("div", { key: draft.id, style: { display: "flex", flexDirection: "column", gap: 2 } },
                h("div", { style: T.mono }, `${draft.id} → ${(draft.paths ?? []).join(", ") || "?"}`),
                h("div", { style: T.hint },
                  `${whenText(draft.created)} · 应用：remote_patch outbox_id=${draft.id}（先 dry_run:true 预检，冲突给 diff）`),
              )),
            ),
      );
    }

    /** One live server queue task row: running or waiting, with card/reason. */
    function QueueTaskRow(props) {
      const row = props.row;
      const pending = row.bucket === "pending" || row.state === "queued";
      const cards = (row.cards ?? []).map((card) => `#${card.index}`).join(", ");
      const parts = [];
      if (pending && row.position !== undefined && row.position !== null) parts.push(`第 ${row.position} 位`);
      if (cards.length > 0) parts.push(cards);
      if (row.gpu_mode === "exclusive") parts.push("独占");
      else if (row.gpu_mode === "shared") parts.push("共享");
      if (Number(row.peak_mb) > 0) parts.push(`峰值 ${row.peak_mb}MB`);
      return h("div", { style: T.jobRow },
        h("div", { style: T.actions },
          h("span", {
            style: { ...T.label, flex: 1, minWidth: 0, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" },
            title: row.label ?? row.task_id,
          }, row.label ?? row.task_id ?? "?"),
          h("span", {
            style: {
              ...T.pill,
              color: pending ? "var(--dsw-alias-state-warn-primary)" : "var(--dsw-alias-label-secondary)",
              borderColor: "currentColor",
            },
          }, pending ? "排队" : "运行中"),
        ),
        h("div", { style: T.hint },
          `${row.state ?? "?"}`
          + (parts.length === 0 ? "" : ` · ${parts.join(" · ")}`)
          + (pending && row.reason ? ` · 等待：${String(row.reason).slice(0, 100)}` : ""),
        ),
      );
    }

    /** The remote-workspace view: bindings, drafts and mirrored jobs. */
    function WorkspaceView(props) {
      const remote = props.remote;
      const workspaces = remote?.workspaces ?? [];
      const ledger = new Map((remote?.jobs ?? []).map((row) => [row.job_id, row]));
      const live = props.jobs ?? [];
      const sessionId = props.sessionId;
      const slots = props.slots;
      const running = live.filter((j) => j.status === "running" || j.status === "stopping").length;
      const drafts = workspaces.reduce((sum, w) => sum + (Array.isArray(w.drafts) ? w.drafts.length : 0), 0);
      const recent = remote?.recent ?? [];
      const queueServers = props.queue?.servers ?? [];

      const hidden = Number(remote?.archived_hidden) || 0;
      return h("div", { style: { display: "flex", flexDirection: "column", gap: 10 } },
        props.error === null || props.error === undefined ? null : h("div", { style: T.err }, props.error),
        hidden > 0 || (props.pruneMsg ?? null) !== null
          ? h("div", { style: T.actions },
              h("span", { style: T.hint, flex: 1 },
                props.pruneMsg ?? `有 ${hidden} 条已归档会话的旧绑定不显示。清理只删除绑定记录，不删远端文件。`),
              hidden > 0 ? h("button", { type: "button", style: T.button, onClick: props.onPrune }, "清理归档绑定") : null,
            )
          : null,
        h("div", { style: T.hint },
          `${workspaces.length} 个工作区 · ${drafts} 份草稿 · ${running} 个运行中作业；记录在 $DSH_HOME/remote-workspace。`,
        ),
        workspaces.length === 0
          ? h("div", { style: T.empty },
              "本会话还没有绑定远程工作区。在对话里用 remote_workspace op=bind server=<id> root=<远端绝对路径>；绑定后这里会显示服务器、根目录、待应用草稿与最近的作业记录。")
          : workspaces.map((w) => h(WorkspaceCard, { key: `${w.session ?? ""}:${w.workspace_id}`, workspace: w, onChanged: props.onChanged })),
        queueServers.length === 0 ? null : h("div", { style: T.card },
          h("div", { style: { ...T.label, marginBottom: 2 } }, "服务器队列（执行中 / 排队中）"),
          queueServers.map((srv) => {
            const tasks = Array.isArray(srv.tasks) ? srv.tasks : [];
            const runningTasks = tasks.filter((row) => row.bucket === "running" || row.state === "running");
            const pendingTasks = tasks.filter((row) => row.bucket === "pending" || row.state === "queued");
            return h("div", { key: srv.server_id, style: T.jobRow },
              h("div", { style: T.actions },
                h("span", { style: { ...T.label, flex: 1 } }, srv.server_name || srv.server_id),
                srv.ok === false
                  ? null
                  : h("span", { style: T.pill }, `执行中 ${runningTasks.length} · 排队中 ${pendingTasks.length}`),
              ),
              srv.ok === false
                ? h("div", { style: T.err }, `${srv.error ?? "error"}: ${srv.message ?? "读取服务器队列失败"}`)
                : runningTasks.length === 0 && pendingTasks.length === 0
                  ? h("div", { style: T.hint }, "服务器队列为空：没有运行中或排队中的任务。")
                  : h(React.Fragment, null,
                      runningTasks.length === 0
                        ? null
                        : h("div", null,
                            h("div", { style: { ...T.hint, marginTop: 4 } }, `执行中（${runningTasks.length}）`),
                            runningTasks.map((row, index) => h(QueueTaskRow, { key: `run:${row.task_id ?? index}`, row })),
                          ),
                      pendingTasks.length === 0
                        ? null
                        : h("div", null,
                            h("div", { style: { ...T.hint, marginTop: 4 } }, `排队中（${pendingTasks.length}）`),
                            pendingTasks.map((row, index) => h(QueueTaskRow, { key: `pend:${row.task_id ?? index}`, row })),
                          ),
                    ),
            );
          }),
        ),
        (remote?.gpu_queue ?? []).length === 0 ? null : h("div", { style: T.card },
          h("div", { style: { ...T.label, marginBottom: 2 } }, `GPU 队列（${(remote?.gpu_queue ?? []).length}）`),
          (remote?.gpu_queue ?? []).map((row, index) => {
            const queued = row.kind === "queued";
            const cards = (row.cards ?? []).map((card) => `#${card.index}`).join(", ");
            const parts = [];
            if (row.mode === "exclusive") parts.push("独占");
            else if (row.mode === "shared") parts.push("共享");
            if (queued) {
              if (Number(row.vram_mb) > 0) parts.push(`估计 ${row.vram_mb}MB`);
              if (Number(row.count) > 1) parts.push(`${row.count} 张`);
            } else {
              if (cards.length > 0) parts.push(cards);
              if (Number(row.vram_mb) > 0) parts.push(`估计 ${row.vram_mb}MB`);
              if (row.usage?.peak_mb !== undefined) parts.push(`峰值 ${row.usage.peak_mb}MB`);
              else if (row.usage !== undefined) parts.push(`采样 ${row.usage.samples} 次`);
            }
            return h("div", { key: `${row.kind}:${row.id ?? row.job_id ?? index}`, style: T.jobRow },
              h("div", { style: T.actions },
                h("span", {
                  style: { ...T.label, flex: 1, minWidth: 0, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" },
                  title: row.label ?? "",
                }, row.label ?? (queued ? row.id : row.job_id)),
                h("span", { style: T.pill }, queued ? "排队" : "运行中"),
              ),
              h("div", { style: T.hint },
                `${row.server_id ?? ""}${queued && row.position !== undefined ? ` · 第 ${row.position} 位` : ""} · ${parts.join(" · ")}`
                + (queued ? ` · 取消：ssh_job_kill ${row.id}` : "")
                + (queued && row.reason ? ` · 等待：${String(row.reason).slice(0, 80)}` : ""),
              ),
            );
          }),
        ),
        recent.length === 0 ? null : h("div", { style: T.card },
          h("div", { style: { ...T.label, marginBottom: 2 } }, "最近操作"),
          recent.map((row, index) => h("div", { key: `${row.op_id ?? row.ts ?? index}-${index}`, style: T.jobRow },
            h("div", { style: T.actions },
              h("span", {
                style: { ...T.mono, flex: 1, minWidth: 0, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" },
                title: `${row.kind ?? "?"} ${row.path ?? ""}`,
              }, `${row.kind ?? "?"} ${row.path ?? ""}`),
              h("span", { style: { ...T.pill, color: opStateColor(row.state), borderColor: "currentColor" } }, row.state ?? "?"),
            ),
            h("div", { style: T.hint },
              `${row.server_id ?? ""} · ${whenText(row.ts)}`
              + (row.duration_ms === undefined ? "" : ` · ${row.duration_ms}ms`)
              + (row.code ? ` · ${row.code}` : ""),
            ),
          )),
        ),
        live.length === 0 ? null : h("div", { style: T.card },
          h("div", { style: T.actions },
            h("div", { style: { ...T.label, marginBottom: 2 } }, `远程后台任务（${running} 个运行中 / 共 ${live.length} 个）`),
            slots === undefined
              ? null
              : h("span", {
                  style: {
                    ...T.pill,
                    color: (slots.used ?? 0) >= (slots.max ?? 0)
                      ? "var(--dsw-alias-state-warn-primary)"
                      : "var(--dsw-alias-label-secondary)",
                    borderColor: "currentColor",
                  },
                  title: "本会话同时运行的远程任务名额；显式取消会立即释放名额",
                }, `会话名额 ${slots.used ?? 0}/${slots.max ?? "?"}`),
          ),
          h("div", { style: { display: "flex", flexDirection: "column" } },
            live.map((job) => h(JobRow, { key: job.job_id, job, record: ledger.get(job.job_id), sessionId })),
          ),
          h("div", { style: T.hint }, "每行可展开查看输出尾部；完整日志用 ssh_job_log，取消用 ssh_job_kill。"),
        ),
      );
    }

    function GpuPanel(props) {
      const sessionId = props?.sessionId;
      const [tick, setTick] = React.useState(0);
      const [data, setData] = React.useState(null);
      const [error, setError] = React.useState(null);
      const [busy, setBusy] = React.useState(false);
      const [view, setView] = React.useState("gpu");
      const [servers, setServers] = React.useState([]);
      const [jobs, setJobs] = React.useState([]);
      const [remote, setRemote] = React.useState(null);
      const [queue, setQueue] = React.useState(null);
      const [remoteError, setRemoteError] = React.useState(null);
      const [auto, setAuto] = React.useState(true);
      const [lastAt, setLastAt] = React.useState(null);
      // Keep new state AFTER the original hook order: panel.test.mjs's fake
      // React forces initial values by index (tick, data, error, busy, view,
      // servers, jobs, remote, queue, remoteError, auto, lastAt, slots).
      const [slots, setSlots] = React.useState(undefined);
      const [reloadKey, setReloadKey] = React.useState(0);
      const [pruneMsg, setPruneMsg] = React.useState(null);

      // One loader for every view: notes needs the config snapshot, the GPU view
      // needs the collection, the workspace view needs bindings/drafts/ledger.
      React.useEffect(() => {
        let alive = true;
        setBusy(true);
        Promise.all([
          call("hosts.gpu", { fresh: tick > 0 }),
          call("settings.read", {}),
          call("jobs.read", sessionId === undefined ? {} : { session_id: sessionId }),
          call("remote.read", sessionId === undefined ? {} : { session_id: sessionId }),
          call("queue.read", {}),
        ]).then(([gpu, settings, jobList, remoteResult, queueResult]) => {
          if (!alive) return;
          setBusy(false);
          if (gpu.ok) {
            setData(gpu.value);
            setError(null);
            setLastAt(new Date());
          } else {
            setError(failureText(gpu.error));
          }
          if (settings.ok) setServers(settings.value.servers ?? []);
          if (jobList.ok) {
            setJobs(jobList.value.jobs ?? []);
            setSlots(jobList.value.slots);
          }
          if (remoteResult.ok) {
            setRemote(remoteResult.value);
            setRemoteError(null);
          } else {
            setRemoteError(failureText(remoteResult.error));
          }
          if (queueResult.ok) setQueue(queueResult.value);
        });
        return () => { alive = false; };
      }, [tick, reloadKey]);

      // Auto refresh: the host caches GPU data, so the panel's cadence is
      // independent of how expensive one collection is.
      React.useEffect(() => {
        if (!auto) return undefined;
        const timer = setInterval(() => setTick((t) => t + 1), 30000);
        return () => clearInterval(timer);
      }, [auto]);

      const rows = data?.servers ?? [];
      const anyConnected = rows.some((r) => r.connected === true);
      const running = jobs.filter((j) => j.status === "running" || j.status === "stopping").length;
      const drafts = (remote?.workspaces ?? []).reduce((sum, w) => sum + (Array.isArray(w.drafts) ? w.drafts.length : 0), 0);

      const tabButton = (key, label, badge) => h("button", {
        type: "button",
        key,
        style: view === key ? T.primary : T.button,
        onClick: () => setView(key),
      }, label, badge === undefined || badge === 0
        ? null
        : h("span", { style: { marginLeft: 5, ...T.hint } }, `· ${badge}`));

      return h("div", { style: T.panel },
        h("style", null, PANEL_CSS),
        h("div", { style: T.head },
          h("div", { style: T.tabs },
            tabButton("gpu", "显卡占用"),
            tabButton("workspace", "远程工作区", drafts + running),
            tabButton("notes", "使用说明"),
          ),
          h("div", { style: T.headRight },
            lastAt === null ? null : h("span", { style: { ...T.hint, whiteSpace: "nowrap" } },
              `更新于 ${lastAt.toLocaleTimeString()}`
              + (rows.some((r) => r.cached === true) ? "（含缓存）" : ""),
            ),
            h("label", { style: T.checkRow, title: "每 30 秒自动刷新" },
              h("input", { type: "checkbox", checked: auto, onChange: (e) => setAuto(e.target.checked) }),
              h("span", { style: T.hint }, "自动"),
            ),
            h("button", { type: "button", style: T.button, disabled: busy, onClick: () => setTick((t) => t + 1) },
              busy ? "读取中…" : "刷新"),
          ),
        ),

        h("div", { className: "ssh-panel-scroll", style: T.body },
          view === "notes"
            ? h(NotesView, { servers })
            : view === "workspace"
              ? h(WorkspaceView, {
                  remote,
                  error: remoteError,
                  jobs,
                  queue,
                  sessionId,
                  slots,
                  pruneMsg,
                  onPrune: () => {
                    call("remote.prune", { session_id: sessionId ?? null }).then((result) => {
                      if (!result.ok) {
                        setPruneMsg(failureText(result.error));
                        return;
                      }
                      setPruneMsg(result.value?.count > 0
                        ? `已清理 ${result.value.count} 条已归档会话的旧工作区绑定。`
                        : "没有可清理的归档会话绑定。");
                      setReloadKey((k) => k + 1);
                    });
                  },
                  onChanged: () => {
                    setPruneMsg("已解绑工作区。");
                    setReloadKey((k) => k + 1);
                  },
                })
              : h(React.Fragment, null,
                  error === null ? null : h("div", { style: T.err }, error),
                  rows.length === 0
                    ? h("div", { style: T.empty },
                        "还没有配置服务器。打开「设置 → SSH GPU 服务器」添加一台；配置好后这里的卡片会显示每张卡的空闲情况、显存、利用率与计算进程。")
                    : rows.map((s) => h(ServerSection, {
                        key: s.server_id,
                        server: s,
                        defaultOpen: rows.length <= 2 || !anyConnected,
                      })),
                ),
        ),
      );
    }

    /** Sidebar tab title chip: live idle-GPU count. */
    function GpuTitle() {
      const [text, setText] = React.useState("SSH GPU");
      React.useEffect(() => {
        let alive = true;
        const load = () => call("hosts.gpu", {})
          .then((result) => {
            if (!alive || !result.ok) return;
            const rows = result.value.servers ?? [];
            const idle = rows.reduce((sum, r) => sum + (r.summary?.gpu_idle ?? 0), 0);
            const total = rows.reduce((sum, r) => sum + (r.summary?.gpu_total ?? 0), 0);
            if (total > 0) setText(`SSH GPU · ${idle}/${total} 空闲`);
          })
          .catch(() => { /* title stays neutral */ });
        load();
        const timer = setInterval(load, 60000);
        return () => { alive = false; clearInterval(timer); };
      }, []);
      return h("span", null, text);
    }

    /* ================================================================== *
     * Registration
     * ================================================================== */

    function apply(ctx) {
      const slots = ctx.slots;
      if (slots === undefined || typeof slots.inject !== "function") {
        // no logger service exists on the client ctx; failing silently is the
        // safest observable behavior, the registration list stays clean
        return;
      }

      // 1. settings page
      slots.inject("settings.section", () =>
        slots.register(
          {
            name: "settings.section",
            id: "ssh",
            order: 47,
            label: "SSH GPU 服务器",
            inject: () => ({}),
          },
          SettingsPage,
        ),
      );

      // 2. right-sidebar tab. The services are declared in exports.inject
      //    (below) and therefore arrive on ctx as injected properties —
      //    ctx.get('sidebarRightTabs') on the client ctx does NOT resolve
      //    service-typed props (measured: it returns undefined and the whole
      //    registration silently never happens).
      ctx.sidebarRightTabs.register({
        id: TAB_ID,
        kind: TAB_KIND,
        priority: "builtin",
        title: () => "SSH GPU",
        guide: [{
          id: "gpu",
          order: 62,
          title: () => "SSH GPU 服务器",
          description: () => "显卡占用 · 计算进程 · per-server 使用说明",
          icon: (p) => h(
            "svg",
            { width: p?.size ?? 22, height: p?.size ?? 22, viewBox: "0 0 24 24", fill: "none", stroke: "currentColor", "stroke-width": 1.8, "stroke-linecap": "round", "stroke-linejoin": "round", "aria-hidden": true },
            h("rect", { x: 2, y: 7, width: 20, height: 10, rx: 2 }),
            h("circle", { cx: 8, cy: 12, r: 2 }),
            h("path", { d: "M14 10h4M14 14h4" }),
          ),
        }],
      });

      slots.inject("sidebar.right.pane.tab", () =>
        slots.register({ name: "sidebar.right.pane.tab", key: TAB_ID, inject: () => ({}) }, GpuPanel),
      );
      slots.inject("sidebar.right.pane.tab.title", () =>
        slots.register({ name: "sidebar.right.pane.tab.title", key: TAB_ID, inject: () => ({}) }, GpuTitle),
      );

      // 3. left-sidebar panel entry — the always-visible doorway. The
      //    right-sidebar guide card only shows while the guide page is open, so
      //    the rail row is what makes the panel discoverable; the same id keys
      //    the `main` slot for its body.
      const PanelIcon = (props) => {
        const size = props?.size ?? 18;
        return h(
          "svg",
          { width: size, height: size, viewBox: "0 0 24 24", fill: "none", stroke: "currentColor", "stroke-width": 1.8, "stroke-linecap": "round", "stroke-linejoin": "round", "aria-hidden": true },
          h("rect", { x: 2, y: 7, width: 20, height: 10, rx: 2 }),
          h("circle", { cx: 8, cy: 12, r: 2 }),
          h("path", { d: "M14 10h4M14 14h4" }),
        );
      };
      slots.inject("sidebar.panellist", () =>
        slots.register(
          { name: "sidebar.panellist", id: PANEL_ID, order: 21, label: () => "SSH GPU", inject: () => ({}) },
          PanelIcon,
        ),
      );
      slots.inject("main", () =>
        slots.register({ name: "main", key: PANEL_ID, inject: () => ({}) }, GpuPanel),
      );

      // 4. quick-entry header button: opens the right-sidebar tab.
      slots.inject("conversation.session.header.actions", () =>
        slots.register(
          {
            name: "conversation.session.header.actions",
            id: "ssh-gpu-open",
            order: 31,
            inject: (sessionId) => ({ sessionId }),
          },
          function GpuHeaderButton() {
            return h(
              "button",
              {
                type: "button",
                title: "SSH GPU 服务器 — 打开面板",
                onClick: () => {
                  try {
                    const sr = ctx.sidebarRight || undefined;
                    if (sr && typeof sr.openTab === "function") sr.openTab(TAB_KIND);
                  } catch { /* stripped-down shell */ }
                },
                style: {
                  font: "inherit", fontSize: "14px", color: "inherit",
                  background: "transparent", border: "none", cursor: "pointer",
                  padding: "4px 6px", borderRadius: "4px", display: "flex", alignItems: "center",
                },
              },
              h(
                "svg",
                { width: 18, height: 18, viewBox: "0 0 24 24", fill: "none", stroke: "currentColor", "stroke-width": 1.8, "stroke-linecap": "round", "stroke-linejoin": "round", "aria-hidden": true },
                h("rect", { x: 2, y: 7, width: 20, height: 10, rx: 2 }),
                h("circle", { cx: 8, cy: 12, r: 2 }),
                h("path", { d: "M14 10h4M14 14h4" }),
              ),
            );
          },
        ),
      );
    }

    exports.apply = apply;
    // dlab-proven service list: these arrive as injected properties on ctx —
    // notably sidebarRightTabs/sidebarRight, which ctx.get does NOT resolve on
    // the client ctx (service-typed props are invisible without declaration)
    exports.inject = ["slots", "sidebarRightTabs", "sidebarRight"];
    return module.exports;
  },
});
