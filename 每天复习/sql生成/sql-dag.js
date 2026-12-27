"use strict";

(() => {
  const { root, final, events, instances, nodes, sources } = window.SQL_VISITS;
  const { after, sql, stages } = window.CASE10;
  const lines = sql.trimEnd().split("\n");
  const $ = id => document.getElementById(id);
  const esc = s => String(s).replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;").replaceAll('"', "&quot;");
  const code = s => `<code>${esc(s)}</code>`;
  const link = (hash, label) => `<a href="#${hash}">${esc(label)}</a>`;
  const table = (heads, rows) => `<div class="sheet"><table><thead><tr>${heads.map(h => `<th>${h}</th>`).join("")}</tr></thead>
    <tbody>${rows.map(r => `<tr>${r.map(v => `<td>${v}</td>`).join("")}</tr>`).join("")}</tbody></table></div>`;
  const sourceDir = "../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan";
  const type = e => e.flow.split("_")[0];
  const labels = {
    rss: "读取数据源", sma: "统一指标时间", ctr: "限制日期", jso: "关联用户维度", pfe: "投影选列",
    wcc: "业务过滤", am: "聚合输入", cm: "计算指标", cao: "对齐聚合结果", as: "时间列改名",
    jts: "关联时间脊", obl: "排序与限行", wrd: "按请求输出"
  };
  const label = e => e.consumer ? "缓存读取" : labels[type(e)];
  const key = e => e.consumer ? `return-${events.indexOf(e) + 1}` : e.flow;
  const first = flow => events.find(e => e.flow === flow);
  const jumps = Object.fromEntries(events.map(e => [key(e), e]));
  const owners = {};
  const replacements = { [first("wrd_1").output]: root };
  const inputs = new Map();
  // 回到本次调用之前最近一次返回，区分同一 Dataflow 节点的多份 SQL 副本。
  const last = {};
  for (const e of events) {
    const parents = e.consumer ? [] : after[e.flow].parents.map(id => last[id]);
    inputs.set(e, parents);
    last[e.flow] = e;
    for (const id of [e.body, e.cte, e.output].filter(Boolean)) owners[id] = e;
    const source = nodes[e.output].source;
    if (nodes[source].table) owners[source] = e;
    if (type(e) === "wcc") {
      replacements[parents[0].output] = source;
      owners[source] = e;
    }
  }
  owners[root] = first("wrd_1");
  const rawLink = id => link("sql-" + (replacements[id] || id), replacements[id] || id);
  const eventLink = e => link(key(e), `${e.flow} · ${e.output}`);
  const consumer = e => events.find(next => inputs.get(next).includes(e));
  const definitions = events.filter(e => e.cte);
  $("cte-index").innerHTML = table(["共享算子", "定义体 → WITH 定义", "各次读取 → 使用方"], definitions.map(e => [
    link(e.flow, e.flow), `${rawLink(e.body)} → ${rawLink(e.cte)}　${code(nodes[e.cte].alias)}`,
    `<div class="reads">${events.filter(r => r.flow === e.flow).map(r => link(key(r), `${r.output} → ${consumer(r).flow}`)).join("")}</div>`
  ]));
  $("sql-stats").innerHTML = table(["阶段", "SQL 节点", "SELECT", "投影列合计"],
    stages.map(s => [s.stage, s.nodes, s.selects, s.columns]));

  // 这些行号指向随本次快照保存的带注释 PostgreSQL 文本，可能有多层投影合并在一处。
  const sqlRanges = {
    rss_10001:[8,14], sma_10001:[7,14], ctr_0:[100,101], rss_10004:[21,28], sma_10002:[20,28],
    pfe_0:[22,24], jso_0:[103,106], pfe_1:[89,92], wcc_0:[108], pfe_2:[109,112], am_0:[81,84], cm_7:[84],
    ctr_1:[50,51], pfe_3:[46,49], wcc_1:[53], pfe_4:[54,57], am_1:[37,40], cm_8:[31,40],
    cao_2:[114,127], cm_9:[63,66], cm_10:[148,156], ctr_8:[207,208], pfe_19:[22,24], jso_5:[210,213],
    pfe_20:[192,197], wcc_7:[215], pfe_21:[216,219], am_6:[182,187], cm_15:[137,139],
    ctr_4:[303,304], pfe_11:[22,24], jso_3:[306,309], pfe_12:[292,295], wcc_4:[311], pfe_13:[312,315],
    am_4:[284,287], rss_10000:[275,276], as_0:[275,277], pfe_14:[275,277], ctr_5:[275,277],
    pfe_15:[275,277], jts_0:[316,318], ctr_6:[319], wcc_5:[321], cm_13:[252], cao_3:[132,141],
    obl_1:[336,337], wrd_1:[131,141],
    "return-13":[50], "return-23":[166], "return-24":[207], "return-26":[211],
    "return-34":[236], "return-35":[303], "return-37":[307]
  };

  function explain(e) {
    const {flow, output, body, consumer: next} = e;
    const n = nodes[body || output];
    const parents = inputs.get(e);
    const incoming = parents.map(p => p.output);
    const aliases = n.columns.map(c => c[0]);
    const measures = aliases.filter(a => a.startsWith("__"));
    const metrics = after[flow].metrics;
    if (next) {
      const origin = first(flow);
      return [
        `${next} 再次请求 ${flow}。get_output_data_set 在 _node_to_output_data_set 中找到首次返回的 ${origin.output}，直接走 with_copied_sql_node()。`,
        `本次复用 instance_set，复制的是读取 ${nodes[origin.cte].alias} 的 SQL 子图。新 SELECT 为 ${output}，表引用为 ${n.source}。不用再调用 accept、重建 ${origin.body} 或新增 WITH 定义。`
      ];
    }
    switch (type(e)) {
      case "rss":
        return [
          `这是叶子，直接从 node.data_set 取得已有的语义实例和源查询，复制 SELECT。FROM 指向 ${n.source}，对应物理表 ${nodes[n.source].table}。`,
          {
            rss_10001:"line_amount 和 quantity 对应 __gross_revenue、__units_sold。两种订单行数都先记为常量 1，ordered_at 截断到日得到 ordered_on__day。",
            rss_10004:"created_at 按日截断得到 registered_on__day。user_id 对应实体 user，region 和 is_vip 提供地区与 VIP 维度。__user_signups 每行先取 1。",
            rss_10000:"日期列 ds 映射为 ds__day，同时还携带周、月等时间列。后面的 as_0 先把日列名对齐到报表的时间键。"
          }[flow]
        ];
      case "sma": {
        const day = flow === "sma_10001" ? "ordered_on" : "registered_on";
        return [
          `按聚合时间维度 ${day} 匹配指标输入，保留需要的实例，再为匹配的时间粒度生成统一的 metric_time 实例。日粒度直接引用 ${day}__day AS metric_time__day。`,
          flow === "sma_10001" ? "三个订单分支都按下单日过滤。它们共用这一份日列，日期限制留给后面的 ctr 节点。" :
            "注册分支按注册日过滤。另三处用它补用户维度，只选实体和属性，不会要求用户必须在下单日注册。"
        ];
      }
      case "ctr":
        return [
          `从上游 instance_set 找到时间约束对应的日列，用当前表别名构造 BETWEEN，写入 ${body}.where。透传 ${aliases.length} 列，范围包含 1 月 1 日和 1 月 7 日。`,
          {ctr_1:"这里的 metric_time 来自用户的注册日。", ctr_5:"这里过滤日历日期，限制补齐范围。",
            ctr_6:"关联完成后再次限制输出日，取的是时间脊一侧的日期。"}[flow] ||
            `这里的 metric_time 来自订单的下单日。下游 ${consumer(e).flow} 再通过 user 键取用户属性。`
        ];
      case "pfe":
        return [
          `按 include_specs 从 ${incoming[0]} 的 ${nodes[incoming[0]].columns.length} 列里保留 ${aliases.length} 列，重新绑定列名。此处只投影，group_bys 为空。`,
          aliases.includes("user") ? `保留 user、region、vip_flag，作为 ${consumer(e).flow} 的右表。注册时间和注册数都用不上。` :
          aliases.length === 1 ? (flow === "pfe_14" ? "只留下已改名的日列，交给 ctr_5 做时间过滤。" : "再次确认时间脊只输出日列，交给 jts_0 用作左表。") :
          `保留 ${measures.join("、")} 和日、地区、VIP 三个键。${type(consumer(e)) === "am" ?
            "这里过滤用的维度恰好也是分组键，所以列数不变。下一层按这些键聚合。" : "这两个用户属性既参与下一步过滤，也会保留到分组。"}`
        ];
      case "jso":
        return [
          `先取左侧订单 ${incoming[0]}，再取右侧用户 ${incoming[1]}。SqlPlanJoinBuilder 解析两边的 user 实体列，构造 ${n.joins[0].kind}，条件是 ${n.joins[0].condition}。`,
          `保留左侧的实体键，右侧属性带上 user 路径，region → user__region，vip_flag → user__vip_flag。左侧 48 列加两个属性得到 50 列。下游 ${consumer(e).flow} 再选本分支需要的输入。`
        ];
      case "wcc":
        return [
          `读取 ${incoming[0]}。ColumnAliasRenamer 先重建内层投影 ${n.source}，例如 ${measures[0]} 暂用 ${measures[0].slice(2)}。这两个编号表示替换关系，不会形成两个串联的 SELECT。`,
          `外层 ${body} 用 WHERE 要求地区为 east 或 west 且 VIP 为真，再把输入别名恢复为双下划线形式。${flow === "wcc_5" ? "这一步在补日期之后。右侧没有匹配、维度为 NULL 的行可能在这里被筛掉。" : "地区和 VIP 仍需输出，后面要按它们分组。"}`
        ];
      case "am":
        return [
          `读取 ${incoming[0]} 的未聚合输入 ${measures.join("、")}，把 SimpleMetricInputInstance 的状态从 NON_AGGREGATED 改到 COMPLETE，并更新列名和空值填充信息。`,
          `CreateAggregatedSimpleMetricInputsTransform 查指标定义的 agg，生成 ${measures.length} 个 SUM，剩下的日、地区、VIP 写进 group_bys。${flow === "am_6" ? "三种输入共用同一次分组，金额加 line_amount，件数加 quantity，行数加每行的 1。" : "源头给每行赋值 1，求和就能统计该组的行数。"}`
        ];
      case "cm":
        if (flow === "cm_9") return [
          "从同一行取 order_lines 和 user_signups，创建 SqlRatioComputationExpression。输出保留三键与 orders_per_signup。",
          "这里保存分子、分母的表达式结构。下面展示的是 PostgreSQL 渲染结果，NULLIF 保护零分母，CAST 让计算使用浮点除法。"
        ];
        if (flow === "cm_10") return [
          "从 cm_9 的首次读取取得 orders_per_signup，在当前查询作用域内以 SqlStringExpression 表达派生公式 orders_per_signup * 100。",
          "这一层输出 signup_index 加三个键。最终报表还要单独展示比值，所以下一次返回会再次读取 cm_9。"
        ];
        return [
          `读取已完成聚合的 SimpleMetricInputInstance，按指标定义创建 MetricInstance，输出 ${metrics.join("、")} 和三个分组键。`,
          flow === "cm_13" ? "对本层仍存在的行用 COALESCE(__calendar_order_lines, 0) 填空。被上一步 WHERE 排除的行不会重新出现。" :
            `例如 __${metrics[0]} 以列引用形式输出为 ${metrics[0]}。SUM 已经在 ${parents[0].flow} 完成，这里无需再次分组。`
        ];
      case "cao":
        return [
          `校验 ${parents.length} 个父结果的 linkable_specs 相同。以 ${n.source} 为 FROM，其余 ${n.joins.length} 路依次 FULL OUTER JOIN，键是日、地区、VIP。${flow === "cao_2" ? "分子和分母来自不同事实，需先对齐才能相除。" : "五路分别提供指数、比值、三项订单指标、注册数和日历订单行数。"}`,
          "COALESCE 合并各侧的键，供后续关联和输出。NULL 键可能让同组拆成多行，所以按合并键再分组，用 MAX 取回各路已算好的值。这里的 MAX 和源头的 SUM 职责不同。"
        ];
      case "as":
        return ["按别名映射把 ds__day 绑定为 metric_time__day，更新语义实例及 SELECT 的输出列名。", "日期的值来自原列。其他粒度暂时保留，pfe_14 会把 11 列收窄成 1 列。"];
      case "jts":
        return [
          `返回顺序是聚合结果 ${incoming[0]} 在前，时间脊 ${incoming[1]} 在后。构造 SQL 时选择 ${n.source} 作为 FROM，${n.joins[0].source} 放到 LEFT OUTER JOIN 右边。`,
          "用 metric_time__day 等值关联。输出日取左侧，地区、VIP 和行数取右侧。只有日期没有用户维度组合的行还要经过 wcc_5 的过滤。"
        ];
      case "obl":
        return ["把排序 spec 解析为上游输出列，依次按日期升序、金额降序、地区升序。", "将三个 order_bys 和 limit=20 放在合并后的查询上。限制的是整张报表，十列的语义保持不变。"];
      case "wrd":
        return [
          `从 ${incoming[0]} 取排序后的十列。按 INPUT_ORDER 输出地区、日期、VIP 和请求的七个指标。本次 visit 先把 ${output} 交给转换器。`,
          `转换器保留它的 FROM 和列，挂上四个 cte_sources，重建为 ${root}。这是初始 SQL 图的根。SQL 优化后 SqlPlan.render_node 为 ${final}，再由渲染器生成文本。`
        ];
    }
  }

  // 只把表达式渲染成文本，保留 SQL 父节点编号，便于和图逐一核对。
  function sqlOutline(id) {
    const n = nodes[id];
    if (n.table) return n.table;
    if (!n.columns) return `${n.alias} AS ( ${n.parents[0]} )`;
    const chunks = [];
    if (n.with_ctes.length) chunks.push("WITH " + n.with_ctes.join(", "));
    chunks.push("SELECT\n  " + n.columns.map(([name, , expr]) => `${expr} AS ${name}`).join(",\n  "));
    chunks.push(`FROM ${n.source} AS ${n.alias}`);
    for (const j of n.joins) chunks.push(`${j.kind} ${j.source} AS ${j.alias}\n  ON ${j.condition}`);
    if (n.where) chunks.push("WHERE " + n.where);
    if (n.group.length) chunks.push("GROUP BY " + n.group.join(",\n         "));
    if (n.order.length) chunks.push("ORDER BY " + n.order.join(", "));
    if (n.limit != null) chunks.push(`LIMIT ${n.limit}`);
    return chunks.join("\n");
  }

  const pre = text => `<pre><code>${esc(text)}</code></pre>`;
  function fields(n) {
    return `<div class="fields">${[
      ["select_columns", n.columns.length], ["from_source", n.source], ["join_descs", n.joins.length],
      ["where", n.where ? "有" : ""], ["group_bys", n.group.length], ["order_bys", n.order.length],
      ["limit", n.limit], ["cte_sources", n.with_ctes.length]
    ].filter(([, value]) => value).map(([k,v]) => `<code>${k} <b>${v}</b></code>`).join("")}</div>`;
  }

  function renderList() {
    const search = $("search").value.trim().toLowerCase();
    const current = location.hash.slice(1);
    $("event-list").innerHTML = events.map((e, i) => {
      const {flow, method, body, cte, output, consumer} = e;
      const haystack = [flow, label(e), method, body, cte, output, consumer, after[flow].type, ...after[flow].metrics].join(" ");
      if (!haystack.toLowerCase().includes(search)) return "";
      return `<a href="#${key(e)}" ${current === key(e) ? 'aria-current="step"' : ""}>
        <span>${String(i+1).padStart(2,"0")}</span><b>${flow}</b><em class="${consumer ? "copy" : ""}">${label(e)}</em></a>`;
    }).join("") || "<p>未找到匹配项，请换个关键词。</p>";
    const cur = $("event-list").querySelector("[aria-current]");
    if (cur) $("event-list").scrollTop = cur.offsetTop - $("event-list").clientHeight / 2 + cur.offsetHeight / 2;
  }

  function pythonSource(e) {
    const [start, source] = sources[e.method || "get_output_data_set"];
    const seen = new Set(e.executed);
    const rows = source.map((line, offset) => {
      const number = start + offset;
      return `<span data-line="${number}" class="${seen.has(number) ? "ran" : ""}"><i>${number}</i>${esc(line)}</span>`;
    });
    return `<details id="python">
      <summary>查看 Python 源码 · 本次记录到 ${seen.size} 个执行行</summary>
      <p>绿色标出这次调用触发的 Python 行事件。同一行执行多次只标一次。浅色行保留上下文，跨行表达式可能只标出其中几行。</p>
      <pre class="src-lines"><code>${rows.join("")}</code></pre>
      <div class="links"><a href="${sourceDir}/dataflow_to_subquery.py#L${e.line}" target="_blank" rel="noopener">dataflow_to_subquery.py · L${e.line} ↗</a>
      ${e.method ? `<a href="${sourceDir}/dataflow_to_cte.py#L146" target="_blank" rel="noopener">外层分派 · L146 ↗</a>` : ""}</div></details>`;
  }

  function renderLesson(e) {
    const i = events.indexOf(e);
    const {flow, body, output, cte, method} = e;
    const main = body || output;
    const n = nodes[main];
    const parents = inputs.get(e);
    const others = events.filter(r => r.flow === flow && r !== e);
    const from = e.consumer ? eventLink(first(flow)) :
      parents.length ? parents.map(eventLink).join("") : code(nodes[n.source].table);
    const next = consumer(e);
    const [start, end = start] = sqlRanges[key(e)];
    const actual = lines.slice(start-1, end).map((s, offset) => `${start+offset}  ${s}`).join("\n");
    const rows = n.columns.map(([alias, exprType, expression]) => {
      const [, kind, state] = instances[flow].find(([col]) => col === alias);
      return [code(alias), `${code(kind)}${state ? `<br><strong>${state}</strong>` : ""}`, code(exprType), code(expression)];
    });
    const line = e.consumer ? 232 : e.line;
    const step = (offset, title) => events[i+offset] ? `<a class="btn-ghost" href="#${key(events[i+offset])}">${title}</a>` : "";
    $("lesson").innerHTML = `
      <div class="lesson-head">
        <div><small>返回 ${i+1} / ${events.length}　·　${after[flow].type}</small>
          <h1>${flow}　${label(e)}</h1></div>
        <div class="links">${step(-1,"← 上一步")}${step(1,"下一步 →") || '<a class="btn-primary" href="#graph">查看全图 →</a>'}</div>
      </div>
      <div class="panel how">
        <div class="flow-line">
          <div><small>${e.consumer ? "缓存中的首次返回" : parents.length ? "上游 SqlDataSet" : "物理表"}</small>${from}</div>
          <b>→</b><div><small>${method ? "分派到基类方法" : "命中父结果缓存"}</small>
            <button id="jump-code">${method || "get_output_data_set"}<br>L${line} · 查看执行行 ↓</button></div>
          <b>→</b><div><small>返回 SqlDataSet</small><strong>${output} · ${n.columns.length} 列</strong>
            ${next ? `<span>交给 ${link(key(next), next.flow)}</span>` : "交给转换器"}</div>
        </div>
        ${explain(e).map((s, k) => `<p class="note"><b>${k+1}</b><span>${esc(s)}</span></p>`).join("")}
        ${cte ? `<p class="callout">基类返回 ${rawLink(body)}，CTE Visitor 将其包装成 ${rawLink(cte)}，别名 ${code(nodes[cte].alias)}。本次交给下游的是读取该别名的 ${rawLink(output)}。</p>` : ""}
        ${replacements[output] ? `<p class="callout">${code(output)} 是本次的真实返回值。${flow === "wrd_1" ? "挂上 WITH" : "后续改列名"} 后，初始计划中对应位置为 ${rawLink(output)}。</p>` : ""}
        <div class="links"><a class="btn-primary" href="#sql-${replacements[main] || main}">定位 SQL 图 · ${replacements[main] || main} →</a>
          <a href="./index.html#after-${flow}">查看数据流上游</a>
          ${others.length ? "同一算子的其他读取　" + others.map(r => link(key(r), r.output)).join("") : ""}</div>
        ${pythonSource(e)}
      </div>
      <section class="panel query">
        <h2>${cte ? "定义体" : "本次返回"}　${main} · SqlSelectStatementNode</h2>
        ${fields(n)}
        <p>SQL 结构简写。表达式按 PostgreSQL 展示，FROM 和 JOIN 保留节点编号，便于核对父边。此片段不能独立执行。</p>
        ${pre(sqlOutline(main))}
        ${cte ? `<details><summary>展开 CTE 读取层 ${output} · 返回给 ${next.flow}</summary>${pre(sqlOutline(output))}</details>` : ""}
        <details ${rows.length <= 10 ? "open" : ""}><summary>instance_set 与${cte ? "定义体" : "本层"}表达式逐列对照 · ${rows.length} 列</summary>
          ${table(["输出列", "语义实例 / 聚合状态", "表达式类型", "表达式"],rows)}
        </details>
      </section>
      <section class="panel query"><h2>最终 SQL · L${start}${end !== start ? "–" + end : ""}</h2>
        <p>O5 优化会裁列、合并子查询和简化别名。以下是这一步在最终文本中的相关片段，多层可能落在同一段。</p>
        ${pre(actual)}
        <div class="links"><a href="./case-10.sql" target="_blank" rel="noopener">打开完整 SQL ↗</a>${next ? `下一位使用者　${eventLink(next)}` : link("final","查看 O5 根节点")}</div>
      </section>`;
    $("jump-code").onclick = () => {
      $("python").open = true;
      const focusLine = e.executed.find(n => [232, 651, 677, 697].includes(n)) || e.executed[0];
      const row = $("python").querySelector(`[data-line="${focusLine}"]`);
      const scroll = $("python").querySelector("pre");
      scroll.scrollTop = row.offsetTop - 90;
      $("python").scrollIntoView({block:"start"});
    };
    if (!$("event-list").querySelector(`[href="#${key(e)}"]`)) $("search").value = "";
    renderList();
  }

  let plan = root;
  let branch = "all";
  let focusId = root;
  let fit = true;
  const sqlKey = id => (plan === root ? "sql-" : "o5-") + id;
  const sqlLink = id => link(sqlKey(id), id);
  const ctes = () => nodes[plan].with_ctes;
  const definition = alias => ctes().find(id => nodes[id].alias === alias);

  function caption(id) {
    const n = nodes[id];
    if (n.table) return n.table.split(".").pop();
    if (!n.columns) return n.alias;
    if (id === plan) return "报表 · WITH × 4";
    if (plan === root) {
      const e = owners[id];
      if ((e.cte && id === e.output) || e.consumer) return "读取 CTE";
      if (type(e) === "wcc" && id !== e.body) return "内层改名";
      return label(e);
    }
    if (n.joins.length) return n.joins[0].kind.startsWith("FULL") ? "对齐聚合结果" :
      n.joins[0].condition.includes("metric_time") ? "补日期 + 过滤" : "关联用户维度";
    if (n.group.length) return "过滤 + 聚合";
    if (n.where) return n.where.includes("BETWEEN") ? "限制日期" : "业务过滤";
    if (n.description.includes("Compute")) return "计算指标";
    if (n.description.includes("Metric Time")) return "统一指标时间";
    return "读取 CTE";
  }

  function layout() {
    const positions = new Map();
    let leaves = 0;
    // 两份快照中每次读取都有自己的表引用。按叶子分配横向空间，按最长上游路径对齐纵向层级。
    function place(id) {
      const parents = nodes[id].parents.filter(p => branch !== "main" || !ctes().includes(p)).map(place);
      const level = parents.length ? Math.max(...parents.map(p => p.level)) + 1 : 0;
      const x = !parents.length ? 108 + 136 * leaves++ : parents.length % 2 ?
        parents[(parents.length - 1) / 2].x : (parents[0].x + parents[parents.length-1].x) / 2;
      const pos = { id, parents, level, x, y: 68 + 100 * level };
      positions.set(id, pos);
      return pos;
    }
    const base = place(ctes().includes(branch) ? branch : plan);
    return { positions, base, width: Math.max(460, 136 * leaves + 52), height: base.y + 82 };
  }

  function draw({positions, base, width, height}) {
    const heading = `${plan === root ? "初始 SQL 计划" : "O5 优化后"}　·　${positions.size} 个节点　·　${base.level+1} 层`;
    let grid = `<text x="16" y="29" class="plot-title">${heading}</text>`;
    if (width > 760) grid += '<text x="305" y="29">实线　FROM / JOIN　　 虚线　WITH 定义　　 绿色　表引用　　 蓝色　SELECT　　 橙色　CTE</text>';
    for (let i = 0; i <= base.level; ++i) {
      const y = 51 + i * 100;
      grid += `<path class="grid" d="M0 ${y} H${width}"/><text x="9" y="${y+56}">L${i+1}</text>`;
    }
    let wires = "", cards = "";
    for (const {id, parents, x, y} of positions.values()) {
      const n = nodes[id];
      parents.forEach((p,i) => {
        const offset = i - (parents.length-1)/2;
        const port = x + offset * 106 / parents.length;
        const turn = y - 29 + Math.abs(offset) * 4;
        const cte = ctes().includes(p.id);
        wires += `<path class="wire${cte ? " def" : ""}${id === focusId || p.id === focusId ? " hot" : ""}"
          d="M${p.x} ${p.y+64} V${turn} H${port} V${y-4}" marker-end="url(#arrow)"/>`;
      });
      const kind = n.table ? "table-ref" : n.columns ? "select-ref" : "cte-ref";
      cards += `<a href="#${sqlKey(id)}" data-id="${id}" class="card ${kind}${focusId === id ? " picked" : ""}" transform="translate(${x},${y})">
        <title>${esc(n.description || caption(id))}</title><rect x="-60" width="120" height="64" rx="8"/>
        <text y="18" class="node-name">${id}</text><text y="36">${esc(caption(id))}</text>
        <text y="53" class="owner">${plan === root ? owners[id].flow : n.columns ? n.columns.length + " 列" : n.table ? "表引用" : "WITH"}</text></a>`;
    }
    const scroll = $("scroll");
    const scale = fit ? Math.min(1, scroll.clientWidth / width, scroll.clientHeight / height) : 1;
    $("scale").textContent = fit ? "原始大小" : "适应画布";
    $("plot").style.width = width * scale + "px";
    $("plot").innerHTML = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${width} ${height}" width="${width*scale}" height="${height*scale}" aria-label="${heading}">
      <defs><marker id="arrow" markerWidth="7" markerHeight="7" refX="4" refY="3" orient="auto"><path d="M0 0 L6 3 L0 6 Z" fill="var(--muted)"/></marker></defs>
      ${grid}${wires}${cards}</svg>`;
    return scale;
  }

  function inspect(id) {
    const n = nodes[id];
    const e = owners[id];
    const refs = n.table ? definition(n.table) : null;
    const back = n.columns || n.table ? [] : Object.keys(nodes).filter(k => nodes[k].table === n.alias);
    const rows = n.columns ? [["FROM", n.source], ...n.joins.map(j => [j.kind, j.source]), ...n.with_ctes.map(k => ["WITH", k])] :
      n.parents.map(p => ["定义体",p]);
    $("object").innerHTML = `<small>${n.type}</small><h2>${id}　${caption(id)}</h2>
      ${e ? `<div class="links">${link(key(e), `查看 ${e.flow} 的${e.consumer ? "缓存读取" : "转换"} →`)}</div>` : ""}
      ${n.description ? `<p class="descr">${esc(n.description)}</p>` : ""}
      ${refs ? `<p>按表名读取 ${sqlLink(refs)}。这条引用没有上游父边，定义挂在根的 WITH 列表中。</p>` : ""}
      ${back.length ? `<p>按别名找到 ${back.length} 个读取位置</p><div class="links">${back.map(sqlLink).join("")}</div>` : ""}
      ${rows.length ? `<div class="parents">${rows.map(([role,p]) => `<div><span>${role}</span>${sqlLink(p)}</div>`).join("")}</div>` : ""}
      ${n.columns ? fields(n) : ""}
      <p>${n.columns ? "SQL 结构简写，保留父节点编号" : n.table ? "引用名称" : "CTE 结构"}</p>
      ${pre(sqlOutline(id))}`;
    $("object").scrollTop = 0;
  }

  function renderGraph() {
    let graph = layout();
    if (!graph.positions.has(focusId)) {
      branch = "all";
      graph = layout();
    }
    const isRaw = plan === root;
    $("graph-title").textContent = isRaw ? "初始计划 · 77 个 SQL 节点" : "O5 优化后 · 42 个 SQL 节点";
    $("large-graph").href = "./diagrams/" + (isRaw ? "08-sql-initial" : "09-sql-o5") + ".png";
    $("graphs").children[0].classList.toggle("active", isRaw);
    $("graphs").children[1].classList.toggle("active", !isRaw);
    const parts = [["all","全图"],["main","主查询"],...ctes().map(id => [id, nodes[id].alias])];
    $("subtrees").innerHTML = parts.map(([id, title]) =>
      `<button data-part="${id}" aria-pressed="${branch === id}">${title}</button>`).join("");
    const scale = draw(graph);
    inspect(focusId);
    const pos = graph.positions.get(focusId);
    const box = $("scroll");
    box.scrollLeft = pos.x * scale - box.clientWidth / 2;
    box.scrollTop = (pos.y + 32) * scale - box.clientHeight / 2;
  }

  function route() {
    const hash = location.hash.slice(1);
    const event = jumps[hash];
    const objectId = hash.replace(/^(sql|o5)-/, "");
    const full = hash === "graph" || hash === "final";
    const view = event ? "trace" : full || nodes[objectId] ? "graph" : "guide";
    for (const name of ["guide","trace","graph"]) {
      $(name+"-view").hidden = name !== view;
      $("open-"+name).classList.toggle("active", name === view);
    }
    if (view === "trace") {
      $("open-trace").href = "#" + hash;
      renderLesson(event);
    }
    if (view === "graph") {
      const newPlan = hash === "final" || hash.startsWith("o5-") ? final : root;
      if (full || plan !== newPlan) branch = "all";
      fit = full;
      plan = newPlan;
      focusId = full ? plan : replacements[objectId] || objectId;
      renderGraph();
    }
    window.scrollTo(0, 0);
  }

  $("scale").onclick = () => {
    fit = !fit;
    renderGraph();
  };
  window.addEventListener("resize", () => {
    if (!$("graph-view").hidden) renderGraph();
  });
  $("subtrees").addEventListener("click", ev => {
    const btn = ev.target.closest("button");
    if (!btn) return;
    branch = btn.dataset.part;
    const id = ctes().includes(branch) ? branch : plan;
    const next = "#" + sqlKey(id);
    if (location.hash === next) route();
    else location.hash = next;
  });
  $("search").addEventListener("input", renderList);
  function theme(name) {
    document.documentElement.dataset.theme = name;
    $("theme").textContent = name === "dark" ? "浅色" : "深色";
    try { localStorage.setItem("mf_dag_theme", name); } catch {}
  }
  let saved;
  try { saved = localStorage.getItem("mf_dag_theme"); } catch {}
  theme(saved === "dark" ? "dark" : "light");
  $("theme").onclick = () => theme(document.documentElement.dataset.theme === "dark" ? "light" : "dark");
  window.addEventListener("hashchange", route);
  route();
})();
