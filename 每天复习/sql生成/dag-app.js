"use strict";

(() => {
  const { nodes: meNodes, before, after, sql } = window.CASE10;
  const sqlLines = sql.trimEnd().split("\n");
  const $ = id => document.getElementById(id);
  const esc = s => String(s).replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");

  // =========================================================================
  // 1. 业务与语义知识库（8 个指标节点 + 13 种数据流算子）
  // =========================================================================
  const ME_INFO = {
    tpl_0: {
      biz: "最终报表",
      short: "报表 (7指标)",
      en: "top_level_query",
      cat: "cat-metric-root",
      catLabel: "顶层报表出口",
      layer: "L1 · 顶层请求",
      formula: "3 个分组列 + 7 个指标列",
      what: "汇总用户点名要求的全部 7 个指标（2 个派生 + 5 个原子），形成整张报表的数据需求入口。",
      bizWhy: "区分“报表要展示哪些列”和“公式计算需要哪些中间值”。即使比值和两个计数已被公式内部引用，只要报表点名展示，顶层也会直接连向它们并共享同一份结果。",
      expandRule: "多输入顶层节点：先收集 7 个已完成分支，用 CombineAggregatedOutputs (cao_1) 按 (日期, 地区, VIP) 对齐成宽表，外层再追加排序限行 (obl_0) 与输出 (wrd_0)。",
      expandChain: ["cm_3", "cm_2", "cm_4", "cm_5", "cm_0", "cm_1", "cm_6", "cao_1", "obl_0", "wrd_0"],
      afterEnd: "cao_3",
      sqlRange: [131, 141],
    },
    drv_1: {
      biz: "注册指数",
      short: "注册指数",
      en: "signup_index",
      cat: "cat-metric-drv",
      catLabel: "单输入派生指标",
      layer: "L2 · 二次派生",
      formula: "orders_per_signup × 100",
      what: "在「订单注册比」的结果基础上乘以 100，将比值放大成更易读的指数指标。",
      bizWhy: "公式只引用了比值这一列，不需要越过比值再去连明细数和注册数。因此展开成数据流时只有 1 个上游输入，无需额外 Combine，直接在原行上叠加一层计算节点即可。",
      expandRule: "单输入派生模板：仅收到 1 个上游分支 [cm_2]，跳过 Combine 对齐，直接创建 ComputeMetricsNode (cm_3) 套用 ×100 表达式。",
      expandChain: ["cm_2", "cm_3"],
      afterEnd: "cm_10",
      sqlRange: [145, 150],
    },
    drv_0: {
      biz: "订单注册比",
      short: "订单注册比",
      en: "orders_per_signup",
      cat: "cat-metric-drv",
      catLabel: "双输入比值指标",
      layer: "L3 · 比值派生",
      formula: "order_lines ÷ user_signups",
      what: "用同分组（同一天、同一地区、VIP）的「订单明细数」除以「用户注册数」，衡量订单活跃度与新客规模的比值。",
      bizWhy: "分子来自订单表（按订单日）、分母来自用户表（按注册日），两张事实表粒度完全不同，绝不能明细直接 JOIN（会扇出翻倍）。必须各自先聚合到相同粒度，再用 FULL OUTER JOIN 对齐后相除，并自动加 NULLIF 防除零。",
      expandRule: "多输入派生模板：收到 2 个上游分支 [cm_0, cm_1]，先创建 CombineAggregatedOutputsNode (cao_0) 按三列分组键对齐，再创建 ComputeMetricsNode (cm_2) 做安全除法。",
      expandChain: ["cm_0", "cm_1", "cao_0", "cm_2"],
      afterEnd: "cm_9",
      sqlRange: [62, 67],
    },
    smp_0: {
      biz: "订单明细数",
      short: "订单明细数",
      en: "order_lines",
      cat: "cat-metric-smp",
      catLabel: "原子指标（订单表）",
      layer: "L4 · 基础原子指标",
      formula: "SUM(1) · order_detail",
      what: "统计符合条件的订单明细行数（每行贡献 1，按组求和）。同时供给「订单注册比」作分子和「最终报表」直接展示。",
      bizWhy: "订单表里没有用户的地区和 VIP 属性，必须通过 user_id 左连接用户表补齐维度后，再做 WHERE 过滤和 GROUP BY 聚合。因它同时被比值和报表引用，在依赖图和优化前数据流中被共享复用。",
      expandRule: "原子指标 5 步取数流（需补维）：读订单表(限日期) + 读用户表(取维度) → 按 user 左关联 (jso_0) → 选列 → 过滤 → 定粒度 → 聚合 (am_0) → 输出 (cm_0)。",
      expandChain: ["rss_10001", "sma_10001", "ctr_0", "jso_0", "pfe_1", "wcc_0", "pfe_2", "am_0", "cm_0"],
      afterEnd: "cm_15",
      sqlRange: [80, 86],
    },
    smp_1: {
      biz: "注册数",
      short: "注册数",
      en: "user_signups",
      cat: "cat-metric-smp",
      catLabel: "原子指标（用户表）",
      layer: "L4 · 基础原子指标",
      formula: "SUM(1) · user",
      what: "按注册日期（created_at）、地区和 VIP 统计用户注册记录数。同时供给「订单注册比」作分母和「最终报表」直接展示。",
      bizWhy: "用户表本身就包含 region 和 is_vip，无需 JOIN 其他维表，单表即可完成日期限制、过滤和聚合。优化后提取为公共 CTE (cm_8_cte)，供比值与顶层报表共享。",
      expandRule: "原子指标单表取数流（无需补维）：读用户表 → 映射注册日 → 限日期 (ctr_1) → 跳过 Join → 选列 → 过滤 → 定粒度 → 聚合 (am_1) → 输出 (cm_1)。",
      expandChain: ["rss_10004", "sma_10002", "ctr_1", "pfe_3", "wcc_1", "pfe_4", "am_1", "cm_1"],
      afterEnd: "cm_8",
      sqlRange: [35, 42],
    },
    smp_2: {
      biz: "收入",
      short: "收入",
      en: "gross_revenue",
      cat: "cat-metric-smp",
      catLabel: "原子指标（订单表）",
      layer: "L4 · 基础原子指标",
      formula: "SUM(line_amount) · order_detail",
      what: "对符合条件的订单明细金额 line_amount 按组求和，并作为最终报表的次级降序排序依据。",
      bizWhy: "在依赖层与销量/明细数无数学依赖，因此优化前先独立建链保证逻辑简洁；到优化阶段，SOURCE_SCAN 发现它与销量、明细数同源同过滤，直接合进公共订单主干 cm_15 一次扫表算出。",
      expandRule: "原子指标 5 步取数流（需补维）：结构与订单明细数完全一致，仅输入列换成 line_amount，产出 am_2 → cm_4；优化后合并进 cm_15。",
      expandChain: ["rss_10001", "sma_10001", "ctr_2", "jso_1", "pfe_6", "wcc_2", "pfe_7", "am_2", "cm_4"],
      afterEnd: "cm_15",
      sqlRange: [181, 188],
    },
    smp_3: {
      biz: "销量",
      short: "销量",
      en: "units_sold",
      cat: "cat-metric-smp",
      catLabel: "原子指标（订单表）",
      layer: "L4 · 基础原子指标",
      formula: "SUM(quantity) · order_detail",
      what: "对符合条件的订单明细商品件数 quantity 按组求和，反映实际售出商品数量（区别于明细行数）。",
      bizWhy: "构建阶段采用“一指标一线”的分治策略，先按自身输入表达式独立展开；优化阶段第 1 次合并即与收入合为 cm_14，随后再合入明细数成为 cm_15。",
      expandRule: "原子指标 5 步取数流（需补维）：结构与收入完全一致，仅输入列换成 quantity，产出 am_3 → cm_5；优化后合并进 cm_15。",
      expandChain: ["rss_10001", "sma_10001", "ctr_3", "jso_2", "pfe_9", "wcc_3", "pfe_10", "am_3", "cm_5"],
      afterEnd: "cm_15",
      sqlRange: [181, 188],
    },
    smp_4: {
      biz: "日历订单数",
      short: "日历订单数",
      en: "calendar_order_lines",
      cat: "cat-metric-smp",
      catLabel: "日历补零原子指标",
      layer: "L4 · 基础原子指标",
      formula: "SUM(1) + 时间脊 + COALESCE(0)",
      what: "统计订单明细数，并在聚合之后关联时间脊（日历表）补齐缺失日期，最终用 COALESCE 将空值补为 0。",
      bizWhy: "普通聚合会漏掉当天无订单的日期；因此在聚合后多接 3 步（时间脊左关联 → 收窄日期 → 重新过滤维度），也正因多了这 3 层结构，SOURCE_SCAN 无法将它与普通订单指标合并。",
      expandRule: "原子指标 + 时间脊扩展流：前 8 层与订单明细数一致得到 am_4，随后右路接入 mf_time_spine (pfe_15)，经 jts_0 → ctr_6 → wcc_5 → cm_6 补零输出。",
      expandChain: ["rss_10001", "ctr_4", "jso_3", "wcc_4", "am_4", "jts_0", "ctr_6", "wcc_5", "cm_6"],
      afterEnd: "cm_13",
      sqlRange: [252, 281],
    },
  };

  const OP_META = {
    rss: {
      name: "读源表",
      cls: "ReadSqlSourceNode",
      cat: "cat-src",
      catLabel: "数据准备",
      what: "从物理表（订单明细 / 用户 / 时间脊）读取语义模型声明的原始字段。",
      bizWhy: "所有数据流的起点；同一物理表在整张图中只建 1 个读源节点，供下游多条分支共享（SQL 层会进一步提成 CTE）。",
    },
    sma: {
      name: "时间映射",
      cls: "MetricTimeDimensionTransformNode",
      cat: "cat-src",
      catLabel: "数据准备",
      what: "把各表自己的业务时间字段（ordered_at / created_at）按天截断并统一映射为标准的 metric_time__day。",
      bizWhy: "业务查询只说“按天看”，不关心订单表叫 ordered_at、用户表叫 created_at；统一成 metric_time__day 才能让不同事实表在下游按天对齐。",
    },
    ctr: {
      name: "限制日期",
      cls: "ConstrainTimeRangeNode",
      cat: "cat-src",
      catLabel: "数据准备",
      what: "将当前分支的日期限定在 2024-01-01 至 2024-01-07 之间（WHERE BETWEEN）。",
      bizWhy: "谓词下推思想：尽早把无关历史数据挡在源头，大幅减少后续维表 JOIN 和聚合的数据量。",
    },
    as: {
      name: "日期别名",
      cls: "AliasSpecsNode",
      cat: "cat-src",
      catLabel: "数据准备",
      what: "将时间脊表的原始列 ds 映射为查询所需的标准时间规格 metric_time__day。",
      bizWhy: "让独立的日历表能用统一的列名与业务聚合结果做连接。",
    },
    jso: {
      name: "实体左关联",
      cls: "JoinOnEntitiesNode",
      cat: "cat-join",
      catLabel: "维表关联",
      what: "在聚合前通过实体键（user_id）对事实表与维表做 LEFT OUTER JOIN，补齐地区和 VIP 属性。",
      bizWhy: "订单明细表本身没有用户属性，必须先补齐维度才能按地区/VIP 过滤和分组；注意这里只按用户实体关联，不要求用户当天注册。",
    },
    pfe: {
      name: "选列定粒度",
      cls: "SelectorNode",
      cat: "cat-filter",
      catLabel: "选列裁剪",
      what: "精确控制流向下一步的字段集合（在关联前、过滤前、聚合前各收窄一次列）。",
      bizWhy: "过滤前要保留过滤用到的列；过滤后则裁掉只用于过滤、不用于分组的列和关联键 user，防止把 GROUP BY 粒度拆细。",
    },
    wcc: {
      name: "条件过滤",
      cls: "WhereFilterNode",
      cat: "cat-filter",
      catLabel: "条件过滤",
      what: "执行业务 WHERE 筛选条件（地区属于 east/west 且 VIP 为真）。",
      bizWhy: "在聚合前筛掉不符合条件的明细行（对于补完时间脊后新增的空维度行，还会在 wcc_5 再次检查维度过滤）。",
    },
    am: {
      name: "分组聚合",
      cls: "AggregateSimpleMetricInputsNode",
      cat: "cat-agg",
      catLabel: "分组聚合",
      what: "声明按当前保留的分组列 (日期, 地区, VIP) 对指标输入进行汇总聚合。",
      bizWhy: "逻辑层与实现解耦：节点本身不写死 SUM/COUNT，到 SQL 转换阶段再读取指标定义里的 agg 配置生成表达式；优化合并后，单个 am_6 可一次算出 3 个 SUM。",
    },
    jts: {
      name: "时间脊补日",
      cls: "JoinToTimeSpineNode",
      cat: "cat-join",
      catLabel: "日历补齐",
      what: "用时间脊表的连续 7 天作为左表，LEFT OUTER JOIN 已聚合的订单统计结果。",
      bizWhy: "如果某天没有订单，普通 GROUP BY 不会出现这一天；挂上时间脊才能把空日期保住，留给下游 COALESCE 补 0。",
    },
    cm: {
      name: "计算指标",
      cls: "ComputeMetricsNode",
      cat: "cat-agg",
      catLabel: "指标计算",
      what: "暴露标准化指标列（原子指标输出/补零，或派生指标套用除法/乘法公式）。",
      bizWhy: "是每个指标分支的“标准出口”。优化前一个 cm 只负责 1 个指标；SOURCE_SCAN 合并后，cm_15 一次同时输出收入、销量、明细数 3 个指标。",
    },
    cao: {
      name: "聚合对齐组合",
      cls: "CombineAggregatedOutputsNode",
      cat: "cat-combine",
      catLabel: "结果对齐",
      what: "把多条已经聚合到同粒度的分支用 FULL OUTER JOIN 按 (日期, 地区, VIP) 拼到同一行，并用 COALESCE 合并分组键。",
      bizWhy: "抗 Fan-out 扇出翻倍的核心算子！跨事实表指标绝不明细关联，而是各自聚合后再用 FULL OUTER JOIN 对齐，既防翻倍又允许单边缺数据。",
    },
    obl: {
      name: "排序与限行",
      cls: "OrderByLimitNode",
      cat: "cat-combine",
      catLabel: "报表出口",
      what: "对拼好的整张宽表按 日期↑、收入↓、地区↑ 排序，并截断保留前 20 行（LIMIT 20）。",
      bizWhy: "必须放在所有指标汇总完成之后！若提前在收入分支取 Top 20，会丢掉其他分支本来应该排进来的分组。",
    },
    wrd: {
      name: "结果输出",
      cls: "WriteToResultDataTableNode",
      cat: "cat-combine",
      catLabel: "报表出口",
      what: "整张数据流 DAG 的唯一终点（Sink），负责触发后续 SQL 计划转换、优化与渲染。",
      bizWhy: "所有优化器（SOURCE_SCAN）和 SQL Visitor 都从这个唯一终点出发，反向递归遍历整张有向无环图。",
    },
  };

  // =========================================================================
  // 2. 跨 DAG 精确映射
  // =========================================================================
  const BEFORE_MERGED_MAP = {
    ctr_2: "ctr_8", ctr_3: "ctr_8",
    pfe_5: "pfe_19", pfe_8: "pfe_19",
    jso_1: "jso_5", jso_2: "jso_5",
    pfe_6: "pfe_20", pfe_9: "pfe_20",
    wcc_2: "wcc_7", wcc_3: "wcc_7",
    pfe_7: "pfe_21", pfe_10: "pfe_21",
    am_2: "am_6", am_3: "am_6",
    cm_4: "cm_15", cm_5: "cm_15",
  };
  const BEFORE_REBUILT_MAP = {
    cm_0: "cm_7", cm_1: "cm_8", cao_0: "cao_2", cm_2: "cm_9",
    cm_3: "cm_10", cm_6: "cm_13", cao_1: "cao_3", obl_0: "obl_1", wrd_0: "wrd_1",
  };
  const AFTER_MERGED_SOURCES = {
    ctr_8: ["ctr_2", "ctr_3", "ctr_0"],
    pfe_19: ["pfe_5", "pfe_8", "pfe_0"],
    jso_5: ["jso_1", "jso_2", "jso_0"],
    pfe_20: ["pfe_6", "pfe_9", "pfe_1"],
    wcc_7: ["wcc_2", "wcc_3", "wcc_0"],
    pfe_21: ["pfe_7", "pfe_10", "pfe_2"],
    am_6: ["am_2", "am_3", "am_0"],
    cm_15: ["cm_4", "cm_5", "cm_0"],
  };
  const AFTER_REBUILT_FROM = Object.fromEntries(
    Object.entries(BEFORE_REBUILT_MAP).map(([b, a]) => [a, b])
  );
  const RATIO_ORDER_CHAIN = new Set(["ctr_0", "pfe_0", "jso_0", "pfe_1", "wcc_0", "pfe_2", "am_0", "cm_7"]);
  const BEFORE_DIFF_SET = new Set([...Object.keys(BEFORE_MERGED_MAP), "cm_0", "ctr_0", "pfe_0", "jso_0", "pfe_1", "wcc_0", "pfe_2", "am_0"]);
  const AFTER_NEW_SET = new Set(Object.keys(AFTER_MERGED_SOURCES));

  const LAYER_NAMES_18 = [
    "L1 读取来源", "L2 统一时间", "L3 准备输入", "L4 关联补维", "L5 过滤前选列", "L6 条件过滤",
    "L7 确定粒度", "L8 分组聚合", "L9 连接时间脊", "L10 补齐后限时", "L11 再次过滤",
    "L12 简单指标", "L13 对齐输入", "L14 计算比值", "L15 计算指数", "L16 组合报表", "L17 排序限行", "L18 结果输出"
  ];

  const NODE_BIZ_LABEL = {
    rss_10001: "读订单表", rss_10004: "读用户表", rss_10000: "读时间脊",
    sma_10001: "订单日映射", sma_10002: "注册日映射",
    ctr_0: "限订单日", ctr_1: "限注册日", ctr_2: "限订单日", ctr_3: "限订单日",
    ctr_4: "限订单日", ctr_5: "限日历7天", ctr_6: "补日后再限时", ctr_8: "合·限订单日",
    as_0: "ds→标准日",
    pfe_0: "用户维度", pfe_5: "用户维度", pfe_8: "用户维度", pfe_11: "用户维度", pfe_19: "合·用户维度",
    pfe_1: "留过滤列", pfe_3: "留过滤列", pfe_6: "留过滤列", pfe_9: "留过滤列", pfe_12: "留过滤列", pfe_20: "合并·过滤列",
    pfe_2: "定聚合粒度", pfe_4: "定聚合粒度", pfe_7: "定聚合粒度", pfe_10: "定聚合粒度", pfe_13: "定聚合粒度", pfe_21: "合并·3列粒度",
    pfe_14: "选日粒度", pfe_15: "留日期列",
    jso_0: "明细连用户", jso_1: "收入连用户", jso_2: "销量连用户", jso_3: "日历连用户", jso_5: "合并·连用户",
    wcc_0: "滤地区VIP", wcc_1: "滤地区VIP", wcc_2: "滤地区VIP", wcc_3: "滤地区VIP", wcc_4: "滤地区VIP", wcc_5: "补日后再过滤", wcc_7: "合并·滤VIP",
    am_0: "聚合·明细数", am_1: "聚合·注册数", am_2: "聚合·收入", am_3: "聚合·销量", am_4: "聚合·日历数", am_6: "合并·3指标聚合",
    jts_0: "左连时间脊",
    cm_0: "订单明细数", cm_1: "注册数", cm_2: "订单注册比", cm_3: "注册指数",
    cm_4: "收入", cm_5: "销量", cm_6: "日历订单数",
    cm_7: "明细数(比值)", cm_8: "注册数", cm_9: "订单注册比", cm_10: "注册指数",
    cm_13: "日历订单数", cm_15: "收入+销量+明细",
    cao_0: "对齐·分子分母", cao_2: "对齐·分子分母",
    cao_1: "组合7指标宽表", cao_3: "组合5路→7指标",
    obl_0: "排序·Top 20", obl_1: "排序·Top 20",
    wrd_0: "结果出口", wrd_1: "结果出口",
  };

  // =========================================================================
  // 3. 工具函数
  // =========================================================================
  const usersOf = (graph, key) => Object.keys(graph).filter(id => graph[id].parents.includes(key));
  const meConsumers = id => Object.keys(meNodes).filter(k => meNodes[k].deps.includes(id));
  const meShared = new Set(Object.keys(meNodes).filter(id => meConsumers(id).length > 1));
  const opPrefix = id => id.split("_")[0];

  function upstreamSet(graph, starts) {
    const seen = new Set();
    const stack = starts.slice();
    while (stack.length) {
      const k = stack.pop();
      if (!seen.has(k) && graph[k]) {
        seen.add(k);
        stack.push(...graph[k].parents);
      }
    }
    return seen;
  }

  function sqlSnippet(range) {
    if (!range) return "";
    const [s, e] = range;
    const lines = sqlLines.slice(s - 1, Math.min(e, s + 6)).map((l, idx) =>
      `${String(s + idx).padStart(3, " ")} | ${l}`
    );
    return `<div class="ins-sql"><div class="ins-sql-head"><span>对应最终 SQL (case-10.sql)</span><span>L${s}${e > s ? "–" + e : ""}</span></div>${esc(lines.join("\n"))}</div>`;
  }

  function dataflowNodeExplain(plan, id) {
    const pref = opPrefix(id);
    const meta = OP_META[pref];
    const node = plan[id];
    const biz = NODE_BIZ_LABEL[id] || meta.name;
    let what = meta.what;
    let bizWhy = meta.bizWhy;
    let range = null;

    if (id === "rss_10001") {
      what = "读取订单明细物理表 order_detail，暴露 ordered_at、user_id、line_amount、quantity 及计数常量 1。";
      bizWhy = "订单相关的 4 个指标全部共享同一个读源节点；SQL 阶段会将其提取为公共 CTE (sma_10001_cte)。";
      range = [4, 15];
    } else if (id === "rss_10004") {
      what = "读取用户物理表 user，暴露 created_at、user_id、region、is_vip 及注册计数常量 1。";
      bizWhy = "一张用户表同时承担两种角色：给订单分支当“维表”补地区/VIP，给注册数当“事实表”统计每日注册人数。";
      range = [17, 29];
    } else if (id === "rss_10000") {
      what = "读取时间脊日历表 mf_time_spine，获取连续自然日序列 ds。";
      bizWhy = "只为启用了 join_to_timespine 的「日历订单数」服务，用于补齐无订单日期。";
      range = [269, 277];
    } else if (id === "sma_10001") {
      what = "将订单表的 ordered_at 按天截断，统一命名为标准时间列 metric_time__day。";
      range = [8, 13];
    } else if (id === "sma_10002") {
      what = "将用户表的 created_at 按天截断，统一命名为注册日 metric_time__day。";
      range = [21, 27];
    } else if (pref === "pfe") {
      const nextPrefs = usersOf(plan, id).map(opPrefix);
      if (nextPrefs.includes("jso")) {
        what = "从用户源中只选出关联键 user 及两个维度属性 region、vip_flag，准备作为右表关联订单。";
        bizWhy = "提前丢弃无关列（例如用户的注册日期 created_at），避免和订单日期冲突并减小 JOIN 负载。";
      } else if (nextPrefs.includes("wcc")) {
        what = "关联完成后，保留指标输入列、分组列以及下一步 WHERE 过滤所需的列，移除用完的关联键 user。";
        bizWhy = "两层 Selector 的第一层：确保过滤条件能读到它依赖的维度列。";
      } else if (nextPrefs.includes("am")) {
        what = id === "pfe_21"
          ? "过滤完成后，仅保留 3 个分组键 (日期, 地区, VIP) 以及 收入/销量/明细数 3 个指标输入列。"
          : "过滤完成后，只保留指标输入列与 3 个分组键，决定紧随其后的 GROUP BY 粒度。";
        bizWhy = "两层 Selector 的第二层：如果某个维度只用于过滤而不用于分组，这里会裁掉它，避免把聚合粒度拆碎。";
      } else {
        what = "在时间脊分支中只保留标准日期列 metric_time__day。";
      }
    } else if (pref === "jso") {
      what = id === "jso_5"
        ? "【合并后】将限时订单与用户维度按 user_id 做一次 LEFT OUTER JOIN，同时为收入、销量、明细数 3 个指标补齐地区和 VIP。"
        : "将当前订单分支与用户维度按 user_id 做 LEFT OUTER JOIN，为每条订单明细补齐 user__region 和 user__vip_flag。";
      range = id === "jso_5" ? [208, 215] : [103, 108];
    } else if (id === "wcc_5") {
      what = "在时间脊左连接补出空日期后，以 always_apply=True 再次检查地区∈(east,west) 且 VIP 为真。";
      bizWhy = "时间脊只提供日期，不枚举所有地区/VIP 组合；新补出的行维度列为 NULL，重新过滤确保结果严格遵守查询级 WHERE 条件。";
      range = [319, 321];
    } else if (pref === "wcc") {
      what = id === "wcc_7"
        ? "【合并后】一次性对订单明细执行地区∈(east,west) 且 VIP=真 的筛选，同时服务收入、销量、明细数。"
        : "筛选出地区为 east 或 west 且 VIP 为真的记录（同时自然剔除左连接未匹配到用户的行）。";
      range = id === "wcc_7" ? [216, 219] : [108, 112];
    } else if (pref === "am") {
      what = id === "am_6"
        ? "【合并后】在同一个 GROUP BY (日期, 地区, VIP) 下，一次声明聚合收入、销量、明细数 3 个输入！"
        : `按 (日期, 地区, VIP) 对当前分支的指标输入进行分组聚合（${biz}）。`;
      range = id === "am_6" ? [181, 188] : id === "am_1" ? [36, 42] : [80, 86];
    } else if (id === "jts_0") {
      what = "以 7 天时间脊 (pfe_15) 作为左表，按天 LEFT OUTER JOIN 已聚合的订单计数 (am_4)。";
      range = [278, 282];
    } else if (pref === "cm") {
      if (node.metrics.length > 1) {
        what = "【SOURCE_SCAN 合并主干终点】一次输出 gross_revenue (收入)、units_sold (销量)、order_lines (订单明细数) 3 个指标！";
        bizWhy = "原本顶层要跑 3 条几乎一模一样的订单链；合并后共用一次用户 JOIN、一次 WHERE 和一次 GROUP BY，在 SELECT 中直接算出 3 个 SUM。";
        range = [181, 188];
      } else {
        const mKey = Object.keys(ME_INFO).find(k => ME_INFO[k].en === node.metrics[0]);
        if (mKey) {
          what = `输出指标「${ME_INFO[mKey].biz} (${ME_INFO[mKey].en})」：${ME_INFO[mKey].what}`;
          bizWhy = id === "cm_7"
            ? "尽管顶层把订单明细数合进了 cm_15，但优化器是局部贪心，不跨层改写已建好的比值输入，因此 cm_7 仍独立供给订单注册比作分子。"
            : ME_INFO[mKey].bizWhy;
          range = ME_INFO[mKey].sqlRange;
        }
      }
    } else if (id === "cao_0" || id === "cao_2") {
      what = "用 FULL OUTER JOIN 将「订单明细数」与「用户注册数」按 (日期, 地区, VIP) 对齐到同一行，交给下游算比值。";
      bizWhy = "订单按订单日汇总、注册按注册日汇总，两者行集不同；FULL OUTER JOIN + COALESCE 合并分组键，确保单边有数据的日期不会丢失。";
      range = [70, 76];
    } else if (id === "cao_1" || id === "cao_3") {
      what = id === "cao_3"
        ? "【优化后顶层汇总】将 5 条分支结果（指数、比值、合并订单 3 指标、注册数、日历数）按 3 个分组键 FULL OUTER JOIN 成最终 7 指标宽表。"
        : "【优化前顶层汇总】将 7 条独立指标分支按 3 个分组键 FULL OUTER JOIN 成最终 7 指标宽表。";
      bizWhy = "顶层只负责“拼宽表”，不重复计算派生公式；优化后输入从 7 路减为 5 路，直接少了 2 次 FULL OUTER JOIN！";
      range = [131, 141];
    } else if (pref === "obl") {
      range = [332, 337];
    }

    return { biz, meta, what, bizWhy, range };
  }

  // =========================================================================
  // 4. 布局与 SVG 引擎
  // =========================================================================
  function createLayers(width, gutter, labels, nodeH, gaps) {
    const centers = [nodeH / 2 + 12];
    for (let i = 1; i < labels.length; i++) centers.push(centers[i - 1] + nodeH + gaps[i - 1]);
    const bottom = centers.at(-1) + nodeH / 2 + 12;
    const rules = labels.map((label, i) => {
      const top = i === 0 ? 0 : (centers[i - 1] + centers[i]) / 2;
      const end = i === labels.length - 1 ? bottom : (centers[i] + centers[i + 1]) / 2;
      const [code, ...rest] = label.split(" ");
      return `<div class="level" style="top:${top}px;height:${end - top}px">
        <span style="width:${gutter}px;top:${centers[i] - top}px"><b>${code}</b>${rest.join(" ")}</span></div>`;
    }).join("");
    const boxes = {};
    const place = (id, row, x, w) => { boxes[id] = { x, y: centers[row], w, h: nodeH, row }; };
    return { width, bottom, rules, boxes, place };
  }

  function elbow(points) {
    let d = `M${points[0]}`;
    for (let i = 1; i < points.length - 1; i++) {
      const [x, y] = points[i], [a, b] = points[i - 1], [c, dd] = points[i + 1];
      const r = Math.min(6, Math.hypot(a - x, b - y) / 2, Math.hypot(c - x, dd - y) / 2);
      d += ` L${x + Math.sign(a - x) * r},${y + Math.sign(b - y) * r} Q${x},${y} ${x + Math.sign(c - x) * r},${y + Math.sign(dd - y) * r}`;
    }
    return d + ` L${points.at(-1)}`;
  }

  function directPts(from, to, dx = 0, tx = 0, turn) {
    const a = from.x + dx, b = to.x + tx;
    const y = from.y + from.h / 2 + 1, end = to.y - to.h / 2 - 2;
    const bend = turn ?? (y + end) / 2;
    return Math.abs(a - b) < 1 ? [[a, y], [b, end]] : [[a, y], [a, bend], [b, bend], [b, end]];
  }

  function reportPts(root, leaf, slot, pitch, gap) {
    const dir = Math.sign(leaf.y - root.y);
    const x = root.x + slot * root.w * 0.123;
    const y = root.y + dir * (root.h / 2 + (dir > 0 ? 1 : 2));
    const end = leaf.y - dir * (leaf.h / 2 + (dir > 0 ? 2 : 1));
    const target = leaf.x + (slot === -2 ? -0.27 : slot === 1 ? 0.27 : slot === -1 ? -0.26 : 0) * leaf.w;
    const bend = y + dir * (4 - Math.abs(slot)) * gap / 4;
    const pts = [[x, y]];
    if (slot === -1) {
      const lane = root.x - pitch * 0.60;
      const near = end - dir * 14;
      pts.push([x, bend], [lane, bend], [lane, near], [target, near]);
    } else if (slot !== 0) {
      pts.push([x, bend], [target, bend]);
    }
    pts.push([target, end]);
    return dir > 0 ? pts : pts.reverse();
  }

  function countPts(count, pair) {
    const side = Math.sign(count.x - pair.x);
    const cp = -side * count.w * 0.18, pp = side * pair.w * 0.18;
    return count.y < pair.y ? directPts(count, pair, cp, pp) : directPts(pair, count, pp, cp);
  }

  function buildSvg(prefix, width, height, paths) {
    return `<svg aria-hidden="true" viewBox="0 0 ${width} ${height}">
      <defs>${["plain", "hot", "done", "user"].map(c =>
        `<marker id="${prefix}-${c}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7.5" markerHeight="7.5"
          markerUnits="userSpaceOnUse" orient="auto"><path d="M0 0L10 5L0 10Z" class="${c}"/></marker>`
      ).join("")}</defs>${paths.join("")}</svg>`;
  }

  // =========================================================================
  // 5. 应用状态与渲染
  // =========================================================================
  const state = {
    page: "studio",         // "studio" | "transforms" | "glossary"
    dag: "metric",          // "metric" | "before" | "after"
    selected: { metric: "drv_0", before: "cao_1", after: "cm_15" },
    labelMode: "biz",       // "biz" | "id"
    zoom: 1,
    meLens: "all",          // "all" | "request" | "formula" | "shared"
    scopeMetric: "",
    diffMode: false,
    typeFilter: "",
    txTab: "t1",
    t1Metric: "drv_0",
    boxes: {},
  };

  function labelPair(mainBiz, subId) {
    return state.labelMode === "biz"
      ? `<span class="n-main">${esc(mainBiz)}</span><span class="n-sub">${esc(subId)}</span>`
      : `<span class="n-main">${esc(subId)}</span><span class="n-sub">${esc(mainBiz)}</span>`;
  }

  function applyStageScale(w, h) {
    const stage = $("dag-stage");
    const wrap = $("dag-zoom-wrap");
    const s = state.dag === "metric" ? 1 : state.zoom;
    stage.style.width = w + "px";
    stage.style.height = h + "px";
    stage.style.transform = `scale(${s})`;
    wrap.style.width = Math.round(w * s) + "px";
    wrap.style.height = Math.round(h * s) + "px";
  }

  function centerNodeInCanvas(id) {
    const box = state.boxes[id];
    const vp = $("canvas-scroll");
    if (!box || !vp) return;
    const s = state.dag === "metric" ? 1 : state.zoom;
    const tx = Math.max(0, box.x * s - vp.clientWidth / 2);
    const ty = Math.max(0, box.y * s - vp.clientHeight / 2);
    vp.scrollTo({ left: tx, top: ty, behavior: "smooth" });
  }

  function switchPage(page) {
    state.page = page;
    document.querySelectorAll("[data-page-tab]").forEach(b => {
      if (b.tagName === "BUTTON") b.setAttribute("aria-selected", b.dataset.pageTab === page);
    });
    $("page-studio").hidden = page !== "studio";
    $("page-transforms").hidden = page !== "transforms";
    $("page-glossary").hidden = page !== "glossary";
    window.scrollTo({ top: 0 });
    if (page === "studio") requestAnimationFrame(() => renderDag());
  }

  function switchTxTab(tab) {
    state.txTab = tab;
    document.querySelectorAll("[data-tx-tab]").forEach(b =>
      b.setAttribute("aria-pressed", b.dataset.txTab === tab)
    );
    $("panel-t1").hidden = tab !== "t1";
    $("panel-t2").hidden = tab !== "t2";
  }

  function renderControls() {
    const ctrl = $("wb-controls");
    const banner = $("wb-banner");
    const legend = $("wb-legend");
    const zoomGroup = $("zoom-group");

    document.querySelectorAll("[data-dag-tab]").forEach(b => {
      const on = b.dataset.dagTab === state.dag;
      b.classList.toggle("active", on);
      b.setAttribute("aria-selected", on);
    });

    zoomGroup.hidden = state.dag === "metric";
    zoomGroup.querySelectorAll("[data-zoom]").forEach(b =>
      b.setAttribute("aria-pressed", Number(b.dataset.zoom) === state.zoom)
    );

    if (state.dag === "metric") {
      $("wb-stats").textContent = "4 层 · 8 节点 · 10 边";
      ctrl.innerHTML = [
        ["all", "全部关系"],
        ["request", "报表请求 (7)"],
        ["formula", "公式依赖 (3)"],
        ["shared", "复用节点 (3)"],
      ].map(([k, txt]) =>
        `<button class="ctrl-chip" data-me-lens="${k}" aria-pressed="${state.meLens === k}">${txt}</button>`
      ).join("") + (state.typeFilter ? `<button class="ctrl-chip" id="btn-reset-hl">清除类型高亮</button>` : "");

      const lensDesc = {
        all: "<strong>从上往下读：</strong>箭头表示“上面需要下面”。L1 是报表请求，L2–L3 是派生公式，L4 是 5 个不再引用其他指标的原子指标。",
        request: "<strong>绿色边 = 报表直接请求：</strong>用户在 metric_names 里点了 7 个指标，因此顶层直连 7 个提供者。",
        formula: "<strong>橙色边 = 公式依赖：</strong>注册指数依赖比值，比值依赖明细数与注册数；同表的收入与销量无数学依赖。",
        shared: "<strong>共享复用：</strong>订单注册比、订单明细数、注册数各有 2 个使用者，自动共享同一节点避免重复建链。",
      };
      banner.innerHTML = lensDesc[state.meLens];
      legend.innerHTML = `
        <span class="lg-item"><i class="lg-line l-req"></i>报表直接请求</span>
        <span class="lg-item"><i class="lg-line l-form"></i>公式内部依赖</span>
        <span class="lg-item"><i class="lg-bar c-agg"></i>原子指标</span>
        <span class="lg-item"><i class="lg-bar c-combine"></i>派生公式</span>`;
    } else {
      const opt = state.dag === "after";
      const plan = opt ? after : before;
      const nCnt = Object.keys(plan).length;
      const eCnt = Object.values(plan).reduce((n, v) => n + v.parents.length, 0);
      $("wb-stats").textContent = `18 层 · ${nCnt} 节点 · ${eCnt} 边`;

      const opts = `<option value="">追踪单个指标（显示全部）</option>` +
        Object.keys(ME_INFO).map(k =>
          `<option value="${k}" ${state.scopeMetric === k ? "selected" : ""}>追踪：${ME_INFO[k].biz}</option>`
        ).join("");

      ctrl.innerHTML = `
        <select class="ctrl-select" id="scope-select" aria-label="追踪单个指标">${opts}</select>
        <button class="ctrl-chip diff-btn" id="btn-diff" aria-pressed="${state.diffMode}">${opt ? "✨ 高亮合并主干" : "✨ 高亮待合并3路"}</button>
        ${(state.scopeMetric || state.typeFilter || state.diffMode) ? `<button class="ctrl-chip" id="btn-reset-hl">重置</button>` : ""}`;

      if (state.typeFilter) {
        const m = OP_META[state.typeFilter];
        banner.innerHTML = `<strong>类型高亮：</strong>已高亮当前 DAG 中全部 <b>${m.name} (${state.typeFilter}_*)</b> 节点 — ${m.what}`;
      } else if (state.diffMode) {
        banner.innerHTML = opt
          ? `<strong>优化结果 Diff：</strong>翠绿实框 = 3 路订单合并产出的 8 节点新主干 (<code>cm_15</code>)；蓝色虚框 = 供比值独立保留的明细数分支 (<code>cm_7</code>)。净减 1 条 8 节点链。`
          : `<strong>优化前冗余：</strong>橙框标出即将被合并的 3 条订单分支（收入 <code>cm_4</code>、销量 <code>cm_5</code>、顶层明细数 <code>cm_0</code>），同表同过滤却重复扫了 3 次！`;
      } else if (state.scopeMetric) {
        banner.innerHTML = `<strong>指标追踪：</strong>正在高亮「${ME_INFO[state.scopeMetric].biz}」在${opt ? "优化后" : "优化前"}的完整取数上游链。`;
      } else {
        banner.innerHTML = opt
          ? `<strong>优化后数据流（48 节点）：</strong>顶层 <code>cao_3</code> 只需对齐 5 路输入，<code>cm_15</code> 已合并收入、销量、明细数。点击任意节点在右侧精讲面板看含义。`
          : `<strong>优化前数据流（56 节点）：</strong>按“一指标一线”分治建出 7 路分支，在 L16 <code>cao_1</code> 汇总后排序输出。点击任意节点在右侧精讲面板看含义。`;
      }

      legend.innerHTML = `
        <span class="lg-item"><i class="lg-bar c-src"></i>读源/时间/限时</span>
        <span class="lg-item"><i class="lg-bar c-join"></i>关联补维/时间脊</span>
        <span class="lg-item"><i class="lg-bar c-filter"></i>选列/过滤</span>
        <span class="lg-item"><i class="lg-bar c-agg"></i>聚合/指标计算</span>
        <span class="lg-item"><i class="lg-bar c-combine"></i>对齐/排序出口</span>
        <span class="lg-item"><i class="lg-line l-user"></i>用户维表连线</span>`;

      $("scope-select").onchange = e => {
        state.scopeMetric = e.target.value;
        state.diffMode = false;
        state.typeFilter = "";
        if (state.scopeMetric) {
          const target = opt ? ME_INFO[state.scopeMetric].afterEnd : meNodes[state.scopeMetric].out;
          state.selected[state.dag] = target;
        }
        renderStudio(true);
      };
      $("btn-diff").onclick = () => {
        state.diffMode = !state.diffMode;
        state.scopeMetric = "";
        state.typeFilter = "";
        if (state.diffMode) state.selected[state.dag] = opt ? "cm_15" : "cm_4";
        renderStudio(state.diffMode);
      };
    }

    if ($("btn-reset-hl")) {
      $("btn-reset-hl").onclick = () => {
        state.scopeMetric = "";
        state.diffMode = false;
        state.typeFilter = "";
        renderStudio(false);
      };
    }

    ctrl.querySelectorAll("[data-me-lens]").forEach(b => {
      b.onclick = () => {
        state.meLens = b.dataset.meLens;
        state.typeFilter = "";
        if (state.meLens === "request") state.selected.metric = "tpl_0";
        if (state.meLens === "formula") state.selected.metric = "drv_0";
        if (state.meLens === "shared") state.selected.metric = "smp_0";
        renderStudio(false);
      };
    });
  }

  function renderMetricDag() {
    const vp = $("canvas-scroll");
    const stage = $("dag-stage");
    const avail = Math.max(660, (vp.clientWidth || 860) - 34);
    const width = Math.min(980, avail);
    const gutter = 112;
    const pitch = (width - gutter - 12) / 5;
    const axis = gutter + pitch * 2;
    const nodeW = Math.min(168, pitch - 14);
    const gap = 52;
    const labels = ["L1 顶层请求", "L2 二次派生", "L3 比值派生", "L4 原子指标"];
    const diagram = createLayers(width, gutter, labels, 54, [gap, 38, 44]);

    diagram.place("tpl_0", 0, axis, nodeW * 1.32);
    diagram.place("drv_1", 1, axis, nodeW * 1.06);
    diagram.place("drv_0", 2, axis, nodeW * 1.06);
    ["smp_2", "smp_0", "smp_1", "smp_3", "smp_4"].forEach((id, i) =>
      diagram.place(id, 3, gutter + pitch * (i + 0.5), nodeW)
    );
    state.boxes = diagram.boxes;

    const ports = { smp_2: -3, smp_0: -2, drv_0: -1, drv_1: 0, smp_1: 1, smp_3: 2, smp_4: 3 };
    const sel = state.selected.metric;
    const edges = [];

    for (const user of Object.keys(diagram.boxes)) {
      for (const dep of meNodes[user].deps) {
        const isReq = user === "tpl_0";
        const show =
          state.meLens === "all" ||
          (state.meLens === "request" && isReq) ||
          (state.meLens === "formula" && !isReq) ||
          (state.meLens === "shared" && meShared.has(dep));
        const near = user === sel || dep === sel;
        const kind = show ? (isReq ? "done" : "hot") : "plain";
        const pts = isReq
          ? reportPts(diagram.boxes[user], diagram.boxes[dep], ports[dep], pitch, gap)
          : dep.startsWith("smp")
            ? countPts(diagram.boxes[dep], diagram.boxes[user])
            : directPts(diagram.boxes[user], diagram.boxes[dep]);
        edges.push(`<path class="edge ${kind} ${!show && !near ? "dim" : ""}" d="${elbow(pts)}" marker-end="url(#m-${kind})"/>`);
      }
    }

    const buttons = Object.keys(diagram.boxes).map(id => {
      const box = diagram.boxes[id];
      const info = ME_INFO[id];
      const isSel = id === sel;
      const typeHit = state.typeFilter && id.startsWith(state.typeFilter);
      const sharedHit = state.meLens === "shared" && meShared.has(id);
      const cls = [
        "dag-node", "is-metric", info.cat,
        isSel ? "selected" : "",
        typeHit ? "type-hit" : "",
        sharedHit && !isSel ? "active-path" : "",
        state.typeFilter && !typeHit && !isSel ? "dim" : "",
      ].filter(Boolean).join(" ");
      return `<button class="${cls}" data-node="${id}" aria-pressed="${isSel}"
        style="left:${box.x}px;top:${box.y}px;width:${box.w}px;height:${box.h}px"
        title="${info.biz} (${id}) · ${info.formula}">
        ${labelPair(info.short, id)}
      </button>`;
    });

    stage.innerHTML = diagram.rules + buildSvg("m", width, diagram.bottom, edges) + buttons.join("");
    applyStageScale(width, diagram.bottom);
  }

  function renderDataflowDag() {
    const stage = $("dag-stage");
    const opt = state.dag === "after";
    const plan = opt ? after : before;
    const width = opt ? 1040 : 1180;

    const gutter = 112;
    const pitch = (width - gutter - 14) / (opt ? 4.5 : 5.5);
    const gaps = LAYER_NAMES_18.slice(1).map((_, i) => (i === 1 ? 54 : i === 14 ? 52 : 24));
    const diagram = createLayers(width, gutter, LAYER_NAMES_18, 42, gaps);

    const pos = (id, col, row, w = 0.78) => diagram.place(id, row, gutter + pitch * col, pitch * w);
    const colRun = (ids, col, row, w) => ids.split(" ").forEach((id, i) => pos(id, col, row + i, w));
    const calCol = opt ? 3.5 : 4.5;
    const spineCol = calCol + 0.75;

    colRun("rss_10001 sma_10001", 1.5, 0);
    colRun("rss_10004 sma_10002", 2.5, 0);
    colRun("rss_10000 as_0 pfe_14 ctr_5 pfe_15", spineCol, 0, 0.48);

    const orderChain = (col, ins, ops) => {
      const [t, d] = ins.split(" ");
      pos(t, col - 0.25, 2, 0.46);
      pos(d, col + 0.25, 2, 0.46);
      colRun(ops, col, 3);
    };

    orderChain(1.5, "ctr_0 pfe_0", "jso_0 pfe_1 wcc_0 pfe_2 am_0");
    pos("ctr_1", 2.5, 2);
    colRun("pfe_3 wcc_1 pfe_4 am_1", 2.5, 4);

    if (opt) {
      orderChain(0.5, "ctr_8 pfe_19", "jso_5 pfe_20 wcc_7 pfe_21 am_6");
    } else {
      orderChain(0.5, "ctr_2 pfe_5", "jso_1 pfe_6 wcc_2 pfe_7 am_2");
      orderChain(3.5, "ctr_3 pfe_8", "jso_2 pfe_9 wcc_3 pfe_10 am_3");
    }
    orderChain(calCol, "ctr_4 pfe_11", "jso_3 pfe_12 wcc_4 pfe_13 am_4");
    colRun("jts_0 ctr_6 wcc_5", calCol, 8);

    const bases = opt ? ["cm_15", "cm_7", "cm_8", "cm_13"] : ["cm_4", "cm_0", "cm_1", "cm_5", "cm_6"];
    bases.forEach((id, i) => pos(id, i + 0.5, 11, 0.90));
    colRun(opt ? "cao_2 cm_9 cm_10" : "cao_0 cm_2 cm_3", 2, 12, 0.90);
    pos(opt ? "cao_3" : "cao_1", 2, 15, 1.24);
    colRun(opt ? "obl_1 wrd_1" : "obl_0 wrd_0", 2, 16, 0.92);
    state.boxes = diagram.boxes;

    const reportPorts = opt
      ? { cm_15: -3, cm_9: -1, cm_10: 0, cm_8: 1, cm_13: 3 }
      : { cm_4: -3, cm_0: -2, cm_2: -1, cm_3: 0, cm_1: 1, cm_5: 2, cm_6: 3 };

    const sel = plan[state.selected[state.dag]] ? state.selected[state.dag] : (opt ? "cm_15" : "cao_1");
    state.selected[state.dag] = sel;

    let activeSet = null;
    if (state.scopeMetric) {
      const target = opt ? ME_INFO[state.scopeMetric].afterEnd : meNodes[state.scopeMetric].out;
      activeSet = upstreamSet(plan, [target]);
    } else if (!state.diffMode && !state.typeFilter) {
      activeSet = upstreamSet(plan, [sel]);
    }

    const edges = [], userEdges = [], bridges = [], buttons = [];
    const sortedIds = Object.keys(plan).sort((a, b) =>
      diagram.boxes[a].row - diagram.boxes[b].row || diagram.boxes[a].x - diagram.boxes[b].x
    );

    for (const id of sortedIds) {
      const box = diagram.boxes[id];
      for (const parent of plan[id].parents) {
        const a = diagram.boxes[parent], b = box;
        let pts;
        if (b.row === 15) pts = reportPts(b, a, reportPorts[parent], pitch, 52);
        else if (b.row === 12) pts = countPts(a, b);
        else if (b.row === 3 && id.startsWith("jso_")) pts = directPts(a, b, 0, Math.sign(a.x - b.x) * b.w * 0.21);
        else if (id === "jts_0" && parent === "pfe_15") pts = directPts(a, b, 0, b.w * 0.27, b.y - b.h / 2 - 14);
        else if (parent === "sma_10001" || parent === "sma_10002") pts = directPts(a, b, 0, 0, a.y + a.h / 2 + (parent === "sma_10001" ? 16 : 36));
        else pts = directPts(a, b);

        const fromUser = parent === "sma_10002";
        let inFocus = true;
        if (state.diffMode) {
          inFocus = opt
            ? (AFTER_NEW_SET.has(id) || RATIO_ORDER_CHAIN.has(id) || id === "cao_3")
            : (BEFORE_DIFF_SET.has(id) || id === "cao_1");
        } else if (state.typeFilter) {
          inFocus = opPrefix(id) === state.typeFilter || opPrefix(parent) === state.typeFilter;
        } else if (activeSet) {
          inFocus = activeSet.has(id);
        }

        const kind = !inFocus ? "plain" : id === sel ? "hot" : fromUser ? "user" : "done";
        const path = `<path class="edge ${kind} ${!inFocus ? "dim" : ""}" d="${elbow(pts)}" marker-end="url(#d-${kind})"/>`;
        if (fromUser) bridges.push(`<path class="bridge" d="${elbow(pts)}"/>`);
        (fromUser ? userEdges : edges)[kind === "plain" ? "unshift" : "push"](path);
      }

      const pref = opPrefix(id);
      const isSel = id === sel;
      const diffCls = state.diffMode
        ? (!opt
          ? (BEFORE_DIFF_SET.has(id) ? "diff-merge" : "dim")
          : (AFTER_NEW_SET.has(id) ? "diff-new" : RATIO_ORDER_CHAIN.has(id) ? "diff-keep-ratio" : "dim"))
        : "";
      const typeCls = state.typeFilter
        ? (pref === state.typeFilter ? "type-hit" : "dim")
        : "";
      const pathCls = (!state.diffMode && !state.typeFilter && activeSet)
        ? (activeSet.has(id) ? (isSel ? "" : "active-path") : "dim")
        : "";

      const bizLabel = NODE_BIZ_LABEL[id] || OP_META[pref].name;
      const cls = ["dag-node", OP_META[pref].cat, diffCls, typeCls, pathCls, isSel ? "selected" : ""].filter(Boolean).join(" ");
      buttons.push(`<button class="${cls}" data-node="${id}" aria-pressed="${isSel}"
        style="left:${box.x}px;top:${box.y}px;width:${box.w}px;height:${box.h}px"
        title="${bizLabel} (${id} · ${plan[id].type})">
        ${labelPair(bizLabel, id)}
      </button>`);
    }

    stage.innerHTML = diagram.rules + buildSvg("d", width, diagram.bottom, [...edges, ...bridges, ...userEdges]) + buttons.join("");
    applyStageScale(width, diagram.bottom);
  }

  function renderDag() {
    if (state.dag === "metric") renderMetricDag();
    else renderDataflowDag();
  }

  function renderInspector() {
    const box = $("inspector");

    if (state.dag === "metric") {
      const id = state.selected.metric;
      const info = ME_INFO[id];
      const deps = meNodes[id].deps;
      const users = meConsumers(id);

      const depChips = deps.length
        ? deps.map(d => `<button class="node-chip" data-pick-node="${d}">${d}<small>${ME_INFO[d].short}</small></button>`).join("")
        : `<span style="font-size:12px;color:var(--muted)">无指标依赖（直接读物理表）</span>`;
      const userChips = users.length
        ? users.map(u => `<button class="node-chip" data-pick-node="${u}">${u}<small>${ME_INFO[u].short}</small></button>`).join("")
        : `<span style="font-size:12px;color:var(--muted)">顶层终点（交外层追加排序限行）</span>`;

      box.innerHTML = `
        <div class="ins-head">
          <div class="ins-badges">
            <span class="ins-id">${id}</span>
            <span class="ins-cat">${info.catLabel}</span>
            <span class="ins-layer">${info.layer}</span>
          </div>
          <h2 class="ins-title">${info.biz}</h2>
          <div class="ins-type">${info.en} · ${meNodes[id].type}</div>
        </div>
        <div class="ins-card"><span class="ins-card-label">指标公式 / 口径</span><p><code>${esc(info.formula)}</code></p></div>
        <div class="ins-card"><span class="ins-card-label">节点含义（它干什么）</span><p>${info.what}</p></div>
        <div class="ins-card thought"><span class="ins-card-label">💡 业务与架构思路</span><p>${info.bizWhy}</p></div>
        <div class="ins-flow">
          <div class="ins-flow-block"><span>直接依赖（需要下面谁）</span><div class="chip-list">${depChips}</div></div>
          <div class="ins-flow-block"><span>被谁使用（交给上面谁）</span><div class="chip-list">${userChips}</div></div>
        </div>
        <div class="ins-bridge">
          <span class="fate-badge new">转换 ① · 跨图映射</span>
          <p>${info.expandRule}</p>
          <div class="ins-actions">
            <button class="btn-primary" data-goto-dag="before" data-goto-node="${meNodes[id].out}" data-goto-scope="${id}">去 DAG 2 看展开分支 →</button>
            <button class="btn-ghost" data-goto-dag="after" data-goto-node="${info.afterEnd}" data-goto-scope="${id}">去 DAG 3 看最终位置</button>
          </div>
        </div>`;
      return;
    }

    const opt = state.dag === "after";
    const plan = opt ? after : before;
    const id = state.selected[state.dag];
    const node = plan[id];
    const exp = dataflowNodeExplain(plan, id);
    const parents = node.parents;
    const children = usersOf(plan, id);

    const upChips = parents.length
      ? parents.map(p => `<button class="node-chip" data-pick-node="${p}">${p}<small>${NODE_BIZ_LABEL[p] || OP_META[opPrefix(p)].name}</small></button>`).join("")
      : `<span style="font-size:12px;color:var(--muted)">物理数据表源头</span>`;
    const downChips = children.length
      ? children.map(c => `<button class="node-chip" data-pick-node="${c}">${c}<small>${NODE_BIZ_LABEL[c] || OP_META[opPrefix(c)].name}</small></button>`).join("")
      : `<span style="font-size:12px;color:var(--muted)">整图唯一出口（生成最终 SQL）</span>`;

    let bridgeHtml = "";
    if (!opt) {
      if (BEFORE_MERGED_MAP[id]) {
        const target = BEFORE_MERGED_MAP[id];
        bridgeHtml = `
          <span class="fate-badge merged">🔥 优化去向：将被同源合并</span>
          <p>SOURCE_SCAN 判定它与另两条订单分支结构兼容，在 DAG 3 中合并进公共主干 <code>${target}</code>。</p>
          <div class="ins-actions"><button class="btn-primary" data-goto-dag="after" data-goto-node="${target}">去 DAG 3 对比 ${target} →</button></div>`;
      } else if (BEFORE_REBUILT_MAP[id]) {
        const target = BEFORE_REBUILT_MAP[id];
        const extra = id === "cm_0" ? "同时顶层引用已并入 <code>cm_15</code>。" : "";
        bridgeHtml = `
          <span class="fate-badge same">♻️ 优化去向：沿用重建为 ${target}</span>
          <p>按新父节点重建外壳，在 DAG 3 中对应 <code>${target}</code>。${extra}</p>
          <div class="ins-actions"><button class="btn-primary" data-goto-dag="after" data-goto-node="${target}">去 DAG 3 查看 ${target} →</button></div>`;
      } else {
        const extra = RATIO_ORDER_CHAIN.has(id) ? "（供比值分支独立保留）" : "";
        bridgeHtml = `
          <span class="fate-badge new">✓ 优化去向：原对象直接保留</span>
          <p>优化前后复用同一节点对象 <code>${id}</code>${extra}。</p>
          <div class="ins-actions"><button class="btn-ghost" data-goto-dag="after" data-goto-node="${id}">去 DAG 3 定位 ${id} →</button></div>`;
      }
    } else {
      if (AFTER_MERGED_SOURCES[id]) {
        const srcs = AFTER_MERGED_SOURCES[id];
        bridgeHtml = `
          <span class="fate-badge new">✨ 三路同源合并新主干</span>
          <p>由优化前 <code>${srcs.join(" + ")}</code> 合并而来，用 1 条链同时计算收入、销量、订单明细数。</p>
          <div class="ins-actions"><button class="btn-primary" data-goto-dag="before" data-goto-node="${srcs[0]}" data-goto-diff="1">回 DAG 2 看合并前 3 路 →</button></div>`;
      } else if (AFTER_REBUILT_FROM[id]) {
        const prev = AFTER_REBUILT_FROM[id];
        bridgeHtml = `
          <span class="fate-badge same">♻️ 演进来源：优化前 ${prev}</span>
          <p>继承自 DAG 2 的 <code>${prev}</code>${id === "cao_3" ? "，输入已从 7 路精简为 5 路" : ""}。</p>
          <div class="ins-actions"><button class="btn-ghost" data-goto-dag="before" data-goto-node="${prev}">回 DAG 2 对比 ${prev} →</button></div>`;
      } else {
        bridgeHtml = `
          <span class="fate-badge same">✓ 演进来源：原样保留 (${id})</span>
          <p>直接复用优化前的同一算子对象，未发生改写。</p>
          <div class="ins-actions"><button class="btn-ghost" data-goto-dag="before" data-goto-node="${id}">回 DAG 2 定位 ${id} →</button></div>`;
      }
    }

    box.innerHTML = `
      <div class="ins-head">
        <div class="ins-badges">
          <span class="ins-id">${id}</span>
          <span class="ins-cat">${exp.meta.catLabel}</span>
        </div>
        <h2 class="ins-title">${exp.biz}</h2>
        <div class="ins-type">${node.type}</div>
        ${state.dag === "after" ? `<div class="ins-actions"><a class="btn-primary" href="./sql-dag.html#${id}">查看 ${id} 如何转换为 SQL →</a></div>` : ""}
      </div>
      <div class="ins-card"><span class="ins-card-label">节点含义（对数据做了什么）</span><p>${exp.what}</p></div>
      <div class="ins-card thought"><span class="ins-card-label">💡 业务与数仓思路</span><p>${exp.bizWhy}</p></div>
      <div class="ins-flow">
        <div class="ins-flow-block"><span>直接上游（数据来自）</span><div class="chip-list">${upChips}</div></div>
        <div class="ins-flow-block"><span>直接下游（结果交给）</span><div class="chip-list">${downChips}</div></div>
      </div>
      <div class="ins-bridge">${bridgeHtml}</div>
      ${sqlSnippet(exp.range)}`;
  }

  function renderStudio(shouldCenter = false) {
    renderControls();
    renderDag();
    renderInspector();
    if (shouldCenter) requestAnimationFrame(() => centerNodeInCanvas(state.selected[state.dag]));
  }

  // =========================================================================
  // 6. 转换逻辑视图 & 图鉴视图
  // =========================================================================
  const T1_ORDER = ["smp_0", "smp_1", "drv_0", "drv_1", "smp_2", "smp_3", "smp_4", "tpl_0"];

  function renderT1Expander() {
    $("t1-list").innerHTML = T1_ORDER.map((id, i) => {
      const m = ME_INFO[id];
      return `<button data-t1-id="${id}" aria-pressed="${state.t1Metric === id}">
        <span class="el-top"><span>${i + 1}. ${m.biz}</span><code>${id} → ${meNodes[id].out}</code></span>
        <small>${m.catLabel}</small>
      </button>`;
    }).join("");

    const cur = state.t1Metric;
    const m = ME_INFO[cur];
    const chainHtml = m.expandChain.map((cid, idx) => {
      const lbl = NODE_BIZ_LABEL[cid] || OP_META[opPrefix(cid)].name;
      return (idx ? `<span class="chain-arrow">→</span>` : "") +
        `<button class="chain-node" data-goto-dag="before" data-goto-node="${cid}" data-goto-scope="${cur}">
          <b>${esc(lbl)}</b><code>${cid}</code>
        </button>`;
    }).join("");

    $("t1-detail").innerHTML = `
      <div class="exp-header">
        <h4>${m.biz} <code style="font-size:13px;color:var(--muted)">(${cur} → ${meNodes[cur].out})</code></h4>
        <span class="exp-formula">${esc(m.formula)}</span>
      </div>
      <div>
        <div style="font-size:12px;font-weight:700;color:var(--muted);margin-bottom:6px">展开为 DAG 2 中的数据流算子链（点击任意算子芯片跳回画布高亮）</div>
        <div class="exp-chain">${chainHtml}</div>
      </div>
      <div class="exp-cols">
        <div class="exp-card"><b>转换逻辑（怎么展开）</b><p>${m.expandRule}</p></div>
        <div class="exp-card"><b>业务思路（为什么要这样建）</b><p>${m.bizWhy}</p></div>
      </div>
      <div class="ins-actions">
        <button class="btn-primary" data-goto-dag="before" data-goto-node="${meNodes[cur].out}" data-goto-scope="${cur}">在 DAG 2 中高亮此指标完整分支 →</button>
        <button class="btn-ghost" data-goto-dag="metric" data-goto-node="${cur}">回 DAG 1 查看公式依赖</button>
      </div>`;
  }

  function renderGlossary() {
    const groups = [
      {
        title: "A. 指标依赖层（DAG 1 · 3 种节点）",
        sub: "纯数学公式层，只描述指标间的引用与复用",
        dag: "metric",
        items: [
          { key: "smp", name: "简单指标节点", cls: "SimpleMetricsQueryNode", what: "叶子节点，无上游指标依赖，直接映射到底层事实表。", biz: "每个原子指标独立展开为一条物理取数链。" },
          { key: "drv", name: "派生指标节点", cls: "DerivedMetricsQueryNode", what: "依赖 1 个或多个上游指标（如比值、指数）。", biz: "多输入先对齐再算式；单输入直接叠加公式。" },
          { key: "tpl", name: "顶层报表节点", cls: "TopLevelQueryNode", what: "代表用户本次查询点名要求的全部输出指标集合。", biz: "报表列与公式依赖解耦，自动共享已有计算节点。" },
        ],
      },
      {
        title: "B. 数据流源头与时间准备（DAG 2/3 · L1–L3）",
        sub: "读物理表、统一时间维度、尽早下推日期范围",
        dag: "after",
        items: ["rss", "sma", "ctr", "as"].map(k => ({ key: k, name: OP_META[k].name, cls: OP_META[k].cls, what: OP_META[k].what, biz: OP_META[k].bizWhy })),
      },
      {
        title: "C. 维表关联、过滤、聚合与日历补齐（DAG 2/3 · L4–L11）",
        sub: "把明细加工成严格符合口径与粒度的汇总表",
        dag: "after",
        items: ["jso", "pfe", "wcc", "am", "jts"].map(k => ({ key: k, name: OP_META[k].name, cls: OP_META[k].cls, what: OP_META[k].what, biz: OP_META[k].bizWhy })),
      },
      {
        title: "D. 指标输出、跨表对齐与报表出口（DAG 2/3 · L12–L18）",
        sub: "抗 Fan-out 跨表拼接、派生计算与最终全局排序",
        dag: "after",
        items: ["cm", "cao", "obl", "wrd"].map(k => ({ key: k, name: OP_META[k].name, cls: OP_META[k].cls, what: OP_META[k].what, biz: OP_META[k].bizWhy })),
      },
    ];

    $("glossary-groups").innerHTML = groups.map(g => `
      <div class="gl-group">
        <div class="gl-group-head"><h3>${g.title}</h3><span>${g.sub}</span></div>
        <div class="gl-cards">
          ${g.items.map(it => `
            <button class="gl-card ${state.typeFilter === it.key ? "active" : ""}" data-gl-key="${it.key}" data-gl-dag="${g.dag}">
              <div class="gl-card-top"><b>${it.name}</b><code>${it.key}_*</code></div>
              <div class="gl-class" title="${it.cls}">${it.cls}</div>
              <p>${it.what}</p>
              <div class="gl-biz">思路：${it.biz}</div>
            </button>`).join("")}
        </div>
      </div>`).join("");

    $("clear-type-filter").hidden = !state.typeFilter;
  }

  // =========================================================================
  // 7. 主题、模态框与事件绑定
  // =========================================================================
  function setTheme(theme) {
    document.documentElement.dataset.theme = theme;
    $("toggle-theme").textContent = theme === "dark" ? "☀️" : "🌙";
    try { localStorage.setItem("mf_dag_theme", theme); } catch {}
  }
  try {
    const saved = localStorage.getItem("mf_dag_theme");
    if (saved === "dark" || saved === "light") setTheme(saved);
  } catch {}

  $("toggle-theme").onclick = () => {
    const cur = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
    setTheme(cur);
  };

  function toggleModal(open) {
    $("req-modal").hidden = !open;
  }
  $("open-req-modal").onclick = () => toggleModal(true);
  $("biz-summary-btn").onclick = () => toggleModal(true);
  $("biz-summary-btn").onkeydown = e => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); toggleModal(true); } };
  $("close-req-modal").onclick = () => toggleModal(false);
  $("req-modal").onclick = e => { if (e.target === $("req-modal")) toggleModal(false); };
  document.addEventListener("keydown", e => { if (e.key === "Escape") toggleModal(false); });

  document.addEventListener("click", e => {
    const pageBtn = e.target.closest("[data-page-tab]");
    if (pageBtn) {
      e.preventDefault();
      switchPage(pageBtn.dataset.pageTab);
      return;
    }

    const dagTab = e.target.closest("[data-dag-tab]");
    if (dagTab) {
      state.dag = dagTab.dataset.dagTab;
      state.typeFilter = "";
      renderStudio(true);
      renderGlossary();
      return;
    }

    const openTx = e.target.closest("[data-open-tx]");
    if (openTx) {
      switchTxTab(openTx.dataset.openTx);
      switchPage("transforms");
      return;
    }

    const txTab = e.target.closest("[data-tx-tab]");
    if (txTab) {
      switchTxTab(txTab.dataset.txTab);
      return;
    }

    const zoomBtn = e.target.closest("[data-zoom]");
    if (zoomBtn) {
      state.zoom = Number(zoomBtn.dataset.zoom);
      renderStudio(false);
      return;
    }

    const labelBtn = e.target.closest("[data-label-btn]");
    if (labelBtn) {
      state.labelMode = labelBtn.dataset.labelBtn;
      document.body.dataset.labelMode = state.labelMode;
      document.querySelectorAll("[data-label-btn]").forEach(b =>
        b.setAttribute("aria-pressed", b.dataset.labelBtn === state.labelMode)
      );
      renderStudio(false);
      return;
    }

    const dagNode = e.target.closest("[data-node]");
    if (dagNode) {
      state.selected[state.dag] = dagNode.dataset.node;
      renderStudio(false);
      return;
    }

    const pickNode = e.target.closest("[data-pick-node]");
    if (pickNode) {
      state.selected[state.dag] = pickNode.dataset.pickNode;
      renderStudio(true);
      return;
    }

    const gotoBtn = e.target.closest("[data-goto-dag]");
    if (gotoBtn) {
      state.dag = gotoBtn.dataset.gotoDag;
      state.selected[state.dag] = gotoBtn.dataset.gotoNode;
      state.scopeMetric = gotoBtn.dataset.gotoScope || "";
      state.diffMode = gotoBtn.dataset.gotoDiff === "1";
      state.typeFilter = "";
      switchPage("studio");
      renderStudio(true);
      renderGlossary();
      return;
    }

    const t1Btn = e.target.closest("[data-t1-id]");
    if (t1Btn) {
      state.t1Metric = t1Btn.dataset.t1Id;
      renderT1Expander();
      return;
    }

    const glBtn = e.target.closest("[data-gl-key]");
    if (glBtn) {
      const key = glBtn.dataset.glKey;
      const prefDag = glBtn.dataset.glDag;
      state.typeFilter = key;
      state.diffMode = false;
      state.scopeMetric = "";
      if (prefDag === "metric") state.dag = "metric";
      else if (state.dag === "metric") state.dag = "after";
      const pool = state.dag === "metric" ? Object.keys(meNodes) : Object.keys(state.dag === "after" ? after : before);
      const firstHit = pool.find(id => id.startsWith(key + "_"));
      if (firstHit) state.selected[state.dag] = firstHit;
      switchPage("studio");
      renderStudio(true);
      renderGlossary();
    }
  });

  $("btn-show-diff-after").onclick = () => {
    state.dag = "after";
    state.diffMode = true;
    state.scopeMetric = "";
    state.typeFilter = "";
    state.selected.after = "cm_15";
    switchPage("studio");
    renderStudio(true);
  };
  $("btn-show-diff-before").onclick = () => {
    state.dag = "before";
    state.diffMode = true;
    state.scopeMetric = "";
    state.typeFilter = "";
    state.selected.before = "cm_4";
    switchPage("studio");
    renderStudio(true);
  };
  $("clear-type-filter").onclick = () => {
    state.typeFilter = "";
    renderStudio(false);
    renderGlossary();
  };

  // Responsive redraw on viewport resize (rAF prevents ResizeObserver loop warnings)
  let lastVpW = 0, resizeRaf = 0;
  new ResizeObserver(() => {
    if (state.page !== "studio") return;
    const w = $("canvas-scroll").clientWidth;
    if (!w || w === lastVpW) return;
    lastVpW = w;
    cancelAnimationFrame(resizeRaf);
    resizeRaf = requestAnimationFrame(() => {
      if (state.dag === "metric") renderMetricDag();
    });
  }).observe($("canvas-scroll"));

  // SQL 转换页可以回到对应的优化后算子，例如 #after-am_6。
  const returnNode = Object.keys(after).find(id => location.hash === "#after-" + id);
  if (returnNode) {
    state.dag = "after";
    state.selected.after = returnNode;
  }
  renderStudio(Boolean(returnNode));
  renderT1Expander();
  renderGlossary();
})();
