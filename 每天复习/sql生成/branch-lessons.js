"use strict";

// 只解释 case 10。算子编号来自优化前快照，行号指向同一次运行渲染的最终 SQL。
function makeBranchLessons() {
  const converter = "metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py";
  const keys = "metric_time__day, user__region, user__vip_flag";
  const parents = id => before[id].parents;
  const step = (name,ids,title,why,code,line,range,extra) =>
    ({name,ids,title,why,code,line,range,extra});
  const sqlRef = (line,label) => [converter,line,label];
  const inputStep = id => {
    const deps=nodes[id].deps, inputs=visits[id].inputs;
    const pairs=deps.map((dep,i)=>`${dep} → ${inputs[i]}  # ${nodeName(dep)}`);
    return step("取已有分支",inputs,`从映射表取出 ${inputs.length} 个直接输入`,
      {
        drv_0:"比值的定义给出了分子 order_lines 和分母 user_signups。smp_0 和 smp_1 已各自完成关联、过滤与聚合。这里取出两个计划节点的引用，数据库尚未执行查询。",
        drv_1:"signup_index 的公式只引用 orders_per_signup。源节点列表中只有 drv_0，因此只取 cm_2。沿 cm_2 的父边仍能找到两个计数，无需把它们再交给指数。",
        tpl_0:"这七个指标都在 metric_names 中。即使指数已经使用比值，比值已经使用两个计数，报表仍要显示它们各自的列。按请求顺序取七个现有分支，同一对象可以有多个下游。"
      }[id],
      "# source_nodes(current_query_node) → 分支末端\n"+pairs.join("\n"),442,
      {drv_0:[73,74],drv_1:[156,156],tpl_0:[135,141]}[id],[builder,456,"分派 visit"]);
  };

  function simple(id,config) {
    const {expr,meaning,example,result,aggregation,source,alias,date,filter,group,sum,output}=config;
    const name=nodeName(id), out=nodes[id].out;
    const user=id==="smp_1", calendar=id==="smp_4";
    const table=user?"user":"order_detail", time=user?"created_at":"ordered_at";
    const [end]=parents(out), am=calendar?"am_4":end;
    const [last]=parents(am), [where]=parents(last), [first]=parents(where), [base]=parents(first);
    const [ctr,right]=user?[base]:parents(base);
    const [sma]=parents(ctr), [rss]=parents(sma);
    const rows=[
      ["读表",rss],["时间",sma],["输入",ctr]
    ];
    if(!user) {
      rows[0].push("rss_10004");
      rows[1].push("sma_10002");
      rows[2].push(right);
      rows.push(["关联",base]);
    }
    rows.push(["预选列",first],["过滤",where],["定粒度",last],["聚合",am]);
    const labels={
      [ctr]:user?"限制注册日期":"限制订单日期",
      [first]:"保留过滤列",[where]:"地区与 VIP 过滤",[last]:"输入与分组列",
      [am]:aggregation,[out]:name
    };
    if(!user) Object.assign(labels,{[right]:"用户键与维度",[base]:"按 user 左关联"});
    const parts=[
      step("构建 Recipe",[],`${name} 每行贡献什么？`,
        `${id} 没有上游指标。Visitor 用指标规格、分组、过滤下推状态和优化选项查缓存。首次构建时进入 _build_simple_metric_output_node，从定义取出 ${table} 的输入 ${expr} 和聚合类型 sum。${meaning}`,
        `# ${name}  ·  ${table}\nlookup = self._manifest_object_lookup\nmetric_input = lookup.simple_metric_name_to_input[metric.name]\nsimple_metric_recipe = self._build_simple_metric_recipe(\n    simple_metric_input=metric_input,\n    queried_linkable_specs=queried_linkable_specs, **options\n)`,
        882,[source,source],[builder,2693,"查分支缓存"]),
      step("选择来源与时间",[rss,sma,ctr],user?"用注册时间界定这一周":"先限制订单日期",
        `_find_source_node_recipe 要同时满足指标输入和所需维度。选中 ${rss} 读 ${table}，${sma} 把 ${time} 按天映射到 metric_time__day，${ctr} 将范围限制在 2024-01-01 至 01-07（含首尾）。`+
        (user?"注册日期、region 和 is_vip 已经在同一行，join_targets 为空，直接进入选列。":"保留 user 实体供下一步关联。限制的是订单日，对右侧用户的注册日没有这个限制。"),
        `source_node_recipe = self._find_source_node_recipe(...)\n# ${rss} → ${sma} → ${ctr}\n# ${time} → metric_time__day\n# join_targets = ${user?"[]":"["+right+"]"}`,
        2192,[date,date],[builder,2292,"聚合前处理"])
    ];
    if(!user) {
      parts.push(
        step("准备用户维度",["rss_10004","sma_10002",right],"右侧只需用户键、地区和 VIP",
          `订单有 user_id，却缺少地区和 VIP。选源阶段找到可通过 user 实体连接的用户源。rss_10004 读 user，sma_10002 是共享的用户时间源，${right} 只选 user、region、vip_flag。注册日不会用作这条分支的分组日期。`,
          `# 右侧 join target\nrss_10004 → sma_10002 → ${right}\nuser_id → user\nregion, is_vip → region, vip_flag`,
          2294,[22,24]),
        step("按实体关联",[base],`${base} 给每条明细补齐维度`,
          `_build_pre_aggregation_plan 发现 join_targets 非空，在 ${ctr} 和 ${right} 之上创建 JoinOnEntitiesNode。两侧 user_id 都已映射成 user。SQL 用 LEFT OUTER JOIN，关联后 ${name} 的每行输入仍是 ${expr}，多了 user__region 和 user__vip_flag 两列。`,
          `output_node = JoinOnEntitiesNode.create(\n    left_node=output_node,       # ${ctr}\n    join_targets=join_targets,   # ${right}\n)  # → ${base}`,
          2370,[filter-5,filter-2])
      );
    }
    parts.push(
      step("保留必要列",[first],"先让过滤能读到它需要的列",
        `${first} 是第一层 SelectorNode。它从 ${base} 保留 ${name} 的输入、分组列和过滤引用的列。${user?"用户表上的 region 和 is_vip 已能按本次请求的名称直接使用。":"关联键 user 已用完，无需让它进入最终分组。"} SQL 优化可能把选列并入附近的 SELECT。`,
        `# ${base} → ${first}\noutput_node = SelectorNode.create(\n    parent_node=output_node,\n    include_specs=specs_to_keep_before_constraints,\n)`,2391,[alias,alias]),
      step("过滤明细",[where],`${where} 决定哪些行可以参与求和`,
        `两条聚合前过滤同时生效。保留地区为 east 或 west 且 VIP 为真的${user?"注册记录":"订单明细"}。${user?"这里筛选的是本周注册的人，不要求其下过订单。":"即使左连接保留了找不到用户的订单，空地区和空 VIP 也无法通过这里的条件。"}${calendar?"时间脊稍后可能引入新行，这两个条件还会再次出现。":""}`,
        `# ${first} → ${where}\noutput_node = WhereFilterNode.create(\n    parent_node=output_node,\n    filter_specs=where_filter_specs,\n)`,2394,[filter,filter]),
      step("确定聚合粒度",[last],"哪些列会进入 GROUP BY？",
        `${last} 在过滤之后只保留指标输入和请求的三个分组项。这里地区和 VIP 既过滤又分组，所以两层 Selector 的列集相同。假如 VIP 只用于过滤，这一层就会移除它，避免把同组拆成多行。`,
        `# ${where} → ${last}\n# 指标输入  __${name}\n# 分组项    ${keys}\nSelectorNode.create(parent_node=output_node,\n    include_specs=specs_to_keep_for_aggregation, distinct=distinct)`,
        2417,[group,group+3],[agg,122,"生成分组列"]),
      step("声明聚合",[am],`${am} 如何得到 ${aggregation}？`,
        `AggregateSimpleMetricInputsNode 引用 ${last} 并携带空值填充映射。SQL 转换器按输入规格查找 SimpleMetricInput.agg，才把 sum 渲染成 SUM(${name})。${example}${calendar?"本分支还要继续处理时间脊。":"到这里就可以把 "+am+" 交给指标计算节点。"}`,
        `aggregate_node = AggregateSimpleMetricInputsNode.create(\n    parent_node=unaggregated_simple_metric_input_node,\n    null_fill_value_mapping=NullFillValueMapping\n        .create_from_simple_metric_recipe(simple_metric_recipe),\n)  # ${last} → ${am}`,
        2307,[sum,sum],[agg,77,"读取聚合类型"])
    );
    if(calendar) {
      rows[0].push("rss_10000");
      rows[1].push("as_0");
      rows[2].push("pfe_14");
      rows[3].push("ctr_5");
      rows[4].push("pfe_15");
      rows.push(["补日期","jts_0"],["限日期","ctr_6"],["再过滤","wcc_5"]);
      Object.assign(labels,{
        as_0:"映射日期",pfe_14:"选择日粒度",ctr_5:"限制日期表",pfe_15:"保留日期",
        jts_0:"时间脊左关联",ctr_6:"再次限制日期",wcc_5:"重新过滤地区与 VIP",cm_6:"日历明细数 · 补零"
      });
      parts.push(
        step("准备时间脊",["rss_10000","as_0","pfe_14","ctr_5","pfe_15"],"第三列独立提供所需日期",
          "join_to_timespine 使 Recipe 安排聚合后的左连接。rss_10000 读取 mf_time_spine，as_0 将 ds 对应到 metric_time 的规格，pfe_14 选出所需日粒度。ctr_5 限制这一周，pfe_15 只把日期交给连接。这里没有用户或地区的全集。",
          "# _build_time_spine_node（图中右列）\nrss_10000 → as_0 → pfe_14 → ctr_5 → pfe_15\n# ds → metric_time__day → 限定 7 天",
          2518,[275,277],[builder,1754,"安排时间脊"]),
        step("聚合后关联",["jts_0"],"为什么时间脊能保留没有订单的日期？",
          "am_4 已经是一组一行。jts_0 同时接收 am_4 和 pfe_15。构造参数里的指标源在前，SQL 里却由时间脊做左表，按天匹配聚合结果。日期可以保留，缺失的地区、VIP 和数值此时都是空值。L279 看左连接，L318 看连接键。",
          "output_node = JoinToTimeSpineNode.create(\n    metric_source_node=am_4,\n    time_spine_node=pfe_15,\n    join_type=join_description.join_type, **options\n)  # → jts_0",
          1927,[318,318],sqlRef(1481,"时间脊转换")),
        step("收窄日期",["ctr_6"],"为什么日期条件又出现了？",
          "ctr_4 控制订单输入，ctr_5 控制时间脊输入。构建聚合后的时间脊连接时，查询包含聚合时间维度并且带有时间范围，于是还在连接结果上追加 ctr_6。三个节点处理的输入不同，本例中日期范围相同。",
          "output_node = ConstrainTimeRangeNode.create(\n    parent_node=output_node,  # jts_0\n    time_range_constraint=time_range_constraint,\n)  # → ctr_6",
          1940,[319,319]),
        step("再过滤",["wcc_5"],"为什么 return aggregate_node 返回 wcc_5？",
          "新补出的行没有经过 wcc_4。Recipe 将地区和 VIP 条件也放入 deferred_filter_specs。这里以 always_apply=True 再过滤一次，缺少维度的行会被剔除。辅助方法内部先建 jts_0，再返回 ctr_6。外层变量 aggregate_node 先指向 am_4，接着指向 ctr_6，最终指向 wcc_5。",
          "aggregate_node = WhereFilterNode.create(\n    parent_node=aggregate_node,  # ctr_6\n    filter_specs=simple_metric_recipe.deferred_filter_specs,\n    always_apply=True,\n)\nreturn aggregate_node  # wcc_5",
          2325,[321,321],[builder,1771,"延后过滤"])
      );
    }
    rows.push(["输出",out]);
    parts.push(step(calendar?"补零与返回":"输出指标",[out],`把 ${end} 包装成 ${out}`,
      `build_computed_metrics_node 将聚合后的输入映射为 ${name}，在 ComputeMetricsNode 的 aggregated_to_elements 中记录三个分组项。${result}本次仅计算一个指标，Visitor 直接返回 ${out}，外层登记 ${id} → ${out}。`,
      `# _build_simple_metric_output_node\nreturn self.build_computed_metrics_node(\n    metric_spec=metric_spec, aggregated_node=${end},\n    option_set=option_set,\n    aggregated_to_elements=set(queried_linkable_specs.as_tuple),\n)\n# query_node_to_dataflow_node[${id}] = ${out}`,
      900,[output,output],calendar?sqlRef(679,"补零表达式"):[builder,1515,"创建 cm"]));
    return {rows,labels,parts,answer:config.answer};
  }

  return {
    smp_0:simple("smp_0",{
      expr:"1",meaning:"每条保留的订单明细贡献 1。同一订单拆成两行就贡献 2。",
      aggregation:"明细行数",example:"例如同组两条明细，数量分别为 2 和 1，明细数仍为 1 + 1 = 2。",
      result:"cm_0 既流向比值的 cao_0，也直接流向报表的 cao_1。优化后，比值内的求和在 L84，报表侧与金额、销量共用的求和在 L187。",
      source:12,date:101,alias:92,filter:108,group:109,sum:84,output:139,
      answer:["停在 return aggregate_node 时，SUM 和 GROUP BY 在哪？",
        "这里返回 am_0，它指向 pfe_2。pfe_2 决定保留下来的输入和分组列，指标定义已经给出 agg: sum。后续转换器才把输入变成 SUM 表达式，把其余三列变成 GROUP BY。此时还没有执行查询。"]
    }),
    smp_1:simple("smp_1",{
      expr:"1",meaning:"每条符合条件的用户记录贡献 1，统计的是注册用户记录数。",
      aggregation:"注册数",example:"例如同一注册日、地区和 VIP 组有两条用户记录，分母就是 2。",
      result:"cm_1 同时供给比值和报表。优化后 cm_8_cte 在 L115 和 L236 被两处引用。",
      source:27,date:51,alias:49,filter:53,group:54,sum:40,output:140,
      answer:["同一张 user 表，为什么左边有日期限制，订单的维度侧却没有？",
        "这里 user 是计数来源，日期含义为注册日，ctr_1 对 created_at 生效。订单侧通过 user 只取用户键、地区和 VIP。如果也限制用户注册日，就会排除以前注册、本周下单的用户。"]
    }),
    smp_2:simple("smp_2",{
      expr:"line_amount",meaning:"金额已经是行金额，直接累加。地区和 VIP 需要通过 user 实体获取。",
      aggregation:"销售金额",example:"例如同组两笔行金额为 80 和 30，结果为 110。",
      result:"cm_4 直接交给报表。优化后 cm_15 同时输出三个订单指标。最终金额列还用于 L336 的降序排序。",
      source:11,date:208,alias:195,filter:215,group:216,sum:185,output:137,
      answer:["为什么 gross_revenue 要到顶层才排序？",
        "am_2 决定每组的收入，cm_4 暴露这列。报表需要把七列按同一个键组合，再按日期、收入降序、地区排序取 20 行。在收入分支提前截断会改变其他指标可对齐的组。"]
    }),
    smp_3:simple("smp_3",{
      expr:"quantity",meaning:"销量取各行件数，即便与行数使用同一批明细，两者每行的贡献也可能不同。",
      aggregation:"商品件数",example:"例如同组两条明细，数量为 2 和 1，销量是 3，明细数是 2。",
      result:"cm_5 直接交给报表。优化后 cm_15 同时承载金额、件数和行数，三列各有自己的 SUM。",
      source:13,date:208,alias:197,filter:215,group:216,sum:186,output:138,
      answer:["销量和收入为什么先分开构建，又在 SQL 中一起出现？",
        "smp_3 和 smp_2 使用不同输入规格，分别生成 am_3 → cm_5 与 am_2 → cm_4。SOURCE_SCAN 优化识别出报表侧的来源、关联、过滤和粒度相同，合并为 am_6 → cm_15。L185–187 仍分别对三列求和。"]
    }),
    smp_4:simple("smp_4",{
      expr:"1",meaning:"与 order_lines 一样数明细，但定义还要求连接时间脊并对空值填 0。Recipe 为此保留聚合后处理。",
      aggregation:"日历明细数",example:"先算已有订单的组。没有事实行的日期在这次聚合中还没有对应组。",
      result:"SQL 在 L252 使用 COALESCE 将保留下来的空计数填为 0，报表 L141 还对组合后的空值补零。",
      source:10,date:304,alias:295,filter:311,group:312,sum:287,output:252,
      answer:["连接七天的时间脊，为什么不能保证每个地区都有七行？",
        "pfe_15 只提供日期，不枚举日期与地区、VIP 的所有组合。某天没有订单时，连接补出的空维度可能被 wcc_5 删掉。COALESCE 只能处理仍然存在的行。其他分支也可能在报表组合时带来新的组，再由 L141 补零。"]
    }),
    drv_0:{
      rows:[["已有输入",...visits.drv_0.inputs],["对齐","cao_0"],["计算","cm_2"]],
      labels:{cm_0:"明细数 · 分子",cm_1:"注册数 · 分母",cao_0:"按三个分组键对齐",cm_2:"orders_per_signup"},
      parts:[
        inputStep("drv_0"),
        step("组合两路",["cao_0"],"先把同一组的分子和分母放到一行",
          "visit_derived_metrics_query_node 处理这一个比值规格。_build_derived_metric_output_node 收到两条输入，走多输入分支，新建 cao_0。cm_0 的天来自订单日，cm_1 的天来自注册日。两侧都已按天、地区、VIP 聚合，按这三列匹配，无需按 user_id 逐人匹配。",
          "input_node = CombineAggregatedOutputsNode.create(\n    input_dataflow_plan_nodes  # [cm_0, cm_1]\n)  # → cao_0",919,[114,123],sqlRef(1085,"组合转换")),
        step("读懂对齐",["cao_0"],"一侧缺少这组时怎样处理？",
          "cao_0 记录父节点，转换器根据两侧输出构造 FULL OUTER JOIN。用 COALESCE 取存在的一侧的键，再按统一键分组，用 MAX 取已聚合的指标值。若某天某地区只有注册记录，这个组可以留下，明细数仍为空。这里沿用同一个 cao_0。",
          "# cao_0 的 SQL 含义（省略别名）\nFULL OUTER JOIN ... ON 天相等 AND 地区相等 AND VIP相等\nGROUP BY COALESCE(左.天, 右.天), ...\n# MAX(order_lines), MAX(user_signups)",922,[70,74],sqlRef(1085,"生成连接键")),
        step("计算比值",["cm_2"],"有了同一行的两个计数，才计算除法",
          "把 cao_0 作为唯一父节点，cm_2 持有 orders_per_signup 的 MetricSpec 和三个分组项。转换器读取 ratio 的分子和分母，转为浮点数并用 NULLIF 防止除零。同组 6 条明细、2 条注册记录，比值为 3。分母为 0 或空时得到 NULL。",
          "output_node = ComputeMetricsNode.create(\n    parent_node=input_node,  # cao_0\n    computed_metric_specs=[metric_spec],\n    aggregated_to_elements=set(queried_linkable_specs.as_tuple),\n    **options\n)  # → cm_2",925,[66,66],sqlRef(651,"比值表达式")),
        step("返回比值",["cm_2"],"两个输入，为什么只返回一个 cm_2？",
          "输入数为 2，所以在计算前有一个 cao_0。当前节点只计算 1 个指标规格，Visitor 直接返回唯一的结果 cm_2。映射表登记后，drv_1 可以取它计算指数，tpl_0 也能直接取它展示比值。优化后这两处都读 cm_9_cte。",
          "return derived_metric_nodes[0]  # cm_2\n# query_node_to_dataflow_node[drv_0] = cm_2\n# cm_2 → cm_3  和  cm_2 → cao_1",2760,[166,166],[builder,468,"登记映射"])
      ],
      answer:["这个比值能解释成每个新用户的平均订单数吗？",
        "本例统计某天这一地区 VIP 的订单明细总数和同日注册记录数。订单可能由更早注册的用户产生，两侧按组对齐，没有匹配到每位新用户，也没有按订单号去重。"]
    },
    drv_1:{
      rows:[["已有输入",...visits.drv_1.inputs],["计算","cm_3"]],
      labels:{cm_2:"orders_per_signup",cm_3:"signup_index · × 100"},
      parts:[
        inputStep("drv_1"),
        step("复用父节点",["cm_2"],"一个输入走哪条代码路径？",
          "同样调用 _build_derived_metric_output_node，但 len(input_dataflow_plan_nodes) 为 1。直接取下标 0 的 cm_2 作为 input_node，它已经是一组一行。此步只选择引用，没有创建 Combine、JOIN 或新的聚合。",
          "input_node = (\n    input_dataflow_plan_nodes[0]  # 本例为 cm_2\n    if len(input_dataflow_plan_nodes) == 1\n    else CombineAggregatedOutputsNode.create(input_dataflow_plan_nodes)\n)",919,[156,156],[builder,2742,"派生指标入口"]),
        step("计算指数",["cm_3"],"在现有分组上增加一层表达式",
          "cm_3 的父节点直接是 cm_2。它保存 signup_index 的规格，沿用天、地区和 VIP 这三个分组项。SQL 转换器读取 derived 的 expr，生成 orders_per_signup * 100。比值为 3 时指数为 300，比值为空时乘法仍为空。",
          "output_node = ComputeMetricsNode.create(\n    parent_node=input_node,  # cm_2\n    computed_metric_specs=[metric_spec],\n    aggregated_to_elements=set(queried_linkable_specs.as_tuple),\n    **options\n)  # → cm_3",925,[148,148],sqlRef(697,"表达式转换")),
        step("返回指数",["cm_3"],"报表为什么还能单独展示比值？",
          "只有一个 computed_metric_spec，Visitor 返回 cm_3。外层保存 drv_1 → cm_3，原有的 drv_0 → cm_2 仍在。顶层同时接入这两个末端。L156 和 L166 都读比值的 cm_9_cte，只有指数这一支执行乘法。",
          "return derived_metric_nodes[0]  # cm_3\n# query_node_to_dataflow_node[drv_1] = cm_3\n# cao_1 的前两个输入是 cm_3、cm_2",2760,[135,136],[builder,468,"登记映射"])
      ],
      answer:["如果只请求 signup_index，图会怎样缩小？",
        "顶层只需 cm_3，单输入可以透传。cm_3 上游的 cm_2、cao_0 和两条计数分支仍然需要。若其余请求也不再引用收入、销量和日历计数，就不用构建这三条分支。"]
    },
    tpl_0:{
      rows:[["已有输入",...visits.tpl_0.inputs],["返回","cao_1"],["外层排序","obl_0"],["外层输出","wrd_0"]],
      labels:{cm_3:"指数",cm_2:"比值",cm_4:"收入",cm_5:"销量",cm_0:"明细数",cm_1:"注册数",cm_6:"日历计数",
        cao_1:"组合七个指标 · visit 返回",obl_0:"排序并取 20 行",wrd_0:"写入结果表"},
      parts:[
        inputStep("tpl_0"),
        step("组合七路",["cao_1"],"七个分支如何组成一张报表？",
          "visit_top_level_query_node 看到 7 个输入，创建 CombineAggregatedOutputsNode。cao_0 服务于一个比值，cao_1 则保留七个指标供输出。SQL 转换器按各分支的天、地区和 VIP 做全外连接，再按合并后的键分组。L132–141 是最终的三列分组键与七列指标。",
          "return CombineAggregatedOutputsNode.create(\n    self._input_dataflow_plan_nodes\n)  # → cao_1\n# cm_3, cm_2, cm_4, cm_5, cm_0, cm_1, cm_6",2780,[132,141],sqlRef(1085,"组合转换")),
        step("返回顶层",["cao_1"],"停在 _build_query_output_node 会看到什么？",
          "Visitor 只返回 cao_1。外层登记 tpl_0 → cao_1，按顶层取回输出并返回。此时不再创建 cm 节点，也没有排序和限行。组合键由父分支提供，SQL 最外层 L332–335 可看到三项 GROUP BY。",
          "query_node_to_dataflow_node[current_query_node] = dataflow_plan_node\n# tpl_0 → cao_1\nreturn output_node  # cao_1",468,[332,335],[builder,482,"返回查询输出"]),
        step("外层排序",["obl_0"],"ORDER BY 和 LIMIT 由谁创建？",
          "离开顶层 visit 后，build_plan 调用 build_sink_node。请求指定排序和 limit=20，因此在 cao_1 之上接 obl_0。先按日期升序、同日收入降序、再按地区升序排列，最后取整张报表的前 20 行。",
          "sink_node = OrderByLimitNode.create(\n    order_by_specs=list(order_by_specs),\n    limit=limit, parent_node=sink_node,  # cao_1\n)  # → obl_0",1076,[336,337],[builder,229,"外层入口"]),
        step("结果出口",["wrd_0"],"为什么图的末端还有一个节点？",
          "本例没有要写入的指定物理表。外层在 obl_0 上追加 WriteToResultDataTableNode 作为结果出口 wrd_0，由它向上可以找到完整计划。单测调用 explain，生成计划和 SQL，没有执行这条查询或写入业务表。",
          "write_result_node = WriteToResultDataTableNode.create(\n    parent_node=sink_node,  # obl_0\n)  # → wrd_0",1102,[1,3]),
        step("对照优化",["cao_1","obl_0","wrd_0"],"为什么最终 SQL 只组合五路？",
          "外层再运行 SOURCE_SCAN 优化。收入、销量与报表的订单明细数满足共用扫描的条件，合并到 cm_15。cao_3 的五个输入仍提供七列指标，之后接 obl_1 和 wrd_1。L185–187 能在同一个 SELECT 中找到三条 SUM。",
          "# 优化前   7 路 → cao_1 → obl_0 → wrd_0\n# 优化后   5 路 → cao_3 → obl_1 → wrd_1\n# cm_10, cm_9, cm_15, cm_8, cm_13",243,[185,187])
      ],
      answer:["两处 Combine 和订单分支的 JoinOnEntities 有什么区别？",
        "jso_* 在聚合前用 user 键把用户属性补到订单明细。cao_0 与 cao_1 面对的是已聚合的结果，按三列共同分组键对齐。前者把分子分母交给 cm_2，后者把七个指标交给报表出口。"]
    }
  };
}
