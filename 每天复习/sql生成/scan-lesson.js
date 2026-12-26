"use strict";

// 只使用 case 10 实际采集的左右分支、比较结果和临时节点。
(() => {
  const {rounds,rewrites,temporary}=window.CASE10.scan;
  const graph={...before,...temporary,...after};
  const dir="metricflow/dataflow/optimizer/source_scan/";
  const scan=dir+"source_scan_optimizer.py", combiner=dir+"cm_branch_combiner.py";
  const nodeDir="metricflow/dataflow/nodes/";
  const name=id=>graph[id].metrics.map(metric=>shortNames[Object.keys(cases).find(k=>nodeName(k)===metric)]).join("、");
  const format=ids=>ids.length?ids.join(" · "):"空";
  $("scan-entry-links").innerHTML=link(builder,484,"优化入口")+link("metricflow/dataflow/optimizer/dataflow_optimizer_factory.py",61,"选择优化器")+link(scan,345,"从出口开始");
  $("scan-cache-links").innerHTML=link(scan,121,"两个缓存")+link(scan,133,"普通节点")+link(scan,172,"重建指标");
  $("scan-loop-links").innerHTML=link(scan,273,"先优化父分支")+link(scan,281,"外层循环")+link(scan,230,"逐个配对")+link(scan,312,"决定返回值");
  $("scan-map").innerHTML=before.cao_1.parents.map(id=>{
    const end=after.cao_3.parents.find(out=>graph[out].metrics.includes(graph[id].metrics[0]));
    return `<tr><td>${graph[id].metrics[0]}</td><td>${id}</td><td>${rewrites[id]}</td><td>${end}</td></tr>`;
  }).join("");

  // 同一个 cm_7 参与两次不同的组合。分别重放两个候选列表，后一次不改写前一次的列表。
  const kept={cao_0:[],cao_1:[]};
  const plays=rounds.map(({group,right,attempts})=>{
    const previous=kept[group], match=attempts.find(a=>a.out);
    const next=match?previous.map(id=>id===match.left?match.out:id):[...previous,right];
    kept[group]=next;
    return {group,right,attempts,previous,next,match};
  });
  const pairs=plays.filter(p=>p.match);
  const explain=[
    "先处理比值内部的组合。cm_0 优化为 cm_7，它仍然从 am_0 取明细计数。空列表中没有可供比较的分支，直接保留。",
    "分子需要用 user 连接两张表，分母直接来自用户表。比较到 jso_0 和 ctr_1 时，父节点数量分别为 2 和 1。两路都留下，重建为 cao_2，之后接 cm_9 计算比值。",
    "回到顶层，开始一份空列表。cm_10 表示指数，它的父节点是比值 cm_9。此处只处理报表的直接输入。",
    "指数已经引用比值，报表又单独请求比值。向上配到 cm_9 与 cao_2 时，右边是嵌套的 Combine。配对器没有为这种右节点实现合并，保留两条引用。",
    "收入的单独优化结果是 cm_11。指数和比值内部都包含两路组合，收入沿自己的聚合输入向上走，两侧结构无法逐层配对。收入暂时单列。",
    "销量 cm_12 先尝试指数和比值，都失败了。第三个候选是收入 cm_11。两路的来源、关联、过滤和分组相容，生成携带收入与销量的 cm_14，占用原先收入的位置。",
    "明细数 cm_7 与前两个候选无法合并，却能与刚生成的 cm_14 共用一条分支。新的 cm_15 输出三列。这里只替换报表候选，cao_2 里的分子仍是 cm_7。",
    "注册数 cm_8 也能按天、地区和 VIP 分组，但它按注册日从用户表取数。和订单侧比较到 jso_5 与 ctr_1 时，父节点数不同。聚合粒度相同只满足了部分条件。",
    "日历计数同样来自订单。与 cm_15 比较时，右侧的时间脊连接 jts_0 有两个输入，左侧的 wcc_7 只有一个。未能合并，顶层以五路重建 cao_3，外层再接 obl_1 和 wrd_1。"
  ];
  $("scan-rounds").innerHTML=plays.map(({group,right,match},i)=>{
    const header=plays[i-1]?.group===group?"":`<b>${group==="cao_0"?"比值内部":"顶层报表"}　${group} → ${rewrites[group]}</b>`;
    return header+`<button data-round="${i}"><span>${i+1}</span><code>${right}</code><strong>${name(right)}</strong><span>${match?"合成 "+match.out:"保留"}</span></button>`;
  }).join("");
  function showTrial(i){
    const {group,right,attempts,previous,next,match}=plays[i];
    document.querySelectorAll("[data-round]").forEach(b=>b.setAttribute("aria-pressed",Number(b.dataset.round)===i));
    const checks=attempts.map(({left,out,blocked})=>{
      let result;
      if(out)result=`<b>合并为 ${out} · ${name(out)}</b>`;
      else {
        const {left:a,right:b,reason}=blocked;
        const why=reason==="parent counts are unequal"?
          `父节点数 ${graph[a].parents.length} 和 ${graph[b].parents.length} 不同`:"右侧是嵌套的 Combine，配对器不支持";
        result=`<code>${a} ↔ ${b}</code>　${why}`;
      }
      return `<tr><td><code>${left}</code> · ${name(left)}</td><td>${result}</td></tr>`;
    }).join("");
    const table=`<div class="table-scroll"><table><thead><tr><th>左侧候选</th><th>首个未通过的检查或合并结果</th></tr></thead><tbody>${checks}</tbody></table></div>`;
    const jump=match?`<button data-jump-pair="${pairs.indexOf(plays[i])}">展开 ${match.out} 的逐层比较 ↓</button>`:"";
    $("scan-trial").innerHTML=`<small>第 ${i+1} / ${plays.length} 轮　·　${group}　·　右侧输入 ${right}</small>
      <h4>${match?`${match.left} + ${right} → ${match.out}`:`保留${name(right)} · ${right}`}</h4>
      <p>${explain[i]}</p>
      <div class="scan-list">本轮开始 <code>${format(previous)}</code></div>
      ${checks?table:""}
      <div class="scan-list">本轮结束 <code>${format(next)}</code></div>
      ${right==="cm_13"?'<p class="scan-path">从末端追到第一处失败<br><code>cm_15 → am_6 → pfe_21 → wcc_7</code><br><code>cm_13 → wcc_5 → ctr_6 → jts_0</code></p>':""}
      <div class="refs">${link(scan,282,"传入候选列表")}${link(scan,287,"追加或替换")}${jump}</div>`;
  }
  $("scan-rounds").onclick=e=>{
    const b=e.target.closest("[data-round]");
    if(b)showTrial(+b.dataset.round);
  };
  $("scan-trial").onclick=e=>{
    const b=e.target.closest("[data-jump-pair]");
    if(!b)return;
    showPair(+b.dataset.jumpPair);
    $("scan-merge").scrollIntoView();
  };

  // 左、右、结果三列始终对齐。每列沿快照中的父边还原同一条订单链。
  const rules={
    rss:["读表","两侧已经引用相同的订单源和用户源。默认比较器在父节点检查通过且左右相等时，直接返回左节点。这些读表节点在优化前已经共享。","if left == right:\n    return left",combiner,233],
    sma:["时间","两条分支共享同一份订单日和用户时间映射。第二次合并再遇到已经比较过的节点对时，可以直接从配对缓存取得结果。","cache_key = (left, right)\nentry = self._branch_combiner_cache.get(cache_key)",combiner,217],
    ctr:["限日期","订单日的限制相同，都是 2024-01-01 至 01-07。父分支可合并，且两侧时间条件相等，用合并后的父节点重建时间限制。","left.time_range_constraint == right.time_range_constraint",nodeDir+"constrain_time.py",68],
    user:["用户选列","用户侧均需要 user 实体、地区和 VIP。比较器按集合核对普通维度、时间维度、实体和分组指标。通过后合并列并去重，用户键只保留一份。","include_specs = left.include_specs.merge(\n    right.include_specs\n).dedupe()",dir+"matching_linkable_specs.py",12],
    jso:["关联","按父节点位置分别配对订单侧和用户侧。两对都通过后，还要核对关联目标个数、实体、分区维度、分区时间维度及有效窗口。本例都通过 user 左关联，合并后只保留一次关联。","left.parent_nodes[0] ↔ right.parent_nodes[0]  # 订单\nleft.parent_nodes[1] ↔ right.parent_nodes[1]  # 用户\nright.with_new_parents(combined_parents)",nodeDir+"join_to_base.py",106],
    first:["预选列","两侧用于分组和过滤的列相同。Selector 允许简单指标输入不同，所以能把金额、数量等输入并在一起。合并列集时去重，不会复制两份地区和 VIP。","check = MatchingLinkableSpecsTransform(left.include_specs)\ncheck.transform(right.include_specs)\nleft.include_specs.merge(right.include_specs).dedupe()",combiner,478],
    wcc:["过滤","同一组地区和 VIP 条件可以只执行一次。WhereFilterNode 比较有序的 where_sql、绑定参数以及 always_apply。即使表和维度相同，不同的过滤也可能阻止合并。","if left.functionally_identical(right):\n    return right.with_new_parents(combined_parents)",nodeDir+"where_filter.py",73],
    last:["定粒度","再次合并 Selector。此时保留三个共同分组键和所有待聚合的简单指标输入。这正是后面能在同一个 GROUP BY 中分别求和的原因。","include_specs = left.include_specs.merge(\n    right.include_specs\n).dedupe()",combiner,490],
    am:["聚合","父节点可合并之后，检查同一输入的空值填充规则是否冲突。兼容就合并映射，创建一个新的聚合节点。各输入依然按照各自的 agg 生成聚合表达式。","if left_mapping.has_conflict(right_mapping):\n    return None\nmapping = left_mapping.merge(right_mapping)",combiner,332],
    cm:["指标输出","can_combine 检查聚合粒度、是否输出分组指标实例和别名冲突。通过后，计算规格和透传规格分别按原顺序合并去重。多个不同指标现在可以在同一行输出。","computed_metric_specs = FrozenOrderedSet(\n    chain(left.computed_metric_specs,\n          right.computed_metric_specs)\n)",nodeDir+"compute_metrics.py",112]
  };
  const levels=["读表","时间","两侧输入","关联","预选列","过滤","定粒度","聚合","指标输出"];
  const captions={rss:["订单明细","用户"],sma:["订单日","注册日"],ctr:["限制订单日"],user:["用户键与维度"],jso:["按 user 左关联"],first:["保留过滤列"],wcc:["地区与 VIP 过滤"],last:["输入与分组列"],am:["按组聚合"]};
  const kind=(row,col)=>row===2 && col===1?"user":["rss","sma","ctr","jso","first","wcc","last","am","cm"][row];
  let pairIndex=0, rule="last";
  function showRule(key){
    rule=key;
    const [label,why,code,path,line]=rules[key];
    const ids=[];
    $("scan-plot").querySelectorAll("[data-rule]").forEach(b=>{
      const active=b.dataset.rule===key;
      b.classList.toggle("selected",active);
      b.setAttribute("aria-pressed",active);
      if(active)ids.push(b.dataset.id);
    });
    const triple=ids.length===3?`${ids[0]} + ${ids[1]} → ${ids[2]}`:ids.slice(0,2).join(" · ")+"　两侧共享";
    const out=graph[pairs[pairIndex].match.out];
    const payload=["first","last","am","cm"].includes(key)?`<p>合并后携带 <code>${out.metrics.join("、")}</code></p>`:"";
    $("scan-rule").innerHTML=`<div><small>${label}</small><h4>${triple}</h4><p>${why}</p>${payload}</div>
      <div><pre class="dark"><code>${esc(code)}</code></pre>
      <div class="refs">${link(path,line,"本层判断")}${link(combiner,187,"沿父节点配对")}${key==="cm"?link(combiner,390,"合并规格"):""}</div></div>`;
  }
  function drawComparison(){
    const {right,match}=pairs[pairIndex], ends=[match.left,right,match.out];
    const plot=$("scan-plot"), width=plot.clientWidth;
    const gutter=108, pitch=(width-gutter)/3;
    const diagram=layers(width,gutter,levels,42,[17,17,34,17,17,17,17,17]);
    const edges=[],buttons=[];
    ends.forEach((end,index)=>{
      const rows=[[end]];
      while(rows[0].some(id=>graph[id].parents.length))rows.unshift(rows[0].flatMap(id=>graph[id].parents));
      rows.forEach((row,rank)=>row.forEach((id,col)=>{
        const center=gutter+pitch*(index+(col+.5)/row.length);
        const token=index+"-"+id, k=kind(rank,col);
        diagram.place(token,rank,center,Math.min(238,pitch/row.length-14));
        const box=diagram.boxes[token], caption=k==="cm"?name(id):captions[k][k==="user"?0:col];
        graph[id].parents.forEach(parent=>{
          const from=index+"-"+parent, up=diagram.boxes[from];
          const port=graph[id].parents.length>1?Math.sign(up.x-box.x)*box.w*.22:0;
          edges.push(wire("scan",from,token,directLink(up,box,0,port),"done"));
        });
        buttons.push(`<button class="op ${index===2?"active":""}" data-id="${id}" data-slot="${token}" data-rule="${k}"
          title="${graph[id].type}" ${boxStyle(box)}><code>${id}</code><span>${caption}</span></button>`);
      }));
    });
    $("scan-head").innerHTML="<span>层级</span>"+ends.map((id,i)=>
      `<span>${["已有候选","本轮加入","合并结果"][i]}　<b>${name(id)}</b></span>`).join("");
    plot.style.height=diagram.bottom+"px";
    plot.innerHTML=diagram.rules+connectors("scan",width,diagram.bottom,edges)+buttons.join("");
    showRule(rule);
  }
  function showPair(i){
    pairIndex=i;
    [...$("scan-pairs").children].forEach((b,j)=>b.setAttribute("aria-pressed",j===i));
    $("scan-image").href="./diagrams/"+["06-merge-revenue-units","07-merge-order-lines"][i]+".png";
    drawComparison();
  }
  $("scan-pairs").innerHTML=pairs.map(({match},i)=>
    `<button data-pair="${i}">第 ${i+1} 次合并 · ${match.out}</button>`).join("");
  $("scan-pairs").onclick=e=>{
    const b=e.target.closest("[data-pair]");
    if(b)showPair(+b.dataset.pair);
  };
  $("scan-plot").onclick=e=>{
    const b=e.target.closest("[data-rule]");
    if(!b)return;
    showRule(b.dataset.rule);
    $("scan-rule").scrollIntoView({block:"nearest"});
  };
  document.querySelectorAll("[data-scan-plan]").forEach(b=>b.onclick=()=>{
    planMode=b.dataset.scanPlan;
    $("plan-scope").value="tpl_0";
    drawPlan();
    $("plan").scrollIntoView();
  });
  $("scan-sql").innerHTML=[84,185,186,187].map(n=>
    `${n===185?"\n":""}${n}   ${highlight(sqlLines[n-1].trim())}`).join("\n");
  document.querySelectorAll("[data-scan-sql]").forEach(b=>b.onclick=()=>{
    const n=+b.dataset.scanSql;
    readSql(n===84?5:10,n);
    $("sql-nav").parentElement.scrollIntoView();
  });
  showTrial(5);
  showPair(0);
  new ResizeObserver(drawComparison).observe($("scan-plot"));
})();
