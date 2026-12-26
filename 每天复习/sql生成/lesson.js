"use strict";
const {nodes, steps, before, after, sql, stages} = window.CASE10;
const $ = id => document.getElementById(id);
const src = "../../vendor/metricflow/";
const examples = "custom_tests/rendered_query_1/";
const builder = "metricflow/dataflow/builder/dataflow_plan_builder.py";
const me = "metricflow/metric_evaluation/plan/me_nodes.py";
const agg = "metricflow/plan_conversion/instance_set_transforms/aggregated_simple_metric_input.py";
const link = (path, line, name) => `<a class="ref" target="_blank" rel="noopener" href="${src}${path}#L${line}">${name} · L${line}</a>`;
const esc = s => s.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");

const topId = "tpl_0";
const nodeName = id => id === topId ? "顶层查询" : nodes[id].metrics[0];
const visits = Object.fromEntries(steps.filter(s=>!s.skip).map(s=>[s.path.at(-1),s]));
const usersOf = (graph,key) => Object.keys(graph).filter(id=>graph[id].parents.includes(key));
const consumers = id => Object.keys(nodes).filter(key=>nodes[key].deps.includes(id));
const shared = Object.keys(nodes).filter(id=>consumers(id).length>1);
const visitLinks = {smp:[209,2675],drv:[451,2738],tpl:[549,2766]};
const cases = {
  smp_0:{
    role:"明细计数", formula:"SUM(1) · order_detail", topic:5,line:84,
    why:"明细值在订单表，地区与 VIP 在用户表。按 user 补齐维度，过滤后，每条保留的明细贡献 1。比值和顶层都要这份计数。",
    work:"按用户键补维度，按订单日、地区、VIP 汇总明细行数。",
    chain:"jso_0 → … → am_0 → cm_0"
  },
  smp_1:{
    role:"注册计数", formula:"SUM(1) · user", topic:2,line:40,
    why:"注册时间、地区与 VIP 都在用户表，过滤后可直接聚合。这里的天取自 created_at。相同分组下的注册数会成为比值的分母，也会单独输出。",
    work:"用户表已含全部维度，按注册日聚合，无需补维度。",
    chain:"ctr_1 → … → am_1 → cm_1"
  },
  smp_2:{
    role:"金额求和", formula:"SUM(line_amount)", topic:10,line:185,
    why:"保留订单金额，按用户键补地区与 VIP 后，在报表粒度求和。它和销量使用同样的关联与过滤，优化器可以让它们共用扫描。",
    work:"按组累加金额，保留 gross_revenue 供最终排序。",
    chain:"jso_1 → … → am_2 → cm_4"
  },
  smp_3:{
    role:"数量求和", formula:"SUM(quantity)", topic:10,line:186,
    why:"每行贡献 quantity。哪怕与金额共用一张表，输入表达式也不同，所以先各建一个指标节点。优化后，销量、金额和明细计数共用 cm_15。",
    work:"按组累加商品数量，与明细行数使用不同的输入。",
    chain:"jso_2 → … → am_3 → cm_5"
  },
  smp_4:{
    role:"时间脊与补零", formula:"SUM(1) · join_to_timespine", topic:11,line:279,
    why:"它也数订单明细，但聚合后还需把日期表接到结果上。随后重查日期、地区和 VIP 条件，再补零。缺少维度的日期仍可能被过滤。",
    work:"聚合后连接时间脊，重新过滤，再将保留组内的空值填 0。",
    chain:"am_4 → jts_0 → ctr_6 → wcc_5 → cm_6"
  },
  drv_0:{
    role:"双输入比值", formula:"order_lines / user_signups", topic:7,line:66,
    why:"分子按订单日统计，分母按注册日统计。cao_0 按天、地区、VIP 对齐两个分支，cm_2 再做除法。例如同组有 6 条明细、2 条注册记录，比值为 3。",
    work:"先用 cao_0 对齐两个聚合分支，再计算明细数除以注册数。",
    chain:"[cm_0, cm_1] → cao_0 → cm_2"
  },
  drv_1:{
    role:"单输入表达式", formula:"orders_per_signup × 100", topic:9,line:148,
    why:"公式直接引用比值。分子和分母已经由 cm_2 处理完，指数只需在比值上乘 100。沿用相同分组，直接接一个计算节点。若比值为 3，指数就为 300。",
    work:"只需要比值这一列，直接接上乘 100 的表达式。",
    chain:"cm_2 → cm_3"
  },
  tpl_0:{
    role:"报表输出", formula:"3 个分组列 + 7 个指标列", topic:8,line:131,
    why:"顶层按请求接入七个结果，包括同时被公式引用的比值和两个计数。cao_1 按共同分组键组合这些分支，外层再追加排序、限行与输出。",
    work:"把七个指标结果按分组键对齐，交还外层 Builder。",
    chain:"7 个分支 → cao_1"
  },
};
let chosen="drv_0", view="metric", lens="all", planMode="before";
const captions={
  metric:{
    all:"沿中间一列往下读，报表请求指数，指数需要比值，比值依赖两个计数。L4 的五个简单指标不再引用其他指标，因此排在同一层。",
    request:"七条绿色边来自 metric_names。即使比值已经被指数引用，报表还要单独显示它，所以 tpl_0 也直接连到 drv_0。",
    formula:"三条橙色边来自指标定义。指数直接引用比值，比值直接引用明细数和注册数。指数无需越过比值，再连到两个计数。",
    shared:"两个计数都供比值与报表使用，比值又供指数与报表使用。规格、分组和过滤等上下文相同时，这三个节点可共享。复制成三棵树会重复构建输入。"
  },
  flow:{
    all:"从 L1 的五份聚合结果读到 L5。明细数和注册数先汇入 L2 的 cao_0，再交给比值节点 cm_2。跨层的绿线把各指标直接送到报表。",
    request:"七份指标结果流入 cao_1。只有组合完成后，外层才接上 obl_0 排序限行，再接 wrd_0 输出。完整计划可以在下方查看。",
    formula:"比值有两个输入，所以多出一个对齐节点 cao_0。指数只有一个输入，cm_2 直接连接到 cm_3。这正是两种派生表达式的结构差异。",
    shared:"cm_0、cm_1 都同时供给 cao_0 和 cao_1，cm_2 同时供给 cm_3 和 cao_1。看一个结果被几处引用，可以沿它的出边读。"
  }
};

// 同一层共享纵坐标。层间只走水平或垂直线，所有箭头从上层底边进入下层顶边。
function layers(width, gutter, labels, height, gaps) {
  const centers=[height/2+13];
  for(let i=1;i<labels.length;i++)centers.push(centers[i-1]+height+gaps[i-1]);
  const bottom=centers.at(-1)+height/2+13;
  const rules=labels.map((label,i)=>{
    const top=i===0?0:(centers[i-1]+centers[i])/2;
    const end=i===labels.length-1?bottom:(centers[i]+centers[i+1])/2;
    return `<div class="level" style="top:${top}px;height:${end-top}px">
      <span style="width:${gutter}px;top:${centers[i]-top}px"><b>L${i+1}</b>${label}</span></div>`;
  }).join("");
  const boxes={};
  function place(id,row,x,w) {
    boxes[id]={x,y:centers[row],w,h:height,row};
  }
  return {width,bottom,rules,boxes,place};
}

function boxStyle({x,y,w,h,row}) {
  return `data-level="${row+1}" style="left:${x}px;top:${y}px;width:${w}px;height:${h}px"`;
}

function connectors(prefix,width,height,paths){
  return `<svg aria-hidden="true" viewBox="0 0 ${width} ${height}">
    <defs>${["plain","hot","done","user"].map(color=>
      `<marker id="${prefix}-${color}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8"
        markerUnits="userSpaceOnUse" orient="auto"><path d="M0 0L10 5L0 10Z" class="${color}"/></marker>`).join("")}</defs>
    ${paths.join("")}</svg>`;
}

// 给直角留小圆角。端口最后一段保持竖直，避免短连线上的箭头偏向另一列。
function elbow(points) {
  let path=`M${points[0]}`;
  for(let i=1;i<points.length-1;i++){
    const [x,y]=points[i], [a,b]=points[i-1], [c,d]=points[i+1];
    const radius=Math.min(6,Math.hypot(a-x,b-y)/2,Math.hypot(c-x,d-y)/2);
    path+=` L${x+Math.sign(a-x)*radius},${y+Math.sign(b-y)*radius} Q${x},${y} ${x+Math.sign(c-x)*radius},${y+Math.sign(d-y)*radius}`;
  }
  return path+` L${points.at(-1)}`;
}

function wire(prefix,from,to,points,kind) {
  return `<path class="edge ${kind}" data-from="${from}" data-to="${to}" d="${elbow(points)}" marker-end="url(#${prefix}-${kind})"/>`;
}

function directLink(from,to,dx=0,tx=0,turn) {
  const a=from.x+dx, b=to.x+tx, y=from.y+from.h/2+1, end=to.y-to.h/2-2;
  const bend=turn??(y+end)/2;
  return a===b?[[a,y],[b,end]]:[[a,y],[a,bend],[b,bend],[b,end]];
}

// 顶层的七个直接输入各有一个端口。两份计数留出内侧端口给比值，直连报表的线走外侧。
function reportLink(root,leaf,slot,pitch,gap) {
  const dir=Math.sign(leaf.y-root.y);
  const x=root.x+slot*root.w*.123, y=root.y+dir*(root.h/2+(dir>0?1:2));
  const end=leaf.y-dir*(leaf.h/2+(dir>0?2:1));
  const target=leaf.x+(slot===-2?-.27:slot===1?.27:slot===-1?-.26:0)*leaf.w;
  const bend=y+dir*(4-Math.abs(slot))*gap/4;
  const points=[[x,y]];
  if(slot===-1){
    // 报表对比值的直接引用绕过中间的指数节点。
    const lane=root.x-pitch*.60;
    const near=end-dir*14;
    points.push([x,bend],[lane,bend],[lane,near],[target,near]);
  } else if(slot!==0) {
    points.push([x,bend],[target,bend]);
  }
  points.push([target,end]);
  return dir>0?points:points.reverse();
}

function countLink(count,pair) {
  const side=Math.sign(count.x-pair.x);
  const countPort=-side*count.w*.18, pairPort=side*pair.w*.18;
  return count.y<pair.y ? directLink(count,pair,countPort,pairPort) : directLink(pair,count,pairPort,countPort);
}

const shortNames={smp_2:"收入",smp_0:"明细数",smp_1:"注册数",smp_3:"销量",smp_4:"日历",drv_0:"比值",drv_1:"指数",tpl_0:"报表",cao_0:"对齐"};
const simpleRow=["smp_2","smp_0","smp_1","smp_3","smp_4"];
const ports={smp_2:-3,smp_0:-2,drv_0:-1,drv_1:0,smp_1:1,smp_3:2,smp_4:3};

function drawTopology(){
  const flow=view==="flow", graph=$("metric-graph");
  const width=graph.clientWidth, compact=width<770;
  const gutter=width<540?30:width<920?90:122;
  const pitch=(width-gutter-6)/5, axis=gutter+pitch*2;
  const nodeW=pitch-Math.min(16,pitch*.09);
  const labels=flow?["简单指标","对齐输入","计算比值","计算指数","组合报表"]:["顶层请求","指数","比值","简单指标"];
  const gap=compact?45:52;
  const diagram=layers(width,gutter,labels,compact?52:58,flow?[39,30,30,gap]:[gap,36,42]);
  const {boxes,place}=diagram;
  const row=level=>flow?labels.length-1-level:level;
  place(topId,row(0),axis,nodeW*1.25);
  place("drv_1",row(1),axis,nodeW);
  place("drv_0",row(2),axis,nodeW);
  if(flow)place("cao_0",1,axis,nodeW);
  simpleRow.forEach((id,i)=>place(id,flow?0:3,gutter+pitch*(i+.5),nodeW));

  const keys=Object.keys(boxes).sort((a,b)=>boxes[a].row-boxes[b].row);
  const idAt=key=>flow && key!=="cao_0"?nodes[key].out:key;
  const positions=Object.fromEntries(keys.map(key=>[idAt(key),key]));
  const edges=[];
  for(const user of keys) {
    // 骨架保留真实的分支末端和组合算子，从快照读取拓扑，坐标只决定画法。
    const deps=flow?before[idAt(user)].parents.map(k=>positions[k]).filter(Boolean):nodes[user].deps;
    for(const dep of deps) {
      const request=user===topId;
      const show=lens==="all" || (lens==="request" && request) || (lens==="formula" && !request)
        || (lens==="shared" && shared.includes(dep)) || (lens==="near" && (user===chosen || dep===chosen));
      const kind=show ? request?"done":"hot" : "plain";
      const [from,to]=flow?[dep,user]:[user,dep];
      const points=request?reportLink(boxes[user],boxes[dep],ports[dep],pitch,gap):
        dep.startsWith("smp")?countLink(boxes[dep],boxes[user]):directLink(boxes[from],boxes[to]);
      edges.push(wire("m",idAt(from),idAt(to),points,kind));
    }
  }
  const focused=document.activeElement.dataset.metric;
  const buttons=keys.map(key=>{
    const combine=key==="cao_0";
    const name=combine?"对齐两组结果":key===topId?(flow?"组合七个输出":"七个请求指标"):nodeName(key);
    const cls=[key===topId?"root":"",combine?"combine":"",key===chosen?"current":"",
      lens==="shared" && shared.includes(key)?"shared":"",flow&&chosen==="drv_0"&&combine?"inserted":""].join(" ");
    const label=`${idAt(key)} · ${name}`;
    const brief=compact && (pitch<116 || name.length>13);
    return `<button data-metric="${key}" class="metric ${cls}" aria-pressed="${key===chosen}" title="${label}" aria-label="${label}"
      ${boxStyle(boxes[key])}><code>${idAt(key)}</code><strong>${brief?shortNames[key]:name}</strong></button>`;
  });
  graph.style.height=diagram.bottom+"px";
  graph.innerHTML=diagram.rules+connectors("m",width,diagram.bottom,edges)+buttons.join("");
  if(focused)graph.querySelector(`[data-metric="${focused}"]`)?.focus({preventScroll:true});
  $("open-chart").href=flow?"./diagrams/02-dataflow.png":"./diagrams/01-metric-dag.png";
  $("phase-hint").textContent=`${labels.length} 层 · ${keys.length} 个节点 · ${edges.length} 条边`;
  $("graph-title").textContent=flow?"从输入到输出":"从请求到依赖";
  $("legend").innerHTML=`<span class="dot done">${flow?"输出组合":"顶层请求"}</span><span class="dot hot">${flow?"派生计算":"公式依赖"}</span>`;
  $("figure-foot").textContent=flow?"从上往下读。只有明细数和注册数需要先对齐，其他分支可以直接接入报表。":"从上往下读。跨层的绿线表示报表直接请求该指标，橙线表示公式引用它。";
  $("formation-text").textContent=lens==="near"
    ? flow ? `沿着 ${idAt(chosen)} 的入边找输入，沿出边看哪些算子使用了它。简单指标的上游和顶层之后的排序、输出已折叠，可在完整计划中查看。`
           : `看 ${chosen} 的出边，找到计算所需的直接依赖。入边来自引用它的使用者。没有出边的简单指标，会在数据流阶段展开读表分支。`
    : captions[view][lens];
  document.querySelectorAll("[data-view]").forEach(b=>b.setAttribute("aria-pressed",b.dataset.view===view));
  document.querySelectorAll("[data-lens]").forEach(b=>b.setAttribute("aria-pressed",b.dataset.lens===lens));
}

function detail(){
  const key=chosen==="cao_0"?"drv_0":chosen;
  const n=nodes[key], item=cases[key], v=visits[key], isTop=key===topId;
  const [acceptLine,visitorLine]=visitLinks[key.slice(0,3)];
  const flow=view==="flow", id=flow?n.out:key;
  const depends=flow?before[id].parents:n.deps;
  const uses=flow?usersOf(before,id):consumers(key);
  const combine=flow && chosen==="cao_0";
  const print=list=>list.join(" · ");
  const inputs=combine?"cm_0 · cm_1":flow && key.startsWith("smp")?print(depends)+"（完整计划）":print(depends) || "无指标输入，按定义找表";
  const outputs=combine?"cm_2":isTop && flow?"obl_0（完整计划）":print(uses) || "交给外层 build_plan()";
  const panelTitle=combine?"对齐两组聚合结果":nodeName(key);
  const why=combine?"一边是按订单日汇总的明细数，一边是按注册日汇总的注册数。两边都匹配时，同一行会有分子和分母。具体的 FULL OUTER JOIN 在 SQL 转换阶段生成。":item.why;
  const rhs=item.chain;
  const definition=isTop ? link(examples+"test_rendered_query_1.py",263,"报表请求") :
    link(examples+"yaml/metrics/"+nodeName(key)+".yaml",1,"指标定义");
  const heading=combine?"cao_0 · 比值内部的组合节点":`${key} → ${n.out}`;
  const action=combine?"CombineAggregatedOutputsNode":v.visit;
  $("inspector").innerHTML=`<div class="now"><code>${heading}</code><strong>${combine?"对齐":item.role}</strong></div>
    <h3>${panelTitle}</h3><code class="formula">${combine?"天 · 地区 · VIP":item.formula}</code>
    <p>${why}</p>
    <div class="lookup"><span>${flow?"直接上游":"直接依赖"}</span><code>${inputs}</code>
      <span>${flow?"直接下游":"谁使用它"}</span><code>${outputs}</code>
    </div>
    <div class="trace dark"><div>${action}</div><b>${rhs}</b></div>
    <div class="refs"><a href="#branch-${key}">逐步展开</a><a href="#code" id="see-code">看处理代码</a>
      <button id="see-plan">查看完整分支</button>
      <button id="see-sql">SQL · L${combine?114:item.line}</button></div>`;
  $("see-code").onclick=()=>{$("code").open=true;};
  $("see-plan").onclick=()=>{
    planMode="before";
    $("plan-scope").value=key;
    drawPlan(combine?"cao_0":n.out);
    $("plan").scrollIntoView();
  };
  $("see-sql").onclick=()=>{
    readSql(combine?6:item.topic, combine?114:item.line);
    $("sql-nav").parentElement.scrollIntoView();
  };
  const recipe=key.startsWith("smp") ?
`recipe = self._build_simple_metric_recipe(...)
branch = self.build_aggregated_simple_metric_input(
    simple_metric_recipe=recipe, **options
)
return self.build_computed_metrics_node(
    metric_spec=metric_spec, aggregated_node=branch,
    **compute_options
)` : isTop ?
`if len(inputs) == 1:
    return inputs[0]
return CombineAggregatedOutputsNode.create(inputs)` :
`# ${v.inputs.length===1?"仅有比值分支，直接接计算节点":"两个输入先组合成 cao_0"}
parent = (inputs[0] if len(inputs) == 1 else
          CombineAggregatedOutputsNode.create(inputs))
return ComputeMetricsNode.create(
    parent_node=parent,
    computed_metric_specs=[metric_spec], **options
)`;
  $("code-title").textContent=`${nodeName(key)} 如何从 ${key} 变成 ${n.out}？`;
  $("code-content").innerHTML=`<p>${n.type}.accept 把当前节点传给转换器。转换器已拿到它的直接输入，下面的 Python 简写展示本例走到的分支。</p>
    <pre class="dark"><code># ${key} 的直接依赖  [${n.deps.join(", ")}]
# 转换器收到的输入  [${v.inputs.join(", ")}]
return visitor.${v.visit}(self)</code></pre>
    <pre class="dark"><code>${esc(recipe)}</code></pre>
    <p>${cases[key].work} 外层保存 <code>query_node_to_dataflow_node[${key}] = ${n.out}</code>。下游可以直接引用这个末端。</p>
    <div class="refs">${definition}${link(me,acceptLine,"accept")}${link(builder,visitorLine,"visit")}${link(builder,isTop?2780:key.startsWith("drv")?919:882,"构建分支")}${link(builder,468,"登记映射")}</div>`;
}

function renderSelection(){
  drawTopology();
  detail();
  document.querySelectorAll("#node-list tr").forEach(tr=>tr.classList.toggle("picked",tr.dataset.key===(chosen==="cao_0"?"drv_0":chosen)));
}
function pick(id){
  chosen=id;
  lens="near";
  renderSelection();
}
$("metric-graph").onclick=e=>{
  const b=e.target.closest("[data-metric]");
  if(b)pick(b.dataset.metric);
};
document.querySelectorAll("[data-view]").forEach(b=>b.onclick=()=>{
  view=b.dataset.view;
  if(view==="metric" && chosen==="cao_0")chosen="drv_0";
  renderSelection();
});
document.querySelectorAll("[data-lens]").forEach(b=>b.onclick=()=>{
  lens=b.dataset.lens;
  if(lens==="request")chosen=topId;
  if(lens==="formula")chosen="drv_0";
  if(lens==="shared")chosen="smp_0";
  renderSelection();
});
document.addEventListener("click", e=>{
  const b=e.target.closest("[data-pick]");
  if(!b)return;
  view="metric";
  pick(b.dataset.pick);
  $("walk").scrollIntoView();
});
$("show-request").onclick=()=>{
  $("request").hidden=!$("request").hidden;
  $("show-request").setAttribute("aria-expanded",!$("request").hidden);
  $("show-request").firstChild.textContent=$("request").hidden?"查看单测请求":"收起单测请求";
};
$("node-list").innerHTML=Object.entries(cases).map(([id,item])=>{
  const inputs=visits[id].inputs;
  return `<tr data-key="${id}">
    <td><button data-pick="${id}"><code>${nodeName(id)}</code> <small>${id}</small></button></td>
    <td><code>${inputs.length?inputs.join(", "):"无"}</code></td>
    <td>${item.work}</td><td><code>${nodes[id].out}</code><br><a href="#branch-${id}">逐步展开</a></td></tr>`;
}).join("");
$("trace").innerHTML=steps.map(s=>{
  const id=s.path.at(-1);
  return `<tr><td><code>${s.path.join(" → ")}</code></td><td><code>${s.skip?"跳过":s.inputs.join(", ")||"[]"}</code></td>
    <td><button data-pick="${id}">${s.skip?"复用":"生成"} ${nodes[id].out}</button></td></tr>`;
}).join("");

const sqlLines = sql.trimEnd().split("\n");
const lessons = makeBranchLessons();
const branchKeys = Object.keys(visits);
let branchKey="smp_0", partIndex=0;
const lessonHref = key => "#branch-"+key;
const branchImage = key => "./diagrams/03-"+(key===topId?"report":nodeName(key).replaceAll("_","-"))+".png";

$("branch-tabs").innerHTML=branchKeys.map(key=>`<a href="${lessonHref(key)}">
  <code>${nodeName(key)}</code><span>${key} → ${nodes[key].out}</span></a>`).join("");

// 用父节点关系画边。派生和顶层保留直接输入边界，点输入链接可回到它各自的构建过程。
function drawBranchPlot(){
  const graph=$("branch-plot"), width=graph.clientWidth;
  const {rows,labels,parts}=lessons[branchKey], inputs=visits[branchKey].inputs;
  const calendar=branchKey==="smp_4", report=branchKey===topId;
  const gutter=width<410?33:92, columns=rows[0].length-1, pitch=(width-gutter-6)/columns;
  const gaps=rows.slice(1).map(([label])=>label==="返回"?68:["关联","补日期","对齐"].includes(label)?36:18);
  const diagram=layers(width,gutter,rows.map(row=>row[0]),inputs.length?54:44,gaps);
  const edges=[], buttons=[];
  rows.forEach(([, ...ids],rank)=>ids.forEach((id,col)=>{
    // 时间脊独占右列。左两列合并后保持居中，直到 jts_0 才与时间脊汇合。
    const merged=calendar && rank>=3 && rank<8;
    const center=merged?(col===0?1:2.5):ids.length===1?columns/2:col+.5;
    const wide=ids.length===1 || (merged && col===0);
    const w=wide?Math.min(report?315:236,pitch*(merged?2:columns)-14):Math.min(185,pitch-9);
    diagram.place(id,rank,gutter+pitch*center,w);
    const box=diagram.boxes[id], parents=inputs.includes(id)?[]:before[id].parents;
    parents.forEach((parent,i)=>{
      const up=diagram.boxes[parent];
      const offset=i-(parents.length-1)/2, port=offset*box.w*.88/parents.length;
      const turn=report && parents.length>1?up.y+up.h/2+10+Math.abs(offset)*14:box.y-box.h/2-18;
      edges.push(wire("o",parent,id,directLink(up,box,0,port,turn),"done"));
    });
    const part=parts.findIndex(s=>s.ids.includes(id));
    const caption=labels[id]||opLabel(before,id);
    const title=`${id} · ${before[id].type} · ${caption}`;
    const shared=inputs.includes(id)||id.startsWith("rss_")||id.startsWith("sma_");
    buttons.push(`<button class="op ${shared?"active":""}" data-part="${part}" data-op="${id}" title="${title}"
      aria-label="${title}" ${boxStyle(box)}><code>${id}</code><span>${caption}</span></button>`);
  }));
  graph.style.height=diagram.bottom+"px";
  graph.innerHTML=diagram.rules+connectors("o",width,diagram.bottom,edges)+buttons.join("");
  highlightBranch();
}
function highlightBranch(){
  const ids=lessons[branchKey].parts[partIndex].ids;
  $("branch-plot").querySelectorAll("[data-op]").forEach(b=>{
    const selected=ids.includes(b.dataset.op);
    b.classList.toggle("selected",selected);
    b.setAttribute("aria-pressed",selected);
  });
}
function showBranch(i){
  partIndex=i;
  const {parts}=lessons[branchKey], s=parts[i], [start,end]=s.range;
  [...$("branch-steps").children].forEach((b,j)=>b.setAttribute("aria-pressed", i===j));
  highlightBranch();
  const operators=s.ids.map(id=>{
    const op=before[id], dep=nodes[branchKey].deps.find(key=>nodes[key].out===id);
    const from=dep?`<a href="${lessonHref(dep)}">展开 ${nodeName(dep)} ↗</a>`:op.parents.join(", ")||"数据源";
    return `<div><b>${id}</b><code>${op.type}</code><span>${from}</span></div>`;
  }).join("");
  const preview=sqlLines.slice(start-1,Math.min(start+3,end)).map((l,j)=>`<div><span>${start+j}</span><code>${esc(l.trim())}</code></div>`).join("");
  const primary=branchKey.startsWith("smp")?"简单指标":branchKey===topId?"顶层查询":"派生指标";
  $("branch-detail").innerHTML=`<div><code>${primary}　${i+1} / ${parts.length}</code>
    <h3>${s.title}</h3><p>${s.why}</p></div>
    ${operators?`<div class="op-list"><small>算子　·　类型　·　直接输入</small>${operators}</div>`:""}
    <div class="snippet-label">构建过程（简写）</div><pre class="dark"><code>${esc(s.code)}</code></pre>
    <div class="refs">${link(builder,s.line,"Builder") + (s.extra?link(...s.extra):"")}
      ${branchKey===topId&&s.name==="对照优化"?'<a href="#optimize">逐轮看合并过程</a>':""}
      <button data-sql-jump="${start}">定位 SQL · L${start}${end===start?"":"–"+end}</button></div>
    <div class="excerpt">${preview}${end-start>3?"…":""}</div>`;
}
function showLesson(key){
  branchKey=key;
  partIndex=0;
  const {parts,answer}=lessons[key], n=nodes[key], v=visits[key];
  [...$("branch-tabs").children].forEach((a,i)=>a.setAttribute("aria-current",branchKeys[i]===key));
  $("branch-name").textContent=nodeName(key);
  $("branch-locate").dataset.pick=key;
  $("branch-locate").textContent="定位 "+key;
  $("branch-image").href=branchImage(key);
  $("branch-grid").classList.toggle("report",key===topId);
  $("branch-plot").setAttribute("aria-label",nodeName(key)+" 分支的分层数据流图");
  const spec=key===topId?link(examples+"test_rendered_query_1.py",263,"单测请求"):
    link(examples+"yaml/metrics/"+nodeName(key)+".yaml",1,"指标定义");
  const deps=n.deps.map((dep,i)=>`<a href="${lessonHref(dep)}">${dep} → ${v.inputs[i]}</a>`);
  $("branch-intro").innerHTML=`<p>${cases[key].why}</p>
    <div><code>${n.type}</code> → ${link(builder,visitLinks[key.slice(0,3)][1],v.visit)} · ${spec}</div>
    <div class="branch-inputs"><span>已有指标输入</span>${deps.join("")||"无，按 Recipe 选源"}<span>返回 <code>${n.out}</code></span></div>
    <small>图中使用优化前编号。${v.inputs.length?"第一层只展示本次直接引用的结果，各自的上游可点链接查看。":"绿色底色标出所选数据源及其时间映射。"}橙色标出所选算子。行号对应优化后的 SQL。</small>`;
  $("branch-steps").innerHTML=parts.map((s,i)=>`<button data-branch="${i}">${i+1} ${s.name}</button>`).join("");
  $("branch-answer").open=false;
  $("branch-answer").innerHTML=`<summary>${answer[0]}</summary><p>${answer[1]}</p>`;
  drawBranchPlot();
  showBranch(0);
}
function openBranch(){
  const key=branchKeys.find(key=>lessonHref(key)===location.hash);
  if(key){
    showLesson(key);
    $("branch").scrollIntoView();
  }
}
window.addEventListener("hashchange",openBranch);
document.addEventListener("click",e=>{
  const a=e.target.closest('a[href^="#branch-"]');
  if(a && a.hash===location.hash && !e.metaKey && !e.ctrlKey)openBranch();
});
$("branch-plot").onclick=e=>{
  const b=e.target.closest("[data-part]");
  if(!b)return;
  showBranch(+b.dataset.part);
  if(window.matchMedia("(max-width:930px)").matches || branchKey===topId)
    $("branch-steps").scrollIntoView({block:"start"});
};
$("branch-steps").onclick=e=>{
  const b=e.target.closest("button");
  if(b)showBranch(+b.dataset.branch);
};
$("branch-plan").onclick=()=>{
  planMode="before";
  $("plan-scope").value=branchKey;
  drawPlan(nodes[branchKey].out);
  $("plan").scrollIntoView();
};

// 数据流布局使用本次运行的编号。位置只负责排版，所有箭头都读取采集到的 parent_nodes。
const titles = {
  rss:"读源", sma:"时间", ctr:"日期", pfe:"选列", jso:"关联", wcc:"过滤",
  am:"聚合", cm:"指标", cao:"组合", jts:"时间脊", as:"别名", obl:"排序限行", wrd:"输出"
};
const sourceNames={rss_10001:"订单明细",rss_10004:"用户",rss_10000:"时间脊"};
const tag = id => ({rss_10001:"订单",rss_10004:"用户",rss_10000:"日期"})[id] || titles[id.split("_")[0]];

// 同一业务阶段落在同一行。各分支沿固定列下行，时间脊补完之后五个简单指标才在同层展示。
function planLayout(width,optimized) {
  const labels=["读取来源","统一时间","准备输入","关联与限时","过滤前选列","条件过滤","确定粒度","按组聚合",
    "连接时间脊","限制日期","再次过滤","简单指标","对齐输入","计算比值","计算指数","组合报表","排序限行","结果输出"];
  const gutter=106, pitch=(width-gutter-6)/(optimized?4.5:5.5);
  const diagram=layers(width,gutter,labels,42,labels.map((_,i)=>i===1?58:i===14?54:26));
  const pos=(id,col,row,w=.75)=>diagram.place(id,row,gutter+pitch*col,pitch*w);
  const column=(ids,col,row,w)=>ids.split(" ").forEach((id,i)=>pos(id,col,row+i,w));
  const calendar=optimized?3.5:4.5, spine=calendar+.75;
  column("rss_10001 sma_10001",1.5,0);
  column("rss_10004 sma_10002",2.5,0);
  column("rss_10000 as_0 pfe_14 ctr_5 pfe_15",spine,0,.47);
  function orderBranch(col,inputs,ops) {
    const [time,dimension]=inputs.split(" ");
    pos(time,col-.25,2,.44);
    pos(dimension,col+.25,2,.44);
    column(ops,col,3);
  }
  orderBranch(1.5,"ctr_0 pfe_0","jso_0 pfe_1 wcc_0 pfe_2 am_0");
  pos("ctr_1",2.5,2);
  column("pfe_3 wcc_1 pfe_4 am_1",2.5,4);
  if(optimized) {
    orderBranch(.5,"ctr_8 pfe_19","jso_5 pfe_20 wcc_7 pfe_21 am_6");
  } else {
    orderBranch(.5,"ctr_2 pfe_5","jso_1 pfe_6 wcc_2 pfe_7 am_2");
    orderBranch(3.5,"ctr_3 pfe_8","jso_2 pfe_9 wcc_3 pfe_10 am_3");
  }
  orderBranch(calendar,"ctr_4 pfe_11","jso_3 pfe_12 wcc_4 pfe_13 am_4");
  column("jts_0 ctr_6 wcc_5",calendar,8);
  const bases=optimized?["cm_15","cm_7","cm_8","cm_13"]:["cm_4","cm_0","cm_1","cm_5","cm_6"];
  bases.forEach((id,i)=>pos(id,i+.5,11,.91));
  column(optimized?"cao_2 cm_9 cm_10":"cao_0 cm_2 cm_3",2,12,.91);
  pos(optimized?"cao_3":"cao_1",2,15,1.22);
  column(optimized?"obl_1 wrd_1":"obl_0 wrd_0",2,16,.91);
  const reportPorts=optimized?{cm_15:-3,cm_9:-1,cm_10:0,cm_8:1,cm_13:3}:
    {cm_4:-3,cm_0:-2,cm_2:-1,cm_3:0,cm_1:1,cm_5:2,cm_6:3};
  return {diagram,pitch,reportPorts};
}

function planLink({diagram,pitch,reportPorts},parent,id) {
  const a=diagram.boxes[parent], b=diagram.boxes[id];
  if(b.row===15)return reportLink(b,a,reportPorts[parent],pitch,54);
  if(b.row===12)return countLink(a,b);
  if(b.row===3 && id.startsWith("jso_"))return directLink(a,b,0,Math.sign(a.x-b.x)*b.w*.21);
  if(id==="jts_0" && parent==="pfe_15")return directLink(a,b,0,b.w*.27,b.y-b.h/2-15);
  // 将订单源与用户源的分叉分到两条横线上。用户源连线的白色衬线标记无连接的交叉点。
  if(parent==="sma_10001" || parent==="sma_10002"){
    return directLink(a,b,0,0,a.y+a.h/2+(parent==="sma_10001"?17:40));
  }
  return directLink(a,b);
}

function opLabel(plan,id){
  const names=plan[id].metrics;
  if(names.length>1)return "金额、销量、明细数";
  if(names.length===1)return shortNames[Object.keys(cases).find(k=>nodeName(k)===names[0])];
  if(id==="cao_0" || id==="cao_2")return "对齐两个计数";
  if(id==="cao_1" || id==="cao_3")return "组合七个指标";
  const labels={
    sma_10001:"订单日",sma_10002:"注册日",ctr_1:"注册日期",pfe_3:"注册选列",
    jso_0:"明细关联",jso_1:"收入关联",jso_2:"销量关联",jso_3:"日历指标关联",jso_5:"合并分支关联",
    am_0:"订单行计数",am_1:"注册计数",am_2:"金额求和",am_3:"数量求和",am_4:"日历明细计数",am_6:"三个指标聚合",
    ctr_6:"补齐后限时",wcc_5:"重新过滤",jts_0:"补齐日期"
  };
  return labels[id]||sourceNames[id]||tag(id);
}

function upstream(plan,ends) {
  const found=new Set(), pending=ends.slice();
  while (pending.length) {
    const key=pending.pop();
    if (!found.has(key)) {
      found.add(key);
      pending.push(...plan[key].parents);
    }
  }
  return found;
}

// 追踪的是报表直接引用的分支。优化后 order_lines 在报表和比值内部有两个输出位置。
$("plan-scope").innerHTML='<option value="">全部节点</option>'+Object.keys(cases).map(id=>
  `<option value="${id}">${nodeName(id)}</option>`).join("");
function branchEnd(key,optimized){
  if(!key)return optimized?"wrd_1":"wrd_0";
  if(!optimized)return nodes[key].out;
  if(key===topId)return "cao_3";
  return after.cao_3.parents.find(id=>after[id].metrics.includes(nodeName(key)));
}
function operatorText(plan,key){
  const node=plan[key];
  if(node.metrics.length) {
    const names=node.metrics.join(" + ");
    if(node.metrics.length>1) return `${names}。合并三个相同粒度的订单指标，共用一份聚合结果。`;
    const id=Object.keys(cases).find(k=>nodeName(k)===names);
    return `${names}。${cases[id].work}`;
  }
  const operation=key.split("_")[0];
  if(operation==="pfe"){
    const next=usersOf(plan,key).map(k=>k.split("_")[0]);
    if(next.includes("jso"))return "保留 user 关联键和用户的地区、VIP 两个属性。";
    if(next.includes("am"))return "过滤已完成，保留指标输入和三个分组键，决定聚合粒度。";
    if(next.includes("wcc"))return "先保留指标输入、分组列和后续过滤需要的列。";
    return "只保留时间脊分支需要的日期列。";
  }
  const meaning={
    rss:`从 ${sourceNames[key]} 读取语义模型映射的列。`,
    sma:key==="sma_10001"?"用 ordered_at 生成订单日 metric_time__day。":"用 created_at 生成注册日 metric_time__day。",
    ctr:"把所在分支的日期限制在 2024 年 1 月 1 日至 7 日。",
    jso:"在聚合前按 user 实体关联用户维度，向订单明细补入地区与 VIP。",
    wcc:key==="wcc_5"?"补接时间脊后，再次判断地区和 VIP。":"过滤到 east 或 west 的 VIP 用户。",
    am:"按保留的分组列汇总。SQL 转换器按每个输入的 .agg 决定聚合函数。",
    cao:node.parents.length===2?"按天、地区、VIP 对齐两组结果，使分子分母出现在同一行。":"按共同分组键对齐报表各分支，保留七个指标。",
    jts:"用时间脊日期左关联已聚合的订单，给缺少事实记录的日期保留位置。",
    as:"将时间脊的日期列映射为查询需要的时间规格。",
    obl:"报表先按日期升序、收入降序、地区升序排序，再取前 20 行。",
    wrd:"结果出口。explain 在这里生成 SQL 与执行任务，不查询数据库。"
  };
  return meaning[operation];
}
function drawPlan(selected){
  const optimized=planMode==="after";
  const plan=optimized?after:before;
  const scope=$("plan-scope").value, end=branchEnd(scope,optimized);
  const focus=selected || end;
  const ids=Object.keys(plan), active=upstream(plan,[focus]);
  const count=ids.reduce((num,id)=>num+plan[id].parents.length,0);
  $("open-plan").href=optimized?"./diagrams/05-plan-after.png":"./diagrams/04-plan-before.png";
  $("plan-total").textContent=`18 层 · ${ids.length} 个节点 · ${count} 条边`;
  document.querySelectorAll("[data-plan]").forEach(b=>b.setAttribute("aria-pressed",planMode===b.dataset.plan));
  $("plan-note").innerHTML=scope?
    `<code>${nodeName(scope)}</code> 的报表分支末端是 <code>${end}</code>。选中 <code>${focus}</code>，高亮它与全部上游，共 ${active.size} 个节点。${optimized&&scope==="smp_0"?"比值内部另有一条 cm_7 计数分支。":""}`:
    optimized ? "顶层收入、销量、明细计数共用 <code>cm_15</code>，所以 <code>cao_3</code> 只接五个分支。比值内部仍用 <code>cm_7</code> 计算明细数。" :
    "七个结果交给 <code>cao_1</code>。随后由 <code>obl_0</code> 排序和限行，<code>wrd_0</code> 接收最终结果。图中同一个节点可以供多个下游引用。";
  const g=$("dataflow"), width=g.clientWidth;
  const layout=planLayout(width,optimized), {diagram}=layout;
  const sorted=ids.slice().sort((a,b)=>{
    const p=diagram.boxes[a], q=diagram.boxes[b];
    return p.row-q.row || p.x-q.x;
  });
  const edges=[], userEdges=[], bridges=[], boxes=[];
  const old=document.activeElement.dataset.flow;
  for(const id of sorted){
    const box=diagram.boxes[id];
    for(const parent of plan[id].parents){
      const fromUser=parent==="sma_10002";
      const kind=!active.has(id)?"plain":id===focus?"hot":fromUser?"user":"done";
      const points=planLink(layout,parent,id);
      const path=wire("d",parent,id,points,kind);
      if(fromUser)bridges.push(`<path class="bridge" d="${elbow(points)}"/>`);
      // 共用的线段先画浅色，再叠上当前分支的颜色。
      const paths=fromUser?userEdges:edges;
      if(kind==="plain")paths.unshift(path);
      else paths.push(path);
    }
    const mode=id===focus?"selected":active.has(id)?"active":"";
    const title=`${id} · ${plan[id].type}\n${operatorText(plan,id)}\n直接上游　${plan[id].parents.join(" · ")||"无"}\n直接下游　${usersOf(plan,id).join(" · ")||"无"}`;
    boxes.push(`<button class="op ${mode}" data-flow="${id}" aria-pressed="${id===focus}" title="${title}" aria-label="${title}"
      ${boxStyle(box)}><code>${id}</code><span>${opLabel(plan,id)}</span></button>`);
  }
  g.style.height=diagram.bottom+"px";
  g.innerHTML=diagram.rules+connectors("d",width,diagram.bottom,[...edges,...bridges,...userEdges])+boxes.join("");
  if(old)g.querySelector(`[data-flow="${old}"]`)?.focus({preventScroll:true});
  const n=plan[focus];
  $("plan-info").innerHTML=`<div><b>${focus}</b> <code>${n.type}</code><p>${operatorText(plan,focus)}</p></div>
    <div><span>直接上游</span> <code>${n.parents.join(" · ") || "源节点"}</code><br>
    <span>直接下游</span> <code>${usersOf(plan,focus).join(" · ") || "结果出口"}</code></div>
    <button id="show-all">显示全部连线</button>`;
  $("show-all").onclick=()=>{$("plan-scope").value="";drawPlan();};
  $("show-all").disabled=active.size===ids.length;
  if(!old) {
    const canvas=g.parentElement;
    canvas.scrollLeft=scope?diagram.boxes[focus].x-canvas.clientWidth/2:0;
  }
}
document.querySelectorAll("[data-plan]").forEach(b=>b.onclick=()=>{
  planMode=b.dataset.plan;
  drawPlan();
});
$("plan-scope").onchange=()=>drawPlan();
$("dataflow").onclick=e=>{
  const b=e.target.closest("button");
  if(b)drawPlan(b.dataset.flow);
};

// 这里保留完整 SQL，切换片段只移动滚动位置和高亮，不重写查询文本。
const topics=[
  ["订单输入",4,15,"sma_10001_cte 从订单明细取值。第 12 行给每条明细赋常量 1，后面按组求和得到明细行数。同一 CTE 也投影金额、数量和日历指标输入。"],
  ["用户输入",17,29,"sma_10002_cte 同时服务两种用途。订单分支取用户维度，注册分支取 created_at 映射出的日期和计数输入。"],
  ["注册数",31,57,"cm_8_cte 读取用户表，按注册日限制时间，再做地区和 VIP 过滤。SUM(user_signups) 计算组内注册记录数。"],
  ["订单时间",94,101,"ctr_0 把日期条件应用于按 ordered_at 截断得到的日粒度列。注册分支的日期列来自 created_at。"],
  ["维度关联与过滤",103,108,"jso_0 和 wcc_0 对应这里的 LEFT OUTER JOIN 和 WHERE。这里通过用户键取维度，并没有把订单日和用户注册日作为关联条件。"],
  ["明细聚合",80,84,"第 84 行构造 SUM(order_lines)。沿子查询向下看第 92 行的别名，以及第 109–112 行的三个 GROUP BY 键，便能把表达式和粒度连起来。"],
  ["分组与对齐",109,127,"先按天、地区、VIP 分组。接着用 FULL OUTER JOIN 对齐订单和注册结果，通过 COALESCE 取分组键。外层还会重新分组，MAX 用于取回已经算好的指标。"],
  ["比值",60,66,"cm_9_cte 取对齐后的明细数和注册数。分母用 NULLIF 避免除零，双方转为 DOUBLE PRECISION 再做除法。"],
  ["最终投影",131,141,"最外层 SELECT 按 INPUT_ORDER 排列十个输出。分组列按请求顺序输出，内部 GROUP BY 的书写顺序可以不同。"],
  ["指数与复用",143,166,"第 148 行将比值乘 100 得到 signup_index。第 156 和 166 行都引用 cm_9_cte。这体现 SQL 层的复用，是否物化由数据库决定。"],
  ["合并的订单指标",181,187,"优化后的 cm_15 对应这里的三条 SUM。比值内部仍有独立的订单计数，第 84 行和第 187 行可以一起看。"],
  ["时间脊补日",269,279,"从 mf_time_spine.ds 获取日期，左关联聚合后的订单。第 252 行做补零，第 319 和 321 行再次限制日期、地区与 VIP。没有匹配维度的行可能被过滤掉。"],
  ["排序与限行",332,337,"先做最终分组，再按 metric_time__day、gross_revenue DESC 和 user__region 排序，最后才 LIMIT 20。结果由 explain 返回，没有向数据库提交查询。"],
];
function highlight(line) {
  if (line.trimStart().startsWith("--")) return `<span class="comment">${esc(line)}</span>`;
  return esc(line).replace(/'[^']*'|\b(?:SELECT|FROM|LEFT|FULL|OUTER|JOIN|ON|AS|WHERE|GROUP|ORDER|BY|AND|IN|BETWEEN|DESC|LIMIT|WITH|CAST|SUM|COALESCE|DATE_TRUNC|NULLIF|MAX|DOUBLE|PRECISION)\b/g,
    part=>`<span class="${part.startsWith("'")?"str":"keyword"}">${part}</span>`);
}
function readSql(i,target,custom) {
  const [name,start,end,explanation]=custom??topics[i];
  const area=$("sql-lines");
  [...area.children].forEach((line,k)=>line.classList.toggle("lit", k+1>=start && k+1<=end));
  [...$("sql-nav").children].forEach((btn,k)=>btn.setAttribute("aria-pressed",i===k));
  $("sql-note").innerHTML=`<strong>${name} · L${start}${end===start?"":"–"+end}</strong>${explanation}`;
  const first = area.children[(target || start)-1];
  area.scrollTop=first.offsetTop-area.clientHeight*.17;
  area.scrollLeft=0;
}
$("stats").innerHTML=stages.map(row=>`<tr><td><code>${row.stage}</code></td><td>${row.nodes}</td><td>${row.selects}</td><td>${row.columns}</td></tr>`).join("");
$("sql-line-count").textContent=sqlLines.length+" 行";
$("sql-lines").innerHTML=sqlLines.map((l,i)=>`<div class="line"><span class="ln">${i+1}</span><code>${highlight(l)}</code></div>`).join("");
$("sql-nav").innerHTML=topics.map(([name,start],i)=>`<button data-topic="${i}">${name}<code>L${start}</code></button>`).join("");
$("sql-nav").onclick=e=>{
  const b=e.target.closest("button");
  if(b)readSql(+b.dataset.topic);
};
$("branch-detail").onclick=e=>{
  if(!e.target.closest("[data-sql-jump]"))return;
  const s=lessons[branchKey].parts[partIndex];
  readSql(-1,s.range[0],[nodeName(branchKey)+" · "+s.name,...s.range,s.why]);
  $("sql-nav").parentElement.scrollIntoView({block:"start"});
};
$("copy").onclick=async()=>{
  try {
    await navigator.clipboard.writeText(sql);
    $("copy").textContent="已复制";
  }catch{
    const temp=document.createElement("textarea");
    temp.value=sql;
    temp.style.cssText="position:fixed;top:0;left:-9999px";
    document.body.append(temp);
    temp.select();
    $("copy").textContent=document.execCommand("copy")?"已复制":"请打开 SQL 文件复制";
    temp.remove();
  }
  setTimeout(()=>$("copy").textContent="复制全文",2400);
};
renderSelection();
showLesson(branchKeys.find(key=>lessonHref(key)===location.hash)||branchKey);
drawPlan();
readSql(0);
if(location.hash===lessonHref(branchKey))$("branch").scrollIntoView();

// 字号和容器宽度改变时重新对齐节点与连线，保留用户的选择。
const widths=new WeakMap();
const resizeGraphs=new ResizeObserver(entries=>{
  for(const {target} of entries){
    if(widths.get(target)===target.clientWidth)continue;
    widths.set(target,target.clientWidth);
    if(target.id==="metric-graph")drawTopology();
    else if(target.id==="branch-plot")drawBranchPlot();
    else drawPlan(target.querySelector(".selected")?.dataset.flow);
  }
});
resizeGraphs.observe($("metric-graph"));
resizeGraphs.observe($("dataflow"));
resizeGraphs.observe($("branch-plot"));
