"""Create a standalone report for paired Windows loopback measurements."""
import csv
import json
import math
import statistics
import sys
from collections import defaultdict
from pathlib import Path

COUNTS = "ok errors status503 io_errors bad connects skipped incomplete".split()
VALUES = "rps p50_us p95_us p99_us mib_s server_cores client_cores system_cpu_pct peak_ws_mib peak_private_mib handles_peak".split()

def load(path):
    records = {}
    with Path(path).open(newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            key = (r["scenario"], *(int(r[k]) for k in ("workers", "concurrency", "rate", "round")))
            if key in records:
                raise ValueError(f"Repeated measurement {key} in {path}")
            row = {k:int(r[k]) for k in COUNTS}
            row.update({k:float(r[k]) for k in VALUES + ["seconds", "warmup_s", "size"]})
            row["worker"] = sum(map(float, r["worker_cores"].split()))
            if not all(math.isfinite(v) and v >= 0 for v in row.values()):
                raise ValueError(f"Invalid metric {key} in {path}")
            if row["errors"] != row["status503"] + row["io_errors"] + row["bad"]:
                raise ValueError(f"Inconsistent error counts {key} in {path}")
            records[key] = row
    return records

def summarize(rows):
    d = {k:sum(r[k] for r in rows) for k in COUNTS}
    for k in VALUES + ["worker"]:
        samples = [r[k] for r in rows if not k.endswith("_us") or r["ok"] > 0]
        d[k] = statistics.median(samples) if samples else None
    total = d["ok"] + d["errors"]
    for k in ("errors", "status503", "io_errors", "bad"):
        d[k+"_pct"] = d[k] * 100 / total if total else None
    return d

def build(left, right):
    a, b = load(left), load(right)
    pairs = defaultdict(list)
    for key in a:
        if key not in b:
            continue
        if any(a[key][k]!=b[key][k] for k in ("seconds", "warmup_s", "size")):
            raise ValueError(f"Different test parameters in {key}")
        pairs[key[:-1]].append(key)
    if not pairs:
        raise ValueError("No paired data")
    rows = []
    for (name,w,c,rate), keys in pairs.items():
        rows.append(dict(s=name,w=w,c=c,rate=rate,n=len(keys),
            a=summarize([a[k] for k in keys]), b=summarize([b[k] for k in keys])))
    payload = json.dumps(rows, ensure_ascii=False, allow_nan=False, separators=(",",":")).replace("<",r"\u003c")
    matched = sum(len(keys) for keys in pairs.values())
    hdr = f"{matched} 对测量 · {len(rows)} 组配置"
    if len(a)!=matched or len(b)!=matched:
        hdr += f" · 仅含匹配轮次，原始数据 {len(a)} / {len(b)} 轮"
    return PAGE.replace("@@COUNT@@",hdr).replace("/*DATA*/",payload)

PAGE = r"""<!DOCTYPE html>
<html lang="zh-CN"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>AEG-Maia · Windows 压测对比</title>
<style>
:root{--fg:#192e40;--muted:#526477;--line:#d9e2ea;--before:#8294ab;--after:#04796d;--red:#b34029}
*{box-sizing:border-box}body{margin:0;background:#f6f8fa;color:var(--fg);font:14px/1.55 "Segoe UI","Microsoft YaHei",sans-serif;font-variant-numeric:tabular-nums}
main{margin:auto;max-width:1520px;padding:0 clamp(14px,3vw,48px) 24px}
header,.row,.filters{display:flex;align-items:center;flex-wrap:wrap;justify-content:space-between;gap:12px}
header{border-bottom:1px solid var(--line);padding:20px 0}header b{font-size:18px;letter-spacing:.04em}
.brand{border-left:7px solid var(--after);padding-left:10px}
h1,h2,h3,p{margin:0}h1{font-weight:680;font-size:clamp(24px,2.3vw,34px);margin:20px 0 3px}h2{font-size:19px}h3{font-size:15px}
p,small,label,footer{font-size:13px;color:var(--muted)}small{display:block}
section{margin:22px 0}.filters{gap:9px;justify-content:flex-start}
label{display:inline-flex;align-items:center;gap:6px}
select{border:1px solid #ccd7e2;background:white;font:inherit;color:var(--fg);padding:6px 9px;border-radius:7px;cursor:pointer}
.stats,.charts{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:14px;margin-top:12px}
.card{background:white;border:1px solid var(--line);border-radius:13px;min-width:0}
.stats .card,.charts .card{padding:16px 18px}
.stats .card:first-child{background:#173144;border-color:#173144;color:#fff}
.stats .card:first-child :is(p,small){color:#d0e2f0}
.metric{font-size:clamp(24px,2.2vw,32px);font-weight:650;letter-spacing:-.035em;line-height:1.65}
.metric span{letter-spacing:0;font-size:13px;font-weight:500;margin-left:5px}
.charts{grid-template-columns:1fr 1fr}.legend{font-size:13px}.legend i{display:inline-block;background:var(--before);height:9px;width:14px;border-radius:2px;margin:0 5px 0 12px}
.legend i+span{color:var(--muted)}.legend i:last-of-type{background:var(--after)}
.bars{display:grid;gap:9px;margin-top:13px}
.item{display:grid;grid-template-columns:62px minmax(55px,1fr) 82px 77px;column-gap:10px;align-items:center;font-size:13px}
.pair{display:grid;gap:5px}.track{background:#edf1f5;height:9px;border-radius:2px;overflow:hidden}.bar{height:100%;background:var(--before)}
.track+.track .bar{background:var(--after)}
.num{text-align:right;line-height:1.3;color:var(--muted)}.num strong{display:block;color:var(--fg);font-weight:620}
.up{color:var(--after)}.down{color:var(--red)}.right{text-align:right}.caution{color:#a45315;font-weight:650}
.note{margin-top:11px;line-height:1.75}
.wrap{overflow:auto;max-height:685px;margin-top:12px}
table{width:100%;border-spacing:0;text-align:right;white-space:nowrap;font-size:13px}
th,td{padding:10px 12px;border-bottom:1px solid #e5ebf0}th{position:sticky;top:0;background:#eaf0f5;z-index:1;color:#405468;font-weight:630}
td:first-child,th:first-child{text-align:left;position:sticky;left:0;background:#fff;box-shadow:1px 0 var(--line)}
th:first-child{background:#eaf0f5;z-index:2}tr:hover td{background:#f3f8fb}td b{font-weight:650}
td small{font-size:12px}.sep{border-left:1px solid #e5ebf0}
footer{padding-top:16px;border-top:1px solid var(--line)}footer p+p{margin-top:5px}
@media(max-width:1000px){.charts{grid-template-columns:1fr}.stats{grid-template-columns:repeat(2,minmax(0,1fr))}}
@media(max-width:580px){.stats,.charts{gap:8px}.stats .card,.charts .card{padding:10px}.item{grid-template-columns:43px minmax(30px,1fr) 65px 66px;column-gap:6px;font-size:12px}th,td{padding:8px}.metric{font-size:22px}.metric span{font-size:12px}.legend i:first-child{margin-left:0}}
@media print{body{background:white}*{print-color-adjust:exact}.card{break-inside:avoid}.wrap{max-height:none;overflow:visible}table,td small{font-size:9px}th,td{padding:4px 5px}tr{break-inside:avoid}}
</style></head>
<body><main>
<header><b class="brand">AEG-Maia</b><div class="legend"><i></i><span>优化前 · 6378751</span><i></i>优化后 · 本机复测</div></header>
<h1>Windows 性能对比</h1>
<p>Windows 11 x64 · Ryzen 7 9700X · 8 核 16 线程 · Release · 本机回环 &nbsp; / &nbsp; @@COUNT@@</p>
<section id="summary"><h2>HTTP/1.1 长连接</h2><p>2 字节响应 · 以下统计只包含不限速的主实验</p>
<div class="stats" id="metrics"></div><p id="findings" class="note"></p></section>
<section id="plots"><div class="row"><h2>长连接负载曲线</h2><div class="filters">
<label>对比维度<select id="axis"><option value="w">固定 Worker 数</option><option value="c">固定并发数</option></select></label>
<label id="pick"><span id="choice"></span><select id="point"></select></label></div></div>
<div class="charts"><div class="card"><h3>成功请求/秒</h3><div id="rps" class="bars"></div></div>
<div class="card"><h3>P99 延迟 · 毫秒</h3><div id="p99" class="bars"></div></div></div>
<p class="note" id="plotNote"></p></section>
<section id="extra" hidden><h2>重点场景 · 双 Worker</h2><p>从优化前到复测的变化。每 IP 限额主动触发 503，I/O 错误单列。</p>
<div class="card wrap"><table><thead><tr><th>场景</th><th>并发</th><th>轮数</th><th>成功请求/秒</th><th>吞吐变化</th><th>P99 ms</th><th>Worker 核数</th><th>I/O 错误</th><th>503</th></tr></thead><tbody id="extraRows"></tbody></table></div></section>
<section><div class="row"><div><h2>全部场景</h2><small id="summaryCount"></small></div>
<div class="filters"><label>指标<select id="view"><option value="speed">吞吐与延迟</option><option value="fail">错误与拒绝</option><option value="cpu">CPU 与内存</option></select></label>
<label>场景<select id="scene"></select></label><label>Worker<select id="worker"></select></label><label>并发<select id="concurrency"></select></label>
<label>筛选<select id="focus"><option value="all">全部</option><option value="loss">吞吐下降</option><option value="slow">P99 上升</option><option value="io">复测仍有 I/O 错误</option><option value="error">任一版有失败</option></select></label></div></div>
<div class="card wrap"><table><thead id="head"></thead><tbody id="body"></tbody></table></div>
<p class="note" id="help"></p></section>
<footer>
<p><b>口径</b>　按场景、Worker 数、目标并发和速率匹配同轮次测量。每组的吞吐、延迟和资源用量取各版逐轮中位数，变化率以优化前的中位数为分母。计数跨轮累加。分母为零或无样本时显示“—”。</p>
<p><b>失败率</b>　失败次数除以已完成的成功与失败尝试总数。未完成和错过的发送机会单列。每 IP 限额测试中 503 表示预期拒绝，I/O 错误另计。并发为客户端目标数量，建连失败时实际在线数可能更低，P99 只包含成功响应。</p>
<p><b>配置</b>　反代对照组的上游空闲池上限为每个 Worker 32 条，标注“池 256”的场景使用 256 条。反代上游为单独的双 Worker Maia。客户端与服务端共享主机，整机 CPU 包含上游、客户端及其他进程。</p>
</footer></main>
<script>
const rows=/*DATA*/;
const $=id=>document.getElementById(id);
const names={http:"长连接",proxy:"反代 · 池 32",pool:"反代 · 池 256",proxy_control:"反代 · 池 32 复测",static:"静态 64 KiB",static_check:"静态复测",paced:"定速",short:"短连接",limit:"每 IP 限额",burst:"突发建连",ramp:"分批建连",longwarm:"延长预热",delay:"重试退避",soak:"持续负载",reload:"带载重载"};
const scenarioName=s=>Object.hasOwn(names,s)?names[s]:"其他";
const f=(x,d=0)=>Number.isFinite(x)?x.toLocaleString("en-US",{minimumFractionDigits:d,maximumFractionDigits:d}):"—";
const pct=(x,d=1)=>Number.isFinite(x)?(x>0?"+":"")+f(x,x&&Math.abs(x)<0.05?4:d)+"%":"—";
const frac=(x,y)=>Number.isFinite(x)&&Number.isFinite(y)&&x>0?100*(y-x)/x:null;
const delta=(r,k)=>frac(r.a[k],r.b[k]);
const style=(v,lower=false)=>!v?"":((v<0)===lower?"up":"down");
const tag=(v,lower=false)=>'<b class="'+style(v,lower)+'">'+pct(v)+'</b>';
const total=(a,k)=>a.reduce((s,r)=>s+r[k],0);
const combos=(a,k)=>[...new Set(a.map(r=>r[k]))].sort((a,b)=>a-b);
const paired=(a,b,d=0)=>'<div class="num">'+f(a,d)+'<strong>'+f(b,d)+'</strong></div>';
const main=rows.filter(r=>r.s==="http"&&!r.rate);
const title=r=>r.w+" Worker · 并发 "+f(r.c);
const card=(label,value,unit,note)=>'<div class="card"><p>'+label+'</p><div class="metric">'+value+'<span>'+unit+'</span></div><small>'+note+'</small></div>';
const median=arr=>{let x=arr.filter(Number.isFinite).sort((a,b)=>a-b),n=x.length;return n?(x[Math.floor((n-1)/2)]+x[Math.floor(n/2)])/2:null};
function summary(){
 if(!main.length){$("summary").hidden=$("plots").hidden=true;return}
 const a=main.map(r=>r.a),b=main.map(r=>r.b),changes=main.map(r=>delta(r,"rps")),p99=main.map(r=>delta(r,"p99_us"));
 const best=main.reduce((x,y)=>y.b.rps>x.b.rps?y:x),io=k=>f(total(k,"io_errors"));
 $("metrics").innerHTML=card("复测最高组吞吐",f(best.b.rps),"请求/秒",title(best))+
  card("各组吞吐变化的中位数",tag(median(changes)),"",changes.filter(x=>x>0).length+" 组上升 · "+changes.filter(x=>x<0).length+" 组下降")+
  card("各组 P99 变化的中位数",tag(median(p99),true),"",p99.filter(x=>x<0).length+" 组缩短 · "+p99.filter(x=>x>0).length+" 组延长")+
  card("复测 I/O 错误",io(b),"次","优化前 "+io(a)+" 次 · "+total(main,"n")+" 轮");
 const extremes=main.filter(r=>delta(r,"rps")!==null).sort((x,y)=>delta(y,"rps")-delta(x,"rps"));
 function explain(r,t){
   return t+"出现在 "+title(r)+"，从 "+f(r.a.rps)+" 到 "+f(r.b.rps)+" 请求/秒（"+tag(delta(r,"rps"))+"）。";
 }
 let text="";
 if(extremes.length&&delta(extremes[0],"rps")>0)text+=explain(extremes[0],"最大吞吐增幅");
 if(extremes.length&&delta(extremes.at(-1),"rps")<0)text+=explain(extremes.at(-1),"最大吞吐降幅");
 $("findings").innerHTML=text+" 本节各组等权。单次差异可能受测量波动影响。";
}
function featured(){
 const order=["burst","ramp","proxy","pool","proxy_control","static","soak","reload","limit"];
 const subset=rows.filter(r=>r.w===2&&order.includes(r.s)&&r.c===(["burst","ramp"].includes(r.s)?1024:128))
                  .sort((x,y)=>order.indexOf(x.s)-order.indexOf(y.s));
 if(!subset.length)return;
 $("extra").hidden=false;
 $("extraRows").innerHTML=subset.map(r=>{
  const pair=(k,d=0)=>{
   const value=x=>f(k==="p99_us"&&x!=null?x/1000:x,d);
   const flag=(k==="io_errors"||k==="status503"&&r.s!=="limit")&&r.b[k]>0?"down":"";
   return '<td class="sep"><span style="color:var(--muted)">'+value(r.a[k])+' → </span><b class="'+flag+'">'+value(r.b[k])+'</b></td>';
  };
  return '<tr><td><b>'+scenarioName(r.s)+'</b></td><td>'+f(r.c)+'</td><td>'+r.n+'</td>'+pair("rps")+'<td>'+tag(delta(r,"rps"))+'</td>'+pair("p99_us",3)+pair("worker",2)+pair("io_errors")+pair("status503")+'</tr>';
 }).join("");
}
function bars(id,a,k,axis,div,d){
 const mx=Math.max(0,...a.flatMap(r=>[r.a[k],r.b[k]]).filter(Number.isFinite));
 const bar=v=>'<div class="track"><div class="bar" style="width:'+(mx&&v!=null?100*v/mx:0)+'%"></div></div>';
 const scale=v=>v!=null?v/div:null;
 $(id).innerHTML=a.map(r=>'<div class="item" title="'+title(r)+' · 失败 '+f(r.a.errors)+' → '+f(r.b.errors)+'"><b>'+f(r[axis])+(r.a.errors||r.b.errors?'<span class="caution"> *</span>':'')+'</b><div class="pair">'+bar(r.a[k])+bar(r.b[k])+'</div>'+paired(scale(r.a[k]),scale(r.b[k]),d)+'<div class="right">'+tag(delta(r,k),k!=="rps")+'</div></div>').join("");
}
function charts(){
 if(!main.length)return;
 let fixed=$("axis").value,axis=fixed==="w"?"c":"w",a=main.filter(r=>r[fixed]===+$("point").value).sort((x,y)=>x[axis]-y[axis]);
 bars("rps",a,"rps",axis,1,0);bars("p99",a,"p99_us",axis,1000,3);
 $("plotNote").textContent="左侧数字为"+(axis==="w"?" Worker 数":"目标并发数")+"。灰色上条为优化前，绿色下条为优化后。星号代表至少一版存在失败尝试，详情见错误与拒绝。";
}
function options(){
 let k=$("axis").value,p=$("point");p.innerHTML="";
 $("choice").textContent=k==="w"?"Worker":"并发";
 let values=combos(main,k);
 for(let v of values)p.add(new Option(f(v),v));
 p.value=values.includes(k==="w"?2:64)?(k==="w"?2:64):values[0];
 charts();
}
const cols={
 speed:[["成功请求/秒","rps",1],["P99 ms","p99_us",3],["失败率 %","errors_pct",5],["失败","errors"],["P50 ms","p50_us",3],["P95 ms","p95_us",3],["正文 MiB/s","mib_s",2]],
 fail:[["成功","ok"],["失败","errors"],["失败率 %","errors_pct",5],["503","status503"],["503 %","status503_pct",5],["I/O","io_errors"],["I/O %","io_errors_pct",5],["异常响应","bad"],["异常 %","bad_pct",5],["未完成","incomplete"],["跳过","skipped"],["建连","connects"]],
 cpu:[["Worker 核数","worker",3],["服务端核数","server_cores",3],["客户端核数","client_cores",3],["整机 CPU %","system_cpu_pct",2],["工作集 MiB","peak_ws_mib",2],["私有 MiB","peak_private_mib",2],["句柄峰值","handles_peak"]]
};
function table(){
 let scene=$("scene").value,w=+$("worker").value,c=+$("concurrency").value,group=$("view").value,mode=$("focus").value;
 let list=rows.filter(r=>(!scene||scene===r.s)&&(!w||w===r.w)&&(!c||c===r.c)&&
   ({all:true,loss:delta(r,"rps")<0,slow:delta(r,"p99_us")>0,io:!!r.b.io_errors,error:!!(r.a.errors||r.b.errors)})[mode]);
 let order=Object.keys(names);
 list.sort((x,y)=>order.indexOf(x.s)-order.indexOf(y.s)||x.w-y.w||x.c-y.c||x.rate-y.rate);
 let columns=cols[group],change=k=>k==="rps"||k==="p99_us";
 $("summaryCount").textContent=list.length+" 组 · 每格上方为优化前，下方为优化后";
 $("head").innerHTML="<tr><th>场景 / 目标速率</th><th>Worker</th><th>并发</th><th>轮数</th>"+columns.map(([h,k])=>'<th class="sep">'+h+'</th>'+(change(k)?'<th>变化</th>':'')).join("")+"</tr>";
 $("body").innerHTML=list.map(r=>'<tr><td><b>'+scenarioName(r.s)+'</b>'+(r.rate?'<small>'+f(r.rate)+' 请求/秒</small>':'')+'</td><td>'+r.w+'</td><td>'+f(r.c)+'</td><td>'+r.n+'</td>'+columns.map(([h,k,d])=>{
  const value=v=>k.endsWith("_us")&&v!=null?v/1000:v;
  return '<td class="sep">'+paired(value(r.a[k]),value(r.b[k]),d)+'</td>'+(change(k)?'<td>'+tag(delta(r,k),k!=="rps")+'</td>':'');
 }).join("")+"</tr>").join("")||'<tr><td colspan="18">当前条件下没有匹配的数据。</td></tr>';
 $("help").textContent=({speed:"绿色变化表示吞吐增加或 P99 缩短，红色表示反向变化。错误与拒绝、CPU 与内存可通过指标菜单查看。",fail:"失败包含 503、I/O 错误和异常响应，三类比例的分母均为成功数与失败数之和。连接限额测试主动触发 503，请单独查看 I/O 错误。",cpu:"CPU 时间折算为平均占用的逻辑核数。Worker 核数包含所有代，服务端核数另含 master。工作集与私有内存取被测实例的进程合计峰值，共享页可能重复计入工作集。"})[group];
}
function select(id,items,fmt){
 $(id).add(new Option("全部",""));
 for(let x of items)$(id).add(new Option(fmt(x),x));
}
select("scene",[...new Set(rows.map(r=>r.s))],scenarioName);
select("worker",combos(rows,"w"),f);
select("concurrency",combos(rows,"c"),f);
for(let id of ["scene","worker","concurrency","focus","view"])$(id).onchange=table;
$("axis").onchange=options;$("point").onchange=charts;
summary();featured();options();table();
</script></body></html>"""
if __name__ == "__main__":
    src1,src2,dest=sys.argv[1:]
    Path(dest).write_text(build(src1,src2),encoding="utf-8")
