const el=id=>document.getElementById(id);
const fmt=(n,d=0)=>new Intl.NumberFormat('en-GB',{maximumFractionDigits:d}).format(n);
let evidence;
function node(tag,cls,text){const n=document.createElement(tag);if(cls)n.className=cls;if(text!==undefined)n.textContent=text;return n;}
function cards(id,items){el(id).replaceChildren(...items.map(([name,value])=>{const n=node('article','card');n.append(node('span','',name),node('strong','',value));return n;}));}
function median(values){const a=values.slice().sort((a,b)=>a-b);return (a[(a.length-1)>>1]+a[a.length>>1])/2;}
function benchmark(){
 const key=el('metric').value;const trials=evidence.benchmark.trials;const max=Math.max(...trials.map(t=>t[key]));
 const group=mode=>median(trials.filter(t=>t.mode===mode).map(t=>t[key]));
 el('benchmark').replaceChildren(...trials.map((t,i)=>{const row=node('div','bar-row');const track=node('div','track');const bar=node('div','bar '+t.mode);bar.style.width=(100*t[key]/max)+'%';track.append(bar);row.append(node('span','',t.mode+' · '+(i+1)),track,node('span','value',fmt(t[key],2)));return row;}));
 const r=group('row'),b=group('bulk');
 el('summary').textContent='Median: '+fmt(r,2)+' → '+fmt(b,2)+(key==='throughput'?' lines/s · '+fmt(b/r,2)+'× throughput':' '+(key==='p99'?'ms':'s')+' · '+fmt(100*(1-b/r),1)+'% reduction');
}
function daily(){const date=el('date').value;el('daily').replaceChildren(...evidence.daily.filter(d=>!date||d.day===date).map(d=>{const row=node('tr');for(const v of [d.day,fmt(d.line_count),fmt(d.net_units),d.net_value_gbp,fmt(d.cancellation_lines)])row.append(node('td','',v));return row;}));}
async function load(){try{
 const response=await fetch('evidence.json');if(!response.ok)throw Error('HTTP '+response.status);evidence=await response.json();
 const b=evidence.benchmark,s=evidence.source,r=evidence.recovery;const modes=m=>median(b.trials.filter(t=>t.mode===m).map(t=>t.throughput));
 cards('cards',[['Real transaction lines',fmt(s.records)],['Historical net line value','£'+fmt(Number(s.net_value_gbp),3)],['Optimized median lines/s',fmt(modes('bulk'))],['Full replay new rows',fmt(b.duplicate.new_rows)]]);
 cards('recovery',[['Backlog preserved',fmt(r.pending_during_outage)],['Final unique receipts',fmt(r.receipts)],['Duplicates handled',fmt(r.duplicate_deliveries)],['Payload mismatches',fmt(r.mismatched_payloads)]]);
 el('checks').replaceChildren(...r.checks.map(v=>node('li','',v)));el('bench-link').href=b.run;el('recovery-link').href=r.run;
 for(const d of evidence.daily){const opt=node('option','',d.day);opt.value=d.day;el('date').append(opt);}
 benchmark();daily();el('status').textContent='Evidence loaded · '+fmt(s.records)+' accepted source rows, '+fmt(s.rejected)+' rejected.';
 }catch(e){el('status').textContent='Archived evidence unavailable: '+e.message;}}
el('metric').addEventListener('change',()=>{if(evidence)benchmark();});el('date').addEventListener('change',()=>{if(evidence)daily();});load();
