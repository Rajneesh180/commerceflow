const $=id=>document.getElementById(id);
const number=v=>new Intl.NumberFormat('en-GB').format(v);
const currency=v=>'£'+String(v);
let daily=[];
function el(tag,cls,value){
  const e=document.createElement(tag);if(cls)e.className=cls;if(value!==undefined)e.textContent=value;return e;
}
function cards(id,items,cls){
  $(id).replaceChildren(...items.map(([label,value])=>{
    const e=el('div',cls);e.append(el('span','',label),el('strong','',value));return e;
  }));
}
function render(s){
  cards('cards',[
    ['Committed transaction lines',number(s.ledger_lines)],['Net line value',currency(s.net_value_gbp)],
    ['Net units',number(s.net_units)],['Cancellation lines',number(s.cancellation_lines)]
  ],'metric');
  cards('pipeline',[
    ['Durable outbox entries',number(s.outbox_events)],['Awaiting publication',number(s.pending_outbox)],
    ['Downstream receipts',number(s.consumer_receipts)],['Ledger mismatched days',number(s.ledger_mismatched_days)],
    ['Projection mismatched days',number(s.projection_mismatched_days)]
  ],'stage');
  daily=s.daily;renderDaily();
  $('status').textContent='Observed '+new Date(s.observed_at).toLocaleString()+' · refresh manually for new database state.';
}
function renderDaily(){
  const selected=$('filter').value,rows=daily.filter(d=>!selected||d.day===selected);
  $('daily').replaceChildren(...rows.slice().reverse().map(d=>{
    const row=el('tr');for(const v of [d.day,number(d.line_count),number(d.net_units),currency(d.net_value_gbp),number(d.cancellation_lines)])row.append(el('td','',v));return row;
  }));
  if(!rows.length){const row=el('tr'),cell=el('td','','No matching recorded dates');cell.colSpan=5;row.append(cell);$('daily').append(row);}
  const ns='http://www.w3.org/2000/svg',svg=document.createElementNS(ns,'svg');
  svg.setAttribute('viewBox','0 0 600 100');svg.setAttribute('role','img');svg.setAttribute('aria-label','Daily transaction counts');
  const max=Math.max(1,...rows.map(d=>d.line_count)),width=600/Math.max(1,rows.length);
  rows.forEach((d,i)=>{const rect=document.createElementNS(ns,'rect'),h=96*d.line_count/max;
    for(const [k,v] of Object.entries({x:i*width,y:100-h,width:Math.max(1,width-2),height:h,class:'bar'}))rect.setAttribute(k,v);
    const title=document.createElementNS(ns,'title');title.textContent=d.day+': '+number(d.line_count)+' lines';rect.append(title);svg.append(rect);});
  $('chart').replaceChildren(svg);
}
async function refresh(){
  $('refresh').disabled=true;$('status').textContent='Reading database snapshot…';
  try{const r=await fetch('/api/snapshot',{signal:AbortSignal.timeout(15000)});if(!r.ok)throw new Error('HTTP '+r.status);render(await r.json());}
  catch(e){$('status').textContent='Snapshot unavailable. Previous values, if displayed, are stale. '+e.message;}
  finally{$('refresh').disabled=false;}
}
$('refresh').addEventListener('click',refresh);$('filter').addEventListener('change',renderDaily);refresh();
