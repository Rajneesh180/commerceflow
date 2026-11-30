import React,{useEffect,useRef,useState} from 'react';
import {createRoot} from 'react-dom/client';
import uPlot from 'uplot';
import 'uplot/dist/uPlot.min.css';
import './control.css';
import {runtime} from './api';
import {loadSample,Replay,sessionId} from './runtime';
import {scaled,decimal,type Mode,type Fault,type Row} from './ledger';

function Signal({values}:{values:number[]}){
  const ref=useRef<HTMLDivElement>(null),chart=useRef<uPlot|null>(null);
  useEffect(()=>{
    const el=ref.current!;
    chart.current=new uPlot({width:el.clientWidth,height:170,legend:{show:false},scales:{x:{time:false,range:()=>[0,59]},y:{range:(_,min,max)=>[0,Math.max(10,(max||0)*1.1)]}},axes:[{show:false},{side:1,size:44,stroke:'#62716d',grid:{stroke:'#dee5de'},ticks:{show:false}}],
      series:[{label:'Interval'},{label:'Committed lines/s',stroke:'#007961',fill:'rgba(37,148,116,.12)',width:2,points:{show:false}}]},[[],[]],el);
    const ro=new ResizeObserver(()=>chart.current?.setSize({width:el.clientWidth,height:170}));ro.observe(el);
    return ()=>{ro.disconnect();chart.current?.destroy();chart.current=null;};
  },[]);
  useEffect(()=>{chart.current?.setData([values.map((_,i)=>i),values]);},[values]);
  return <div ref={ref} aria-label="Throughput in lines per second, last 60 samples"/>;
}
const stages=['Source','Workers','Ledger','Reconcile'];
const faults:Record<Fault,string>={none:'No fault armed',ack:'Lose acknowledgement',rollback:'Abort transaction',duplicate:'Redeliver batch'};
function App(){
  const [,render]=useState(0),[r,setReplay]=useState<Replay>(),[error,setError]=useState('');
  const [telemetry,setTelemetry]=useState('');
  const [speed,setSpeed]=useState(60),[workers,setWorkers]=useState(2),[mode,setMode]=useState<Mode>('bulk');
  const [stage,setStage]=useState(0),[query,setQuery]=useState(''),[page,setPage]=useState(0),[filter,setFilter]=useState('all'),[selected,setSelected]=useState<Row>();
  useEffect(()=>{Promise.all([loadSample(),sessionId(),runtime()]).then(async([sample,id,config])=>{
    const hosted=config.hosted;
    if(hosted && sessionStorage.getItem('cf-owner')!==id){sessionStorage.setItem('cf-owner',id);sessionStorage.removeItem('cf-remote');}
    const token=sessionStorage.getItem('cf-remote')??id;
    const run=new Replay(hosted?token:id,sample,()=>render(x=>x+1),hosted,config.broker);await run.restore();
    if(run.receipts.size)run.status=run.receipts.size===sample.rows.length?'Complete':'Paused';setReplay(run);
  }).catch(e=>setError(String(e)));},[]);
  useEffect(()=>{
    if(!r?.broker || r.status==='Running' || !r.receipts.size || r.projected>=r.receipts.size)return;
    let cancelled=false;
    const timer=setTimeout(()=>r.restore().then(()=>{if(!cancelled)render(x=>x+1);}).catch(e=>{if(!cancelled)setError(String(e));}),2000);
    return ()=>{cancelled=true;clearTimeout(timer);};
  });
  const rows=r?.sample.rows??[],n=r?.receipts.size??0,scale=r?.sample.meta.scale??2;
  const busy=['Running','Pausing','Resetting'].includes(r?.status??''),full=!!r&&n===rows.length;
  const matches=rows.filter(row=>(filter==='all'||(filter==='returns'?row[7]:r?.receipts.has(row[0])))&&[row[0],row[1],row[2]].some(s=>s.toLowerCase().includes(query.trim().toLowerCase())));
  const index=Math.min(page,Math.max(0,Math.ceil(matches.length/8)-1));
  const posted=rows.filter(row=>r?.receipts.has(row[0]));
  const total=posted.reduce((v,row)=>v+scaled(row[5],scale)*BigInt(row[4]),0n);
  const reconciled=r?.hosted?scaled(r.net,scale)===total && r.mismatches===0:true;
  const expected=r?scaled(r.sample.meta.net_line_value_gbp,scale):0n;
  const duplicates=[...(r?.receipts.values()??[])].reduce((a,b)=>a+b-1,0);
  const sorted=[...(r?.latency??[])].sort((a,b)=>a-b);
  const state=r?.status??(error?'Unavailable':'Loading');
  const details=[`The first ${rows.length.toLocaleString()} accepted UCI source lines retain their workbook-derived identities, signed quantities and decimal GBP prices.`,
    `${workers} worker${workers===1?'':'s'} dispatch ${mode==='bulk'?'atomic batches':'one transaction per row'} to ${r?.hosted?'Java / PostgreSQL':'IndexedDB'}. Pause drains in-flight work.`,
    `${n} unique ledger entries. Redelivery compares the stored payload and suppresses repeat financial effects. ${duplicates} duplicate deliveries recorded.`,
    `Quantity × unit price on committed rows: £${decimal(total,scale)}. Full-source sample manifest: £${r?.sample.meta.net_line_value_gbp??'—'}.`];
  return <><header><div className="brand"><i aria-hidden="true">≋</i>CommerceFlow</div><nav><a href="#explorer">Explorer</a><a href="/evidence.html">CI evidence ↗</a></nav></header><main>
    <section className="intro"><div><span className="eyebrow">OPERATIONS / HISTORICAL REPLAY</span><h1>Replay control center</h1><p>Inspect historical retail lines as they move from source to ledger.</p></div><aside><b>{r?.hosted?"Java workspace":"Browser workspace"}</b><small>{r?.hosted?(r.broker?"Java 21 · PostgreSQL · Apache Kafka":"Java 21 · PostgreSQL"):"Web Workers · IndexedDB"}</small><small>{r?.hosted?(r.broker?"Historical source replay":"Kafka offline · outbox retained"):"Hosted Java / Kafka offline"}</small></aside></section>
    {(error||r?.error)&&<p role="alert">{error||r?.error}</p>}
    <section className="controls"><div className="panelhead"><h2>Replay session</h2><span className={'badge '+(state==='Running'?'on':'')} role="status">{state}</span></div>
    <div className="form"><label>Ingestion engine<select disabled={busy} value={mode} onChange={e=>setMode(e.target.value as Mode)}><option value="row">Original · row commits</option><option value="bulk">Optimized · batch commits</option></select></label>
    <label>Target speed<select disabled={busy} value={speed} onChange={e=>setSpeed(+e.target.value)}>{[20,60,200,1000].map(v=><option key={v} value={v}>{v} lines/s</option>)}</select></label>
    <label>Workers<select aria-label="Workers" disabled={busy} value={workers} onChange={e=>setWorkers(+e.target.value)}>{[1,2,4].map(v=><option key={v}>{v}</option>)}</select></label>
    <div className="buttons"><button className="primary" disabled={!r||full||(busy&&state!=='Running')} onClick={()=>state==='Running'?r?.pause():void r?.run(speed,workers,mode)}>{state==='Running'?'Pause':n&&!full?'Resume':'Start replay'}</button>
    <button disabled={!r||busy||(!n&&!r.error)} onClick={()=>{void r?.reset();setTelemetry('');setSelected(undefined);}}>Reset</button></div></div></section>
    <section className="metrics">{[['Throughput',r?.rate??0,'lines/s'],['Batch p95',sorted.length?sorted[Math.ceil(sorted.length*.95)-1].toFixed(1):'—','ms'],['Source backlog',r?rows.length-n:'—','lines'],['Retry attempts',r?.retries??0,'retries']].map(([k,v,u])=><article key={k}><span>{k}</span><strong>{v}<small>{u}</small></strong></article>)}</section>
    <div className="grid"><section className="panel"><div className="panelhead"><h2>Processing throughput</h2><small>lines / second</small></div><Signal values={r?.history??[]}/><div className="legend"><span className="dot"/> {r?.hosted?"Java batch acknowledgements":"Browser commits"} <span>{n.toLocaleString()} / {rows.length.toLocaleString()} lines</span></div></section>
    <section className="panel balance"><small>FINANCIAL RECONCILIATION</small><h2>Net line value</h2><strong id="value">£{decimal(total,scale)}</strong><p>{full?(total===expected&&reconciled?'Matched source manifest':'Mismatch with source manifest'):'Awaiting full replay'}</p><div className="track"><i style={{width:(rows.length?n/rows.length*100:0)+'%'}}/></div><small>Manifest · £{r?.sample.meta.net_line_value_gbp??'—'}</small></section></div>
    <section className="panel"><div className="panelhead"><h2>Processing pipeline</h2><small>Session scope</small></div><div className="stages">{stages.map((s,i)=><button aria-pressed={stage===i} key={s} onClick={()=>setStage(i)}>{s}</button>)}</div><p>{details[stage]}</p>
    <div className="fault"><label>Failure experiment<select value={r?.fault??'none'} disabled={!r||full} onChange={e=>{if(r){r.fault=e.target.value as Fault;render(x=>x+1);}}}>{Object.entries(faults).map(([k,v])=><option key={k} value={k}>{v}</option>)}</select></label><small>Applies once to the next dispatched batch. Duplicate deliveries: <b id="duplicates">{duplicates}</b></small></div></section>
    {r?.hosted&&<section className="panel"><div className="panelhead"><h2>Broker delivery</h2><small>{r.broker?"PostgreSQL outbox → Apache Kafka → projection":"Kafka offline · committed events retained in PostgreSQL"}</small></div><p>{r.pending} pending · {r.projected} unique consumer receipts · {r.mismatches} ledger reconciliation differences</p><button onClick={async()=>{
      try{const response=await fetch('/api/replay?action=metrics',{headers:{Authorization:'Bearer '+r.session}});
        if(!response.ok)throw Error('Metrics unavailable');setTelemetry(await response.text());}catch(e){setError(String(e));}
    }}>Inspect Prometheus metrics</button>{telemetry&&<pre>{telemetry}</pre>}</section>}
    <section className="panel" id="explorer"><div className="panelhead"><h2>Transaction explorer</h2><small>{matches.length.toLocaleString()} matches</small></div><div className="search"><input aria-label="Search transactions" placeholder="Search invoice, SKU or event ID" value={query} onChange={e=>{setQuery(e.target.value);setPage(0);}}/><select aria-label="Filter transactions" value={filter} onChange={e=>{setFilter(e.target.value);setPage(0);}}><option value="all">All source lines</option><option value="posted">Committed</option><option value="returns">Cancellations</option></select></div>
    <div className="table"><table><thead><tr>{['Invoice','SKU','Source time','Units','Value (GBP)','Ledger'].map(k=><th key={k}>{k}</th>)}</tr></thead><tbody>{matches.slice(index*8,index*8+8).map(row=><tr key={row[0]}><td><button className="link" onClick={()=>setSelected(row)}>{row[1]}</button></td><td>{row[2]}</td><td>{row[3].replace('T',' ')}</td><td>{row[4]}</td><td>{row[6]}</td><td>{r?.receipts.has(row[0])?'Committed':'Queued'}</td></tr>)}</tbody></table></div>{!matches.length&&<p>No matching source lines.</p>}
    {selected&&<div className="detail"><button onClick={()=>setSelected(undefined)}>Close details</button><b>Invoice {selected[1]} · SKU {selected[2]}</b><code>{selected[0]}</code><span>{selected[4]} units × £{selected[5]} = £{selected[6]}</span></div>}
    <div className="pages"><button disabled={!index} onClick={()=>setPage(index-1)}>Previous</button><small>{matches.length?index+1:0} / {Math.ceil(matches.length/8)}</small><button disabled={(index+1)*8>=matches.length} onClick={()=>setPage(index+1)}>Next</button></div></section>
    <footer><span>Historical records · Chen, D. (2012) · <a href="https://archive.ics.uci.edu/dataset/502/online+retail+ii">UCI Online Retail II</a> · CC BY 4.0</span><a href="https://github.com/Rajneesh180/commerceflow">Source repository ↗</a></footer></main></>;
}
createRoot(document.getElementById('root')!).render(<App/>);
