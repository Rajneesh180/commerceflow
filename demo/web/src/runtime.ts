import {request} from './api';
import {readLedger, type Fault,type Mode,type Row,type Sample,type Job} from './ledger';
export async function loadSample():Promise<Sample>{
  const response=await fetch('/replay-data.json');
  if(!response.ok) throw Error('Historical sample unavailable');
  const bytes=await response.arrayBuffer();
  const hash=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',bytes)),b=>b.toString(16).padStart(2,'0')).join('');
  if(hash!=='b5336837e327ee3067cc34184351ec8852f2a32c148d0651d91eeb5fa496c3fe') throw Error('Sample checksum mismatch');
  return JSON.parse(new TextDecoder().decode(bytes));
}
export async function sessionId():Promise<string>{
  const claim=(id:string)=>new Promise<boolean>((resolve,reject)=>{
    navigator.locks.request('commerceflow-'+id,{ifAvailable:true},lock=>{
      resolve(!!lock);if(lock) return new Promise<void>(()=>{});
    }).catch(reject);
  });
  let id=sessionStorage.getItem('cf-session');
  if(!id || !await claim(id)){id=crypto.randomUUID();await claim(id);sessionStorage.setItem('cf-session',id);}
  return id;
}
export class Replay {
  status='Ready'; receipts= new Map<string,number>(); retries=0; latency:number[]=[];
  history:number[]=[]; rate=0;fault:Fault='none';error='';
  private active=false; private transportRetries=0;
  pending=0; projected=0; net='0'; mismatches=0;
  private offsets:Map<string,number>;
  constructor(public session:string,readonly sample:Sample,readonly update:()=>void,readonly hosted:boolean,readonly broker:boolean){
    this.offsets=new Map(sample.rows.map((row,i)=>[row[0],i]));
  }
  async restore(){
    if(this.hosted){
      const s=await request('session','GET',this.session);
      this.receipts=new Map(s.entries);this.retries=s.retries+this.transportRetries;this.net=s.net;
      this.pending=s.pending;this.projected=s.receipts;this.mismatches=s.mismatches??0;return;
    }
    const canonical=new Map(this.sample.rows.map(row=>[row[0],JSON.stringify(row)]));
    const entries=await readLedger(this.session);
    for(const receipt of entries){
      if(canonical.get(receipt.row[0])!==JSON.stringify(receipt.row))throw Error('Persisted ledger differs from verified source');
    }
    this.receipts=new Map(entries.map(r=>[r.row[0],r.attempts]));
  }
  async run(speed:number,count:number,mode:Mode){
    if(this.active)return;
    this.active=true;this.status='Running';this.error='';this.update();
    const queue=this.sample.rows.filter(row=>!this.receipts.has(row[0]));
    const pool:Worker[]=[];
    let cursor=0,finished=0,previous=performance.now();
    const tick=()=>{
      const now=performance.now();
      this.rate=Math.round(finished*1000/Math.max(1,now-previous));finished=0;previous=now;
      this.history=[...this.history.slice(-59),this.rate];this.update();
    };
    const clock=setInterval(tick,1000);
    const start=performance.now();
    const lane=async()=>{
      const worker=new Worker('/assets/worker.js',{type:'module'});pool.push(worker);
      while(this.status==='Running' && cursor<queue.length){
        const offset=cursor;
        const rows:Row[]=queue.slice(cursor,cursor+Math.max(1,Math.min(this.hosted?32:16,Math.ceil(speed/count/(this.hosted?2:8)))));
        cursor+=rows.length;
        const due=start+offset*1000/speed;
        await new Promise(r=>setTimeout(r,Math.max(0,due-performance.now())));
        if(this.status!=='Running')return;
        const job:Job={session:this.session,mode,rows,hosted:this.hosted,offsets:rows.map(row=>this.offsets.get(row[0])!),fault:this.fault};this.fault='none';
        const result=await new Promise<{ms:number;retries:number;transportRetries?:number}>((resolve,reject)=>{
          worker.onmessage=e=>e.data.error?reject(Error(e.data.error)):resolve(e.data);
          worker.onerror=()=>reject(Error('Worker failed'));
          worker.postMessage(job);
        });
        this.latency.push(result.ms);this.transportRetries+=result.transportRetries??0;this.retries+=result.retries+(result.transportRetries??0);
        rows.forEach((row,i)=>this.receipts.set(row[0],1+Number((job.fault==='ack'||job.fault==='duplicate')&&(mode==='bulk'||i===0))));
        finished+=rows.length;this.update();
      }
    };
    try{
      await Promise.all(Array.from({length:count},()=>lane().catch(e=>{this.status='Failed';this.error=String(e);})));

    }finally{
      clearInterval(clock);pool.forEach(w=>w.terminate());if(finished)tick();this.rate=0;
      try{await this.restore();if(this.status!=='Failed')this.status=this.receipts.size===this.sample.rows.length?'Complete':'Paused';}catch(e){this.status='Failed';this.error=String(e);}
      this.active=false;this.update();
    }
  }
  pause(){if(this.active){this.status='Pausing';this.update();}}
  async reset(){
    if(this.active)return;
    this.status='Resetting';this.update();
    try{
      if(this.hosted){
        await request('reset','POST',this.session);
        this.session=crypto.randomUUID();sessionStorage.setItem('cf-remote',this.session);
        this.pending=0;this.projected=0;this.net='0';this.mismatches=0;
      } else await new Promise<void>((resolve,reject)=>{const r=indexedDB.deleteDatabase('commerceflow-v1-'+this.session);r.onsuccess=()=>resolve();r.onerror=()=>reject(r.error);});
      this.receipts.clear();this.history=[];this.latency=[];this.transportRetries=0;this.retries=0;this.fault='none';this.status='Ready';this.error='';
    }catch(e){this.status='Failed';this.error=String(e);}
    this.update();
  }
}
