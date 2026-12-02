import {request,transient} from './api';
import {openLedger,type Job,type Row,type Receipt} from './ledger';

function commit(db:IDBDatabase, rows:Row[], rollback:boolean):Promise<number> {
  return new Promise((resolve,reject)=>{
    const tx=db.transaction('ledger','readwrite');
    const store=tx.objectStore('ledger');
    let added=0, pending=rows.length, conflict=false;
    tx.oncomplete=()=>resolve(added);
    tx.onabort=()=>reject(Error(conflict?'Conflicting event identity':rollback?'Injected rollback':'Ledger transaction aborted'));
    for(const row of rows){
      const get=store.get(row[0]);
      get.onsuccess=()=>{
        const prior:Receipt|undefined=get.result;
        if(prior && JSON.stringify(prior.row)!==JSON.stringify(row)){conflict=true;tx.abort();return;}
        if(!prior) added++;
        const put=store.put({id:row[0],row,attempts:(prior?.attempts??0)+1});
        put.onsuccess=()=>{if(--pending===0 && rollback) tx.abort();};
      };
    }
  });
}

self.onmessage=async ({data:job}:MessageEvent<Job>)=>{
  const start=performance.now();
  try {
    if(job.hosted){
      let retries=0,transportRetries=0;
      for(let i=0;i<job.offsets.length;){
        const start=i++;
        while(i<job.offsets.length && job.offsets[i]===job.offsets[i-1]+1)i++;
        const params=new URLSearchParams({offset:String(job.offsets[start]),count:String(i-start),mode:job.mode,fault:start===0?job.fault:'none'});
        for(let attempt=0;;attempt++){
          try{
            const result=await request('batch','POST',job.session,'&'+params);
            retries+=result.retries;break;
          }catch(error){
            if(attempt>=3 || !transient(error))throw error;
            transportRetries++;
            params.set('fault','none');
            await new Promise(resolve=>setTimeout(resolve,300*2**attempt+Math.random()*200));
          }
        }
      }
      postMessage({ms:performance.now()-start,retries,transportRetries});return;
    }
    const db=await openLedger(job.session);
    let retries=0;
    try {
      const batches=job.mode==='row'?job.rows.map(row=>[row]):[job.rows];
      for(const [i,batch] of batches.entries()){
        const fault=i===0?job.fault:'none';
        if(fault==='rollback'){
          try {await commit(db,batch,true);} catch(e){if(!(e instanceof Error)||e.message!=='Injected rollback') throw e;retries++;}
        }
        await commit(db,batch,false);
        if(fault==='ack'||fault==='duplicate'){
          if(fault==='ack') retries++;
          await commit(db,batch,false);
        }
      }
      postMessage({ms:performance.now()-start,retries});
    } finally {db.close();}
  } catch(e){postMessage({error:String(e)});}
};
