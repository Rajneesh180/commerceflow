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
