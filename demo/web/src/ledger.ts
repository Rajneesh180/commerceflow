export type Row = [string,string,string,string,number,string,string,boolean];
export interface Sample {meta:{scale:number; records:number; net_line_value_gbp:string};rows:Row[]}
export type Mode = 'row'|'bulk';
export type Fault = 'none'|'rollback'|'ack'|'duplicate';
export interface Job {session:string;rows:Row[];mode:Mode;fault:Fault;hosted:boolean;offsets:number[]}
export interface Receipt {row:Row; attempts:number}

export function openLedger(session:string):Promise<IDBDatabase> {
  return new Promise((resolve,reject)=>{
    const request=indexedDB.open('commerceflow-v1-'+session,1);
    request.onupgradeneeded=()=>request.result.createObjectStore('ledger',{keyPath:'id'});
    request.onsuccess=()=>resolve(request.result);
    request.onerror=()=>reject(request.error);
  });
}

export async function readLedger(session:string):Promise<Receipt[]> {
  const db=await openLedger(session);
  try {
    return await new Promise((resolve,reject)=>{
      const request=db.transaction('ledger').objectStore('ledger').getAll();
      request.onsuccess=()=>resolve(request.result);
      request.onerror=()=>reject(request.error);
    });
  } finally {db.close();}
}

export function scaled(value:string,scale:number) {
  const [whole,fraction='']=value.split('.');
  if(fraction.length>scale) throw Error('Unexpected amount precision');
  return BigInt(whole+fraction.padEnd(scale,'0'));
}

export function decimal(value:bigint,scale:number) {
  const digits=(value<0n?-value:value).toString().padStart(scale+1,'0');
  return (value<0n?'-':'')+(scale?digits.slice(0,-scale)+'.'+digits.slice(-scale):digits);
}
