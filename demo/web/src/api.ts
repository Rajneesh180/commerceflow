export class ServiceError extends Error {
  constructor(readonly status:number){super('Java service returned HTTP '+status);}
}
export function transient(error:unknown){
  return error instanceof TypeError || (error instanceof DOMException && error.name==='TimeoutError') ||
    (error instanceof ServiceError && [429,502,503,504].includes(error.status));
}

export async function request(action:string,method:string,token:string,query=''){
  const response=await fetch('/api/replay?action='+action+query,{
    method,headers:{Authorization:'Bearer '+token},signal:AbortSignal.timeout(30000)
  });
  if(!response.ok)throw new ServiceError(response.status);
  return response.json();
}
export async function runtime():Promise<{hosted:boolean;broker:boolean}>{
  let res=await fetch('/api/replay?action=health');
  for(let attempt=0;attempt<2 && [502,503,504].includes(res.status);attempt++){
    await new Promise(resolve=>setTimeout(resolve,1500*(attempt+1)));
    res=await fetch('/api/replay?action=health');
  }
  // The plain local static server has no API route.
  if(res.status===404 && ['localhost','127.0.0.1'].includes(location.hostname))return {hosted:false,broker:false};
  if(!res.ok)throw Error('Java runtime status unavailable (HTTP '+res.status+')');
  const result=await res.json();
  if(result.runtime==='browser')return {hosted:false,broker:false};
  if(result.runtime!=='java-postgres-kafka')throw Error('Unrecognized runtime');
  return {hosted:true,broker:result.brokerConfigured===true};
}
