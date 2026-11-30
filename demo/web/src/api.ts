export async function request(action:string,method:string,token:string,query=''){
  const response=await fetch('/api/replay?action='+action+query,{
    method,headers:{Authorization:'Bearer '+token},signal:AbortSignal.timeout(30000)
  });
  if(!response.ok)throw Error('Java service returned HTTP '+response.status);
  return response.json();
}
export async function runtime():Promise<{hosted:boolean;broker:boolean}>{
  const res=await fetch('/api/replay?action=health');
  // The plain local static server has no API route.
  if(res.status===404 && ['localhost','127.0.0.1'].includes(location.hostname))return {hosted:false,broker:false};
  if(!res.ok)throw Error('Java runtime status unavailable (HTTP '+res.status+')');
  const result=await res.json();
  if(result.runtime==='browser')return {hosted:false,broker:false};
  if(result.runtime!=='java-postgres-kafka')throw Error('Unrecognized runtime');
  return {hosted:true,broker:result.brokerConfigured===true};
}
