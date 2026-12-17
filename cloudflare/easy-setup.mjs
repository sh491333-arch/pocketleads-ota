// Runs only on a trusted GitHub runner. No provider credentials or user rows in output.
import {readFileSync,appendFileSync} from 'node:fs';
import {createHash,randomBytes} from 'node:crypto';
import {pathToFileURL} from 'node:url';
const worker='pocketleads-edge',domain='samimn7890',base='https://'+worker+'.'+domain+'.workers.dev';
const dbName='pocketleads-db',cron='* * * * *';
const script='/workers/scripts/'+worker;
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
export async function run({account,apiToken,mode='setup',send=fetch,pause=sleep,report=console.log}){
  if(!/^[a-f0-9]{32}$/i.test(account||'')||!apiToken)throw Error('GitHub Secrets mein CLOUDFLARE_ACCOUNT_ID aur CLOUDFLARE_API_TOKEN check karein.');
  if(!['setup','check','update'].includes(mode))throw Error('Invalid action');
  async function cf(path,method='GET',data){
    const headers={Authorization:'Bearer '+apiToken};
    const opts={method,headers,redirect:'error',signal:AbortSignal.timeout(55000)};
    if(data instanceof FormData)opts.body=data;
    else if(data){headers['Content-Type']='application/json';opts.body=JSON.stringify(data);}
    const response=await send('https://api.cloudflare.com/client/v4/accounts/'+account+path,opts);
    const json=await response.json().catch(()=>({}));
    if(!response.ok||!json.success)throw Error('Cloudflare '+method+' '+path.split('?')[0]+' HTTP '+response.status+' code '+Number(json.errors?.[0]?.code||0)+'. Check token, selected account and Worker.');
    return json.result;
  }
  const origin=await cf('/workers/subdomain');
  if(origin?.subdomain!==domain)throw Error('Wrong Cloudflare account or changed workers.dev address. Nothing deployed.');
  const settings=await cf(script+'/settings'),bindings=settings.bindings;
  if(!Array.isArray(bindings))throw Error('No existing Worker bindings detected.');
  const named=name=>bindings.find(b=>b.name===name);
  if(named('PL_KV')?.type!=='kv_namespace'||!named('CF_EDGE_SECRET'))throw Error('Existing PL_KV or CF_EDGE_SECRET missing. Check Worker bindings.');
  if(named('DB')&&named('DB').type!=='d1')throw Error('DB name is already in use.');
  if(settings.assets||bindings.some(x=>!x.name||x.type==='assets'))throw Error('Custom asset deployment requires review.');
  const schedules=async()=>{
    const x=await cf(script+'/schedules'),list=Array.isArray(x)?x:x?.schedules;
    if(!Array.isArray(list))throw Error('Cannot verify schedules');
    return list.map(x=>({cron:x.cron}));
  };
  const existing=await schedules();
  if(existing.some(x=>x.cron!==cron))throw Error('Custom Cron detected. Check existing schedules first.');
  const dbBinding=named('DB');
  if(mode!=='check'&&!dbBinding&&named('PL_SCALE_ENABLED')&&named('PL_SCALE_ENABLED').text!=='0')throw Error('Check existing scale switch before connecting a new database.');
  let id=dbBinding?.id||dbBinding?.database_id;
  if(dbBinding&&!id)throw Error('Could not verify existing DB.');
  if(id){
    const info=await cf('/d1/database/'+id);
    if(info.uuid!==id||info.name!==dbName)throw Error('Existing database has another name. No changes made.');
  }else{
    const list=await cf('/d1/database?name='+dbName);
    if(!Array.isArray(list))throw Error('Cannot confirm database list.');
    const match=list.filter(x=>x.name===dbName);
    if(match.length>1)throw Error('Ambiguous database name.');
    id=match[0]?.uuid;
    if(!id&&mode==='setup')id=(await cf('/d1/database','POST',{name:dbName})).uuid;
  }
  if(mode==='check'){
    const response=await send(base+'/exec?action=scaleConfig',{redirect:'error',signal:AbortSignal.timeout(20000)});
    const state=await response.json().catch(()=>({}));
    report('Worker and PL_KV detected. DB bound '+!!dbBinding+'. Minute cron '+!!existing.length+'. Scale active '+(state.active===true)+'. Read only, balances NOT TESTED.');
    if(!id||!dbBinding||!existing.length||!state.active)throw Error('Setup incomplete. Use setup after checking your Sheet.');
    return;
  }
  if(!id||(!dbBinding&&mode==='update'))throw Error('Use setup first. No new connection made.');
  report('Existing Worker and PL_KV detected. '+(dbBinding?'Reusing DB.':'D1 located for first connection.'));
  const token=randomBytes(32).toString('hex');
  const src=readFileSync(new URL('cloudflare_worker.js',import.meta.url),'utf8');
  if(!src.includes('__PL_INSTALL_DIGEST__')||!src.includes('__PL_INSTALL_UNTIL__'))throw Error('Wrong Worker file');
  const code=src.replace('__PL_INSTALL_DIGEST__',createHash('sha256').update(token).digest('hex')).replace('__PL_INSTALL_UNTIL__',String(Date.now()+15*60000));
  const next=bindings.map(b=>({name:b.name,type:'inherit'}));
  if(!dbBinding)next.push({type:'d1',name:'DB',id});
  const metadata={main_module:'worker.mjs',bindings:next,bindings_inherit:'strict',
    compatibility_date:settings.compatibility_date||'2024-12-01',compatibility_flags:settings.compatibility_flags||[]};
  for(const prop of ['observability','logpush','tags','tail_consumers','limits']){
    if(settings[prop]!=null)metadata[prop]=settings[prop];
  }
  if(settings.placement?.mode==='smart')metadata.placement={mode:'smart'};
  else if(settings.placement?.mode && settings.placement.mode!=='off')throw Error('Custom placement requires review.');
  const form=new FormData();
  form.set('metadata',new Blob([JSON.stringify(metadata)],{type:'application/json'}),'metadata.json');
  form.set('worker.mjs',new Blob([code],{type:'application/javascript+module'}),'worker.mjs');
  await cf(script,'PUT',form);
  report('Worker uploaded. Checking existing bindings.');
  const current=(await cf(script+'/settings')).bindings;
  if(!current?.some(x=>x.name==='DB'&&(x.id||x.database_id)===id)||bindings.some(b=>!current.some(x=>x.name===b.name&&x.type===b.type)))throw Error('Binding verification failed. Check Worker before proceeding.');
  if(!existing.length)await cf(script+'/schedules','PUT',[{cron}]);
  if(!(await schedules()).some(x=>x.cron===cron))throw Error('Cron not confirmed. Retry setup.');
  async function stage(phase){
    for(let n=0;n<10;n++){
      if(n)await pause(3500);
      const r=await send(base+'/_pl_install',{method:'POST',redirect:'error',headers:{'X-PL-Install':token,'X-PL-Phase':phase},signal:AbortSignal.timeout(115000)});
      const x=await r.json().catch(()=>({}));
      if(x.issue&&/^[A-Z0-9_]{3,64}$/.test(x.issue))throw Error('Check stopped. '+x.issue+'. See START-HERE.md.');
      if(r.ok&&x.version==='10.28.3'&&x.status==='ok'&&Number.isSafeInteger(x.verified)&&x.verified>0&&typeof x.active==='boolean'){
        if(phase==='active'&&!x.active)continue;
        return x;
      }
    }
    throw Error('Worker change not confirmed. Check Scale status before retry.');
  }
  const result=await stage(mode==='setup'?'setup':'verify');
  report('Sheet and D1 matched for '+result.verified+' accounts. Added '+result.inserted+'.');
  if(!result.active){
    if(mode!=='setup')throw Error('Scale off. Select setup during maintenance.');
    const check=await stage('verify');
    if(check.verified!==result.verified||check.active)throw Error('Accounts or activation changed. Check again.');
    await cf(script+'/secrets','PUT',{type:'secret_text',name:'PL_SCALE_ENABLED',text:'1'});
    report('Scale activation submitted. Keep extraction paused until confirmation.');
  }
  const final=await stage('active');
  const state=await (await send(base+'/exec?action=scaleConfig',{redirect:'error',signal:AbortSignal.timeout(20000)})).json();
  if(final.verified!==result.verified||!state.active||!final.active)throw Error('Final verification incomplete. Keep users paused and check Scale status.');
  report('Verified '+final.verified+' accounts. Scale active. No Live promotion performed.');
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
  const report=msg=>{console.log(msg);if(process.env.GITHUB_STEP_SUMMARY)appendFileSync(process.env.GITHUB_STEP_SUMMARY,'- '+msg+'\n');};
  try{await run({account:process.env.CLOUDFLARE_ACCOUNT_ID,apiToken:process.env.CLOUDFLARE_API_TOKEN,mode:process.env.PL_MODE,report});}
  catch(e){report('STOP. '+e.message);process.exitCode=1;}
}
