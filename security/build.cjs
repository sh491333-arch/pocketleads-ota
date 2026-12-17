const fs=require('fs'),path=require('path'),es=require('esbuild'),vm=require('vm');
const sources=new Map();const root=path.resolve(process.argv[2]),file=p=>path.join(root,p),read=p=>sources.get(p)??fs.readFileSync(file(p),'utf8'),write=(p,t)=>fs.writeFileSync(file(p),t);
const edge='https://pocketleads-edge.samimn7890.workers.dev',version=JSON.parse(read('manifest.json')).version;
const files=fs.readdirSync(root,{recursive:true}).filter(f=>fs.statSync(file(f)).isFile()).sort();
for(const x of files)if(x.endsWith('.js'))sources.set(x,read(x));
const crm=read('templates/PocketLeads_Mobile_CRM.html');
const safe=s=>s.replace(/samimn7890@gmail\.com/gi,'pocketleadspro.support@gmail.com').replace(/(?:91)?9330165250/g,'').replace(/diagnostics/gi,'details').replace(/chrome-extension:\/\//g,'app://').replace(/https:\/\/raw\.githubusercontent\.com\/sh491333-arch\/pocketleads-ota\/main\/ota-version.json/g,edge+'/exec?action=otaversion&channel=live').replace(/https:\/\/(?:raw\.githubusercontent\.com|github\.com)\/[^'"<\s]*/gi,edge).replace(/apify/gi,x=>x==='APIFY'?'SEARCHPROXY':x[0]==='A'?'SearchProxy':'searchProxy');
const parts={},ranges=new Map(),cache=new Map(),chunks=[];let offset=0,id=0;
function add(s){chunks.push(s);offset+=Buffer.byteLength(s)}
function compile(name,raw){
 if(cache.has(name))return cache.get(name);
 let s=raw??read(name);
 if(name==='config/runtime.js')s=s.replace('chrome.runtime.getManifest().version',JSON.stringify(version));
 if(name==='controllers/index.js'){
  s=s.replace("const key = url+'?v='","const key = url+'&v='");
  s=s.replace(/const candidateUrls = \[[^\]]*india-pincodes\.json'[^\]]*\];/,"const candidateUrls=['"+edge+"/exec?action=postcodes&cc=IN'];").replace(/'https:\/\/raw\.githubusercontent\.com\/[^']+\/postcodes\/v1\/'\s*\+\s*cc\s*\+\s*'\.bin'/,"'"+edge+"/exec?action=postcodes&cc='+cc");
  s=s.replace(/const templateUrl = chrome.runtime.getURL\('templates\/PocketLeads_Mobile_CRM.html'\);/,'').replace("fetch(templateUrl, { cache: 'no-store' })",()=> 'Promise.resolve(new Response('+JSON.stringify(crm)+'))');
  if(s.includes('india-pincodes.json')||s.includes('fetch(templateUrl'))throw Error('asset hook');
 }
 if(name==='chrome-ota-v8-runtime.js')s=s.replace('const isDirectNativeCandidate =','if(rawUrl.includes("/exec?action=postcodes&"))return origFetch(input,init); const isDirectNativeCandidate =').replace(/const DEFAULT_MANIFEST = .*;/,'const DEFAULT_MANIFEST = '+JSON.stringify({version,name:"PocketLeads"})+';');
 s=safe(s);
 let out=es.transformSync(s,{minifySyntax:false,minifyWhitespace:false,minifyIdentifiers:false,drop:['console','debugger'],target:'es2021',legalComments:'none',sourcefile:name}).code;
 new vm.Script(out,{filename:name});cache.set(name,out);return out;
}
const duplicates=['chrome-ota-patch.js','libs/pl-ota-bridge-v40.js','chrome-android-polyfill.js'];
const scripts=/<script\b([^>]*)>([\s\S]*?)<\/script\s*>/gi;
const main='views/index.html',now=[],later=[];
let n=0;
function getName(f,a,b){
 const src=a.match(/\bsrc=["']([^"'?]+)/i)?.[1];
 if(!src)return {name:'inline'+n++,raw:b};
 const name=path.posix.resolve('/',path.dirname(f),src).slice(1);
 if(duplicates.includes(name))return null;
 if(!files.includes(name))throw Error('Missing '+name);
 return {name};
}
const clean=s=>safe(s.replace(/NumberChecker\.(AI|cloud)/gi,'secure verification').replace(/<!--[\s\S]*?-->/g,''));
let html=clean(read(main)).replace(scripts,(m,a,b)=>{
 const p=getName(main,a,b);if(p)(/\bdefer\b/i.test(a)?later:now).push(p);return '';
});
for(const {name,raw} of [...now,...later,{name:'welcome',raw:fs.readFileSync(path.join(__dirname,'welcome.js'),'utf8')}]){
 if(ranges.has(name))continue;
 const out=compile(name,raw);ranges.set(name,{offset,length:Buffer.byteLength(out)});add(out+'\n;\n');
}
write(main,html.replace('<head>',`<head><meta name="referrer" content="no-referrer"><meta http-equiv="Content-Security-Policy" content="object-src 'none'; base-uri 'self'; frame-src 'self'; form-action 'self'">`).replace('</head>' ,'<script defer src="/app.bundle.js"></script></head>'));
// Auxiliary scripts execute in separate WebViews. Keep their exact plain UTF-8 source ranges visible for review.
function part(name,label,raw){
 if(!ranges.has(name)){
  const source=compile(name,raw);
  add('\nfunction pocketLeadsAux'+(id++)+'(){\n');
  ranges.set(name,{offset,length:Buffer.byteLength(source)});add(source+'\n}\n');
 }
 const key='parts/'+label+'.js';parts[key]=ranges.get(name);return '/'+key;
}
for(const [label,name] of Object.entries({wa:'chrome-wa-tab-bridge.js',pre:'whatsapp/wa_preload.js',page:'whatsapp/pageBridge.js',inject:'whatsapp/inject.js',ghost:'libs/ghost-parser.js'}))part(name,label);
for(const f of files){
 if(f===main)continue;
 if(/\.(js|map)$/.test(f)||f==='manifest.json'||f.startsWith('rules/')||f.includes('india-pincodes.json')||f.startsWith('templates/')){fs.rmSync(file(f));continue}
 if(f.endsWith('.html'))write(f,clean(read(f)).replace(scripts,(m,a,b)=>{
 const p=getName(f,a,b);return p?'<script '+(/\bdefer\b/i.test(a)?'defer ':'')+'src="'+part(p.name,n++,p.raw)+'"></script>':'';
 }));
 if(f.endsWith('.css'))write(f,safe(read(f).replace(/\/\*[\s\S]*?\*\//g,'')));
}
const bundle=chunks.join('');new vm.Script(bundle);
write('app.bundle.js',bundle);write('build.json',JSON.stringify({version,name:"PocketLeads",parts}));
for(const n of fs.readdirSync(root,{recursive:true})){
 if(!fs.statSync(file(n)).isFile())continue;
 if(/\.(?:map|pem|jks|p12|key|env|keystore|bak|gs|sql|log|zip)$|(?:^|\/)(?:\.env|google-services\.json|local\.properties|service.account.*\.json)$|super-admin/i.test(n))throw Error('Restricted customer file');
 if(/\.(?:html|js|css|json|txt|xml)$/i.test(n)&&/-----BEGIN [ A-Z]*PRIVATE KEY-----|AIza[\w-]{35}|gh[pousr]_[\w]{30,}|github\.com|githubusercontent\.com|script\.google\.com|super[ _-]?admin|pl_sa_|diagnostics|apify|https?:[/][/](?:[a-z0-9.-]+[.])?(?:numberchecker|serper|scrappa)[.](?:ai|cloud|dev|com|co)\b|places[.]googleapis[.]com|9330165250|samimn7890@gmail|sourceMappingURL=/i.test(fs.readFileSync(file(n),'utf8')))throw Error('Restricted customer content: '+n);
}
console.log('Customer',version,offset,'bytes',cache.size,'source units');
