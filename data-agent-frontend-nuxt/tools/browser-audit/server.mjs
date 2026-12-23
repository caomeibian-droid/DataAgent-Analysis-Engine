import {readdirSync,readFileSync} from 'node:fs';
import {resolve,dirname} from 'node:path';
import {fileURLToPath} from 'node:url';
const root=resolve(dirname(fileURLToPath(import.meta.url)),'../..');
const pnpm=resolve(root,'node_modules/.pnpm');
const vitePath=resolve(pnpm,readdirSync(pnpm).find(n=>n.startsWith('vite@')),'node_modules/vite/dist/node/index.js');
const vuePath=resolve(pnpm,readdirSync(pnpm).find(n=>n.startsWith('@vitejs+plugin-vue@')),'node_modules/@vitejs/plugin-vue/dist/index.mjs');
const {createServer}=await import('file:///'+vitePath.replaceAll('\\','/'));
const vue=(await import('file:///'+vuePath.replaceAll('\\','/'))).default;
let messages=[],mode='normal',nextId=1;
const fixture={name:'isolated-browser-fixture',configureServer(server){server.middlewares.use(async(req,res,next)=>{
 const url=new URL(req.url,'http://localhost');
 const json=(value,status=200)=>{res.statusCode=status;res.setHeader('Content-Type','application/json');res.end(JSON.stringify(value));};
 if(url.pathname==='/fixture/mode'){mode=url.searchParams.get('mode')||'normal';return json({mode});}
 if(url.pathname==='/api/sessions/browser-audit/messages'){
  if(req.method==='GET')return json(messages);
  let raw='';for await(const chunk of req)raw+=chunk;const msg=JSON.parse(raw);
  if(msg.role==='assistant'&&mode==='pending')return;
  if(msg.role==='assistant'&&mode==='failed')return json({message:'fixture save failure'},500);
  const saved={...msg,id:nextId++};messages.push(saved);return json(saved);
 }
 if(url.pathname==='/api/stream/search'){
  const name=mode==='normal'?'allowed':'denied';
  const capture=readFileSync(resolve(root,'../docs/audit-logs/http-sse-'+name+'.txt'),'utf8');
  const frames=capture.slice(capture.indexOf('data:')).replaceAll('\r\n','\n').split('\n\n').filter(Boolean);
  res.setHeader('Content-Type','text/event-stream');res.setHeader('Cache-Control','no-cache');res.flushHeaders();
  let i=0;const timer=setInterval(()=>{if(i<frames.length)res.write(frames[i++]+'\n\n');else{clearInterval(timer);res.end();}},80);
  res.on('close',()=>clearInterval(timer));return;
 }
 if(url.pathname.startsWith('/api/'))return json([]);
 next();
});}};
const server=await createServer({root,configFile:false,plugins:[vue(),fixture],resolve:{alias:{'~':resolve(root,'app')}},
 server:{host:'127.0.0.1',port:5179,strictPort:true},optimizeDeps:{include:['vue','pinia','vuetify','axios']}});
await server.listen();console.log('Browser fixture: http://127.0.0.1:5179/tools/browser-audit/index.html');
