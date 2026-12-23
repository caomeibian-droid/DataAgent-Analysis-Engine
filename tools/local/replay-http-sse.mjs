import { readFileSync, writeFileSync } from 'node:fs';
import { stripTypeScriptTypes } from 'node:module';
import assert from 'node:assert/strict';
const root = new URL('../../', import.meta.url);
const source = readFileSync(new URL('data-agent-frontend-nuxt/app/services/graph/index.ts', root), 'utf8');
const js = stripTypeScriptTypes(source, {mode:'transform'});
class ReplayEventSource {
 static CLOSED=2;
 constructor(url) {this.url=url;this.listeners=new Map();this.readyState=1;this.closeCount=0;ReplayEventSource.last=this;}
 addEventListener(type, fn) {this.listeners.set(type,fn);}
 close() {this.readyState=2;this.closeCount++;}
 async dispatch(type,data) {
  const event=new MessageEvent(type,{data});
  if(type==='message') await this.onmessage?.(event);
  else await this.listeners.get(type)?.(event);
 }
}
globalThis.EventSource=ReplayEventSource;
const service=(await import('data:text/javascript;base64,'+Buffer.from(js).toString('base64'))).default;
const summary=[];
const originalLog=console.log;
console.log=()=>{};
for(const scenario of ['allowed','denied']) {
 const wire=readFileSync(new URL('docs/audit-logs/http-sse-'+scenario+'.txt',root),'utf8');
 const messages=[];let completions=0,errors=0;
 await service.streamSearch({agentId:'1',conversationId:'replay',query:'test',humanFeedback:false,rejectedPlan:false,nl2sqlOnly:true},
  async response=>messages.push(response),async()=>errors++,async()=>completions++);
 const transport=ReplayEventSource.last;
 for(const frame of wire.replaceAll('\r\n','\n').split('\n\n')) {
  const lines=frame.split('\n');
  const event=lines.find(line=>line.startsWith('event:'))?.slice(6).trim()||'message';
  const data=lines.filter(line=>line.startsWith('data:')).map(line=>line.slice(5)).join('\n');
  if(data) await transport.dispatch(event,data);
 }
 await transport.onerror?.(new Event('error'));
 assert.equal(completions,1);assert.equal(errors,0);assert.equal(transport.readyState,2);assert.equal(transport.closeCount,1);
 assert.ok(messages.every(m=>typeof m.text==='string'&&m.text.length>0));
 const refusals=messages.filter(m=>m.text.includes('SQL 安全校验拒绝：')).length;
 assert.equal(refusals,scenario==='denied'?1:0);
 summary.push({scenario,displayEvents:messages.length,completions,errors,closeCount:transport.closeCount,refusals,
  scope:'Production frontend graph service replay of real HTTP wire; fake EventSource transport, no Vue/store/browser validation'});
}
console.log=originalLog;
writeFileSync(new URL('docs/audit-logs/frontend-sse-replay.json',root),JSON.stringify(summary,null,2));
console.log(JSON.stringify(summary,null,2));
