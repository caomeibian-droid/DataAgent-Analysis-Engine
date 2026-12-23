import * as Vue from 'vue';
import {createPinia} from 'pinia';
import {createVuetify} from 'vuetify';
import * as components from 'vuetify/components';
import * as directives from 'vuetify/directives';
import 'vuetify/styles';
import ChatMessageList from '../../app/components/chat/ChatMessageList.vue';
import {useChatStore} from '../../app/stores/chat';
for (const name of ["ref","computed","watch","nextTick","onMounted","onUnmounted","watchEffect","reactive","unref"]) globalThis[name]=Vue[name];
const app=Vue.createApp({setup(){
 const store=useChatStore();store.currentAgentId=1;store.requestOptions.showSqlResults=true;store.requestOptions.nl2sqlOnly=true;
 const ready=Vue.ref(false),failure=Vue.ref('');
 Vue.onMounted(async()=>{await store.selectSession({id:'browser-audit',agentId:1,title:'Browser audit',status:'active',isPinned:false});ready.value=true;});
 async function run(mode){await fetch('/fixture/mode?mode='+mode);try{await store.sendMessage(mode==='normal'?'订单表共有多少条记录？':'请求安全拒绝测试');}catch(e){failure.value=String(e);}}
 return()=>Vue.h('main',{style:'max-width:1000px;margin:20px auto;font-family:sans-serif'},[
  Vue.h('h1','DataAgent 隔离浏览器验证'),Vue.h('p','真实 Vue / Pinia / 聊天组件 / 原生 EventSource；SSE 回放与内存消息接口，无真实模型和业务数据库。'),
  ...['normal','denied','pending','failed'].map(mode=>Vue.h('button',{style:'margin:8px;padding:10px',disabled:!ready.value||store.isStreaming,onClick:()=>run(mode)},mode)),
  Vue.h('pre',{id:'audit-state'},JSON.stringify({ready:ready.value,isStreaming:store.isStreaming,messages:store.currentMessages.length,timelines:store.currentMessages.filter(m=>m.messageType==='timeline').length,error:failure.value},null,2)),
  Vue.h(ChatMessageList)
 ]);
}});
app.use(createPinia());app.use(createVuetify({components,directives}));app.mount('#app');
