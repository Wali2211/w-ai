// W AI by Muhammed Wali — multi-provider AI gateway (env-gated keys, never hardcoded)
const http=require('http'),fs=require('fs'),path=require('path');
const PORT=process.env.PORT||3000;
const P=[
 {id:'astra',label:'✨ GPT-6.3 Astra',provider:'AnyLLM',base:process.env.ANYLLM_BASE_URL||'https://anyllm.pro/v1',key:'ANYLLM_API_KEY',model:process.env.ANYLLM_MODEL||'gpt-6.3-astra'},
 {id:'inferway',label:'🧠 Qwen4 35B',provider:'Inferway',base:process.env.INFERWAY_BASE_URL||'https://api.inferway.ai/v1',key:'INFERWAY_API_KEY',model:process.env.INFERWAY_MODEL||'qwen/qwen4-35b-a3b-uncensored'},
 {id:'xkiro',label:'⚡ xKiro Qwen',provider:'xKiro',base:'https://api.xkiro.com/v1',key:'XKIRO_API_KEY',model:process.env.XKIRO_MODEL||'qwen3.8-omni-flash-free'},
 {id:'zai',label:'🔷 GLM-4.7 Flash',provider:'Z.AI',base:'https://api.z.ai/api/paas/v4',key:'ZAI_API_KEY',model:process.env.ZAI_MODEL||'glm-4.7-flash'},
 {id:'gemini',label:'♊ Gemini',provider:'Google',gemini:true,key:'GEMINI_API_KEY',model:process.env.GEMINI_TEXT_MODEL||'gemini-3.5-flash-lite'},
 {id:'groq',label:'🚀 Llama 3.3 70B',provider:'Groq',base:'https://api.groq.com/openai/v1',key:'GROQ_API_KEY',model:process.env.GROQ_MODEL||'llama-3.3-70b-versatile'},
 {id:'openrouter',label:'🌐 OpenRouter',provider:'OpenRouter',base:'https://openrouter.ai/api/v1',key:'OPENROUTER_API_KEY',model:process.env.OPENROUTER_CHAT_MODEL||'meta-llama/llama-3.3-70b-instruct:free'},
 {id:'mistral',label:'🌬️ Mistral Small',provider:'Mistral',base:'https://api.mistral.ai/v1',key:'MISTRAL_API_KEY',model:process.env.MISTRAL_MODEL||'mistral-small-latest'},
 {id:'cohere',label:'🪸 Cohere',provider:'Cohere',base:'https://api.cohere.com/compatibility/v1',key:'COHERE_API_KEY',model:process.env.COHERE_MODEL||'command-a-03-2025'},
 {id:'sambanova',label:'💃 GPT-OSS 120B',provider:'SambaNova',base:'https://api.sambanova.ai/v1',key:'SAMBANOVA_API_KEY',model:process.env.SAMBANOVA_MODEL||'gpt-oss-120b'},
 {id:'kilo',label:'🆓 Kilo Free',provider:'Kilo (keyless)',base:'https://ai-gateway.kilo.ai/api/v1',key:null,model:process.env.KILO_MODEL||'kilo-auto/free'},
];
const active=p=>!p.key||!!process.env[p.key];
const SYS='You are W AI, created by Muhammed Wali. Elite, aura, precise, deep. Give complete structured answers, match user language. Never claim browsing.';
async function callProvider(p,msgs,heavy,stream,res){
  const body={model:p.model,messages:[{role:'system',content:SYS},...msgs],max_tokens:heavy?8192:2048,temperature:heavy?0.85:0.7,top_p:0.95,stream:!!stream};
  if(p.gemini){
    const r=await fetch(`https://generativelanguage.googleapis.com/v1beta/models/${p.model}:generateContent?key=${process.env[p.key]}`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({contents:msgs.map(m=>({role:m.role==='assistant'?'model':'user',parts:[{text:m.content}]})) ,systemInstruction:{parts:[{text:SYS}]},generationConfig:{maxOutputTokens:body.max_tokens,temperature:body.temperature}}),signal:AbortSignal.timeout(90000)});
    if(!r.ok)throw new Error(p.id+' '+r.status);const j=await r.json();const t=j.candidates?.[0]?.content?.parts?.map(x=>x.text).join('')||'';if(!t)throw new Error('empty');
    if(stream){res.write(`data: ${JSON.stringify({delta:t,provider:p.label})}\n\n`);}return t;
  }
  const r=await fetch(p.base.replace(/\/$/,'')+'/chat/completions',{method:'POST',headers:{'Content-Type':'application/json',Authorization:'Bearer '+(p.key?process.env[p.key]:'free')},body:JSON.stringify(body),signal:AbortSignal.timeout(120000)});
  if(!r.ok)throw new Error(p.id+' '+r.status);
  if(stream&&r.body){const rd=r.body.getReader(),dec=new TextDecoder();let buf='',full='';
    while(true){const{done,value}=await rd.read();if(done)break;buf+=dec.decode(value,{stream:true});let i;
      while((i=buf.indexOf('\n'))>=0){const line=buf.slice(0,i).trim();buf=buf.slice(i+1);if(!line.startsWith('data:'))continue;const d=line.slice(5).trim();if(d==='[DONE]')continue;
        try{const j=JSON.parse(d),t=j.choices?.[0]?.delta?.content||'';if(t){full+=t;res.write(`data: ${JSON.stringify({delta:t,provider:p.label})}\n\n`);}}catch{}}}
    if(!full)throw new Error('empty stream');return full;}
  const j=await r.json();const t=j.choices?.[0]?.message?.content||'';if(!t)throw new Error('empty');return t;
}
const server=http.createServer(async(req,res)=>{
  const u=new URL(req.url,'http://x');
  if(u.pathname==='/healthz')return json(res,{ok:true,app:'W AI by Muhammed Wali',providers:P.filter(active).map(p=>p.id)});
  if(u.pathname==='/api/models')return json(res,{models:P.map(p=>({id:p.id,label:p.label,provider:p.provider,active:active(p)}))});
  if(u.pathname==='/api/chat'&&req.method==='POST'){
    let b='';req.on('data',c=>b+=c);req.on('end',async()=>{
      try{const{messages=[],model='auto',heavy=true}=JSON.parse(b||'{}');
        const chain=model==='auto'?P.filter(active):[P.find(p=>p.id===model),...P.filter(p=>p.id!==model)].filter(p=>p&&active(p));
        res.writeHead(200,{'Content-Type':'text/event-stream','Cache-Control':'no-cache',Connection:'keep-alive'});
        let last='no provider';
        for(const p of chain){try{await callProvider(p,messages.slice(-20),heavy,true,res);res.write(`data: ${JSON.stringify({done:true,provider:p.label})}\n\n`);return res.end();}catch(e){last=e.message;}}
        res.write(`data: ${JSON.stringify({error:'All providers failed: '+last})}\n\n`);res.end();
      }catch(e){json(res,{error:e.message},500);}
    });return;
  }
  const file=u.pathname==='/'?'index.html':u.pathname.slice(1);
  const fp=path.join(__dirname,'public',file);
  if(fs.existsSync(fp)&&fs.statSync(fp).isFile()){res.writeHead(200,{'Content-Type':file.endsWith('.html')?'text/html':'text/plain'});return res.end(fs.readFileSync(fp));}
  json(res,{error:'not found'},404);
});
function json(res,o,c=200){res.writeHead(c,{'Content-Type':'application/json'});res.end(JSON.stringify(o));}
server.listen(PORT,()=>console.log('W AI by Muhammed Wali on',PORT,'providers',P.filter(active).map(p=>p.id).join(',')));
