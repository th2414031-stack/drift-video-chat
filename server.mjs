import {createServer} from 'node:http';
import {randomUUID} from 'node:crypto';
import next from 'next';
import {Server} from 'socket.io';
import {auth,session} from './lib/auth.mjs';
import {Moderation} from './lib/moderation.mjs';
import {languageForCountry,validLanguage} from './lib/languages.mjs';
import {translationAvailable,translateText} from './lib/translation.mjs';
const dev=process.env.NODE_ENV!=='production', port=Number(process.env.PORT||3000);
const app=next({dev});await app.prepare();const handle=app.getRequestHandler();const origin=process.env.APP_ORIGIN||(process.env.RAILWAY_PUBLIC_DOMAIN?`https://${process.env.RAILWAY_PUBLIC_DOMAIN}`:`http://localhost:${port}`);const http=createServer(async(req,res)=>{try{if(!await auth(req,res,origin))handle(req,res);}catch{res.writeHead(500);res.end('Request failed');}});
const io=new Server(http,{maxHttpBufferSize:32768,allowRequest:(req,cb)=>{const origin=req.headers.origin;cb(null,!origin||origin===(process.env.APP_ORIGIN||(process.env.RAILWAY_PUBLIC_DOMAIN?`https://${process.env.RAILWAY_PUBLIC_DOMAIN}`:`http://localhost:${port}`)));}});
const moderation=new Moderation(),queue=new Set(),users=new Map();
function ipOf(socket){return (process.env.TRUST_PROXY==='true'?String(socket.handshake.headers['x-forwarded-for']||'').split(',')[0].trim():socket.handshake.address).replace(/^::ffff:/,'');}
function count(){io.emit('online',users.size);}
function unpair(s){queue.delete(s.id);const peer=users.get(s.data.peer);s.data.peer=null;s.data.match=null;s.data.messages?.clear();if(peer){peer.data.peer=null;peer.data.match=null;peer.data.messages?.clear();peer.emit('peer-left');}}
function ban(ip,until){for(const s of users.values())if(s.data.ip===ip){s.emit('banned',{until});unpair(s);s.disconnect(true);}}
function match(){for(const id of [...queue]){const s=users.get(id);if(!s){queue.delete(id);continue;}const other=[...queue].map(id=>users.get(id)).find(p=>p&&p.id!==s.id&&p.data.ip!==s.data.ip&&p.data.lastPeer!==s.id&&s.data.lastPeer!==p.id&&(!s.data.filter||s.data.filter===p.data.country.code)&&(!p.data.filter||p.data.filter===s.data.country.code));if(!other)continue;queue.delete(s.id);queue.delete(other.id);const matchId=randomUUID();s.data.peer=other.id;other.data.peer=s.id;s.data.match=other.data.match=matchId;for(const [a,b,initiator]of [[s,other,true],[other,s,false]])a.emit('matched',{matchId,initiator,country:b.data.country,language:b.data.language||languageForCountry(b.data.country.code)});}}
io.use((s,next)=>{s.data.user=session(s.request);s.data.ip=ipOf(s);const until=moderation.banned(s.data.ip);if(until){const e=new Error('Banned');e.data={until};return next(e);}if([...users.values()].filter(p=>p.data.ip===s.data.ip).length>=3)return next(new Error('Too many connections from this network'));next();});
io.on('connection',s=>{users.set(s.id,s);s.data.country={code:'',name:'Unknown location'};s.data.ready=false;s.data.lastAction=0;s.data.messages=new Map();s.data.language='';s.data.translationsPending=0;count();s.emit('translation-status',{available:translationAvailable()});
const geo=async()=>{if(['127.0.0.1','::1'].includes(s.data.ip))return;try{const r=await fetch(`https://ipwho.is/${encodeURIComponent(s.data.ip)}`,{signal:AbortSignal.timeout(3500)});const g=await r.json();if(g.success&&/^[A-Z]{2}$/.test(g.country_code))s.data.country={code:g.country_code,name:g.country};}catch{}finally{s.emit('country',s.data.country);}};s.data.geo=geo();s.emit('country',s.data.country);
s.on('device-country',async(data={})=>{if(s.data.ready||!/^[A-Z]{2}$/.test(data?.code||'')||Date.now()-(s.data.lastLocationUpdate||0)<1000)return;s.data.lastLocationUpdate=Date.now();await s.data.geo;if(!s.connected||s.data.ready)return;s.data.country={code:data.code,name:new Intl.DisplayNames(['en'],{type:'region'}).of(data.code)};s.emit('country',s.data.country);});
s.on('ready',async({country}={})=>{if(!session(s.request)){s.emit('login-required');return;}s.data.filter=/^[A-Z]{2}$/.test(country||'')?country:'';s.data.ready=true;await s.data.geo;if(!s.connected||!s.data.ready)return;if(moderation.banned(s.data.ip))return;s.data.ready=true;if(s.data.peer)return;queue.add(s.id);s.emit('waiting');match();});
s.on('next',({country}={},ack=()=>{})=>{if(!session(s.request)){s.emit('login-required');ack({ok:false,error:'Sign in required.'});return;}if(!s.data.ready){ack({ok:false,error:'Start your camera first.'});return;}if(Date.now()-s.data.lastAction<500){ack({ok:false,error:'Please wait a moment.'});return;}s.data.lastAction=Date.now();s.data.filter=/^[A-Z]{2}$/.test(country||'')?country:'';s.data.lastPeer=s.data.peer;unpair(s);ack({ok:true});queue.add(s.id);s.emit('waiting');match();});
s.on('chat',({matchId,text}={},ack=()=>{})=>{if(!session(s.request)||matchId!==s.data.match||!s.data.peer||typeof text!=='string'||!text.trim()||text.length>500){ack({ok:false});return;}if(Date.now()-(s.data.lastMessage||0)<400){ack({ok:false});return;}const peer=users.get(s.data.peer);if(!peer){ack({ok:false});return;}s.data.lastMessage=Date.now();const id=randomUUID();const item={text:text.trim(),source:s.data.language||languageForCountry(s.data.country.code),cache:new Map()};for(const participant of [s,peer]){participant.data.messages.set(id,item);if(participant.data.messages.size>100)participant.data.messages.delete(participant.data.messages.keys().next().value);}peer.emit('chat',{matchId,id,text:item.text,source:item.source});ack({ok:true,id});});
s.on('language',({language}={},ack=()=>{})=>{if(!validLanguage(language)){ack({ok:false});return;}s.data.language=language;ack({ok:true});});
s.on('translate-message',async({matchId,id,target}={},ack=()=>{})=>{
if(!session(s.request)||!matchId||matchId!==s.data.match||!s.data.peer){ack({ok:false,error:'This conversation has ended.'});return;}
const item=s.data.messages.get(id);if(!item||!validLanguage(target)){ack({ok:false,error:'Message unavailable.'});return;}
if(!translationAvailable()){ack({ok:false,error:'Translation is awaiting owner configuration.'});return;}
if(item.cache.has(target)){ack({ok:true,text:item.cache.get(target)});return;}
if(s.data.translationsPending>=2||Date.now()-(s.data.lastTranslation||0)<600){ack({ok:false,error:'Please wait before translating another message.'});return;}
s.data.lastTranslation=Date.now();s.data.translationsPending++;
try{const text=await translateText(item.text,target,item.source);if(!s.connected||matchId!==s.data.match||!s.data.messages.has(id)){ack({ok:false,error:'This conversation has ended.'});return;}item.cache.set(target,text);ack({ok:true,text});}catch(error){ack({ok:false,error:error.name==='TimeoutError'?'Translation timed out. Original message is available.':error.message});}finally{s.data.translationsPending--;}
});
s.on('stop',()=>{s.data.ready=false;unpair(s);});
s.on('signal',payload=>{if(!session(s.request))return;if(!payload||payload.matchId!==s.data.match||!s.data.peer)return;const peer=users.get(s.data.peer);if(peer)peer.emit('signal',{matchId:s.data.match,description:payload.description,candidate:payload.candidate});});
s.on('report',({matchId}={})=>{if(matchId!==s.data.match)return;const peer=users.get(s.data.peer);if(!peer)return;const until=moderation.report(peer.data.ip,s.data.ip);s.emit('reported');if(until)ban(peer.data.ip,until);});
s.on('flag',({matchId,target,incidentId}={})=>{
if(!session(s.request)||!s.data.ready||!['self','peer'].includes(target))return;
const peer=users.get(s.data.peer);if(target==='peer'&&(!peer||!matchId||matchId!==s.data.match))return;
if(target==='self'&&matchId&&matchId!==s.data.match)return;
if(typeof incidentId!=='string'||!/^[a-f0-9-]{36}$/i.test(incidentId))return;
const victim=target==='self'?s:peer;const now=Date.now();const incidents=victim.data.safetyIncidents||new Map();for(const [key,t]of incidents)if(now-t>86400000)incidents.delete(key);victim.data.safetyIncidents=incidents;
if(incidents.has(incidentId)||now-(victim.data.lastSafetyIncident||0)<6000)return;
incidents.set(incidentId,now);victim.data.lastSafetyIncident=now;
const until=moderation.flag(victim.data.ip);victim.emit('safety-strike');if(until)ban(victim.data.ip,until);
});
s.on('disconnect',()=>{unpair(s);users.delete(s.id);count();});
});
setInterval(()=>moderation.prune(),60000).unref();http.listen(port,'0.0.0.0',()=>console.log(`Drift listening on ${port}`));
