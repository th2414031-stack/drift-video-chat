import {hosting,hostingAPI,frontendOrigins,browserOrigin} from './lib/hosting.mjs';
import {ownerAPI,ownerHooks,ownerHost} from './lib/owner.mjs';
import {shop,commerce} from './lib/commerce.mjs';
import {clientIP,socketGuard,validSignal} from './lib/security.mjs';
import {iceConfiguration} from './lib/ice.mjs';
import {store,persistentStorage} from './lib/store.mjs';
import {createServer} from 'node:http';
import {randomUUID} from 'node:crypto';
import next from 'next';
import {Server} from 'socket.io';
import {auth,session,cookies} from './lib/auth.mjs';
import {candidateFor} from './lib/matching.mjs';
import {CountryLookup} from './lib/geolocation.mjs';
import {Moderation} from './lib/moderation.mjs';
import {languageForCountry,validLanguage} from './lib/languages.mjs';
import {translationAvailable,translateText} from './lib/translation.mjs';
const dev=process.env.NODE_ENV!=='production', port=Number(process.env.PORT||3000);
const app=next({dev});await app.prepare();const handle=app.getRequestHandler();const origin=process.env.APP_ORIGIN||(process.env.RAILWAY_PUBLIC_DOMAIN?`https://${process.env.RAILWAY_PUBLIC_DOMAIN}`:`http://localhost:${port}`);const http=createServer(async(req,res)=>{try{res.setHeader('X-Content-Type-Options','nosniff');res.setHeader('Referrer-Policy','strict-origin-when-cross-origin');res.setHeader('Content-Security-Policy',"frame-ancestors 'self'; object-src 'none'; base-uri 'self'");if(await hostingAPI(req,res,origin,session,cookies))return;if(req.url==='/api/ice'){res.setHeader('Cache-Control','private, no-store');if(!session(req)){res.writeHead(401);res.end('{}');return;}res.setHeader('Content-Type','application/json');res.end(JSON.stringify(await iceConfiguration()));return;}if(await ownerAPI(req,res,origin))return;const path=new URL(req.url,origin).pathname;if(ownerHost(req)){if(path==='/'){req.url='/owner-console';}else if(!path.startsWith('/_next/')&&path!=='/owner-console'&&path!=='/favicon.ico'){res.writeHead(404);res.end('Not found');return;}}else if(path==='/owner-console'){res.writeHead(404);res.end('Not found');return;}if(!await shop(req,res,browserOrigin(req,origin))&&!await auth(req,res,origin))handle(req,res);}catch{res.writeHead(500);res.end('Request failed');}});
const io=new Server(http,{maxHttpBufferSize:32768,cors:{origin:[origin,...frontendOrigins]},allowRequest:(req,cb)=>{const source=req.headers.origin;cb(null,!source||source===origin||frontendOrigins.includes(source));}});
const countriesByIP=new CountryLookup();
const moderation=new Moderation(),queue=new Set(),users=new Map();for(const entry of store.bans())moderation.bans.set(entry.ip,entry.expires);
ownerHooks.stats=()=>({online:users.size,waiting:queue.size,calls:[...users.values()].filter(s=>s.data.peer).length/2,activeUsers:[...new Set([...users.values()].map(s=>s.data.user?.id).filter(Boolean))]});ownerHooks.unban=ip=>{moderation.bans.delete(ip);moderation.flags.delete(ip);moderation.reports.delete(ip);};
commerce.onChange=(id,account)=>{for(const s of users.values())if(s.data.user?.id===id)s.emit('shop-account',account);};
function ipOf(socket){return clientIP(socket.request);}
function count(){io.emit('online',users.size);}
function unpair(s){store.endEncounter(s.data.match);queue.delete(s.id);const peer=users.get(s.data.peer);s.data.peer=null;s.data.match=null;s.data.messages?.clear();if(peer){peer.data.peer=null;peer.data.match=null;peer.data.messages?.clear();peer.emit('peer-left');}}
function ban(ip,until){store.ban(ip,until);for(const s of users.values())if(s.data.ip===ip){s.emit('banned',{until});unpair(s);s.disconnect(true);}}
function match(){const candidates=[];for(const id of queue){const p=users.get(id);if(!p||!p.connected||!p.data.ready||p.data.peer){queue.delete(id);continue;}if(!p.data.user||!commerce.account(p.data.user.id).isPremium){p.data.filter='';p.data.preferGender='';}candidates.push(p);}for(const s of candidates){if(!queue.has(s.id))continue;const other=candidateFor(s,candidates.filter(p=>queue.has(p.id)));if(!other)continue;queue.delete(s.id);queue.delete(other.id);const matchId=randomUUID();s.data.peer=other.id;other.data.peer=s.id;s.data.match=other.data.match=matchId;for(const [a,b,initiator]of [[s,other,true],[other,s,false]]){store.encounter(matchId,a.data.user.id,b.data.country);a.emit('matched',{matchId,initiator,country:b.data.country,language:b.data.language||languageForCountry(b.data.country.code)});}}}
setInterval(()=>{if(queue.size>1)match();},1000).unref();
io.use((s,next)=>{if(s.handshake.auth?.ticket){const key=hosting.socket(s.handshake.auth.ticket,s.request.headers.origin);if(!key)return next(new Error('Sign-in expired. Reconnect.'));s.request.headers.cookie=`drift_session=${key}`;}s.data.user=session(s.request);s.data.ip=ipOf(s);if(!s.data.ip)return next(new Error('Client network unavailable'));const until=moderation.banned(s.data.ip);if(until){const e=new Error('Banned');e.data={until};return next(e);}if([...users.values()].filter(p=>p.data.ip===s.data.ip).length>=3)return next(new Error('Too many connections from this network'));next();});
io.on('connection',s=>{socketGuard(s);users.set(s.id,s);s.data.country={code:'',name:'Unknown location'};s.data.ready=false;s.data.lastAction=0;s.data.messages=new Map();s.data.language='';s.data.gender='';s.data.translationsPending=0;count();s.emit('translation-status',{available:translationAvailable()});if(s.data.user)s.emit('shop-account',commerce.account(s.data.user.id));
const geo=async()=>{s.data.country=await countriesByIP.lookup(s.data.ip);if(s.data.user)store.location(s.data.user.id,s.data.ip,s.data.country);if(s.connected){s.emit('country',s.data.country);const peer=users.get(s.data.peer);if(peer&&s.data.match&&peer.data.match===s.data.match){peer.emit('peer-country',{matchId:s.data.match,country:s.data.country});store.encounterCountry(s.data.match,peer.data.user.id,s.data.country);}if(s.data.ready&&!s.data.peer)match();}};s.data.geo=geo();s.emit('country',s.data.country);
s.on('ready',({country,preferGender}={})=>{if(!session(s.request)){s.emit('login-required');return;}const premium=commerce.account(s.data.user.id).isPremium;s.data.filter=premium&&/^[A-Z]{2}$/.test(country||'')?country:'';s.data.preferGender=premium&&preferGender==='female'?'female':'';s.data.ready=true;if(!s.connected||!s.data.ready)return;if(moderation.banned(s.data.ip))return;s.data.ready=true;if(s.data.peer)return;queue.add(s.id);s.emit('waiting');match();});
s.on('next',({country,preferGender}={},ack=()=>{})=>{if(!session(s.request)){s.emit('login-required');ack({ok:false,error:'Sign in required.'});return;}if(!s.data.ready){ack({ok:false,error:'Start your camera first.'});return;}if(Date.now()-s.data.lastAction<500){ack({ok:false,error:'Please wait a moment.'});return;}s.data.lastAction=Date.now();const premium=commerce.account(s.data.user.id).isPremium;s.data.filter=premium&&/^[A-Z]{2}$/.test(country||'')?country:'';s.data.preferGender=premium&&preferGender==='female'?'female':'';s.data.lastPeer=s.data.peer;s.data.lastSkipAt=Date.now();unpair(s);ack({ok:true});queue.add(s.id);s.emit('waiting');match();});
s.on('chat',({matchId,text}={},ack=()=>{})=>{if(!session(s.request)||matchId!==s.data.match||!s.data.peer||typeof text!=='string'||!text.trim()||text.length>500){ack({ok:false,error:'This chat has ended. Choose Start or Next to reconnect.'});return;}if(Date.now()-(s.data.lastMessage||0)<400){ack({ok:false,error:'Please wait a moment before sending again.'});return;}const peer=users.get(s.data.peer);if(!peer?.connected||peer.data.match!==matchId||peer.data.peer!==s.id){ack({ok:false,error:'Your partner has disconnected. Choose Next.'});return;}s.data.lastMessage=Date.now();const id=randomUUID();const item={text:text.trim(),source:s.data.language||languageForCountry(s.data.country.code),cache:new Map()};for(const participant of [s,peer]){participant.data.messages.set(id,item);if(participant.data.messages.size>100)participant.data.messages.delete(participant.data.messages.keys().next().value);}peer.emit('chat',{matchId,id,text:item.text,source:item.source});ack({ok:true,id});});
s.on('gift',({matchId,gift,requestId}={},ack=()=>{})=>{const user=session(s.request),peer=users.get(s.data.peer);if(!user||!peer?.data.user||matchId!==s.data.match||matchId!==peer.data.match){ack({ok:false,error:'Connect with someone before sending a gift.'});return;}if(Date.now()-(s.data.lastGift||0)<400){ack({ok:false,error:'Please wait a moment.'});return;}s.data.lastGift=Date.now();try{const result=commerce.spend(requestId,user.id,peer.data.user.id,gift,matchId);if(!result.duplicate){s.emit('gift-animation',{matchId,requestId,gift:result.gift,own:true});peer.emit('gift-animation',{matchId,requestId,gift:result.gift,own:false});}s.emit('shop-account',result.account);ack({ok:true,account:result.account});}catch(e){ack({ok:false,error:e.message});}});
s.on('gender',({gender}={})=>{if(['male','female','couple'].includes(gender))s.data.gender=gender;});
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
s.on('signal',payload=>{if(!session(s.request))return;if(!payload||!validSignal(payload)||payload.matchId!==s.data.match||!s.data.peer)return;const peer=users.get(s.data.peer);if(peer)peer.emit('signal',{matchId:s.data.match,description:payload.description,candidate:payload.candidate});});
s.on('report',({matchId}={})=>{const reporter=session(s.request);if(!reporter||matchId!==s.data.match)return;const peer=users.get(s.data.peer);if(!peer)return;const until=moderation.report(peer.data.ip,reporter.provider==='guest'?s.data.ip:'account:'+reporter.id);s.emit('reported');if(until)ban(peer.data.ip,until);});
s.on('flag',({matchId,target,incidentId}={})=>{
if(!session(s.request)||!s.data.ready||!['self','peer'].includes(target))return;
const peer=users.get(s.data.peer);if(target==='peer'&&(!peer||!matchId||matchId!==s.data.match))return;
if(target==='self'&&matchId&&matchId!==s.data.match)return;
if(typeof incidentId!=='string'||!/^[a-f0-9-]{36}$/i.test(incidentId))return;
if(target==='peer'){const reporter=session(s.request);const until=moderation.report(peer.data.ip,reporter.provider==='guest'?s.data.ip:'account:'+reporter.id);if(until)ban(peer.data.ip,until);return;}
const victim=s;const now=Date.now();const incidents=victim.data.safetyIncidents||new Map();for(const [key,t]of incidents)if(now-t>86400000)incidents.delete(key);victim.data.safetyIncidents=incidents;
if(incidents.has(incidentId)||now-(victim.data.lastSafetyIncident||0)<6000)return;
incidents.set(incidentId,now);victim.data.lastSafetyIncident=now;
const until=moderation.flag(victim.data.ip);victim.emit('safety-strike');if(until)ban(victim.data.ip,until);
});
s.on('disconnect',()=>{unpair(s);users.delete(s.id);count();});
});
setInterval(()=>{moderation.prune();store.prune();},60000).unref();http.listen(port,'0.0.0.0',()=>console.log(`Vichatoo listening on ${port}; persistent storage: ${persistentStorage?'enabled':'not mounted'}`));
