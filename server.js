const express=require('express'),http=require('http'),crypto=require('crypto');
const {Server}=require('socket.io');
const app=express(),server=http.createServer(app);
const io=new Server(server,{maxHttpBufferSize:4096});
app.disable('x-powered-by');
app.use((q,r,n)=>{r.set({'Content-Security-Policy':"default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; frame-ancestors 'none'",'X-Content-Type-Options':'nosniff','Referrer-Policy':'no-referrer'});n()});
app.use(express.static('public'));

const SALT=crypto.randomBytes(16);
// behind your own reverse proxy, set TRUST_PROXY=1
const ipOf=s=>{const f=process.env.TRUST_PROXY&&s.handshake.headers['x-forwarded-for'];
  const ip=f?f.split(',').pop().trim():s.handshake.address;
  return crypto.createHmac('sha256',SALT).update(ip).digest('hex').slice(0,16)};
const conns=new Map(),reports=new Map(),bans=new Map(),blocks=new Set();
const queue=new Set();
const code=(v,re)=>typeof v==='string'&&re.test(v)?v:'';
const wants=(a,b)=>!a.want||a.want===b.country;
async function translate(q,from,to){
  if(!process.env.TRANSLATE_URL||!to||from===to)return null;
  try{const r=await fetch(process.env.TRANSLATE_URL+'/translate',{method:'POST',headers:{'Content-Type':'application/json'},signal:AbortSignal.timeout(5000),
    body:JSON.stringify({q,source:'auto',target:to,format:'text',api_key:process.env.TRANSLATE_KEY||''})});
    return r.ok?(await r.json()).translatedText:null}catch{return null}
}
const PRIVATE=/(\+?88)?01[3-9][\d\s-]{8,}|[০-৯]{11}|https?:\/\/|www\.|\S+@\S+\.\S+/i;
const pair=(a,b)=>[a,b].sort().join(':');

function leave(s){
  queue.delete(s);
  const p=s.partner;
  if(p){p.partner=s.partner=null;p.emit('left')}
}
io.use((s,n)=>{s.who=ipOf(s);
  if(bans.get(s.who)>Date.now())return n(new Error('banned'));
  if((conns.get(s.who)||0)>=5)return n(new Error('limit'));
  n()});

io.on('connection',s=>{
  conns.set(s.who,(conns.get(s.who)||0)+1);
  let hits=[];
  const ok=(max)=>{const t=Date.now();hits=hits.filter(x=>t-x<10000);hits.push(t);return hits.length<=max};
  s.on('find',d=>{
    if(!ok(15))return s.emit('note','Slow down and try again shortly.');
    leave(s);d=d||{};
    s.country=code(d.country,/^[A-Z]{2}$/);s.want=code(d.want,/^[A-Z]{2}$/);s.lang=code(d.lang,/^[a-z]{2}$/);
    const p=[...queue].find(q=>q.connected&&q!==s&&wants(s,q)&&wants(q,s)&&!blocks.has(pair(s.who,q.who)));
    if(!p){queue.add(s);return s.emit('waiting')}
    queue.delete(p);s.partner=p;p.partner=s;
    s.emit('matched',p.country);p.emit('matched',s.country);
  });
  s.on('msg',text=>{
    if(!s.partner||typeof text!=='string')return;
    text=text.trim().slice(0,500);
    if(!text)return;
    if(!ok(15))return s.emit('note','You’re sending messages too fast.');
    if(PRIVATE.test(text))return s.emit('note','For safety, numbers, emails and links can’t be sent.');
    const p=s.partner;s.emit('msg',{text,mine:true});
    s.chain=(s.chain||Promise.resolve()).then(async()=>{
      const tr=await translate(text,s.lang,p.lang);
      if(s.partner===p)p.emit('msg',{text:tr||text,original:tr?text:null,mine:false});
    });
  });
  s.on('typing',()=>s.partner&&s.partner.emit('typing'));
  s.on('report',()=>{
    const p=s.partner;if(!p)return;
    blocks.add(pair(s.who,p.who));
    const set=reports.get(p.who)||new Set();set.add(s.who);reports.set(p.who,set);
    leave(s);s.emit('note','Reported. You won’t be matched with this person again.');s.emit('left');
    if(set.size>=3){bans.set(p.who,Date.now()+864e5);p.disconnect(true)}
  });
  s.on('stop',()=>leave(s));
  s.on('disconnect',()=>{leave(s);const c=conns.get(s.who)-1;c?conns.set(s.who,c):conns.delete(s.who);io.emit('online',io.engine.clientsCount)});
  io.emit('online',io.engine.clientsCount);
});
server.listen(process.env.PORT||3000,()=>console.log('HelloOrbit is running'));
