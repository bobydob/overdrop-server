import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { randomInt } from 'node:crypto';
import { WebSocketServer, WebSocket } from 'ws';

function writable(dir) {
  fs.mkdirSync(dir,{recursive:true});
  fs.accessSync(dir,fs.constants.W_OK);
  return dir;
}
let dir;
try { dir=writable(process.env.DATA_DIR || '/data'); }
catch (e) {
  if(process.env.DATA_DIR) throw e;
  dir=writable('./data');
  console.warn('Using local ./data');
}
const file=path.join(dir,'store.json');
const db=fs.existsSync(file)?JSON.parse(fs.readFileSync(file,'utf8')):
  {todayKey:'',monthKey:'',today:[],month:[],online:[]};
let pending;
function save(dest) {
  fs.writeFileSync(dest+'.tmp',JSON.stringify(db));
  fs.renameSync(dest+'.tmp',dest);
}
function flush() {
  clearTimeout(pending);
  pending=null;
  save(file);
}
function changed() {
  pending??=setTimeout(()=>{
    try {flush()} catch(e){console.error(e);changed()}
  },2000);
}
function calendar(){
  const day=new Date().toISOString().slice(0,10), month=day.slice(0,7);
  if(db.todayKey===day && db.monthKey===month)return;
  if(db.monthKey!==month){
    if(db.monthKey){
      if(!/^\d{4}-\d{2}$/.test(db.monthKey)) throw Error('Invalid month');
      save(path.join(writable(path.join(dir,'archive')),db.monthKey+'.json'));
    }
    db.monthKey=month;
    db.month=[]; db.online=[];
  }
  db.todayKey=day; db.today=[];
  flush();
}
calendar();
const rooms=new Set(), sockets=new Set(), ids=new Map();
const MAX_CONNECTIONS=500;
const validId=id=>typeof id==='string' && /^[A-Za-z0-9_-]{16,20}$/.test(id);
function tag(name){
  if(typeof name!=='string')return '';
  const n=name.trim().toUpperCase();
  return /^[A-Z0-9_-]{3,12}$/.test(n)&& !/FUCK|SHIT|BITCH|NIGG|PIZD|BLYA|HUI|XUY|SUKA/.test(n.replace(/[-_]/g,''))?n:'';
}
function calcSig(id,score,time){
  const s=id+'|'+score+'|'+Math.floor(time)+'|er_v1_94k2';
  let h=2166136261;
  for(let i=0;i<s.length;i++)h=Math.imul(h^s.charCodeAt(i),16777619);
  return (h>>>0).toString(36);
}
function board(){
  return {date:db.todayKey,month:db.monthKey,onlineNow:sockets.size,today:db.today,monthBoard:db.month,online:db.online.slice(0,50)};
}
function best(rows,id,name,score){
  const old=rows.find(p=>p.id===id);
  if(old){old.score=Math.max(old.score,score);old.name=name}
  else rows.push({id,name,score});
  rows.sort((a,b)=>b.score-a.score);
  rows.splice(50);
  return rows.findIndex(p=>p.id===id)+1;
}
const server=http.createServer(async(req,res)=>{
  res.setHeader('Access-Control-Allow-Origin','*');
  res.setHeader('Access-Control-Allow-Methods','GET,POST,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers','Content-Type');
  res.setHeader('Cache-Control','no-store');
  res.setHeader('Content-Type','application/json; charset=utf-8');
  function reply(status,body){res.writeHead(status);res.end(JSON.stringify(body))}
  const fail=(error,status=400)=>reply(status,{ok:false,error});
  try {
    const url=req.url.split('?')[0];
    if(req.method==='OPTIONS')return reply(204);
    calendar();
    if(url==='/health'&&req.method==='GET')return reply(200,{ok:true,onlinePlayers:sockets.size,activeRooms:rooms.size});
    if(!['/','/api/lb'].includes(url))return fail('NOT_FOUND',404);
    if(req.method==='GET')return reply(200,board());
    if(req.method!=='POST')return fail('METHOD',405);
    if(!/^(text\/plain|application\/json)(;|$)/i.test(req.headers['content-type']||''))return fail('CONTENT_TYPE',415);
    if(+req.headers['content-length']>4096)return fail('TOO_LARGE',413);
    let bytes=0, chunks=[];
    for await(const part of req){
      if((bytes+=part.length)>4096)return fail('TOO_LARGE',413);
      chunks.push(part);
    }
    const {id,name:raw,score,runTime,sig}=JSON.parse(Buffer.concat(chunks).toString())||{};
    const name=tag(raw);
    if(!validId(id))return fail('INVALID_ID');
    if(!name)return fail('INVALID_NAME');
    if(!Number.isSafeInteger(score)||score<15||!Number.isFinite(runTime)||runTime<=0||
        score*5.2/Math.max(1,runTime)>85)return fail('INVALID_SCORE');
    if(sig!==calcSig(id,score,runTime))return fail('INVALID_SIG');
    calendar();
    const rankToday=best(db.today,id,name,score),rankMonth=best(db.month,id,name,score);
    changed();reply(200,{ok:true,rankToday,rankMonth,...board()});
  }catch(e){
    if(e instanceof SyntaxError)return fail('BAD_JSON');
    console.error(e);fail('SERVER_ERROR',500);
  }
});
const wss=new WebSocketServer({server,path:'/ws',maxPayload:4096,perMessageDeflate:false});
function send(ws,data){
  if(ws?.readyState!==WebSocket.OPEN)return;
  if(ws.bufferedAmount>131072)return ws.terminate();
  ws.send(Buffer.isBuffer(data)?data:JSON.stringify(data));
}
function error(ws,code){send(ws,{t:'err',code})}
function broadcast(r,data){for(const p of r.players)send(p.ws,data)}
function rank(rp){return rp>=1500?'APEX':rp>=700?'ELITE':rp>=300?'PRO':rp>=100?'RUNNER':'ROOKIE'}
function profile(p){
  const {rp,wins,races}=db.online.find(row=>row.id===p.id)||{rp:0,wins:0,races:0};
  return {name:p.name,slot:p.slot,rp,wins,races,rank:rank(rp)};
}
function newRoom(priv){
  const alphabet='ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code='';
  if(priv)do{code=Array.from({length:4},()=>alphabet[randomInt(32)]).join('')}
  while([...rooms].some(r=>r.code===code));
  const r={code,players:[],state:'waiting',deadline:0,order:0};
  rooms.add(r);return r;
}
function lobby(r){
  const n=r.players.length;
  if(!n){rooms.delete(r);return}
  if(!r.code){
    if(n<2)r.deadline=0;
    else if(!r.deadline)r.deadline=Date.now()+12000;
    if(n===6)r.deadline=Math.min(r.deadline,Date.now()+3000);
  }
  r.players.forEach((p,i)=>p.slot=i);
  const players=r.players.map(profile);
  for(const p of r.players)send(p.ws,{t:'lobby',code:r.code,host:0,slot:p.slot,players,deadline:r.deadline,serverNow:Date.now()});
}
function start(r){
  if(r.state!=='waiting'||r.players.length<2)return;
  calendar();
  r.state='countdown';r.deadline=Date.now()+3000;
  const seed=randomInt(1,4294967296);
  for(const p of r.players){
    p.x=-3.8+7.6*p.slot/(r.players.length-1);
    p.flags=3;p.alive=true;p.score=0;p.z=-2;p.y=0;p.speed=28;p.vx=0;
  }
  const players=r.players.map(p=>({...profile(p),x:p.x}));
  broadcast(r,{t:'start_countdown',seed,countdownMs:3000,serverNow:Date.now(),players});
}
const MIN_RP_DISTANCE=20;
function resolve(r){
  if(r.state!=='racing')return;
  const live=r.players.filter(p=>p.alive);
  if(live.length>1)return;
  const sorted=r.players.slice().sort((a,b)=>b.score-a.score||(b.order||0)-(a.order||0));
  const last=live[0],bestOut=sorted.find(p=>!p.alive);
  if(last){
    // Keep spectator snapshots running until both the lead and RP threshold are secured.
    r.winAt=Math.max(MIN_RP_DISTANCE,bestOut.score+1);
    if(last.score<=bestOut.score&&!r.line){
      r.line=bestOut;
      broadcast(r,{t:'win_line',targetScore:bestOut.score,x:bestOut.x,y:bestOut.y,z:bestOut.z});
    }
    if(last.score<r.winAt)return;
  }
  // An unpassed line belongs to its original holder, even on an exact tie.
  if(!last && r.line && sorted[0].score===r.line.score){
    sorted.splice(sorted.indexOf(r.line),1);sorted.unshift(r.line);
  }
  r.state='finished';rooms.delete(r);calendar();
  const n=sorted.length,eligible=sorted[0].score>=MIN_RP_DISTANCE;
  const standings=sorted.map((p,i)=>{
    const delta=!eligible||p.dq?0:i===0?10+(n-1)*5:i===1&&n>=3?5+(n-2)*3:i===2&&n>=4?4:2;
    if(delta){
      let row=db.online.find(row=>row.id===p.id);
      if(!row){row={id:p.id,rp:0,wins:0,races:0};db.online.push(row)}
      row.name=p.name;row.rp+=delta;row.races++;if(!i)row.wins++;
    }
    return {...profile(p),place:i+1,score:p.score,delta};
  });
  db.online.sort((a,b)=>b.rp-a.rp||b.wins-a.wins);db.online.splice(500);changed();
  if(last)last.reportedScore=last.score;
  broadcast(r,{t:'race_result',standings,rpChanges:standings.map(({slot,delta})=>({slot,delta})),winnerSlot:sorted[0].slot,canContinueRecord:!!last});
}
function winnerDistance(p){
  p.reportedScore=p.score;
  for(const q of p.room.players){
    if(q!==p && q.ws?.player===q)
      send(q.ws,{t:'winner_distance',slot:p.slot,score:p.score,live:p.alive});
  }
}
function out(p){
  if(!p.alive)return;
  const r=p.room;
  p.alive=false;p.flags&=~1;p.order=++r.order;
  if(r.state==='finished')return winnerDistance(p);
  broadcast(r,{t:'player_out',slot:p.slot,name:p.name,score:p.score,aliveCount:r.players.filter(x=>x.alive).length});
  resolve(r);
}
function leave(ws){
  const p=ws.player;
  if(!p)return;
  const r=p.room;
  ws.player=null;p.ws=null;
  if(ids.get(p.id)===ws)ids.delete(p.id);
  if(r.state==='waiting'){r.players.splice(r.players.indexOf(p),1);lobby(r)}
  else out(p);
}

function join(ws,m){
  const name=tag(m.name);
  if(!validId(m.id))return error(ws,'INVALID_ID');
  if(!name)return error(ws,'INVALID_NAME');
  if(ids.has(m.id)&&ids.get(m.id)!==ws)return error(ws,'ALREADY_CONNECTED');
  let r;
  if(m.t==='join_priv'){
    r=[...rooms].find(x=>x.code && x.code===m.code);
    if(!r)return error(ws,'ROOM_NOT_FOUND');
    if(r.state!=='waiting')return error(ws,'RACE_STARTED');
    if(r.players.length>=6)return error(ws,'ROOM_FULL');
  }
  leave(ws);
  if(m.t==='quick')r=[...rooms].find(x=>!x.code&&x.state==='waiting'&&x.players.length<6)||newRoom(false);
  if(m.t==='create_priv')r=newRoom(true);
  rooms.add(r);
  ws.player={id:m.id,name,room:r,ws};
  ids.set(m.id,ws);r.players.push(ws.player);lobby(r);
}
function telemetry(p,b){
  const z=b.readFloatLE(6),elapsed=(Date.now()-p.room.goAt)/1000;
  if(!Number.isFinite(z)||-z>2+elapsed*78+45||z>2){
    if(p.room.state==='finished')return out(p);
    p.dq=true;p.score=0;error(p.ws,'DISQUALIFIED');return out(p);
  }
  p.last=Date.now();p.x=b.readInt16LE(2)/100;p.y=b.readInt16LE(4)/10;
  p.z=z;p.vx=b.readInt16LE(10)/50;p.speed=b.readUInt16LE(12)/100;
  p.score=Math.min(b.readUInt16LE(14),Math.max(0,Math.floor((-z-2)/5.2+.001)));
  if(p.room.state==='finished')p.score=Math.max(p.score,p.reportedScore);
  p.flags=b[1];
  if(!(p.flags&1))out(p);
  else if(p.room.winAt && p.score>=p.room.winAt)resolve(p.room);
}
function snapshot(r,now){
  const b=Buffer.alloc(6+16*r.players.length);
  b[0]=2;b[1]=r.players.length;b.writeFloatLE((now-r.goAt)/1000,2);
  for(const p of r.players){
    const i=6+p.slot*16;
    b[i]=p.slot;b[i+1]=p.flags;
    b.writeInt16LE(Math.round(p.x*100),i+2);b.writeInt16LE(Math.round(p.y*10),i+4);
    b.writeFloatLE(p.z,i+6);b.writeInt16LE(Math.round(p.vx*50),i+10);
    b.writeUInt16LE(Math.round(p.speed*100),i+12);b.writeUInt16LE(p.score,i+14);
  }
  broadcast(r,b);
}
function handle(ws,raw,binary){
  const p=ws.player,r=p?.room;
  if(binary){
    if(raw.length!==20||raw[0]!==1)return error(ws,'BAD_PACKET');
    if(p?.alive&&(r.state==='racing'||r.state==='finished'))telemetry(p,raw);
    return;
  }
  const m=JSON.parse(raw);
  if(m.t==='ping')return send(ws,{t:'pong',ts:Date.now(),echo:m.ts});
  if(m.t==='profile'&&validId(m.id))return send(ws,{t:'profile',...profile(m),onlineNow:sockets.size});
  if(m.t==='leave')return leave(ws);
  if(m.t==='next_race'&&p)return join(ws,{t:'quick',id:p.id,name:p.name});
  if(m.t==='back_room'&&r?.code&&r.state==='finished'){
    if(!r.rematch){r.rematch=newRoom(true);r.rematch.code=r.code}
    if(r.rematch.state!=='waiting')return error(ws,'RACE_STARTED');
    rooms.add(r.rematch);
    return join(ws,{t:'join_priv',code:r.code,id:p.id,name:p.name});
  }
  if(['quick','join_priv','create_priv'].includes(m.t))return join(ws,m);
  if(!p)return error(ws,'NOT_IN_ROOM');
  if(m.t==='set_name'&&r.state==='waiting'){
    if(!tag(m.name))return error(ws,'INVALID_NAME');
    p.name=tag(m.name);return lobby(r);
  }
  if(m.t==='host_start'&&r.code&&r.players[0]===p)return start(r);
  if(!p.alive||(r.state!=='racing'&&!(r.state==='finished'&&m.t==='crash')))return;
  if(m.t==='shield_break'&&Date.now()-(p.fx||0)>500){
    p.fx=Date.now();
    for(const q of r.players)if(q!==p)send(q.ws,{t:'rival_fx',fx:'shield',slot:p.slot,x:p.x,y:p.y,z:p.z});
  }
  if(m.t==='crash'){
    if(Number.isFinite(m.z)&&Math.abs(m.z-p.z)<15&&-m.z<=47+(Date.now()-r.goAt)*.078&&
      Number.isInteger(m.score)&&m.score>=p.score&&m.score<=Math.floor((-m.z-2)/5.2+.001)&&
      m.sig===calcSig(p.id,m.score,m.runTime)){
      p.score=m.score;p.z=m.z;
    }
    out(p);
  }
}
wss.on('connection',ws=>{
  if(sockets.size>=MAX_CONNECTIONS){error(ws,'SERVER_FULL');ws.close(1013);return}
  sockets.add(ws);
  ws.on('error',()=>ws.terminate());
  ws.on('close',()=>{sockets.delete(ws);leave(ws)});
  ws.on('pong',()=>ws.awaiting=0);
  ws.nextPing=Date.now()+20000;
  let quota=80,last=Date.now();
  ws.on('message',(raw,binary)=>{
    const now=Date.now();quota=Math.min(80,quota+(now-last)*.04);last=now;
    if(--quota<0)return ws.terminate();
    try{handle(ws,raw,binary)}catch{error(ws,'BAD_PACKET')}
  });
  send(ws,{t:'hello',serverNow:Date.now(),onlineNow:sockets.size});
});
setInterval(()=>{
  const now=Date.now();
  for(const r of rooms){
    if(r.state==='waiting'&&r.deadline&&now>=r.deadline)start(r);
    if(r.state==='countdown'&&now>=r.deadline){
      r.state='racing';r.goAt=now;
      for(const p of r.players)p.last=now;
      broadcast(r,{t:'go',serverNow:now});resolve(r);
    }
    if(r.state==='racing')snapshot(r,now);
  }
},1000/15);
setInterval(()=>{
  calendar();
  const now=Date.now();
  for(const ws of sockets){
    const p=ws.player;
    if(p?.alive&&p.room.state==='finished'&&p.score!==p.reportedScore)winnerDistance(p);
    if((ws.awaiting&&now-ws.awaiting>10000)||(p?.alive&&p.room.goAt&&now-p.last>5000)){
      leave(ws);ws.terminate();
    }else if(now>=ws.nextPing&&ws.readyState===1){
      ws.awaiting=now;ws.nextPing=now+20000;ws.ping();
    }
  }
},500);
function stop(){
  server.close();
  for(const ws of sockets){leave(ws);ws.terminate()}
  flush();process.exit(0);
}
process.on('SIGINT',stop);process.on('SIGTERM',stop);
server.listen(Number(process.env.PORT||8080),process.env.HOST||'0.0.0.0',()=>console.log('OVERDROP',server.address().port,dir));
