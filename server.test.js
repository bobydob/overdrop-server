import test from 'node:test';
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import {once} from 'node:events';
import {setTimeout as wait} from 'node:timers/promises';
import WebSocket from 'ws';

test('UTC archive, boards, private and public rooms, race and rematch',{timeout:35000},async t=>{
  const dir=fs.mkdtempSync(path.join(os.tmpdir(),'overdrop-test-'));
  const old={todayKey:'2024-12-31',monthKey:'2024-12',month:[{score:777}],online:[{rp:500}],today:[{score:56}]};
  fs.writeFileSync(path.join(dir,'store.json'),JSON.stringify(old));
  const child=spawn(process.execPath,['server.js'],{env:{...process.env,PORT:'0',HOST:'127.0.0.1',DATA_DIR:dir},stdio:['ignore','pipe','inherit']});
  const clients=[];
  t.after(async()=>{
    for(const c of clients)c.terminate();
    if(child.exitCode===null){child.kill();await once(child,'exit')}
    fs.rmSync(dir,{recursive:true,force:true,maxRetries:3});
  });
  const port=(await once(child.stdout,'data'))[0].toString().split(' ')[1];
  const base='http://127.0.0.1:'+port;
  const get=async url=>(await fetch(base+url)).json();
  assert.equal((await get('/health')).ok,true);
  assert.deepEqual(JSON.parse(fs.readFileSync(path.join(dir,'archive/2024-12.json'))),old);
  const empty=await get('/');
  assert.equal(empty.month,new Date().toISOString().slice(0,7));
  assert.deepEqual([empty.today,empty.online,empty.monthBoard],[[],[],[]]);
  const id=i=>'overdrop_runner_'+i;
  async function post(score,bad=false){
    let h=2166136261;
    for(const c of id(1)+'|'+score+'|10|er_v1_94k2')h=Math.imul(h^c.charCodeAt(0),16777619);
    const res=await fetch(base+'/api/lb',{method:'POST',headers:{'Content-Type':'text/plain'},
      body:JSON.stringify({name:'JUMP',id:id(1),score,runTime:10.4,sig:bad?'bad':(h>>>0).toString(36)})});
    assert.equal(res.headers.get('access-control-allow-origin'),'*');return res.json();
  }
  assert.equal((await post(25,true)).error,'INVALID_SIG');
  assert.equal((await post(200)).error,'INVALID_SCORE');
  assert.equal((await post(25)).rankMonth,1);
  assert.equal((await post(16)).today[0].score,25);

  async function client(i){
    const c=new WebSocket(base.replace('http','ws')+'/ws');clients.push(c);
    const queue=[];
    c.on('message',(buf,binary)=>queue.push(binary?{t:'snapshot',buf}:JSON.parse(buf)));
    c.has=type=>queue.some(m=>m.t===type);
    c.msg=(t,extra)=>c.send(JSON.stringify({t,id:id(i),name:'ACE'+i,...extra}));
    c.take=async(type,condition=()=>true)=>{
      const end=Date.now()+16000;
      do{
        const j=queue.findIndex(m=>m.t===type&&condition(m));
        if(j>=0)return queue.splice(j,1)[0];
        await wait(15);
      }while(Date.now()<end);
      throw Error(type+' timeout '+JSON.stringify(queue.filter(m=>m.t==='err')));
    };
    c.move=score=>{
      const b=Buffer.alloc(20);b[0]=1;b[1]=3;b.writeFloatLE(-2-score*5.2,6);b.writeUInt16LE(score,14);c.send(b);
    };
    await once(c,'open');return c;
  }
  const a=await client(1),b=await client(2),c=await client(3),d=await client(4);
  c.msg('quick');await c.take('lobby');
  d.msg('quick');const quick=await c.take('lobby',m=>m.players.length===2);
  assert.ok(quick.deadline-quick.serverNow>11000);
  a.msg('create_priv');const {code}=await a.take('lobby');
  assert.match(code,/^[A-HJ-NP-Z2-9]{4}$/);
  b.msg('join_priv',{code});await b.take('lobby');a.msg('host_start');
  const start=await a.take('start_countdown');
  assert.equal(start.seed,(await b.take('start_countdown')).seed);
  await a.take('go');await wait(1050);
  a.move(21);b.move(20);
  const snap=await b.take('snapshot',m=>m.buf.readUInt16LE(20)===21);
  assert.equal(snap.buf.length,38);
  a.msg('shield_break');await b.take('rival_fx');
  a.msg('crash');assert.equal((await b.take('win_line')).targetScore,21);
  b.move(21);b.move(22);
  const result=await b.take('race_result');
  assert.equal(result.winnerSlot,1);assert.equal(result.canContinueRecord,true);
  assert.deepEqual(result.standings.map(row=>row.delta),[15,2]);
  await wait(600);
  b.move(30);
  assert.deepEqual(await a.take('winner_distance'),{t:'winner_distance',slot:1,score:30,live:true});
  b.move(31);b.msg('crash');
  assert.equal((await a.take('winner_distance',m=>!m.live)).score,31);
  assert.equal((await post(30)).monthBoard[0].score,30);
  a.msg('back_room');await a.take('lobby',m=>m.code===code&&m.players.length===1);
  b.msg('back_room');await b.take('lobby',m=>m.code===code&&m.players.length===2);
  // The survivor already leads at 17m. Keep sending spectator frames until 20m.
  const e=await client(11),f=await client(12);
  e.msg('create_priv');const race=await e.take('lobby');
  f.msg('join_priv',{code:race.code});await f.take('lobby');e.msg('host_start');
  await e.take('go');await wait(950);
  e.move(16);f.move(17);
  await e.take('snapshot',m=>m.buf.readUInt16LE(36)===17);
  e.msg('crash');await f.take('player_out');
  f.move(19);await e.take('snapshot',m=>m.buf.readUInt16LE(36)===19);
  assert.ok(!e.has('race_result')&&!f.has('race_result')&&!f.has('win_line'));
  f.move(20);
  const win=await f.take('race_result');
  assert.equal(win.canContinueRecord,true);assert.equal(win.standings[0].score,20);
  assert.deepEqual(win.standings.map(row=>row.delta),[15,2]);
  f.move(21);f.msg('crash');
  assert.equal((await e.take('winner_distance',m=>!m.live)).score,21);
  await c.take('go');await wait(950);
  c.move(16);d.move(15);
  await c.take('snapshot',m=>m.buf.readUInt16LE(36)===15);
  c.msg('crash');await d.take('win_line');
  d.move(19);await c.take('snapshot',m=>m.buf.readUInt16LE(36)===19);
  assert.equal(c.has('race_result'),false);
  d.msg('crash');
  const short=await c.take('race_result');
  assert.equal(short.winnerSlot,1);assert.equal(short.canContinueRecord,false);
  assert.deepEqual(short.standings.map(row=>row.delta),[0,0]);
  assert.equal((await get('/api/lb')).online[0].wins,1);
  assert.equal(JSON.parse(fs.readFileSync(path.join(dir,'store.json'))).online.length,4);
  a.msg('leave');
  const transfer=await b.take('lobby',m=>m.slot===0&&m.players.length===1);
  assert.equal(transfer.host,0);
  const six=await Promise.all([5,6,7,8,9,10].map(client));
  six[0].msg('quick');await six[0].take('lobby');
  six[1].msg('quick');await six[0].take('lobby',m=>m.players.length===2);
  six[1].msg('leave');
  assert.equal((await six[0].take('lobby',m=>m.players.length===1)).deadline,0);
  for(const s of six.slice(1))s.msg('quick');
  const full=await six[0].take('lobby',m=>m.players.length===6);
  assert.ok(full.deadline-full.serverNow<=3000);
  const count=await six[0].take('start_countdown');
  assert.equal(count.players[0].x,-3.8);assert.equal(count.players[5].x,3.8);
  await six[0].take('go');
  six[5].move(900);
  assert.equal((await six[5].take('err')).code,'DISQUALIFIED');
  await wait(1200);
  for(let i=0;i<5;i++)six[i].move(22-i);
  await six[0].take('snapshot',m=>m.buf.length===102&&m.buf.readUInt16LE(20)===22);
  for(let i=4;i>0;i--)six[i].msg('crash');
  const ranked=await six[0].take('race_result');
  assert.deepEqual(ranked.standings.map(row=>row.delta),[35,17,4,2,2,0]);
  assert.equal(ranked.standings[0].wins,1);
  six[1].msg('next_race');await six[1].take('lobby',m=>m.players.length===1&&m.deadline===0&&m.players[0].name==='ACE6');
  six[2].msg('leave');six[2].msg('ping');await six[2].take('pong');
  six[0].move(24);await six[3].take('winner_distance',m=>m.live&&m.score===24);
  six[0].msg('leave');await six[3].take('winner_distance',m=>!m.live&&m.score===24);
  for(const s of [six[1],six[2]]){
    s.msg('ping');await s.take('pong');assert.equal(s.has('winner_distance'),false);
  }
});
