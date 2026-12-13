// Бас-Сити: мини-сервер онлайна. Без установки пакетов: node server.js
// Кладёшь рядом файл игры под именем index.html — и друзья просто открывают адрес сервера в браузере.
const http=require('http'),crypto=require('crypto'),fs=require('fs'),path=require('path');
const PORT=process.env.PORT||3000,rooms=new Map();let nid=1;

const srv=http.createServer((req,res)=>{
  if(req.url==='/health'){res.end('ok');return}
  fs.readFile(path.join(__dirname,'index.html'),(e,d)=>{
    if(e){res.writeHead(200,{'content-type':'text/plain; charset=utf-8'});res.end('Bas-City server работает');return}
    res.writeHead(200,{'content-type':'text/html; charset=utf-8'});res.end(d)})});

srv.on('upgrade',(req,sock)=>{
  const key=req.headers['sec-websocket-key'];
  if(!req.url.startsWith('/ws')||!key){sock.destroy();return}
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+
    crypto.createHash('sha1').update(key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64')+'\r\n\r\n');
  sock.setNoDelay(true);
  const c={sock,id:0,room:null,nick:'',buf:Buffer.alloc(0),frag:[],alive:Date.now()};
  sock.on('data',d=>{c.alive=Date.now();c.buf=Buffer.concat([c.buf,d]);if(c.buf.length>1e6)return sock.destroy();parse(c)});
  sock.on('close',()=>leave(c));sock.on('error',()=>sock.destroy());
});

function frame(op,p){const n=p.length;let h;
  if(n<126)h=Buffer.from([128|op,n]);
  else if(n<65536){h=Buffer.alloc(4);h[0]=128|op;h[1]=126;h.writeUInt16BE(n,2)}
  else{h=Buffer.alloc(10);h[0]=128|op;h[1]=127;h.writeBigUInt64BE(BigInt(n),2)}
  return Buffer.concat([h,p])}
function send(c,o){const s=c.sock;if(s.destroyed||s.writableLength>2e6)return;s.write(frame(1,Buffer.from(typeof o==='string'?o:JSON.stringify(o))))}
function bcast(R,from,o){const s=JSON.stringify(o);for(const c of R.values())if(c!==from)send(c,s)}

function parse(c){for(;;){const b=c.buf;if(b.length<2)return;
  const op=b[0]&15,fin=b[0]&128,mk=b[1]&128;let len=b[1]&127,o=2;
  if(len===126){if(b.length<4)return;len=b.readUInt16BE(2);o=4}
  else if(len===127){if(b.length<10)return;len=Number(b.readBigUInt64BE(2));o=10}
  if(len>262144)return c.sock.destroy();
  const need=o+(mk?4:0)+len;if(b.length<need)return;
  let p=b.subarray(o+(mk?4:0),need);
  if(mk){const m=b.subarray(o,o+4);p=Buffer.from(p);for(let i=0;i<p.length;i++)p[i]^=m[i&3]}
  c.buf=b.subarray(need);
  if(op===8){c.sock.end(frame(8,Buffer.alloc(0)));return}
  if(op===9){c.sock.write(frame(10,p));continue}
  if(op===10)continue;
  if(op===1||op===0){if(op===1)c.frag=[p];else c.frag.push(p);
    if(fin){const t=Buffer.concat(c.frag).toString();c.frag=[];msg(c,t)}}}}

function msg(c,t){let m;try{m=JSON.parse(t)}catch(e){return}
  if(!m||typeof m!=='object')return;
  if(m.t==='j'&&!c.room){
    const name=String(m.room||'main').slice(0,24);let R=rooms.get(name);if(!R)rooms.set(name,R=new Map());
    if(R.size>=16){send(c,{t:'err',m:'Комната полна'});return}
    c.room=name;c.nick=String(m.nick||'Гость').slice(0,16);c.id=nid++;R.set(c.id,c);
    send(c,{t:'hi',id:c.id,n:R.size});bcast(R,c,{t:'c',id:0,n:'',m:'➕ '+c.nick+' в игре'});return}
  const R=c.room&&rooms.get(c.room);if(!R)return;
  if(m.t==='s'&&typeof m.x==='number'&&typeof m.px==='number'){m.id=c.id;m.n=c.nick;bcast(R,c,m)}
  else if(m.t==='c')bcast(R,c,{t:'c',id:c.id,n:c.nick,m:String(m.m||'').slice(0,120)});
  else if(m.t==='m'&&m.d&&typeof m.d==='object')bcast(R,c,{t:'m',id:c.id,d:m.d})}

function leave(c){const name=c.room;if(!name)return;c.room=null;const R=rooms.get(name);if(!R)return;
  R.delete(c.id);bcast(R,c,{t:'l',id:c.id});if(!R.size)rooms.delete(name)}

// пинги: держат соединение живым за прокси и убирают «мёртвые» подключения
setInterval(()=>{const n=Date.now();for(const R of rooms.values())for(const c of R.values()){
  if(n-c.alive>60000)c.sock.destroy();else if(!c.sock.destroyed)c.sock.write(frame(9,Buffer.alloc(0)))}},20000);

srv.listen(PORT,()=>console.log('Бас-Сити: сервер запущен, порт '+PORT));
