const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const CHAT_MS = 10 * 60 * 1000;
const MAX_LEN = 500;
const BOATS = ['Can\'t sleep', 'Revising', 'Eating alone', 'On a train', 'Bored at work', 'Gaming', 'Heartbroken', 'Just moved somewhere new'];

const TYPES = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml' };
const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  const file = path.join(__dirname, 'public', url === '/' ? 'index.html' : path.normalize(url));
  if (!file.startsWith(path.join(__dirname, 'public'))) return res.writeHead(403).end();
  fs.readFile(file, (err, data) => {
    if (err) return res.writeHead(404).end('Not found');
    res.writeHead(200, { 'Content-Type': TYPES[path.extname(file)] || 'application/octet-stream' }).end(data);
  });
});

const wss = new WebSocketServer({ server, maxPayload: 4096 });
const queues = Object.fromEntries(BOATS.map(b => [b, []])); // waiting clients per boat
const clients = new Set();

const send = (c, msg) => c.ws.readyState === 1 && c.ws.send(JSON.stringify(msg));

function counts() {
  const n = Object.fromEntries(BOATS.map(b => [b, 0]));
  for (const c of clients) if (c.boat) n[c.boat]++;
  return n;
}
let countsTimer;
function broadcastCounts() { // debounce
  clearTimeout(countsTimer);
  countsTimer = setTimeout(() => { const n = counts(); for (const c of clients) send(c, { type: 'counts', counts: n }); }, 100);
}

function unqueue(c) {
  if (!c.boat) return;
  const q = queues[c.boat]; const i = q.indexOf(c);
  if (i >= 0) q.splice(i, 1);
}

function endChat(c, reason) {
  const chat = c.chat; if (!chat) return;
  clearTimeout(chat.timer);
  for (const p of chat.pair) {
    p.chat = null;
    send(p, { type: 'ended', reason: reason === 'time' ? 'time' : p === c ? 'you' : 'left' });
  }
}

function enqueue(c, boat) {
  unqueue(c); endChat(c, 'left');
  c.boat = boat;
  const q = queues[boat];
  // match with the longest-waiting person who isn't the one we just talked to
  const i = q.findIndex(o => o !== c && o.lastPartner !== c.id && c.lastPartner !== o.id);
  if (i < 0) { q.push(c); send(c, { type: 'waiting', boat }); }
  else {
    const o = q.splice(i, 1)[0];
    const endsAt = Date.now() + CHAT_MS;
    const chat = { pair: [c, o], endsAt };
    chat.timer = setTimeout(() => endChat(c, 'time'), CHAT_MS);
    c.chat = o.chat = chat; c.lastPartner = o.id; o.lastPartner = c.id;
    for (const p of chat.pair) send(p, { type: 'matched', boat, endsAt, now: Date.now() });
  }
  broadcastCounts();
}

function leave(c) { unqueue(c); endChat(c, 'left'); c.boat = null; broadcastCounts(); }
const partner = c => c.chat && c.chat.pair.find(p => p !== c);

let nextId = 1;
wss.on('connection', ws => {
  const c = { ws, id: nextId++, boat: null, chat: null, lastPartner: null, sent: [] };
  clients.add(c);
  send(c, { type: 'hello', boats: BOATS, counts: counts() });

  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    switch (m.type) {
      case 'join': if (BOATS.includes(m.boat)) enqueue(c, m.boat); break;
      case 'next': if (c.boat) enqueue(c, c.boat); break;
      case 'cancel': case 'leave': leave(c); break;
      case 'typing': { const p = partner(c); if (p) send(p, { type: 'typing', on: !!m.on }); break; }
      case 'msg': {
        const p = partner(c); if (!p || typeof m.text !== 'string') return;
        const text = m.text.trim().slice(0, MAX_LEN); if (!text) return;
        const now = Date.now(); c.sent = c.sent.filter(t => now - t < 5000);
        if (c.sent.length >= 8) return send(c, { type: 'slow' }); // 8 msgs / 5s
        c.sent.push(now);
        send(p, { type: 'msg', text });
        break;
      }
    }
  });
  ws.on('pong', () => { c.dead = false; });
  ws.on('close', () => { leave(c); clients.delete(c); });
});

// drop dead connections
setInterval(() => { for (const c of clients) { if (c.dead) c.ws.terminate(); else { c.dead = true; c.ws.ping(); } } }, 30000);

server.listen(PORT, () => console.log(`Same Boat on http://localhost:${PORT}`));
