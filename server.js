// 더월드 멀티플레이 서버 - game.html이 없으면 index.html을 게임으로 사용
const http = require('http');
const fs = require('fs');
const path = require('path');

const PORT = process.env.PORT || 3000;
const GAME_FILE = fs.existsSync(path.join(__dirname, 'game.html'))
    ? path.join(__dirname, 'game.html')
    : path.join(__dirname, 'index.html');
const players = new Map();
const clients = new Set();
const takenNames = new Map(); // name -> owner id

function broadcast() {
    const now = Date.now();
    for (const [id, p] of players) if (now - p.lastSeen > 5000) players.delete(id);
    const list = [...players.values()].map(p => p.state);
    const data = `data: ${JSON.stringify(list)}\n\n`;
    for (const res of clients) res.write(data);
}
setInterval(broadcast, 120);

const server = http.createServer((req, res) => {
    const url = req.url.split('?')[0];
    if (url === '/' || url === '/game.html' || url === '/index.html') {
        fs.readFile(GAME_FILE, (err, buf) => {
            if (err) { res.writeHead(500); return res.end('game.html/index.html 없음'); }
            res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
            res.end(buf);
        });
    } else if (url === '/state' && req.method === 'POST') {
        let body = '';
        req.on('data', c => { body += c; if (body.length > 4096) req.destroy(); });
        req.on('end', () => {
            try {
                const s = JSON.parse(body);
                if (s && typeof s.id === 'string') {
                    players.set(s.id, {
                        lastSeen: Date.now(),
                        state: {
                            id: s.id.slice(0, 40),
                            name: String(s.name || '플레이어').slice(0, 16),
                            job: String(s.job || '노비스').slice(0, 12),
                            level: Math.max(1, Math.min(999, +s.level || 1)),
                            stage: Math.max(1, Math.min(10, +s.stage || 1)),
                            x: +s.x || 0, y: +s.y || 0,
                            dir: ['up', 'down', 'left', 'right'].includes(s.dir) ? s.dir : 'down',
                            moving: !!s.moving, attacking: !!s.attacking
                        }
                    });
                }
            } catch (e) {}
            res.writeHead(204); res.end();
        });
    } else if (url === '/name' && req.method === 'POST') {
        let body = '';
        req.on('data', c => { body += c; if (body.length > 1024) req.destroy(); });
        req.on('end', () => {
            let ok = false;
            try {
                const m = JSON.parse(body);
                const name = String(m.name || '').trim().slice(0, 16);
                const id = String(m.id || '').slice(0, 40);
                if (name && id) {
                    const owner = takenNames.get(name);
                    if (!owner || owner === id) { takenNames.set(name, id); ok = true; }
                }
            } catch (e) {}
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ ok }));
        });
    } else if (url === '/chat' && req.method === 'POST') {
        let body = '';
        req.on('data', c => { body += c; if (body.length > 2048) req.destroy(); });
        req.on('end', () => {
            try {
                const m = JSON.parse(body);
                const text = String(m.text || '').trim().slice(0, 80);
                if (text) {
                    const msg = { id: String(m.id || '').slice(0, 40), name: String(m.name || '플레이어').slice(0, 16), text };
                    const data = `event: chat\ndata: ${JSON.stringify(msg)}\n\n`;
                    for (const res of clients) res.write(data);
                }
            } catch (e) {}
            res.writeHead(204); res.end();
        });
    } else if (url === '/events') {
        res.writeHead(200, {
            'Content-Type': 'text/event-stream',
            'Cache-Control': 'no-cache',
            'Connection': 'keep-alive'
        });
        res.write('retry: 2000\n\n');
        clients.add(res);
        req.on('close', () => clients.delete(res));
    } else {
        res.writeHead(404); res.end();
    }
});
server.listen(PORT, () => console.log(`더월드 멀티 서버 실행 중: http://localhost:${PORT}`));
