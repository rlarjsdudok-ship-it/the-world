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
const accounts = new Map(); // id -> { pw, data }
// 무료 데이터베이스(Upstash Redis) 연결: 환경변수 UPSTASH_REDIS_REST_URL / UPSTASH_REDIS_REST_TOKEN
const DB_URL = process.env.UPSTASH_REDIS_REST_URL || '';
const DB_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || '';
async function dbCmd(cmd) {
    if (!DB_URL || !DB_TOKEN) return null;
    try {
        const r = await fetch(DB_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + DB_TOKEN, 'Content-Type': 'application/json' }, body: JSON.stringify(cmd) });
        const j = await r.json();
        return j.result;
    } catch (e) { return null; }
}
async function dbGet(key) { const v = await dbCmd(['GET', key]); try { return v ? JSON.parse(v) : null; } catch (e) { return null; } }
async function dbSet(key, val) { await dbCmd(['SET', key, JSON.stringify(val)]); }
// 농장: 공유 맵 1개, 텃밭 20개 선착순 대여
const FARM_CROP_GROW = { carrot:1, tomato:2, corn:3, pumpkin:5, strawberry:8, watermelon:12 };
const farmPlots = Array.from({ length: 20 }, () => null);
function farmClean() { const now = Date.now(); for (let i = 0; i < farmPlots.length; i++) if (farmPlots[i] && farmPlots[i].rentUntil < now) farmPlots[i] = null; }
function rollCropGrade() { const w = [40,28,16,9,4.5,2,0.5]; let r = Math.random() * 100; for (let i = 0; i < 7; i++) { r -= w[i]; if (r <= 0) return i; } return 0; }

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
    } else if (url === '/account' && req.method === 'POST') {
        let body = '';
        req.on('data', c => { body += c; if (body.length > 2097152) req.destroy(); });
        req.on('end', async () => {
            let out = { ok: false, msg: '잘못된 요청이에요.' };
            try {
                const m = JSON.parse(body || '{}');
                const id = String(m.id || '').trim().slice(0, 32);
                const pw = String(m.pw || '').slice(0, 64);
                if (id && pw) {
                    let acc = accounts.get(id) || await dbGet('account:' + id);
                    if (m.action === 'login') {
                        if (!acc) { acc = { pw, data: m.data || null }; accounts.set(id, acc); await dbSet('account:' + id, acc); out = { ok: true, data: null }; }
                        else if (acc.pw !== pw) out = { ok: false, msg: '비밀번호가 달라요.' };
                        else out = { ok: true, data: acc.data };
                    } else if (m.action === 'save') {
                        if (acc && acc.pw === pw) { acc.data = m.data; accounts.set(id, acc); await dbSet('account:' + id, acc); out = { ok: true }; }
                        else out = { ok: false, msg: '계정을 확인하지 못했어요.' };
                    }
                }
            } catch (e) {}
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify(out));
        });
    } else if (url === '/farm' && req.method === 'GET') {
        farmClean();
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ plots: farmPlots }));
    } else if (url === '/farm' && req.method === 'POST') {
        let body = '';
        req.on('data', c => { body += c; if (body.length > 2048) req.destroy(); });
        req.on('end', () => {
            farmClean();
            let out = { ok: false, msg: '잘못된 요청' };
            try {
                const m = JSON.parse(body);
                const idx = Math.floor(+m.plot), id = String(m.id || '').slice(0, 40), name = String(m.name || '플레이어').slice(0, 16);
                const pl = farmPlots[idx];
                if (idx >= 0 && idx < 20 && id) {
                    if (m.action === 'claim') {
                        if (pl) out = { ok: false, msg: '이미 다른 사람이 대여한 텃밭이에요' };
                        else if (farmPlots.filter(x => x && x.ownerId === id).length >= 3) out = { ok: false, msg: '텃밭은 최대 3개까지 대여할 수 있어요' };
                        else { farmPlots[idx] = { ownerId: id, ownerName: name, rentUntil: Date.now() + 7 * 24 * 3600 * 1000, crops: [null, null, null, null] }; out = { ok: true }; }
                    } else if (m.action === 'plant') {
                        if (!pl || pl.ownerId !== id) out = { ok: false, msg: '내 텃밭이 아니에요' };
                        else if (!FARM_CROP_GROW[m.crop]) out = { ok: false, msg: '씨앗이 없어요' };
                        else { if (!Array.isArray(pl.crops)) pl.crops = [pl.crop ? { crop: pl.crop, readyAt: pl.readyAt || 0 } : null, null, null, null]; const si = Math.max(0, Math.min(3, Math.floor(+m.slot) || 0)); if (pl.crops[si]) out = { ok: false, msg: '그 칸에는 이미 작물이 자라고 있어요' }; else { pl.crops[si] = { crop: m.crop, readyAt: Date.now() + FARM_CROP_GROW[m.crop] * 60000 }; out = { ok: true }; } }
                    } else if (m.action === 'harvest') {
                        if (!pl || pl.ownerId !== id) out = { ok: false, msg: '내 텃밭이 아니에요' };
                        else { if (!Array.isArray(pl.crops)) pl.crops = [pl.crop ? { crop: pl.crop, readyAt: pl.readyAt || 0 } : null, null, null, null]; const si = Math.max(0, Math.min(3, Math.floor(+m.slot) || 0)), sc = pl.crops[si]; if (!sc) out = { ok: false, msg: '심은 작물이 없어요' }; else if (Date.now() < sc.readyAt) out = { ok: false, msg: '아직 다 자라지 않았어요' }; else { const crop = sc.crop; pl.crops[si] = null; out = { ok: true, crop, grade: rollCropGrade() }; } }
                    } else if (m.action === 'release') {
                        if (!pl || pl.ownerId !== id) out = { ok: false, msg: '내 텃밭이 아니에요' };
                        else { farmPlots[idx] = null; out = { ok: true }; }
                    }
                }
            } catch (e) {}
            out.plots = farmPlots;
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify(out));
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
