// 더월드 멀티플레이 서버 - game.html이 없으면 index.html을 게임으로 사용
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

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
function hashPw(pw) { const salt = crypto.randomBytes(16).toString('hex'); const hash = crypto.scryptSync(pw, salt, 64).toString('hex'); return salt + ':' + hash; }
function checkPw(acc, pw) {
    if (!acc) return false;
    if (acc.pwHash) { const [salt, hash] = String(acc.pwHash).split(':'); if (!salt || !hash) return false; const calc = crypto.scryptSync(pw, salt, 64); const orig = Buffer.from(hash, 'hex'); return orig.length === calc.length && crypto.timingSafeEqual(orig, calc); }
    return acc.pw === pw; // 구버전 평문 계정 (로그인 성공 시 해시로 교체)
}
function readBody(req, res, limit, cb) {
    let body = '', tooBig = false;
    req.on('data', c => { body += c; if (body.length > limit) tooBig = true; });
    req.on('end', () => {
        if (tooBig) { res.writeHead(413, { 'Content-Type': 'application/json' }); return res.end(JSON.stringify({ ok: false, msg: '요청이 너무 커요.' })); }
        cb(body);
    });
    req.on('error', () => { try { res.writeHead(400); res.end(); } catch (e) {} });
}
function sendToClients(data) {
    for (const res of [...clients]) { try { res.write(data); } catch (e) { clients.delete(res); try { res.end(); } catch (err) {} } }
}
// 농장: 공유 맵 1개, 텃밭 20개 선착순 대여
const FARM_CROP_GROW = { carrot:1, tomato:2, corn:3, pumpkin:5, strawberry:8, watermelon:12, wheat:1, potato:2, cabbage:4, garlic:6, grape:10, peach:15 }; // LEARN15_V1 작물 12종
let farmPlots = Array.from({ length: 20 }, () => null);
let farmReady = (async () => {
    const savedFarm = await dbGet('farm:plots');
    if (Array.isArray(savedFarm) && savedFarm.length === 20) farmPlots = savedFarm;
    const savedNames = await dbGet('names:taken');
    if (savedNames && typeof savedNames === 'object') for (const [k, v] of Object.entries(savedNames)) takenNames.set(k, v);
})();
function persistFarm() { dbSet('farm:plots', farmPlots); }
function persistNames() { dbSet('names:taken', Object.fromEntries(takenNames)); }
function farmClean() { const now = Date.now(); for (let i = 0; i < farmPlots.length; i++) if (farmPlots[i] && farmPlots[i].rentUntil < now) farmPlots[i] = null; }
function rollCropGrade() { const w = [40,28,16,9,4.5,2,0.5]; let r = Math.random() * 100; for (let i = 0; i < 7; i++) { r -= w[i]; if (r <= 0) return i; } return 0; }


// ===== PARTY_V1 파티 =====
const parties = new Map();       // partyId -> {id, leader, members:Set}
const playerParty = new Map();   // playerId -> partyId
const partyInvites = new Map();  // targetId -> {fromId, fromName, partyId, expires}
const clientsById = new Map();   // playerId -> Set(res)
let partySeq = 0;
function sendToPlayer(id, event, obj) {
    const set = clientsById.get(id); if (!set) return;
    for (const res of [...set]) { try { res.write(`event: ${event}\ndata: ${JSON.stringify(obj)}\n\n`); } catch (e) { set.delete(res); } }
}
function partyStateOf(party) {
    if (!party) return { partyId: null, leader: null, members: [] };
    return { partyId: party.id, leader: party.leader, members: [...party.members].map(id => {
        const st = players.get(id) && players.get(id).state;
        return st ? { id, name: st.name, job: st.job, level: st.level, stage: st.stage, area: st.area,
                      hp: st.hp || 0, maxHp: st.maxHp || 0, mp: st.mp || 0, maxMp: st.maxMp || 0, online: true }
                  : { id, name: '플레이어', job: '', level: 1, stage: 1, area: 'world', hp: 0, maxHp: 0, mp: 0, maxMp: 0, online: false };
    }) };
}
function broadcastParty(party) {
    const state = partyStateOf(party);
    for (const id of party.members) sendToPlayer(id, 'party', state);
}
function dissolveParty(party, msg) {
    for (const id of party.members) {
        playerParty.delete(id);
        sendToPlayer(id, 'party', { partyId: null, leader: null, members: [] });
        if (msg) sendToPlayer(id, 'partyMsg', { text: msg });
    }
    parties.delete(party.id);
}
function removeFromParty(playerId, msg) {
    const party = parties.get(playerParty.get(playerId));
    if (!party) return;
    party.members.delete(playerId); playerParty.delete(playerId);
    sendToPlayer(playerId, 'party', { partyId: null, leader: null, members: [] });
    if (party.members.size < 2) { dissolveParty(party, '파티원이 나가서 파티가 해산됐어요'); return; }
    if (party.leader === playerId) party.leader = [...party.members][0];
    broadcastParty(party);
    if (msg) for (const id of party.members) sendToPlayer(id, 'partyMsg', { text: msg });
}



// ===== TRADE_V1 유저 간 아이템 교환 =====
// 인벤토리는 클라이언트 소유라 서버는 세션 중계와 형태 검사를 맡는다.
// 양쪽 준비 완료 -> 최종 확인 단계 -> 양쪽 최종 확인 시에만 확정 메시지를 보낸다.
// 내용을 바꾸면 양쪽 준비/확인이 모두 풀린다.
const tradeSessions = new Map(); // tradeId -> {id,a,b,names,offers,ready,confirm,phase,lastAt}
const tradeByPlayer = new Map(); // playerId -> tradeId
const tradeInvites = new Map();  // targetId -> {fromId,fromName,expires}
let tradeSeq = 0;
function tradeNum(v, cap) { const n = Number(v); return isFinite(n) ? Math.max(0, Math.min(cap, Math.round(n))) : 0; }
function sanitizeTradeItem(it) {
    if (!it || typeof it !== 'object') return null;
    const types = ['equip', 'potion', 'material', 'crop', 'ticket', 'consumable'];
    const rarities = ['worn', 'common', 'uncommon', 'rare', 'unique', 'epic', 'legend', 'legendary', 'ancient', 'myth', 'mythic'];
    const slots = ['weapon', 'helm', 'armor', 'gloves', 'boots', 'necklace', 'ring', 'bracelet'];
    if (!types.includes(it.type) || !it.name) return null;
    const out = {
        id: String(it.id || 'item').slice(0, 48), name: String(it.name).slice(0, 48),
        type: it.type, category: String(it.category || '').slice(0, 20),
        rarity: rarities.includes(it.rarity) ? it.rarity : 'common',
        count: Math.max(1, tradeNum(it.count || 1, 999999)),
        price: tradeNum(it.price, 1e12), stage: Math.max(1, Math.min(30, tradeNum(it.stage || 1, 30)))
    };
    if (slots.includes(it.slot)) out.slot = it.slot;
    for (const k of ['atk', 'def', 'hp', 'mp', 'healHp', 'healMp']) if (it[k]) out[k] = tradeNum(it[k], 1e15);
    if (it.trait) out.trait = String(it.trait).slice(0, 32);
    if (it.setId) out.setId = String(it.setId).slice(0, 24);
    if (it.matIdx != null) out.matIdx = Math.min(63, tradeNum(it.matIdx, 63));
    if (it.cropId) { out.cropId = String(it.cropId).slice(0, 20); out.grade = Math.min(6, tradeNum(it.grade, 6)); }
    if (/^#[0-9a-fA-F]{6}$/.test(it.color || '')) out.color = it.color;
    if (it.bonus && typeof it.bonus === 'object') {
        out.bonus = {};
        for (const k of ['str', 'dex', 'int', 'vit']) if (it.bonus[k]) out.bonus[k] = tradeNum(it.bonus[k], 1e12);
        if (!Object.keys(out.bonus).length) delete out.bonus;
    }
    if (Array.isArray(it.specials)) {
        out.specials = it.specials.slice(0, 6).filter(sp => sp && typeof sp === 'object').map(sp => {
            const s = { type: String(sp.type || '').slice(0, 24), value: tradeNum(sp.value, 100000),
                        label: String(sp.label || '').slice(0, 90) };
            if (sp.chance != null) s.chance = Math.min(100, tradeNum(sp.chance, 100));
            if (sp.skillId) s.skillId = String(sp.skillId).slice(0, 40);
            return s;
        }).filter(sp => sp.type);
        if (!out.specials.length) delete out.specials;
    }
    return out;
}
function sanitizeTradeOffer(offer) {
    const items = (offer && Array.isArray(offer.items) ? offer.items : [])
        .slice(0, 8).map(sanitizeTradeItem).filter(Boolean);
    return { items, gold: tradeNum(offer && offer.gold, 999999999999) };
}
function tradeStateOf(s) {
    return { tradeId: s.id, seq: s.seq || 0, phase: s.phase, offers: s.offers, ready: s.ready, confirm: s.confirm };
}
function broadcastTrade(s) {
    for (const pid of [s.a, s.b]) sendToPlayer(pid, 'tradeState', tradeStateOf(s));
}
function endTradeSession(s) {
    tradeSessions.delete(s.id);
    if (tradeByPlayer.get(s.a) === s.id) tradeByPlayer.delete(s.a);
    if (tradeByPlayer.get(s.b) === s.id) tradeByPlayer.delete(s.b);
}
function cancelTradeSession(s, msg, exceptId) {
    endTradeSession(s);
    for (const pid of [s.a, s.b]) if (pid !== exceptId)
        sendToPlayer(pid, 'tradeCancel', { tradeId: s.id, msg });
}

let broadcastTick = 0;
function broadcast() {
    const now = Date.now();
    for (const [id, p] of players) if (now - p.lastSeen > 5000) { players.delete(id); if (playerParty.has(id)) removeFromParty(id, '파티원이 접속을 종료했어요'); const _ts = tradeSessions.get(tradeByPlayer.get(id)); if (_ts) cancelTradeSession(_ts, '상대 접속이 끊겨 교환이 취소됐어요. 올린 아이템은 돌려받았어요', id); } // TRADE_V1
    for (const [tid, inv] of partyInvites) if (inv.expires < now) { partyInvites.delete(tid); const p0 = parties.get(inv.partyId); if (p0 && p0.members.size < 2) dissolveParty(p0); }
    for (const [tid, inv] of tradeInvites) if (inv.expires < now) tradeInvites.delete(tid); // TRADE_V1
    for (const s of [...tradeSessions.values()]) if (now - s.lastAt > 600000) cancelTradeSession(s, '교환이 오래 멈춰 취소됐어요. 올린 아이템은 돌려받았어요'); // TRADE_V1
    const list = [...players.values()].map(p => ({ ...p.state, partyId: playerParty.get(p.state.id) || null }));
    sendToClients(`data: ${JSON.stringify(list)}\n\n`);
    if (++broadcastTick % 4 === 0) for (const party of parties.values()) broadcastParty(party);
}
setInterval(broadcast, 120);
setInterval(() => sendToClients(': ping\n\n'), 25000);
const chatLastAt = new Map();

const server = http.createServer((req, res) => {
    const url = req.url.split('?')[0];
    if (url === '/' || url === '/game.html' || url === '/index.html') {
        fs.readFile(GAME_FILE, (err, buf) => {
            if (err) { res.writeHead(500); return res.end('game.html/index.html 없음'); }
            res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
            res.end(buf);
        });
    } else if (url === '/state' && req.method === 'POST') {
        readBody(req, res, 4096, (body) => {
            try {
                const s = JSON.parse(body);
                if (s && typeof s.id === 'string') {
                    players.set(s.id, {
                        lastSeen: Date.now(),
                        state: {
                            id: s.id.slice(0, 40),
                            name: String(s.name || '플레이어').slice(0, 16),
                            job: String(s.job || '노비스').slice(0, 12),
                            level: Math.max(1, Math.min(9999, +s.level || 1)), // ERROR_CHECK2: 만렙 9999와 일치
                            stage: Math.max(1, Math.min(30, +s.stage || 1)),
                            area: ['world', 'dungeon', 'farm'].includes(s.area) ? s.area : 'world',
                            x: Math.max(-1000, Math.min(11000, +s.x || 0)), y: Math.max(-1000, Math.min(11000, +s.y || 0)),
                            dir: ['up', 'down', 'left', 'right'].includes(s.dir) ? s.dir : 'down',
                            dir16: ['down','down-right-soft','down-right','right-down','right','right-up','up-right','up-right-soft','up','up-left-soft','up-left','left-up','left','left-down','down-left','down-left-soft'].includes(s.dir16) ? s.dir16 : (['up','down','left','right'].includes(s.dir) ? s.dir : 'down'),
                            moving: !!s.moving, attacking: !!s.attacking,
                            hp: Math.max(0, Math.min(1e12, +s.hp || 0)), maxHp: Math.max(0, Math.min(1e12, +s.maxHp || 0)),
                            mp: Math.max(0, Math.min(1e12, +s.mp || 0)), maxMp: Math.max(0, Math.min(1e12, +s.maxMp || 0))
                        }
                    });
                }
            } catch (e) {}
            res.writeHead(204); res.end();
        });
    } else if (url === '/name' && req.method === 'POST') {
        readBody(req, res, 1024, async (body) => { await farmReady;
            let ok = false;
            try {
                const m = JSON.parse(body);
                const name = String(m.name || '').trim().slice(0, 16);
                const id = String(m.id || '').slice(0, 40);
                if (name && id) {
                    const key = name.toLowerCase();
                    const owner = takenNames.get(key);
                    if (!owner || owner === id) { takenNames.set(key, id); persistNames(); ok = true; }
                }
            } catch (e) {}
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ ok }));
        });
    } else if (url === '/party' && req.method === 'POST') {
        readBody(req, res, 2048, (body) => {
            let out = { ok: false, msg: '잘못된 요청이에요' };
            try {
                const m = JSON.parse(body || '{}');
                const id = String(m.id || '').slice(0, 40);
                const name = String(m.name || '플레이어').slice(0, 16);
                const targetId = String(m.targetId || '').slice(0, 40);
                if (id && m.action === 'invite' && targetId && targetId !== id) {
                    if (!players.has(targetId)) out = { ok: false, msg: '상대가 접속 중이 아니에요' };
                    else if (playerParty.has(targetId)) out = { ok: false, msg: '상대는 이미 파티 중이에요' };
                    else {
                        let party = parties.get(playerParty.get(id));
                        if (party && party.members.size >= 4) out = { ok: false, msg: '파티는 최대 4명까지예요' };
                        else {
                            if (!party) { party = { id: 'party' + (++partySeq), leader: id, members: new Set([id]) }; parties.set(party.id, party); playerParty.set(id, party.id); }
                            partyInvites.set(targetId, { fromId: id, fromName: name, partyId: party.id, expires: Date.now() + 30000 });
                            sendToPlayer(targetId, 'partyInvite', { fromId: id, fromName: name });
                            broadcastParty(party);
                            out = { ok: true };
                        }
                    }
                } else if (id && m.action === 'accept') {
                    const inv = partyInvites.get(id);
                    const party = inv && parties.get(inv.partyId);
                    if (!inv || inv.expires < Date.now() || !party) out = { ok: false, msg: '초대가 만료됐어요' };
                    else if (playerParty.has(id)) out = { ok: false, msg: '이미 파티 중이에요' };
                    else if (party.members.size >= 4) out = { ok: false, msg: '파티가 가득 찼어요' };
                    else {
                        partyInvites.delete(id);
                        party.members.add(id); playerParty.set(id, party.id);
                        broadcastParty(party);
                        for (const mid of party.members) if (mid !== id) sendToPlayer(mid, 'partyMsg', { text: name + '님이 파티에 들어왔어요' });
                        out = { ok: true, msg: '파티에 들어갔어요' };
                    }
                } else if (id && m.action === 'decline') {
                    const inv = partyInvites.get(id);
                    if (inv) { partyInvites.delete(id); sendToPlayer(inv.fromId, 'partyMsg', { text: name + '님이 초대를 거절했어요' });
                        const p0 = parties.get(inv.partyId); if (p0 && p0.members.size < 2) dissolveParty(p0); }
                    out = { ok: true };
                } else if (id && m.action === 'leave') {
                    removeFromParty(id, name + '님이 파티를 나갔어요');
                    out = { ok: true, msg: '파티를 나갔어요' };
                } else if (id && m.action === 'kick' && targetId) {
                    const party = parties.get(playerParty.get(id));
                    if (!party || party.leader !== id) out = { ok: false, msg: '파티장만 내보낼 수 있어요' };
                    else if (!party.members.has(targetId)) out = { ok: false, msg: '파티원이 아니에요' };
                    else { sendToPlayer(targetId, 'partyMsg', { text: '파티에서 내보내졌어요' }); removeFromParty(targetId, '파티원이 내보내졌어요'); out = { ok: true }; }
                }
            } catch (e) {}
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify(out));
        });
    } else if (url === '/trade' && req.method === 'POST') { // TRADE_V1
        readBody(req, res, 65536, (body) => {
            let out = { ok: false, msg: '잘못된 요청이에요' };
            try {
                const m = JSON.parse(body || '{}');
                const id = String(m.id || '').slice(0, 40);
                const name = String(m.name || '플레이어').slice(0, 16);
                const targetId = String(m.targetId || '').slice(0, 40);
                const session = tradeSessions.get(tradeByPlayer.get(id));
                if (id && m.action === 'invite' && targetId && targetId !== id) {
                    if (!players.has(targetId)) out = { ok: false, msg: '상대가 접속 중이 아니에요' };
                    else if (tradeByPlayer.has(id)) out = { ok: false, msg: '이미 교환 중이에요' };
                    else if (tradeByPlayer.has(targetId)) out = { ok: false, msg: '상대는 이미 교환 중이에요' };
                    else {
                        tradeInvites.set(targetId, { fromId: id, fromName: name, expires: Date.now() + 30000 });
                        sendToPlayer(targetId, 'tradeInvite', { fromId: id, fromName: name });
                        out = { ok: true };
                    }
                } else if (id && m.action === 'accept') {
                    const inv = tradeInvites.get(id);
                    if (!inv || inv.expires < Date.now()) out = { ok: false, msg: '교환 신청이 만료됐어요' };
                    else if (!players.has(inv.fromId)) out = { ok: false, msg: '상대가 접속 중이 아니에요' };
                    else if (tradeByPlayer.has(id) || tradeByPlayer.has(inv.fromId)) out = { ok: false, msg: '이미 교환 중이에요' };
                    else {
                        tradeInvites.delete(id);
                        const s = { id: 'trade' + (++tradeSeq), a: inv.fromId, b: id,
                            names: { [inv.fromId]: inv.fromName, [id]: name },
                            offers: { [inv.fromId]: { items: [], gold: 0 }, [id]: { items: [], gold: 0 } },
                            ready: {}, confirm: {}, phase: 'offer', seq: 0, lastAt: Date.now() };
                        tradeSessions.set(s.id, s);
                        tradeByPlayer.set(s.a, s.id); tradeByPlayer.set(s.b, s.id);
                        sendToPlayer(s.a, 'tradeStart', { tradeId: s.id, partnerId: s.b, partnerName: name });
                        sendToPlayer(s.b, 'tradeStart', { tradeId: s.id, partnerId: s.a, partnerName: inv.fromName });
                        out = { ok: true };
                    }
                } else if (id && m.action === 'decline') {
                    const inv = tradeInvites.get(id);
                    if (inv) { tradeInvites.delete(id); sendToPlayer(inv.fromId, 'tradeMsg', { text: name + '님이 교환을 거절했어요' }); }
                    out = { ok: true };
                } else if (session && m.tradeId === session.id && m.action === 'offer') {
                    if (session.phase !== 'offer' || session.ready[id]) out = { ok: false, msg: '준비 완료를 해제해야 내용을 바꿀 수 있어요' };
                    else {
                        session.offers[id] = sanitizeTradeOffer(m.offer);
                        session.ready = {}; session.confirm = {}; session.seq++; session.lastAt = Date.now();
                        broadcastTrade(session);
                        out = { ok: true, state: tradeStateOf(session) };
                    }
                } else if (session && m.tradeId === session.id && m.action === 'ready') {
                    if (session.phase !== 'offer') out = { ok: false, msg: '이미 최종 확인 단계예요' };
                    else {
                        session.ready[id] = !!m.ready; session.seq++; session.lastAt = Date.now();
                        if (session.ready[session.a] && session.ready[session.b]) {
                            session.phase = 'confirm'; session.confirm = {};
                        }
                        broadcastTrade(session);
                        out = { ok: true, state: tradeStateOf(session) };
                    }
                } else if (session && m.tradeId === session.id && m.action === 'confirm') {
                    if (session.phase !== 'confirm') out = { ok: false, msg: '아직 최종 확인 단계가 아니에요' };
                    else {
                        session.confirm[id] = true; session.seq++; session.lastAt = Date.now();
                        if (session.confirm[session.a] && session.confirm[session.b]) {
                            const doneA = { tradeId: session.id, partnerName: session.names[session.b], receive: session.offers[session.b] };
                            const doneB = { tradeId: session.id, partnerName: session.names[session.a], receive: session.offers[session.a] };
                            endTradeSession(session);
                            sendToPlayer(session.a, 'tradeDone', doneA);
                            sendToPlayer(session.b, 'tradeDone', doneB);
                            out = { ok: true };
                        } else {
                            broadcastTrade(session);
                            out = { ok: true, state: tradeStateOf(session) };
                        }
                    }
                } else if (session && m.tradeId === session.id && m.action === 'cancel') {
                    cancelTradeSession(session, name + '님이 교환을 취소했어요. 올린 아이템은 돌려받았어요', id);
                    out = { ok: true };
                } else if (id && ['offer', 'ready', 'confirm', 'cancel'].includes(m.action)) {
                    out = { ok: false, msg: '교환이 이미 끝났거나 취소됐어요' };
                }
            } catch (e) {}
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify(out));
        });
    } else if (url === '/party-effect' && req.method === 'POST') {
        readBody(req, res, 2048, (body) => {
            try {
                const m = JSON.parse(body || '{}');
                const id = String(m.id || '').slice(0, 40);
                const party = parties.get(playerParty.get(id));
                if (party) {
                    const msg = { id, name: String(m.name || '플레이어').slice(0, 16),
                        skillName: String(m.skillName || '스킬').slice(0, 24),
                        heal: Math.max(0, Math.min(1e7, +m.heal || 0)),
                        mpRestore: Math.max(0, Math.min(1e5, +m.mpRestore || 0)),
                        invincible: Math.max(0, Math.min(600, +m.invincible || 0)),
                        color: /^#[0-9a-fA-F]{6}$/.test(m.color || '') ? m.color : '#4ade80' };
                    if (msg.heal > 0 || msg.mpRestore > 0 || msg.invincible > 0)
                        for (const mid of party.members) if (mid !== id) sendToPlayer(mid, 'partyEffect', msg);
                }
            } catch (e) {}
            res.writeHead(204); res.end();
        });
    } else if (url === '/chat' && req.method === 'POST') {
        readBody(req, res, 2048, (body) => {
            try {
                const m = JSON.parse(body);
                const text = String(m.text || '').trim().slice(0, 80);
                const chatId = String(m.id || '').slice(0, 40);
                const nowMs = Date.now();
                if (text && nowMs - (chatLastAt.get(chatId) || 0) >= 400) {
                    chatLastAt.set(chatId, nowMs);
                    const msg = { id: chatId, name: String(m.name || '플레이어').slice(0, 16), text };
                    sendToClients(`event: chat\ndata: ${JSON.stringify(msg)}\n\n`);
                }
            } catch (e) {}
            res.writeHead(204); res.end();
        });
    } else if (url === '/account' && req.method === 'POST') {
        readBody(req, res, 2097152, async (body) => {
            let out = { ok: false, msg: '잘못된 요청이에요.' };
            try {
                const m = JSON.parse(body || '{}');
                const id = String(m.id || '').trim().slice(0, 32);
                const pw = String(m.pw || '').slice(0, 64);
                if (id && pw) {
                    let acc = accounts.get(id) || await dbGet('account:' + id);
                    const validData = Array.isArray(m.data) && m.data.length <= 3 ? m.data : null;
                    if (m.action === 'login') {
                        if (!acc) { acc = { pwHash: hashPw(pw), data: validData }; accounts.set(id, acc); await dbSet('account:' + id, acc); out = { ok: true, data: null }; }
                        else if (!checkPw(acc, pw)) out = { ok: false, msg: '비밀번호가 달라요.' };
                        else { if (!acc.pwHash) { acc.pwHash = hashPw(pw); delete acc.pw; accounts.set(id, acc); await dbSet('account:' + id, acc); } out = { ok: true, data: acc.data }; }
                    } else if (m.action === 'save') {
                        if (acc && checkPw(acc, pw) && validData) { acc.data = validData; if (!acc.pwHash) { acc.pwHash = hashPw(pw); delete acc.pw; } accounts.set(id, acc); await dbSet('account:' + id, acc); out = { ok: true }; }
                        else out = { ok: false, msg: '계정을 확인하지 못했어요.' };
                    }
                }
            } catch (e) {}
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify(out));
        });
    } else if (url === '/farm' && req.method === 'GET') {
        farmReady.then(() => {
            farmClean();
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ plots: farmPlots }));
        });
    } else if (url === '/farm' && req.method === 'POST') {
        readBody(req, res, 2048, async (body) => {
            await farmReady;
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
            if (out.ok) persistFarm();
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
        const evId = new URLSearchParams(req.url.split('?')[1] || '').get('id');
        if (evId) { if (!clientsById.has(evId)) clientsById.set(evId, new Set()); clientsById.get(evId).add(res);
            const party = parties.get(playerParty.get(evId)); if (party) sendToPlayer(evId, 'party', partyStateOf(party)); }
        const cleanup = () => { clients.delete(res); if (evId && clientsById.has(evId)) { clientsById.get(evId).delete(res); if (!clientsById.get(evId).size) clientsById.delete(evId); } };
        req.on('close', cleanup);
        res.on('error', cleanup);
    } else if ((req.method === 'GET' || req.method === 'HEAD') && /^\/[A-Za-z0-9_.-]+\.(js|webp|png|jpg|mp3)$/.test(url) && url !== '/server.js') {
        // 그림·음악 팩 파일(pack1.js 등) 정적 서빙 - index.html과 같은 폴더의 파일만
        const filePath = path.join(__dirname, path.basename(url));
        fs.stat(filePath, (err, st) => {
            if (err || !st.isFile()) { res.writeHead(404); return res.end(); }
            const etag = '"' + st.size + '-' + Math.floor(st.mtimeMs) + '"';
            if (req.headers['if-none-match'] === etag) { res.writeHead(304, { ETag: etag, 'Cache-Control': 'no-cache' }); return res.end(); }
            const mime = { '.js': 'text/javascript; charset=utf-8', '.webp': 'image/webp', '.png': 'image/png', '.jpg': 'image/jpeg', '.mp3': 'audio/mpeg' }[path.extname(url)] || 'application/octet-stream';
            res.writeHead(200, { 'Content-Type': mime, 'Content-Length': st.size, ETag: etag, 'Cache-Control': 'no-cache' });
            if (req.method === 'HEAD') return res.end();
            fs.createReadStream(filePath).pipe(res);
        });
    } else {
        res.writeHead(404); res.end();
    }
});
server.listen(PORT, () => console.log(`더월드 멀티 서버 실행 중: http://localhost:${PORT}`));
