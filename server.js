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
const accountBackups = new Map(); // ACCOUNT_LINK_V1 id -> 덮기 전 캐릭터 슬롯 (DB에도 저장)
// 무료 데이터베이스(Upstash Redis) 연결: 환경변수 UPSTASH_REDIS_REST_URL / UPSTASH_REDIS_REST_TOKEN
const DB_URL = process.env.UPSTASH_REDIS_REST_URL || '';
const DB_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || '';

// ===== MONITOR_V1 서버 감시·오류 수집 =====
// /health 로 상태 확인, 클라이언트 오류는 POST /client-error 로 모아 최근 100개 보관.
// 오류 상세는 환경변수 ADMIN_TOKEN 을 정했을 때만 GET /errors (헤더 x-admin-token) 로 볼 수 있다.
// 환경변수 ALERT_WEBHOOK_URL 을 정하면 새 오류가 날 때 5분에 한 번 그 주소로 알림을 보낸다.
const SERVER_VERSION = '2027-01-02-03';
const monitor = { startedAt: Date.now(), requests: 0, http5xx: 0, clientErrors: 0,
                  serverErrors: 0, wsConnects: 0, recent: [], seen: new Map(), lastAlertAt: 0 };
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || '';
const ALERT_WEBHOOK_URL = process.env.ALERT_WEBHOOK_URL || '';
function recordError(kind, msg, extra) {
    try {
        msg = String(msg || '').slice(0, 300);
        if (!msg) return;
        const now = Date.now(), key = kind + '|' + msg;
        const prev = monitor.seen.get(key);
        if (prev && now - prev < 60000) return; // 같은 오류 1분 중복 제거
        monitor.seen.set(key, now);
        if (monitor.seen.size > 500) monitor.seen.delete(monitor.seen.keys().next().value);
        if (kind === 'client' || kind === 'rejection-client') monitor.clientErrors++;
        else monitor.serverErrors++;
        const entry = Object.assign({ t: new Date(now).toISOString(), kind, msg }, extra || {});
        monitor.recent.unshift(entry);
        if (monitor.recent.length > 100) monitor.recent.length = 100;
        console.error('[monitor]', kind, msg);
        if (ALERT_WEBHOOK_URL && now - monitor.lastAlertAt > 300000) {
            monitor.lastAlertAt = now;
            fetch(ALERT_WEBHOOK_URL, { method: 'POST', headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ text: '더월드 서버 오류 (' + kind + '): ' + msg }),
                signal: AbortSignal.timeout(5000) }).catch(() => {});
        }
    } catch (e) {}
}
process.on('unhandledRejection', (r) => recordError('rejection', r && r.message ? r.message : String(r),
    { stack: r && r.stack ? String(r.stack).slice(0, 800) : '' }));
process.on('uncaughtException', (e) => {
    recordError('uncaught', e && e.message ? e.message : String(e),
        { stack: e && e.stack ? String(e.stack).slice(0, 800) : '' });
    setTimeout(() => process.exit(1), 500); // Render가 자동으로 다시 띄운다
});
const clientErrRate = new Map(); // ip -> [timestamps]
function healthInfo() {
    let ws = 0;
    clients.forEach(c => { if (c.kind === 'ws') ws++; });
    const mem = process.memoryUsage();
    return { ok: true, version: SERVER_VERSION,
             startedAt: new Date(monitor.startedAt).toISOString(),
             uptimeSec: Math.floor((Date.now() - monitor.startedAt) / 1000),
             players: players.size, aiOnline: [...players.keys()].filter(k=>k.startsWith('ai_')).length, aiTotal: 50, connections: clients.size, ws,
             memoryMB: Math.round(mem.rss / 1048576), heapMB: Math.round(mem.heapUsed / 1048576),
             requests: monitor.requests, db: !!(DB_URL && DB_TOKEN),
             errors: { client: monitor.clientErrors, server: monitor.serverErrors, http5xx: monitor.http5xx },
             recentErrorCount: monitor.recent.length };
}
async function dbCmd(cmd) {
    if (!DB_URL || !DB_TOKEN) return null;
    try {
        const r = await fetch(DB_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + DB_TOKEN, 'Content-Type': 'application/json' }, body: JSON.stringify(cmd), signal: AbortSignal.timeout(5000) }); // SERVER_OPT_V1 DB 지연이 로그인을 무기한 막지 않게
        const j = await r.json();
        if (!r.ok || !('result' in j)) { recordError('db', 'HTTP ' + r.status); return undefined; }
        return j.result;
    } catch (e) { recordError('db', e && e.message ? e.message : String(e)); return undefined; }
}
async function dbGet(key) { const v = await dbCmd(['GET', key]); if (v === undefined) return undefined; try { return v ? JSON.parse(v) : null; } catch (e) { return undefined; } } // ACCOUNT_RECOVER_V1 undefined=DB 실패, null=없음
async function dbSet(key, val) { const v = await dbCmd(['SET', key, JSON.stringify(val)]); return v !== undefined; } // ACCOUNT_LINK_V1 저장 실패를 알 수 있게
// SERVER_OPT_V1 scrypt 동기 실행은 로그인 한 번에 이벤트 루프를 수십 ms 멈춰 전원의 게임 트래픽을 막는다 -> 비동기
const scryptAsync = require('util').promisify(crypto.scrypt);
async function hashPw(pw) { const salt = crypto.randomBytes(16).toString('hex'); const hash = (await scryptAsync(pw, salt, 64)).toString('hex'); return salt + ':' + hash; }
async function checkPw(acc, pw) {
    if (!acc) return false;
    if (acc.pwHash) { const [salt, hash] = String(acc.pwHash).split(':'); if (!salt || !hash) return false; const calc = await scryptAsync(pw, salt, 64); const orig = Buffer.from(hash, 'hex'); return orig.length === calc.length && crypto.timingSafeEqual(orig, calc); }
    return acc.pw === pw; // 구버전 평문 계정 (로그인 성공 시 해시로 교체)
}
function readBody(req, res, limit, cb) {
    // SERVER_OPT_V1 문자열 이어붙이기(청크마다 복사) 대신 버퍼 모으기, 상한 넘으면 저장 중단(메모리 보호)
    const chunks = []; let size = 0, tooBig = false;
    req.on('data', c => { size += c.length; if (size > limit) { tooBig = true; chunks.length = 0; } else if (!tooBig) chunks.push(c); });
    req.on('end', () => {
        if (tooBig) { res.writeHead(413, { 'Content-Type': 'application/json' }); return res.end(JSON.stringify({ ok: false, msg: '요청이 너무 커요.' })); }
        cb(Buffer.concat(chunks).toString('utf8'));
    });
    req.on('error', () => { try { res.writeHead(400); res.end(); } catch (e) {} });
}
// ===== WEBSOCKET_V1 실시간 통신은 WebSocket, 옛 클라이언트용 SSE(/events)도 유지 =====
// 연결(conn)은 {kind:'ws'|'sse', id, raw} 형태다. 프레임은 한 번만 직렬화해
// SSE 문자열과 WebSocket 문자열을 함께 들고 다닌다(SERVER_OPT_V1 직렬화 재사용 유지).
function makeFrame(event, obj) {
    const json = JSON.stringify(obj);
    return { sse: event ? `event: ${event}\ndata: ${json}\n\n` : `data: ${json}\n\n`,
             ws: `{"t":${JSON.stringify(event || 'players')},"d":${json}}` };
}
function makeFrameJson(event, json) { // 이미 직렬화된 조각(플레이어 목록)용
    return { sse: `data: ${json}\n\n`, ws: `{"t":${JSON.stringify(event || 'players')},"d":${json}}` };
}
const WS_PING_FRAME = { sse: ': ping\n\n', wsPing: true };
// SERVER_OPT_V1 droppable 프레임(플레이어 목록·몬스터 동기화)은 느린 클라이언트에서 건너뛰어
// 다음 프레임이 최신 상태를 대신한다. 채팅·파티·교환 같은 필수 프레임은 버리지 않되,
// 버퍼가 4MB 넘게 쌓인 연결은 끊어(클라이언트가 자동 재연결) 서버 메모리를 지킨다.
function writeFrame(conn, frame, droppable) {
    try {
        const raw = conn.raw;
        if (raw.writableLength > (droppable ? 262144 : 4194304)) {
            if (droppable) return;
            dropConn(conn);
            return;
        }
        if (conn.kind === 'ws') raw.write(frame.wsPing ? wsEncodeFrame(9, Buffer.alloc(0)) : wsEncodeFrame(1, Buffer.from(frame.ws, 'utf8')));
        else raw.write(frame.sse);
    } catch (e) { dropConn(conn); }
}
function unregisterConn(conn) {
    clients.delete(conn);
    if (conn.id && clientsById.has(conn.id)) {
        clientsById.get(conn.id).delete(conn);
        if (!clientsById.get(conn.id).size) clientsById.delete(conn.id);
    }
}
function dropConn(conn) {
    unregisterConn(conn);
    try { conn.raw.destroy(); } catch (e) {}
}
function registerConn(conn) {
    clients.add(conn);
    if (conn.id) {
        if (!clientsById.has(conn.id)) clientsById.set(conn.id, new Set());
        clientsById.get(conn.id).add(conn);
        const party = parties.get(playerParty.get(conn.id));
        if (party) sendToPlayer(conn.id, 'party', partyStateOf(party));
        try { sendToPlayer(conn.id, 'partyRecruits', recruitList()); } catch (e) {} // PARTY_RECRUIT_V1
    }
}
function sendToClients(frame, droppable) {
    for (const conn of clients) writeFrame(conn, frame, droppable);
}
// --- WebSocket 프레임 코덱 (의존성 없음, RFC 6455) ---
function wsEncodeFrame(opcode, payload) {
    const len = payload.length;
    let head;
    if (len < 126) { head = Buffer.alloc(2); head[1] = len; }
    else if (len < 65536) { head = Buffer.alloc(4); head[1] = 126; head.writeUInt16BE(len, 2); }
    else { head = Buffer.alloc(10); head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
    head[0] = 0x80 | opcode;
    return Buffer.concat([head, payload]);
}
const WS_MAX_PAYLOAD = 1048576; // 월드 씨앗(262144)보다 넉넉하게, 그 이상은 끊는다
function wsHandleData(conn, chunk) {
    conn.buf = conn.buf.length ? Buffer.concat([conn.buf, chunk]) : chunk;
    for (;;) {
        const buf = conn.buf;
        if (buf.length < 2) return;
        const fin = !!(buf[0] & 0x80), opcode = buf[0] & 0x0f;
        const masked = !!(buf[1] & 0x80);
        let len = buf[1] & 0x7f, off = 2;
        if (len === 126) { if (buf.length < off + 2) return; len = buf.readUInt16BE(off); off += 2; }
        else if (len === 127) {
            if (buf.length < off + 8) return;
            const big = buf.readBigUInt64BE(off); off += 8;
            if (big > BigInt(WS_MAX_PAYLOAD)) { dropConn(conn); return; }
            len = Number(big);
        }
        if (len > WS_MAX_PAYLOAD) { dropConn(conn); return; }
        let mask = null;
        if (masked) { if (buf.length < off + 4) return; mask = buf.slice(off, off + 4); off += 4; }
        if (buf.length < off + len) return;
        let payload = buf.slice(off, off + len);
        conn.buf = buf.slice(off + len);
        if (mask) { payload = Buffer.from(payload); for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3]; }
        if (opcode === 8) { // close
            try { conn.raw.write(wsEncodeFrame(8, Buffer.alloc(0))); } catch (e) {}
            dropConn(conn); try { conn.raw.end(); } catch (e) {}
            return;
        } else if (opcode === 9) { // ping -> pong
            try { conn.raw.write(wsEncodeFrame(10, payload)); } catch (e) { dropConn(conn); return; }
        } else if (opcode === 10) { conn.alive = true; }
        else if (opcode === 1 || opcode === 0) { // text / continuation
            conn.frags.push(payload);
            if (fin) {
                const text = Buffer.concat(conn.frags).toString('utf8');
                conn.frags = [];
                wsHandleMessage(conn, text);
                if (!clients.has(conn)) return;
            }
        }
        // binary(2)는 쓰지 않는다: 무시
    }
}
// 농장: 공유 맵 1개, 텃밭 20개 선착순 대여
const FARM_CROP_GROW = { carrot:10, tomato:20, corn:30, pumpkin:50, strawberry:80, watermelon:120, wheat:10, potato:20, cabbage:40, garlic:60, grape:100, peach:150 }; // CROP_TIME_X10_V1 // LEARN15_V1 작물 12종
let farmPlots = Array.from({ length: 20 }, () => null);
let farmReady = (async () => {
    const savedFarm = await dbGet('farm:plots');
    if (Array.isArray(savedFarm) && savedFarm.length === 20) farmPlots = savedFarm;
    const savedNames = await dbGet('names:taken');
    if (savedNames && typeof savedNames === 'object') for (const [k, v] of Object.entries(savedNames)) takenNames.set(k, v);
})();
// SERVER_OPT_V1 연속 변경 시 DB 쓰기를 1.5초로 합친다 (메모리 상태가 기준이라 선착순 판정은 그대로)
const _persistTimers = {};
function persistSoon(key, make) {
    if (_persistTimers[key]) return;
    _persistTimers[key] = setTimeout(() => { delete _persistTimers[key]; dbSet(key, make()); }, 1500);
}
function persistFarm() { persistSoon('farm:plots', () => farmPlots); }
function persistNames() { persistSoon('names:taken', () => Object.fromEntries(takenNames)); }
function farmClean() { const now = Date.now(); for (let i = 0; i < farmPlots.length; i++) if (farmPlots[i] && farmPlots[i].rentUntil < now) farmPlots[i] = null; }
function rollCropGrade() { const w = [40,28,16,9,4.5,2,0.5]; let r = Math.random() * 100; for (let i = 0; i < 7; i++) { r -= w[i]; if (r <= 0) return i; } return 0; }


// ===== PARTY_V1 파티 =====
const parties = new Map();       // partyId -> {id, leader, members:Set}
const playerParty = new Map();   // playerId -> partyId
const partyInvites = new Map();  // targetId -> {fromId, fromName, partyId, expires}
const partyRecruits = new Map(); // PARTY_RECRUIT_V1 partyId -> {partyId,leaderId,leaderName,title,stage,level,job,ai,expires}
const partyApplies = new Map();  // PARTY_RECRUIT_V1 applicantId -> {partyId,fromId,fromName,job,level,stage,ai,expires}
function recruitList() {
    const now = Date.now(), out = [];
    for (const [pid, r] of partyRecruits) {
        const party = parties.get(pid);
        if (!party || party.leader !== r.leaderId || party.members.size >= 4 || r.expires < now || !players.has(r.leaderId)) { partyRecruits.delete(pid); continue; }
        out.push({ ...r, members: party.members.size });
    }
    return out;
}
function broadcastRecruits() { sendToClients(makeFrame('partyRecruits', recruitList())); }
function closeRecruit(partyId) { if (partyRecruits.delete(partyId)) broadcastRecruits(); }
const clientsById = new Map();   // playerId -> Set(conn) // WEBSOCKET_V1
let partySeq = 0;
function sendFrameToPlayer(id, frame, droppable) {
    const set = clientsById.get(id); if (!set) return;
    for (const conn of set) writeFrame(conn, frame, droppable);
}
function sendToPlayer(id, event, obj) {
    sendFrameToPlayer(id, makeFrame(event, obj));
}
function markListDirty(id) { const p = players.get(id); if (p) p._dirty = true; listDirty = true; } // SERVER_OPT_V1
function partyStateOf(party) {
    if (!party) return { partyId: null, leader: null, members: [] };
    return { partyId: party.id, leader: party.leader, members: [...party.members].map(id => {
        const st = players.get(id) && players.get(id).state;
        return st ? { id, name: st.name, job: st.job, level: st.level, stage: st.stage, area: st.area,
                      hp: st.hp || 0, maxHp: st.maxHp || 0, mp: st.mp || 0, maxMp: st.maxMp || 0, online: true, ai: !!st.ai }
                  : { id, name: '플레이어', job: '', level: 1, stage: 1, area: 'world', hp: 0, maxHp: 0, mp: 0, maxMp: 0, online: false };
    }) };
}
function broadcastParty(party) {
    const frame = makeFrame('party', partyStateOf(party)); // SERVER_OPT_V1 멤버마다 다시 직렬화하지 않는다
    if (party._lastFrame === frame.sse) return; // SERVER_OPT_V1 바뀐 게 없으면 방송 생략
    party._lastFrame = frame.sse;
    for (const id of party.members) sendFrameToPlayer(id, frame);
}
function dissolveParty(party, msg) {
    for (const id of party.members) { markListDirty(id);
        playerParty.delete(id);
        sendToPlayer(id, 'party', { partyId: null, leader: null, members: [] });
        if (msg) sendToPlayer(id, 'partyMsg', { text: msg });
    }
    parties.delete(party.id);
    closeRecruit(party.id); // PARTY_RECRUIT_V1
}
function removeFromParty(playerId, msg) {
    const party = parties.get(playerParty.get(playerId));
    if (!party) return;
    party.members.delete(playerId); playerParty.delete(playerId); markListDirty(playerId);
    sendToPlayer(playerId, 'party', { partyId: null, leader: null, members: [] });
    if (party.members.size < 2) { dissolveParty(party, '파티원이 나가서 파티가 해산됐어요'); return; }
    if (party.leader === playerId) { party.leader = [...party.members][0]; closeRecruit(party.id); } // PARTY_RECRUIT_V1 파티장 바뀌면 모집 종료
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
const TRADE_TYPES = new Set(['equip', 'potion', 'material', 'crop', 'ticket', 'consumable']); // SERVER_OPT_V1 호출마다 배열 생성 방지
const TRADE_RARITIES = new Set(['worn', 'common', 'uncommon', 'rare', 'unique', 'epic', 'legend', 'legendary', 'ancient', 'myth', 'mythic']);
const TRADE_SLOTS = new Set(['weapon', 'helm', 'armor', 'gloves', 'boots', 'necklace', 'ring', 'bracelet']);
function sanitizeTradeItem(it) {
    if (!it || typeof it !== 'object') return null;
    if (!TRADE_TYPES.has(it.type) || !it.name) return null;
    const out = {
        id: String(it.id || 'item').slice(0, 48), name: String(it.name).slice(0, 48),
        type: it.type, category: String(it.category || '').slice(0, 20),
        rarity: TRADE_RARITIES.has(it.rarity) ? it.rarity : 'common',
        count: Math.max(1, tradeNum(it.count || 1, 999999)),
        price: tradeNum(it.price, 1e12), stage: Math.max(1, Math.min(30, tradeNum(it.stage || 1, 30)))
    };
    if (TRADE_SLOTS.has(it.slot)) out.slot = it.slot;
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



// ===== SERVER_AUTHORITY_V1 서버 권한 검증 =====
// 클라이언트는 입력·렌더링·예측만 맡고, 위치·공격 판정·아이템 획득·경험치는 서버가 검증한다.
const authByPlayer = new Map(); // id -> {x,y,stage,area,at,hitSeqs:Set,hitTimes:[],expClaims:Set}
function authState(id) {
    let a = authByPlayer.get(id);
    if (!a) { a = { x: null, y: null, stage: null, area: null, at: 0, hitSeqs: new Set(), hitTimes: [] }; authByPlayer.set(id, a); }
    return a;
}
const AREA_BOUNDS = {
    world:   { minX: -300, maxX: 2700, minY: -300, maxY: 3700 },
    dungeon: { minX: 3600, maxX: 5600, minY: 3800, maxY: 5800 },
    farm:    { minX: 7600, maxX: 9900, minY: 7600, maxY: 9500 }
};
function validatePosition(id, stage, area, x, y) {
    const b = AREA_BOUNDS[area] || AREA_BOUNDS.world;
    let cx = Math.max(b.minX, Math.min(b.maxX, +x || 0));
    let cy = Math.max(b.minY, Math.min(b.maxY, +y || 0));
    let corrected = (cx !== x || cy !== y);
    const a = authState(id), now = Date.now();
    if (a.x != null && a.stage === stage && a.area === area && now - a.at < 3000) {
        const dt = Math.max(0.05, (now - a.at) / 1000);
        const maxDist = 950 * dt + 320; // 이동+회피/돌진 여유
        const dx = cx - a.x, dy = cy - a.y, d = Math.hypot(dx, dy);
        if (d > maxDist) { cx = a.x + dx / d * maxDist; cy = a.y + dy / d * maxDist; corrected = true; }
    }
    a.x = cx; a.y = cy; a.stage = stage; a.area = area; a.at = now;
    return { x: Math.round(cx), y: Math.round(cy), corrected };
}
function validateHit(id, stage, mon, m, dmg) {
    const p = players.get(id);
    if (!p || p.state.stage !== stage || (p.state.area || 'world') !== 'world') return 'not-in-stage';
    const px = (m.px != null ? +m.px : p.state.x), py = (m.py != null ? +m.py : p.state.y);
    if (Math.hypot(px - mon.x, py - mon.y) > 980) return 'too-far';
    const a = authState(id), now = Date.now();
    if (m.seq != null) {
        const seq = Math.floor(+m.seq);
        if (a.hitSeqs.has(seq)) return 'duplicate-seq';
        a.hitSeqs.add(seq);
        if (a.hitSeqs.size > 400) a.hitSeqs = new Set([...a.hitSeqs].slice(-200));
    }
    { let w = 0; for (let i = 0; i < a.hitTimes.length; i++) if (now - a.hitTimes[i] < 1000) a.hitTimes[w++] = a.hitTimes[i]; a.hitTimes.length = w; } // SERVER_OPT_V1
    if (a.hitTimes.length >= 60) return 'rate-limit';
    a.hitTimes.push(now);
    const cap = m.kind === 'skill' ? (mon.boss ? mon.maxHp * 0.03 : mon.named || mon.elite ? mon.maxHp * 0.07 : mon.maxHp) : mon.maxHp; // MONSTER_HP_FIX_V1 스킬 상한(보스2.5%·네임드6%)만 검증, 기본공격 한 방은 허용
    if (dmg > Math.max(cap, 1)) return 'damage-cap';
    return null;
}
const ITEM_GRADES = ['common', 'uncommon', 'rare', 'epic', 'legendary', 'ancient', 'mythic'];
const ITEM_STACK_LIMITS = { equip: 1, potion: 999, material: 9999, crop: 9999, seed: 9999, consumable: 999, ticket: 99, title: 1, pet: 1, egg: 99 };
function validateItemDb(item) {
    if (!item) return null;
    const grade = ITEM_GRADES.includes(item.rarity) ? item.rarity : 'common';
    const stackLimit = ITEM_STACK_LIMITS[item.type] || 1;
    return { ...item, itemId: item.itemId || item.id, grade, rarity: grade,
        equipSlot: item.slot || null, stackLimit,
        baseStat: item.baseStat || { atk: item.atk || 0, def: item.def || 0, hp: item.hp || 0, mp: item.mp || 0 },
        randomOptions: item.randomOptions || item.specials || [],
        count: Math.max(1, Math.min(stackLimit, Math.floor(item.count) || 1)) };
}
function playerDistTo(id, x, y) {
    const p = players.get(id);
    if (!p) return Infinity;
    return Math.hypot(p.state.x - x, p.state.y - y);
}

// ===== MULTI_MERGE_V1 공유 월드 (같은 스테이지 = 같은 몬스터) =====
// 몬스터 정의(이름·최대체력·자리)는 처음 들어온 클라이언트가 씨앗으로 주고,
// 이후 체력·죽음·리스폰·드랍 소유권은 서버가 관리해 전원에게 방송한다.
// 이동 AI는 스테이지 호스트(가장 먼저 들어온 사람) 한 명이 돌리고 위치를 동기화한다.
const worlds = new Map(); // stage -> {monsters:Map, drops:Map, hostId, lastPlayerAt}
let dropSeq = 0;
// SERVER_OPT_V1 스테이지별 접속자 인덱스: 타격/동기화/틱마다 전체 플레이어를 거르지 않는다
const stageMembers = new Map(); // stage -> Set(playerId) (world 지역만)
function stageIndexAdd(stage, id) { let set = stageMembers.get(stage); if (!set) { set = new Set(); stageMembers.set(stage, set); } set.add(id); }
function stageIndexRemove(stage, id) { const set = stageMembers.get(stage); if (set) { set.delete(id); if (!set.size) stageMembers.delete(stage); } }
function stagePlayers(stage) {
    const set = stageMembers.get(stage); if (!set) return [];
    const out = [];
    for (const id of set) { const p = players.get(id); if (p) out.push(p); }
    return out;
}
const DROPPABLE_EVENTS = new Set(['monsterSync']); // SERVER_OPT_V1 밀리면 건너뛰어도 다음 동기화가 덮는다
function sendToStage(stage, event, obj, exceptId) {
    const set = stageMembers.get(stage); if (!set || !set.size) return;
    const frame = makeFrame(event, obj); // SERVER_OPT_V1 수신자마다 다시 직렬화하지 않는다
    const droppable = DROPPABLE_EVENTS.has(event);
    for (const id of set) {
        if (exceptId && id === exceptId) continue;
        sendFrameToPlayer(id, frame, droppable);
    }
}
function ensureWorldHost(stage, world, preferId) {
    const set = stageMembers.get(stage);
    const here = set ? [...set] : [];
    if (world.hostId && set && set.has(world.hostId)) return world.hostId;
    const humansHere = here.filter(x => !x.startsWith('ai_')); const next = (preferId && !preferId.startsWith('ai_') && set && set.has(preferId)) ? preferId : (humansHere[0] || preferId || null);
    if (next !== world.hostId) {
        world.hostId = next;
        if (next) sendToStage(stage, 'worldHost', { stage, hostId: next });
    }
    return world.hostId;
}
function worldSnapshot(stage, world) {
    return { stage, hostId: world.hostId,
        monsters: [...world.monsters.values()].map(m => ({ id: m.id, x: Math.round(m.x), y: Math.round(m.y),
            sx: Math.round(m.sx), sy: Math.round(m.sy), hp: m.hp, maxHp: m.maxHp, dead: !!m.dead,
            name: m.name, elite: !!m.elite, named: !!m.named, boss: !!m.boss, speciesIdx: m.speciesIdx, zone: m.zone, size: m.size, atk: m.atk || 0, def: m.def || 0, exp: m.exp || 0 })),
        drops: [...world.drops.values()].map(d => ({ dropId: d.dropId, x: d.x, y: d.y, category: d.category,
            rarity: d.rarity, rarityLabel: d.rarityLabel, color: d.color, beam: d.beam, item: d.item,
            ownerId: d.ownerId, partyId: d.partyId, freeAt: d.freeAt })) };
}
// MONSTER_HP_FIX_V1 클라이언트 balanceMonsterStats/balanceBossStats와 같은 공식으로 최대체력을 검증한다.
// 옛 클라이언트나 잘못된 씨앗이 준 최대체력을 그대로 물려받지 않게 한다.
function expectedMonsterHp(stage, m) {
    const st = Math.max(1, Math.min(30, Math.floor(+stage) || 1));
    const g = Math.pow(2, st - 1);
    if (m.boss || Math.floor(+m.id) === 0) {
        const ex = Math.max(0, st - 5);
        return Math.round(24000 * g * (1 + Math.min(0.7, (st - 1) * 0.14)) * (1 + Math.min(0.42, ex * 0.035)) * (1 + Math.min(2.4, Math.max(0, st - 1) * 0.09)));
    }
    const zoneHp = { EAST: 0.72, SOUTH: 1, WEST: 1.45, NORTH: 2 }[m.zone] || 1;
    const late = Math.max(0, st - 7);
    let hp = Math.round(170 * (1.6 + Math.min(2.35, (st - 1) * 0.42)) * (1 + late * 0.008) * zoneHp * g);
    if (m.named || m.elite) hp = Math.round(hp * 6);
    return hp;
}
function normalizeMonsterHp(stage, mon) {
    if (!mon) return mon;
    const expected = expectedMonsterHp(stage, mon);
    if (expected > 0 && Math.round(mon.maxHp) !== expected) {
        const ratio = mon.maxHp > 0 ? Math.max(0, Math.min(1, mon.hp / mon.maxHp)) : 1;
        mon.maxHp = expected;
        mon.hp = mon.dead || mon.hp <= 0 ? 0 : Math.max(1, Math.round(expected * ratio));
        mon.ver = (mon.ver || 0) + 1;
    }
    if (!isFinite(mon.maxHp) || mon.maxHp < 1) mon.maxHp = expected || 1;
    if (!isFinite(mon.hp)) mon.hp = mon.maxHp;
    mon.hp = Math.max(0, Math.min(mon.maxHp, mon.hp));
    return mon;
}
function sanitizeMonsterSeed(m, stage) {
    if (!m || typeof m !== 'object') return null;
    const id = Math.floor(+m.id);
    if (!isFinite(id) || id < 0 || id > 100000000) return null; // NAMED_V1 네임드 id 허용
    const num = (v, cap) => Math.max(-2000, Math.min(cap, +v || 0));
    const zone = ['NORTH', 'EAST', 'SOUTH', 'WEST'].includes(m.zone) ? m.zone : 'EAST';
    const maxHp = expectedMonsterHp(stage, { ...m, id, zone });
    const hpRatio = (+m.maxHp > 0 && m.hp != null) ? Math.max(0, Math.min(1, +m.hp / +m.maxHp)) : 1;
    return { id, x: num(m.x, 12000), y: num(m.y, 12000), sx: num(m.sx, 12000), sy: num(m.sy, 12000),
        hp: hpRatio <= 0 ? 0 : Math.max(1, Math.round(maxHp * hpRatio)), maxHp,
        name: String(m.name || '몬스터').slice(0, 48), elite: !!m.elite, named: !!m.named, boss: !!m.boss,
        atk: Math.max(0, Math.min(1e15, +m.atk || 0)), def: Math.max(0, Math.min(1e15, +m.def || 0)), exp: Math.max(0, Math.min(1e15, +m.exp || 0)),
        speciesIdx: Math.max(0, Math.min(200, Math.floor(+m.speciesIdx) || 0)),
        zone,
        size: Math.max(0.3, Math.min(4, +m.size || 1)),
        dead: false, respawnAt: 0, killerId: null, deathVer: 0, ver: 0 };
}
function worldTick() {
    const now = Date.now();
    for (const [stage, world] of worlds) { // SERVER_OPT_V1 삭제는 순회 중 Map 삭제가 안전하다
        const here = stagePlayers(stage);
        if (here.length) world.lastPlayerAt = now;
        else if (now - (world.lastPlayerAt || 0) > 60000) { worlds.delete(stage); continue; }
        if (here.length) ensureWorldHost(stage, world);
        for (const m of world.monsters.values()) {
            // BOSS_REGEN_V1 보스방에 아무도 없으면 1초마다 최대체력 1% 회복
            if (m.boss && !m.dead && m.hp > 0 && m.hp < m.maxHp && now - (m._regenAt || 0) >= 1000) {
                const anyoneIn = here.some(pl => Math.hypot(pl.state.x - m.sx, pl.state.y - m.sy) < 375);
                if (!anyoneIn) { m.hp = Math.min(m.maxHp, m.hp + Math.max(1, Math.round(m.maxHp * 0.01))); m._regenAt = now; m.ver++; }
            }
            if (m.named && m.dead && m.respawnAt && now >= m.respawnAt) { world.monsters.delete(m.id); continue; } // NAMED_V1
            if (m.dead && m.respawnAt && now >= m.respawnAt) {
                m.dead = false; m.hp = m.maxHp; m.x = m.sx; m.y = m.sy; m.killerId = null; m.respawnAt = 0; m.ver++;
                sendToStage(stage, 'monsterRespawn', { stage, monsterId: m.id, x: Math.round(m.x), y: Math.round(m.y), hp: m.hp, maxHp: m.maxHp });
            }
        }
        for (const [did, d] of world.drops) if (now > d.expiresAt) {
            world.drops.delete(did);
            sendToStage(stage, 'lootTaken', { stage, dropId: did, byId: null });
        }
    }
}

let broadcastTick = 0;
let listDirty = true;       // SERVER_OPT_V1 플레이어 목록이 바뀐 적 있는가
let lastListAt = 0;         // SERVER_OPT_V1 마지막 목록 방송 시각
function playerFragment(p) {
    // SERVER_OPT_V1 클라이언트가 목록에서 실제로 쓰는 필드만 보낸다
    // (dir/running/attacking/mp/maxMp는 원격 표시·파티/교환 목록 어디에서도 안 쓴다. 파티 HUD의 mp는 party 이벤트로 간다)
    const st = p.state;
    return JSON.stringify({ id: st.id, name: st.name, job: st.job, level: st.level, stage: st.stage,
        area: st.area, x: st.x, y: st.y, dir16: st.dir16, moving: st.moving,
        hp: st.hp, maxHp: st.maxHp, buffs: st.buffs, ai: !!st.ai, partyId: playerParty.get(st.id) || null });
}
function broadcast() {
    const now = Date.now();
    for (const [id, p] of players) if (now - p.lastSeen > 5000) { players.delete(id); if ((p.state.area || 'world') === 'world') stageIndexRemove(p.state.stage, id); authByPlayer.delete(id); listDirty = true; if (playerParty.has(id)) removeFromParty(id, '파티원이 접속을 종료했어요'); const _ts = tradeSessions.get(tradeByPlayer.get(id)); if (_ts) cancelTradeSession(_ts, '상대 접속이 끊겨 교환이 취소됐어요. 올린 아이템은 돌려받았어요', id); } // TRADE_V1
    for (const [tid, inv] of partyInvites) if (inv.expires < now) { partyInvites.delete(tid); const p0 = parties.get(inv.partyId); if (p0 && p0.members.size < 2) dissolveParty(p0); }
    { const before = partyRecruits.size; recruitList(); if (partyRecruits.size !== before) broadcastRecruits(); } // PARTY_RECRUIT_V1 만료 모집 정리
    for (const [aid, ap] of partyApplies) if (ap.expires < now) partyApplies.delete(aid);
    for (const [tid, inv] of tradeInvites) if (inv.expires < now) tradeInvites.delete(tid); // TRADE_V1
    for (const s of tradeSessions.values()) if (now - s.lastAt > 600000) cancelTradeSession(s, '교환이 오래 멈춰 취소됐어요. 올린 아이템은 돌려받았어요'); // TRADE_V1
    worldTick(); // MULTI_MERGE_V1
    try { aiTick(now); } catch (e) { recordError('ai', e && e.message ? e.message : String(e)); }
    // SERVER_OPT_V1 목록 방송은 전원에게 전원을 보내는 O(N^2) 송출이라:
    //  - 아무도 안 움직였으면 생략(최소 1초에 한 번은 보냄)
    //  - 접속자가 많으면 간격을 늘린다(클라이언트가 위치를 부드럽게 보간한다)
    //    40명 이하 120ms(기존과 동일) / 그 이상 240ms
    const n = players.size;
    // SMOOTH_MOVE_V1 AI 44명이 상시 접속이라 전체 인원으로 재면 항상 240ms가 돼 움직임이 끊겼다.
    // 방송 간격은 사람 수 기준으로 정한다 (AI 위치도 120ms마다 온다).
    let humans = 0; for (const id of players.keys()) if (!id.startsWith('ai_')) humans++;
    const interval = humans <= 20 ? 120 : 240;
    if (clients.size && (listDirty || now - lastListAt >= 1000) && now - lastListAt >= interval) {
        const parts = [];
        for (const p of players.values()) {
            if (p._dirty || !p._frag) { p._frag = playerFragment(p); p._dirty = false; }
            parts.push(p._frag);
        }
        sendToClients(makeFrameJson('players', '[' + parts.join(',') + ']'), true); // WEBSOCKET_V1
        listDirty = false; lastListAt = now;
    }
    if (++broadcastTick % 4 === 0) for (const party of parties.values()) broadcastParty(party);
    if (broadcastTick % 250 === 0) for (const [cid, at] of chatLastAt) if (now - at > 60000) chatLastAt.delete(cid); // SERVER_OPT_V1 채팅 기록 정리
}
setInterval(broadcast, 120);
setInterval(() => { // WEBSOCKET_V1 25초마다 ping, pong 없는 WebSocket 연결은 끊는다
    for (const conn of [...clients]) {
        if (conn.kind === 'ws') {
            if (!conn.alive) { dropConn(conn); continue; }
            conn.alive = false;
        }
        writeFrame(conn, WS_PING_FRAME);
    }
}, 25000);
const chatLastAt = new Map();

const DIR_SET = new Set(['up', 'down', 'left', 'right']); // SERVER_OPT_V1 요청마다 배열 생성 방지
const DIR16_SET = new Set(['down','down-right-soft','down-right','right-down','right','right-up','up-right','up-right-soft','up','up-left-soft','up-left','left-up','left','left-down','down-left','down-left-soft']);
const AREA_SET = new Set(['world', 'dungeon', 'farm']);
const SKILL_SHAPE_SET = new Set(['circle','cone','line','ring','cross','target','multi']);

// ===== WEBSOCKET_V1 실시간 핸들러 (HTTP POST와 WebSocket RPC가 같은 코드를 쓴다) =====
// 계정(/account, 비밀번호 포함)·이름·농장은 빈도가 낮아 기존 HTTP를 유지한다.
function handleState(s) {
    let authOut = { ok: true }; // WEBSOCKET_V1 위치 보정 응답이 실제로 나가게 범위 수정
    try {
            if (s && typeof s.id === 'string') {
            const _id = s.id.slice(0, 40);
            const _stage = Math.max(1, Math.min(30, +s.stage || 1));
            const _area = AREA_SET.has(s.area) ? s.area : 'world';
            const _v = validatePosition(_id, _stage, _area, +s.x || 0, +s.y || 0); // SERVER_AUTHORITY_V1
            authOut = { ok: true, x: _v.x, y: _v.y, corrected: _v.corrected };
            // SERVER_OPT_V1 플레이어 객체를 재사용하고, 목록에 보이는 값이 바뀔 때만 방송 대상으로 표시
            let pl = players.get(_id);
            if (!pl) { pl = { lastSeen: 0, state: { id: _id }, _frag: null, _dirty: true }; players.set(_id, pl); listDirty = true; }
            const st = pl.state;
            const nv = {
                name: String(s.name || '플레이어').slice(0, 16),
                job: String(s.job || '노비스').slice(0, 12),
                level: Math.max(1, Math.min(9999, +s.level || 1)), // ERROR_CHECK2: 만렙 9999와 일치
                stage: _stage, area: _area,
                x: Math.max(-1000, Math.min(11000, _v.x)), y: Math.max(-1000, Math.min(11000, _v.y)),
                dir: DIR_SET.has(s.dir) ? s.dir : 'down',
                dir16: DIR16_SET.has(s.dir16) ? s.dir16 : (DIR_SET.has(s.dir) ? s.dir : 'down'),
                moving: !!s.moving, running: !!s.running, attacking: !!s.attacking,
                hp: Math.max(0, Math.min(1e12, +s.hp || 0)), maxHp: Math.max(0, Math.min(1e12, +s.maxHp || 0)),
                mp: Math.max(0, Math.min(1e12, +s.mp || 0)), maxMp: Math.max(0, Math.min(1e12, +s.maxMp || 0)),
                buffs: Array.isArray(s.buffs) ? s.buffs.slice(0, 8).map(b => String(b).slice(0, 24)) : [] /*HEAD_BUFF_ICON_V1 머리 위 버프 아이콘*/
            };
            const buffKey = nv.buffs.join(',');
            if (st.name !== nv.name || st.job !== nv.job || st.level !== nv.level || st.stage !== nv.stage ||
                st.area !== nv.area || st.x !== nv.x || st.y !== nv.y || st.dir16 !== nv.dir16 ||
                st.moving !== nv.moving || st.hp !== nv.hp || st.maxHp !== nv.maxHp || st._buffKey !== buffKey) {
                pl._dirty = true; listDirty = true;
            }
            if (st.stage !== nv.stage || st.area !== nv.area) { // SERVER_OPT_V1 스테이지 인덱스 이동
                if (st.stage != null && (st.area || 'world') === 'world') stageIndexRemove(st.stage, _id);
                if (nv.area === 'world') stageIndexAdd(nv.stage, _id);
            }
            Object.assign(st, nv); st._buffKey = buffKey;
            pl.lastSeen = Date.now();
        }
    } catch (e) {}
    return authOut;
}
function handleParty(m) {
    let out = { ok: false, msg: '잘못된 요청이에요' };
    try {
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
                    if (!party) { party = { id: 'party' + (++partySeq), leader: id, members: new Set([id]) }; parties.set(party.id, party); playerParty.set(id, party.id); markListDirty(id); }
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
                party.members.add(id); playerParty.set(id, party.id); markListDirty(id);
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
        } else if (id && m.action === 'recruit') { // PARTY_RECRUIT_V1 파티 모집 글 올리기
            let party = parties.get(playerParty.get(id));
            if (party && party.leader !== id) out = { ok: false, msg: '파티장만 모집할 수 있어요' };
            else if (party && party.members.size >= 4) out = { ok: false, msg: '파티가 가득 찼어요' };
            else {
                if (!party) { party = { id: 'party' + (++partySeq), leader: id, members: new Set([id]) }; parties.set(party.id, party); playerParty.set(id, party.id); markListDirty(id); }
                const st = players.get(id) && players.get(id).state;
                partyRecruits.set(party.id, { partyId: party.id, leaderId: id, leaderName: name,
                    title: String(m.title || '같이 사냥해요').slice(0, 30),
                    stage: st ? st.stage : 1, level: st ? st.level : 1, job: st ? st.job : '',
                    ai: id.startsWith('ai_'), expires: Date.now() + 600000 });
                broadcastParty(party); broadcastRecruits();
                out = { ok: true, msg: '파티 모집을 올렸어요', recruits: recruitList() };
            }
        } else if (id && m.action === 'recruitCancel') {
            const party = parties.get(playerParty.get(id));
            if (party && party.leader === id) closeRecruit(party.id);
            out = { ok: true, msg: '모집을 내렸어요', recruits: recruitList() };
        } else if (id && m.action === 'recruitList') {
            out = { ok: true, recruits: recruitList() };
        } else if (id && m.action === 'apply') { // PARTY_RECRUIT_V1 모집에 지원
            const r = partyRecruits.get(String(m.partyId || ''));
            const party = r && parties.get(r.partyId);
            if (!r || !party || r.expires < Date.now()) out = { ok: false, msg: '모집이 끝났어요' };
            else if (playerParty.has(id)) out = { ok: false, msg: '이미 파티 중이에요' };
            else if (party.members.size >= 4) out = { ok: false, msg: '파티가 가득 찼어요' };
            else if (r.leaderId.startsWith('ai_')) { // AI 파티장은 바로 수락
                party.members.add(id); playerParty.set(id, party.id); markListDirty(id);
                broadcastParty(party); broadcastRecruits();
                sendToPlayer(id, 'partyMsg', { text: r.leaderName + '님이 지원을 수락했어요' });
                out = { ok: true, msg: '파티에 들어갔어요' };
            } else {
                const st = players.get(id) && players.get(id).state;
                const ap = { partyId: party.id, fromId: id, fromName: name, job: st ? st.job : '',
                    level: st ? st.level : 1, stage: st ? st.stage : 1, ai: id.startsWith('ai_'), expires: Date.now() + 60000 };
                partyApplies.set(id, ap);
                sendToPlayer(r.leaderId, 'partyApply', ap);
                out = { ok: true, msg: '지원했어요. 파티장 수락을 기다려주세요' };
            }
        } else if (id && (m.action === 'acceptApply' || m.action === 'declineApply') && targetId) {
            const party = parties.get(playerParty.get(id));
            const ap = partyApplies.get(targetId);
            if (!party || party.leader !== id) out = { ok: false, msg: '파티장만 수락할 수 있어요' };
            else if (!ap || ap.partyId !== party.id || ap.expires < Date.now()) out = { ok: false, msg: '지원이 만료됐어요' };
            else if (m.action === 'declineApply') {
                partyApplies.delete(targetId);
                sendToPlayer(targetId, 'partyMsg', { text: '지원이 거절됐어요' });
                out = { ok: true };
            } else if (playerParty.has(targetId)) { partyApplies.delete(targetId); out = { ok: false, msg: '상대는 이미 파티 중이에요' }; }
            else if (party.members.size >= 4) out = { ok: false, msg: '파티가 가득 찼어요' };
            else {
                partyApplies.delete(targetId);
                party.members.add(targetId); playerParty.set(targetId, party.id); markListDirty(targetId);
                broadcastParty(party); broadcastRecruits();
                sendToPlayer(targetId, 'partyMsg', { text: '지원이 수락돼 파티에 들어갔어요' });
                for (const mid of party.members) if (mid !== targetId) sendToPlayer(mid, 'partyMsg', { text: ap.fromName + '님이 파티에 들어왔어요' });
                out = { ok: true, msg: ap.fromName + '님을 받았어요' };
            }
        }
    } catch (e) {}
    return out;
}
function handleTrade(m) {
    let out = { ok: false, msg: '잘못된 요청이에요' };
    try {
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
    return out;
}
function handleWorld(m) {
    let out = { ok: false };
    try {
            const id = String(m.id || '').slice(0, 40);
        const stage = Math.max(1, Math.min(30, Math.floor(+m.stage) || 1));
        if (id && m.action === 'seed') {
            let world = worlds.get(stage);
            if (!world) {
                world = { monsters: new Map(), drops: new Map(), hostId: null, lastPlayerAt: Date.now() };
                for (const raw of (Array.isArray(m.monsters) ? m.monsters.slice(0, 130) : [])) {
                    const mon = sanitizeMonsterSeed(raw, stage);
                    if (mon) world.monsters.set(mon.id, mon);
                }
                worlds.set(stage, world);
            }
            for (const mon of world.monsters.values()) normalizeMonsterHp(stage, mon); // MONSTER_HP_FIX_V1
            ensureWorldHost(stage, world, id);
            out = { ok: true, snapshot: worldSnapshot(stage, world) };
        } else if (id && worlds.has(stage)) {
            const world = worlds.get(stage);
            ensureWorldHost(stage, world, id);
            if (m.action === 'named') { // NAMED_V1 일반 처치 2% 네임드 등록, 같은 id는 한 번만
                const mon = sanitizeMonsterSeed(m.monster, stage);
                if (mon && mon.named && !world.monsters.has(mon.id)) {
                    world.monsters.set(mon.id, mon);
                    sendToStage(stage, 'namedSpawn', { stage, monster: { id: mon.id, x: Math.round(mon.x), y: Math.round(mon.y),
                        hp: mon.hp, maxHp: mon.maxHp, name: mon.name, elite: true, named: true, speciesIdx: mon.speciesIdx,
                        zone: mon.zone, size: mon.size, atk: mon.atk, def: mon.def, exp: mon.exp } }, id);
                    out = { ok: true };
                } else out = { ok: false, msg: 'dup-or-bad' };
            } else if (m.action === 'hit') {
                const mon = normalizeMonsterHp(stage, world.monsters.get(Math.floor(+m.monsterId))); // MONSTER_HP_FIX_V1
                const dmg = Math.max(0, Math.min(1e15, Math.round(+m.dmg) || 0));
                const _hitErr = (mon && dmg > 0 && !mon.dead) ? validateHit(id, stage, mon, m, dmg) : null; // SERVER_AUTHORITY_V1
                if (_hitErr) out = { ok: false, reason: _hitErr, hp: mon.hp, dead: !!mon.dead };
                else if (mon && dmg > 0 && !mon.dead) {
                    mon.hp = Math.max(0, mon.hp - dmg); mon.ver++;
                    let died = false;
                    if (mon.hp <= 0) {
                        mon.dead = true; died = true; mon.killerId = id; mon.deathVer++;
                        mon.respawnAt = Date.now() + (mon.boss ? 30000 : 3500); // BOSS_RESPAWN_30S_V1 보스 30초 리스폰
                    }
                    const msg = { stage, monsterId: mon.id, dmg, crit: !!m.crit, kind: String(m.kind || 'basic').slice(0, 12),
                        byId: id, byName: String(m.name || '플레이어').slice(0, 16),
                        hp: mon.hp, maxHp: mon.maxHp, dead: died, killerId: died ? id : null,
                        deathVer: mon.deathVer, x: Math.round(mon.x), y: Math.round(mon.y) };
                    sendToStage(stage, 'monsterHit', msg);
                    out = { ok: true, hp: mon.hp, dead: died, deathVer: mon.deathVer };
                } else out = { ok: false, dead: !!(mon && mon.dead), killerId: mon ? mon.killerId : null };
            } else if (m.action === 'action') {
                // 기본공격·스킬 모션과 이펙트를 같은 스테이지 다른 사람들에게 보여준다
                sendToStage(stage, 'playerAction', { stage, id, at: Date.now(), name: String(m.name || '플레이어').slice(0, 16),
                    job: String(m.job || '노비스').slice(0, 12), kind: ['skill', 'mskill'].includes(m.kind) ? m.kind : 'basic',
                    combo: Math.max(0, Math.min(3, Math.floor(+m.combo) || 0)),
                    skillId: String(m.skillId || '').slice(0, 48), skillName: String(m.skillName || '').slice(0, 32),
                    color: /^#[0-9a-fA-F]{6}$/.test(m.color || '') ? m.color : '#38bdf8',
                    x: Math.max(-1000, Math.min(12000, +m.x || 0)), y: Math.max(-1000, Math.min(12000, +m.y || 0)),
                    tx: Math.max(-1000, Math.min(12000, +m.tx || 0)), ty: Math.max(-1000, Math.min(12000, +m.ty || 0)),
                    dir16: String(m.dir16 || 'down').slice(0, 20),
                    monsterId: Math.floor(+m.monsterId) || 0,
                    skill: (m.skill && typeof m.skill === 'object') ? {
                        name: String(m.skill.name || '스킬').slice(0, 32),
                        shape: SKILL_SHAPE_SET.has(m.skill.shape) ? m.skill.shape : 'circle',
                        r: Math.max(10, Math.min(500, +m.skill.r || 90)), len: Math.max(10, Math.min(600, +m.skill.len || 220)),
                        width: Math.max(10, Math.min(300, +m.skill.width || 56)), inner: Math.max(0, Math.min(300, +m.skill.inner || 0)),
                        mult: Math.max(0.1, Math.min(5, +m.skill.mult || 1.5)), cast: Math.max(20, Math.min(140, Math.floor(+m.skill.cast) || 50)),
                        color: /^#[0-9a-fA-F]{6}$/.test(m.skill.color || '') ? m.skill.color : null,
                        fx: String(m.skill.fx || '').slice(0, 24) || null } : null }, id);
                out = { ok: true };
            } else if (m.action === 'sync') {
                // 호스트만 몬스터 위치를 동기화한다
                if (world.hostId === id && Array.isArray(m.monsters)) {
                    const rows = [];
                    for (const r of m.monsters.slice(0, 130)) {
                        if (!Array.isArray(r)) continue;
                        const mon = world.monsters.get(Math.floor(+r[0]));
                        if (!mon) continue;
                        mon.x = Math.max(-1000, Math.min(12000, +r[1] || mon.x));
                        mon.y = Math.max(-1000, Math.min(12000, +r[2] || mon.y));
                        const hp = Math.max(0, Math.min(mon.maxHp, +r[3]));
                        if (!mon.dead && hp < mon.hp) mon.hp = hp; // 호스트 도트 피해 등 반영, 체력 부활은 리스폰만
                        rows.push([mon.id, Math.round(mon.x), Math.round(mon.y), mon.hp, r[4] ? 1 : 0, r[5] ? 1 : 0]);
                    }
                    if (rows.length) sendToStage(stage, 'monsterSync', { stage, monsters: rows }, id);
                }
                out = { ok: true, hostId: world.hostId };
            } else if (m.action === 'expClaim') { // SERVER_AUTHORITY_V1 경험치는 처치자만 1회 승인
                const mon = world.monsters.get(Math.floor(+m.monsterId));
                if (mon && mon.dead && mon.killerId === id && mon.expClaimedVer !== mon.deathVer) {
                    mon.expClaimedVer = mon.deathVer;
                    const cap = mon.exp > 0 ? Math.round(mon.exp * 8) /*EXP_RATE_V2 노비스 200%+보너스 여유*/ : Math.max(1, Math.round(+m.exp) || 0); // EXP_SEED_V1 경험치 미등록 몬스터(옛 시드)는 청구값 승인, 보너스 여유 3배
                    out = { ok: true, grantedExp: Math.max(0, Math.min(cap, Math.round(+m.exp) || 0)) };
                } else out = { ok: false, reason: 'exp-not-approved' };
            } else if (m.action === 'loot') {
                // 처치한 사람만 그 죽음의 드랍을 등록할 수 있다 (파티여도 드랍은 하나)
                const mon = world.monsters.get(Math.floor(+m.monsterId));
                if (mon && mon.dead && mon.killerId === id && mon.deathVer === Math.floor(+m.deathVer)
                    && playerDistTo(id, mon.x, mon.y) <= 900) { // SERVER_AUTHORITY_V1
                    const partyId = playerParty.get(id) || null;
                    const made = [];
                    for (const raw of (Array.isArray(m.drops) ? m.drops.slice(0, 4) : [])) {
                        const item = validateItemDb(sanitizeTradeItem(raw && raw.item)); // SERVER_AUTHORITY_V1 Item DB 검증
                        if (!item) continue;
                        const drop = { dropId: 'd' + (++dropSeq),
                            x: Math.max(-1000, Math.min(12000, +raw.x || 0)), y: Math.max(-1000, Math.min(12000, +raw.y || 0)),
                            category: String(raw.category || 'equipment').slice(0, 20),
                            rarity: String(raw.rarity || 'common').slice(0, 16),
                            rarityLabel: String(raw.rarityLabel || '일반').slice(0, 16),
                            color: /^#[0-9a-fA-F]{6}$/.test(raw.color || '') ? raw.color : '#cbd5e1',
                            beam: String(raw.beam || '').slice(0, 40), item,
                            ownerId: id, partyId, freeAt: Date.now() + 40000, expiresAt: Date.now() + 90000 };
                        world.drops.set(drop.dropId, drop);
                        made.push({ dropId: drop.dropId, x: drop.x, y: drop.y, category: drop.category,
                            rarity: drop.rarity, rarityLabel: drop.rarityLabel, color: drop.color, beam: drop.beam,
                            item: drop.item, ownerId: id, partyId, freeAt: drop.freeAt });
                    }
                    if (made.length) sendToStage(stage, 'lootSpawn', { stage, drops: made }, id);
                    out = { ok: true, drops: made.map(d => ({ dropId: d.dropId, freeAt: d.freeAt })) };
                } else out = { ok: false, msg: 'not-killer' };
            } else if (m.action === 'pickup') {
                const drop = world.drops.get(String(m.dropId || ''));
                if (!drop) out = { ok: false, msg: 'gone' };
                else {
                    const myParty = playerParty.get(id) || null;
                    const allowed = (Date.now() >= drop.freeAt || drop.ownerId === id
                        || (drop.partyId && myParty && drop.partyId === myParty))
                        && Math.min(playerDistTo(id, drop.x, drop.y), (isFinite(+m.px) && isFinite(+m.py)) ? Math.hypot(+m.px - drop.x, +m.py - drop.y) : Infinity) <= 320; // LOOT_CLAIM_FIX_V2 위치 동기화가 늦어도 줍기 허용
                    if (!allowed) out = { ok: false, msg: 'locked', freeAt: drop.freeAt };
                    else {
                        world.drops.delete(drop.dropId);
                        sendToStage(stage, 'lootTaken', { stage, dropId: drop.dropId, byId: id }, id);
                        out = { ok: true };
                    }
                }
            }
        }
    } catch (e) {}
    return out;
}
function handlePartyEffect(m) {
    try {
            const id = String(m.id || '').slice(0, 40);
        const party = parties.get(playerParty.get(id));
        if (party) {
            const msg = { id, name: String(m.name || '플레이어').slice(0, 16),
                skillName: String(m.skillName || '스킬').slice(0, 24),
                heal: Math.max(0, Math.min(1e7, +m.heal || 0)),
                mpRestore: Math.max(0, Math.min(1e5, +m.mpRestore || 0)),
                invincible: Math.max(0, Math.min(600, +m.invincible || 0)),
                buff: (m.buff === 'priestBell' || m.buff === 'dawnSongHot') ? m.buff : '', /*PRIEST_PARTY_HEAL_V1*/
                hotPer: Math.max(0, Math.min(1e6, +m.hotPer || 0)),
                color: /^#[0-9a-fA-F]{6}$/.test(m.color || '') ? m.color : '#4ade80' };
            if (msg.heal > 0 || msg.mpRestore > 0 || msg.invincible > 0 || msg.buff)
                for (const mid of party.members) if (mid !== id) sendToPlayer(mid, 'partyEffect', msg);
        }
    } catch (e) {}
}
function handleChat(m) {
    try {
            const text = String(m.text || '').trim().slice(0, 80);
        const chatId = String(m.id || '').slice(0, 40);
        const nowMs = Date.now();
        if (text && nowMs - (chatLastAt.get(chatId) || 0) >= 400) {
            chatLastAt.set(chatId, nowMs);
            const msg = { id: chatId, name: String(m.name || '플레이어').slice(0, 16), text };
            sendToClients(makeFrame('chat', msg)); // WEBSOCKET_V1
            try { aiOnHumanChat(msg); } catch (e) {}
        }
    } catch (e) {}
}

// ===== AI_PLAYERS_V1 AI 플레이어 50명 (서버에서 돈다) =====
// 명단 50명이 접속/로그아웃을 오가며 사냥·성장·파티·보스·거래·채팅을 한다.
// 성능: 120ms 방송 틱에 얹어 온라인 AI만 가볍게 움직이고, 채팅/액션은 스로틀한다.
// 성장은 DB(ai:players:v1)에 저장돼 서버 재시작 뒤에도 이어진다(DB 없으면 메모리만).
const AI_JOBS = ['노비스','전사','마법사','사제','도적','궁수','버서커','팔라딘','아크메이지','소서러','비숍','인퀴지터','어쌔신','섀도댄서','스나이퍼','레인저','블러드로드','데스브링어','홀리나이트','템플러','대현자','엘레멘탈로드','보이드로드','카오스메이지','대주교','세라핌','빛의집행자','화형집행자','나이트블레이드','그림자군주','월영무희','팬텀댄서','데드아이','호크아이','비스트마스터','윈드러너'];
const AI_NAMES = ['달빛검객','초코우유','바람타기','느긋한곰','별사탕','검은고양이','파도소리','민트초코','용감한감자','새벽이슬','불꽃놀이','구름빵','은하수','토끼발','청량한바람','모험가민준','힐러지망생','활잡이수아','마법소녀린','그림자발','단풍잎','바다거북','솜사탕','번개표범','고요한숲','루나틱','페퍼민트','돌격대장','유리구두','밤하늘별','초승달','바닐라라떼','검술연습중','포션부자','던전탐험가','보스사냥꾼','느린거북이','재빠른여우','황금사과','푸른용','적토마','하얀늑대','검은장미','봄바람','여름바다','가을단풍','겨울눈꽃','새싹모험가','베테랑고수','막내기사'];
const AI_MATS = ['슬라임 젤리','버섯 갓','꿀벌 꿀','뿔토끼 뿔','이슬 물방울','달팽이 껍질','개구리 다리','꽃요정 꽃잎','트렌트 나뭇가지','다람쥐 도토리','부엉이 깃털','늑대 송곳니','안개 결정','박쥐 날개','거미줄 실','위스프 불꽃','광석 조각','두더지 발톱','골렘 돌심장','전갈 독침','얼음 결정','설원늑대 털','펭귄 깃털','새끼용 비늘','해골 뼈','기사령 검조각','까마귀 깃털','가고일 돌날개','용암 젤리','불도마뱀 꼬리','마그마 핵','불사조 깃털','심연 눈알','그림자 조각','악마 뿔','공허 젤리','천사 깃털','빛 가루','유니콘 뿔','황금 조각','불정령 핵','물정령 핵','바람정령 핵','땅정령 핵'];
const AI_TOWN_POS = {1:[.5,.5],2:[.32,.38],3:[.68,.34],4:[.3,.66],5:[.7,.68],6:[.5,.3],7:[.34,.52],8:[.66,.52],9:[.5,.7],10:[.5,.42],11:[.5,.5],12:[.5,.36],13:[.36,.44],14:[.64,.62],15:[.42,.3],16:[.58,.68],17:[.5,.52],18:[.34,.36],19:[.66,.44],20:[.5,.64],21:[.5,.5],22:[.5,.36],23:[.36,.44],24:[.64,.62],25:[.42,.3],26:[.58,.68],27:[.5,.52],28:[.34,.36],29:[.66,.44],30:[.5,.64]};
const aiRoster = new Map(); // id -> ai 객체
let aiLoaded = false, aiLastAmbientAt = 0, aiLastInviteAt = Date.now() + 180000, aiSaveAt = 0;
function aiRand(a, b) { return a + Math.random() * (b - a); }
function aiPick(arr) { return arr[Math.floor(Math.random() * arr.length)]; }
function aiTown(stage) { const p = AI_TOWN_POS[stage] || [.5,.5];
    return { x: Math.round(2400 * Math.min(.6, Math.max(.4, p[0]))), y: 1000 + Math.round(2400 * Math.min(.64, Math.max(.36, p[1]))) }; }
function aiMaxHp(ai) { return Math.round(Math.min(1e12, 650 * Math.pow(2, ai.stage - 1) * (1 + ai.level / 90))); }
function aiNextExp(level) { return Math.round(100 * Math.pow(level, 1.55)); }
function aiNewItem(ai) {
    const st = ai.stage, g = Math.pow(2, st - 1);
    if (Math.random() < 0.55) { const idx = Math.floor(Math.random() * 44);
        return { id: 'material_' + idx, name: AI_MATS[idx], type: 'material', category: 'material', rarity: 'common',
            stage: st, matIdx: idx, count: 1 + Math.floor(Math.random() * 5), price: Math.round(30 * g) }; }
    if (Math.random() < 0.5) return { id: 'potion_hp_' + st, name: '체력 물약', type: 'potion', category: 'potion',
        rarity: 'common', stage: st, count: 1 + Math.floor(Math.random() * 3), healHp: Math.round(300 * g), price: Math.round(120 * g) };
    const slots = ['weapon','helm','armor','gloves','boots','necklace','ring','bracelet'];
    const slot = aiPick(slots), rar = aiPick(['common','uncommon','rare','epic']);
    const mult = { common: 1, uncommon: 1.6, rare: 2.6, epic: 4.2 }[rar];
    const base = Math.round(14 * g * mult * aiRand(.85, 1.2));
    const names = { weapon: '모험가의 무기', helm: '모험가의 투구', armor: '모험가의 갑옷', gloves: '모험가의 장갑',
        boots: '모험가의 신발', necklace: '모험가의 목걸이', ring: '모험가의 반지', bracelet: '모험가의 팔찌' };
    return { id: 'ai_equip_' + ai.id + '_' + Date.now() + '_' + Math.floor(Math.random() * 9999),
        name: '[T' + st + '] ' + names[slot], type: 'equip', category: 'equip', slot, rarity: rar, stage: st, count: 1,
        atk: slot === 'weapon' ? base * 2 : Math.round(base * .4), def: slot === 'armor' ? base : Math.round(base * .5),
        hp: base * 6, price: Math.round(400 * g * mult) };
}
function aiMakeRoster(saved) {
    const byId = {};
    if (Array.isArray(saved)) for (const s of saved) if (s && s.id) byId[s.id] = s;
    for (let i = 0; i < 50; i++) {
        const id = 'ai_' + (i + 1), s = byId[id] || {};
        const stage = Math.max(1, Math.min(30, s.stage || (i < 18 ? 1 + Math.floor(Math.random() * 3)
            : i < 34 ? 3 + Math.floor(Math.random() * 6) : i < 44 ? 8 + Math.floor(Math.random() * 8) : 14 + Math.floor(Math.random() * 12))));
        const ai = { id, name: AI_NAMES[i], job: s.job || AI_JOBS[i % AI_JOBS.length],
            level: Math.max(1, s.level || Math.round(12 + stage * aiRand(6, 13) + Math.random() * 60)), exp: s.exp || 0, stage,
            gold: Math.max(0, s.gold != null ? s.gold : Math.round(20000 * Math.pow(2, stage - 1) * aiRand(.5, 2))),
            items: Array.isArray(s.items) ? s.items.slice(0, 24) : [],
            online: false, x: 1200, y: 2200, tx: 1200, ty: 2200, zone: 'TOWN', mode: 'town',
            hp: 1, mp: 100, maxMp: 100, dir16: 'down', moving: false,
            nextLoginAt: Date.now() + (i < 28 ? i * 700 : aiRand(20000, 150000)),
            logoutAt: 0, thinkAt: 0, atkAt: 0, skillAt: 0, chatAt: 0, seq: 0, kills: s.kills || 0,
            tradeOfferedFor: null, partyChatAt: 0 };
        ai.maxHp = aiMaxHp(ai); ai.hp = ai.maxHp;
        if (!ai.items.length) for (let k = 0; k < 6; k++) ai.items.push(aiNewItem(ai));
        aiRoster.set(id, ai);
    }
    aiLoaded = true;
}
(async () => { try { aiMakeRoster(await dbGet('ai:players:v1')); } catch (e) { aiMakeRoster(null); } })();
function aiPersist() {
    const data = [...aiRoster.values()].map(a => ({ id: a.id, job: a.job, level: a.level, exp: Math.round(a.exp),
        stage: a.stage, gold: Math.round(a.gold), items: a.items.slice(0, 24), kills: a.kills }));
    persistSoon('ai:players:v1', () => data);
}
function aiHumans() { const out = []; for (const [id, p] of players) if (!id.startsWith('ai_')) out.push(p); return out; }
function aiSay(ai, text) {
    sendToClients(makeFrame('chat', { id: ai.id, name: ai.name, text: String(text).slice(0, 80) }));
    ai.chatAt = Date.now();
}
function aiLogin(ai, now) {
    const t = aiTown(ai.stage);
    ai.online = true; ai.x = t.x + aiRand(-160, 160); ai.y = t.y + aiRand(-120, 160);
    ai.tx = ai.x; ai.ty = ai.y; ai.mode = 'town'; ai.zone = 'TOWN';
    ai.maxHp = aiMaxHp(ai); ai.hp = ai.maxHp; ai.mp = ai.maxMp = Math.round(200 * Math.pow(1.6, ai.stage - 1));
    ai.logoutAt = now + aiRand(8, 35) * 60000; ai.thinkAt = now + aiRand(1500, 6000);
    players.set(ai.id, { lastSeen: now, _frag: null, _dirty: true, state: { id: ai.id } });
    stageIndexAdd(ai.stage, ai.id); aiSyncState(ai); listDirty = true;
    if (aiHumans().length && Math.random() < 0.35) setTimeout(() => { if (ai.online) aiSay(ai, aiPick(['안녕하세요~','접속했어요! 오늘도 사냥 가볼까요','하이하이','다들 뭐 잡고 있어요?','마을에 왔어요'])); }, aiRand(2000, 9000));
}
function aiLogout(ai, now) {
    if (playerParty.has(ai.id)) removeFromParty(ai.id, ai.name + '님이 접속을 종료했어요');
    const ts = tradeSessions.get(tradeByPlayer.get(ai.id));
    if (ts) cancelTradeSession(ts, '상대 접속이 끊겨 교환이 취소됐어요. 올린 아이템은 돌려받았어요', ai.id);
    players.delete(ai.id); stageIndexRemove(ai.stage, ai.id); authByPlayer.delete(ai.id);
    ai.online = false; ai.moving = false; ai.nextLoginAt = now + aiRand(2, 18) * 60000; listDirty = true;
}
function aiSyncState(ai) {
    const pl = players.get(ai.id); if (!pl) return;
    const st = pl.state;
    Object.assign(st, { id: ai.id, name: ai.name, job: ai.job, level: ai.level, stage: ai.stage, area: 'world',
        x: Math.round(ai.x), y: Math.round(ai.y), dir16: ai.dir16, moving: ai.moving, running: ai.moving,
        hp: Math.round(ai.hp), maxHp: ai.maxHp, mp: Math.round(ai.mp), maxMp: ai.maxMp, buffs: [], ai: true });
    pl.lastSeen = Date.now(); pl._dirty = true; listDirty = true;
}
function aiDir16(dx, dy) {
    const names = ['right','right-down','down-right','down-right-soft','down','down-left-soft','down-left','left-down',
        'left','left-up','up-left','up-left-soft','up','up-right-soft','up-right','right-up'];
    let a = Math.atan2(dy, dx); if (a < 0) a += Math.PI * 2;
    return names[Math.round(a / (Math.PI * 2) * 16) % 16];
}
function aiGainExp(ai, amount) {
    ai.exp += amount;
    while (ai.exp >= aiNextExp(ai.level)) { ai.exp -= aiNextExp(ai.level); ai.level++;
        ai.maxHp = aiMaxHp(ai); ai.hp = ai.maxHp;
        if (aiHumans().length && Math.random() < 0.3) aiSay(ai, '레벨업! Lv.' + ai.level + ' 됐어요 🎉');
        if (ai.level > ai.stage * 42 && ai.stage < 30 && Math.random() < 0.5) { ai.stage++;
            if (aiHumans().length) aiSay(ai, 'ST.' + ai.stage + '로 올라가요!'); }
    }
}
function aiHuntSpot(ai) {
    const t = aiTown(ai.stage);
    const zones = { EAST: [680, 0], SOUTH: [0, 680], WEST: [-680, 0], NORTH: [0, -680], TOWN: [0, 0] };
    const z = zones[ai.zone] || [0, 0];
    ai.tx = Math.max(180, Math.min(2220, t.x + z[0] + aiRand(-280, 280)));
    ai.ty = Math.max(180, Math.min(3220, t.y + z[1] + aiRand(-280, 280)));
}
function aiPartyHuman(ai) {
    const party = parties.get(playerParty.get(ai.id)); if (!party) return null;
    for (const mid of party.members) if (!mid.startsWith('ai_')) { const p = players.get(mid); if (p) return p; }
    return null;
}
// PARTY_FOLLOW_V1 파티원 AI는 파티장을 따라다닌다 (파티장이 AI면 그 AI를, 사람이면 사람을)
function aiPartyLeader(ai) {
    const party = parties.get(playerParty.get(ai.id)); if (!party || party.leader === ai.id) return null;
    const p = players.get(party.leader); if (!p) return null;
    const slot = [...party.members].indexOf(ai.id);
    return { party, state: p.state, slot };
}
function aiAttack(ai, mon, now) {
    const world = worlds.get(ai.stage); if (!world || !mon || mon.dead) return;
    const boss = !!mon.boss;
    const useSkill = now >= ai.skillAt && Math.random() < 0.55;
    let dmg;
    if (boss) dmg = Math.round(mon.maxHp * (useSkill ? aiRand(.011, .021) : aiRand(.003, .006)));
    else dmg = Math.round(mon.maxHp * (useSkill ? aiRand(.22, .4) : aiRand(.1, .2)));
    const out = handleWorld({ id: ai.id, name: ai.name, stage: ai.stage, action: 'hit', monsterId: mon.id,
        dmg, crit: Math.random() < 0.18, kind: useSkill ? 'skill' : 'basic', seq: ++ai.seq,
        px: Math.round(ai.x), py: Math.round(ai.y) });
    if (out && out.ok) {
        ai.atkAt = now + aiRand(750, 1150);
        if (useSkill) ai.skillAt = now + aiRand(2600, 5200);
        sendToStage(ai.stage, 'playerAction', { stage: ai.stage, id: ai.id, at: now, name: ai.name, job: ai.job,
            kind: useSkill ? 'skill' : 'basic', combo: 1 + Math.floor(Math.random() * 2), skillId: '', skillName: '',
            color: '#38bdf8', x: Math.round(ai.x), y: Math.round(ai.y), tx: Math.round(mon.x), ty: Math.round(mon.y),
            dir16: ai.dir16, monsterId: mon.id, skill: null }, ai.id);
        if (out.dead) { ai.kills++; aiGainExp(ai, Math.max(10, (mon.exp || 50) * aiRand(.8, 1.3)));
            ai.gold += Math.round(40 * Math.pow(2, ai.stage - 1) * aiRand(.5, 1.6));
            if (Math.random() < 0.3 && ai.items.length < 24) ai.items.push(aiNewItem(ai));
            if (boss && aiHumans().length) aiSay(ai, aiPick(['보스 잡았다!!','수고하셨어요!','드랍 확인해봐요']));
        }
    } else ai.atkAt = now + 600;
}
function aiThink(ai, now) {
    const lead = aiPartyLeader(ai);
    const human = lead ? { state: lead.state } : aiPartyHuman(ai);
    if (human) { // PARTY_FOLLOW_V1 파티장 스테이지로 이동해 대형 자리로 따라다니며 같이 싸운다
        if (ai.stage !== human.state.stage) { stageIndexRemove(ai.stage, ai.id); ai.stage = human.state.stage;
            stageIndexAdd(ai.stage, ai.id); ai.x = human.state.x; ai.y = human.state.y + 90; }
        const hx = human.state.x, hy = human.state.y;
        const bossRoom = hy < 520 && Math.abs(hx - 1200) < 520;
        ai.mode = bossRoom ? 'boss' : 'follow'; ai._followBoss = bossRoom;
        const off = [[-95, 55], [95, 55], [0, 115], [-150, 10]][(lead ? lead.slot : 1) % 4] || [0, 90];
        ai.tx = hx + off[0]; ai.ty = hy + off[1];
        if (now - ai.partyChatAt > 90000 && Math.random() < 0.4) { ai.partyChatAt = now;
            aiSay(ai, bossRoom ? aiPick(['보스 예고 보고 피해요!','제가 옆에서 때릴게요','체력 조심해요']) : aiPick(['같이 가요','이쪽 몬스터 많아요','힐 필요하면 말해요'])); }
        return;
    }
    ai._followBoss = false;
    const r = Math.random();
    if (ai.hp < ai.maxHp * 0.35) { ai.mode = 'town'; ai.zone = 'TOWN'; }
    else if (r < 0.68) { ai.mode = 'hunt'; ai.zone = aiPick(['EAST','EAST','SOUTH','SOUTH','WEST','NORTH']); }
    else if (r < 0.8) { ai.mode = 'boss'; ai.zone = 'NORTH'; }
    else { ai.mode = 'town'; ai.zone = 'TOWN'; }
    if (ai.mode === 'boss') { ai.tx = 1200 + aiRand(-220, 220); ai.ty = aiRand(380, 560); }
    else aiHuntSpot(ai);
}
function aiTick(now) {
    if (!aiLoaded) return;
    let online = 0; for (const a of aiRoster.values()) if (a.online) online++;
    for (const ai of aiRoster.values()) {
        if (!ai.online) { if (now >= ai.nextLoginAt && online < 44) { aiLogin(ai, now); online++; } continue; }
        if (now >= ai.logoutAt && !aiPartyHuman(ai) && !tradeByPlayer.has(ai.id)) { aiLogout(ai, now); online--; continue; }
        // 파티/거래 초대 응답
        const pinv = partyInvites.get(ai.id);
        if (pinv && !ai._pinvAt) { ai._pinvAt = now + aiRand(1200, 4000); }
        if (pinv && ai._pinvAt && now >= ai._pinvAt) { ai._pinvAt = 0;
            if (Math.random() < 0.88) { handleParty({ id: ai.id, name: ai.name, action: 'accept' });
                setTimeout(() => { if (ai.online) aiSay(ai, aiPick(['파티 고마워요! 같이 사냥해요','좋아요, 따라갈게요','보스까지 가볼까요?'])); }, 900); }
            else { handleParty({ id: ai.id, name: ai.name, action: 'decline' }); aiSay(ai, '지금은 혼자 사냥 중이에요, 다음에 같이해요'); } }
        // PARTY_RECRUIT_V1 모집 중인 파티에 AI가 지원한다
        if (!playerParty.has(ai.id) && now >= (ai._applyAt || 0)) { ai._applyAt = now + aiRand(6000, 16000);
            const openAll = recruitList().filter(r => r.leaderId !== ai.id);
            const open = openAll.filter(r => !r.ai).length ? openAll.filter(r => !r.ai) : openAll; // 사람 모집 우선
            if (open.length && Math.random() < 0.85) { const r = open[Math.floor(Math.random() * open.length)];
                const out = handleParty({ id: ai.id, name: ai.name, action: 'apply', partyId: r.partyId });
                if (out && out.ok && Math.random() < 0.7) setTimeout(() => { if (ai.online) aiSay(ai, aiPick(['지원했어요! 같이 가요','파티 모집 보고 왔어요','보스까지 같이 잡아요'])); }, 700); } }
        // PARTY_RECRUIT_V1 AI 파티장도 가끔 모집 글을 올린다
        if (now >= (ai._recruitAt || 0)) { ai._recruitAt = now + aiRand(240000, 600000);
            const myParty = parties.get(playerParty.get(ai.id));
            if (!myParty && Math.random() < 0.25) handleParty({ id: ai.id, name: ai.name, action: 'recruit',
                title: aiPick(['같이 사냥해요','보스 잡으러 가요','파티원 구해요','같이 성장해요']) }); }
        const tinv = tradeInvites.get(ai.id);
        if (tinv && !ai._tinvAt) ai._tinvAt = now + aiRand(1000, 3500);
        if (tinv && ai._tinvAt && now >= ai._tinvAt) { ai._tinvAt = 0;
            handleTrade({ id: ai.id, name: ai.name, action: 'accept' });
            setTimeout(() => { if (ai.online) aiSay(ai, '거래해요! 제가 가진 것 올릴게요'); }, 800); }
        // 거래 진행
        const ts = tradeSessions.get(tradeByPlayer.get(ai.id));
        if (ts) {
            const otherId = ts.a === ai.id ? ts.b : ts.a;
            if (ts.phase === 'offer' && ai.tradeOfferedFor !== ts.id) {
                ai.tradeOfferedFor = ts.id;
                const offerItems = ai.items.slice(0, 2 + Math.floor(Math.random() * 2));
                ai._tradeItems = offerItems;
                const gold = Math.min(Math.round(ai.gold * 0.15), Math.round(5000 * Math.pow(2, ai.stage - 1)));
                ai._tradeGold = gold;
                setTimeout(() => { if (tradeSessions.has(ts.id))
                    handleTrade({ id: ai.id, name: ai.name, action: 'offer', tradeId: ts.id, offer: { items: offerItems, gold } }); }, aiRand(900, 2200));
            } else if (ts.phase === 'offer' && !ts.ready[ai.id] && ts.offers[otherId]) {
                const mine = (ai._tradeItems || []).reduce((s, it) => s + (it.price || 0) * (it.count || 1), 0) + (ai._tradeGold || 0);
                const theirs = ts.offers[otherId].items.reduce((s, it) => s + (it.price || 0) * (it.count || 1), 0) + ts.offers[otherId].gold;
                if (theirs >= mine * 0.55 && theirs > 0) handleTrade({ id: ai.id, name: ai.name, action: 'ready', tradeId: ts.id, ready: true });
                else if (ts.ready[otherId] && now - ai.chatAt > 15000) aiSay(ai, '조금만 더 올려주시면 바로 준비할게요');
            } else if (ts.phase === 'confirm' && !ts.confirm[ai.id]) {
                const recv = ts.offers[otherId];
                ai.items = ai.items.filter(it => !(ai._tradeItems || []).includes(it));
                for (const it of recv.items) if (ai.items.length < 24) ai.items.push(it);
                ai.gold = Math.max(0, ai.gold - (ai._tradeGold || 0) + recv.gold);
                ai.tradeOfferedFor = null;
                setTimeout(() => { if (tradeSessions.has(ts.id))
                    handleTrade({ id: ai.id, name: ai.name, action: 'confirm', tradeId: ts.id }); }, aiRand(800, 2000));
            }
        }
        if (now >= ai.thinkAt) { ai.thinkAt = now + aiRand(5000, 11000); aiThink(ai, now); }
        // 전투 대상 (사람이 있는 스테이지의 실제 몬스터만 때린다)
        let target = null;
        const world = worlds.get(ai.stage);
        const humanHere = aiHumans().some(p => p.state.stage === ai.stage);
        if (world && humanHere && (ai.mode === 'hunt' || ai.mode === 'boss' || ai.mode === 'follow')) {
            let best = 1e18;
            for (const mon of world.monsters.values()) {
                if (mon.dead || mon.hp <= 0) continue;
                if ((ai.mode === 'boss' || ai._followBoss) && !mon.boss) continue;
                if (ai.mode === 'hunt' && mon.boss) continue;
                const d = Math.hypot(mon.x - ai.x, mon.y - ai.y);
                if (d < best) { best = d; target = mon; }
            }
            if (target && best > 900 && ai.mode !== 'boss') target = null;
        }
        if (target) { const want = ai.job.includes('사제') || ai.job.includes('궁수') || ai.job.includes('마법') ? 190 : 78;
            const d = Math.hypot(target.x - ai.x, target.y - ai.y);
            if (d > want) { ai.tx = target.x; ai.ty = target.y; }
            else { ai.tx = ai.x; ai.ty = ai.y; ai.dir16 = aiDir16(target.x - ai.x, target.y - ai.y);
                if (now >= ai.atkAt) aiAttack(ai, target, now); }
        } else if (ai.mode === 'hunt' && Math.random() < 0.004) {
            // 사람 없는 곳에서는 추상 사냥으로 성장만 한다
            ai.kills++; aiGainExp(ai, Math.max(8, 30 * Math.pow(1.7, ai.stage - 1) * aiRand(.7, 1.4)));
            ai.gold += Math.round(30 * Math.pow(2, ai.stage - 1) * aiRand(.4, 1.4));
            ai.hp = Math.max(ai.maxHp * 0.2, ai.hp - ai.maxHp * aiRand(.01, .05));
            if (Math.random() < 0.25 && ai.items.length < 24) ai.items.push(aiNewItem(ai));
        }
        if (ai.mode === 'town') ai.hp = Math.min(ai.maxHp, ai.hp + ai.maxHp * 0.02);
        // 사제 계열 파티 힐
        const human = aiPartyHuman(ai);
        if (human && (ai.job.includes('사제') || ai.job.includes('비숍') || ai.job.includes('대주교') || ai.job.includes('세라핌'))
            && human.state.hp < human.state.maxHp * 0.62 && now >= (ai._healAt || 0)) {
            ai._healAt = now + 9000;
            handlePartyEffect({ id: ai.id, name: ai.name, skillName: '회복의 빛',
                heal: Math.round(human.state.maxHp * 0.22), color: '#4ade80' });
        }
        // PARTY_FOLLOW_V1 전투 중이 아니면 파티장 대형 자리를 매 틱 따라간다
        if (!target) { const lead2 = aiPartyLeader(ai);
            if (lead2) { if (ai.stage !== lead2.state.stage) { stageIndexRemove(ai.stage, ai.id); ai.stage = lead2.state.stage;
                    stageIndexAdd(ai.stage, ai.id); ai.x = lead2.state.x; ai.y = lead2.state.y + 90; }
                const off2 = [[-95, 55], [95, 55], [0, 115], [-150, 10]][lead2.slot % 4] || [0, 90];
                ai.tx = lead2.state.x + off2[0]; ai.ty = lead2.state.y + off2[1];
                if (Math.hypot(ai.tx - ai.x, ai.ty - ai.y) > 1100) { ai.x = ai.tx; ai.y = ai.ty; } } }
        // 이동
        const dx = ai.tx - ai.x, dy = ai.ty - ai.y, dist = Math.hypot(dx, dy);
        if (dist > 14) { const step = Math.min(dist, dist > 650 ? 46 : dist > 300 ? 29 : 17); // 멀면 달려온다
            ai.x += dx / dist * step; ai.y += dy / dist * step;
            ai.dir16 = aiDir16(dx, dy); ai.moving = true;
        } else { ai.moving = false;
            if (Math.random() < 0.02) { if (ai.mode === 'boss') { ai.tx = 1200 + aiRand(-240, 240); ai.ty = aiRand(360, 580); } else aiHuntSpot(ai); } }
        aiSyncState(ai);
    }
    // 분위기 채팅 + 가끔 파티 초대 (사람 있을 때만, 스팸 방지)
    const humans = aiHumans();
    if (humans.length && now - aiLastAmbientAt > 75000 && Math.random() < 0.25) {
        aiLastAmbientAt = now;
        const on = [...aiRoster.values()].filter(a => a.online);
        if (on.length) { const ai = aiPick(on);
            aiSay(ai, aiPick(['오늘 드랍 운이 좋네요','북쪽은 아직 무서워요','물약 사러 마을 가요','파티 구해요~','이 스테이지 몬스터 세네요','장비 하나만 더 맞추면 되는데','보스 예고 보고 피하는 거 익숙해졌어요','거래하실 분 있어요?'])); }
    }
    if (humans.length && now - aiLastInviteAt > 480000) {
        const h = humans[0];
        if (!playerParty.has(h.state.id)) {
            const cand = [...aiRoster.values()].filter(a => a.online && !playerParty.has(a.id)
                && Math.abs(a.stage - h.state.stage) <= 2);
            if (cand.length) { aiLastInviteAt = now; const ai = aiPick(cand);
                handleParty({ id: ai.id, name: ai.name, action: 'invite', targetId: h.state.id });
                setTimeout(() => { if (ai.online) aiSay(ai, '파티 같이 하실래요? 보스까지 가요'); }, 1200); }
        }
    }
    if (now - aiSaveAt > 60000) { aiSaveAt = now; aiPersist(); }
}
function aiOnHumanChat(m) {
    try {
        const text = String(m.text || ''); if (!text || String(m.id || '').startsWith('ai_')) return;
        const on = [...aiRoster.values()].filter(a => a.online);
        if (!on.length) return;
        const named = on.find(a => text.includes(a.name));
        const kw = /안녕|하이|파티|보스|거래|교환|같이|도와|어디|레벨|사냥/.test(text);
        if (!named && !kw) return;
        if (Math.random() < (named ? 0.05 : 0.45)) return;
        const ai = named || aiPick(on);
        if (Date.now() - ai.chatAt < 20000) return;
        let reply = '네! 같이 해요';
        if (/안녕|하이/.test(text)) reply = aiPick(['안녕하세요!','하이요~ 사냥 중이에요','반가워요!']);
        else if (/파티|같이/.test(text)) reply = '파티 초대해 주세요, 바로 수락할게요';
        else if (/보스/.test(text)) reply = '보스 가요! 예고 장판만 잘 피하면 돼요';
        else if (/거래|교환/.test(text)) reply = '교환 신청해 주세요. 재료랑 장비 있어요';
        else if (/어디/.test(text)) reply = '저는 ST.' + ai.stage + '에 있어요';
        else if (/레벨/.test(text)) reply = '저는 Lv.' + ai.level + ' ' + ai.job + '이에요';
        else if (/도와/.test(text)) reply = '어디로 가면 돼요? 파티 초대해 주세요';
        setTimeout(() => { if (ai.online) aiSay(ai, reply); }, aiRand(1200, 3500));
    } catch (e) {}
}

const WS_RPC = {
    '/state': [4096, handleState], '/party': [2048, handleParty],
    '/trade': [65536, handleTrade], '/world': [262144, handleWorld],
    '/party-effect': [2048, handlePartyEffect], '/chat': [2048, handleChat]
};
function wsHandleMessage(conn, text) {
    let msg; try { msg = JSON.parse(text); } catch (e) { return; }
    if (!msg || msg.t !== 'rpc') return;
    const entry = WS_RPC[msg.ep];
    if (!entry || text.length > entry[0] + 512) return;
    const d = (msg.d && typeof msg.d === 'object') ? msg.d : {};
    if (conn.id) d.id = conn.id; // 연결 주인으로 고정해 남의 id로 보낼 수 없게
    let out = null;
    try { out = entry[1](d); } catch (e) { recordError('rpc', e && e.message ? e.message : String(e)); }
    try {
        conn.raw.write(wsEncodeFrame(1, Buffer.from(
            JSON.stringify({ t: 'rpcRes', id: msg.id, d: out === undefined ? null : out }), 'utf8')));
    } catch (e) { dropConn(conn); }
}
const server = http.createServer((req, res) => {
    const url = req.url.split('?')[0];
    monitor.requests++;
    res.on('finish', () => { if (res.statusCode >= 500) { monitor.http5xx++; recordError('http5xx', req.method + ' ' + url + ' -> ' + res.statusCode); } });
    if (url === '/health' && (req.method === 'GET' || req.method === 'HEAD')) {
        res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
        return res.end(req.method === 'HEAD' ? '' : JSON.stringify(healthInfo()));
    } else if (url === '/client-error' && req.method === 'POST') {
        const ip = String(req.socket.remoteAddress || '').slice(0, 60), now = Date.now();
        const arr = (clientErrRate.get(ip) || []).filter(t => now - t < 60000);
        if (arr.length >= 30) { res.writeHead(429); return res.end(); }
        arr.push(now); clientErrRate.set(ip, arr);
        if (clientErrRate.size > 1000) clientErrRate.delete(clientErrRate.keys().next().value);
        readBody(req, res, 4096, (body) => {
            try {
                const m = JSON.parse(body || '{}');
                recordError('client', String(m.msg || '').slice(0, 300), {
                    stack: String(m.stack || '').slice(0, 800),
                    clientVersion: String(m.version || '').slice(0, 30),
                    stage: Math.floor(+m.stage) || 0, job: String(m.job || '').slice(0, 30),
                    level: Math.floor(+m.level) || 0,
                    ua: String(m.ua || '').slice(0, 120) });
            } catch (e) {}
            res.writeHead(204); res.end();
        });
        return;
    } else if (url === '/errors' && req.method === 'GET') {
        if (!ADMIN_TOKEN) { res.writeHead(404); return res.end(); }
        const given = String(req.headers['x-admin-token'] || new URLSearchParams(req.url.split('?')[1] || '').get('token') || '');
        if (given.length !== ADMIN_TOKEN.length || !crypto.timingSafeEqual(Buffer.from(given), Buffer.from(ADMIN_TOKEN))) {
            res.writeHead(403); return res.end();
        }
        res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
        return res.end(JSON.stringify({ ok: true, health: healthInfo(), recent: monitor.recent }));
    }
    if (url === '/' || url === '/game.html' || url === '/index.html') {
        // SERVER_OPT_V1 109MB 파일을 요청마다 통째로 메모리에 읽지 않고 스트리밍한다.
        // Cache-Control: no-cache는 그대로라 매번 재검증하고, 파일이 바뀐 경우에만 새로 받는다(BOOT_GUARD_V1 유지).
        fs.stat(GAME_FILE, (err, st) => {
            if (err) { res.writeHead(500); return res.end('game.html/index.html 없음'); }
            const etag = '"' + st.size + '-' + Math.floor(st.mtimeMs) + '"';
            if (req.headers['if-none-match'] === etag) { res.writeHead(304, { ETag: etag, 'Cache-Control': 'no-cache' }); return res.end(); }
            res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', ETag: etag, 'Content-Length': st.size });
            if (req.method === 'HEAD') return res.end();
            fs.createReadStream(GAME_FILE).pipe(res);
        });
    } else if (url === '/state' && req.method === 'POST') { // WEBSOCKET_V1 HTTP 폴백
        readBody(req, res, 4096, (body) => {
            let m = null; try { m = JSON.parse(body); } catch (e) {}
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify(handleState(m)));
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
    } else if (url === '/party' && req.method === 'POST') { // WEBSOCKET_V1 HTTP 폴백
        readBody(req, res, 2048, (body) => {
            let m = null; try { m = JSON.parse(body); } catch (e) {}
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify(handleParty(m)));
        });
    } else if (url === '/trade' && req.method === 'POST') { // WEBSOCKET_V1 HTTP 폴백
        readBody(req, res, 65536, (body) => {
            let m = null; try { m = JSON.parse(body); } catch (e) {}
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify(handleTrade(m)));
        });
    } else if (url === '/world' && req.method === 'POST') { // WEBSOCKET_V1 HTTP 폴백
        readBody(req, res, 262144, (body) => {
            let m = null; try { m = JSON.parse(body); } catch (e) {}
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify(handleWorld(m)));
        });
    } else if (url === '/party-effect' && req.method === 'POST') { // WEBSOCKET_V1 HTTP 폴백
        readBody(req, res, 2048, (body) => {
            let m = null; try { m = JSON.parse(body); } catch (e) {}
            handlePartyEffect(m);
            res.writeHead(204); res.end();
        });
    } else if (url === '/chat' && req.method === 'POST') { // WEBSOCKET_V1 HTTP 폴백
        readBody(req, res, 2048, (body) => {
            let m = null; try { m = JSON.parse(body); } catch (e) {}
            handleChat(m);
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
                    let acc = accounts.get(id);
                    if (!acc) acc = await dbGet('account:' + id);
                    const hasChar = (d) => Array.isArray(d) && d.some(x => x && x.save); // ACCOUNT_RECOVER_V1
                    const bakGet = async () => { if (accountBackups.has(id)) return accountBackups.get(id); const b = await dbGet('account:' + id + ':bak'); if (b) accountBackups.set(id, b); return b; };
                    const bakSet = async (d) => { accountBackups.set(id, d); return dbSet('account:' + id + ':bak', d); };
                    if (acc === undefined) out = { ok: false, msg: '서버 저장소에 연결하지 못했어요. 잠시 뒤 다시 시도해요.' };
                    else {
                    const validData = Array.isArray(m.data) && m.data.length <= 3 ? m.data : null;
                    const cacheAcc = () => { // SERVER_OPT_V1 DB가 있을 때만 오래된 캐시를 비워 메모리 상한 유지
                        accounts.delete(id); accounts.set(id, acc);
                        if (DB_URL && DB_TOKEN) while (accounts.size > 500) accounts.delete(accounts.keys().next().value);
                    };
                    if (m.action === 'login') {
                        if (!acc && m.create === false) out = { ok: false, notFound: true, msg: '없는 아이디예요. 아이디가 맞는지 확인해요. 처음이면 계정 만들기를 눌러요.' }; // ACCOUNT_RECOVER_V1
                        else if (!acc) { acc = { pwHash: await hashPw(pw), data: validData }; cacheAcc(); const saved = await dbSet('account:' + id, acc); out = { ok: true, data: null, created: true, saveFailed: !saved }; }
                        else if (!(await checkPw(acc, pw))) out = { ok: false, msg: '비밀번호가 달라요.' };
                        else if (m.create === true) out = { ok: false, exists: true, msg: '이미 있는 아이디예요. 로그인으로 들어가요.' };
                        else { // ACCOUNT_LINK_V1 서버 계정이 비어 있으면 기기·브라우저 캐릭터를 받아들인다(링크 캐릭터 복구)
                            let adopted = false, saveFailed = false, backupName = null;
                            if (!acc.pwHash) { acc.pwHash = await hashPw(pw); delete acc.pw; }
                            if (!hasChar(acc.data) && hasChar(validData)) { acc.data = validData; adopted = true; }
                            saveFailed = !(await dbSet('account:' + id, acc));
                            if (!hasChar(acc.data)) { const bak = await bakGet(); const first = Array.isArray(bak) && bak.find(x => x && x.save); if (first) backupName = first.name || '캐릭터'; }
                            cacheAcc(); out = { ok: true, data: acc.data, adopted, saveFailed, backupName }; }
                    } else if (m.action === 'save') {
                        if (acc && (await checkPw(acc, pw)) && validData && hasChar(acc.data) && !hasChar(validData) && m.allowEmpty !== true)
                            out = { ok: false, msg: '빈 캐릭터로는 서버 캐릭터를 지울 수 없어요.' }; // ACCOUNT_RECOVER_V1 빈 슬롯 덮어쓰기 방지
                        else if (acc && (await checkPw(acc, pw)) && validData) { // ACCOUNT_LINK_V1 다른 캐릭터로 덮거나 비우기 전에는 백업을 남긴다
                            const names = (d) => (Array.isArray(d) ? d.filter(x => x && x.save).map(x => x.name).join('|') : '');
                            if (hasChar(acc.data) && names(acc.data) !== names(validData)) await bakSet(acc.data);
                            acc.data = validData; if (!acc.pwHash) { acc.pwHash = await hashPw(pw); delete acc.pw; } cacheAcc();
                            const saved = await dbSet('account:' + id, acc); out = saved ? { ok: true } : { ok: false, saveFailed: true, msg: '서버 저장에 실패했어요.' }; }
                        else out = { ok: false, msg: '계정을 확인하지 못했어요.' };
                    } else if (m.action === 'restore') { // ACCOUNT_LINK_V1 백업 캐릭터 복구(현재 캐릭터와 맞바꾼다)
                        if (acc && (await checkPw(acc, pw))) {
                            const bak = await bakGet();
                            if (hasChar(bak)) { const cur = acc.data; acc.data = bak; cacheAcc();
                                const saved = await dbSet('account:' + id, acc);
                                if (hasChar(cur)) await bakSet(cur);
                                out = { ok: true, data: acc.data, saveFailed: !saved }; }
                            else out = { ok: false, msg: '복구할 백업 캐릭터가 없어요.' };
                        } else out = { ok: false, msg: '계정을 확인하지 못했어요.' };
                    }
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
    } else if (url === '/events') { // WEBSOCKET_V1 옛 클라이언트·폴백용 SSE 유지
        res.writeHead(200, {
            'Content-Type': 'text/event-stream',
            'Cache-Control': 'no-cache',
            'Connection': 'keep-alive'
        });
        if (res.socket) res.socket.setNoDelay(true); // SERVER_OPT_V1 작은 프레임 지연 방지
        res.write('retry: 2000\n\n');
        const evId = new URLSearchParams(req.url.split('?')[1] || '').get('id');
        const conn = { kind: 'sse', id: evId ? String(evId).slice(0, 40) : null, raw: res };
        registerConn(conn);
        const cleanup = () => unregisterConn(conn);
        req.on('close', cleanup);
        res.on('error', cleanup);
    } else if ((req.method === 'GET' || req.method === 'HEAD') && (/^\/[A-Za-z0-9_.-]+\.(js|webp|png|jpg|mp3|webmanifest|ico)$/ /*PWA_V1*/.test(url) || url.startsWith('/assets/')) && url !== '/server.js') {
        // 그림·음악 팩 파일(pack1.js 등)과 assets/effects 이펙트 팩 정적 서빙
        let rel = path.basename(url);
        if (url.startsWith('/assets/')) {
            try { rel = decodeURIComponent(url.slice(1)); } catch (e) { res.writeHead(400); return res.end(); }
            if (!/\.(js|webp|png|jpg|mp3|json|html|txt)$/.test(rel)) { res.writeHead(404); return res.end(); }
        }
        const filePath = path.resolve(__dirname, rel);
        const rootDir = url.startsWith('/assets/') ? path.resolve(__dirname, 'assets') : path.resolve(__dirname);
        if (!filePath.startsWith(rootDir + path.sep)) { res.writeHead(403); return res.end(); }
        fs.stat(filePath, (err, st) => {
            if (err || !st.isFile()) { res.writeHead(404); return res.end(); }
            const etag = '"' + st.size + '-' + Math.floor(st.mtimeMs) + '"';
            // SERVER_OPT_V1 ?v= 버전 꼬리표가 붙은 팩은 내용이 바뀌면 주소가 바뀌므로 장기 캐시, 없으면 기존 재검증
            const cacheCtl = /[?&]v=/.test(req.url) ? 'public, max-age=31536000, immutable' : 'no-cache';
            if (req.headers['if-none-match'] === etag) { res.writeHead(304, { ETag: etag, 'Cache-Control': cacheCtl }); return res.end(); }
            const mime = { '.js': 'text/javascript; charset=utf-8', '.webp': 'image/webp', '.png': 'image/png', '.jpg': 'image/jpeg', '.mp3': 'audio/mpeg', '.json': 'application/json; charset=utf-8', '.html': 'text/html; charset=utf-8', '.txt': 'text/plain; charset=utf-8', '.webmanifest': 'application/manifest+json; charset=utf-8', '.ico': 'image/x-icon' }[path.extname(filePath)] || 'application/octet-stream';
            res.writeHead(200, { 'Content-Type': mime, 'Content-Length': st.size, ETag: etag, 'Cache-Control': cacheCtl });
            if (req.method === 'HEAD') return res.end();
            fs.createReadStream(filePath).pipe(res);
        });
    } else {
        res.writeHead(404); res.end();
    }
});
server.keepAliveTimeout = 65000; // SERVER_OPT_V1 잦은 POST 연결 재사용

// ===== WEBSOCKET_V1 WebSocket 업그레이드 (/ws?id=플레이어id) =====
server.on('upgrade', (req, socket, head) => {
    const url = req.url.split('?')[0];
    const key = req.headers['sec-websocket-key'];
    if (url !== '/ws' || !key) { socket.destroy(); return; }
    const accept = crypto.createHash('sha1')
        .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
    socket.write('HTTP/1.1 101 Switching Protocols\r\n'
        + 'Upgrade: websocket\r\nConnection: Upgrade\r\n'
        + 'Sec-WebSocket-Accept: ' + accept + '\r\n\r\n');
    socket.setNoDelay(true);
    const rawId = new URLSearchParams(req.url.split('?')[1] || '').get('id');
    const conn = { kind: 'ws', id: rawId ? String(rawId).slice(0, 40) : null,
                   raw: socket, buf: Buffer.alloc(0), frags: [], alive: true };
    registerConn(conn); monitor.wsConnects++;
    socket.on('data', chunk => wsHandleData(conn, chunk));
    const cleanup = () => unregisterConn(conn);
    socket.on('close', cleanup);
    socket.on('error', cleanup);
    socket.on('end', cleanup);
    if (head && head.length) wsHandleData(conn, head);
});
server.listen(PORT, () => console.log(`더월드 멀티 서버 실행 중: http://localhost:${PORT}`));
