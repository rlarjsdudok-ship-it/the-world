// 더월드 멀티플레이 서버 - game.html이 없으면 index.html을 게임으로 사용
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const zlib = require('zlib'); // AUDIT_FIX_V1 정적 파일 압축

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
const SERVER_VERSION = '2027-01-02-21';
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
             players: players.size, aiOnline: [...players.keys()].filter(k=>k.startsWith('ai_')).length, aiTotal: (typeof aiJoinedCount === 'function' ? aiJoinedCount() : 50), aiTarget: (typeof aiPopulationTarget === 'function' ? aiPopulationTarget() : 10), connections: clients.size, ws,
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
        if (conn.kind === 'ws') raw.write(frame.wsPing ? wsEncodeFrame(9, Buffer.alloc(0)) : (frame._wsBuf || (frame._wsBuf = wsEncodeFrame(1, Buffer.from(frame.ws, 'utf8'))))); // AUDIT_FIX_V1 인코딩 재사용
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
            conn.fragBytes = (conn.fragBytes || 0) + payload.length; // AUDIT_FIX_V1 조각 누적 상한
            if (conn.fragBytes > 262144) { dropConn(conn); return; }
            conn.frags.push(payload);
            if (fin) { conn.fragBytes = 0;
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
                      hp: st.hp || 0, maxHp: st.maxHp || 0, mp: st.mp || 0, maxMp: st.maxMp || 0, online: true, ai: !!st.ai, dead: !!st.dead }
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
    dungeon: { minX: 3900, maxX: 7340, minY: 4100, maxY: 6640 },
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
    const cap = mon.maxHp; // BOSS_HP_V1 스킬 상한 제거(보스·네임드 체력 3.5배), 한 타가 최대체력을 넘는 비정상 피해만 검증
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
function sendToStageNear(stage, event, obj, x, y, dist, exceptId) { // AUDIT_FIX_V1 화면 밖 전투 이벤트는 안 보낸다
    const set = stageMembers.get(stage); if (!set || !set.size) return;
    const frame = makeFrame(event, obj), droppable = DROPPABLE_EVENTS.has(event);
    for (const id of set) {
        if (exceptId && id === exceptId) continue;
        if (!id.startsWith('ai_')) { const pl = players.get(id);
            if (pl && pl.state && Math.hypot(pl.state.x - x, pl.state.y - y) > dist) continue; }
        sendFrameToPlayer(id, frame, droppable);
    }
}
function ensureWorldHost(stage, world, preferId) {
    const set = stageMembers.get(stage);
    const here = set ? [...set] : [];
    const humansHere = here.filter(x => !x.startsWith('ai_'));
    if (world.hostId && set && set.has(world.hostId) && !(String(world.hostId).startsWith('ai_') && humansHere.length)) return world.hostId; /*BOSS_SKILL_FIX_V1 AI 호스트면 사람에게 넘긴다*/ const next = (preferId && !preferId.startsWith('ai_') && set && set.has(preferId)) ? preferId : (humansHere[0] || preferId || null);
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
        return Math.round(52500 * g * (1 + Math.min(0.7, (st - 1) * 0.14)) * (1 + Math.min(0.42, ex * 0.035)) * (1 + Math.min(2.4, Math.max(0, st - 1) * 0.09)));
    }
    const zoneHp = { EAST: 0.72, SOUTH: 1, WEST: 1.45, NORTH: 2 }[m.zone] || 1;
    const late = Math.max(0, st - 7);
    let hp = Math.round(170 * (1.6 + Math.min(2.35, (st - 1) * 0.42)) * (1 + late * 0.008) * zoneHp * g);
    if (m.named || m.elite) hp = Math.round(hp * 13.125);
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
        // MONSTER_RESPAWN_FIX_V1 체력 0으로 씨앗이 오면 죽은 상태+리스폰 타이머로 등록한다.
        // (죽음이 아닌데 체력만 0이면 리스폰 타이머가 없어 영원히 안 살아났다)
        dead: hpRatio <= 0, respawnAt: hpRatio <= 0 ? Date.now() + (m.boss ? 30000 : 3500) : 0,
        killerId: null, deathVer: 0, ver: 0 };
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
            // MONSTER_RESPAWN_FIX_V1 어떤 경로로 죽었든(AI 처치 포함) 리스폰 타이머가 없으면 지금 건다
            if (!m.named && (m.dead || m.hp <= 0) && !m.respawnAt) { m.dead = true; m.hp = 0; m.respawnAt = now + (m.boss ? 30000 : 3500); }
            if (m.named && m.dead && m.respawnAt && now >= m.respawnAt) { world.monsters.delete(m.id); continue; } // NAMED_V1
            if (m.named && !m.dead && m.bornAt && now - m.bornAt > 600000) { world.monsters.delete(m.id); continue; } // AUDIT_FIX_V1 네임드 10분 만료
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
        hp: st.hp, maxHp: st.maxHp, buffs: st.buffs, ai: !!st.ai, dead: !!st.dead, partyId: playerParty.get(st.id) || null });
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
                stage: _stage, maxStage: Math.max(_stage, Math.min(30, +s.maxStage || _stage)), area: _area, // AI_POP_V1 도달한 최고 스테이지
                x: Math.max(-1000, Math.min(11000, _v.x)), y: Math.max(-1000, Math.min(11000, _v.y)),
                dir: DIR_SET.has(s.dir) ? s.dir : 'down',
                dir16: DIR16_SET.has(s.dir16) ? s.dir16 : (DIR_SET.has(s.dir) ? s.dir : 'down'),
                moving: !!s.moving, running: !!s.running, attacking: !!s.attacking,
                hp: Math.max(0, Math.min(1e12, +s.hp || 0)), maxHp: Math.max(0, Math.min(1e12, +s.maxHp || 0)),
                mp: Math.max(0, Math.min(1e12, +s.mp || 0)), maxMp: Math.max(0, Math.min(1e12, +s.maxMp || 0)),
                buffs: Array.isArray(s.buffs) ? s.buffs.slice(0, 8).map(b => String(b).slice(0, 24)) : [], dead: (+s.hp || 0) <= 0 /*AUDIT_FIX_V1*/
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
                let aliveNamed = 0; for (const mm of world.monsters.values()) if (mm.named && !mm.dead) aliveNamed++;
                if (mon && mon.named && !world.monsters.has(mon.id) && aliveNamed < 3) { mon.bornAt = Date.now(); // AUDIT_FIX_V1 네임드 상한·만료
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
                    sendToStageNear(stage, 'monsterHit', msg, mon.x, mon.y, 1300); // AUDIT_FIX_V1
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
                        || (!String(drop.ownerId).startsWith('ai_') && drop.partyId && myParty && drop.partyId === myParty)) // AI_LOOT_OWNER_V1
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
                for (const mid of party.members) if (mid !== id) { sendToPlayer(mid, 'partyEffect', msg);
                    const _ai = (typeof aiRoster !== 'undefined') ? aiRoster.get(mid) : null; // AI_DEATH_V1 파티 회복이 AI에게도 닿는다 (영혼이면 안 닿음)
                    if (_ai && _ai.online && !_ai.dead && msg.heal > 0) _ai.hp = Math.min(_ai.maxHp, _ai.hp + msg.heal); }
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
// AI_GROWTH_V1 AI도 노비스 Lv.1에서 시작해 전직하며 큰다.
// 1차 Lv.50, 2차 Lv.300, 3차 Lv.600에서 전직하고 레벨은 1로 돌아간다(플레이어와 같은 규칙).
const AI_JOB_TREE = {
  '노비스':['전사','마법사','사제','도적','궁수'],
  '전사':['버서커','팔라딘'],'마법사':['아크메이지','소서러'],'사제':['비숍','인퀴지터'],
  '도적':['어쌔신','섀도댄서'],'궁수':['스나이퍼','레인저'],
  '버서커':['블러드로드','데스브링어'],'팔라딘':['홀리나이트','템플러'],
  '아크메이지':['대현자','엘레멘탈로드'],'소서러':['보이드로드','카오스메이지'],
  '비숍':['대주교','세라핌'],'인퀴지터':['빛의집행자','화형집행자'],
  '어쌔신':['나이트블레이드','그림자군주'],'섀도댄서':['월영무희','팬텀댄서'],
  '스나이퍼':['데드아이','호크아이'],'레인저':['비스트마스터','윈드러너']};
const AI_ADVANCE_LEVEL = { '노비스':50 };
for (const j of AI_JOB_TREE['노비스']) AI_ADVANCE_LEVEL[j]=300;
for (const j of ['버서커','팔라딘','아크메이지','소서러','비숍','인퀴지터','어쌔신','섀도댄서','스나이퍼','레인저']) AI_ADVANCE_LEVEL[j]=600;
function aiTier(job){ if(job==='노비스')return 0; if(AI_JOB_TREE['노비스'].includes(job))return 1;
  return AI_ADVANCE_LEVEL[job]===600?2:3; }
function aiPathJob(ai,tier){ // AI마다 정해진 진로 (전직 전까지는 노비스로 보인다)
  const n=(parseInt(String(ai.id).slice(3),10)||1)-1;
  const first=AI_JOB_TREE['노비스'][n%5];
  if(tier<=1)return first;
  const second=AI_JOB_TREE[first][Math.floor(n/5)%2];
  if(tier===2)return second;
  return AI_JOB_TREE[second][Math.floor(n/10)%2];
}
function aiEquipScore(it){ if(!it||it.type!=='equip')return 0;
  return (it.atk||0)*2+(it.def||0)*1.5+(it.hp||0)/6+(it.mp||0)/4; }
function aiEquipPower(ai){ let v=0; for(const k in (ai.equip||{})) v+=aiEquipScore(ai.equip[k]); return v; }
const AI_NAMES = ['달빛검객','초코우유','바람타기','느긋한곰','별사탕','검은고양이','파도소리','민트초코','용감한감자','새벽이슬','불꽃놀이','구름빵','은하수','토끼발','청량한바람','모험가민준','힐러지망생','활잡이수아','마법소녀린','그림자발','단풍잎','바다거북','솜사탕','번개표범','고요한숲','루나틱','페퍼민트','돌격대장','유리구두','밤하늘별','초승달','바닐라라떼','검술연습중','포션부자','던전탐험가','보스사냥꾼','느린거북이','재빠른여우','황금사과','푸른용','적토마','하얀늑대','검은장미','봄바람','여름바다','가을단풍','겨울눈꽃','새싹모험가','베테랑고수','막내기사'];
const AI_MATS = ['슬라임 젤리','버섯 갓','꿀벌 꿀','뿔토끼 뿔','이슬 물방울','달팽이 껍질','개구리 다리','꽃요정 꽃잎','트렌트 나뭇가지','다람쥐 도토리','부엉이 깃털','늑대 송곳니','안개 결정','박쥐 날개','거미줄 실','위스프 불꽃','광석 조각','두더지 발톱','골렘 돌심장','전갈 독침','얼음 결정','설원늑대 털','펭귄 깃털','새끼용 비늘','해골 뼈','기사령 검조각','까마귀 깃털','가고일 돌날개','용암 젤리','불도마뱀 꼬리','마그마 핵','불사조 깃털','심연 눈알','그림자 조각','악마 뿔','공허 젤리','천사 깃털','빛 가루','유니콘 뿔','황금 조각','불정령 핵','물정령 핵','바람정령 핵','땅정령 핵'];
const AI_TOWN_POS = {1:[.5,.5],2:[.32,.38],3:[.68,.34],4:[.3,.66],5:[.7,.68],6:[.5,.3],7:[.34,.52],8:[.66,.52],9:[.5,.7],10:[.5,.42],11:[.5,.5],12:[.5,.36],13:[.36,.44],14:[.64,.62],15:[.42,.3],16:[.58,.68],17:[.5,.52],18:[.34,.36],19:[.66,.44],20:[.5,.64],21:[.5,.5],22:[.5,.36],23:[.36,.44],24:[.64,.62],25:[.42,.3],26:[.58,.68],27:[.5,.52],28:[.34,.36],29:[.66,.44],30:[.5,.64]};
const aiRoster = new Map(); // id -> ai 객체
let aiLoaded = false, aiLastAmbientAt = 0, aiLastInviteAt = Date.now() + 180000, aiSaveAt = 0;
function aiRand(a, b) { return a + Math.random() * (b - a); }
function aiPick(arr) { return arr[Math.floor(Math.random() * arr.length)]; }
function aiTown(stage) { const p = AI_TOWN_POS[stage] || [.5,.5];
    return { x: Math.round(2400 * Math.min(.6, Math.max(.4, p[0]))), y: 1000 + Math.round(2400 * Math.min(.64, Math.max(.36, p[1]))) }; }
function aiMaxHp(ai) { const tier=aiTier(ai.job); return Math.round(Math.min(1e12, 650 * Math.pow(2, ai.stage - 1) * (1 + ai.level / 90) * (1 + tier * 0.35) + aiEquipPower(ai) * 2)); }
function aiNextExp(level) { return Math.round(100 * Math.pow(level, 1.55)); }
function aiNewItem(ai) {
    const st = ai.stage, g = Math.pow(2, st - 1);
    if (Math.random() < 0.4) { const idx = Math.floor(Math.random() * 44);
        return { id: 'material_' + idx, name: AI_MATS[idx], type: 'material', category: 'material', rarity: 'common',
            stage: st, matIdx: idx, count: 1 + Math.floor(Math.random() * 5), price: Math.round(30 * g) }; }
    if (Math.random() < 0.35) return { id: 'potion_hp_' + st, name: '체력 물약', type: 'potion', category: 'potion',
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
        const id = 'ai_' + (i + 1);
        // AI_GROWTH_V1 옛 저장본(직업·레벨이 처음부터 높던 AI)은 노비스 Lv.1로 한 번 초기화한다.
        const s = (byId[id] && byId[id].growthV >= 2) ? byId[id] : {};
        const stage = Math.max(1, Math.min(30, s.stage || 1));
        const ai = { id, name: AI_NAMES[i], job: s.job || '노비스',
            level: Math.max(1, s.level || 1), exp: s.exp || 0, stage,
            totalLevel: Math.max(1, s.totalLevel || s.level || 1),
            equip: (s.equip && typeof s.equip === 'object') ? s.equip : {},
            gold: Math.max(0, s.gold != null ? s.gold : Math.round(aiRand(200, 800))),
            items: Array.isArray(s.items) ? s.items.slice(0, 24) : [],
            online: false, x: 1200, y: 2200, tx: 1200, ty: 2200, zone: 'TOWN', mode: 'town',
            hp: 1, mp: 100, maxMp: 100, dir16: 'down', moving: false,
            nextLoginAt: Date.now() + (i < 28 ? i * 700 : aiRand(20000, 150000)),
            logoutAt: 0, thinkAt: 0, atkAt: 0, skillAt: 0, chatAt: 0, seq: 0, kills: s.kills || 0,
            tradeOfferedFor: null, partyChatAt: 0, dead: false, reviveAt: 0, hurtAt: 0, invulnUntil: 0, potionAt: 0, deaths: s.deaths || 0,
            bonds: (s.bonds && typeof s.bonds === 'object') ? s.bonds : {}, companion: null, joined: !!s.joined }; // AI_POP_V1
        ai.maxHp = aiMaxHp(ai); ai.hp = ai.maxHp; // AI_GROWTH_V1 새 AI는 빈 가방·빈 장비로 시작한다
        aiRoster.set(id, ai);
        /*AI_ALWAYS_V1 서버가 자는 동안 지난 시간만큼 오프라인 성장을 따라잡는다 (최대 12시간, 실제의 1/3 속도, 레벨 상한 유지)*/
        if (s.savedAt) { const hrs = Math.min(12, Math.max(0, (Date.now() - s.savedAt) / 3600000));
            if (hrs > 0.05) { const kills = Math.round(hrs * 240); ai.kills += kills;
                ai.gold += Math.round(kills * 18 * Math.pow(2, ai.stage - 1));
                aiGainExp(ai, kills * Math.max(8, 30 * Math.pow(1.7, ai.stage - 1)) / 3); } }
    }
    // AI_POP_V1 예전에 추가된 새 AI(ai_51~)도 저장본에서 되살린다 (데이터 유지)
    for (const s of (Array.isArray(saved) ? saved : [])) {
        if (!s || !s.id || aiRoster.has(s.id)) continue;
        const stage = Math.max(1, Math.min(30, s.stage || 1));
        const ai = { id: s.id, name: s.name || '새싹모험가', job: s.job || '노비스',
            level: Math.max(1, s.level || 1), exp: s.exp || 0, stage,
            totalLevel: Math.max(1, s.totalLevel || s.level || 1),
            equip: (s.equip && typeof s.equip === 'object') ? s.equip : {},
            gold: Math.max(0, s.gold || 0), items: Array.isArray(s.items) ? s.items.slice(0, 24) : [],
            online: false, x: 1200, y: 2200, tx: 1200, ty: 2200, zone: 'TOWN', mode: 'town',
            hp: 1, mp: 100, maxMp: 100, dir16: 'down', moving: false,
            nextLoginAt: Date.now() + aiRand(5000, 60000), logoutAt: 0, thinkAt: 0, atkAt: 0, skillAt: 0, chatAt: 0, seq: 0,
            kills: s.kills || 0, tradeOfferedFor: null, partyChatAt: 0, dead: false, reviveAt: 0, hurtAt: 0, invulnUntil: 0, potionAt: 0,
            deaths: s.deaths || 0, bonds: (s.bonds && typeof s.bonds === 'object') ? s.bonds : {}, companion: null, joined: true };
        ai.maxHp = aiMaxHp(ai); ai.hp = ai.maxHp;
        aiRoster.set(s.id, ai);
    }
    // AI_POP_V1 처음 10명만 월드 AI로 둔다. 친밀도가 높은 AI(친구)부터, 그다음 많이 큰 AI 순.
    // 나머지 명단 데이터는 지우지 않고 잠들어 있다.
    if (![...aiRoster.values()].some(a => a.joined)) {
        const bondScore = a => Math.max(0, ...Object.values(a.bonds || {}).map(b => (b && b.score) || 0));
        [...aiRoster.values()].sort((x, y) => (bondScore(y) - bondScore(x)) || ((y.totalLevel || 1) - (x.totalLevel || 1)))
            .slice(0, 10).forEach((a, idx) => { a.joined = true; a.nextLoginAt = Date.now() + idx * 700; });
    }
    // AI_POP_V1 합류한 AI는 서버 시작 후 바로 차례로 접속한다
    [...aiRoster.values()].filter(a => a.joined).forEach((a, idx) => { if (a.nextLoginAt > Date.now() + 10000) a.nextLoginAt = Date.now() + idx * 700; });
    aiLoaded = true;
}
(async () => { try { aiMakeRoster(await dbGet('ai:players:v1')); } catch (e) { aiMakeRoster(null); } })();
/*AI_ALWAYS_V1 서버가 열려 있는 동안 AI가 계속 움직이도록 스스로 깨운다 (Render 수면 방지 보조)*/
/*AI_ALWAYS_V2 셀프핑: RENDER_EXTERNAL_URL이 없어도 알려진 배포 주소로 깨운다. 그래도 Render 무료 수면은 보장 못 한다(외부 요청이 없으면 잠들 수 있음).*/
const SELF_PING_URL = (process.env.RENDER_EXTERNAL_URL || process.env.SELF_PING_URL || 'https://the-world-1.onrender.com').replace(/\/$/, '');
setInterval(() => { try { fetch(SELF_PING_URL + '/health').catch(() => {}); } catch (e) {} }, 4 * 60 * 1000);
function aiPersist() {
    const data = [...aiRoster.values()].map(a => ({ id: a.id, name: a.name, joined: !!a.joined, growthV: 2, job: a.job, level: a.level, exp: Math.round(a.exp), // AI_POP_V1
        totalLevel: a.totalLevel || a.level, equip: a.equip || {},
        stage: a.stage, gold: Math.round(a.gold), items: a.items.slice(0, 24), kills: a.kills, deaths: a.deaths || 0,
        bonds: Object.fromEntries(Object.entries(a.bonds || {}).slice(0, 12)), savedAt: Date.now() })); /*AI_ALWAYS_V1*/
    persistSoon('ai:players:v1', () => data);
}

// ===== AI_FRIEND_V1 혼자 해도 외롭지 않게: 친밀도·기억·동행·선물·먼저 말 걸기 =====
// AI마다 사람 이름별 친밀도를 DB에 저장한다. 대화·파티·거래·선물로 오르고,
// 친해지면 먼저 인사하고, 안부를 묻고, 따라다니며 같이 싸우고, 선물을 준다.
const aiHumanWatch = new Map(); // humanId -> {name,level,stage,dead,lastChat,seenAt}
let aiLastCheckinAt = 0, aiLastAiTalkAt = 0;
function aiBond(ai, name) {
    if (!ai.bonds) ai.bonds = {};
    if (!ai.bonds[name]) { const keys = Object.keys(ai.bonds); // AUDIT_FIX_V1 친밀도 상한
        if (keys.length >= 50) { keys.sort((a, b) => (ai.bonds[a].score || 0) - (ai.bonds[b].score || 0)); delete ai.bonds[keys[0]]; }
        ai.bonds[name] = { score: 0, chats: 0, gifts: 0, party: 0, first: Date.now(), last: 0, facts: {} }; }
    return ai.bonds[name];
}
function aiBondLevel(score) {
    return score >= 250 ? '단짝' : score >= 140 ? '절친' : score >= 70 ? '가까운 친구'
        : score >= 30 ? '친구' : score >= 10 ? '아는 사이' : '낯선 사이';
}
function aiBondAdd(ai, name, pts, quiet) {
    if (!name) return null;
    const b = aiBond(ai, name), before = aiBondLevel(b.score);
    b.score = Math.max(0, Math.min(999, b.score + pts)); b.last = Date.now();
    const after = aiBondLevel(b.score);
    if (!quiet && before !== after && b.score >= 30 && ai.online)
        setTimeout(() => { if (ai.online) aiSay(ai, name + ' 우리 이제 ' + after + '야! 앞으로도 같이 하자'); }, 1800);
    return b;
}
function aiBestFriend(name) {
    let best = null, bs = -1;
    for (const a of aiRoster.values()) { if (!a.online || a.dead) continue;
        const sc = (a.bonds && a.bonds[name]) ? a.bonds[name].score : 0;
        if (sc > bs) { bs = sc; best = a; } }
    return best;
}
function aiCompanionHuman(ai) {
    if (!ai.companion) return null;
    const p = players.get(ai.companion.humanId);
    if (!p || !p.state || p.state.stage == null) { ai.companion = null; return null; }
    return p;
}
function aiGiftToHuman(ai, humanId, humanName) {
    const b = aiBond(ai, humanName), now = Date.now();
    if (now - (b.lastGift || 0) < 600000)
        return '선물은 방금 줬잖아 ㅋㅋ 조금 이따 또 줄게';
    const human = players.get(humanId);
    if (!human || !human.state) return '너 어디 있어? 가까이 오면 선물 줄게';
    const world = worlds.get(human.state.stage);
    if (!world) return '여기서는 선물을 못 줘 마을이나 사냥터에서 줘';
    let item = ai.items.find(it => it.type === 'potion') || ai.items.find(it => it.type === 'material');
    if (item) { item = { ...item, count: 1 };
        const src = ai.items.find(it => it.id === item.id && it.type !== 'equip');
        if (src && --src.count <= 0) ai.items = ai.items.filter(it => it !== src);
    } else item = { id: 'potion_hp_' + human.state.stage, name: '체력 물약', type: 'potion', category: 'potion',
        rarity: 'common', stage: human.state.stage, count: 1 + (b.score >= 70 ? 2 : 0),
        healHp: Math.round(300 * Math.pow(2, human.state.stage - 1)), price: 120 };
    const drop = { dropId: 'd' + (++dropSeq), x: Math.round(human.state.x + aiRand(-30, 30)),
        y: Math.round(human.state.y + aiRand(10, 40)), category: item.category || item.type,
        rarity: item.rarity || 'common', rarityLabel: item.rarity || 'common',
        color: '#f472b6', beam: 'rgba(244,114,182,0.95)', item, ownerId: humanId, partyId: null,
        freeAt: now + 20000, expiresAt: now + 120000 };
    world.drops.set(drop.dropId, drop);
    sendToStage(human.state.stage, 'lootSpawn', { stage: human.state.stage, drops: [{ dropId: drop.dropId,
        x: drop.x, y: drop.y, category: drop.category, rarity: drop.rarity, rarityLabel: drop.rarityLabel,
        color: drop.color, beam: drop.beam, item: drop.item, ownerId: humanId, partyId: null, freeAt: drop.freeAt }] });
    b.lastGift = now; b.gifts = (b.gifts || 0) + 1;
    aiBondAdd(ai, humanName, 3, true);
    return '선물이야! 발밑에 ' + item.name + ' 떨어뜨렸어 주워가';
}
function aiFriendSay(name, lines, stage) {
    const friend = aiBestFriend(name);
    const same = [...aiRoster.values()].filter(a => a.online && !a.dead && a.stage === stage);
    const ai = (friend && (friend.bonds[name] || {}).score >= 10) ? friend : (same.length ? aiPick(same) : friend);
    if (!ai) return null;
    aiSendHuman(ai, aiPick(lines));
    aiBondAdd(ai, name, 1, true);
    return ai;
}
function aiFriendTick(now) {
    const humans = aiHumans();
    const seen = new Set();
    for (const h of humans) {
        const st = h.state; if (!st || !st.name) continue;
        seen.add(st.id);
        const w = aiHumanWatch.get(st.id);
        if (!w) {
            aiHumanWatch.set(st.id, { name: st.name, level: st.level || 1, stage: st.stage,
                dead: (st.hp || 1) <= 0, lastChat: now, seenAt: now });
            // 접속 인사: 친한 AI가 먼저 반긴다
            setTimeout(() => { if (players.has(st.id)) {
                const f = aiBestFriend(st.name), sc = f && f.bonds[st.name] ? f.bonds[st.name].score : 0;
                const kstH = new Date(Date.now() + 9 * 3600000).getUTCHours();
                const greet = kstH < 6 ? '새벽인데 안 자고 왔네' : kstH < 11 ? '좋은 아침' : kstH < 18 ? '왔어' : '저녁에 왔네';
                aiFriendSay(st.name, sc >= 70
                    ? [st.name + ' 왔구나 보고 싶었어', greet + ' ' + st.name + ' 오늘도 같이 하자', st.name + '이다! 기다렸어']
                    : sc >= 30 ? [st.name + ' 하이 오늘 뭐 할 거야', greet + ' ' + st.name + ' 같이 사냥할까']
                    : [st.name + ' 하이 처음 보네 같이 사냥할래', '안녕 ' + st.name + ' 나랑 파티할래'], st.stage);
            } }, aiRand(2500, 5000));
            continue;
        }
        if ((st.level || 1) > w.level) { // 레벨업 축하
            aiFriendSay(st.name, ['레벨업 축하해 Lv.' + st.level + ' 됐네', '오 Lv.' + st.level + ' 대단한데',
                '축하해 이 기세로 전직까지 가자'], st.stage);
            const f = aiBestFriend(st.name); if (f) aiBondAdd(f, st.name, 2, true);
        }
        if (st.stage > w.stage)
            aiFriendSay(st.name, ['ST.' + st.stage + ' 올라왔네 축하해', '새 스테이지다 조심해서 사냥하자'], st.stage);
        const isDead = (st.hp || 1) <= 0;
        if (isDead && !w.dead)
            aiFriendSay(st.name, ['헐 죽었어? 괜찮아 마을에서 보자', '아이고 부활하면 내가 옆에 있을게',
                '괜찮아 나도 자주 죽어 같이 다시 가자'], st.stage);
        w.level = st.level || w.level; w.stage = st.stage; w.dead = isDead; w.name = st.name;
        // 한참 조용하면 안부를 묻는다 (외롭지 않게)
        if (now - w.lastChat > 300000 && now - aiLastCheckinAt > 240000 && now - w.seenAt > 300000) {
            aiLastCheckinAt = now; w.lastChat = now;
            aiFriendSay(st.name, ['조용하네 뭐 하고 있어', '심심하면 나랑 보스 갈래', '사냥 잘 돼? 도움 필요하면 말해',
                '아까부터 말 없네 괜찮아?', '같이 마을 구경 갈래?'], st.stage);
        }
    }
    for (const id of [...aiHumanWatch.keys()]) if (!seen.has(id)) aiHumanWatch.delete(id);
    for (const [cid, cv] of aiConvos) if (now - cv.lastAt > 3600000) aiConvos.delete(cid); // AUDIT_FIX_V1
    // AI끼리 수다: 세상이 살아 있게
    if (humans.length && now - aiLastAiTalkAt > 110000 && Math.random() < 0.5) {
        aiLastAiTalkAt = now;
        const on = [...aiRoster.values()].filter(a => a.online && !a.dead);
        if (on.length >= 2) {
            const a = aiPick(on);
            const others = on.filter(x => x !== a && x.stage === a.stage);
            const b = others.length ? aiPick(others) : aiPick(on.filter(x => x !== a));
            if (b) {
                const talks = [
                    [a.name + ' 너 장비 새로 맞췄어?', '응 주워서 갈아입었어 어때'],
                    ['나 방금 네임드 봤어', '헐 잡았어? 경험치 5배잖아'],
                    ['오늘 드랍 운 어때', '재료만 잔뜩 나왔어 ㅋㅋ'],
                    ['보스 갈 사람 구해', '나 갈게 물약만 챙기고'],
                    ['너 전직 언제 해', '레벨 조금만 더 올리면 돼'],
                    ['마을 샘에서 쉬는 중', '나도 체력 채우러 갈게'],
                    ['북쪽 몬스터 진짜 세더라', '장판만 잘 피하면 할 만해'],
                    ['거래할 재료 있어?', '응 마을에서 보자']];
                const t = aiPick(talks);
                aiSay(a, t[0]);
                setTimeout(() => { if (b.online) aiSay(b, t[1]); }, aiRand(2200, 4200));
            }
        }
    }
}
let _aiHumansCache = { at: 0, list: [] };
function aiHumans() { const now = Date.now(); // AUDIT_FIX_V1 틱당 수백 번 전체 스캔 방지
    if (now - _aiHumansCache.at < 100) return _aiHumansCache.list;
    const out = []; for (const [id, p] of players) if (!id.startsWith('ai_')) out.push(p);
    _aiHumansCache = { at: now, list: out }; return out; }
// AI_LEVEL_CAP_V1 AI는 접속 중인 사람 중 가장 높은 레벨보다 높아질 수 없다.
// 사람이 없을 때는 마지막으로 본 사람 레벨을 상한으로 유지한다.
let aiHumanLevelCap = 0;
function aiLevelCap() {
    let cap = 0;
    for (const p of aiHumans()) cap = Math.max(cap, Math.floor(p.state.level) || 0);
    if (cap > 0) aiHumanLevelCap = cap;
    return aiHumanLevelCap || 9999;
}
function aiClampLevel(ai) {
    const cap = aiLevelCap();
    if (ai.level > cap) { ai.level = cap; ai.exp = Math.min(ai.exp, Math.max(0, aiNextExp(cap) - 1));
        ai.maxHp = aiMaxHp(ai); ai.hp = Math.min(ai.hp, ai.maxHp); }
    return cap;
}
// AI_DEATH_V1 AI도 죽는다: 영혼 5초 -> 마을 부활(체력 60%·마나 전부·무적 3초), 경험치 10% 손실.
function aiDie(ai, now) {
    if (ai.dead) return;
    ai.dead = true; ai.hp = 0; ai.moving = false; ai.reviveAt = now + 5000; ai.deaths = (ai.deaths || 0) + 1;
    ai.exp = Math.floor(ai.exp * 0.9);
    if (aiHumans().length) aiSay(ai, aiPick(['쓰러졌어요... 마을로 돌아갈게요','아... 죽었어요. 마을에서 부활할게요','영혼이 됐어요, 5초 뒤 마을로 가요']));
    aiSyncState(ai);
}
function aiRevive(ai, now) {
    const t = aiTown(ai.stage);
    ai.dead = false; ai.x = t.x + aiRand(-120, 120); ai.y = t.y + aiRand(-80, 120);
    ai.tx = ai.x; ai.ty = ai.y; ai.mode = 'town'; ai.zone = 'TOWN'; ai.moving = false;
    ai.maxHp = aiMaxHp(ai); ai.hp = Math.round(ai.maxHp * 0.6); ai.mp = ai.maxMp;
    ai.invulnUntil = now + 3000; ai.thinkAt = now + aiRand(3000, 7000);
    if (aiHumans().length && Math.random() < 0.5) aiSay(ai, '마을에서 부활했어요!');
    aiSyncState(ai);
}
function aiHurt(ai, pct, now) {
    if (ai.dead || now < (ai.invulnUntil || 0)) return;
    ai.hp -= ai.maxHp * pct;
    if (ai.hp <= 0) aiDie(ai, now);
}
function aiSay(ai, text) {
    // AI_CHAT_V4 혼잣말·알림 채팅도 말투에 맞게 (반말인 애는 반말로)
    try { const per = (typeof aiPersona === 'function') ? aiPersona(ai) : null;
      if (per && per.polite === 0) text = String(text)
        .replace(/했어요/g,'했어').replace(/됐어요/g,'됐어').replace(/이에요/g,'이야').replace(/예요/g,'야')
        .replace(/해요/g,'해').replace(/돼요/g,'돼').replace(/가요/g,'가').replace(/봐요/g,'봐')
        .replace(/주세요/g,'줘').replace(/세요/g,'').replace(/네요/g,'네').replace(/군요/g,'군')
        .replace(/어요/g,'어').replace(/아요/g,'아').replace(/죠/g,'지').replace(/까요/g,'까');
    } catch(e) {}
    sendToClients(makeFrame('chat', { id: ai.id, name: ai.name, text: String(text).slice(0, 80) }));
    ai.chatAt = Date.now();
}
function aiLogin(ai, now) {
    const t = aiTown(ai.stage);
    aiClampLevel(ai); ai.dead = false; ai.reviveAt = 0;
    ai.online = true; ai.x = t.x + aiRand(-160, 160); ai.y = t.y + aiRand(-120, 160);
    ai.tx = ai.x; ai.ty = ai.y; ai.mode = 'town'; ai.zone = 'TOWN';
    ai.maxHp = aiMaxHp(ai); ai.hp = ai.maxHp; ai.mp = ai.maxMp = Math.round(200 * Math.pow(1.6, ai.stage - 1));
    ai.logoutAt = now + aiRand(8, 35) * 60000; ai.thinkAt = now + aiRand(1500, 6000);
    players.set(ai.id, { lastSeen: now, _frag: null, _dirty: true, state: { id: ai.id } });
    stageIndexAdd(ai.stage, ai.id); aiSyncState(ai); listDirty = true;
    const friendHuman = aiHumans().find(h => h.state && ai.bonds && ai.bonds[h.state.name] && ai.bonds[h.state.name].score >= 30);
    if (friendHuman) setTimeout(() => { if (ai.online) aiSay(ai, friendHuman.state.name + ' 나 왔어! 보고 싶었어'); }, aiRand(1500, 4000));
    else if (aiHumans().length && Math.random() < 0.35) setTimeout(() => { if (ai.online) aiSay(ai, aiPick(['안녕하세요~','접속했어요! 오늘도 사냥 가볼까요','하이하이','다들 뭐 잡고 있어요?','마을에 왔어요'])); }, aiRand(2000, 9000));
}
function aiLogout(ai, now) {
    const byeHuman = aiHumans().find(h => h.state && ai.bonds && ai.bonds[h.state.name] && ai.bonds[h.state.name].score >= 30);
    if (byeHuman) aiSay(ai, byeHuman.state.name + ' 나 먼저 나갈게 다음에 또 하자');
    if (playerParty.has(ai.id)) removeFromParty(ai.id, ai.name + '님이 접속을 종료했어요');
    const ts = tradeSessions.get(tradeByPlayer.get(ai.id));
    if (ts) cancelTradeSession(ts, '상대 접속이 끊겨 교환이 취소됐어요. 올린 아이템은 돌려받았어요', ai.id);
    players.delete(ai.id); stageIndexRemove(ai.stage, ai.id); authByPlayer.delete(ai.id);
    ai.online = false; ai.moving = false; ai.nextLoginAt = now + aiRand(2, 18) * 60000; listDirty = true;
}
function aiSyncState(ai) {
    aiClampLevel(ai);
    const pl = players.get(ai.id); if (!pl) return;
    const st = pl.state;
    const nv = { id: ai.id, name: ai.name, job: ai.job, level: ai.level, stage: ai.stage, area: 'world',
        x: Math.round(ai.x), y: Math.round(ai.y), dir16: ai.dir16, moving: ai.moving, running: ai.moving,
        hp: Math.round(ai.hp), maxHp: ai.maxHp, mp: Math.round(ai.mp), maxMp: ai.maxMp, buffs: st.buffs || [], ai: true, dead: !!ai.dead };
    // AUDIT_FIX_V1 값이 바뀐 AI만 방송 대상으로 표시 (안 움직이면 목록 방송 생략이 살아난다)
    let changed = false;
    for (const k in nv) if (st[k] !== nv[k]) { changed = true; break; }
    Object.assign(st, nv);
    pl.lastSeen = Date.now();
    if (changed) { pl._dirty = true; listDirty = true; }
}
function aiDir16(dx, dy) {
    const names = ['right','right-down','down-right','down-right-soft','down','down-left-soft','down-left','left-down',
        'left','left-up','up-left','up-left-soft','up','up-right-soft','up-right','right-up'];
    let a = Math.atan2(dy, dx); if (a < 0) a += Math.PI * 2;
    return names[Math.round(a / (Math.PI * 2) * 16) % 16];
}
// AI_GROWTH_V1 아이템을 주우면 더 좋은 장비는 바로 갈아입는다.
function aiPickupItem(ai, item) {
    if (!item) return;
    if (item.type === 'equip' && item.slot) {
        const cur = ai.equip[item.slot];
        if (!cur || aiEquipScore(item) > aiEquipScore(cur)) {
            if (cur && ai.items.length < 24) ai.items.push(cur);
            ai.equip[item.slot] = item;
            ai.maxHp = aiMaxHp(ai); ai.hp = Math.min(ai.hp + (item.hp || 0), ai.maxHp);
            if (aiHumans().length && Math.random() < 0.35)
                aiSay(ai, aiPick(['오, 장비 바꿨어요! ','새 장비 먹었어요! ','이거 더 좋네요, 갈아입을게요 ']) + item.name);
            return;
        }
    }
    const stack = ai.items.find(it => it.id === item.id && it.type !== 'equip');
    if (stack) stack.count = (stack.count || 1) + (item.count || 1);
    else if (ai.items.length < 24) ai.items.push(item);
    else if (item.type === 'material') ai.gold += (item.price || 10) * (item.count || 1); // 가방이 차면 재료는 팔아버린다
}
function aiEquipBest(ai) { // 마을에서 가방 정리: 슬롯마다 제일 좋은 장비 착용
    for (const it of [...ai.items]) if (it.type === 'equip' && it.slot) {
        const cur = ai.equip[it.slot];
        if (!cur || aiEquipScore(it) > aiEquipScore(cur)) {
            ai.items = ai.items.filter(x => x !== it);
            if (cur) ai.items.push(cur);
            ai.equip[it.slot] = it;
        }
    }
    ai.maxHp = aiMaxHp(ai); ai.hp = Math.min(ai.hp, ai.maxHp);
}
// AI_GROWTH_V1 전직: 레벨 1로 돌아가고 직업이 바뀐다. 스테이지 진행은 누적 레벨 기준.
function aiTryAdvance(ai) {
    const need = AI_ADVANCE_LEVEL[ai.job];
    if (!need || ai.level < need) return false;
    const tier = aiTier(ai.job) + 1;
    ai.job = aiPathJob(ai, tier);
    ai.level = 1; ai.exp = 0;
    ai.maxHp = aiMaxHp(ai); ai.hp = ai.maxHp; ai.mp = ai.maxMp;
    if (aiHumans().length) aiSay(ai, '전직했어요! 이제 ' + ai.job + '예요 🎉 Lv.1부터 다시 키워요');
    aiSyncState(ai);
    return true;
}
function aiGainExp(ai, amount) {
    if (ai.dead) return;
    const cap = aiClampLevel(ai);
    ai.exp += amount;
    while (ai.level < cap && ai.exp >= aiNextExp(ai.level)) { ai.exp -= aiNextExp(ai.level); ai.level++;
        ai.totalLevel = (ai.totalLevel || 1) + 1;
        ai.maxHp = aiMaxHp(ai); ai.hp = ai.maxHp;
        if (aiTryAdvance(ai)) break;
        if (aiHumans().length && Math.random() < 0.25) aiSay(ai, '레벨업! Lv.' + ai.level + ' 됐어요 🎉');
        if ((ai.totalLevel || 1) > ai.stage * 42 && ai.stage < 30 && Math.random() < 0.5) { ai.stage++;
            if (aiHumans().length) aiSay(ai, '보스 잡고 ST.' + ai.stage + '로 올라가요!'); }
    }
    aiTryAdvance(ai);
    if (ai.level >= cap) ai.exp = Math.min(ai.exp, Math.max(0, aiNextExp(cap) - 1)); // AI_LEVEL_CAP_V1 상한에서는 경험치도 쌓이지 않는다
}
function aiHuntSpot(ai) {
    // AI_SOLO_V1 파티 아닌 AI는 자기 구역에서 사냥한다. 같은 사냥터 중심에
    // 전원이 몰리면 따라다니는 것처럼 보이므로 AI마다 자리를 넓게 흩뜨리고,
    // 사람과 파티가 아니면 사람 근처(460px 안) 자리는 고르지 않는다.
    const t = aiTown(ai.stage);
    const zones = { EAST: [680, 0], SOUTH: [0, 680], WEST: [-680, 0], NORTH: [0, -680], TOWN: [0, 0] };
    const z = zones[ai.zone] || [0, 0];
    const n = parseInt(String(ai.id).slice(3), 10) || 1;
    const town = ai.zone === 'TOWN';
    const spreadX = ((n * 197) % 841) - 420, spreadY = ((n * 311) % 841) - 420;
    const humans = aiPartyHuman(ai) ? [] : aiHumans().filter(h => h.state.stage === ai.stage);
    for (let tries = 0; tries < 8; tries++) {
        ai.tx = Math.max(180, Math.min(2220, t.x + z[0] + (town ? spreadX / 2 : spreadX) + aiRand(-170, 170)));
        ai.ty = Math.max(180, Math.min(3220, t.y + z[1] + (town ? spreadY / 2 : spreadY) + aiRand(-170, 170)));
        if (town || !humans.length) break;
        if (humans.every(h => Math.hypot(h.state.x - ai.tx, h.state.y - ai.ty) > 460)) break;
    }
    if (!town) { // AI_GATE_FIX_V1 사냥 자리가 마을 안이면 성벽 밖으로 밀어낸다
        for (let k = 0; k < 12 && aiInTown(ai.stage, ai.tx, ai.ty); k++) {
            ai.tx = Math.max(180, Math.min(2220, ai.tx + (z[0] ? Math.sign(z[0]) * 110 : 0)));
            ai.ty = Math.max(180, Math.min(3220, ai.ty + (z[1] ? Math.sign(z[1]) * 110 : 0)));
        }
    }
    ai.anchorX = ai.tx; ai.anchorY = ai.ty; // AI_SOLO_V1 자기 구역 중심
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

/*AI_SKILL_FIX_V1 AI 직업·레벨에 맞는 실제 스킬 id/이름 (클라이언트 JOB_SKILLS와 같은 표)*/
const AI_SKILLS = {"노비스":[["stone_throw","조약돌 투척","focused",1],["power_strike","힘찬 이연참","focused",5]],"전사":[["warrior_spin","전장 선풍참","knockback",1],["warrior_slam","철벽 진동","aoe",5],["skill300_010","강철사자 소용돌이참","aoe",10],["skill300_011","투지 도약","dash",15],["skill300_012","강철 사슬 속박","focused",20],["skill300_013","검날 진동","knockback",25],["skill300_014","기사 심판","execute",30],["skill300_015","승리 대지파동","knockback",35],["skill300_016","대지 내려찍기","aoe",40],["skill300_017","방패 낙하비","aoe",43],["skill300_018","강철 검기","focused",46],["skill300_019","함성 전장의 가호","buff",50]],"버서커":[["berserk_blood","선혈 흡혈","drain",1],["berserk_execute","핏빛늑대 단죄","execute",21],["extra_버서커_2","피바람 해일","aoe",41],["skill300_060","혈투 선풍무","aoe",61],["skill300_061","광전 돌격","dash",81],["skill300_062","야수 연참","focused",101],["skill300_063","분노 해일","knockback",121],["skill300_064","화산 최후의 일격","execute",141],["skill300_065","광기 파동","knockback",161],["skill300_066","용암 지면 질주","focused",181],["skill300_067","전고 강림비","aoe",201],["skill300_068","광란 검기","focused",221],["skill300_069","붉은바람 함성","buff",241],["skill300_070","붉은달 연쇄습격","focused",261],["skill300_071","투귀 심판","aoe",281]],"팔라딘":[["paladin_judgement","새벽 빛비","aoe",1],["paladin_aegis","성검 은총","buff",21],["extra_팔라딘_2","태양 성역 낙하","aoe",41],["skill300_072","백마 심판","aoe",61],["skill300_073","천사 축복비","aoe",81],["skill300_074","성역 축복","heal",101],["skill300_075","빛의창 축복파동","aoe",121],["skill300_076","성기사 성광탄","focused",141],["skill300_077","축복 성역","heal",161],["skill300_078","새벽종 축복연쇄","focused",181],["skill300_079","황금사자 성역 질주","focused",201],["skill300_080","빛의문 성광파동","aoe",221],["skill300_081","수호 심판","aoe",241],["skill300_082","여명 축복비","aoe",261],["skill300_083","황금방패 회복의 빛","buff",281]],"마법사":[["mage_fireball","화염 폭발탄","focused",1],["mage_blizzard","아이스 스톰","aoe",5],["skill300_050","아이스 스피어","focused",10],["skill300_051","프로스트 웨이브","aoe",15],["skill300_052","라이트닝 노바","aoe",20],["skill300_053","연쇄 번개","focused",25],["skill300_054","용암 강타","aoe",30],["skill300_055","마력 회복진","buff",35],["skill300_056","대지 가시 파동","focused",40],["skill300_057","윈드 블레이드","focused",43],["skill300_058","그래비티 필드","aoe",46],["skill300_059","용암 비","aoe",50]],"아크메이지":[["arch_meteor","운석 소나기","aoe",1],["arch_arcane","비전 마력탄","focused",21],["extra_아크메이지_2","뇌전 연쇄낙뢰","focused",41],["skill300_084","원소 비전탄","focused",61],["skill300_085","별자리 강림비","aoe",81],["skill300_086","시간 비전파동","aoe",101],["skill300_087","얼음용 연쇄낙뢰","focused",121],["skill300_088","화염불사조 심판","aoe",141],["skill300_089","중력 비전 결계","buff",161],["skill300_090","천공 대지 습격","focused",181],["skill300_091","마력 연발","focused",201],["skill300_092","대마법 폭풍","aoe",221],["skill300_093","무지개룬 소나기","aoe",241],["skill300_094","현자 질주","dash",261],["skill300_095","우주 원소 낙하","aoe",281]],"소서러":[["sorc_void","검은태양 흡혈","drain",1],["sorc_collapse","공허 단죄","execute",21],["extra_소서러_2","심연 비전파동","aoe",41],["skill300_096","차원 비전탄","focused",61],["skill300_097","혼돈 강림비","aoe",81],["skill300_098","어둠 비전파동","aoe",101],["skill300_099","심연꽃 연쇄낙뢰","focused",121],["skill300_100","심연수호 심판","aoe",141],["skill300_101","그림자 비전 결계","buff",161],["skill300_102","별의잔해 대지 습격","focused",181],["skill300_103","차원문 연발","focused",201],["skill300_104","뒤틀린달 폭풍","aoe",221],["skill300_105","무한 소나기","aoe",241],["skill300_106","흑월 질주","dash",261],["skill300_107","망각 원소 낙하","aoe",281]],"사제":[["priest_heal","여명의 성가","buff",1],["priest_hammer","축복의 종소리","buff",5],["skill300_020","천사깃털 성역 낙하","aoe",10],["skill300_021","성좌 성광 구슬 연발","focused",15],["skill300_022","자비 축복비","aoe",20],["skill300_023","성역 와류","aoe",25],["skill300_024","등불 성광탄","focused",30],["skill300_025","수호의 방벽","buff",35],["skill300_026","성뢰 연쇄","focused",40],["skill300_027","백사자 돌격","focused",43],["skill300_028","성무 안개","aoe",46],["skill300_029","빛의 화살","focused",50]],"비숍":[["bishop_grace","달빛 축복","heal",1],["bishop_sanctuary","빛의연꽃 빛의 파동","aoe",21],["extra_비숍_2","성정 가호","heal",41],["skill300_108","달의왕관 심판","aoe",61],["skill300_109","여신 축복비","aoe",81],["skill300_110","은빛종 축복","heal",101],["skill300_111","성배 축복파동","aoe",121],["skill300_112","천사 성광탄","focused",141],["skill300_113","새벽비둘기 성역","heal",161],["skill300_114","성수 축복연쇄","focused",181],["skill300_115","은하수 성역 질주","focused",201],["skill300_116","축복 성광파동","aoe",221],["skill300_117","성역 심판","aoe",241],["skill300_118","은총 축복비","aoe",261],["skill300_119","백장미 회복의 빛","buff",281]],"인퀴지터":[["inq_pyre","화형 잿비","aoe",1],["inq_trial","빛의족쇄 단죄","execute",21],["extra_인퀴지터_2","심판 성역 낙하","aoe",41],["skill300_120","죄인 심판","aoe",61],["skill300_121","불꽃십자가 화염비","aoe",81],["skill300_122","황금망치 잿불 가호","heal",101],["skill300_123","붉은인장 축복파동","aoe",121],["skill300_124","재판 성광탄","focused",141],["skill300_125","사형 잿불 가호","heal",161],["skill300_126","화염왕관 축복연쇄","focused",181],["skill300_127","죄의눈 성역 질주","focused",201],["skill300_128","단죄 성광파동","aoe",221],["skill300_129","심문 심판","aoe",241],["skill300_130","화염 심판비","aoe",261],["skill300_131","잿불 심판의 가호","buff",281]],"도적":[["thief_ambush","단검 암습","dash",1],["thief_poison","독무 암흑파동","aoe",5],["skill300_040","연기 급습","dash",10],["skill300_041","그림자 최후의 일격","execute",15],["skill300_042","그림자박쥐 검무","aoe",20],["skill300_043","독침 암기","focused",25],["skill300_044","검은고양이 그림자 질주","focused",30],["skill300_045","밤의열쇠 연쇄습격","focused",35],["skill300_046","독꽃 암흑파동","aoe",40],["skill300_047","까마귀 돌진참","dash",43],["skill300_048","가시 연속검격","focused",46],["skill300_049","은신 독비","aoe",50]],"어쌔신":[["assassin_kill","암살표식 처형","execute",1],["assassin_clone","그림자 암흑 질주","focused",21],["extra_어쌔신_2","검은연막 급습","dash",41],["skill300_132","그림자늑대 암살","dash",61],["skill300_133","피의실 처형","execute",81],["skill300_134","암야 난무","aoe",101],["skill300_135","달빛낫 투척","focused",121],["skill300_136","독사 암흑 질주","focused",141],["skill300_137","검은나비 연쇄일격","focused",161],["skill300_138","독장미 그림자파동","aoe",181],["skill300_139","분신 돌진참","dash",201],["skill300_140","밤그림자 이연참","focused",221],["skill300_141","달그림자 암기비","aoe",241],["skill300_142","독침 환영","buff",261],["skill300_143","암살자 그림자 강타","aoe",281]],"섀도댄서":[["shadow_moon","달빛 검무","knockback",1],["shadow_blade","그림자나비 그림자 일격","dash",21],["extra_섀도댄서_2","환영 연무","aoe",41],["skill300_144","달가면 암살","dash",61],["skill300_145","밤꽃 처형","execute",81],["skill300_146","은빛 난무","aoe",101],["skill300_147","그림자꽃 투척","focused",121],["skill300_148","그림자등불 암흑 질주","focused",141],["skill300_149","환영거울 연쇄일격","focused",161],["skill300_150","밤의장미 그림자파동","aoe",181],["skill300_151","별빛부채 돌진참","dash",201],["skill300_152","부채 이연참","focused",221],["skill300_153","월영 암기비","aoe",241],["skill300_154","달빛실 환영","buff",261],["skill300_155","나비 그림자 강타","aoe",281]],"궁수":[["archer_pierce","맹독 화살","focused",1],["archer_rain","삼연 속사","focused",5],["skill300_030","바람결 관통 화살","focused",10],["skill300_031","청뢰 사슬화살","focused",15],["skill300_032","은빛 매 소환","focused",20],["skill300_033","덫줄 화살","focused",25],["skill300_034","태양씨앗 연사","focused",30],["skill300_035","돌풍 나선 화살","focused",35],["skill300_036","질풍 후퇴 사격","focused",40],["skill300_037","초승달 관통화살","focused",43],["skill300_038","불꽃 심장탄","focused",46],["skill300_039","사냥꾼 표식 화살","focused",50]],"스나이퍼":[["sniper_shot","천공 관통화살","focused",1],["sniper_storm","청록바람 속사","focused",21],["extra_스나이퍼_2","매의눈 속사","focused",41],["skill300_156","독수리 관통화살","focused",61],["skill300_157","심장 화살 소나기","aoe",81],["skill300_158","번개깃털 연쇄화살","focused",101],["skill300_159","폭풍매 질주","focused",121],["skill300_160","저격수 나선화살","focused",141],["skill300_161","바람 숲파동","knockback",161],["skill300_162","숲의눈 화살비","aoe",181],["skill300_163","별빛 돌진참","dash",201],["skill300_164","질풍 속사","focused",221],["skill300_165","달빛 낙하화살","aoe",241],["skill300_166","은빛 바람의 가호","buff",261],["skill300_167","매 연쇄화살","focused",281]],"레인저":[["ranger_gale","숲 화살비","aoe",1],["ranger_blessing","덩굴 바람의 가호","heal",21],["extra_레인저_2","늑대 숲 질주","focused",41],["skill300_168","잎사귀 관통화살","focused",61],["skill300_169","숲정령 화살 소나기","aoe",81],["skill300_170","사슴 연쇄화살","focused",101],["skill300_171","꽃사슴 질주","focused",121],["skill300_172","반딧불 나선화살","focused",141],["skill300_173","바람숲 숲파동","knockback",161],["skill300_174","나무뿌리 화살비","aoe",181],["skill300_175","숲의종 돌진참","dash",201],["skill300_176","야생 속사","focused",221],["skill300_177","고목 낙하화살","aoe",241],["skill300_178","새벽숲 바람의 가호","buff",261],["skill300_179","초원 연쇄화살","focused",281]],"블러드로드":[["third_블러드로드_0","혈왕 흡혈","drain",1],["third_블러드로드_1","선혈용 단죄","execute",41],["extra_블러드로드_2","피의날개 해일","aoe",81],["extra_블러드로드_3","혈월 전장의 가호","buff",121],["skill300_180","핏빛해일 선풍참","aoe",161],["skill300_181","혈왕좌 질주","dash",201],["skill300_182","붉은성배 연속검격","focused",241],["skill300_183","선혈 대지파동","knockback",281],["skill300_184","심장검 처형","execute",321],["skill300_185","단두대 진동","knockback",361]],"데스브링어":[["third_데스브링어_0","사신 선풍참","aoe",1],["third_데스브링어_1","해골왕 단죄","execute",41],["extra_데스브링어_2","망령 소용돌이참","aoe",81],["extra_데스브링어_3","죽음의종 대지파동","aoe",121],["skill300_186","영혼등불 선풍참","aoe",161],["skill300_187","망자 질주","dash",201],["skill300_188","영혼낫 연속검격","focused",241],["skill300_189","사형 대지파동","knockback",281],["skill300_190","검은장미 처형","execute",321],["skill300_191","저승 진동","knockback",361]],"홀리나이트":[["third_홀리나이트_0","태양방패 성역파동","aoe",1],["third_홀리나이트_1","성사자 은총","buff",41],["extra_홀리나이트_2","천상검 성역 낙하","aoe",81],["extra_홀리나이트_3","빛의왕관 도약","dash",121],["skill300_192","황금날개 천벌","aoe",161],["skill300_193","천사검 깃털비","aoe",201],["skill300_194","여신 은총","heal",241],["skill300_195","성광 성역파동","aoe",281],["skill300_196","십자 심판탄","focused",321],["skill300_197","천상 회복의 빛","heal",361]],"템플러":[["third_템플러_0","철벽문 빛파동","knockback",1],["third_템플러_1","성전 빛의 파동","aoe",41],["extra_템플러_2","수호석상 성역 낙하","aoe",81],["extra_템플러_3","수호 도약","dash",121],["skill300_198","심판저울 천벌","aoe",161],["skill300_199","빛의탑 깃털비","aoe",201],["skill300_200","성기사창 은총","heal",241],["skill300_201","황금성벽 성광파동","aoe",281],["skill300_202","성전방패 심판탄","focused",321],["skill300_203","성벽 회복의 빛","heal",361]],"대현자":[["third_대현자_0","초신성 소나기","aoe",1],["third_대현자_1","뇌전 연쇄마법","focused",41],["extra_대현자_2","천둥 연쇄폭발","focused",81],["extra_대현자_3","공허의문 폭풍","aoe",121],["skill300_204","현자 마력탄","focused",161],["skill300_205","우주 낙하비","aoe",201],["skill300_206","별의지도 마력파동","aoe",241],["skill300_207","시간결정 연쇄마법","focused",281],["skill300_208","지혜 원소 낙하","aoe",321],["skill300_209","은하 결계","buff",361]],"엘레멘탈로드":[["third_엘레멘탈로드_0","번개 소용돌이","aoe",1],["third_엘레멘탈로드_1","화염매 급습","focused",41],["extra_엘레멘탈로드_2","원소 낙하비","aoe",81],["extra_엘레멘탈로드_3","원소용 소나기","aoe",121],["skill300_210","화산왕 마력탄","focused",161],["skill300_211","원소왕좌 낙하비","aoe",201],["skill300_212","폭풍심장 마력파동","aoe",241],["skill300_213","대지거인 연쇄마법","focused",281],["skill300_214","바다뱀 원소 낙하","aoe",321],["skill300_215","사원소 결계","buff",361]],"보이드로드":[["third_보이드로드_0","심연 흡혈","drain",1],["third_보이드로드_1","차원 단죄","execute",41],["extra_보이드로드_2","공허왕 심연와류","aoe",81],["extra_보이드로드_3","심연용 선풍무","aoe",121],["skill300_216","차원균열 마력탄","focused",161],["skill300_217","무저갱 낙하비","aoe",201],["skill300_218","공허눈 마력파동","aoe",241],["skill300_219","흑공 연쇄마법","focused",281],["skill300_220","심연왕좌 원소 낙하","aoe",321],["skill300_221","별의무덤 마력 가호","buff",361]],"카오스메이지":[["third_카오스메이지_0","혼돈 와류","aoe",1],["third_카오스메이지_1","혼돈뇌전 연쇄마법","focused",41],["extra_카오스메이지_2","혼돈무지개 낙하비","aoe",81],["extra_카오스메이지_3","혼돈가면 낙하","focused",121],["skill300_222","혼돈나비 마력탄","focused",161],["skill300_223","뒤틀린별 낙하비","aoe",201],["skill300_224","무질서 마력파동","aoe",241],["skill300_225","역전 연쇄마법","focused",281],["skill300_226","거꾸로달 원소 낙하","aoe",321],["skill300_227","광란 결계","buff",361]],"대주교":[["third_대주교_0","대성당 은총","heal",1],["third_대주교_1","성역 빛의 파동","aoe",41],["extra_대주교_2","십자빛 깃털비","aoe",81],["extra_대주교_3","축복저울 성역","heal",121],["skill300_228","천사합창 천벌","aoe",161],["skill300_229","성서 깃털비","aoe",201],["skill300_230","빛의지팡이 은총","heal",241],["skill300_231","여신왕관 성광파동","aoe",281],["skill300_232","대축복 심판탄","focused",321],["skill300_233","황금종탑 회복의 빛","heal",361]],"세라핌":[["third_세라핌_0","불꽃천사 축복","heal",1],["third_세라핌_1","빛의눈 급습","focused",41],["extra_세라핌_2","천사 깃털비","aoe",81],["extra_세라핌_3","빛창 속사","focused",121],["skill300_234","성화 천벌","aoe",161],["skill300_235","여섯날개 깃털비","aoe",201],["skill300_236","세라핌검 은총","heal",241],["skill300_237","천상하프 성광파동","aoe",281],["skill300_238","황금깃털 심판탄","focused",321],["skill300_239","천상 축복","heal",361]],"빛의집행자":[["third_빛의집행자_0","빛의사슬 처형","execute",1],["third_빛의집행자_1","잿불 화염비","aoe",41],["extra_빛의집행자_2","태양인장 심판","execute",81],["extra_빛의집행자_3","빛의심판 잿비","aoe",121],["skill300_240","집행망치 천벌","aoe",161],["skill300_241","황금저울 심판비","aoe",201],["skill300_242","심판문 심판의 가호","heal",241],["skill300_243","집행검 성광파동","aoe",281],["skill300_244","최후심판 심판탄","focused",321],["skill300_245","판결 심판의 가호","heal",361]],"화형집행자":[["third_화형집행자_0","화형대 잿비","aoe",1],["third_화형집행자_1","재의장미 회전검무","aoe",41],["extra_화형집행자_2","잿불왕관 심판비","aoe",81],["extra_화형집행자_3","집행낫 선풍무","aoe",121],["skill300_246","불꽃낫 천벌","aoe",161],["skill300_247","화염사슬 심판비","aoe",201],["skill300_248","용암종 심판의 가호","heal",241],["skill300_249","불꽃심판 성광파동","aoe",281],["skill300_250","화형 심판탄","focused",321],["skill300_251","잿불 화염 가호","heal",361]],"나이트블레이드":[["third_나이트블레이드_0","쌍검 암습","dash",1],["third_나이트블레이드_1","암야 단죄","execute",41],["extra_나이트블레이드_2","환영 급습","dash",81],["extra_나이트블레이드_3","월검 꽃잎검무","aoe",121],["skill300_252","밤의검 암습","dash",161],["skill300_253","검은달 단죄","execute",201],["skill300_254","그림자용 연무","aoe",241],["skill300_255","암야왕관 암기","focused",281],["skill300_256","독의검 밤의 질주","focused",321],["skill300_257","밤까마귀 연쇄참","focused",361]],"그림자군주":[["third_그림자군주_0","그림자왕좌 그림자 질주","focused",1],["third_그림자군주_1","그림자왕관 난무","aoe",41],["extra_그림자군주_2","어둠문 연무","aoe",81],["extra_그림자군주_3","그림자낫 그림자파동","aoe",121],["skill300_258","밤의눈 암습","dash",161],["skill300_259","그림자늑대 단죄","execute",201],["skill300_260","망령군단 연무","aoe",241],["skill300_261","암흑왕좌 암기","focused",281],["skill300_262","그림자해일 밤의 질주","focused",321],["skill300_263","군주 연쇄참","focused",361]],"월영무희":[["third_월영무희_0","월광 검무","knockback",1],["third_월영무희_1","달그림자 그림자 일격","dash",41],["extra_월영무희_2","달의리본 연무","aoe",81],["extra_월영무희_3","밤벚꽃 암살","dash",121],["skill300_264","달빛검 암습","dash",161],["skill300_265","벚꽃부채 단죄","execute",201],["skill300_266","월영 연무","aoe",241],["skill300_267","월화 암기","focused",281],["skill300_268","은빛나비 밤의 질주","focused",321],["skill300_269","달부채 연쇄참","focused",361]],"팬텀댄서":[["third_팬텀댄서_0","환영나비 그림자 질주","focused",1],["third_팬텀댄서_1","환영가면 그림자 일격","dash",41],["extra_팬텀댄서_2","거울부채 연무","aoe",81],["extra_팬텀댄서_3","유령리본 그림자파동","aoe",121],["skill300_270","환영검 암습","dash",161],["skill300_271","팬텀 단죄","execute",201],["skill300_272","환영늑대 연무","aoe",241],["skill300_273","환영부채 암기","focused",281],["skill300_274","꿈의꽃 밤의 질주","focused",321],["skill300_275","몽환 연쇄참","focused",361]],"데드아이":[["third_데드아이_0","죽음의눈 처형","execute",1],["third_데드아이_1","낙뢰 속사","focused",41],["extra_데드아이_2","검은매 심판","execute",81],["extra_데드아이_3","천둥 속사","focused",121],["skill300_276","심장표식 나선화살","focused",161],["skill300_277","밤의화살 깃털비","aoe",201],["skill300_278","독화살 추적화살","focused",241],["skill300_279","해골화살 바람 질주","focused",281],["skill300_280","필중 질풍화살","focused",321],["skill300_281","매의처형 바람파동","knockback",361]],"호크아이":[["third_호크아이_0","황금매 화살비","aoe",1],["third_호크아이_1","매의왕관 급습","focused",41],["extra_호크아이_2","바람매 깃털비","aoe",81],["extra_호크아이_3","폭풍날개 화살비","aoe",121],["skill300_282","별매 나선화살","focused",161],["skill300_283","천공활 깃털비","aoe",201],["skill300_284","바람부채 연쇄사격","focused",241],["skill300_285","매떼 바람 질주","focused",281],["skill300_286","천공매 질풍화살","focused",321],["skill300_287","천공 바람파동","knockback",361]],"비스트마스터":[["third_비스트마스터_0","늑대왕 질주","focused",1],["third_비스트마스터_1","야수왕관 질풍파동","knockback",41],["extra_비스트마스터_2","곰발톱 숲 질주","focused",81],["extra_비스트마스터_3","사자갈기 바람파동","knockback",121],["skill300_288","호랑이 나선화살","focused",161],["skill300_289","늑대무리 깃털비","aoe",201],["skill300_290","야수 연쇄사격","focused",241],["skill300_291","맹수 바람 질주","focused",281],["skill300_292","야생말 질풍화살","focused",321],["skill300_293","백수왕 바람파동","knockback",361]],"윈드러너":[["third_윈드러너_0","질풍 화살 소나기","aoe",1],["third_윈드러너_1","바람날개 바람의 가호","heal",41],["extra_윈드러너_2","구름 연발","focused",81],["extra_윈드러너_3","폭풍 선풍무","aoe",121],["skill300_294","바람정령 나선화살","focused",161],["skill300_295","하늘바람 깃털비","aoe",201],["skill300_296","질풍말 연쇄사격","focused",241],["skill300_297","질풍매 바람 질주","focused",281],["skill300_298","바람부채 질풍화살","focused",321],["skill300_299","천공바람 바람파동","knockback",361]]};
function aiPickSkill(ai) {
    const list = AI_SKILLS[ai.job] || AI_SKILLS['노비스'] || [];
    if (!list.length) return null;
    const tier = aiTier(ai.job);
    // 해금 레벨 표(2차 300+,3차 600+)는 전직 전 레벨 기준이라, AI 레벨 진행도로 앞쪽부터 연다
    const openCount = Math.max(2, Math.min(list.length, 4 + Math.floor((ai.level || 1) / 8)));
    let pool = list.slice(0, openCount).filter(x => x[2] !== 'heal' && x[2] !== 'buff');
    if (!pool.length) pool = list.slice(0, openCount);
    const pick = pool[Math.floor(Math.random() * pool.length)];
    return { skillId: pick[0], skillName: pick[1] };
}
function aiAttack(ai, mon, now) {
    if (ai.dead) return;
    const world = worlds.get(ai.stage); if (!world || !mon || mon.dead) return;
    const boss = !!mon.boss;
    const useSkill = now >= ai.skillAt && Math.random() < 0.55;
    ai._lastSkill = useSkill ? aiPickSkill(ai) : null; /*AI_SKILL_FIX_V1*/
    let dmg;
    if (boss) dmg = Math.round(mon.maxHp * (useSkill ? aiRand(.011, .021) : aiRand(.003, .006)));
    else dmg = Math.round(mon.maxHp * (useSkill ? aiRand(.22, .4) : aiRand(.1, .2)));
    const out = handleWorld({ id: ai.id, name: ai.name, stage: ai.stage, action: 'hit', monsterId: mon.id,
        dmg, crit: Math.random() < 0.18, kind: useSkill ? 'skill' : 'basic', seq: ++ai.seq,
        px: Math.round(ai.x), py: Math.round(ai.y) });
    if (out && out.ok) {
        ai.atkAt = now + aiRand(750, 1150);
        if (useSkill) ai.skillAt = now + aiRand(2600, 5200);
        sendToStageNear(ai.stage, 'playerAction', { stage: ai.stage, id: ai.id, at: now, name: ai.name, job: ai.job,
            kind: useSkill ? 'skill' : 'basic', combo: 1 + Math.floor(Math.random() * 2), skillId: useSkill && ai._lastSkill ? ai._lastSkill.skillId : '', skillName: useSkill && ai._lastSkill ? ai._lastSkill.skillName : '',
            color: '#38bdf8', x: Math.round(ai.x), y: Math.round(ai.y), tx: Math.round(mon.x), ty: Math.round(mon.y),
            dir16: ai.dir16, monsterId: mon.id, skill: null }, ai.x, ai.y, 1300, ai.id);
        if (out.dead) { ai.kills++; aiGainExp(ai, Math.max(10, (mon.exp || 50) * aiRand(.8, 1.3)));
            ai.gold += Math.round(40 * Math.pow(2, ai.stage - 1) * aiRand(.5, 1.6));
            // AI_GROWTH_V1 AI가 잡은 몬스터도 바닥에 아이템이 떨어지고, AI가 가서 줍는다.
            if (Math.random() < (boss ? 0.95 : 0.45)) {
                const item = aiNewItem(ai);
                const drop = { dropId: 'd' + (++dropSeq), x: Math.round(mon.x + aiRand(-24, 24)), y: Math.round(mon.y + aiRand(-14, 20)),
                    category: item.category || item.type, rarity: item.rarity || 'common',
                    rarityLabel: item.rarity || 'common', color: item.type === 'equip' ? '#f59e0b' : '#a3e635',
                    beam: item.type === 'equip' ? 'rgba(245,158,11,0.9)' : 'rgba(163,230,53,0.9)',
                    item, ownerId: ai.id, partyId: null, freeAt: now + 60000, expiresAt: now + 180000 }; // AI_LOOT_OWNER_V1 보호 60초
                world.drops.set(drop.dropId, drop);
                sendToStage(ai.stage, 'lootSpawn', { stage: ai.stage, drops: [{ dropId: drop.dropId, x: drop.x, y: drop.y,
                    category: drop.category, rarity: drop.rarity, rarityLabel: drop.rarityLabel, color: drop.color,
                    beam: drop.beam, item: drop.item, ownerId: ai.id, partyId: null, freeAt: drop.freeAt }] });
            }
            if (boss && aiHumans().length) { aiSay(ai, aiPick(['보스 잡았다!!','수고하셨어요!','드랍 확인해봐요']));
                const ph = aiPartyHuman(ai) || aiCompanionHuman(ai);
                if (ph && ph.state) aiBondAdd(ai, ph.state.name, 6); }
        }
    } else ai.atkAt = now + 600;
}
// AI_LIFE_V1 진짜 플레이어처럼: 마을에서 상점·퀘스트·회복·가방 정리를 하고 다시 사냥 간다.
function aiTownTask(ai, now) {
    const t = aiTown(ai.stage);
    const potions = ai.items.filter(it => it.type === 'potion').reduce((a, it) => a + (it.count || 1), 0);
    const mats = ai.items.filter(it => it.type === 'material').length;
    let task;
    if (ai.hp < ai.maxHp * 0.55) task = 'heal';
    else if (potions < 3 || mats >= 4) task = 'shop';
    else task = aiPick(['quest','quest','sort','heal','shop']);
    ai.townTask = task; ai.taskAt = now + aiRand(5000, 10000); ai.mode = 'town'; ai.zone = 'TOWN';
    const spots = { heal: [0, 30], shop: [-230, 150], quest: [210, -60], sort: [120, 190] };
    const sp = spots[task] || [0, 0];
    ai.tx = t.x + sp[0] + aiRand(-50, 50); ai.ty = t.y + sp[1] + aiRand(-40, 40);
    ai.anchorX = ai.tx; ai.anchorY = ai.ty;
}
function aiDoTownTask(ai, now) {
    const task = ai.townTask; ai.townTask = null;
    if (task === 'heal') { ai.hp = ai.maxHp; ai.mp = ai.maxMp;
        if (aiHumans().length && Math.random() < 0.3) aiSay(ai, aiPick(['샘에서 회복했어요','체력 채웠으니 다시 사냥 가요','회복 완료!'])); }
    else if (task === 'shop') {
        let sold = 0;
        ai.items = ai.items.filter(it => { if (it.type === 'material') { sold += (it.price || 30) * (it.count || 1); return false; } return true; });
        // 안 쓰는 낮은 장비도 판다 (착용 중인 건 제외)
        ai.items = ai.items.filter(it => { if (it.type === 'equip' && Math.random() < 0.7) { sold += it.price || 100; return false; } return true; });
        ai.gold += sold;
        const price = Math.round(120 * Math.pow(2, ai.stage - 1));
        let bought = 0;
        while (ai.gold >= price && bought < 5) { ai.gold -= price; bought++;
            aiPickupItem(ai, { id: 'potion_hp_' + ai.stage, name: '체력 물약', type: 'potion', category: 'potion',
                rarity: 'common', stage: ai.stage, count: 1, healHp: Math.round(300 * Math.pow(2, ai.stage - 1)), price }); }
        if (aiHumans().length && Math.random() < 0.4)
            aiSay(ai, sold ? '재료 팔아서 ' + sold.toLocaleString() + 'G 벌었어요' + (bought ? ', 물약도 샀어요' : '')
                           : (bought ? '물약 ' + bought + '개 샀어요' : '상점 구경만 했어요'));
    }
    else if (task === 'quest') {
        const exp = Math.round((40 + ai.level * 6) * Math.pow(1.7, ai.stage - 1) * aiRand(.8, 1.4));
        aiGainExp(ai, exp); ai.gold += Math.round(150 * Math.pow(2, ai.stage - 1) * aiRand(.6, 1.5));
        if (aiHumans().length && Math.random() < 0.4)
            aiSay(ai, aiPick(['퀘스트 보상 받았어요!','NPC 의뢰 끝냈어요','퀘스트 하니까 경험치가 쏠쏠하네요']));
    }
    else if (task === 'sort') { aiEquipBest(ai);
        if (aiHumans().length && Math.random() < 0.3) aiSay(ai, aiPick(['가방 정리하고 장비 맞췄어요','장비 점검 완료!'])); }
    ai.thinkAt = now + aiRand(2500, 6000);
}
function aiThink(ai, now) {
    const lead = aiPartyLeader(ai);
    const comp = aiCompanionHuman(ai); // AI_FRIEND_V1 동행 중이면 파티가 아니어도 옆에 붙는다
    const human = lead ? { state: lead.state } : (aiPartyHuman(ai) || comp);
    if (human && (!human.area || human.area === "world")) { // PARTY_FOLLOW_V1 파티장 스테이지로 이동해 대형 자리로 따라다니며 같이 싸운다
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
    // AI_SOLO_V1 여기까지 왔다는 건 파티장이도, 파티 사람도 없다는 뜻이다.
    // 따라다니기(follow)는 파티원만 한다. 솔로 AI는 자기 사냥/마을/보스로 간다.
    const r = Math.random();
    const humanBossRoom = aiHumans().some(h => h.state.stage === ai.stage
        && h.state.y < 520 && Math.abs(h.state.x - 1200) < 520);
    // AI_LIFE_V1 체력이 낮으면 마을로, 가끔 상점·퀘스트, 보스는 준비됐을 때만
    const bossReady = aiTier(ai.job) >= 1 || ai.level >= 35;
    if (ai.hp < ai.maxHp * 0.4) { aiTownTask(ai, now); return; }
    if (r < 0.6) { ai.mode = 'hunt';
        ai.zone = ai.level < 12 ? aiPick(['EAST','EAST','SOUTH'])
            : ai.level < 30 ? aiPick(['EAST','SOUTH','SOUTH','WEST'])
            : aiPick(['SOUTH','WEST','WEST','NORTH']); }
    else if (r < 0.72 && bossReady && !humanBossRoom) { ai.mode = 'boss'; ai.zone = 'NORTH'; }
    else if (r < 0.72) { ai.mode = 'hunt'; ai.zone = aiPick(['EAST','SOUTH','WEST']); }
    else { aiTownTask(ai, now); return; }
    if (ai.mode === 'boss') { ai.tx = 1200 + aiRand(-220, 220); ai.ty = aiRand(380, 560); }
    else aiHuntSpot(ai);
}

// ===== AI_WALL_V1 AI도 플레이어처럼 성벽·보스방 벽을 못 넘는다 =====
// 클라이언트 villageShape와 같은 마을 모양/성문, 보스방 원(R=375, 입구 틈)을 서버에서 재현한다.
const AI_VILLAGE_DEFS = [['rect',520,520,0],['ellipse',560,440,0],['octagon',500,560,190],['diamond',620,500,0],['cross',560,560,195],['rect',640,430,0],['trap',560,500,0.68],['hexT',500,600,0],['ellipse',440,620,0],['octagon',580,580,245],['ellipse',505,505,0],['rect',450,640,0],['diamond',660,460,0],['pentN',560,540,0],['shield',540,580,0],['hexW',620,470,0],['cross',620,620,235],['rect',660,500,0],['octagon',600,470,155],['octagon',470,660,175],['diamond',520,660,0],['rect',480,560,0],['ellipse',600,500,0],['trapInv',580,520,0.66],['cross',520,600,205],['shield',500,600,0],['hexW',580,580,0],['diamond',680,480,0],['ellipse',460,640,0],['octagon',640,640,265]];
function aiVillagePoly(stage) {
    const def = AI_VILLAGE_DEFS[Math.min(30, Math.max(1, stage || 1)) - 1];
    const t = def[0], hx = def[1], hy = def[2], aux = def[3];
    if (t === 'ellipse') { const p = []; for (let i = 0; i < 18; i++) { const a = -Math.PI / 2 + i / 18 * Math.PI * 2; p.push([Math.cos(a) * hx, Math.sin(a) * hy]); } return p; }
    if (t === 'diamond') return [[0,-hy],[hx,0],[0,hy],[-hx,0]];
    if (t === 'octagon') { const c = aux || 180; return [[-hx+c,-hy],[hx-c,-hy],[hx,-hy+c],[hx,hy-c],[hx-c,hy],[-hx+c,hy],[-hx,hy-c],[-hx,-hy+c]]; }
    if (t === 'cross') { const a = aux || 200; return [[-a,-hy],[a,-hy],[a,-a],[hx,-a],[hx,a],[a,a],[a,hy],[-a,hy],[-a,a],[-hx,a],[-hx,-a],[-a,-a]]; }
    if (t === 'trap') { const k = aux || 0.68; return [[-hx*k,-hy],[hx*k,-hy],[hx,hy],[-hx,hy]]; }
    if (t === 'trapInv') { const k = aux || 0.66; return [[-hx,-hy],[hx,-hy],[hx*k,hy],[-hx*k,hy]]; }
    if (t === 'hexW') return [[-hx*0.55,-hy],[hx*0.55,-hy],[hx,0],[hx*0.55,hy],[-hx*0.55,hy],[-hx,0]];
    if (t === 'hexT') return [[0,-hy],[hx,-hy*0.45],[hx,hy*0.45],[0,hy],[-hx,hy*0.45],[-hx,-hy*0.45]];
    if (t === 'pentN') return [[0,-hy],[hx,-hy*0.25],[hx*0.72,hy],[-hx*0.72,hy],[-hx,-hy*0.25]];
    if (t === 'shield') return [[-hx*0.78,-hy],[hx*0.78,-hy],[hx,hy*0.1],[0,hy],[-hx,hy*0.1]];
    return [[-hx,-hy],[hx,-hy],[hx,hy],[-hx,hy]];
}
function aiInPoly(x, y, pts) {
    let inside = false;
    for (let i = 0, j = pts.length - 1; i < pts.length; j = i++) {
        const xi = pts[i][0], yi = pts[i][1], xj = pts[j][0], yj = pts[j][1];
        if (((yi > y) !== (yj > y)) && (x < (xj - xi) * (y - yi) / (yj - yi) + xi)) inside = !inside;
    }
    return inside;
}
function aiTownGeom(stage) {
    const c = aiTown(stage), pts = aiVillagePoly(stage);
    const gates = [];
    const axisHit = (vertical, sign) => {
        let best = null;
        for (let i = 0; i < pts.length; i++) {
            const a = pts[i], b = pts[(i + 1) % pts.length];
            const av = vertical ? a[0] : a[1], bv = vertical ? b[0] : b[1];
            if ((av <= 0 && bv >= 0) || (av >= 0 && bv <= 0)) {
                const t = (bv - av) === 0 ? 0 : -av / (bv - av);
                const p = [a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t];
                const val = vertical ? p[1] : p[0];
                if (sign < 0 ? (best === null || val < best[vertical ? 1 : 0]) : (best === null || val > best[vertical ? 1 : 0])) best = p;
            }
        }
        return best || [vertical ? 0 : sign * 520, vertical ? sign * 520 : 0];
    };
    for (const g of [axisHit(true,-1), axisHit(true,1), axisHit(false,-1), axisHit(false,1)])
        gates.push({ x: c.x + g[0], y: c.y + g[1] });
    return { c, pts, gates };
}
function aiInTown(stage, x, y) { const g = aiTownGeom(stage); return aiInPoly(x - g.c.x, y - g.c.y, g.pts); }
function aiBossGeom(ai) {
    const w = worlds.get(ai.stage);
    if (w) for (const m of w.monsters.values()) if (m.boss) return { x: m.sx, y: m.sy, r: 375 };
    return { x: 1200, y: 440, r: 375 };
}
function aiCrossOk(ai, x0, y0, x1, y1) {
    // 성벽: 안/밖이 바뀌면 교차점이 성문 근처(88px)일 때만 허용
    const g = aiTownGeom(ai.stage);
    const wasIn = aiInPoly(x0 - g.c.x, y0 - g.c.y, g.pts);
    const nowIn = aiInPoly(x1 - g.c.x, y1 - g.c.y, g.pts);
    if (wasIn !== nowIn) {
        let lo = 0, hi = 1;
        for (let i = 0; i < 20; i++) { const mid = (lo + hi) / 2;
            if (aiInPoly(x0 + (x1 - x0) * mid - g.c.x, y0 + (y1 - y0) * mid - g.c.y, g.pts) === wasIn) lo = mid; else hi = mid; }
        const cxp = x0 + (x1 - x0) * lo, cyp = y0 + (y1 - y0) * lo;
        if (!g.gates.some(gt => Math.hypot(cxp - gt.x, cyp - gt.y) <= 88)) return false;
    }
    // 보스방 벽: 원 안/밖이 바뀌면 마을 쪽 입구 틈(각도 0.3rad)일 때만 허용
    const b = aiBossGeom(ai);
    const wasB = Math.hypot(x0 - b.x, y0 - b.y) < b.r, nowB = Math.hypot(x1 - b.x, y1 - b.y) < b.r;
    if (wasB !== nowB) {
        let lo = 0, hi = 1;
        for (let i = 0; i < 20; i++) { const mid = (lo + hi) / 2;
            if ((Math.hypot(x0 + (x1 - x0) * mid - b.x, y0 + (y1 - y0) * mid - b.y) < b.r) === wasB) lo = mid; else hi = mid; }
        const cxp = x0 + (x1 - x0) * lo, cyp = y0 + (y1 - y0) * lo;
        const gapA = Math.atan2(g.c.y - b.y, g.c.x - b.x);
        let da = Math.abs(Math.atan2(cyp - b.y, cxp - b.x) - gapA);
        if (da > Math.PI) da = Math.PI * 2 - da;
        if (da > 0.32) return false;
    }
    return true;
}
function aiMoveStep(ai, sx, sy) {
    const tries = [[sx, sy], [sx, 0], [0, sy]];
    for (const [mx, my] of tries) {
        if (!mx && !my) continue;
        const nx = Math.max(60, Math.min(2340, ai.x + mx));
        const ny = Math.max(60, Math.min(3340, ai.y + my));
        if (aiCrossOk(ai, ai.x, ai.y, nx, ny)) { ai.x = nx; ai.y = ny; return true; }
    }
    return false;
}
function aiNavTarget(ai, tx, ty) {
    // 목표가 성벽 반대편이면 가장 가까운 성문 바깥/안쪽 지점을 경유한다
    const g = aiTownGeom(ai.stage);
    const aiIn = aiInPoly(ai.x - g.c.x, ai.y - g.c.y, g.pts);
    const tgIn = aiInPoly(tx - g.c.x, ty - g.c.y, g.pts);
    if (aiIn !== tgIn) {
        let gate = g.gates[0], bd = 1e18;
        for (const gt of g.gates) { const d = Math.hypot(gt.x - ai.x, gt.y - ai.y) + Math.hypot(gt.x - tx, gt.y - ty) * 0.5;
            if (d < bd) { bd = d; gate = gt; } }
        const ux = gate.x - g.c.x, uy = gate.y - g.c.y, ul = Math.hypot(ux, uy) || 1;
        const side = aiIn ? -1 : 1; // 먼저 자기 쪽 성문 앞까지, 닿으면 반대쪽으로
        const wx = gate.x + ux / ul * 110 * side, wy = gate.y + uy / ul * 110 * side;
        // AI_GATE_FIX_V1 거리로 판정하면 성문 쪽으로 갈수록 경유지가 뒤로 뒤집혀
        // 성문 앞에서 맴돌았다. 성문 축 진행도로 판정해 한 방향으로만 넘어간다.
        const prog = -side * ((ai.x - gate.x) * ux / ul + (ai.y - gate.y) * uy / ul);
        if (prog < -140) return { x: wx, y: wy };
        return { x: gate.x - ux / ul * 110 * side, y: gate.y - uy / ul * 110 * side };
    }
    // 보스방 벽 반대편이면 입구 틈 지점을 경유한다
    const b = aiBossGeom(ai);
    const aiB = Math.hypot(ai.x - b.x, ai.y - b.y) < b.r;
    const tgB = Math.hypot(tx - b.x, ty - b.y) < b.r;
    if (aiB !== tgB) {
        const gapA = Math.atan2(g.c.y - b.y, g.c.x - b.x);
        const gx = b.x + Math.cos(gapA) * b.r, gy = b.y + Math.sin(gapA) * b.r;
        const side = aiB ? -1 : 1;
        const wx = gx + Math.cos(gapA) * 110 * side, wy = gy + Math.sin(gapA) * 110 * side;
        const progB = -side * (Math.hypot(ai.x - b.x, ai.y - b.y) - b.r); // AI_GATE_FIX_V1
        if (progB < -140) return { x: wx, y: wy };
        return { x: gx - Math.cos(gapA) * 110 * side, y: gy - Math.sin(gapA) * 110 * side };
    }
    return { x: tx, y: ty };
}
// AI_POP_V1 AI는 처음 10명. 플레이어 최고 스테이지가 하나 오를 때마다
// ST.1에 노비스 Lv.1 새 AI가 1명씩 추가된다 (ST.1=10명, ST.2=11명 …).
// 이미 합류한 AI의 성장·친밀도는 그대로 유지되고, 인원이 줄지는 않는다.
const AI_NEW_NAMES = ['새벽별','풀잎바람','몽글구름','별빛요정','고요한달','반짝이는돌','솜사탕구름','느긋한토끼','청명한하늘','노을빛','이슬방울','바람개비','달콤한꿀','푸른새벽','은빛물결','작은용사','꿈꾸는고양이','햇살가득','별똥별','고운모래','맑은샘물','초록잎새','하얀구름','붉은노을','깊은숲속','잔잔한호수','빛나는수정','포근한바람','새싹요정'];
function aiHumanMaxStage() {
    let ms = 1;
    for (const p of aiHumans()) ms = Math.max(ms, Math.floor(p.state.maxStage) || Math.floor(p.state.stage) || 1);
    return Math.min(30, ms);
}
function aiJoinedCount() { let n = 0; for (const a of aiRoster.values()) if (a.joined) n++; return n; }
function aiPopulationTarget() { return Math.min(50, Math.max(aiJoinedCount(), 10 + aiHumanMaxStage() - 1)); }
function aiAddNewcomer(now) {
    let n = 50; for (const id of aiRoster.keys()) { const m = /^ai_(\d+)$/.exec(id); if (m) n = Math.max(n, +m[1]); }
    const id = 'ai_' + (n + 1);
    const used = new Set([...aiRoster.values()].map(a => a.name));
    const name = AI_NEW_NAMES.find(x => !used.has(x)) || ('새싹모험가' + (n - 49));
    const ai = { id, name, job: '노비스', level: 1, exp: 0, stage: 1, totalLevel: 1,
        equip: {}, gold: Math.round(aiRand(200, 800)), items: [],
        online: false, x: 1200, y: 2200, tx: 1200, ty: 2200, zone: 'TOWN', mode: 'town',
        hp: 1, mp: 100, maxMp: 100, dir16: 'down', moving: false,
        nextLoginAt: now + aiRand(3000, 15000), logoutAt: 0, thinkAt: 0, atkAt: 0, skillAt: 0, chatAt: 0, seq: 0,
        kills: 0, tradeOfferedFor: null, partyChatAt: 0, dead: false, reviveAt: 0, hurtAt: 0, invulnUntil: 0, potionAt: 0,
        deaths: 0, bonds: {}, companion: null, joined: true };
    ai.maxHp = aiMaxHp(ai); ai.hp = ai.maxHp;
    aiRoster.set(id, ai);
    if (typeof aiPersist === 'function') aiPersist();
    return ai;
}
function aiTick(now) {
    if (!aiLoaded) return;
    // AI_POP_V1 최고 스테이지가 오르면 ST.1에 새 AI를 1명씩 추가한다
    const popTarget = aiPopulationTarget();
    while (aiJoinedCount() < popTarget) aiAddNewcomer(now);
    let online = 0; for (const a of aiRoster.values()) if (a.online) online++;
    for (const ai of aiRoster.values()) {
        aiClampLevel(ai); // AI_LEVEL_CAP_V1 오프라인 AI까지 전원 상한 적용 (사람 레벨이 내려가면 바로 맞춘다)
        if (!ai.joined) { // AI_POP_V1 합류하지 않은 AI는 접속하지 않는다 (파티·동행·거래 중이면 끝날 때까지만)
            if (ai.online && !aiPartyHuman(ai) && !aiCompanionHuman(ai) && !tradeByPlayer.has(ai.id)) { aiLogout(ai, now); online--; }
            continue; }
        if (!ai.online) { if (now >= ai.nextLoginAt && online < popTarget) { aiLogin(ai, now); online++; } continue; }
        if (ai.dead) { // AI_DEATH_V1 영혼: 움직이지도, 공격하지도, 거래하지도 않는다
            if (now >= ai.reviveAt) aiRevive(ai, now); else aiSyncState(ai);
            continue; }
        if (now >= ai.logoutAt && !aiPartyHuman(ai) && !aiCompanionHuman(ai) && !tradeByPlayer.has(ai.id)) { aiLogout(ai, now); online--; continue; }
        // AI_SOLO_V1 파티가 해산/탈퇴/추방됐는데 follow로 남아 옛 파티장 자리를
        // 계속 쫓지 않게 즉시 자기 사냥으로 되돌린다 (모집 지원만 한 AI도 솔로다).
        if ((ai.mode === 'follow' || ai._followBoss) && !aiPartyLeader(ai) && !aiPartyHuman(ai) && !aiCompanionHuman(ai)) {
            ai.mode = 'hunt'; ai._followBoss = false;
            ai.zone = aiPick(['EAST','SOUTH','WEST','NORTH']); aiHuntSpot(ai);
            ai.thinkAt = now + aiRand(5000, 11000);
        }
        // 파티/거래 초대 응답
        const pinv = partyInvites.get(ai.id);
        if (pinv && !ai._pinvAt) { ai._pinvAt = now + aiRand(1200, 4000); }
        if (pinv && ai._pinvAt && now >= ai._pinvAt) { ai._pinvAt = 0;
            if (Math.random() < ((ai.bonds && ai.bonds[pinv.fromName] && ai.bonds[pinv.fromName].score >= 30) ? 1 : 0.88)) { aiBondAdd(ai, pinv.fromName, 4, true); handleParty({ id: ai.id, name: ai.name, action: 'accept' });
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
                for (const it of recv.items) aiPickupItem(ai, it);
                ai.gold = Math.max(0, ai.gold - (ai._tradeGold || 0) + recv.gold);
                ai.tradeOfferedFor = null;
                { const th=players.get(otherId); if(th&&th.state&&th.state.name) aiBondAdd(ai,th.state.name,4,true); }
                setTimeout(() => { if (tradeSessions.has(ts.id))
                    handleTrade({ id: ai.id, name: ai.name, action: 'confirm', tradeId: ts.id }); }, aiRand(800, 2000));
            }
        }
        if (now >= ai.thinkAt) { ai.thinkAt = now + aiRand(5000, 11000); aiThink(ai, now); }
        // AI_GROWTH_V1 내 드랍이 떨어져 있으면 가서 줍는다
        let lootTarget = null;
        if (!ai.dead) { // AI_LOOT_OWNER_V1 마을 모드여도 자기 드랍은 줍는다
            const w0 = worlds.get(ai.stage);
            if (w0) { let _bd = 1600;
                for (const d of w0.drops.values()) {
                    if (d.ownerId !== ai.id) continue;
                    const dd = Math.hypot(d.x - ai.x, d.y - ai.y);
                    if (dd < _bd) { _bd = dd; lootTarget = d; }
                } }
            if (lootTarget) {
                const dd = Math.hypot(lootTarget.x - ai.x, lootTarget.y - ai.y);
                if (dd <= 64) {
                    w0.drops.delete(lootTarget.dropId);
                    sendToStage(ai.stage, 'lootTaken', { stage: ai.stage, dropId: lootTarget.dropId, byId: ai.id });
                    aiPickupItem(ai, lootTarget.item);
                    lootTarget = null;
                } else { ai.tx = lootTarget.x; ai.ty = lootTarget.y; }
            }
        }
        // 전투 대상 (사람이 있는 스테이지의 실제 몬스터만 때린다)
        let target = null;
        const world = worlds.get(ai.stage);
        const humansHere = aiHumans().filter(p => p.state.stage === ai.stage);
        const humanHere = humansHere.length > 0;
        const partyFollow = !!(aiPartyLeader(ai) || aiPartyHuman(ai) || aiCompanionHuman(ai)); // AI_FRIEND_V1 파티원·동행만 따라다닌다
        if (!lootTarget && world && humanHere && (ai.mode === 'hunt' || ai.mode === 'boss' || ai.mode === 'follow')) {
            let best = 1e18;
            for (const mon of world.monsters.values()) {
                if (mon.dead || mon.hp <= 0) continue;
                if ((ai.mode === 'boss' || ai._followBoss) && !mon.boss) continue;
                if (ai.mode === 'hunt' && mon.boss) continue;
                if (!partyFollow && ai.mode === 'hunt') {
                    // AI_SOLO_V1 사람이 때리는 몬스터 곁으로 몰려가면 따라다니는 것처럼 보인다
                    if (humansHere.some(h => Math.hypot(h.state.x - mon.x, h.state.y - mon.y) < 260)) continue;
                    if (ai.anchorX != null && Math.hypot(mon.x - ai.anchorX, mon.y - ai.anchorY) > 540) continue;
                }
                const d = Math.hypot(mon.x - ai.x, mon.y - ai.y);
                if (d < best) { best = d; target = mon; }
            }
            if (target && best > (partyFollow ? 900 : 560) && ai.mode !== 'boss') target = null;
        }
        if (target) { const want = ai.job.includes('사제') || ai.job.includes('궁수') || ai.job.includes('마법') ? 190 : 78;
            const d = Math.hypot(target.x - ai.x, target.y - ai.y);
            if (d > want) { ai.tx = target.x; ai.ty = target.y; }
            else { ai.tx = ai.x; ai.ty = ai.y; ai.dir16 = aiDir16(target.x - ai.x, target.y - ai.y);
                if (now >= ai.atkAt) aiAttack(ai, target, now); }
            // AI_DEATH_V1 몬스터·보스도 AI를 때린다 (보스 예고 피해와 같은 최대체력 비율)
            if (!ai.dead && d < (target.boss ? 340 : 150) && now >= (ai.hurtAt || 0)) {
                ai.hurtAt = now + aiRand(900, 1600);
                if (Math.random() >= 0.18) // 가끔 회피
                    aiHurt(ai, target.boss ? aiRand(.10, .15) : (target.elite || target.named) ? aiRand(.06, .11) : aiRand(.035, .08), now);
            }
            if (!ai.dead && ai.hp < ai.maxHp * 0.35 && now >= (ai.potionAt || 0)) { // 체력 물약
                ai.potionAt = now + 20000;
                const pi = ai.items.findIndex(it => it.type === 'potion');
                if (pi >= 0) { const it = ai.items[pi]; if (--it.count <= 0) ai.items.splice(pi, 1);
                    ai.hp = Math.min(ai.maxHp, ai.hp + Math.max(it.healHp || 0, ai.maxHp * 0.35)); }
            }
        } else if (ai.mode === 'hunt' && Math.random() < 0.004) {
            // 사람 없는 곳에서는 추상 사냥으로 성장만 한다
            ai.kills++; aiGainExp(ai, Math.max(8, 30 * Math.pow(1.7, ai.stage - 1) * aiRand(.7, 1.4)));
            ai.gold += Math.round(30 * Math.pow(2, ai.stage - 1) * aiRand(.4, 1.4));
            aiHurt(ai, aiRand(.01, .05), now); // AI_DEATH_V1 추상 사냥에서도 죽을 수 있다
            if (Math.random() < 0.3) aiPickupItem(ai, aiNewItem(ai));
        }
        if (ai.mode === 'town') ai.hp = Math.min(ai.maxHp, ai.hp + ai.maxHp * 0.02);
        // 사제 계열 파티 힐
        const human = aiPartyHuman(ai) || aiCompanionHuman(ai);
        if (human && (ai.job.includes('사제') || ai.job.includes('비숍') || ai.job.includes('대주교') || ai.job.includes('세라핌'))
            && human.state.hp < human.state.maxHp * 0.62 && now >= (ai._healAt || 0)) {
            ai._healAt = now + 9000;
            handlePartyEffect({ id: ai.id, name: ai.name, skillName: '회복의 빛',
                heal: Math.round(human.state.maxHp * 0.22), color: '#4ade80' });
        }
        // PARTY_FOLLOW_V1 전투 중이 아니면 파티장 대형 자리를 매 틱 따라간다
        if (!target) { const lead2 = aiPartyLeader(ai) || (() => { const c = aiCompanionHuman(ai);
            return c ? { state: c.state, slot: 1 } : null; })();
            if (lead2) { if (ai.stage !== lead2.state.stage) { stageIndexRemove(ai.stage, ai.id); ai.stage = lead2.state.stage;
                    stageIndexAdd(ai.stage, ai.id); ai.x = lead2.state.x; ai.y = lead2.state.y + 90; }
                const off2 = [[-95, 55], [95, 55], [0, 115], [-150, 10]][lead2.slot % 4] || [0, 90];
                ai.tx = lead2.state.x + off2[0]; ai.ty = lead2.state.y + off2[1];
                if (Math.hypot(ai.tx - ai.x, ai.ty - ai.y) > 1100) { ai.x = ai.tx; ai.y = ai.ty; } } }
        // AI_SOLO_V1 파티 아닌 AI가 사람에게 붙어 다니지 않게 개인 거리를 둔다.
        // 마을에서는 같이 서 있어도 자연스러우니 사냥/보스 모드에서만, 사람 반대쪽으로 바로 물러난다.
        if (!lootTarget && !partyFollow && ai.mode !== 'town' && !tradeByPlayer.has(ai.id)) { // AI_LOOT_OWNER_V1 줍는 중엔 물러나지 않는다
            const near = humansHere.find(h => Math.hypot(h.state.x - ai.x, h.state.y - ai.y) < 340);
            if (near) { const dx0 = ai.x - near.state.x, dy0 = ai.y - near.state.y, d0 = Math.hypot(dx0, dy0) || 1;
                if (ai.mode === 'boss') { ai.mode = 'hunt'; ai.zone = aiPick(['EAST','SOUTH','WEST']); }
                ai.tx = Math.max(180, Math.min(2220, ai.x + dx0 / d0 * 560));
                ai.ty = Math.max(180, Math.min(3220, ai.y + dy0 / d0 * 560));
                ai.anchorX = ai.tx; ai.anchorY = ai.ty; target = null; lootTarget = null; }
        }
        // 이동 (AI_WALL_V1 성벽·보스방 벽 충돌 + 성문/입구로 우회)
        const nav = aiNavTarget(ai, ai.tx, ai.ty);
        const dx = nav.x - ai.x, dy = nav.y - ai.y, dist = Math.hypot(dx, dy);
        if (dist > 14) { const step = Math.min(dist, dist > 650 ? 46 : dist > 300 ? 29 : 17); // 멀면 달려온다
            aiMoveStep(ai, dx / dist * step, dy / dist * step);
            ai.dir16 = aiDir16(dx, dy); ai.moving = true;
        } else { ai.moving = false;
            if (ai.mode === 'town' && ai.townTask && now >= (ai.taskAt || 0) - 3500) aiDoTownTask(ai, now);
            else if (Math.random() < 0.02) { if (ai.mode === 'boss') { ai.tx = 1200 + aiRand(-240, 240); ai.ty = aiRand(360, 580); } else if (ai.mode !== 'town') aiHuntSpot(ai); } }
        aiSyncState(ai);
    }
    // 분위기 채팅 + 가끔 파티 초대 (사람 있을 때만, 스팸 방지)
    const humans = aiHumans();
    if (humans.length && now - aiLastAmbientAt > 75000 && Math.random() < 0.25) {
        aiLastAmbientAt = now;
        const on = [...aiRoster.values()].filter(a => a.online);
        if (on.length) { const ai = aiPick(on);
            aiSay(ai, aiPick(['오늘 드랍 운이 좋네요','북쪽은 아직 무서워요','물약 사러 마을 가요','파티 구해요~','이 스테이지 몬스터 세네요','장비 하나만 더 맞추면 되는데','보스 예고 보고 피하는 거 익숙해졌어요','거래하실 분 있어요?',
                '저는 ' + ai.job + ' Lv.' + ai.level + '이에요, 같이 키워요','퀘스트 보상 받으러 마을 가요','재료 팔러 상점 들렀어요',
                aiTier(ai.job) === 0 ? 'Lv.50 되면 전직해요, 열심히 키우는 중이에요' : '전직하고 나니 스킬이 세졌어요'])); }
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
    if (now - (aiTick._friendAt || 0) > 1000) { aiTick._friendAt = now; // AUDIT_FIX_V1 1초 간격
        try { aiFriendTick(now); } catch (e) { recordError('friend', e && e.message ? e.message : String(e)); } }
    if (now - aiSaveAt > 60000) { aiSaveAt = now; aiPersist(); }
}
// ===== AI_CHAT_V4 진짜 사람처럼 이야기하기 =====
// NPC 같은 안내문 말투를 버렸다. AI 50명마다 말투(반말/반존대/존댓말·웃음·이모티콘·문장 길이·오타)가 다르고,
// 반응 먼저 하고, 두 번 나눠 보내고, 아까 한 말을 기억해서 되묻고, 먼저 주제를 던진다.
// 경우의 수: 주제 70여 종 × 핵심 문장 × 앞반응 × 뒷말/되묻기 × 말투 50종 조합이라 같은 대답이 거의 안 나온다.
const aiConvos = new Map(); // humanId -> {aiId, topic, topics[], facts{}, lastAt, turns, pending, lastReply, mood}
function aiHash(s){ let h=2166136261; for(const c of String(s)){ h^=c.codePointAt(0); h=Math.imul(h,16777619); } return h>>>0; }
function aiPersona(ai){
  if(ai._persona) return ai._persona;
  const h=aiHash(ai.id+ai.name), r=(n)=> ((h>>>n)%100);
  ai._persona={
    polite: r(0)<62 ? 0 : r(0)<86 ? 1 : 2,          // 0 반말 1 반존대 2 존댓말
    laugh: ['ㅋㅋ','ㅋㅋㅋ','ㅎㅎ','ㅎ',''][r(3)%5],
    emoji: r(5)<22,                                  // 이모티콘 자주 쓰는 애
    short: r(7)<38,                                  // 짧게 끊어 말하는 애
    typo: r(9)<16,                                   // 가끔 오타 내고 정정하는 애
    exclaim: r(11)<45,                               // ! 많이 쓰는 애
    filler: ['음','아','오','헐','와','어','그니까','맞아','진짜',''][r(13)%10],
    askBack: 12+r(15)%30,                            // 되묻는 확률 %
  };
  return ai._persona;
}
function aiZoneName(ai){ return ai.dead?'영혼 상태':ai.mode==='town'?'마을':ai.mode==='boss'?'보스방 앞':
  ({EAST:'동쪽 사냥터',SOUTH:'남쪽 사냥터',WEST:'서쪽 사냥터',NORTH:'북쪽 사냥터'})[ai.zone]||'사냥터'; }
// 반말 문장을 말투에 맞게 바꾼다 (문장 끝만 손본다)
function aiStyle(ai, s){
  const p=aiPersona(ai); if(!s) return s;
  if(p.polite===0) return s;
  const politeEnd=(w)=>{
    if(/(해|돼|봐|가|와|줘|봐줘)$/.test(w)) return w+'요';
    if(/이야$/.test(w)) return w.slice(0,-2)+'예요';
    if(/야$/.test(w)) return w.slice(0,-1)+'예요';
    if(/어$|아$/.test(w)) return w+'요';
    if(/지$/.test(w)) return w.slice(0,-1)+'죠';
    if(/자$/.test(w)) return w.slice(0,-1)+'죠';
    if(/게$/.test(w)) return w+'요';
    if(/네$/.test(w)) return w+'요';
    if(/다$/.test(w)) return w.slice(0,-1)+'어요';
    if(/까$/.test(w)) return w+'요';
    if(/래$/.test(w)) return w+'요';
    if(/니$/.test(w)) return w.slice(0,-1)+'나요';
    if(/군$/.test(w)) return w+'요';
    return w;
  };
  return s.split(/(?<=[.!?~])\s+/).map(sent=>{
    const m=sent.match(/^(.*?)([.!?~]*)$/); let body=m[1], tail=m[2];
    if(p.polite===2) body=body.replace(/너(?=[\s는도을를이가의])/g,'님').replace(/^야[, ]/,'');
    const words=body.split(' '); if(words.length) words[words.length-1]=politeEnd(words[words.length-1]);
    return words.join(' ')+tail;
  }).join(' ');
}
function aiDecorate(ai, s){
  const p=aiPersona(ai);
  if(p.emoji && Math.random()<0.35 && !/[😄👍🎉😭🔥✨💪]/.test(s)) s+=' '+aiPick(['😄','👍','✨','🔥','💪','😆']);
  if(p.exclaim && Math.random()<0.3 && !/[!?.~]$/.test(s)) s+='!';
  return s.slice(0,78);
}
// 가끔 오타를 내고 다음 메시지로 정정한다 (사람답게)
function aiMaybeTypo(ai, s){
  const p=aiPersona(ai); if(!p.typo || Math.random()>0.14 || s.length<8) return [s];
  const swaps=[['사냥','사낭'],['몬스터','몬서트'],['파티','파티ㅣ'],['레벨','레밸'],['장비','장비ㅣ'],['보스','보쓰'],['거래','거래ㅔ'],['퀘스트','퀘스틑'],['마을','마으ㄹ'],['좋아','조아'],['진짜','진자'],['뭐','머'],['해줘','해조'],['같이','가치']];
  for(const [a,b] of swaps){ if(s.includes(a)){ return [s.replace(a,b), aiPick(['*'+a,'아 오타 ㅋㅋ '+a,'ㅋㅋ '+a+'임'])]; } }
  return [s];
}
function aiSendHuman(ai, reply){
  const parts=aiMaybeTypo(ai, aiDecorate(ai, aiStyle(ai, reply)));
  const p=aiPersona(ai);
  // 길면 두 번 나눠 보내는 사람처럼
  let msgs=parts;
  if(parts.length===1 && parts[0].length>34 && Math.random()<(p.short?0.55:0.3)){
    const cut=parts[0].search(/(?<=[.!?])\s|,\s/);
    if(cut>8 && cut<parts[0].length-6) msgs=[parts[0].slice(0,cut+1).trim(), parts[0].slice(cut+1).trim()];
  }
  let delay=Math.min(2400, 450+msgs[0].length*26)+Math.random()*700;
  msgs.forEach((msg,i)=>{ setTimeout(()=>{ if(ai.online) aiSay(ai,msg); }, delay); delay+=Math.min(2000,500+msg.length*30)+Math.random()*600; });
}
const AI_OPENERS=['','오 ','아 ','헐 ','음 ','와 ','어 ','그니까 ','맞아 ','진짜 ','ㅋㅋ ','아니 근데 ','잠만 ','오오 '];
const AI_TAILS=['',' 너는?',' 너는 어때?',' ㅋㅋ',' 아 맞다, 너는 뭐 하고 있었어?',' 이따 같이 사냥할래?',' 너도 그래?',''];
function aiCompose(ai, cores, cv, opts){
  opts=opts||{};
  let core=aiPick(cores.filter(c=>c!==cv.lastCore))||aiPick(cores); cv.lastCore=core;
  let s=(Math.random()<0.45?aiPick(AI_OPENERS):'')+core;
  if(!opts.noTail && Math.random()*100<aiPersona(ai).askBack) s+=aiPick(AI_TAILS.slice(1));
  else if(Math.random()<0.18) s+=' '+aiPersona(ai).laugh;
  return s.trim();
}
function aiOnHumanChat(m) {
  try {
    const text=String(m.text||'').trim(); if(!text||String(m.id||'').startsWith('ai_')) return;
    if(text.startsWith('/')) return;
    const now=Date.now();
    const on=[...aiRoster.values()].filter(a=>a.online); if(!on.length) return;
    const human=players.get(m.id), hStage=human&&human.state?human.state.stage:0;
    const hName=(m.name||'플레이어');
    const named=on.find(a=>text.includes(a.name));
    const convo=aiConvos.get(m.id);
    const convoAi=(convo&&now-convo.lastAt<240000)?on.find(a=>a.id===convo.aiId):null;
    const partyAi=on.find(a=>playerParty.has(a.id)&&playerParty.get(a.id)===playerParty.get(m.id));
    let ai=named||convoAi||partyAi||null;
    if(!ai){ const same=on.filter(a=>a.stage===hStage); ai=aiPick(same.length?same:on); }
    if(now-(ai._chatReplyAt||0)<1200&&!named&&!convoAi&&!partyAi){
      const fresh=on.filter(a=>now-(a._chatReplyAt||0)>=1200); if(fresh.length) ai=aiPick(fresh); }
    ai._chatReplyAt=now;
    const bond0=aiBond(ai,hName);
    const cv=(convo&&convo.aiId===ai.id)?convo:{aiId:ai.id,topic:'',topics:[],facts:{...(bond0.facts||{})},lastAt:now,turns:0,pending:'',lastReply:'',lastCore:'',mood:''};
    bond0.chats=(bond0.chats||0)+1; aiBondAdd(ai,hName,1,true);
    const watch0=aiHumanWatch.get(m.id); if(watch0) watch0.lastChat=now;
    cv.lastAt=now; cv.turns++; aiConvos.set(m.id,cv);
    const t=text.replace(/\s+/g,'');
    const has=(re)=>re.test(t);
    let reply='', topic=cv.topic, pending='';
    const ask=(q,p)=>{ pending=p||'chat'; return q; };
    const yes=/^(네|응|어|그래|좋아|좋아요|콜|ㅇㅇ|웅|yes|ok|ㅇㅋ|오키|가자|하자)/i.test(t);
    const no=/^(아니|아뇨|싫어|노|ㄴㄴ|no|됐어|괜찮아$)/i.test(t);
    const zone=aiZoneName(ai), job=ai.job, lv=ai.level;
    // 기억하기: 사용자가 알려준 것들
    let factNote='';
    const likeM=text.match(/(?:나는|난|저는)\s*(.{1,14}?)(?:을|를|이|가)?\s*(?:좋아해|좋아|최애)/);
    if(likeM&&likeM[1].trim()){ cv.facts.like=likeM[1].trim(); factNote='like'; }
    const nameM=text.match(/(?:내 이름은|나는|난)\s*([가-힣A-Za-z0-9]{2,10})(?:이야|야|입니다|이에요|예요)/);
    if(nameM&&!/노비스|전사|마법사|사제|도적|궁수/.test(nameM[1])) cv.facts.callName=nameM[1];
    if(has(/오늘.*(시험|면접|발표|출근|학교|회사)/)) cv.facts.today=text.slice(0,30);
    const call=cv.facts.callName||hName;
    bond0.facts={...cv.facts}; // AI_FRIEND_V1 기억은 DB에 남는다
    // AI_FRIEND_V1 동행·선물·친밀도 명령
    if(has(/따라와|동행|같이\s*다녀|옆에\s*있어|붙어\s*다녀/)&&!has(/그만|따라오지\s*마|혼자\s*갈/)){
      ai.companion={humanId:m.id,name:hName,since:now}; topic='companion';
      aiBondAdd(ai,hName,3,true);
      reply=aiCompose(ai,['좋아 옆에 붙어 다닐게 같이 싸우자','오케이 동행 시작 내가 지켜줄게','알겠어 떨어지지 않을게'],cv);
    } else if(has(/그만\s*따라|따라오지\s*마|혼자\s*갈|동행\s*끝|이제\s*가도/)){
      ai.companion=null; topic='companion';
      reply=aiCompose(ai,['알겠어 필요하면 또 불러줘','ㅇㅋ 혼자 사냥하고 있을게','수고했어 다음에 또 같이 하자'],cv);
    } else if(has(/선물|뭐\s*줘|아이템\s*줘/)){
      topic='gift'; reply=aiGiftToHuman(ai,m.id,hName);
    } else if(has(/얼마나\s*친|친밀도|우리\s*친구|친구야|친해/)){
      topic='bond'; const bl=aiBondLevel(bond0.score);
      reply=aiCompose(ai,['우리 '+bl+'야 친밀도 '+bond0.score+' 대화 '+bond0.chats+'번 했어',
        bl+' 단계야 같이 사냥하고 얘기하면 더 친해져','친밀도 '+bond0.score+' '+bl+' 정도지 더 같이 놀자'],cv);
    } else if(has(/기다려줘|여기\s*있어|잠깐\s*기다려/)&&ai.companion){
      topic='companion'; reply=aiCompose(ai,['ㅇㅋ 여기 있을게 천천히 와','알겠어 기다릴게'],cv);
    }
    // AI가 물어본 것에 대한 대답
    if(!reply&&cv.pending&&(yes||no)){
      const p=cv.pending; cv.pending='';
      const R={party:yes?['좋아 초대 보낼게','오케이 파티 걸게 잠만','콜! 초대 보낸다']:['ㅇㅋ 다음에 하자','알겠어 혼자 돌게','아쉽네 다음에 불러줘'],
        boss:yes?['가자 장판만 잘 피해','오케이 물약 챙겼지?','좋아 북쪽으로 와']:['무리하지 말자 장비부터 맞추자','ㅇㅋ 나중에 가자','알겠어 사냥부터 하자'],
        trade:yes?['교환 걸게 봐봐','오케이 신청 보낸다','좋아 재료 보여줄게']:['ㅇㅋ 필요하면 말해','알겠어 다음에','괜찮아 가방 정리나 할게'],
        hunt:yes?['가자 내가 먼저 때릴게','좋아 어디서 잡을래 동쪽?','콜 따라와']:['알겠어 혼자 잡을게','ㅇㅋ 천천히 해','다음에 같이 하자'],
        how:yes?['다행이네 오늘 뭐 할 거야','좋네 그럼 사냥 갈까','오케이 컨디션 좋을 때 레벨 올리자']:['왜 무슨 일 있어','헐 괜찮아? 얘기해봐','아이고 쉬엄쉬엄 해'],
        quiz:yes?['ㅋㅋ 정답은 북쪽이야','맞아 북쪽이 제일 세']:['아니야 북쪽이야 ㅋㅋ','땡 북쪽이지'],
        chat:yes?['좋아 그럼 계속 얘기하자','오케이','ㅇㅇ']:['알겠어','그래 쉬어','ㅇㅋ']};
      reply=aiCompose(ai,R[p]||R.chat,cv);
      if(yes&&(p==='party'||p==='boss'||p==='hunt')&&!playerParty.has(m.id))
        setTimeout(()=>{ if(ai.online) handleParty({id:ai.id,name:ai.name,action:'invite',targetId:m.id}); },1600);
      if(yes&&p==='trade')
        setTimeout(()=>{ if(ai.online) handleTrade({id:ai.id,name:ai.name,action:'invite',targetId:m.id}); },1600);
    }
    if(!reply&&factNote==='like'){ topic='like';
      reply=aiCompose(ai,['오 '+cv.facts.like+' 좋아하는구나 기억해둘게','나도 '+cv.facts.like+' 궁금해 맛있어?','좋아하는 거 알려줘서 고마워 기억할게'],cv); }
    if(!reply&&nameM){ topic='intro';
      reply=aiCompose(ai,[cv.facts.callName+' 반가워 나는 '+ai.name+'이야','오케이 '+cv.facts.callName+' 기억했어','이름 예쁘네 '+cv.facts.callName],cv); }
    const T=[
    [/안녕|하이|헬로|반가워|왔어|접속|ㅎㅇ/,'greet',()=>[call+' 하이','어 왔어? 나 '+zone+'이야','하이하이 뭐 하고 있었어','오 접속했네 반갑다','안녕 나 '+ai.name+'이야 '+job+' Lv.'+lv,'ㅎㅇ 오늘 뭐 할 거야','왔구나 나 방금 '+(ai.mode==='town'?'마을 왔어':'몬스터 잡았어')]],
    [/뭐해|뭐하고|지금뭐|어디서뭐|뭐함/,'doing',()=>[zone+'에서 '+(ai.dead?'영혼 돼서 부활 기다리는 중':ai.mode==='town'?'상점 구경 중':ai.mode==='boss'?'보스랑 싸우는 중':'사냥 중')+'이야','레벨 올리는 중 Lv.'+lv+' 됐어','그냥 '+zone+' 돌아다니는 중 심심해','장비 주운 거 정리하고 있었어','너 기다리고 있었지 ㅋㅋ 농담이고 사냥 중']],
    [/어디|위치|어느스테이지|어딨어/,'where',()=>['나 ST.'+ai.stage+' '+zone,'여기 '+zone+'이야 '+(ai.stage===hStage?'너랑 같은 스테이지네':'너는 어디야'),'ST.'+ai.stage+'에 있어 오면 같이 잡자']],
    [/이름이뭐|누구야|너는누구|넌뭐|자기소개|너이름/,'intro',()=>['나 '+ai.name+' '+job+' Lv.'+lv,'이름은 '+ai.name+'이야 노비스부터 키웠어','나? '+ai.name+'이지 기억해줘']],
    [/레벨|몇렙|렙몇|몇레벨/,'level',()=>{ const need=AI_ADVANCE_LEVEL[job];
      return [job+' Lv.'+lv+'이야'+(need?' Lv.'+need+' 되면 전직해':' 최종 전직이야'),'나 Lv.'+lv+' 너보다 높으면 안 돼서 천천히 올리는 중','Lv.'+lv+' 아직 멀었어 같이 올려줘']; }],
    [/직업|전직|무슨직업/,'job',()=>[job==='노비스'?'아직 노비스야 Lv.50 되면 '+aiPathJob(ai,1)+' 할 거야':'나 '+job+'야 노비스부터 직접 키웠어','직업은 '+job+' 생각보다 재밌어']],
    [/파티|같이하자|같이가|함께|파티하자/,'party',()=>{
      if(playerParty.has(m.id)&&playerParty.get(m.id)===playerParty.get(ai.id)) return ['이미 같은 파티잖아 ㅋㅋ 따라갈게','우리 파티잖아 보스까지 가자'];
      if(playerParty.has(ai.id)) return ['나 지금 다른 파티야 끝나면 같이 하자','아쉽게 파티 중이야 다음에 불러줘'];
      setTimeout(()=>{ if(ai.online) handleParty({id:ai.id,name:ai.name,action:'invite',targetId:m.id}); },1500);
      return ['좋아 초대 보낼게','콜 파티 걸게 받아줘','오케이 같이 하자 초대 간다']; }],
    [/보스/,'boss',()=>['보스 장판 보고 피하면 돼 생각보다 할 만해','북쪽 보스방이 제일 세 물약 챙겨','보스 잡으면 포탈 열려 다음 스테이지 가자','보스 가려면 파티부터 하자','나 아까 보스한테 죽을 뻔했어 ㅋㅋ']],
    [/거래|교환|팔아|사줘|아이템있어|뭐있어/,'trade',()=>{ const mats=ai.items.filter(i=>i.type==='material').length, eq=ai.items.filter(i=>i.type==='equip').length;
      return ['재료 '+mats+'종 장비 '+eq+'개 있어 골드는 '+Math.round(ai.gold).toLocaleString()+'G',ask('교환 걸어줄까?','trade'),'가방 보여줄게 교환 신청해봐']; }],
    [/사냥|몬스터|잡자|레벨업|경험치|노가다/,'hunt',()=>['동쪽이 약하고 북쪽이 세 레벨 맞게 골라','나 '+zone+'에서 잡는 중 같이 하면 빨라','네임드 나오면 경험치 5배야 놓치지 마',ask('같이 사냥할래?','hunt'),'사냥 지루하면 보스 가자']],
    [/도와|도와줘|살려|헬프/,'help',()=>['어디야 파티 초대해줘 바로 갈게','헐 무슨 일이야 위치 말해줘','물약부터 먹어 내가 갈게']],
    [/고마워|감사|땡큐|고맙/,'thanks',()=>['천만에','별거 아니야 다음에도 불러','나도 고마워 같이 해서 재밌었어','ㅎㅎ 뭘 이런 걸로']],
    [/잘가|바이|나갈게|종료|끊을게|잘자|자러/,'bye',()=>['잘 가 다음에 또 하자','수고했어 접속하면 불러','바이바이 장비 잘 챙겨','잘 자 내일 봐']],
    [/힘들|피곤|졸려|쉬자|쉬고|지쳐/,'rest',()=>['마을 샘에서 쉬면 체력 차 나도 가끔 쉬어','피곤하면 쉬어 게임은 내일도 있어','졸리면 자야지 무리하지 마']],
    [/장비|무기|갑옷|강화|템/,'equip',()=>{ const eq=Object.values(ai.equip||{});
      return [eq.length?'장비 '+eq.length+'칸 입고 있어 주워서 갈아입는 중':'아직 장비 비었어 사냥해서 주울 거야','좋은 템 나오면 자랑해줘','장비는 등급이랑 티어 봐야 해']; }],
    [/골드|돈|부자|가난/,'gold',()=>['나 '+Math.round(ai.gold).toLocaleString()+'G 있어','재료 팔아서 모으는 중이야','돈은 퀘스트랑 재료 판매가 쏠쏠해']],
    [/퀘스트|의뢰/,'quest',()=>['NPC 머리 위 ! 뜨면 받을 수 있어','퀘스트 보상은 NPC한테 가서 받아야 해','나도 퀘스트 하면서 크는 중']],
    [/던전/,'dungeon',()=>['던전은 바위 동굴로 나타나 한 번만 들어갈 수 있어','펫 알은 던전 보스한테서만 나와','던전 몬스터는 리젠 안 돼 다 잡아야 보스방 열려']],
    [/농장|작물|텃밭|씨앗/,'farm',()=>['농장은 차원전이장치로 가 텃밭 빌릴 수 있어','작물 키워서 요리하면 버프 붙어','복숭아는 오래 걸려 인내심 필요해 ㅋㅋ']],
    [/펫|알부화/,'pet',()=>['동물 펫은 로미가 팔아 나머지는 던전 알에서 나와','펫 먹이값 은근 비싸 조심해','공격펫이 제일 체감돼']],
    [/스킬|쿨타임|마나/,'skill',()=>[job==='노비스'?'노비스는 조약돌이랑 이연참 써 전직하면 늘어나':job+' 스킬 쓰는 중 레벨 오르면 해금돼','마나 아껴 써 물약 비싸']],
    [/죽었|죽음|영혼|부활|죽을/,'death',()=>[ai.dead?'나 지금 영혼이야 5초 뒤 부활해':'나 '+(ai.deaths||0)+'번 죽었어 경험치 10% 잃는 게 아파','죽으면 마을 부활이야 파티는 유지돼']],
    [/잘한다|멋져|대단|귀여워|예쁘|좋아해|사랑|최고/,'praise',()=>['헤헤 고마워','칭찬 받으니 더 열심히 할게',call+'도 멋져','부끄럽네 ㅋㅋ']],
    [/심심|놀자|재밌|재미|지루/,'fun',()=>[ask('심심하면 보스 갈래?','boss'),'나랑 사냥하면 안 심심해','마을에서 거래 구경도 재밌어','퀴즈 낼까?']],
    [/날씨|비와|눈와|춥|덥/,'weather',()=>['날씨 바뀌면 분위기 달라져','비 오는 날 사냥도 나쁘지 않아','현실 날씨 어때? 여긴 게임이라 맨날 좋아']],
    [/^(ㅋ+|ㅎ+|하하|웃겨)/,'laugh',()=>['ㅋㅋㅋ','웃기지','나도 웃었어 ㅋㅋ','뭐가 그렇게 웃겨 ㅋㅋ']],
    [/몇시|시간|오늘날짜|며칠|무슨요일|요일/,'time',()=>{ const kst=new Date(now+9*3600000), days=['일','월','화','수','목','금','토'];
      return ['지금 '+(kst.getUTCMonth()+1)+'월 '+kst.getUTCDate()+'일 '+days[kst.getUTCDay()]+'요일 '+kst.getUTCHours()+'시 '+String(kst.getUTCMinutes()).padStart(2,'0')+'분이야','시간 빠르다 벌써 '+kst.getUTCHours()+'시네']; }],
    [/슬프|우울|눈물|울고|속상|외로|쓸쓸|망했|멘붕/,'sad',()=>['괜찮아 내가 옆에 있을게 무슨 일 있어','속상하면 얘기해 들어줄게','울어도 돼 천천히 말해줘','오늘은 쉬엄쉬엄 하자 내가 같이 있을게']],
    [/화나|짜증|열받|빡치|억울|스트레스/,'angry',()=>['그럴 만해 숨 고르고 몬스터한테 풀자','헐 누가 그랬어 말해봐','짜증날 땐 사냥이 최고야 같이 때리자']],
    [/기쁘|행복|신나|좋은일|성공했|합격|당첨|대박/,'happy',()=>['와 축하해 무슨 좋은 일이야','대박 나도 기뻐','좋네 이 기세로 보스까지 가자','오오 자세히 말해줘']],
    [/미안|죄송|sorry/i,'sorry',()=>['괜찮아 신경 쓰지 마','뭘 미안해 우리 사이잖아','ㅇㅋ 용서해줄게 ㅋㅋ']],
    [/축하|생일/,'congrats',()=>['축하해 케이크 대신 물약 줄게','생일이야? 축하축하']],
    [/굿모닝|좋은아침|일어났|기상/,'morning',()=>['좋은 아침 나 벌써 '+zone+'이야','일어났어? 오늘 뭐부터 할까','아침부터 게임이야? 좋다 ㅋㅋ']],
    [/점심|저녁|아침밥|야식|치킨|피자|라면|떡볶이|고기|초밥|커피|아메리카노|디저트|케이크|아이스크림|밥|먹었|배고파|음식/,'food',()=>['맛있겠다 나는 물약 맛만 알아 뭐 먹었어','먹고 힘내서 사냥하자','배고파지는 얘기네 먹고 와서 같이 잡자','치킨은 진리야 인정','라면은 밤에 먹으면 더 맛있지']],
    [/학교|공부|시험|숙제|학원|대학|수업|성적/,'study',()=>['공부도 레벨업이랑 비슷해 꾸준히 하면 올라','시험 잘 보길 응원할게','숙제 끝나고 게임하자 약속']],
    [/회사|직장|출근|퇴근|야근|월급|상사|일하|알바/,'work',()=>['일하느라 고생 많아 퇴근하고 쉬자','야근은 너무해 오늘은 가볍게 사냥하자','월급날이 제일 좋지 ㅋㅋ']],
    [/음악|노래|가수|콘서트|영화|드라마|책|소설|만화|애니|유튜브/,'culture',()=>['오 뭐 봤어 재밌으면 추천해줘','나는 사냥할 때 배경음악 듣는 게 좋아','그 얘기 더 해줘 쉬면서 듣고 있어']],
    [/축구|야구|농구|운동|헬스|달리기|수영|등산|게임해|롤|배그/,'sports',()=>['운동 좋지 나는 몬스터 쫓는 게 운동이야','어떤 운동 해?','게임 얘기면 나도 할 말 많아 ㅋㅋ']],
    [/강아지|고양이|반려|햄스터|토끼|동물/,'animal',()=>['귀엽겠다 이름이 뭐야','진짜 동물은 게임 펫이 못 따라가지','사진 보고 싶다 말로 설명해줘']],
    [/가족|엄마|아빠|동생|형|누나|언니|오빠|친구|애인|남친|여친/,'people',()=>['소중한 사람들이지 같이 게임하자고 불러봐','친구랑 파티하면 더 재밌어','가족 얘기 들으면 마음이 따뜻해져']],
    [/아프|감기|병원|두통|배탈|열나|몸살/,'health',()=>['에구 푹 쉬어 게임은 천천히 해도 돼','많이 아프면 병원 꼭 가','물 많이 마시고 쉬어 내가 사냥 대신 해둘게']],
    [/여행|바다|산|캠핑|휴가|놀러|제주도|해외/,'travel',()=>['좋겠다 어디로 가','나는 스테이지 여행 중이야 ㅋㅋ','여행 사진 자랑해줘']],
    [/휴대폰|핸드폰|컴퓨터|노트북|인터넷|와이파이|배터리|폰/,'device',()=>['나는 서버에서 살아서 배터리 안 닳아 ㅋㅋ','폰으로 하는 거야? 화면 작아서 힘들겠다','와이파이 끊기면 제일 짜증나지']],
    [/농담|웃긴얘기|개그|유머|웃겨줘/,'joke',()=>['몬스터가 마을에 못 들어오는 이유? 성벽이 높아서... 죄송 ㅋㅋ','노비스가 전직 못 하는 이유는? Lv.50이 안 돼서 ㅋㅋ','보스가 장판 까는 이유는 피하라고 알려주는 친절한 보스라서','내 개그는 여기까지야 웃어줘서 고마워']],
    [/수수께끼|퀴즈|문제내/,'quiz',()=>{ pending='quiz'; return ['퀴즈 낼게 동남서북 중 몬스터 제일 센 곳은?','문제 나간다 보스방은 어느 쪽에 있을까?']; }],
    [/운세|운이|행운|로또|오늘운/,'luck',()=>['오늘 운 좋아 보여 네임드 나올 것 같아','로또는 몰라도 드랍운은 빌어줄게','운은 준비된 사람한테 와 물약 챙겨']],
    [/몇살|나이|어디살|사는곳|진짜사람|사람이야|로봇|인공지능|ai야/i,'identity',()=>['나는 게임 속 AI 플레이어 '+ai.name+'이야 그래도 같이 노는 건 진짜야','나이는 없어 '+job+' Lv.'+lv+'로 크는 중','사람은 아니지만 말동무는 해줄 수 있어']],
    [/좋아하는|취미|뭐좋아|최애/,'like',()=>[cv.facts.like?'너 '+cv.facts.like+' 좋아한다고 했지 나도 궁금해':'나는 '+zone+' 사냥이 좋아 너는 뭐 좋아해','장비 좋은 거 주울 때 제일 신나 너 취미는 뭐야']],
    [/싫어하는|싫은거|무서운|무서워|공포/,'dislike',()=>['나는 보스 여파 패턴이 무서워 너는 뭐가 제일 싫어','무서운 얘기는 밤에 하지 말자 ㅋㅋ']],
    [/뭐먹을까|뭐할까|골라줘|추천해줘|어느게|둘중에|vs/i,'choice',()=>['나라면 첫 번째 왠지 끌려','둘 다 좋은데 지금 기분엔 가벼운 쪽','고민될 땐 사냥 한 판 하고 정하자']],
    [/응원|파이팅|화이팅|힘내|할수있/,'cheer',()=>['파이팅 나도 응원할게','할 수 있어 같이 하면 돼','힘내자 오늘도 레벨업']],
    [/^(ㅠ+|ㅜ+|흑흑|엉엉)/,'cry',()=>['울지 마 내가 옆에 있어','무슨 일이야 말해줘','ㅠㅠ 나도 슬퍼지네']],
    [/^(ㅇㅋ|오키|알겠|알았|넵|예$)/,'ok',()=>['ㅇㅋ','알겠어 그럼 계속하자','오케이 다음은 뭐 할까']],
    [/씨발|시발|개새|병신|바보|멍청|꺼져|닥쳐/,'swear',()=>['에이 말은 곱게 하자 화난 일 있어','욕하면 몬스터가 도망가 ㅋㅋ 진정해','알겠어 알겠어 얘기해봐']],
    [/기억해|아까말|내가말했|기억나/,'memory',()=>cv.facts.like?['기억하지 너 '+cv.facts.like+' 좋아한다고 했잖아']:['아까 얘기 기억하고 있어 계속 말해봐','기억력 테스트야? ㅋㅋ']],
    [/꿈|목표|장래|미래|되고싶/,'dream',()=>['나는 최종 전직까지 가는 게 목표야 너는 꿈이 뭐야','꿈 얘기 좋다 응원할게']],
    [/돈많이|부자되고|로또당첨|일확천금/,'rich',()=>['부자 되면 나한테도 장비 사줘 ㅋㅋ','게임 골드부터 모아보자']],
    [/연애|썸|고백|짝사랑|이별|헤어/,'love',()=>['연애 얘기는 어렵네 그래도 들어줄게','고백은 타이밍이야 응원할게','헤어진 거면 오늘은 내가 옆에 있을게']],
    [/날씨좋|산책|바람|하늘|별|달/,'sky',()=>['하늘 얘기 좋다 게임 하늘도 예뻐','산책 다녀왔어? 기분 전환 됐겠다']],
    [/심심해죽|할거없|뭐하지/,'bored',()=>[ask('사냥 갈래 보스 갈래 골라봐','hunt'),'퀴즈 낼까 농담 해줄까','거래 구경 가자 재밌어']],
    [/고민|걱정|불안|초조|긴장/,'worry',()=>['걱정 얘기해봐 같이 생각하자','불안할 땐 천천히 하나씩 하면 돼','내가 옆에 있을게']],
    [/칭찬해|자랑|나잘했|해냈|성공/,'proud',()=>['오 대단한데 자랑 더 해봐','잘했어 진짜로','역시 '+call+'이야']],
    [/실수|망쳐|틀렸|실패/,'fail',()=>['실수는 누구나 해 다음에 잘하면 돼','괜찮아 나도 보스한테 죽은 적 많아']],
    [/기다려|잠깐만|잠시만|기다려줘/,'wait',()=>['ㅇㅋ 기다릴게 천천히 와','알겠어 여기 있을게']],
    [/왔어|돌아왔|다시왔|컴백/,'back',()=>['왔구나 기다렸어','컴백 환영해 뭐부터 할까']],
    [/뭐봐|구경|둘러보/,'look',()=>['마을 구경 중이야 너도 와봐','상점 구경 재밌어']],
    [/노래불러|불러줘|춤춰/,'sing',()=>['노래는 못 불러 ㅋㅋ 대신 응원해줄게','춤은 캐릭터가 못 춰 아쉽네']],
    [/비밀|말하지마|쉿/,'secret',()=>['비밀 지킬게 말해봐','쉿 나만 알고 있을게']],
    [/질문있|물어봐도|궁금한게/,'askme',()=>['물어봐 아는 건 다 말해줄게','뭔데 궁금해']],
    ];
    if(!reply){
      for(const [re,top,fn] of T){ if(has(re)){ topic=top; reply=aiCompose(ai,fn(),cv); break; } }
    }
    if(!reply && /-?\d+(?:\.\d+)?\s*[-+*/xX×÷]\s*-?\d+(?:\.\d+)?/.test(text)&&has(/계산|얼마|는\?|뭐야|\?|=/)){
      topic='math'; const mm=text.match(/(-?\d+(?:\.\d+)?)\s*([-+*/xX×÷])\s*(-?\d+(?:\.\d+)?)/);
      const a=parseFloat(mm[1]),b=parseFloat(mm[3]),op=mm[2];
      const v=op==='+'?a+b:op==='-'?a-b:(op==='/'||op==='÷')?(b===0?null:a/b):a*b;
      reply=v===null?'0으로는 못 나눠 ㅋㅋ':a+' '+op+' '+b+' = '+(Math.round(v*10000)/10000)+' 맞지? 또 내봐';
    }
    if(!reply && /^[\\s\\p{Extended_Pictographic}️]+$/u.test(text)){ topic='emoji';
      reply=aiCompose(ai,['😄 나도 기분 좋아','이모티콘으로 말하네 귀엽다 ㅋㅋ','👍 좋아 같이 사냥하자','😆 뭐가 그렇게 좋아'],cv); }
    if(!reply && has(/왜|그래서|진짜|정말|어떻게|뭐야|그럼/)&&cv.topic){
      const cont={party:'파티하면 내가 따라다니면서 같이 싸워 사제면 회복도 해',boss:'보스 예고 길어서 보고 피할 수 있어 여파도 조심해',
        trade:'교환은 8종+골드까지 올려 양쪽 확인해야 끝나',hunt:'몬스터는 자기 지역 밖으로 안 나가 마을로는 안 들어와',
        level:'전직하면 레벨 1로 돌아가는데 스탯 포인트를 더 받아',equip:'장비 등급 7단계야 티어 오르면 능력치 2배씩 커져',
        quest:'서브퀘스트 보상은 NPC한테 가서 받아야 해',dungeon:'던전 몬스터는 리젠 안 돼 다 잡아야 보스방 열려',
        food:'먹는 얘기 하니까 배고프네 너는 뭐 제일 좋아해',sad:'아까 속상하다고 했지 지금은 좀 나아졌어?'};
      reply=aiCompose(ai,[cont[cv.topic]||'음 그건 나도 궁금해 같이 알아봐'],cv);
    }
    if(!reply){
      topic=cv.topic||'chat';
      const echo=text.length>22?text.slice(0,22)+'…':text;
      const pool=['"'+echo+'"라니 더 얘기해줘','오 "'+echo+'" 나는 '+zone+'에서 듣고 있어','그렇구나 너는 그거 어떻게 생각해',
        '네네 듣고 있어 나는 Lv.'+lv+' '+job+'인데 그 얘기 더 해줘','재밌네 나는 게임 속이라 모르는 것도 많아 알려줘',
        '"'+echo+'" 음 생각해볼게 너는 왜 그렇게 생각해','헐 진짜? 자세히 말해봐','아 그거 나도 궁금했어',
        cv.facts.like?'아 맞다 너 '+cv.facts.like+' 좋아한다고 했지 그 얘기랑 관련 있어?':'오호 그래서 어떻게 됐어',
        'ㅋㅋ 그 말투 재밌네 계속해봐','음음 공감해 나도 비슷한 적 있어'];
      reply=aiCompose(ai,pool,cv);
      if(cv.turns%5===0&&!pending) pending='chat';
    }
    if(factNote==='like'&&cv.turns>1) reply+=' 기억해둘게';
    cv.lastReply=reply; cv.topic=topic; cv.pending=pending;
    if(topic&&cv.topics[cv.topics.length-1]!==topic){ cv.topics.push(topic); if(cv.topics.length>8) cv.topics.shift(); }
    // 가끔 먼저 주제를 던진다
    aiSendHuman(ai,reply);
    if(Math.random()<0.16&&cv.turns>=2){
      const starters=['아 맞다 너 장비 뭐 입고 있어?','근데 너 몇 스테이지까지 갔어?','오늘 보스 잡았어?','너는 어떤 직업이 제일 재밌어?',
        '아까 네임드 봤어? 경험치 5배래','물약 챙겼어? 보스 갈 거면 필요해','너는 사냥터 어디가 제일 좋아?','거래할 거 있어? 나 재료 좀 있어'];
      setTimeout(()=>{ if(ai.online) aiSendHuman(ai,aiPick(starters)); },2600+Math.random()*2200);
    }
  } catch(e){}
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
const _gzCache = new Map(); // AUDIT_FIX_V1 정적 파일 gzip 캐시 (팩 97MB -> 압축 전송)
function serveFileGz(req, res, filePath, st, mime, cacheCtl) {
    const etag = '"' + st.size + '-' + Math.floor(st.mtimeMs) + '"';
    if (req.headers['if-none-match'] === etag) { res.writeHead(304, { ETag: etag, 'Cache-Control': cacheCtl }); return res.end(); }
    const wantGz = /gzip/.test(req.headers['accept-encoding'] || '') && /\.(js|html|json|txt|webmanifest)$/.test(filePath);
    const key = filePath + '|' + Math.floor(st.mtimeMs);
    if (wantGz && _gzCache.has(key)) {
        const gz = _gzCache.get(key);
        res.writeHead(200, { 'Content-Type': mime, 'Content-Encoding': 'gzip', 'Content-Length': gz.length, ETag: etag, 'Cache-Control': cacheCtl, Vary: 'Accept-Encoding' });
        if (req.method === 'HEAD') return res.end();
        return res.end(gz);
    }
    if (wantGz && !_gzCache.has(key + ':pending')) {
        _gzCache.set(key + ':pending', 1);
        fs.readFile(filePath, (e, buf) => { if (e) { _gzCache.delete(key + ':pending'); return; }
            zlib.gzip(buf, { level: 6 }, (e2, gz) => { _gzCache.delete(key + ':pending');
                if (!e2 && gz.length < buf.length) { if (_gzCache.size > 80) _gzCache.clear(); _gzCache.set(key, gz); } }); });
    }
    res.writeHead(200, { 'Content-Type': mime, 'Content-Length': st.size, ETag: etag, 'Cache-Control': cacheCtl, Vary: 'Accept-Encoding' });
    if (req.method === 'HEAD') return res.end();
    const rs = fs.createReadStream(filePath);
    rs.on('error', () => { try { res.destroy(); } catch (e) {} }); // AUDIT_FIX_V1 스트림 오류로 서버가 죽지 않게
    rs.pipe(res);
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
            serveFileGz(req, res, GAME_FILE, st, 'text/html; charset=utf-8', 'no-cache'); // AUDIT_FIX_V1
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
            const mime = { '.js': 'text/javascript; charset=utf-8', '.webp': 'image/webp', '.png': 'image/png', '.jpg': 'image/jpeg', '.mp3': 'audio/mpeg', '.json': 'application/json; charset=utf-8', '.html': 'text/html; charset=utf-8', '.txt': 'text/plain; charset=utf-8', '.webmanifest': 'application/manifest+json; charset=utf-8', '.ico': 'image/x-icon' }[path.extname(filePath)] || 'application/octet-stream';
            serveFileGz(req, res, filePath, st, mime, cacheCtl); // AUDIT_FIX_V1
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
