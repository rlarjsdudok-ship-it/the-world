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
        const r = await fetch(DB_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + DB_TOKEN, 'Content-Type': 'application/json' }, body: JSON.stringify(cmd), signal: AbortSignal.timeout(5000) }); // SERVER_OPT_V1 DB 지연이 로그인을 무기한 막지 않게
        const j = await r.json();
        return j.result;
    } catch (e) { return null; }
}
async function dbGet(key) { const v = await dbCmd(['GET', key]); try { return v ? JSON.parse(v) : null; } catch (e) { return null; } }
async function dbSet(key, val) { await dbCmd(['SET', key, JSON.stringify(val)]); }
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
// SERVER_OPT_V1 droppable 프레임(플레이어 목록·몬스터 동기화)은 느린 클라이언트에서 건너뛰어
// 다음 프레임이 최신 상태를 대신한다. 채팅·파티·교환 같은 필수 프레임은 버리지 않되,
// 버퍼가 4MB 넘게 쌓인 연결은 끊어(EventSource가 자동 재연결) 서버 메모리를 지킨다.
function writeFrame(res, frame, droppable) {
    try {
        if (res.writableLength > (droppable ? 262144 : 4194304)) {
            if (droppable) return;
            clients.delete(res); try { res.destroy(); } catch (e) {}
            return;
        }
        res.write(frame);
    } catch (e) { clients.delete(res); try { res.end(); } catch (err) {} }
}
function sendToClients(data, droppable) {
    for (const res of clients) writeFrame(res, data, droppable);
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
const clientsById = new Map();   // playerId -> Set(res)
let partySeq = 0;
function sendFrameToPlayer(id, frame, droppable) {
    const set = clientsById.get(id); if (!set) return;
    for (const res of set) writeFrame(res, frame, droppable);
}
function sendToPlayer(id, event, obj) {
    sendFrameToPlayer(id, `event: ${event}\ndata: ${JSON.stringify(obj)}\n\n`);
}
function markListDirty(id) { const p = players.get(id); if (p) p._dirty = true; listDirty = true; } // SERVER_OPT_V1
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
    const frame = `event: party\ndata: ${JSON.stringify(partyStateOf(party))}\n\n`; // SERVER_OPT_V1 멤버마다 다시 직렬화하지 않는다
    if (party._lastFrame === frame) return; // SERVER_OPT_V1 바뀐 게 없으면 방송 생략
    party._lastFrame = frame;
    for (const id of party.members) sendFrameToPlayer(id, frame);
}
function dissolveParty(party, msg) {
    for (const id of party.members) { markListDirty(id);
        playerParty.delete(id);
        sendToPlayer(id, 'party', { partyId: null, leader: null, members: [] });
        if (msg) sendToPlayer(id, 'partyMsg', { text: msg });
    }
    parties.delete(party.id);
}
function removeFromParty(playerId, msg) {
    const party = parties.get(playerParty.get(playerId));
    if (!party) return;
    party.members.delete(playerId); playerParty.delete(playerId); markListDirty(playerId);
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
    const cap = mon.boss ? mon.maxHp * 0.08 : mon.named || mon.elite ? mon.maxHp * 0.16 : mon.maxHp;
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
    const frame = `event: ${event}\ndata: ${JSON.stringify(obj)}\n\n`; // SERVER_OPT_V1 수신자마다 다시 직렬화하지 않는다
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
    const next = (preferId && set && set.has(preferId)) ? preferId : (here[0] || preferId || null);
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
function sanitizeMonsterSeed(m) {
    if (!m || typeof m !== 'object') return null;
    const id = Math.floor(+m.id);
    if (!isFinite(id) || id < 0 || id > 100000000) return null; // NAMED_V1 네임드 id 허용
    const num = (v, cap) => Math.max(-2000, Math.min(cap, +v || 0));
    const maxHp = Math.max(1, Math.min(1e15, +m.maxHp || 1));
    return { id, x: num(m.x, 12000), y: num(m.y, 12000), sx: num(m.sx, 12000), sy: num(m.sy, 12000),
        hp: Math.max(0, Math.min(maxHp, +m.hp != null ? +m.hp : maxHp)), maxHp,
        name: String(m.name || '몬스터').slice(0, 48), elite: !!m.elite, named: !!m.named, boss: !!m.boss,
        atk: Math.max(0, Math.min(1e15, +m.atk || 0)), def: Math.max(0, Math.min(1e15, +m.def || 0)), exp: Math.max(0, Math.min(1e15, +m.exp || 0)),
        speciesIdx: Math.max(0, Math.min(200, Math.floor(+m.speciesIdx) || 0)),
        zone: ['NORTH', 'EAST', 'SOUTH', 'WEST'].includes(m.zone) ? m.zone : 'EAST',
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
        hp: st.hp, maxHp: st.maxHp, buffs: st.buffs, partyId: playerParty.get(st.id) || null });
}
function broadcast() {
    const now = Date.now();
    for (const [id, p] of players) if (now - p.lastSeen > 5000) { players.delete(id); if ((p.state.area || 'world') === 'world') stageIndexRemove(p.state.stage, id); authByPlayer.delete(id); listDirty = true; if (playerParty.has(id)) removeFromParty(id, '파티원이 접속을 종료했어요'); const _ts = tradeSessions.get(tradeByPlayer.get(id)); if (_ts) cancelTradeSession(_ts, '상대 접속이 끊겨 교환이 취소됐어요. 올린 아이템은 돌려받았어요', id); } // TRADE_V1
    for (const [tid, inv] of partyInvites) if (inv.expires < now) { partyInvites.delete(tid); const p0 = parties.get(inv.partyId); if (p0 && p0.members.size < 2) dissolveParty(p0); }
    for (const [tid, inv] of tradeInvites) if (inv.expires < now) tradeInvites.delete(tid); // TRADE_V1
    for (const s of tradeSessions.values()) if (now - s.lastAt > 600000) cancelTradeSession(s, '교환이 오래 멈춰 취소됐어요. 올린 아이템은 돌려받았어요'); // TRADE_V1
    worldTick(); // MULTI_MERGE_V1
    // SERVER_OPT_V1 목록 방송은 전원에게 전원을 보내는 O(N^2) 송출이라:
    //  - 아무도 안 움직였으면 생략(최소 1초에 한 번은 보냄)
    //  - 접속자가 많으면 간격을 늘린다(클라이언트가 위치를 부드럽게 보간한다)
    //    40명 이하 120ms(기존과 동일) / 그 이상 240ms
    const n = players.size;
    const interval = n <= 40 ? 120 : 240;
    if (clients.size && (listDirty || now - lastListAt >= 1000) && now - lastListAt >= interval) {
        const parts = [];
        for (const p of players.values()) {
            if (p._dirty || !p._frag) { p._frag = playerFragment(p); p._dirty = false; }
            parts.push(p._frag);
        }
        sendToClients('data: [' + parts.join(',') + ']\n\n', true);
        listDirty = false; lastListAt = now;
    }
    if (++broadcastTick % 4 === 0) for (const party of parties.values()) broadcastParty(party);
    if (broadcastTick % 250 === 0) for (const [cid, at] of chatLastAt) if (now - at > 60000) chatLastAt.delete(cid); // SERVER_OPT_V1 채팅 기록 정리
}
setInterval(broadcast, 120);
setInterval(() => sendToClients(': ping\n\n'), 25000);
const chatLastAt = new Map();

const DIR_SET = new Set(['up', 'down', 'left', 'right']); // SERVER_OPT_V1 요청마다 배열 생성 방지
const DIR16_SET = new Set(['down','down-right-soft','down-right','right-down','right','right-up','up-right','up-right-soft','up','up-left-soft','up-left','left-up','left','left-down','down-left','down-left-soft']);
const AREA_SET = new Set(['world', 'dungeon', 'farm']);
const SKILL_SHAPE_SET = new Set(['circle','cone','line','ring','cross','target','multi']);
const server = http.createServer((req, res) => {
    const url = req.url.split('?')[0];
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
    } else if (url === '/state' && req.method === 'POST') {
        readBody(req, res, 4096, (body) => {
            try {
                const s = JSON.parse(body);
                let authOut = { ok: true };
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
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify(typeof authOut !== 'undefined' ? authOut : { ok: true }));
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
    } else if (url === '/world' && req.method === 'POST') { // MULTI_MERGE_V1
        readBody(req, res, 262144, (body) => {
            let out = { ok: false };
            try {
                const m = JSON.parse(body || '{}');
                const id = String(m.id || '').slice(0, 40);
                const stage = Math.max(1, Math.min(30, Math.floor(+m.stage) || 1));
                if (id && m.action === 'seed') {
                    let world = worlds.get(stage);
                    if (!world) {
                        world = { monsters: new Map(), drops: new Map(), hostId: null, lastPlayerAt: Date.now() };
                        for (const raw of (Array.isArray(m.monsters) ? m.monsters.slice(0, 130) : [])) {
                            const mon = sanitizeMonsterSeed(raw);
                            if (mon) world.monsters.set(mon.id, mon);
                        }
                        worlds.set(stage, world);
                    }
                    ensureWorldHost(stage, world, id);
                    out = { ok: true, snapshot: worldSnapshot(stage, world) };
                } else if (id && worlds.has(stage)) {
                    const world = worlds.get(stage);
                    ensureWorldHost(stage, world, id);
                    if (m.action === 'named') { // NAMED_V1 일반 처치 2% 네임드 등록, 같은 id는 한 번만
                        const mon = sanitizeMonsterSeed(m.monster);
                        if (mon && mon.named && !world.monsters.has(mon.id)) {
                            world.monsters.set(mon.id, mon);
                            sendToStage(stage, 'namedSpawn', { stage, monster: { id: mon.id, x: Math.round(mon.x), y: Math.round(mon.y),
                                hp: mon.hp, maxHp: mon.maxHp, name: mon.name, elite: true, named: true, speciesIdx: mon.speciesIdx,
                                zone: mon.zone, size: mon.size, atk: mon.atk, def: mon.def, exp: mon.exp } }, id);
                            out = { ok: true };
                        } else out = { ok: false, msg: 'dup-or-bad' };
                    } else if (m.action === 'hit') {
                        const mon = world.monsters.get(Math.floor(+m.monsterId));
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
                                && playerDistTo(id, drop.x, drop.y) <= 320; // SERVER_AUTHORITY_V1 획득 거리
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
                        buff: (m.buff === 'priestBell' || m.buff === 'dawnSongHot') ? m.buff : '', /*PRIEST_PARTY_HEAL_V1*/
                        hotPer: Math.max(0, Math.min(1e6, +m.hotPer || 0)),
                        color: /^#[0-9a-fA-F]{6}$/.test(m.color || '') ? m.color : '#4ade80' };
                    if (msg.heal > 0 || msg.mpRestore > 0 || msg.invincible > 0 || msg.buff)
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
                    const cacheAcc = () => { // SERVER_OPT_V1 DB가 있을 때만 오래된 캐시를 비워 메모리 상한 유지
                        accounts.delete(id); accounts.set(id, acc);
                        if (DB_URL && DB_TOKEN) while (accounts.size > 500) accounts.delete(accounts.keys().next().value);
                    };
                    if (m.action === 'login') {
                        if (!acc) { acc = { pwHash: await hashPw(pw), data: validData }; cacheAcc(); await dbSet('account:' + id, acc); out = { ok: true, data: null }; }
                        else if (!(await checkPw(acc, pw))) out = { ok: false, msg: '비밀번호가 달라요.' };
                        else { if (!acc.pwHash) { acc.pwHash = await hashPw(pw); delete acc.pw; await dbSet('account:' + id, acc); } cacheAcc(); out = { ok: true, data: acc.data }; }
                    } else if (m.action === 'save') {
                        if (acc && (await checkPw(acc, pw)) && validData) { acc.data = validData; if (!acc.pwHash) { acc.pwHash = await hashPw(pw); delete acc.pw; } cacheAcc(); await dbSet('account:' + id, acc); out = { ok: true }; }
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
        if (res.socket) res.socket.setNoDelay(true); // SERVER_OPT_V1 작은 프레임 지연 방지
        res.write('retry: 2000\n\n');
        clients.add(res);
        const evId = new URLSearchParams(req.url.split('?')[1] || '').get('id');
        if (evId) { if (!clientsById.has(evId)) clientsById.set(evId, new Set()); clientsById.get(evId).add(res);
            const party = parties.get(playerParty.get(evId)); if (party) sendToPlayer(evId, 'party', partyStateOf(party)); }
        const cleanup = () => { clients.delete(res); if (evId && clientsById.has(evId)) { clientsById.get(evId).delete(res); if (!clientsById.get(evId).size) clientsById.delete(evId); } };
        req.on('close', cleanup);
        res.on('error', cleanup);
    } else if ((req.method === 'GET' || req.method === 'HEAD') && (/^\/[A-Za-z0-9_.-]+\.(js|webp|png|jpg|mp3)$/.test(url) || url.startsWith('/assets/')) && url !== '/server.js') {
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
            const mime = { '.js': 'text/javascript; charset=utf-8', '.webp': 'image/webp', '.png': 'image/png', '.jpg': 'image/jpeg', '.mp3': 'audio/mpeg', '.json': 'application/json; charset=utf-8', '.html': 'text/html; charset=utf-8', '.txt': 'text/plain; charset=utf-8' }[path.extname(filePath)] || 'application/octet-stream';
            res.writeHead(200, { 'Content-Type': mime, 'Content-Length': st.size, ETag: etag, 'Cache-Control': cacheCtl });
            if (req.method === 'HEAD') return res.end();
            fs.createReadStream(filePath).pipe(res);
        });
    } else {
        res.writeHead(404); res.end();
    }
});
server.keepAliveTimeout = 65000; // SERVER_OPT_V1 잦은 POST 연결 재사용
server.listen(PORT, () => console.log(`더월드 멀티 서버 실행 중: http://localhost:${PORT}`));
