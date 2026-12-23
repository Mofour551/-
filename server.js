// مين الدماغ — أونلاين: WebSocket room server + static host
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const { CATS, PTS, PU, PU_KEYS, matchAnswer, makeHint, computeOutcome, outcomeMsg } = require('./public/questions.js');

const PORT = Number(process.env.PORT) || 3001;
const PUBLIC_DIR = path.join(__dirname, 'public');

const server = http.createServer((req, res) => {
  let urlPath = '/';
  try { urlPath = decodeURIComponent((req.url || '/').split('?')[0]); } catch (e) { urlPath = '/'; }
  if (urlPath === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ ok: true, rooms: rooms.size, game: 'men-eldemagh' }));
  }
  if (urlPath === '/') urlPath = '/index.html';
  const filePath = path.normalize(path.join(PUBLIC_DIR, urlPath));
  if (!filePath.startsWith(PUBLIC_DIR)) { res.writeHead(403); return res.end('Forbidden'); }
  fs.readFile(filePath, (err, data) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    const ext = path.extname(filePath).toLowerCase();
    const types = { '.html': 'text/html; charset=utf-8', '.js': 'application/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.json': 'application/json', '.png': 'image/png', '.svg': 'image/svg+xml', '.ico': 'image/x-icon' };
    res.writeHead(200, { 'Content-Type': types[ext] || 'application/octet-stream', 'Cache-Control': ext === '.html' ? 'no-cache' : 'public, max-age=3600' });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server, maxPayload: 128 * 1024 });
const rooms = new Map();
const now = () => Date.now();
const CODE_ALPHA = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const randToken = () => crypto.randomBytes(16).toString('hex');
const cleanStr = (s, max) => String(s == null ? '' : s).replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, max);
const cleanAv = av => {
  if (!av || typeof av !== 'object') return { t: 'init' };
  if (av.t === 'emoji') return { t: 'emoji', v: cleanStr(av.v, 8) || '🧠' };
  if (av.t === 'photo' && typeof av.v === 'string' && av.v.startsWith('data:image/') && av.v.length < 45000) return { t: 'photo', v: av.v };
  return { t: 'init' };
};
function shuffle(a) { for (let i = a.length - 1; i > 0; i--) { const j = Math.random() * (i + 1) | 0; [a[i], a[j]] = [a[j], a[i]]; } return a; }
const leftPU = (r, i) => r.teams[i].pu.filter(k => !r.teams[i].used.includes(k));

function makeCode() {
  for (let tries = 0; tries < 200; tries++) {
    let s = '';
    for (let i = 0; i < 4; i++) s += CODE_ALPHA[Math.floor(Math.random() * CODE_ALPHA.length)];
    if (!rooms.has(s)) return s;
  }
  return 'Q' + Date.now().toString(36).slice(-4).toUpperCase();
}

function createRoom(hostName, hostAv) {
  const code = makeCode();
  const r = {
    code, createdAt: now(), lastActive: now(), hostId: null,
    phase: 'lobby', names: ['الفريق الأول', 'الفريق التاني'], timer: 45, turnMode: 'alternate',
    teams: [{ score: 0, cats: [], pu: [], used: [] }, { score: 0, cats: [], pu: [], used: [] }],
    players: [], board: [], turn: 0, cur: null, po: null, poRound: 0,
    winner: null, history: [], setupEndsAt: 0, resultEndsAt: 0,
    catVotes: {}, puVotes: {}, ready: {}, tieSeed: {},
    seenQ: {}, chat: [], seq: 0, fx: 0, fxKind: ''
  };
  rooms.set(code, r);
  return r;
}

function addPlayer(r, name, av, ws, teamHint) {
  const id = crypto.randomBytes(5).toString('hex');
  let team = teamHint;
  if (team !== 0 && team !== 1 && team !== -1) {
    const n0 = r.players.filter(p => !p.removed && p.team === 0).length;
    const n1 = r.players.filter(p => !p.removed && p.team === 1).length;
    team = n0 <= n1 ? 0 : 1;
  }
  const p = { id, token: randToken(), name: cleanStr(name, 18) || ('لاعب ' + (r.players.length + 1)), av: cleanAv(av), team, online: true, ws, lastChatAt: 0, offlineSince: 0 };
  r.players.push(p);
  r.lastActive = now();
  if (!r.hostId) r.hostId = p.id;
  return p;
}

function send(ws, obj) {
  if (ws && ws.readyState === 1) { try { ws.send(JSON.stringify(obj)); } catch (e) {} }
}
function broadcast(r) {
  r.seq++;
  for (const p of r.players) {
    if (p.removed) continue;
    if (p.ws && p.ws.readyState === 1) send(p.ws, { t: 'state', room: viewFor(r, p) });
  }
}
function fx(r, kind) { r.fx++; r.fxKind = kind; }
function toastAll(r, text) { r.seq++; for (const p of r.players) if (p.ws && p.ws.readyState === 1) send(p.ws, { t: 'toast', msg: text }); }

function pickQuestion(r, ci, p) {
  const key = ci + ':' + p;
  const n = CATS[ci].qs[p].length;
  let seen = r.seenQ[key] || [];
  let free = [...Array(n).keys()].filter(i => !seen.includes(i));
  if (!free.length) { seen = []; free = [...Array(n).keys()]; }
  const i = free[Math.floor(Math.random() * free.length)];
  seen.push(i); r.seenQ[key] = seen;
  return i;
}

function topPicks(votesMap, voters, pool, seedObj, n, excludeSet) {
  const counts = {};
  for (const id of voters) {
    const arr = votesMap[id] || [];
    for (const k of arr) counts[k] = (counts[k] || 0) + 1;
  }
  const avail = pool.filter(k => !excludeSet || !excludeSet.has(k));
  const sorted = [...avail].sort((a, b) => (counts[b] || 0) - (counts[a] || 0) || (seedObj[a] || 0) - (seedObj[b] || 0));
  const picked = sorted.filter(k => (counts[k] || 0) > 0).slice(0, n);
  for (const k of sorted) {
    if (picked.length >= n) break;
    if (!picked.includes(k)) picked.push(k);
  }
  return picked.slice(0, n);
}

function initSetup(r, kind) {
  const pool = kind === 'cats' ? CATS.map(c => c.id) : PU_KEYS;
  r.tieSeed = {};
  for (const k of pool) r.tieSeed[k] = Math.random();
  r.catVotes = {}; r.puVotes = {}; r.ready = {};
  r.setupEndsAt = now() + 60000;
  r.phase = kind === 'cats' ? 'setupCats' : 'setupPu';
}

function advanceSetup(r) {
  const voters0 = r.players.filter(p => !p.removed && p.team === 0).map(p => p.id);
  const voters1 = r.players.filter(p => !p.removed && p.team === 1).map(p => p.id);
  if (r.phase === 'setupCats') {
    const pool = CATS.map(c => c.id);
    const a = topPicks(r.catVotes, voters0, pool, r.tieSeed, 3, null);
    const b = topPicks(r.catVotes, voters1, pool, r.tieSeed, 3, new Set(a));
    r.teams[0].cats = a; r.teams[1].cats = b;
    initSetup(r, 'pu');
    toastAll(r, 'اتختارت الفئات! دلوقتي كل فريق يختار 3 قدرات خاصة');
    broadcast(r);
    return;
  }
  // setupPu -> build board and go to board
  const pool = PU_KEYS;
  r.teams[0].pu = topPicks(r.puVotes, voters0, pool, r.tieSeed, 3, null);
  r.teams[1].pu = topPicks(r.puVotes, voters1, pool, r.tieSeed, 3, null);
  r.teams.forEach(t => { t.used = []; t.score = 0; });
  const a = r.teams[0].cats, b = r.teams[1].cats;
  const order = [a[0], b[0], a[1], b[1], a[2], b[2]];
  r.board = order.map((id, k) => {
    const ci = Math.max(0, CATS.findIndex(c => c.id === id));
    return { c: ci, o: k % 2, tiles: PTS.map(p => ({ p, i: pickQuestion(r, ci, p), done: false, by: null })) };
  });
  r.turn = 0; r.cur = null; r.po = null; r.poRound = 0; r.winner = null; r.history = [];
  r.ready = {};
  r.phase = 'board';
  fx(r, 'start');
  broadcast(r);
}

function maybeAutoAdvanceSetup(r) {
  const voters = r.players.filter(p => !p.removed && p.online && (p.team === 0 || p.team === 1));
  if (!voters.length) return;
  if (voters.every(p => r.ready[p.id])) advanceSetup(r);
}

function viewSetupFor(r, p) {
  if (r.phase !== 'setupCats' && r.phase !== 'setupPu') return null;
  const isCats = r.phase === 'setupCats';
  const pool = isCats ? CATS.map(c => c.id) : PU_KEYS;
  const votesMap = isCats ? r.catVotes : r.puVotes;
  const voters = t => r.players.filter(pl => !pl.removed && pl.team === t).map(pl => pl.id);
  const countsFor = t => {
    const c = {}; for (const k of pool) c[k] = 0;
    for (const id of voters(t)) for (const k of (votesMap[id] || [])) if (c[k] != null) c[k]++;
    return c;
  };
  const myTeam = p && (p.team === 0 || p.team === 1) ? p.team : 0;
  const myTally = countsFor(myTeam);
  // For projected own top picks, exclude already locked own categories if switching phases (not applicable here)
  const projMine = topPicks(votesMap, voters(myTeam), pool, r.tieSeed, 3, null);
  const readyIdsTeam = arr => arr.filter(id => r.ready[id]).length;
  const v0 = voters(0), v1 = voters(1);
  const out = {
    mode: isCats ? 'cats' : 'pu',
    tally: myTally,
    projected: projMine,
    myVotes: (votesMap[p ? p.id : ''] || []),
    myReady: !!(p && r.ready[p.id]),
    readyCount: [readyIdsTeam(v0), readyIdsTeam(v1)],
    teamCount: [v0.length, v1.length],
    onlineReadyCount: [v0.filter(id => { const pl = r.players.find(x => x.id === id); return pl && pl.online && r.ready[id]; }).length, v1.filter(id => { const pl = r.players.find(x => x.id === id); return pl && pl.online && r.ready[id]; }).length],
    onlineCount: [v0.filter(id => { const pl = r.players.find(x => x.id === id); return pl && pl.online; }).length, v1.filter(id => { const pl = r.players.find(x => x.id === id); return pl && pl.online; }).length]
  };
  if (p && p.team === -1) {
    // Spectators see opponent counts after lock only (here public tally totals fine)
    out.tally = countsFor(0);
  }
  return out;
}

function viewCur(r, myTeam, isHost) {
  const c = r.cur;
  if (!c) return null;
  const row = r.board[c.ri], tile = row ? row.tiles[c.ti] : null;
  const catName = row ? CATS[row.c].n : '';
  const base = {
    ri: c.ri, ti: c.ti, o: c.o, catName, pts: tile ? tile.p : c.pts,
    dbl: !!c.dbl, bomb: !!c.bomb, steal: !!c.steal,
    ansTeam: c.ansTeam, byName: c.byName,
    prepEndsAt: c.prepEndsAt
  };
  if (r.phase === 'prep') return base; // question text hidden until reveal
  const qq = tile ? CATS[row.c].qs[tile.p][tile.i] : null;
  base.q = qq ? qq.q : '';
  base.endsAt = c.endsAt;
  base.total = c.total;
  base.pausedUntil = c.pausedUntil || 0;
  base.attemptsLeft = c.attemptsLeft;
  base.two = !!c.two;
  base.timeUsed = !!c.timeUsed;
  base.callUsed = !!c.callUsed;
  base.hintText = c.hintText || null;
  base.wrongTries = c.wrongTries || [];
  base.ownerAvailablePre = leftPU(r, c.o);
  base.oppAvailableSteal = leftPU(r, 1 - c.o).includes('steal');
  base.ansAvailableInQ = leftPU(r, c.ansTeam);
  if (r.phase === 'result') {
    base.ok = c.ok; base.delta = c.delta; base.who = c.who; base.code = c.code;
    base.a = qq ? qq.a : ''; base.n = qq && qq.n ? qq.n : '';
    base.msg = c.msg; base.lastText = c.lastText || ''; base.timeout = !!c.timeout;
    base.nextTurn = c.nextTurn;
  }
  return base;
}

function viewFor(r, p) {
  const myTeam = p ? p.team : -1;
  const isHost = !!(p && r.hostId === p.id);
  const onlinePlayers = r.players.filter(pl => !pl.removed);
  let poView = null;
  if (r.po && r.phase === 'playoff') {
    const qq = CATS[r.po.ci].qs[600][r.po.i];
    poView = { q: qq.q, endsAt: r.po.endsAt, total: r.po.total, round: r.po.round, wrongTries: r.po.wrongTries.slice(-6), lockedMe: p ? r.po.lockedIds.includes(p.id) : false, myTeam };
  }
  return {
    code: r.code, phase: r.phase, names: r.names, timer: r.timer, turnMode: r.turnMode,
    hostId: r.hostId, youId: p ? p.id : null, serverNow: now(),
    teams: r.teams.map(t => ({ score: t.score, cats: t.cats, pu: t.pu, used: t.used })),
    players: onlinePlayers.map(pl => ({ id: pl.id, name: pl.name, av: pl.av, team: pl.team, online: pl.online, host: pl.id === r.hostId })),
    board: r.board.map(col => ({ c: col.c, o: col.o, catName: CATS[col.c].n, tiles: col.tiles.map(t => ({ p: t.p, done: t.done, by: t.by })) })),
    turn: r.turn, setupEndsAt: r.setupEndsAt, resultEndsAt: r.resultEndsAt,
    setup: viewSetupFor(r, p),
    cur: viewCur(r, myTeam, isHost),
    po: poView, winner: r.winner, poRound: r.poRound,
    history: r.phase === 'end' ? r.history : [],
    chat: r.chat.filter(m => m.ch === 'public' || (myTeam === 0 && m.ch === 'team0') || (myTeam === 1 && m.ch === 'team1')).slice(-80),
    fx: r.fx, fxKind: r.fxKind
  };
}

/* ---------------- phase transitions ---------------- */
function startQuestion(r) {
  if (r.phase !== 'prep' || !r.cur) return;
  const c = r.cur;
  if (c.steal) {
    if (!r.teams[1 - c.o].used.includes('steal')) r.teams[1 - c.o].used.push('steal');
    c.ansTeam = 1 - c.o; c.dbl = false; c.bomb = false;
  } else {
    if (c.dbl && !r.teams[c.o].used.includes('dbl')) r.teams[c.o].used.push('dbl');
    if (c.bomb && !r.teams[c.o].used.includes('bomb')) r.teams[c.o].used.push('bomb');
    c.ansTeam = c.bomb ? 1 - c.o : c.o;
  }
  c.attemptsLeft = 1;
  c.wrongTries = [];
  c.hintText = null;
  c.two = false; c.timeUsed = false; c.callUsed = false;
  c.pausedUntil = 0;
  c.total = r.timer;
  c.endsAt = now() + r.timer * 1000;
  c.preScores = [r.teams[0].score, r.teams[1].score];
  r.phase = 'question';
  fx(r, 'question');
  broadcast(r);
}

function applyOutcome(r, ok, ansText, timeoutFlag) {
  const c = r.cur;
  r.teams[0].score = c.preScores[0];
  r.teams[1].score = c.preScores[1];
  const res = computeOutcome(c, ok, r.turnMode);
  if (res.who !== null && res.delta !== 0) r.teams[res.who].score += res.delta;
  const tile = r.board[c.ri].tiles[c.ti];
  tile.done = true; tile.by = (res.who !== null && res.delta > 0) ? res.who : null;
  const row = r.board[c.ri], qq = CATS[row.c].qs[tile.p][tile.i];
  c.ok = ok; c.delta = res.delta; c.who = res.who; c.code = res.code;
  c.nextTurn = res.nextTurn; c.msg = outcomeMsg(res, r.names, c);
  c.lastText = ansText || (timeoutFlag ? '' : c.lastText || '');
  c.timeout = !!timeoutFlag;
  // update or insert history for this tile
  const idx = r.history.findIndex(h => h.ri === c.ri && h.ti === c.ti);
  const entry = { ri: c.ri, ti: c.ti, catName: CATS[row.c].n, p: tile.p, q: qq.q, a: qq.a, ok, ansText: c.lastText, delta: res.delta, who: res.who, code: res.code };
  if (idx >= 0) r.history[idx] = entry; else r.history.push(entry);
}

function resolveQuestion(r, ok, ansText, timeoutFlag) {
  if (r.phase !== 'question' || !r.cur) return;
  applyOutcome(r, ok, ansText, timeoutFlag);
  r.phase = 'result';
  r.resultEndsAt = now() + 30000;
  fx(r, ok ? 'correct' : 'wrong');
  broadcast(r);
}

function continueFromResult(r) {
  if (r.phase !== 'result' || !r.cur) return;
  r.turn = r.cur.nextTurn;
  r.cur = null;
  if (r.board.length && r.board.every(row => row.tiles.every(t => t.done))) return finishBoard(r);
  r.phase = 'board';
  broadcast(r);
}

function nextPlayoffRound(r) {
  r.poRound = (r.poRound || 0) + 1;
  if (r.poRound > 3) {
    r.winner = -1; // historic draw after 3 sudden-death rounds
    r.po = null;
    r.phase = 'end';
    fx(r, 'win');
    broadcast(r);
    return;
  }
  // Prefer categories from the board, at level 600
  const poolCats = r.board.length ? r.board.map(col => col.c) : CATS.map((_, i) => i);
  let ci = poolCats[Math.floor(Math.random() * poolCats.length)];
  let idx = pickQuestion(r, ci, 600);
  // If all 3 levels of this category are heavily used, still fine (pickQuestion resets when exhausted)
  r.po = { ci, i: idx, endsAt: now() + 40000, total: 40, round: r.poRound, lockedIds: [], wrongTries: [] };
  r.phase = 'playoff';
  fx(r, 'po');
  broadcast(r);
}

function finishBoard(r) {
  const [x, y] = [r.teams[0].score, r.teams[1].score];
  if (x !== y) {
    r.winner = x > y ? 0 : 1;
    r.phase = 'end';
    fx(r, 'win');
    broadcast(r);
  } else {
    toastAll(r, `تعادل ${x} - ${y}! ندخل على أسئلة الحسم الفاصلة 🔥`);
    nextPlayoffRound(r);
  }
}

/* ---------------- socket handling ---------------- */
wss.on('connection', ws => {
  ws._room = null; ws._pid = null; ws._times = [];

  function getCtx() {
    const r = rooms.get(ws._room);
    if (!r) return [null, null];
    const p = r.players.find(pl => pl.id === ws._pid && !pl.removed);
    return [r, p || null];
  }

  function leaveRoom(markExplicit) {
    const r = rooms.get(ws._room);
    if (r) {
      const p = r.players.find(pl => pl.id === ws._pid);
      if (p) {
        if (markExplicit) { p.removed = true; }
        p.online = false; p.ws = null; p.offlineSince = now();
        if (markExplicit) r.players = r.players.filter(pl => pl.id !== p.id);
        // Transfer host immediately only if host left explicitly (removed); otherwise grace period in tick
        if (markExplicit && !r.players.some(pl => pl.id === r.hostId && !pl.removed)) {
          const cand = r.players.find(pl => !pl.removed && pl.online);
          r.hostId = cand ? cand.id : null;
        }
        // If all voters disconnected during setup or prep, server timers will still advance.
        broadcast(r);
      }
    }
    ws._room = null; ws._pid = null;
  }

  ws.on('message', raw => {
    const t0 = now();
    ws._times = ws._times.filter(t => t0 - t < 3000);
    if (ws._times.length > 120) return;
    ws._times.push(t0);

    let m;
    try { m = JSON.parse(raw.toString()); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;

    if (m.t === 'ping') { send(ws, { t: 'pong', now: now() }); return; }

    if (m.t === 'create') {
      if (ws._room) leaveRoom(true);
      const r = createRoom();
      const p = addPlayer(r, m.name, m.av, ws, 0);
      r.hostId = p.id;
      ws._room = r.code; ws._pid = p.id;
      send(ws, { t: 'joined', code: r.code, token: p.token, id: p.id });
      broadcast(r);
      return;
    }
    if (m.t === 'join') {
      const code = cleanStr(m.code, 6).toUpperCase().replace(/[^A-Z0-9]/g, '');
      const r = rooms.get(code);
      if (!r) { send(ws, { t: 'err', msg: 'مفيش غرفة بالكود ده — اتأكد من الكود أو لسه الغرفة ما اتعملتش.' }); return; }
      if (ws._room) leaveRoom(true);
      // Reconnect by token first
      const tok = typeof m.token === 'string' ? m.token : '';
      let p = tok ? r.players.find(pl => pl.token === tok && !pl.removed) : null;
      if (!p) {
        const activeCount = r.players.filter(pl => !pl.removed).length;
        if (activeCount >= 24) { send(ws, { t: 'err', msg: 'الغرفة مليانة (24 لاعب بحد أقصى).' }); return; }
        const nm = cleanStr(m.name, 18);
        if (!nm) { send(ws, { t: 'err', msg: 'اكتب اسمك الأول.' }); return; }
        p = addPlayer(r, nm, m.av, ws, undefined);
        // Fresh joiners during an active match start on the smaller team (allowed to answer/vote)
        if (r.phase !== 'lobby') p.team = -1; // spectator with one-click "join team" button
      } else {
        p.online = true; p.ws = ws; p.offlineSince = 0;
      }
      ws._room = r.code; ws._pid = p.id;
      r.lastActive = now();
      send(ws, { t: 'joined', code: r.code, token: p.token, id: p.id });
      broadcast(r);
      return;
    }
    if (m.t === 'resume') {
      const code = cleanStr(m.code, 6).toUpperCase();
      const r = rooms.get(code);
      const p = r ? r.players.find(pl => pl.token === m.token && !pl.removed) : null;
      if (!r || !p) { send(ws, { t: 'resumeFailed' }); return; }
      if (ws._room && (ws._room !== r.code || ws._pid !== p.id)) leaveRoom(true);
      if (p.ws && p.ws !== ws) { /* replace old socket reference cleanly */ }
      p.online = true; p.ws = ws;
      ws._room = r.code; ws._pid = p.id;
      r.lastActive = now();
      send(ws, { t: 'joined', code: r.code, token: p.token, id: p.id });
      broadcast(r);
      return;
    }

    const [r, p] = getCtx();
    if (!r || !p) return;
    r.lastActive = now();
    const isHost = r.hostId === p.id;
    const canTeamPlay = p.team === 0 || p.team === 1;

    switch (m.t) {
      case 'leave':
        leaveRoom(true);
        send(ws, { t: 'left' });
        break;

      case 'nameAv':
        p.name = cleanStr(m.name, 18) || p.name;
        if (m.av) p.av = cleanAv(m.av);
        broadcast(r);
        break;

      case 'team': {
        const t = Number(m.team);
        if (t !== 0 && t !== 1 && t !== -1) break;
        const switchAllowed = (r.phase === 'lobby' || r.phase === 'end') || (p.team === -1 && t !== -1) || (t === -1);
        if (!switchAllowed) { send(ws, { t: 'toast', msg: 'تغيير الفريق متاح في اللوبي أو لما تكون متفرج وعايز تنضم.' }); break; }
        p.team = t;
        delete r.ready[p.id];
        if (canTeamPlay) { r.catVotes[p.id] = []; r.puVotes[p.id] = []; }
        broadcast(r);
        break;
      }

      case 'kick': {
        if (!isHost || (r.phase !== 'lobby' && r.phase !== 'end')) break;
        const target = r.players.find(pl => pl.id === m.id && !pl.removed);
        if (!target || target.id === r.hostId) break;
        target.removed = true;
        if (target.ws) send(target.ws, { t: 'kicked' });
        if (target.ws) { target.ws._room = null; target.ws._pid = null; }
        r.players = r.players.filter(pl => pl.id !== target.id);
        broadcast(r);
        break;
      }

      case 'opt': {
        if (!isHost) break;
        if (m.key === 'timer' && [15, 30, 45, 60, 90].includes(Number(m.val))) r.timer = Number(m.val);
        if (m.key === 'turnMode' && (m.val === 'alternate' || m.val === 'winner')) r.turnMode = m.val;
        if (m.key === 'names' && Array.isArray(m.val) && m.val.length === 2) {
          r.names = [cleanStr(m.val[0], 16) || 'الفريق الأول', cleanStr(m.val[1], 16) || 'الفريق التاني'];
        }
        broadcast(r);
        break;
      }

      case 'start': {
        if (!isHost || r.phase !== 'lobby') break;
        const c0 = r.players.filter(pl => !pl.removed && pl.online && pl.team === 0).length;
        const c1 = r.players.filter(pl => !pl.removed && pl.online && pl.team === 1).length;
        if (c0 < 1 || c1 < 1) { send(ws, { t: 'toast', msg: 'لازم يكون فيه لاعب واحد على الأقل في كل فريق قبل البدء.' }); break; }
        r.names = r.names.map((n, i) => cleanStr(n, 16) || (i === 0 ? 'الفريق الأول' : 'الفريق التاني'));
        r.teams.forEach(t => { t.cats = []; t.pu = []; t.used = []; t.score = 0; });
        r.board = []; r.history = []; r.cur = null; r.po = null; r.poRound = 0; r.winner = null;
        initSetup(r, 'cats');
        fx(r, 'click');
        broadcast(r);
        break;
      }

      case 'vote': {
        if (r.phase !== 'setupCats' && r.phase !== 'setupPu') break;
        if (!canTeamPlay) break;
        const isCats = r.phase === 'setupCats';
        const map = isCats ? r.catVotes : r.puVotes;
        const pool = isCats ? CATS.map(c => c.id) : PU_KEYS;
        const key = String(m.id);
        if (!pool.includes(key)) break;
        let arr = (map[p.id] || []).filter(k => pool.includes(k));
        const idx = arr.indexOf(key);
        if (idx >= 0) arr.splice(idx, 1);
        else if (arr.length < 3) arr.push(key);
        else { send(ws, { t: 'toast', msg: 'تقدر تختار 3 بس — شيل واحد الأول.' }); break; }
        map[p.id] = arr;
        delete r.ready[p.id];
        fx(r, 'vote');
        broadcast(r);
        maybeAutoAdvanceSetup(r);
        break;
      }

      case 'ready': {
        if (r.phase !== 'setupCats' && r.phase !== 'setupPu') break;
        if (!canTeamPlay) break;
        r.ready[p.id] = !r.ready[p.id];
        fx(r, 'click');
        broadcast(r);
        maybeAutoAdvanceSetup(r);
        break;
      }

      case 'nextSetup':
        if (isHost && (r.phase === 'setupCats' || r.phase === 'setupPu')) advanceSetup(r);
        break;

      case 'tile': {
        if (r.phase !== 'board') break;
        const ri = Number(m.ri), ti = Number(m.ti);
        const row = r.board[ri], tile = row && row.tiles[ti];
        if (!row || !tile || tile.done) break;
        if (p.team !== r.turn) {
          send(ws, { t: 'toast', msg: `مش دور فريقك — دور ${r.names[r.turn]}.` });
          break;
        }
        r.cur = {
          ri, ti, o: r.turn, pts: tile.p, byId: p.id, byName: p.name,
          dbl: false, bomb: false, steal: false, ansTeam: r.turn,
          prepEndsAt: now() + 20000
        };
        r.phase = 'prep';
        fx(r, 'open');
        broadcast(r);
        break;
      }

      case 'pre': {
        if (r.phase !== 'prep' || !r.cur) break;
        const c = r.cur, k = m.power;
        if (k === 'steal') {
          if (p.team !== 1 - c.o) break;
          if (c.steal || !leftPU(r, p.team).includes('steal')) break;
          c.steal = true; c.dbl = false; c.bomb = false;
          fx(r, 'power');
          broadcast(r);
          toastAll(r, `خطف! ${r.names[p.team]} خطفوا السؤال 🔥`);
          return;
        }
        if (k !== 'dbl' && k !== 'bomb') break;
        if (p.team !== c.o || c.steal) break;
        if (!leftPU(r, c.o).includes(k)) break;
        const other = k === 'dbl' ? 'bomb' : 'dbl';
        c[k] = !c[k];
        if (c[k]) c[other] = false;
        fx(r, 'power');
        broadcast(r);
        break;
      }

      case 'revealQ':
        if (r.phase === 'prep' && r.cur && (isHost || p.team === r.cur.o)) startQuestion(r);
        break;

      case 'qpu': {
        if (r.phase !== 'question' || !r.cur) break;
        const c = r.cur, k = m.power, team = c.ansTeam;
        if (p.team !== team) { send(ws, { t: 'toast', msg: 'القدرات دي لفريق اللي بيجاوب بس.' }); break; }
        if (now() < (c.pausedUntil || 0)) { send(ws, { t: 'toast', msg: 'في وقت استشارة دلوقتي — استنى التجميد يخلص.' }); break; }
        if (!leftPU(r, team).includes(k)) break;
        if (k === 'two') {
          r.teams[team].used.push('two');
          c.two = true;
          c.attemptsLeft = Math.min(3, c.attemptsLeft + 1);
        } else if (k === 'time') {
          if (c.timeUsed) break;
          r.teams[team].used.push('time'); c.timeUsed = true;
          c.endsAt += 30000;
        } else if (k === 'hint') {
          if (c.hintText) break;
          const qq = CATS[r.board[c.ri].c].qs[c.pts][r.board[c.ri].tiles[c.ti].i];
          r.teams[team].used.push('hint'); c.hintText = makeHint(qq.a);
        } else if (k === 'call') {
          if (c.callUsed) break;
          r.teams[team].used.push('call'); c.callUsed = true;
          c.pausedUntil = now() + 30000;
          c.endsAt += 30000;
          toastAll(r, `استشارة لفريق ${r.names[team]} — المؤقت واقف 30 ثانية ⏸`);
        } else break;
        fx(r, 'power');
        broadcast(r);
        break;
      }

      case 'answer': {
        if (r.phase !== 'question' || !r.cur) break;
        const c = r.cur;
        if (p.team !== c.ansTeam) break;
        if (now() < (c.pausedUntil || 0)) { send(ws, { t: 'toast', msg: 'المؤقت متجمد في وقت الاستشارة — إرسال الإجابة بعده.' }); break; }
        const text = cleanStr(m.text, 90);
        if (!text || c.attemptsLeft <= 0) break;
        const row = r.board[c.ri], qq = CATS[row.c].qs[c.pts][r.board[c.ri].tiles[c.ti].i];
        if (matchAnswer(text, qq)) {
          resolveQuestion(r, true, text, false);
        } else {
          c.attemptsLeft--;
          c.wrongTries.push({ name: p.name, text });
          c.lastText = text;
          if (c.attemptsLeft <= 0) {
            resolveQuestion(r, false, text, false);
          } else {
            fx(r, 'wrongSoft');
            broadcast(r);
            toastAll(r, `إجابة مش مظبوطة — لسه عندكم ${c.attemptsLeft} محاولة!`);
          }
        }
        break;
      }

      case 'forceJudge':
        if (r.phase === 'question' && r.cur && isHost) resolveQuestion(r, !!m.ok, '(حكم المضيف)', false);
        break;

      case 'override':
        if (r.phase === 'result' && r.cur && isHost) {
          applyOutcome(r, !!m.ok, r.cur.lastText, r.cur.timeout);
          fx(r, m.ok ? 'correct' : 'wrong');
          broadcast(r);
        }
        break;

      case 'next':
        if (r.phase === 'result' && (isHost || p.team === r.turn || p.team === r.cur.nextTurn)) continueFromResult(r);
        break;

      case 'poAnswer': {
        if (r.phase !== 'playoff' || !r.po || !canTeamPlay) break;
        if (r.po.lockedIds.includes(p.id)) { send(ws, { t: 'toast', msg: 'إجابتك الغلط قفلت السؤال ده عليك — سيب فرصة لباقي فريقك!' }); break; }
        const text = cleanStr(m.text, 90);
        if (!text) break;
        const qq = CATS[r.po.ci].qs[600][r.po.i];
        if (matchAnswer(text, qq)) {
          r.teams[p.team].score += 200;
          r.winner = p.team;
          r.history.push({ ri: -1, ti: -1, catName: 'سؤال الحسم', p: 600, q: qq.q, a: qq.a, ok: true, ansText: text, delta: 200, who: p.team, code: 'playoff' });
          r.po = null;
          r.phase = 'end';
          fx(r, 'win');
          broadcast(r);
        } else {
          r.po.lockedIds.push(p.id);
          r.po.wrongTries.push({ name: p.name, text });
          fx(r, 'wrongSoft');
          const aliveUnlocked = r.players.some(pl => !pl.removed && pl.online && canTeamPlayOr(r, pl) && !r.po.lockedIds.includes(pl.id));
          if (!aliveUnlocked) { toastAll(r, 'كل اللاعبين غلطوا في سؤال الحسم ده — سؤال جديد!'); nextPlayoffRound(r); }
          else broadcast(r);
        }
        break;
      }

      case 'poNew':
        if (isHost && r.phase === 'playoff') nextPlayoffRound(r);
        break;

      case 'rematch':
        if (isHost && r.phase === 'end') {
          r.teams.forEach(t => { t.score = 0; t.cats = []; t.pu = []; t.used = []; });
          r.board = []; r.cur = null; r.po = null; r.poRound = 0; r.winner = null; r.history = [];
          r.catVotes = {}; r.puVotes = {}; r.ready = {};
          r.phase = 'lobby';
          fx(r, 'click');
          broadcast(r);
        }
        break;

      case 'chat': {
        const text = cleanStr(m.text, 180);
        if (!text) break;
        if (now() - p.lastChatAt < 700) break;
        p.lastChatAt = now();
        let ch = m.ch === 'public' ? 'public' : (p.team === 0 ? 'team0' : p.team === 1 ? 'team1' : null);
        if (!ch) { send(ws, { t: 'toast', msg: 'المتفرجين يقدروا يتكلموا في الشات العام بس.' }); break; }
        r.chat.push({ id: crypto.randomBytes(3).toString('hex'), pid: p.id, name: p.name, av: p.av, team: p.team, ch, text, ts: now() });
        if (r.chat.length > 120) r.chat = r.chat.slice(-120);
        r.seq++;
        // Send per-recipient filtered chat
        for (const pl of r.players) {
          if (pl.removed || !pl.ws || pl.ws.readyState !== 1) continue;
          const vis = r.chat.filter(m2 => m2.ch === 'public' || (pl.team === 0 && m2.ch === 'team0') || (pl.team === 1 && m2.ch === 'team1')).slice(-80);
          send(pl.ws, { t: 'chat', chat: vis });
        }
        break;
      }
    }
  });

  ws.on('close', () => {
    if (ws._room) {
      const r = rooms.get(ws._room);
      const p = r && r.players.find(pl => pl.id === ws._pid);
      // Only mark offline if this socket is still the active socket for player
      if (p && p.ws === ws) {
        p.online = false; p.ws = null; p.offlineSince = now();
        broadcast(r);
      }
    }
  });
});
function canTeamPlayOr(r, pl) { return pl.team === 0 || pl.team === 1; }

// Authoritative timers
setInterval(() => {
  const t = now();
  for (const r of rooms.values()) {
    const hp = r.players.find(pl => pl.id === r.hostId && !pl.removed);
    if (!hp || (!hp.online && hp.offlineSince && t - hp.offlineSince > 45000)) {
      const cand = r.players.find(pl => !pl.removed && pl.online);
      const nh = cand ? cand.id : (r.players.find(pl => !pl.removed) || {}).id || null;
      if (nh !== r.hostId) { r.hostId = nh; broadcast(r); }
    }
    switch (r.phase) {
      case 'setupCats':
      case 'setupPu':
        if (t >= r.setupEndsAt) advanceSetup(r);
        break;
      case 'prep':
        if (r.cur && t >= r.cur.prepEndsAt) startQuestion(r);
        break;
      case 'question':
        if (r.cur && t >= r.cur.endsAt && t >= (r.cur.pausedUntil || 0)) {
          r.cur.timeout = true;
          resolveQuestion(r, false, '', true);
        }
        break;
      case 'result':
        if (t >= r.resultEndsAt) continueFromResult(r);
        break;
      case 'playoff':
        if (r.po && t >= r.po.endsAt) nextPlayoffRound(r);
        break;
    }
  }
}, 400);

// Room cleanup
setInterval(() => {
  const t = now();
  for (const [code, r] of rooms) {
    const online = r.players.some(p => !p.removed && p.online);
    if (!online && t - (r.lastActive || r.createdAt) > 10 * 60 * 1000) rooms.delete(code);
    else if (t - r.createdAt > 14 * 60 * 60 * 1000) rooms.delete(code);
  }
}, 60 * 1000);

server.listen(PORT, () => {
  console.log(`مين الدماغ أونلاين — running on http://localhost:${PORT} (${CATS.length} categories)`);
});
