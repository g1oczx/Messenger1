// Мессенджер: сервер без внешних зависимостей. Запуск: node server.js
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = process.env.PORT || 3000;
const DATA = path.join(__dirname, 'data'), UP = path.join(DATA, 'uploads'), DBF = path.join(DATA, 'db.json');
fs.mkdirSync(UP, { recursive: true });

let db = { users: {}, tokens: {}, chats: {}, msgs: {}, files: {}, reads: {} };
try { Object.assign(db, JSON.parse(fs.readFileSync(DBF, 'utf8'))); } catch {}
let timer; const save = () => { clearTimeout(timer); timer = setTimeout(() => fs.writeFile(DBF, JSON.stringify(db), () => {}), 300); };
const rid = () => crypto.randomBytes(8).toString('hex');
const COLORS = ['#e17076', '#faa774', '#a695e7', '#7bc862', '#6ec9cb', '#65aadd', '#ee7aae'];
const rcolor = () => COLORS[Math.random() * COLORS.length | 0];
const fail = (code, error) => { throw { code, error }; };
const json = (res, code, o) => { res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8' }); res.end(JSON.stringify(o)); };
const readJson = req => new Promise(ok => { const b = []; let n = 0; req.on('data', c => { n += c.length; if (n < 1e6) b.push(c); }); req.on('end', () => { try { ok(JSON.parse(Buffer.concat(b).toString() || '{}')); } catch { ok({}); } }); });
const hash = (pw, salt) => crypto.scryptSync(pw, salt, 32).toString('hex');
const pub = u => u && { id: u.id, username: u.username, name: u.name, color: u.color };

const clients = new Map();
const emit = (uid, ev, data) => { for (const r of clients.get(uid) || []) r.write(`event: ${ev}\ndata: ${JSON.stringify(data)}\n\n`); };
setInterval(() => { for (const s of clients.values()) for (const r of s) r.write(': ping\n\n'); }, 25000);

const preview = m => m.text ? m.text.slice(0, 80) : m.file ? ({ image: '🖼 Фото', voice: '🎤 Голосовое' }[m.file.kind] || '📎 ' + m.file.name) : '';
const msgOut = m => ({ ...m, user: pub(db.users[m.from]) });
function chatView(c, uid) {
  const list = db.msgs[c.id] || [], last = list[list.length - 1], rd = (db.reads[uid] || {})[c.id] || 0;
  const v = { id: c.id, type: c.type, members: c.members.length, owner: c.owner, public: !!c.public,
    last: last ? preview(last) : '', lastTs: last ? last.ts : c.created,
    unread: list.filter(m => m.ts > rd && m.from !== uid).length,
    canPost: c.type !== 'channel' || c.owner === uid };
  if (c.type === 'private') {
    const o = c.members.find(m => m !== uid) || uid;
    v.peer = pub(db.users[o]); v.title = o === uid ? 'Избранное' : v.peer.name; v.color = v.peer.color;
  } else { v.title = c.title; v.color = c.color; }
  return v;
}
const notifyChat = c => c.members.forEach(m => emit(m, 'chat', chatView(c, m)));

const server = http.createServer(async (req, res) => {
  const u = new URL(req.url, 'http://x'), p = u.pathname;
  try {
    if (req.method === 'GET' && (p === '/' || p === '/index.html')) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      return fs.createReadStream(path.join(__dirname, 'index.html')).pipe(res);
    }
    if (p === '/api/auth' && req.method === 'POST') {
      const b = await readJson(req), un = String(b.username || '').toLowerCase().trim(), pw = String(b.password || '');
      let user;
      if (b.mode === 'register') {
        if (!/^[a-z0-9_]{3,20}$/.test(un)) fail(400, 'Логин: 3–20 символов, a-z, 0-9 и _');
        if (pw.length < 6) fail(400, 'Пароль: минимум 6 символов');
        if (Object.values(db.users).some(x => x.username === un)) fail(400, 'Этот логин уже занят');
        const salt = rid();
        const id = rid();
        user = db.users[id] = { id, username: un, name: String(b.name || '').trim().slice(0, 40) || un, salt, hash: hash(pw, salt), color: rcolor() };
      } else {
        user = Object.values(db.users).find(x => x.username === un);
        if (!user || !crypto.timingSafeEqual(Buffer.from(hash(pw, user.salt)), Buffer.from(user.hash))) fail(401, 'Неверный логин или пароль');
      }
      const token = rid() + rid(); db.tokens[token] = user.id; save();
      return json(res, 200, { token, user: pub(user) });
    }

    const tk = (req.headers.authorization || '').replace('Bearer ', '') || u.searchParams.get('token');
    const uid = db.tokens[tk];
    if (!uid || !db.users[uid]) fail(401, 'Нужно войти');
    let m;

    if (p === '/api/me') return json(res, 200, { user: pub(db.users[uid]) });

    if (p === '/api/stream') {
      res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' });
      res.write('retry: 2000\n\n');
      if (!clients.has(uid)) clients.set(uid, new Set());
      clients.get(uid).add(res);
      req.on('close', () => clients.get(uid).delete(res));
      return;
    }

    if (p === '/api/chats' && req.method === 'GET')
      return json(res, 200, { chats: Object.values(db.chats).filter(c => c.members.includes(uid)).map(c => chatView(c, uid)) });

    if (p === '/api/search') {
      const q = (u.searchParams.get('q') || '').toLowerCase().trim().replace(/^@/, '');
      if (!q) return json(res, 200, { users: [], chats: [] });
      return json(res, 200, {
        users: Object.values(db.users).filter(x => x.id !== uid && (x.username.includes(q) || x.name.toLowerCase().includes(q))).slice(0, 10).map(pub),
        chats: Object.values(db.chats).filter(c => c.type !== 'private' && c.public && !c.members.includes(uid) && c.title.toLowerCase().includes(q)).slice(0, 10).map(c => chatView(c, uid))
      });
    }

    if (p === '/api/chats' && req.method === 'POST') {
      const b = await readJson(req); let c;
      if (b.type === 'private') {
        if (!db.users[b.userId]) fail(404, 'Пользователь не найден');
        const id = 'p_' + [uid, b.userId].sort().join('_');
        c = db.chats[id] || (db.chats[id] = { id, type: 'private', members: [...new Set([uid, b.userId])], created: Date.now() });
      } else if (b.type === 'group' || b.type === 'channel') {
        const title = String(b.title || '').trim().slice(0, 60);
        if (!title) fail(400, 'Введите название');
        const names = (b.members || []).map(s => String(s).toLowerCase());
        const ids = Object.values(db.users).filter(x => names.includes(x.username)).map(x => x.id);
        const id = rid();
        c = db.chats[id] = { id, type: b.type, title, owner: uid, public: !!b.public, color: rcolor(), members: [...new Set([uid, ...ids])], created: Date.now() };
      } else fail(400, 'Неизвестный тип чата');
      save(); notifyChat(c);
      return json(res, 200, { chat: chatView(c, uid) });
    }

    if ((m = p.match(/^\/api\/chats\/(\w+)\/(messages|read|join|members)$/))) {
      const c = db.chats[m[1]], act = m[2];
      if (act === 'join') {
        if (!c || !c.public || c.type === 'private') fail(404, 'Чат не найден');
        if (!c.members.includes(uid)) { c.members.push(uid); save(); notifyChat(c); }
        return json(res, 200, { chat: chatView(c, uid) });
      }
      if (!c || !c.members.includes(uid)) fail(404, 'Чат не найден');
      if (act === 'read') { (db.reads[uid] ??= {})[c.id] = Date.now(); save(); return json(res, 200, {}); }
      if (act === 'members') {
        if (c.type === 'private' || c.owner !== uid) fail(403, 'Добавлять участников может только владелец');
        const b = await readJson(req), t = Object.values(db.users).find(x => x.username === String(b.username || '').toLowerCase().replace(/^@/, ''));
        if (!t) fail(404, 'Пользователь не найден');
        if (!c.members.includes(t.id)) { c.members.push(t.id); save(); notifyChat(c); }
        return json(res, 200, { chat: chatView(c, uid) });
      }
      if (req.method === 'GET') return json(res, 200, { messages: (db.msgs[c.id] || []).slice(-300).map(msgOut) });
      if (c.type === 'channel' && c.owner !== uid) fail(403, 'В канал пишет только владелец');
      const b = await readJson(req), text = String(b.text || '').trim().slice(0, 4000);
      let file;
      if (b.fileId) {
        const f = db.files[b.fileId];
        if (!f || f.owner !== uid) fail(400, 'Файл не найден');
        file = { id: f.id, name: f.name, type: f.type, size: f.size, kind: f.kind, dur: f.dur };
      }
      if (!text && !file) fail(400, 'Пустое сообщение');
      const msg = { id: rid(), chatId: c.id, from: uid, text, file, ts: Date.now() };
      (db.msgs[c.id] ??= []).push(msg); save();
      const out = msgOut(msg);
      c.members.forEach(mid => emit(mid, 'message', out));
      return json(res, 200, { message: out });
    }

    if (p === '/api/upload' && req.method === 'POST') {
      const fid = rid(), fp = path.join(UP, fid), ws = fs.createWriteStream(fp); let n = 0;
      await new Promise((ok, no) => {
        req.on('data', c => { n += c.length; if (n > 50 * 1024 * 1024) { req.destroy(); ws.destroy(); fs.unlink(fp, () => {}); no({ code: 413, error: 'Файл больше 50 МБ' }); } });
        req.pipe(ws); ws.on('finish', ok); ws.on('error', no); req.on('error', no);
      });
      const type = (req.headers['content-type'] || 'application/octet-stream').split(';')[0];
      const kind = req.headers['x-kind'] === 'voice' && type.startsWith('audio/') ? 'voice' : /^image\/(png|jpe?g|gif|webp)$/.test(type) ? 'image' : 'file';
      let name = 'file'; try { name = decodeURIComponent(req.headers['x-name'] || 'file'); } catch {}
      const f = db.files[fid] = { id: fid, owner: uid, name: name.slice(0, 200), type, size: n, kind, dur: +req.headers['x-dur'] || 0 };
      save(); return json(res, 200, { file: f });
    }

    if ((m = p.match(/^\/files\/(\w+)$/))) {
      const f = db.files[m[1]]; if (!f) fail(404, 'Файл не найден');
      const fp = path.join(UP, f.id), size = fs.statSync(fp).size;
      const h = { 'Content-Type': f.type, 'Accept-Ranges': 'bytes', 'X-Content-Type-Options': 'nosniff', 'Cache-Control': 'private, max-age=86400' };
      if (f.kind === 'file') h['Content-Disposition'] = "attachment; filename*=UTF-8''" + encodeURIComponent(f.name);
      const r = req.headers.range && req.headers.range.match(/bytes=(\d*)-(\d*)/);
      if (r) {
        let s = r[1] ? +r[1] : 0, e = r[2] ? +r[2] : size - 1;
        if (!r[1] && r[2]) { s = Math.max(0, size - +r[2]); e = size - 1; }
        e = Math.min(e, size - 1);
        if (s > e) { res.writeHead(416, { 'Content-Range': 'bytes */' + size }); return res.end(); }
        res.writeHead(206, { ...h, 'Content-Range': `bytes ${s}-${e}/${size}`, 'Content-Length': e - s + 1 });
        return fs.createReadStream(fp, { start: s, end: e }).pipe(res);
      }
      res.writeHead(200, { ...h, 'Content-Length': size });
      return fs.createReadStream(fp).pipe(res);
    }
    fail(404, 'Не найдено');
  } catch (e) {
    if (!e.code) console.error(e);
    if (!res.headersSent) json(res, e.code || 500, { error: e.error || 'Ошибка сервера' });
  }
});
server.listen(PORT, () => console.log('Мессенджер: http://localhost:' + PORT));
