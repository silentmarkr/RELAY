'use strict';
// New Year Giveaway Roulette: public entry page + host app. Winners are always picked here, on the server.
const crypto = require('crypto');
const path = require('path');
const STYLES = ['classic', 'crawl', 'fakeout', 'bounce'];
const THEMES = ['newyear', 'christmas', 'fiesta'];
const GAME = { mode: 'classic', order: 'fixed', theme: 'newyear', title: 'NEW YEAR GIVEAWAY', online: true, rewin: false, sendcard: true, sharednum: false };
const AWAY_MS = 30000; // no signal from the player's open page for this long = offline
// Rounds: s.rounds = winners per round, e.g. [5, 3, 2, 1]; empty = one round for all prizes.
const roundList = (s) => (s.rounds.length ? s.rounds : [s.prizes.length]);
const roundNow = (s) => {
    let end = 0;
    const list = roundList(s);
    for (let i = 0; i < list.length; i++) { end += list[i]; if (s.winners.length < end) return { i, end, size: list[i], of: list.length }; }
    return { i: list.length - 1, end, size: list[list.length - 1], of: list.length };
};
// prize slots of the current round not yet won (older records without a slot took them in order)
// draw order: as typed, low to high, or high to low ("random" picks from the open slots at draw time)
const sequence = (s) => { const dir = { asc: 1, desc: -1 }[s.game.order] || 0; return s.prizes.map((p, i) => i).sort((a, b) => dir * (s.prizes[a] - s.prizes[b])); };
const openSlots = (s) => sequence(s).filter((i, at) => at < roundNow(s).end && !s.winners.some((w, n) => (w.slot ?? n) === i));
// Public screens get the first name only; other words keep their first and last letter ("Juan D**a C**z"). Masked here so full names never leave the server.
const mask = (name) => String(name).split(' ').map((word, i) => { const c = Array.from(word); return !i ? word : c.length < 3 ? c[0] + '*' : c[0] + '*'.repeat(c.length - 2) + c[c.length - 1]; }).join(' ');
const shown = (e) => e.nick || mask(e.name); // players without a code name (manual or older) show the masked name
// winners of earlier games (before a Restart) stay on the list; s.winners holds only the current game
const allWins = (s) => [...s.past, ...s.winners];
const shownRound = (w) => (w.shown ?? w.round ?? 0) + 1;
const label = (p) => '₱' + p.toLocaleString('en-PH');
const fresh = () => ({ spinner: '', fx: { secs: 12, style: 'random', countdown: true, suspense: true }, raffle: '1', total: 10000, prizes: [], rounds: [], codes: {}, game: { ...GAME }, entries: [], winners: [], past: [], base: 0, gameNo: 1, drawAt: 0, drawSet: 0, open: false, spin: null, backups: [] });
const phPhone = (v) => { const m = String(v || '').replace(/[\s()-]/g, '').match(/^(?:\+?63|0)(9\d{9})$/); return m ? '0' + m[1] : null; };
const hex = (n) => crypto.randomBytes(n).toString('hex');

// Web Push without a package: the message has no body, so only the VAPID signature is needed (sw.js writes the text).
const PUSH_HOSTS = /^(fcm\.googleapis\.com|([\w-]+\.)*push\.services\.mozilla\.com|([\w-]+\.)*push\.apple\.com|([\w-]+\.)*notify\.windows\.com)$/;
const b64 = (v) => Buffer.from(v).toString('base64url');
const vapidKeys = () => {
    const jwk = crypto.generateKeyPairSync('ec', { namedCurve: 'P-256' }).privateKey.export({ format: 'jwk' });
    return { jwk, pub: b64(Buffer.concat([Buffer.from([4]), Buffer.from(jwk.x, 'base64url'), Buffer.from(jwk.y, 'base64url')])) };
};
const sendPush = (vapid, endpoint, contact) => {
    const data = b64(JSON.stringify({ typ: 'JWT', alg: 'ES256' })) + '.' + b64(JSON.stringify({ aud: new URL(endpoint).origin, exp: Math.floor(Date.now() / 1000) + 12 * 3600, sub: contact }));
    const sig = b64(crypto.sign('sha256', Buffer.from(data), { key: vapid.jwk, format: 'jwk', dsaEncoding: 'ieee-p1363' }));
    return fetch(endpoint, { method: 'POST', headers: { Authorization: `vapid t=${data}.${sig}, k=${vapid.pub}`, TTL: '600', Urgency: 'high' }, signal: AbortSignal.timeout(10000) });
};

function register(app, { requireAdminKey, rateLimit, load, save }) {
    let loading = null;
    const state = () => loading || (loading = load().then((v) => { const s = Object.assign(fresh(), v || {}); s.game = { ...GAME, ...s.game }; return s; }).catch((e) => { loading = null; throw e; }));
    const fail = (m) => { throw Object.assign(new Error(m), { user: true }); };
    const seen = new Map(); // entry id -> last signal (memory only, rebuilt within seconds after a restart)
    const online = (e) => !!e.manual || Date.now() // manual players have no phone page, so they always count
         - (seen.get(e.id) || 0) < AWAY_MS;
    // Host login: its own password from the ROULETTE_PASSWORD environment variable (any length, even 1 character).
    // While that variable is not set, the RELAY admin key is used.
    const wrong = new Map(); // ip -> { n, until }
    const digest = (v) => crypto.createHash('sha256').update(v).digest();
    const hostOnly = (req, res, next) => {
        let given = '';
        try { given = decodeURIComponent(String(req.headers['x-roulette-key'] || '')); } catch (e) {}
        const password = String(process.env.ROULETTE_PASSWORD || '');
        if (!password) { req.headers['x-relay-admin-key'] = given; return requireAdminKey(req, res, next); }
        const now = Date.now();
        let f = wrong.get(req.ip);
        if (f && f.until <= now) { wrong.delete(req.ip); f = null; }
        if (f && f.n >= 5) return res.status(429).json({ success: false, message: `Too many wrong passwords. Try again in ${Math.ceil((f.until - now) / 60000)} minute(s).` });
        if (!given || !crypto.timingSafeEqual(digest(given), digest(password))) {
            if (given) wrong.set(req.ip, { n: (f ? f.n : 0) + 1, until: now + 15 * 60 * 1000 });
            return res.status(403).json({ success: false, message: 'Wrong roulette password.' });
        }
        wrong.delete(req.ip);
        next();
    };
    const route = (method, url, guards, fn, quiet) => app[method](url, ...guards, async (req, res) => {
        res.set('Cache-Control', 'no-store');
        try {
            const s = await state();
            const out = fn(s, req.body || {}, req);
            if (method === 'post' && !quiet) save(s);
            res.json(Object.assign({ success: true }, out));
        } catch (e) {
            res.status(e.user ? 400 : 500).json({ success: false, message: e.user ? e.message : 'Server error, please try again.' });
        }
    });
    // A winner is out for the rest of the raffle, or only for the same round when "rewin" is on.
    const eligible = (s) => { const r = roundNow(s).i; return s.entries.filter((e) => !s.winners.some((w) => w.entryId === e.id && (!s.game.rewin || (w.round || 0) === r))); };
    const drawable = (s) => (s.game.online ? eligible(s).filter(online) : eligible(s));
    const prizeFace = (s) => { let f = openSlots(s).map((i) => ({ id: 'p' + i, name: label(s.prizes[i]) })); while (f.length && f.length < 8) f = f.concat(f); return f; };
    const view = (s) => ({
        // raffle schedule for the countdown: gone as soon as the time is reached, or when every prize is drawn before that
        now: Date.now(), drawAt: Date.now() < s.drawAt && !(s.prizes.length && s.winners.length >= s.prizes.length && s.winners.some((w) => w.at >= s.drawSet)) ? s.drawAt : 0,
        game: s.game, rounds: s.rounds, round: (({ i, size, of, end }) => ({ n: s.base + i + 1, of: s.base + of, size, done: size - (end - s.winners.length) }))(roundNow(s)), online: s.entries.filter(online).length, face: s.game.mode === 'two' && eligible(s).some((e) => e.id === s.spinner) && openSlots(s).length ? prizeFace(s) : null,
        raffle: s.raffle, total: s.total, open: s.open && s.winners.length < s.prizes.length, nextPrize: s.game.order !== 'random' && s.game.mode === 'classic' ? s.prizes[openSlots(s)[0]] || 0 : 0,
        fx: s.fx, spinner: eligible(s).filter((e) => e.id === s.spinner).map((e) => ({ id: e.id, name: shown(e), online: !s.game.online || online(e) }))[0] || null, prizes: s.prizes, spin: s.spin && { ...s.spin, name: s.spin.show || mask(s.spin.name), wheel: s.spin.wheel.map((x) => (String(x.id).startsWith('p') ? x : { id: x.id, name: shown(s.entries.find((e) => e.id === x.id) || x) })) }, names: drawable(s).map((e) => ({ id: e.id, name: shown(e) })),
        winners: allWins(s).map((w) => ({ name: shown(w), prize: w.prize, round: shownRound(w), game: w.game || 1 })), count: s.entries.length
    });
    const draw = (s, pick) => {
        const slots = openSlots(s);
        if (!slots.length) fail('No prizes left to draw.');
        if (!eligible(s).length) fail(s.entries.length ? 'No players left for this round.' : 'No players yet.');
        const pool = drawable(s);
        if (!pool.length) fail('No online players right now.');
        // "Name, then prize" mode: the picked player spins the prize wheel; otherwise the wheel draws a name.
        const two = s.game.mode === 'two';
        const mine = two && !pick ? pool.find((e) => e.id === s.spinner) : null;
        if (two && !mine) pick = true;
        // drawing a new spinner replaces the previous one, so leave that one out when there are others
        const others = pick ? pool.filter((e) => e.id !== s.spinner) : [];
        const from = others.length ? others : pool;
        const w = mine || from[crypto.randomInt(from.length)];
        const slot = mine || (!two && s.game.order === 'random') ? slots[crypto.randomInt(slots.length)] : slots[0];
        const prize = s.prizes[slot];
        const face = mine ? prizeFace(s) : pool.map((e) => ({ id: e.id, name: e.name }));
        s.spin = { pick: !!pick, id: hex(6), at: Date.now(), winnerId: mine ? 'p' + slot : w.id, name: w.name, show: shown(w), prize: pick ? 0 : prize, // bago bawat spin: random ang tagal, dami ng ikot at pagbagal
            secs: Math.max(5, s.fx.secs - 2 + crypto.randomInt(6)), turns: Math.max(4, Math.round(s.fx.secs * .9) - 3 + crypto.randomInt(8)),
            ease: (35 + crypto.randomInt(16)) / 10, countdown: s.fx.countdown,
            creep: s.fx.suspense === false ? 0 : 4 + crypto.randomInt(3), // slow crawl at the dividing line
            short: crypto.randomInt(2) === 1, // 50/50: stops just before the line, or just after crossing it
            style: s.fx.style === 'random' ? STYLES[crypto.randomInt(STYLES.length)] : s.fx.style,
            off: (crypto.randomInt(71) - 35) / 100, wheel: face };
        s.open = false;
        s.spinner = pick ? w.id : '';
        if (pick) return; // pipili lang ng mag-i-spin, walang premyong ibinibigay
        s.winners.push({ entryId: w.id, name: w.name, nick: w.nick, phone: w.phone, prize, slot, round: roundNow(s).i, shown: s.base + roundNow(s).i, game: s.gameNo, at: s.spin.at, paid: false });
        s.open = false;
    };
    // the angle the wheel was turned to by hand, so every screen starts the spin from there (looks only)
    const aim = (s, from) => { if (Number.isFinite(from)) s.spin.from = from % (2 * Math.PI); };
    const busy = (s) => { if (s.spin && Date.now() - s.spin.at < ((s.spin.secs || 7) + (s.spin.creep || 0) + (s.spin.countdown ? 3 : 0) + 2) * 1000) fail('The wheel is still spinning.'); };

    // copy kept before a restart or erase, so names and winner records can be brought back (last 5)
    const keep = (s) => [...(s.backups || []), JSON.parse(JSON.stringify({ raffle: s.raffle, total: s.total, prizes: s.prizes, rounds: s.rounds, codes: s.codes, entries: s.entries, winners: s.winners, past: s.past, base: s.base, gameNo: s.gameNo }))].slice(-5);

    // tells joined players who pressed "Notify me": when the schedule is set, 10 minutes before, and at the time
    const notifyPlayers = async () => {
        const s = await state();
        if (!s.drawAt || !s.vapid) return;
        const left = s.drawAt - Date.now(), told = s.told || (s.told = {});
        const stage = left <= -5 * 60000 ? '' : left <= 0 ? 'go' : left <= 10 * 60000 ? 'soon' : 'set';
        if (!stage || told[stage]) return;
        told[stage] = true;
        if (s.prizes.length && s.winners.length >= s.prizes.length && s.winners.some((w) => w.at >= s.drawSet)) return save(s); // already finished
        await Promise.all(s.entries.filter((e) => e.push).map((e) => sendPush(s.vapid, e.push, s.origin)
            .then((r) => { if (r.status === 404 || r.status === 410) delete e.push; }).catch(() => {})));
        save(s);
    };
    const notifySoon = () => { notifyPlayers().catch((e) => console.error('roulette notify:', e.message)); };
    setInterval(notifySoon, 15000).unref();

    const codeOf = (s, id) => Object.keys(s.codes).find((c) => s.codes[c] === id) || '';
    app.get('/roulette', (req, res) => res.sendFile(path.join(__dirname, 'public', 'roulette', 'index.html')));
    app.get('/roulette/app', (req, res) => res.sendFile(path.join(__dirname, 'public', 'roulette', 'app.html')));
    app.get('/roulette/sw.js', (req, res) => { res.set('Service-Worker-Allowed', '/roulette'); res.sendFile(path.join(__dirname, 'public', 'roulette', 'sw.js')); });
    app.get('/roulette/icon.svg', (req, res) => res.sendFile(path.join(__dirname, 'public', 'roulette', 'icon.svg')));
    app.get('/roulette/wheel.js', (req, res) => res.sendFile(path.join(__dirname, 'public', 'roulette', 'wheel.js')));

    route('get', '/roulette/api/push-key', [], (s) => { if (!s.vapid) { s.vapid = vapidKeys(); save(s); } return { key: s.vapid.pub }; });
    route('post', '/roulette/api/subscribe', [rateLimit('roulette-subscribe', 2000, 10 * 60 * 1000)], (s, b, req) => {
        const me = s.entries.find((e) => e.token === b.token);
        if (!me) fail('Join first.');
        let url = null;
        try { url = new URL(String(b.endpoint)); } catch (e) {}
        // only the browsers' own push services: the server never posts to an address a player invented
        if (!url || url.protocol !== 'https:' || url.port || !PUSH_HOSTS.test(url.hostname) || url.href.length > 1000) fail('Notifications are not supported on this browser.');
        s.entries.forEach((e) => { if (e.push === url.href) delete e.push; }); // one phone, one notice
        me.push = url.href;
        s.origin = 'https://' + String(req.headers.host || '').replace(/[^\w.:-]/g, '');
    });
    route('get', '/roulette/api/state', [], (s) => view(s));
    route('post', '/roulette/api/join', [rateLimit('roulette-join', 400, 10 * 60 * 1000)], (s, b) => {
        const code = String(b.code || '').toUpperCase();
        const name = String(b.name || '').replace(/\s+/g, ' ').replace(/[\p{Cc}\p{Cf}]/gu, '').trim(); // no hidden or text-direction characters
        const phone = phPhone(b.phone);
        // Same code + same number again (lost connection, cleared data, another browser): give the same entry back.
        const mine = phone && s.entries.find((e) => e.phone === phone && e.id === s.codes[code]);
        if (mine) return { token: mine.token, id: mine.id, raffle: s.raffle, nick: shown(mine) };
        if (!Object.prototype.hasOwnProperty.call(s.codes, code) || s.codes[code]) fail('Invalid or already used invite code.');
        if (name.length > 60 || name.split(' ').length < 2) fail('Enter your full GCash name (first and last name).');
        if (!phone) fail('Enter a valid PH mobile number (09XXXXXXXXX).');
        if (!s.game.sharednum && s.entries.some((e) => e.phone === phone)) fail('This number has already joined.');
        const nick = String(b.nick || '').replace(/\s+/g, ' ').replace(/[\p{Cc}\p{Cf}]/gu, '').trim();
        if (nick.length < 2 || nick.length > 16) fail('Enter a code name (2–16 characters).');
        // own first or second name is fine as a code name; the surname (and so the full name) or a phone number is not
        const words = name.toLowerCase().split(' ').filter((x) => !/^(jr|sr|ii|iii|iv)\.?$/.test(x));
        const surname = words.length > 1 ? words[words.length - 1] : '', low = nick.toLowerCase();
        const leaks = !words.slice(0, -1).includes(low) && (surname.length > 2 ? low.includes(surname) : low.split(' ').includes(surname));
        if (/\d{7}/.test(nick.replace(/\D/g, '')) || leaks) fail('Your code name must not contain your surname or number.');
        if (s.entries.some((e) => shown(e).toLowerCase() === nick.toLowerCase())) fail('That code name is taken. Choose another.');
        if (b.consent !== true) fail('Your consent is required.');
        const entry = { id: hex(6), token: hex(24), name, nick, phone, at: Date.now() };
        s.entries.push(entry);
        s.codes[code] = entry.id;
        return { token: entry.token, id: entry.id, raffle: s.raffle, nick };
    });
    route('post', '/roulette/api/spin', [rateLimit('roulette-spin', 600, 10 * 60 * 1000)], (s, b) => {
        const me = s.entries.find((e) => e.token === b.token);
        if (!me) fail('Join first before you spin.');
        if (s.spinner ? s.spinner !== me.id : !s.open) fail(s.spinner ? 'It is not your turn to spin.' : 'The host has not opened the spin yet.');
        seen.set(me.id, Date.now());
        if (!eligible(s).some((e) => e.id === me.id)) fail('You already won.');
        busy(s); draw(s); aim(s, b.from);
    });
    // Heartbeat from the player's visible page; nothing is written to storage.
    route('post', '/roulette/api/ping', [rateLimit('roulette-ping', 30000, 10 * 60 * 1000)], (s, b) => {
        const me = s.entries.find((e) => e.token === b.token);
        if (!me) return {};
        if (b.away) seen.delete(me.id); else seen.set(me.id, Date.now());
        return { won: !eligible(s).some((e) => e.id === me.id) };
    }, true);

    // Pribado: tanging ang may token (ang mismong phone ng sumali) ang makakakuha ng patunay niya.
    route('post', '/roulette/api/mine', [rateLimit('roulette-mine', 2000, 10 * 60 * 1000)], (s, b) => {
        const me = s.entries.find((e) => e.token === b.token);
        const all = me ? allWins(s).filter((x) => x.entryId === me.id) : [];
        const w = all[all.length - 1];
        return { win: w ? { name: w.name, nick: w.nick || '', prize: w.prize, at: w.at, round: shownRound(w), list: all.map((x) => ({ game: x.game || 1, round: shownRound(x), prize: x.prize })), code: codeOf(s, me.id), phone: me.phone.slice(0, 4) + '•••' + me.phone.slice(-4) } : null };
    }, true);

    route('get', '/roulette/api/admin', [hostOnly], (s) => ({ ...view(s), entries: s.entries.map(({ token, push, ...e }) => e), notify: s.entries.filter((e) => e.push).length, records: allWins(s).map((w, n) => ({ ...w, n, round: shownRound(w), game: w.game || 1, code: codeOf(s, w.entryId) })), codes: s.codes, backups: (s.backups || []).length }));
    route('post', '/roulette/api/admin', [hostOnly], (s, b) => {
        if (b.action === 'schedule') { // 0 = no schedule, players see nothing
            const at = Number(b.at);
            if (at !== 0 && !(Number.isInteger(at) && at > Date.now() && at < Date.now() + 366 * 86400000)) fail('Pick a date and time in the future (within one year).');
            s.drawAt = at; s.drawSet = Date.now(); s.told = {};
            setImmediate(notifySoon);
            return {};
        }
        if (b.action === 'codes') {
            const made = Array.from({ length: Math.min(200, Math.max(1, b.n | 0)) }, () => hex(5).toUpperCase());
            made.forEach((c) => { s.codes[c] = ''; });
            return { made };
        }
        if (b.action === 'prizes') {
            if (s.winners.length) fail('There are winners already. Reset before changing prizes.');
            const total = Number(b.total);
            const p = Array.isArray(b.prizes) ? b.prizes.map(Number) : [];
            if (!p.length || p.length > 1000 || p.some((x) => !Number.isInteger(x) || x < 50 || (x % 10 !== 0 && x % 10 !== 9))) fail('Each prize must be at least ₱50 and end in 0 or 9.');
            const sum = p.reduce((a, x) => a + x, 0);
            if (sum !== total) fail(`Totals do not match: prizes add up to ₱${sum}, but the fund is ₱${total}.`);
            const rounds = Array.isArray(b.rounds) ? b.rounds.map(Number) : [];
            if (rounds.length && (rounds.length > 20 || rounds.some((x) => !Number.isInteger(x) || x < 1) || rounds.reduce((a, x) => a + x, 0) !== p.length)) fail(`Winners per round must add up to the number of prizes (${p.length}).`);
            s.total = total; s.prizes = p; s.rounds = rounds; s.open = false;
        } else if (b.action === 'settings') {
            const secs = Number(b.secs);
            if (!Number.isInteger(secs) || secs < 5 || secs > 30) fail('Spin time must be 5 to 30 seconds.');
            if (b.style !== 'random' && !STYLES.includes(b.style)) fail('Unknown style.');
            const g = { ...s.game, ...(b.game || {}) };
            const title = String(g.title || '').replace(/\s+/g, ' ').replace(/[\p{Cc}\p{Cf}]/gu, '').trim();
            if (!['classic', 'two'].includes(g.mode) || !['fixed', 'asc', 'desc', 'random'].includes(g.order) || !THEMES.includes(g.theme)) fail('Unknown game setting.');
            if (title.length < 2 || title.length > 40) fail('Title must be 2 to 40 characters.');
            if (g.mode !== s.game.mode) { busy(s); s.spinner = ''; s.open = false; }
            s.fx = { secs, style: b.style, countdown: !!b.countdown, suspense: b.suspense === undefined ? s.fx.suspense !== false : !!b.suspense };
            s.game = { mode: g.mode, order: g.order, theme: g.theme, title, online: !!g.online, rewin: !!g.rewin, sendcard: !!g.sendcard, sharednum: !!g.sharednum };
        } else if (b.action === 'add') {
            // Host types the players in: one per line, "Name" or "Name, 09XXXXXXXXX" (number optional).
            const lines = String(b.list || '').split('\n').map((x) => x.trim()).filter(Boolean);
            if (!lines.length) fail('Type at least one name.');
            const skipped = [];
            let added = 0;
            for (const line of lines) {
                const tail = line.match(/[\s,;]+(\+?\d[\d\s()-]{6,})$/);
                const name = (tail ? line.slice(0, tail.index) : line).replace(/\s+/g, ' ').replace(/[\p{Cc}\p{Cf}]/gu, '').replace(/[,;]+$/, '').trim();
                const phone = tail ? phPhone(tail[1]) : '';
                const why = name.length < 2 || name.length > 40 ? 'name must be 2–40 characters'
                    : phone === null ? 'wrong number'
                    : phone && !s.game.sharednum && s.entries.some((e) => e.phone === phone) ? 'number already listed'
                    : s.entries.some((e) => e.manual && e.name.toLowerCase() === name.toLowerCase()) ? 'name already listed'
                    : s.entries.length >= 1000 ? 'list is full' : '';
                if (why) { skipped.push(`${line} (${why})`); continue; }
                // the random token is never sent anywhere: without it a request with no token would match this entry
                s.entries.push({ id: hex(6), token: hex(24), name, phone, at: Date.now(), manual: true });
                added++;
            }
            return { added, skipped };
        } else if (b.action === 'remove') {
            busy(s);
            const i = s.entries.findIndex((e) => e.id === b.id && e.manual);
            if (i < 0) fail('Not found.');
            if (allWins(s).some((w) => w.entryId === b.id)) fail('This player already won and stays in the records.');
            s.entries.splice(i, 1);
            if (s.spinner === b.id) s.spinner = '';
        } else if (b.action === 'open') { busy(s); s.open = !!b.open; s.spinner = ''; }
        else if (b.action === 'pick') { busy(s); draw(s, true); aim(s, b.from); }
        else if (b.action === 'assign') {
            busy(s);
            if (b.id && !drawable(s).some((e) => e.id === b.id)) fail('That player is offline or already won.');
            s.spinner = String(b.id || ''); s.open = false;
        }
        else if (b.action === 'spin') { busy(s); draw(s); aim(s, b.from); }
        else if (b.action === 'paid') { const w = Number.isInteger(b.n) ? allWins(s)[b.n] : null; if (!w) fail('Not found.'); w.paid = !!b.paid; }
        else if (b.action === 'restart') { // play again: same prizes from round 1; everyone goes back on the wheel, the winners list is kept
            busy(s);
            if (!s.winners.length) fail('No winners yet, all names are already in.');
            Object.assign(s, { backups: keep(s), past: allWins(s), winners: [], base: 0, gameNo: s.gameNo + 1, spin: null, spinner: '', open: false });
        }
        else if (b.action === 'another') { // one more round after the last one, with the last round's prizes (editable before spinning)
            busy(s);
            if (!s.winners.length || s.winners.length < s.prizes.length) fail('Finish all the prizes first.');
            const last = roundList(s), prizes = s.prizes.slice(-last[last.length - 1]);
            Object.assign(s, { backups: keep(s), past: allWins(s), winners: [], base: s.base + last.length, prizes, total: prizes.reduce((a, x) => a + x, 0), rounds: [], spin: null, spinner: '', open: false });
        }
        else if (b.action === 'restore') {
            busy(s);
            if (s.winners.length) fail('There are winners now. Press Restart first, then restore.');
            const old = (s.backups || []).pop();
            if (!old) fail('Nothing to restore.');
            // "sent" marks made after the Restart must survive the restore
            const paid = new Set(s.past.filter((w) => w.paid).map((w) => w.entryId + ':' + w.at));
            const unpaid = new Set(s.past.filter((w) => !w.paid).map((w) => w.entryId + ':' + w.at));
            for (const w of [...(old.past || []), ...old.winners]) { const k = w.entryId + ':' + w.at; if (paid.has(k)) w.paid = true; else if (unpaid.has(k)) w.paid = false; }
            // keep anyone added after the backup was made
            const added = s.entries.filter((e) => !old.entries.some((o) => o.id === e.id || (e.phone && o.phone === e.phone && o.name.toLowerCase() === e.name.toLowerCase()) || (e.manual && o.manual && o.name.toLowerCase() === e.name.toLowerCase())));
            Object.assign(s, { past: [], base: 0, gameNo: 1 }, old, { entries: old.entries.concat(added), codes: { ...s.codes, ...old.codes }, spin: null, spinner: '', open: false });
        }
        else if (b.action === 'reset' && b.confirm === 'RESET') {
            busy(s);
            const backups = s.entries.length || Object.keys(s.codes).length ? keep(s) : s.backups;
            Object.assign(s, fresh(), { raffle: hex(6), fx: s.fx, game: s.game, vapid: s.vapid, backups });
        }
        else fail('Unknown action.');
        return {};
    });
}
module.exports = { register, phPhone };
