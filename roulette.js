'use strict';
// New Year Giveaway Roulette: public entry page + host app. Winners are always picked here, on the server.
const crypto = require('crypto');
const path = require('path');
const fresh = () => ({ raffle: '1', total: 10000, prizes: [], codes: {}, entries: [], winners: [], open: false, spin: null });
const phPhone = (v) => { const m = String(v || '').replace(/[\s()-]/g, '').match(/^(?:\+?63|0)(9\d{9})$/); return m ? '0' + m[1] : null; };
const hex = (n) => crypto.randomBytes(n).toString('hex');

function register(app, { requireAdminKey, rateLimit, load, save }) {
    let loading = null;
    const state = () => loading || (loading = load().then((s) => Object.assign(fresh(), s || {})).catch((e) => { loading = null; throw e; }));
    const fail = (m) => { throw Object.assign(new Error(m), { user: true }); };
    const route = (method, url, guards, fn) => app[method](url, ...guards, async (req, res) => {
        res.set('Cache-Control', 'no-store');
        try {
            const s = await state();
            const out = fn(s, req.body || {}, req);
            if (method === 'post') save(s);
            res.json(Object.assign({ success: true }, out));
        } catch (e) {
            res.status(e.user ? 400 : 500).json({ success: false, message: e.user ? e.message : 'Server error, subukan ulit.' });
        }
    });
    const eligible = (s) => s.entries.filter((e) => !s.winners.some((w) => w.entryId === e.id));
    const view = (s) => ({
        raffle: s.raffle, total: s.total, open: s.open && s.winners.length < s.prizes.length, nextPrize: s.prizes[s.winners.length] || 0,
        prizes: s.prizes, spin: s.spin, names: eligible(s).map((e) => ({ id: e.id, name: e.name })),
        winners: s.winners.map((w) => ({ name: w.name, prize: w.prize })), count: s.entries.length
    });
    const draw = (s) => {
        const prize = s.prizes[s.winners.length];
        if (!prize) fail('Wala nang premyong ira-raffle.');
        const pool = eligible(s);
        if (!pool.length) fail('Wala pang kasali.');
        const w = pool[crypto.randomInt(pool.length)];
        s.spin = { id: hex(6), at: Date.now(), winnerId: w.id, name: w.name, prize, wheel: pool.map((e) => ({ id: e.id, name: e.name })) };
        s.winners.push({ entryId: w.id, name: w.name, phone: w.phone, prize, at: s.spin.at, paid: false });
        s.open = false;
    };
    const busy = (s) => { if (s.spin && Date.now() - s.spin.at < 9000) fail('Umiikot pa ang roulette.'); };

    app.get('/roulette', (req, res) => res.sendFile(path.join(__dirname, 'public', 'roulette', 'index.html')));
    app.get('/roulette/app', (req, res) => res.sendFile(path.join(__dirname, 'public', 'roulette', 'app.html')));
    app.get('/roulette/wheel.js', (req, res) => res.sendFile(path.join(__dirname, 'public', 'roulette', 'wheel.js')));

    route('get', '/roulette/api/state', [], (s) => view(s));
    route('post', '/roulette/api/join', [rateLimit('roulette-join', 40, 10 * 60 * 1000)], (s, b) => {
        const code = String(b.code || '').toUpperCase();
        const name = String(b.name || '').replace(/\s+/g, ' ').trim();
        const phone = phPhone(b.phone);
        if (!Object.prototype.hasOwnProperty.call(s.codes, code) || s.codes[code]) fail('Invalid o nagamit na ang invite code.');
        if (name.length < 2 || name.length > 40) fail('Ilagay ang pangalan (2–40 letra).');
        if (!phone) fail('Ilagay ang tamang PH mobile number (09XXXXXXXXX).');
        if (s.entries.some((e) => e.phone === phone)) fail('Nakasali na ang number na ito.');
        if (b.consent !== true) fail('Kailangan ang pahintulot mo.');
        const entry = { id: hex(6), token: hex(24), name, phone, at: Date.now() };
        s.entries.push(entry);
        s.codes[code] = entry.id;
        return { token: entry.token, id: entry.id, raffle: s.raffle };
    });
    route('post', '/roulette/api/spin', [rateLimit('roulette-spin', 120, 10 * 60 * 1000)], (s, b) => {
        if (!s.entries.some((e) => e.token === b.token)) fail('Sumali muna bago mag-spin.');
        if (!s.open) fail('Hindi pa binubuksan ng host ang spin.');
        busy(s); draw(s);
    });

    route('get', '/roulette/api/admin', [requireAdminKey], (s) => ({ ...view(s), entries: s.entries.map(({ token, ...e }) => e), records: s.winners, codes: s.codes }));
    route('post', '/roulette/api/admin', [requireAdminKey], (s, b) => {
        if (b.action === 'codes') {
            const made = Array.from({ length: Math.min(200, Math.max(1, b.n | 0)) }, () => hex(5).toUpperCase());
            made.forEach((c) => { s.codes[c] = ''; });
            return { made };
        }
        if (b.action === 'prizes') {
            if (s.winners.length) fail('May nanalo na. I-reset muna bago palitan ang premyo.');
            const total = Number(b.total);
            const p = Array.isArray(b.prizes) ? b.prizes.map(Number) : [];
            if (!p.length || p.length > 1000 || p.some((x) => !Number.isInteger(x) || x < 1)) fail('Buong piso lang, at higit sa 0, ang bawat premyo.');
            const sum = p.reduce((a, x) => a + x, 0);
            if (sum !== total) fail(`Hindi sakto: ₱${sum} ang kabuuan ng mga premyo, pero ₱${total} ang pondo.`);
            s.total = total; s.prizes = p; s.open = false;
        } else if (b.action === 'open') { busy(s); s.open = !!b.open; }
        else if (b.action === 'spin') { busy(s); draw(s); }
        else if (b.action === 'paid') { const w = s.winners.find((x) => x.entryId === b.id); if (!w) fail('Hindi nakita.'); w.paid = !!b.paid; }
        else if (b.action === 'reset' && b.confirm === 'RESET') Object.assign(s, fresh(), { raffle: hex(6) });
        else fail('Unknown action.');
        return {};
    });
}
module.exports = { register, phPhone };
