'use strict';
// New Year Giveaway Roulette: public entry page + host app. Winners are always picked here, on the server.
const crypto = require('crypto');
const path = require('path');
const STYLES = ['classic', 'crawl', 'fakeout', 'bounce'];
const fresh = () => ({ spinner: '', fx: { secs: 12, style: 'random', countdown: true }, raffle: '1', total: 10000, prizes: [], codes: {}, entries: [], winners: [], open: false, spin: null });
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
            res.status(e.user ? 400 : 500).json({ success: false, message: e.user ? e.message : 'Server error, please try again.' });
        }
    });
    const eligible = (s) => s.entries.filter((e) => !s.winners.some((w) => w.entryId === e.id));
    const view = (s) => ({
        raffle: s.raffle, total: s.total, open: s.open && s.winners.length < s.prizes.length, nextPrize: s.prizes[s.winners.length] || 0,
        fx: s.fx, spinner: eligible(s).filter((e) => e.id === s.spinner).map((e) => ({ id: e.id, name: e.name }))[0] || null, prizes: s.prizes, spin: s.spin, names: eligible(s).map((e) => ({ id: e.id, name: e.name })),
        winners: s.winners.map((w) => ({ name: w.name, prize: w.prize })), count: s.entries.length
    });
    const draw = (s, pick) => {
        const prize = s.prizes[s.winners.length];
        if (!prize) fail('No prizes left to draw.');
        const pool = eligible(s);
        if (!pool.length) fail('No players yet.');
        const w = pool[crypto.randomInt(pool.length)];
        s.spin = { pick: !!pick, id: hex(6), at: Date.now(), winnerId: w.id, name: w.name, prize, // bago bawat spin: random ang tagal, dami ng ikot at pagbagal
            secs: Math.max(5, s.fx.secs - 2 + crypto.randomInt(6)), turns: Math.max(4, Math.round(s.fx.secs * .9) - 3 + crypto.randomInt(8)),
            ease: (35 + crypto.randomInt(16)) / 10, countdown: s.fx.countdown,
            style: s.fx.style === 'random' ? STYLES[crypto.randomInt(STYLES.length)] : s.fx.style,
            off: (crypto.randomInt(71) - 35) / 100, wheel: pool.map((e) => ({ id: e.id, name: e.name })) };
        s.open = false;
        s.spinner = pick ? w.id : '';
        if (pick) return; // pipili lang ng mag-i-spin, walang premyong ibinibigay
        s.winners.push({ entryId: w.id, name: w.name, phone: w.phone, prize, at: s.spin.at, paid: false });
        s.open = false;
    };
    const busy = (s) => { if (s.spin && Date.now() - s.spin.at < ((s.spin.secs || 7) + (s.spin.countdown ? 3 : 0) + 2) * 1000) fail('The wheel is still spinning.'); };

    const codeOf = (s, id) => Object.keys(s.codes).find((c) => s.codes[c] === id) || '';
    app.get('/roulette', (req, res) => res.sendFile(path.join(__dirname, 'public', 'roulette', 'index.html')));
    app.get('/roulette/app', (req, res) => res.sendFile(path.join(__dirname, 'public', 'roulette', 'app.html')));
    app.get('/roulette/icon.svg', (req, res) => res.sendFile(path.join(__dirname, 'public', 'roulette', 'icon.svg')));
    app.get('/roulette/wheel.js', (req, res) => res.sendFile(path.join(__dirname, 'public', 'roulette', 'wheel.js')));

    route('get', '/roulette/api/state', [], (s) => view(s));
    route('post', '/roulette/api/join', [rateLimit('roulette-join', 400, 10 * 60 * 1000)], (s, b) => {
        const code = String(b.code || '').toUpperCase();
        const name = String(b.name || '').replace(/\s+/g, ' ').replace(/[\p{Cc}\p{Cf}]/gu, '').trim(); // no hidden or text-direction characters
        const phone = phPhone(b.phone);
        // Same code + same number again (lost connection, cleared data, another browser): give the same entry back.
        const mine = phone && s.entries.find((e) => e.phone === phone && e.id === s.codes[code]);
        if (mine) return { token: mine.token, id: mine.id, raffle: s.raffle };
        if (!Object.prototype.hasOwnProperty.call(s.codes, code) || s.codes[code]) fail('Invalid or already used invite code.');
        if (name.length < 2 || name.length > 40) fail('Enter your name (2–40 characters).');
        if (!phone) fail('Enter a valid PH mobile number (09XXXXXXXXX).');
        if (s.entries.some((e) => e.phone === phone)) fail('This number has already joined.');
        if (b.consent !== true) fail('Your consent is required.');
        const entry = { id: hex(6), token: hex(24), name, phone, at: Date.now() };
        s.entries.push(entry);
        s.codes[code] = entry.id;
        return { token: entry.token, id: entry.id, raffle: s.raffle };
    });
    route('post', '/roulette/api/spin', [rateLimit('roulette-spin', 600, 10 * 60 * 1000)], (s, b) => {
        const me = s.entries.find((e) => e.token === b.token);
        if (!me) fail('Join first before you spin.');
        if (s.spinner ? s.spinner !== me.id : !s.open) fail(s.spinner ? 'It is not your turn to spin.' : 'The host has not opened the spin yet.');
        busy(s); draw(s);
    });

    // Pribado: tanging ang may token (ang mismong phone ng sumali) ang makakakuha ng patunay niya.
    route('post', '/roulette/api/mine', [rateLimit('roulette-mine', 2000, 10 * 60 * 1000)], (s, b) => {
        const me = s.entries.find((e) => e.token === b.token);
        const w = me && s.winners.find((x) => x.entryId === me.id);
        return { win: w ? { name: w.name, prize: w.prize, at: w.at, code: codeOf(s, me.id), phone: me.phone.slice(0, 4) + '•••' + me.phone.slice(-4) } : null };
    });

    route('get', '/roulette/api/admin', [requireAdminKey], (s) => ({ ...view(s), entries: s.entries.map(({ token, ...e }) => e), records: s.winners.map((w) => ({ ...w, code: codeOf(s, w.entryId) })), codes: s.codes }));
    route('post', '/roulette/api/admin', [requireAdminKey], (s, b) => {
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
            s.total = total; s.prizes = p; s.open = false;
        } else if (b.action === 'settings') {
            const secs = Number(b.secs);
            if (!Number.isInteger(secs) || secs < 5 || secs > 30) fail('Spin time must be 5 to 30 seconds.');
            if (b.style !== 'random' && !STYLES.includes(b.style)) fail('Unknown style.');
            s.fx = { secs, style: b.style, countdown: !!b.countdown };
        } else if (b.action === 'open') { busy(s); s.open = !!b.open; s.spinner = ''; }
        else if (b.action === 'pick') { busy(s); draw(s, true); }
        else if (b.action === 'assign') {
            busy(s);
            if (b.id && !eligible(s).some((e) => e.id === b.id)) fail('Not found.');
            s.spinner = String(b.id || ''); s.open = false;
        }
        else if (b.action === 'spin') { busy(s); draw(s); }
        else if (b.action === 'paid') { const w = s.winners.find((x) => x.entryId === b.id); if (!w) fail('Not found.'); w.paid = !!b.paid; }
        else if (b.action === 'reset' && b.confirm === 'RESET') { busy(s); Object.assign(s, fresh(), { raffle: hex(6), fx: s.fx }); }
        else fail('Unknown action.');
        return {};
    });
}
module.exports = { register, phPhone };
