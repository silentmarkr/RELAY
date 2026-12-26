// Shared game theme + canvas wheel (public page at host app)
document.head.insertAdjacentHTML('beforeend', `<link rel="icon" href="/roulette/icon.svg"><link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Orbitron:wght@700;900&family=Rajdhani:wght@500;700&display=swap"><style>
:root{--g:#ffd24a;--c:#2ef2ff;--m:#ff2e97}*{box-sizing:border-box}
body{margin:0;padding:16px;min-height:100vh;color:#eef;font:500 17px Rajdhani,system-ui,sans-serif;background:radial-gradient(ellipse at 50% -10%,#45208a,transparent 60%),#07061a fixed}
body:before{content:"";position:fixed;inset:0;z-index:-1;opacity:.35;background-image:radial-gradient(1.5px 1.5px at 20% 30%,#fff,transparent),radial-gradient(1px 1px at 70% 60%,var(--c),transparent),radial-gradient(1.5px 1.5px at 40% 80%,var(--g),transparent);background-size:190px 190px,130px 130px,260px 260px;animation:sky 40s linear infinite}
@keyframes sky{to{background-position:0 760px,0 520px,0 1040px}}
main{max-width:1100px;margin:auto;display:grid;gap:18px;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));align-items:start}
h1{text-align:center;margin:6px 0 18px;font:900 clamp(22px,6vw,44px) Orbitron,sans-serif;letter-spacing:.06em;color:#fff;text-shadow:0 0 8px var(--m),0 0 28px var(--m),0 0 60px #7b2ff7}
h3{margin:0 0 10px;font:700 14px Orbitron,sans-serif;text-transform:uppercase;color:var(--c)}
section{background:linear-gradient(160deg,#1b1650e6,#0c0a26e6);border:1px solid #2ef2ff44;border-radius:18px;padding:18px;overflow:auto;box-shadow:0 0 24px #7b2ff733,inset 0 1px 0 #ffffff1f}
select{width:100%;margin:5px 0;padding:13px;border-radius:12px;background:#050412;color:inherit;font:inherit}input,textarea{width:100%;margin:5px 0;padding:13px;border-radius:12px;border:1px solid #8c7bff66;background:#05041299;color:inherit;font:inherit}
input:focus,textarea:focus{outline:2px solid var(--c)}input[type=checkbox]{width:auto}
button{padding:12px 16px;margin:5px 5px 7px 0;border:0;border-radius:12px;cursor:pointer;color:#2a1500;font:700 13px Orbitron,sans-serif;background:linear-gradient(#ffe98a,#ffb400);box-shadow:0 5px 0 #9a5b00,0 0 18px #ffb40055}
button:active{transform:translateY(4px);box-shadow:0 1px 0 #9a5b00}button:disabled{filter:grayscale(1);opacity:.45;cursor:default}
.big{width:100%;font-size:20px;padding:16px}#spin:enabled{animation:pulse 1.4s ease-in-out infinite}@keyframes pulse{50%{filter:brightness(1.25)}}
table{width:100%;border-collapse:collapse}td{padding:8px 6px;border-bottom:1px solid #2ef2ff22}
.wrap{position:relative;max-width:480px;margin:auto}canvas{width:100%;display:block;transition:transform .8s,filter .8s}
#res{text-align:center;min-height:1.6em;margin:6px 0;font:700 18px Orbitron,sans-serif;color:var(--g);text-shadow:0 0 14px #ffb400}
#snd{position:fixed;right:10px;bottom:10px;z-index:8}
#fx{position:fixed;inset:0;width:100%;height:100%;pointer-events:none;z-index:10}
#pop{position:fixed;inset:0;z-index:9;display:grid;place-items:center;text-align:center;background:#03020cd9;padding:20px;cursor:pointer}
#pop div{font:900 clamp(26px,8vw,60px) Orbitron,sans-serif;color:var(--g);text-shadow:0 0 30px #ffb400;animation:in .6s cubic-bezier(.2,1.8,.4,1);overflow-wrap:anywhere}
#pop small{display:block;font-size:.4em;color:var(--c)}@keyframes in{from{transform:scale(.2);opacity:0}}
[hidden]{display:none!important}
#toasts{position:fixed;top:calc(env(safe-area-inset-top,0px) + 10px);left:50%;transform:translateX(-50%);width:min(94vw,420px);display:grid;gap:8px;z-index:20;pointer-events:none}
.toast{--k:var(--c);pointer-events:auto;display:flex;gap:12px;align-items:center;padding:13px 14px;border-radius:14px;background:#0e0b2bf7;border:1px solid var(--k);box-shadow:0 10px 30px #000a,0 0 18px color-mix(in srgb,var(--k) 35%,transparent);animation:drop .25s ease-out;cursor:pointer}
.toast i{flex:none;display:grid;place-items:center;width:30px;height:30px;border-radius:50%;background:var(--k);color:#07061a;font:900 17px system-ui}.toast b{display:block;font:700 12px Orbitron,sans-serif;text-transform:uppercase;letter-spacing:.08em;color:var(--k)}.toast div{min-width:0;overflow-wrap:anywhere}
.toast.success{--k:#4dffa1}.toast.error{--k:#ff4d7d}.toast.loading i{background:none;border:3px solid #2ef2ff33;border-top-color:var(--c);animation:turn .8s linear infinite}@keyframes turn{to{transform:rotate(360deg)}}@keyframes drop{from{opacity:0;transform:translateY(-14px)}}

#view{position:fixed;left:10px;bottom:10px;z-index:8;display:flex;align-items:center;gap:8px;color:#fff;background:#0c0a26e6;border:1px solid #2ef2ff77;box-shadow:0 0 14px #2ef2ff33;letter-spacing:.08em;text-transform:uppercase}#view svg{width:18px;height:18px;fill:none;stroke:var(--c);stroke-width:2.2;stroke-linecap:round;stroke-linejoin:round}body{padding-bottom:80px}
#hud{display:none;justify-content:center;flex-wrap:wrap;gap:8px;margin:8px 0}#hud span{padding:6px 14px;border-radius:30px;background:#050412cc;border:1px solid #2ef2ff55;font-weight:700}
body:is(.playing,.pinned) :is(h1,#lang,#login,#msg,.hide-play,.panel,main>section:not(.stage)){display:none!important}
body:is(.playing,.pinned) main{grid-template-columns:1fr!important;max-width:900px;min-height:calc(100vh - 90px);align-content:center}
body:is(.playing,.pinned) .stage{background:none;border:0;box-shadow:none;padding:0;text-align:center}
body:is(.playing,.pinned) .wrap{max-width:min(100%,68vh)}body:is(.playing,.pinned) #hud{display:flex}body.playing .stage>button{display:none}
@media(prefers-reduced-motion:reduce){*,body:before{animation:none!important}}
</style>`);
let LANG = 'en';
const TL = {
    'Sound': 'Tunog', '🏆 WINNER!': '🏆 PANALO!', 'tap to close': 'pindutin para isara', 'Spinning…': 'Umiikot…', 'SPIN': 'SPIN',
    'Join': 'Sumali', 'Invite code': 'Invite code', 'Name': 'Pangalan', 'Join now': 'Isali ako', 'Winners': 'Mga nanalo',
    'I allow my name and number to be used for this raffle and for sending the GCash prize. Others will see my name.': 'Pumapayag akong gamitin ang pangalan at number ko para sa raffle at pag-send ng GCash prize. Makikita ng iba ang pangalan ko.',
    'You are in! Wait for the spin.': 'Kasali ka na! Hintayin ang spin.', 'No internet, please try again.': 'Walang internet, subukan ulit.',
    'Players': 'Kasali', 'Prize fund': 'Pondo', 'Next prize': 'Susunod na premyo',
    'Server error, please try again.': 'May error sa server, subukan ulit.', 'No prizes left to draw.': 'Wala nang premyong ira-raffle.', 'No players yet.': 'Wala pang kasali.',
    'Too many requests. Please try again later.': 'Masyadong maraming subok. Maghintay muna.',
    'The wheel is still spinning.': 'Umiikot pa ang roulette.', 'Invalid or already used invite code.': 'Invalid o nagamit na ang invite code.',
    'Enter your name (2–40 characters).': 'Ilagay ang pangalan (2–40 letra).', 'Enter a valid PH mobile number (09XXXXXXXXX).': 'Ilagay ang tamang PH mobile number (09XXXXXXXXX).',
    'This number has already joined.': 'Nakasali na ang number na ito.', 'Your consent is required.': 'Kailangan ang pahintulot mo.',
    'Join first before you spin.': 'Sumali muna bago mag-spin.', 'The host has not opened the spin yet.': 'Hindi pa binubuksan ng host ang spin.'
};
Object.assign(TL, { '🎯 NEXT SPINNER': '🎯 SUSUNOD NA MAG-I-SPIN', 'spins next!': 'ang mag-i-spin!', 'Your turn! Press SPIN.': 'Ikaw na! Pindutin ang SPIN.', 'Waiting for': 'Hinihintay si', 'It is not your turn to spin.': 'Hindi mo pa turn mag-spin.' });
Object.assign(TL, { 'SPIN YOUR PRIZE': 'I-SPIN ANG PREMYO MO', 'Your turn! Spin for your prize.': 'Ikaw na! I-spin ang premyo mo.' });
Object.assign(TL, { 'Save as image': 'I-save bilang larawan', 'Referral code': 'Referral code', 'Screenshot or save this card and send it to the host. You can also press and hold the picture.': 'I-screenshot o i-save ang card at ipadala sa host. Puwede ring pindutin nang matagal ang larawan.' });
Object.assign(TL, {
    'Rules before you join': 'Basahin bago sumali',
    'Keep this page open until the raffle ends. Do not switch apps or lock your screen.': 'Manatili sa page na ito hanggang matapos ang raffle. Huwag lumipat ng app o i-lock ang screen.',
    'Only players who are online can be drawn.': 'Ang mga online lang ang mabubunot.',
    'If your name comes out, press SPIN YOUR PRIZE.': 'Kapag lumabas ang pangalan mo, pindutin ang I-SPIN ANG PREMYO MO.',
    'Each player can win only once.': 'Isang beses lang puwedeng manalo ang bawat isa.',
    'You can win again in a later round, but only once per round.': 'Puwede kang manalo ulit sa susunod na round, pero isang beses lang bawat round.',
    'Winners per round': 'Mananalo bawat round', 'Round': 'Round', 'Online': 'Online', 'Total': 'Kabuuan',
    'You already won.': 'Nanalo ka na.', 'You won this round. Stay online for the next round.': 'Nanalo ka na sa round na ito. Manatiling online para sa susunod.',
    'You have already won. Thank you!': 'Nanalo ka na. Salamat!',
    'No online players right now.': 'Walang online na player ngayon.', 'No players left for this round.': 'Wala nang puwedeng bunutin sa round na ito.'
});
const T = (s) => (LANG === 'tl' && TL[s]) || s;
const $ = (s) => document.querySelector(s);
const esc = (v) => String(v).replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`);
const peso = (n) => '₱' + Number(n).toLocaleString('en-PH');
let audio = null, muted = true;
// on-screen notice: success, error, info, or loading (stays until removed)
function notify(text, kind = 'info') {
    let box = $('#toasts');
    if (!box) { document.body.insertAdjacentHTML('beforeend', '<div id="toasts" aria-live="polite"></div>'); box = $('#toasts'); }
    [...box.children].filter((x) => x.dataset.text === text).forEach((x) => x.remove()); // no stacked repeats
    const [icon, title] = { success: ['✓', 'Success'], error: ['!', 'Not completed'], info: ['i', 'Notice'], loading: ['', 'Please wait'] }[kind];
    const el = document.createElement('div');
    el.className = `toast ${kind}`; el.dataset.text = text; el.setAttribute('role', kind === 'error' ? 'alert' : 'status');
    el.innerHTML = `<i aria-hidden="true">${icon}</i><div><b>${esc(T(title))}</b>${esc(T(text))}</div>`;
    el.onclick = () => el.remove(); box.append(el);
    if (kind !== 'loading') setTimeout(() => el.remove(), kind === 'error' ? 7000 : 4500);
    return el;
}
Object.assign(TL, { 'Success': 'Tagumpay', 'Not completed': 'Hindi natuloy', 'Notice': 'Paalala', 'Please wait': 'Sandali lang' });
const THEMES = {
    newyear: { icon: '🎆', back: '#45208a', base: '#07061a', slices: ['#7b2ff7', '#e0186c', '#1173d4', '#0b9b78'] },
    christmas: { icon: '🎄', back: '#8a1f2b', base: '#06170f', slices: ['#c1121f', '#0b7a3b', '#9d0208', '#146356'] },
    fiesta: { icon: '🎉', back: '#a3470f', base: '#1a0a05', slices: ['#e85d04', '#d00070', '#0077b6', '#2b9348'] }
};
let theme = 'newyear';
function setTheme(name) {
    if (!THEMES[name]) return;
    theme = name;
    document.body.style.background = `radial-gradient(ellipse at 50% -10%,${THEMES[name].back},transparent 60%),${THEMES[name].base} fixed`;
}
function tone(freq, len, delay = 0) {
    if (muted || !audio) return;
    const o = audio.createOscillator(), v = audio.createGain(), t = audio.currentTime + delay;
    o.type = 'triangle'; o.frequency.value = freq; v.gain.setValueAtTime(.15, t); v.gain.exponentialRampToValueAtTime(.001, t + len);
    o.connect(v).connect(audio.destination); o.start(t); o.stop(t + len);
}
function confetti() {
    if (matchMedia('(prefers-reduced-motion: reduce)').matches) return;
    const c = document.createElement('canvas'), g = c.getContext('2d'); c.id = 'fx'; document.body.append(c);
    c.width = innerWidth; c.height = innerHeight;
    const bits = Array.from({ length: 220 }, (_, i) => ({ x: c.width / 2, y: c.height * .55, vx: (Math.random() - .5) * 18, vy: -Math.random() * 19 - 3, color: ['#ffd24a', '#2ef2ff', '#ff2e97', '#7dff6a'][i % 4] }));
    let n = 0;
    (function f() {
        g.clearRect(0, 0, c.width, c.height);
        bits.forEach((b, i) => { b.vy += .35; b.vx *= .985; b.x += b.vx; b.y += Math.min(b.vy, 6); g.fillStyle = b.color; g.fillRect(b.x, b.y, 8, 4 + 6 * Math.abs(Math.sin(n / 6 + i))); });
        if (++n < 240) requestAnimationFrame(f); else c.remove();
    })();
}
function announce(name, prize, pick) {
    $('#pop')?.remove();
    document.body.insertAdjacentHTML('beforeend', `<div id="pop" role="alert"><div><small>${T(pick ? '🎯 NEXT SPINNER' : '🏆 WINNER!')}</small>${esc(name)}<br>${pick ? '' : peso(prize)}<small>${T('tap to close')}</small></div></div>`);
    const p = $('#pop'); p.onclick = () => p.remove(); setTimeout(() => p.remove(), 9000);
    [523, 659, 784, 1047, 1319].forEach((f, i) => tone(f, .45, i * .12)); confetti();
}
const line = (w) => w.pick ? `🎯 ${w.name} ${T('spins next!')}` : `🎉 ${w.name} — ${peso(w.prize)}!`;
function Wheel(canvas, result) {
    const g = canvas.getContext('2d'), R = 440, Q = 2; canvas.width = canvas.height = R * 2 * Q; g.scale(Q, Q); // Q: sharp when zoomed
    const still = matchMedia('(prefers-reduced-motion: reduce)').matches;
    canvas.parentElement.style.overflow = 'hidden'; canvas.style.transformOrigin = '50% 7%'; // zoom around the pointer
    const zoom = (z, tilt = 0) => { focus = z > 1.6; if (z <= 1) spot = 0; canvas.style.transform = z > 1 && !still ? `${tilt ? `perspective(900px) rotateX(${tilt.toFixed(2)}deg) ` : ''}scale(${z.toFixed(3)})` : ''; };
    let seen = null, rot = 0, spinning = false, first = true, names = [], last = -1, flap = 0, hold = 0, won = null, focus = false, spot = 0;
    document.body.insertAdjacentHTML('beforeend', '<button id="snd" type="button"></button>');
    // stage view: only the wheel and the essentials. Automatic while spinning; this button keeps it on.
    document.body.insertAdjacentHTML('beforeend', '<button id="view" type="button"></button>');
    // corner arrows: outward = enter the full stage view, inward = leave it
    const viewLabel = () => { const on = document.body.classList.contains?.('pinned'); $('#view').innerHTML = `<svg viewBox="0 0 24 24" aria-hidden="true"><path d="${on ? 'M9 4v5H4M20 9h-5V4M15 20v-5h5M4 15h5v5' : 'M4 9V4h5M15 4h5v5M20 15v5h-5M9 20H4v-5'}"/></svg>${on ? 'Exit' : 'Stage'}`; };
    viewLabel();
    $('#view').onclick = () => { document.body.classList.toggle('pinned'); document.body.classList.remove('playing'); viewLabel(); };
    let leave = 0;
    const soundLabel = () => { $('#snd').textContent = (muted ? '🔇 ' : '🔊 ') + T('Sound'); };
    soundLabel();
    $('#snd').onclick = () => { muted = !muted; audio = audio || new (window.AudioContext || window.webkitAudioContext)(); audio.resume(); soundLabel(); tone(880, .15); };
    const circle = (r, fill) => { g.beginPath(); g.arc(0, 0, r, 0, 7); g.fillStyle = fill; g.fill(); };
    const face = document.createElement('canvas'); face.width = face.height = R * 2 * Q;
    let faceKey = '';
    function drawFace(n, a) {
        const key = theme + JSON.stringify(names.map((x) => x.name)) + document.fonts.status;
        if (key === faceKey) return;
        faceKey = key;
        const f = face.getContext('2d'); f.setTransform(Q, 0, 0, Q, 0, 0); f.clearRect(0, 0, R * 2, R * 2); f.save(); f.translate(R, R);
        const size = Math.max(10, Math.min(30, Math.floor(1700 / n)));
        for (let i = 0; i < n; i++) {
            f.beginPath(); f.moveTo(0, 0); f.arc(0, 0, 396, i * a, (i + 1) * a);
            f.fillStyle = THEMES[theme].slices[i === n - 1 && n % 4 === 1 ? 1 : i % 4]; f.fill();
            f.lineWidth = n > 80 ? 1 : 3; f.strokeStyle = '#ffd24a99'; f.stroke();
            const who = names[i];
            if (who && n <= 240) { f.save(); f.rotate((i + .5) * a); f.fillStyle = '#fff'; f.textAlign = 'right'; f.textBaseline = 'middle'; f.font = `700 ${size}px Rajdhani,system-ui`; f.fillText(who.name.slice(0, 16), 385, 0); f.restore(); }
        }
        f.restore();
    }
    function paint() {
        const n = names.length || 8, a = 2 * Math.PI / n, now = performance.now();
        g.clearRect(0, 0, R * 2, R * 2); g.save(); g.translate(R, R);
        circle(436, '#ffb400'); circle(424, '#170f3d');
        for (let i = 0; i < 32; i++) { // marquee lights
            const on = (i + Math.floor(now / (spinning ? 90 : 450))) % 2, t = i * Math.PI / 16;
            g.beginPath(); g.arc(412 * Math.cos(t), 412 * Math.sin(t), 7, 0, 7); g.shadowColor = '#ffe98a'; g.shadowBlur = on && !focus ? 22 : 0; g.fillStyle = on ? '#fff6c2' : '#6b5520'; g.fill(); g.shadowBlur = 0;
        }
        g.rotate(rot); drawFace(n, a); g.drawImage(face, -R, -R, R * 2, R * 2);
        const shine = g.createRadialGradient(0, 0, 60, 0, 0, 396); shine.addColorStop(0, '#ffffff44'); shine.addColorStop(.6, '#0000'); shine.addColorStop(1, '#0007'); circle(396, shine);
        g.rotate(-rot); g.shadowColor = '#ffb400'; g.shadowBlur = 30; circle(78, '#ffd24a'); g.shadowBlur = 0; circle(62, '#170f3d');
        g.fillStyle = '#ffd24a'; g.font = '900 30px Orbitron,sans-serif'; g.textAlign = 'center'; g.textBaseline = 'middle'; g.fillText(new Date().getMonth() === 11 ? String(new Date().getFullYear() + 1) : String(new Date().getFullYear()), 0, 2);
        g.translate(0, -422); g.rotate(-flap); g.beginPath(); g.moveTo(-28, -16); g.lineTo(28, -16); g.lineTo(0, 62); g.closePath(); g.fillStyle = '#fff'; g.shadowColor = '#ff2e97'; g.shadowBlur = 24; g.fill();
        g.restore();
        if (spot > 0 && !still) { // spotlight: dim everything away from the pointer
            const d = g.createRadialGradient(R, 70, 110, R, 70, 560); d.addColorStop(0, '#03020c00'); d.addColorStop(1, `rgba(3,2,12,${(.88 * spot).toFixed(3)})`);
            g.fillStyle = d; g.fillRect(0, 0, R * 2, R * 2);
        }
        if (focus && names.length > 1) { g.save(); g.translate(R, R); duel(n, a); g.restore(); }
    }
    // zoomed in: show who is on each side of the dividing line next to the pointer
    function duel(n, a) {
        const at = ((1.5 * Math.PI - rot) % (2 * Math.PI) + 2 * Math.PI) % (2 * Math.PI), line = Math.round(at / a);
        const under = Math.floor(at / a) % n;
        g.textAlign = 'center'; g.textBaseline = 'middle';
        [[(line - 1 + n) % n, -92], [line % n, 92]].forEach(([i, x]) => {
            const on = i === under;
            g.fillStyle = on ? '#ffd24a' : '#0c0a26dd'; g.beginPath();
            if (g.roundRect) g.roundRect(x - 82, -292, 164, 54, 14); else g.rect(x - 82, -292, 164, 54);
            g.fill();
            g.fillStyle = on ? '#2a1500' : '#fff'; g.font = '700 30px Rajdhani,system-ui'; g.fillText(names[i].name.slice(0, 20), x, -264, 150);
        });
    }
    setInterval(() => { if (!spinning) paint(); }, 450);
    // turn or flick the wheel by hand before spinning; the winner is still drawn by the server
    let grab = null, vel = 0, moved = 0, launched = 0, raf = 0, prev = 0; // vel: radians per second
    const PUSH = 9, clamp = (v) => Math.max(-30, Math.min(30, v));
    const angleAt = (e) => { const b = canvas.getBoundingClientRect(); return Math.atan2(e.clientY - b.top - b.height / 2, e.clientX - b.left - b.width / 2); };
    function pegs() {
        const peg = Math.floor((rot + Math.PI / 2) / (2 * Math.PI / (names.length || 8)));
        if (peg !== last) { last = peg; flap = .35; tone(1200, .04); }
    }
    const halt = () => { cancelAnimationFrame(raf); raf = 0; vel = 0; launched = 0; flap = 0; };
    // free spin with friction; after SPIN is pressed it keeps going (and speeds up) until the server's draw arrives
    function coast(t) {
        const dt = Math.min(.05, Math.max(0, t - prev) / 1000); prev = t;
        if (launched && t - launched > 8000) launched = 0; // no answer: let it slow down
        if (launched) { if (vel < PUSH) vel += (PUSH - vel) * Math.min(1, dt * 6); }
        else vel *= Math.exp(-.9 * dt);
        if (!launched && Math.abs(vel) < .08) { halt(); return paint(); }
        rot += vel * dt; pegs(); flap *= .85; paint();
        raf = requestAnimationFrame(coast);
    }
    const run = () => { if (!raf) { prev = performance.now(); raf = requestAnimationFrame(coast); } };
    canvas.style.touchAction = 'none'; canvas.style.cursor = 'grab'; // a swipe on the wheel turns it instead of scrolling the page
    canvas.onpointerdown = (e) => { if (spinning || launched) return; halt(); grab = angleAt(e); moved = performance.now(); canvas.setPointerCapture(e.pointerId); canvas.style.cursor = 'grabbing'; };
    canvas.onpointermove = (e) => {
        if (grab === null || spinning) return;
        const now = angleAt(e), step = Math.atan2(Math.sin(now - grab), Math.cos(now - grab)), t = performance.now();
        vel = clamp(vel * .3 + step / Math.max(.008, (t - moved) / 1000) * .7);
        grab = now; moved = t; rot += step; pegs(); paint();
    };
    canvas.onpointerup = canvas.onpointercancel = () => {
        if (grab === null) return;
        grab = null; canvas.style.cursor = 'grab';
        if (performance.now() - moved > 100) vel = 0; // held still before letting go
        if (vel) run();
    };
    function update(s) {
        const id = s.spin ? s.spin.id : '';
        if (spinning) return;
        if (s.game) setTheme(s.game.theme);
        if (first || id === seen || !id) { if (id && Date.now() < hold) return; first = false; seen = id; if (!id) { won = null; result.textContent = ''; } names = s.face || s.names; paint(); return; } // hold: manatili sa nanalo ang pointer
        // carry the hand's speed into the spin; a screen that was not moving starts where the presser's wheel was
        const held = launched || grab !== null || vel !== 0, v0 = vel;
        halt(); grab = null; canvas.style.cursor = 'grab';
        if (!held && s.spin.from !== undefined) rot = s.spin.from;
        seen = id; spinning = true; result.textContent = T('Spinning…'); won = null; $('#pop')?.remove();
        clearTimeout(leave); document.body.classList.add('playing'); window.scrollTo?.(0, 0);
        const { secs = 7, style = 'classic', countdown, creep = 0 } = s.spin;
        // slow finish: the pointer ends close to a dividing line, either just after crossing it or just before (short)
        const off = creep ? (s.spin.short ? -1 : 1) * (.36 + ((s.spin.off || 0) + .35) / .7 * .08) : s.spin.off || 0;
        names = s.spin.wheel;
        const i = names.findIndex((x) => x.id === s.spin.winnerId), a = 2 * Math.PI / (names.length || 8);
        // start where the person who pressed SPIN left the wheel (or where this screen has it)
        const turn = 2 * Math.PI, start = (rot % turn + turn) % turn;
        const end = turn * (s.spin.turns || Math.round(secs * .9)) + ((1.5 * Math.PI - (i + .5 + off) * a - start) % turn + turn) % turn;
        const out = (k, p) => 1 - Math.pow(1 - k, p);
        const path = {
            classic: (k) => end * out(k, s.spin.ease || 4),
            crawl: (k) => end * out(k, 6),
            fakeout: (k) => k < .8 ? (end - a) * out(k / .8, 4) : k < .9 ? end - a : end - a + a * out((k - .9) / .1, 3),
            bounce: (k) => k < .85 ? (end + .8 * a) * out(k / .85, 4) : end + .8 * a - .8 * a * (1 - Math.cos(Math.PI * (k - .85) / .15)) / 2
        }[style];
        // suspense: one unbroken motion. Fast part slows to v1, then slow motion loses speed evenly (like real friction) until it rests.
        const total = secs + creep, slow = creep + 2, fast = total - slow;
        const dist = Math.min(Math.max(.6, 2.5 * a), 2.5, .25 * end * slow / fast), v1 = 2 * dist / slow, pow = 2.5;
        const extra = (end - dist - v1 * fast) * (pow + 1) / fast; // starting speed above v1
        const motion = (t) => {
            if (t < fast) return v1 * t + extra * fast / (pow + 1) * (1 - Math.pow(1 - t / fast, pow + 1));
            const left = 1 - Math.min(1, (t - fast) / slow);
            return end - dist * left * left;
        };
        // first moments: bend the path so it begins at the wheel's current speed, then pulls smoothly into the spin
        const travel = (t) => creep ? motion(t) : path(Math.min(1, t / total));
        const jump = v0 - travel(.001) / .001, RAMP = 1.2;
        const blend = (t) => t < RAMP ? jump * t * Math.pow(1 - t / RAMP, 3) : 0;
        const smooth = (x) => { const u = Math.min(1, Math.max(0, x)); return u * u * (3 - 2 * u); };
        const close = names.length > 40 ? 3 : 2.4; // many players = thinner slices = closer zoom
        // camera styles: picked from the spin id, so host and players see the same one
        const CAMS = ['cinematic', 'heartbeat', 'tilt3d', 'stages', 'spotlight'];
        const cam = CAMS[[...String(id)].reduce((h, ch) => (h * 31 + ch.charCodeAt(0)) >>> 0, 7) % CAMS.length];
        function camera(t) {
            const from = fast - 1.5, span = total - from;
            const u = smooth((t - from) / (1.5 + slow * .4)), v = Math.min(1, Math.max(0, (t - from) / span));
            const to = (amount) => 1 + (close - 1) * amount;
            if (cam === 'heartbeat') { punch += (flap - punch) * .3; return zoom(to(u) * (1 + punch * .2 * u)); } // small punch on every peg, slower as the wheel slows
            if (cam === 'tilt3d') return zoom(to(u), 16 * u);
            if (cam === 'stages') return zoom(to(.45 * smooth(v * 3) + .3 * smooth(v * 3 - 1) + .25 * smooth(v * 3 - 1.8))); // far, near, extreme close
            if (cam === 'spotlight') { spot = u; return zoom(to(.8 * u)); }
            zoom(to(.85 * u + .15 * v)); // cinematic: push in, then keep creeping closer until it rests
        }
        let t0 = 0, beat = 0, punch = 0;
        function frame(t) {
            const passed = Math.max(0, t - t0) / 1000;
            const k = Math.min(1, passed / total), c = Math.min(1, Math.max(0, (passed - fast) / slow));
            const crawling = !!creep && c > 0 && k < 1;
            rot = start + travel(passed) + blend(passed);
            const tense = k < 1 && (creep ? passed > fast - 1.5 : k > .6);
            // zoom follows the same clock as the wheel, so it never pauses the spin
            if (creep) camera(passed); else zoom(tense ? 1.04 : 1);
            canvas.style.filter = tense ? 'drop-shadow(0 0 22px #ff2e97)' : '';
            if (tense && t > beat) { beat = t + (crawling ? 750 - 350 * c : 900 - 500 * Math.max(0, k - .6) / .4); tone(70, .18); tone(55, .2, .16); navigator.vibrate?.(40); }
            const peg = Math.floor((rot + Math.PI / 2) / a);
            if (peg !== last) { last = peg; flap = .35; tone(1200, .04); }
            flap *= .85; paint();
            if (k < 1) return requestAnimationFrame(frame);
            canvas.style.filter = ''; canvas.style.transition = ''; // smooth zoom-out again
            if (creep) setTimeout(() => { if (!spinning) zoom(1); }, 1800); else zoom(1); // stay close on the line for a moment
            spinning = false; flap = 0; hold = Date.now() + (s.spin.pick && s.game?.mode === 'two' ? 3000 : 12000); // show the prize wheel soon after a name paint();
            leave = setTimeout(() => document.body.classList.remove('playing'), 9000);
            won = s.spin; result.textContent = line(won); announce(won.name, won.prize, won.pick);
        }
        zoom(1);
        canvas.style.transition = 'none'; // zoom is set every frame; a CSS transition would make it lag
        const go = () => { t0 = performance.now(); frame(t0); };
        if (!countdown || held) return go(); // already moving: no countdown, straight into the spin
        rot = start; paint();
        let n = 3;
        (function count() {
            $('#pop')?.remove();
            if (!n) return go();
            document.body.insertAdjacentHTML('beforeend', `<div id="pop"><div><small>${s.spin.pick ? '🎯' : '🎁'}</small>${n}</div></div>`);
            tone(440, .25); n--; setTimeout(count, 1000);
        })();
    }
    update.busy = () => spinning;
    update.angle = () => rot;
    update.launch = () => { if (spinning) return; grab = null; launched = performance.now(); run(); }; // SPIN pressed: move at once
    update.stop = () => { launched = 0; };
    update.reset = () => { first = true; hold = 0; won = null; document.body.classList.remove('playing'); result.textContent = ''; zoom(1); $('#pop')?.remove(); };
    update.refresh = () => { soundLabel(); if (spinning) result.textContent = T('Spinning…'); else if (won) result.textContent = line(won); };
    return update;
}
