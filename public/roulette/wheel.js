// Shared theme + canvas wheel
document.head.insertAdjacentHTML('beforeend', `<style>
*{box-sizing:border-box}body{margin:0;font:16px system-ui,sans-serif;color:#f6f1e4;background:radial-gradient(circle at 50% 0,#33205c,#0c0a1a 65%) fixed #0c0a1a;padding:16px}
main{max-width:980px;margin:auto;display:grid;gap:16px;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));align-items:start}
h1{text-align:center;color:#f5c542;margin:8px 0 16px;letter-spacing:.04em}h3{margin:0 0 10px}
section{background:#ffffff0d;border:1px solid #f5c54233;border-radius:16px;padding:16px;overflow:auto}
input,textarea{width:100%;margin:4px 0;padding:12px;border-radius:10px;border:1px solid #ffffff30;background:#0006;color:inherit;font:inherit}
input[type=checkbox]{width:auto}button{padding:12px 16px;margin:4px 4px 4px 0;border:0;border-radius:10px;background:#f5c542;color:#1b1230;font:700 15px system-ui;cursor:pointer}
button:disabled{opacity:.4}.big{width:100%;font-size:22px}table{width:100%;border-collapse:collapse;font-size:14px}td{padding:6px;border-bottom:1px solid #ffffff1a}
.wrap{position:relative;max-width:440px;margin:auto}.wrap:after{content:"▼";position:absolute;top:-8px;left:50%;transform:translateX(-50%);color:#fff;font-size:30px;text-shadow:0 2px 6px #000}
canvas{width:100%;display:block}#res{text-align:center;font-size:20px;min-height:1.5em;color:#f5c542;font-weight:700}[hidden]{display:none!important}
</style>`);
const $ = (s) => document.querySelector(s);
const esc = (v) => String(v).replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`);
const peso = (n) => '₱' + Number(n).toLocaleString('en-PH');
function Wheel(canvas, result) {
    const g = canvas.getContext('2d'); canvas.width = canvas.height = 880;
    let seen = null, rot = 0, spinning = false, first = true;
    function paint(names) {
        const n = Math.max(names.length, 1), a = 2 * Math.PI / n;
        g.clearRect(0, 0, 880, 880); g.save(); g.translate(440, 440); g.rotate(rot);
        for (let i = 0; i < n; i++) {
            g.beginPath(); g.moveTo(0, 0); g.arc(0, 0, 425, i * a, (i + 1) * a);
            g.fillStyle = ['#7b2ff7', '#c81d5e', '#1466c2', '#0f8a6d'][i === n - 1 && n % 4 === 1 ? 1 : i % 4]; g.fill();
            if (names[i] && n <= 80) { g.save(); g.rotate((i + .5) * a); g.fillStyle = '#fff'; g.textAlign = 'right'; g.textBaseline = 'middle'; g.font = `600 ${n > 40 ? 16 : 26}px system-ui`; g.fillText(names[i].name.slice(0, 18), 405, 0); g.restore(); }
        }
        g.beginPath(); g.arc(0, 0, 55, 0, 7); g.fillStyle = '#f5c542'; g.fill(); g.restore();
    }
    return function update(s) {
        const id = s.spin ? s.spin.id : '';
        if (spinning) return;
        if (first || id === seen || !id) { first = false; seen = id; paint(s.names); return; }
        seen = id; spinning = true; result.textContent = 'Umiikot…';
        const list = s.spin.wheel, a = 2 * Math.PI / list.length, i = list.findIndex((x) => x.id === s.spin.winnerId);
        const end = 14 * Math.PI + 1.5 * Math.PI - (i + .5) * a, t0 = performance.now();
        (function frame(t) {
            const k = Math.min(1, Math.max(0, (t - t0) / 7000));
            rot = end * (1 - Math.pow(1 - k, 4)); paint(list);
            if (k < 1) return requestAnimationFrame(frame);
            spinning = false; result.textContent = `🎉 ${s.spin.name} — ${peso(s.spin.prize)}!`;
        })(t0);
    };
}
