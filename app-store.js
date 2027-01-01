'use strict';
// Public app store: <RELAY>/apps
// Listahan ng naka-upload na APK (App Updates) na may gabay sa pag-install.
// Itago ang pribadong app: env APP_STORE_HIDE="id1,id2" (gumagana pa rin ang share link nito).

const esc = (t) => String(t == null ? '' : t).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const size = (n) => (n >= 1048576 ? (n / 1048576).toFixed(1) + ' MB' : Math.max(1, Math.round(n / 1024)) + ' KB');
const date = (t) => { const d = new Date(Number(t) || t); return isNaN(d) ? '' : d.toLocaleDateString('en-PH', { dateStyle: 'medium', timeZone: 'Asia/Manila' }); };
const hue = (s) => [...s].reduce((a, c) => (a * 31 + c.charCodeAt(0)) % 360, 7);

const GUIDE = [
    ['5', 'Android 5–7', ['Buksan ang Settings › Security.', 'I-on ang "Unknown sources".', 'Buksan ang na-download na APK at pindutin ang Install.', 'Pagkatapos, i-off ulit ang "Unknown sources".']],
    ['8', 'Android 8–12', ['Buksan ang na-download na APK.', 'Kapag hinarang, pindutin ang Settings at i-on ang "Allow from this source" para sa browser na ginamit mo.', 'Bumalik at pindutin ang Install.', 'Pagkatapos, i-off ulit ang "Allow from this source".']],
    ['13', 'Android 13–14', ['Sundin ang mga hakbang ng Android 8–12.', 'Kung may feature ang app na humihingi ng Accessibility o Notification access at naka-gray ito: Settings › Apps › piliin ang app › ⋮ › "Allow restricted settings".', 'Gawin lang ito kung kailangan talaga ng feature na ginagamit mo.', 'Samsung (Android 14): kung hinarang ng Auto Blocker, Settings › Security and privacy › Auto Blocker, i-off sandali, i-install, tapos i-on ulit.']],
    ['15', 'Android 15 pataas', ['Sundin ang mga hakbang ng Android 8–12.', 'Samsung: kung hinarang ng Auto Blocker, pumunta sa Settings › Security and privacy › Auto Blocker, i-off sandali, i-install, tapos i-on ulit.', 'Kung sinabing "unverified developer": kailangan ang advanced flow ng Android (sa Developer options), may restart at 24 oras na paghihintay. Huwag itong gawin dahil lang inutusan ka ng tumawag o nag-chat na hindi mo kilala.']]
];

const HELP = [
    ['"App not installed"', 'Tingnan kung may sapat na storage at i-download ulit ang APK. Kung may lumang bersyon na galing sa ibang source, magtanong muna sa amin bago mag-uninstall dahil mabubura ang data.'],
    ['"There was a problem parsing the package"', 'Maaaring hindi buo ang download o luma ang Android ng phone. I-download ulit ang file.'],
    ['Hindi mabuksan ang na-download na file', 'Buksan ang Files o Downloads app at doon pindutin ang APK.']
];

function page(apps) {
    const main = apps.find((a) => a.id === 'omniposnative') || apps[0];
    const hero = main ? `<section class="hero"><p>Tampok na app</p><h2>${esc(main.label)}</h2><p>Bersyon ${esc(main.versionName)} · ${size(main.size)}</p><a class="get" href="/relay/get/${encodeURIComponent(main.id)}/download">I-download</a></section>` : '';
    const fresh = (t) => Date.now() - (Number(t) || Date.parse(t)) < 14 * 864e5;
    const cards = apps.map((a) => `<article class="app" data-name="${esc(a.label.toLowerCase())}">
<div class="row"><div class="ic" style="--h:${hue(a.id)}">${esc(a.label.charAt(0).toUpperCase())}</div>
<div class="info"><h3>${esc(a.label)}${fresh(a.uploadedAt) ? ' <span class="new">Bago</span>' : ''}</h3><p>Bersyon ${esc(a.versionName)} · ${size(a.size)}</p></div>
<a class="get" href="/relay/get/${encodeURIComponent(a.id)}/download">I-download</a></div>
<details><summary>Tungkol sa app</summary>
<p class="notes">${esc(a.notes || 'Walang release notes.')}</p>
<p>In-update: ${esc(date(a.uploadedAt))}${a.downloads ? ` · ${a.downloads} download` : ''}</p>
<p>SHA-256 (pang-check ng file):<br><code>${esc(a.sha256)}</code></p>
<button type="button" class="mini" data-copy="${esc(a.sha256)}">Kopyahin ang SHA-256</button> <button type="button" class="mini" data-share="/relay/get/${encodeURIComponent(a.id)}">I-share ang link</button></details></article>`).join('');
    const tabs = GUIDE.map(([k, t]) => `<button type="button" role="tab" data-k="${k}">${t}</button>`).join('');
    const panels = GUIDE.map(([k, t, s]) => `<section data-p="${k}"><h3>${t}</h3><ol>${s.map((x) => `<li>${esc(x)}</li>`).join('')}</ol></section>`).join('');
    return `<!doctype html><html lang="fil"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>App Store — Mga app namin</title>
<style>
:root{color-scheme:light dark;--bg:#f6f8f7;--card:#fff;--ink:#14211c;--mute:#586861;--line:#dde5e1;--go:#08704f;--on:#fff;--warn:#fff3d6}
@media(prefers-color-scheme:dark){:root{--bg:#0e1513;--card:#17211e;--ink:#e8f1ed;--mute:#9bada5;--line:#2a3833;--go:#48d3a0;--on:#062317;--warn:#352b10}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:16px/1.55 system-ui,Roboto,sans-serif}
main{max-width:720px;margin:auto;padding:20px 16px 48px}h1{font-size:2rem;line-height:1.15;margin:8px 0}h2{margin:36px 0 10px}h3{margin:0;font-size:1.02rem}p{color:var(--mute);margin:6px 0}
a{color:var(--go)}input{width:100%;padding:13px 18px;margin:12px 0;border:1px solid var(--line);border-radius:99px;background:var(--card);color:var(--ink);font:inherit}
.app{padding:14px 0;border-bottom:1px solid var(--line)}.row{display:flex;gap:12px;align-items:center}.info{flex:1;min-width:0}.info p{margin:0;font-size:.85rem}
.ic{width:58px;height:58px;flex:none;border-radius:15px;display:grid;place-items:center;font-size:1.6rem;font-weight:700;color:#fff;background:hsl(var(--h) 55% 36%)}
.get{background:var(--go);color:var(--on);padding:9px 16px;border-radius:99px;font-weight:600;text-decoration:none}
details{font-size:.85rem;margin-top:8px}summary{cursor:pointer;color:var(--go)}.notes{white-space:pre-wrap}code{word-break:break-all}
.tabs{display:flex;flex-wrap:wrap;gap:8px}.tabs button{font:inherit;padding:8px 14px;border-radius:99px;border:1px solid var(--line);background:var(--card);color:var(--ink);cursor:pointer}
.tabs button[aria-selected=true]{background:var(--go);color:var(--on);border-color:var(--go)}
.box{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:16px;margin-top:12px}.warn{background:var(--warn)}.warn p{color:var(--ink)}li{margin:8px 0}
.js section[data-p]{display:none}.js section[data-p].on{display:block}:focus-visible{outline:3px solid var(--go);outline-offset:2px}
.hero{background:linear-gradient(135deg,#0b3d30,#08704f);color:#fff;border-radius:20px;padding:22px;margin-top:14px}.hero h2{margin:2px 0;font-size:1.7rem}.hero p{color:#d5efe5}.hero .get{display:inline-block;margin-top:10px;background:#fff;color:#08704f}
.new{font-size:.7rem;padding:2px 8px;border-radius:99px;background:var(--warn)}.mini{font:inherit;padding:8px 12px;border-radius:99px;border:1px solid var(--line);background:var(--card);color:var(--ink);cursor:pointer}
[data-p] li{cursor:pointer}[data-p] li.done{text-decoration:line-through;color:var(--mute)}
</style></head><body><main>
<h1>Mga app namin</h1><p><a href="/">‹ Homepage</a></p>
<p>Direktang download mula sa amin. <a href="#gabay">Paano mag-install?</a></p>
${hero}
<input id="q" type="search" placeholder="Maghanap ng app" aria-label="Maghanap ng app">
<div id="list">${cards || '<p>Wala pang app na puwedeng i-download.</p>'}</div>
<p id="none" hidden>Walang app na tumugma. Subukan ang ibang pangalan.</p>
<h2 id="gabay">Paano mag-install</h2>
<p>Piliin ang Android version mo (Settings › About phone).</p>
<div class="tabs" role="tablist">${tabs}</div><div class="box">${panels}</div>
<p id="prog" aria-live="polite"></p>
<div class="box warn"><h3>Kapag hinarang ng Play Protect</h3>
<ol><li>Pindutin ang "More details", tapos "Install anyway" kung mayroon.</li>
<li>Kung wala: Play Store › profile icon › Play Protect › gear icon › i-off sandali ang "Scan apps with Play Protect".</li>
<li>I-install ang app, tapos <b>i-on ulit agad</b> ang Play Protect.</li></ol>
<p>Gawin lang ito para sa APK na galing mismo sa page na ito. Kung nagdududa ka, huwag ituloy at magtanong muna sa amin.</p></div>
<div class="box"><h3>Sa mga susunod na update</h3><p>I-install lang sa ibabaw ng lumang app. Huwag i-uninstall para hindi mabura ang data. Karaniwang mas kaunti na ang tanong, pero puwede pa ring mag-scan ang Play Protect.</p></div>
<h2>May problema sa install?</h2>${HELP.map(([q, a]) => `<details class="box"><summary>${esc(q)}</summary><p>${esc(a)}</p></details>`).join('')}
</main><script>
document.documentElement.classList.add('js');
var B=[].slice.call(document.querySelectorAll('[data-k]'));
function show(k){B.forEach(function(b){b.setAttribute('aria-selected',b.dataset.k===k)});document.querySelectorAll('[data-p]').forEach(function(p){p.classList.toggle('on',p.dataset.p===k)});count()}
function count(){var p=document.querySelector('[data-p].on');document.getElementById('prog').textContent=p.querySelectorAll('li.done').length+' sa '+p.querySelectorAll('li').length+' hakbang ang tapos. Pindutin ang hakbang para markahan.'}
B.forEach(function(b){b.onclick=function(){show(b.dataset.k)}});show('8');
function pick(v){if(v)show(v>=15?'15':v>=13?'13':v>=8?'8':'5')}
var ua=navigator.userAgentData;
if(ua&&ua.platform==='Android'&&ua.getHighEntropyValues)ua.getHighEntropyValues(['platformVersion']).then(function(h){pick(parseInt(h.platformVersion,10))}).catch(function(){});
document.getElementById('q').oninput=function(){var q=this.value.toLowerCase();document.querySelectorAll('.app').forEach(function(a){a.hidden=a.dataset.name.indexOf(q)<0});document.getElementById('none').hidden=!document.querySelector('.app')||!!document.querySelector('.app:not([hidden])')};
document.querySelectorAll('[data-p] li').forEach(function(li){li.tabIndex=0;li.onclick=function(){li.classList.toggle('done');count()};li.onkeydown=function(e){if(e.key==='Enter'){li.click()}}});
function copy(b,t){var old=b.textContent;function say(m){b.textContent=m;setTimeout(function(){b.textContent=old},1800)}
if(navigator.clipboard)navigator.clipboard.writeText(t).then(function(){say('Nakopya')},function(){say('Hindi nakopya')});else say('Hindi nakopya')}
document.querySelectorAll('[data-copy]').forEach(function(b){b.onclick=function(){copy(b,b.dataset.copy)}});
document.querySelectorAll('[data-share]').forEach(function(b){b.onclick=function(){var u=location.origin+b.dataset.share;if(navigator.share)navigator.share({url:u}).catch(function(){});else copy(b,u)}});
</script></body></html>`;
}

function register(app, d) {
    app.get('/apps', d.rateLimit('public-app-store', 240, 60 * 60 * 1000), async (req, res) => {
        try {
            const [defs, meta, locks, dls] = await Promise.all([d.loadAppDefs(), d.loadAppUpdateMeta(), d.loadAppDownloadLocks(), d.loadAppDownloads().catch(() => ({}))]);
            const hide = new Set(String(process.env.APP_STORE_HIDE || '').split(',').map((s) => s.trim().toLowerCase()).filter(Boolean));
            const apps = Object.keys(defs)
                .filter((id) => meta[id] && !hide.has(id) && d.isAllowed(id, defs[id], locks))
                .map((id) => ({ ...meta[id], id, label: String(defs[id].label || id), downloads: (dls[id] && dls[id].total) || 0 }))
                .sort((a, b) => a.label.localeCompare(b.label));
            res.set('Cache-Control', 'no-store').type('html').send(page(apps));
        } catch (err) {
            console.error('app store page error:', err && err.message);
            res.status(500).type('text/plain').send('Hindi mabuksan ang page ngayon. Subukan ulit.');
        }
    });
}

module.exports = { register, page };
