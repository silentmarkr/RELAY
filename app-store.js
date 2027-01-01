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

const T = (tl, en) => `<span class="tl">${tl}</span><span class="en">${en}</span>`;
const GUIDE_EN = [
    ['Open Settings › Security.', 'Turn on "Unknown sources".', 'Open the downloaded APK and tap Install.', 'Afterwards, turn "Unknown sources" off again.'],
    ['Open the downloaded APK.', 'If blocked, tap Settings and turn on "Allow from this source" for the app you used.', 'Go back and tap Install.', 'Afterwards, turn "Allow from this source" off again.'],
    ['Follow the Android 8–12 steps.', 'If a feature needs Accessibility or Notification access and it is greyed out: Settings › Apps › choose the app › ⋮ › "Allow restricted settings".', 'Do this only if you really need that feature.', 'Samsung (Android 14): if Auto Blocker blocks it, go to Settings › Security and privacy › Auto Blocker, turn it off briefly, install, then turn it back on.'],
    ['Follow the Android 8–12 steps.', 'Samsung: if Auto Blocker blocks it, go to Settings › Security and privacy › Auto Blocker, turn it off briefly, install, then turn it back on.', 'If it says "unverified developer": Android\'s advanced flow is required (in Developer options), with a restart and a 24-hour wait. Never do this just because an unknown caller or chat told you to.']
];
const HELP_EN = [
    ['"App not installed"', 'Check that you have enough storage and download the APK again. If you have an older version from another source, ask us before uninstalling, because your data will be erased.'],
    ['"There was a problem parsing the package"', 'The download may be incomplete or your Android version too old. Download the file again.'],
    ['Cannot open the downloaded file', 'Open the Files or Downloads app and tap the APK there.']
];

const HELP = [
    ['"App not installed"', 'Tingnan kung may sapat na storage at i-download ulit ang APK. Kung may lumang bersyon na galing sa ibang source, magtanong muna sa amin bago mag-uninstall dahil mabubura ang data.'],
    ['"There was a problem parsing the package"', 'Maaaring hindi buo ang download o luma ang Android ng phone. I-download ulit ang file.'],
    ['Hindi mabuksan ang na-download na file', 'Buksan ang Files o Downloads app at doon pindutin ang APK.']
];

function page(apps) {
    const main = apps.find((a) => a.id === 'omniposnative') || apps[0];
    const btns = (a) => `<div class="act" data-pkg="${esc(a.packageName)}" data-code="${Number(a.versionCode) || 0}" data-url="/relay/get/${encodeURIComponent(a.id)}/download"><a class="btn go" href="/relay/get/${encodeURIComponent(a.id)}/download">Download</a><button type="button" class="btn alt un" hidden>Uninstall</button></div>`;
    const ic = (a) => `<div class="ic" style="--h:${hue(a.id)}">${esc(a.label.charAt(0).toUpperCase())}</div>`;
    const cards = apps.map((a) => `<article class="app" data-name="${esc(a.label.toLowerCase())}"><div class="row">${ic(a)}<div><h3>${esc(a.label)}${Date.now() - (Number(a.uploadedAt) || Date.parse(a.uploadedAt)) < 14 * 864e5 ? ` <small class="new">${T('Bago', 'New')}</small>` : ''}</h3><p>Version ${esc(a.versionName)}, ${size(a.size)}</p></div></div>${btns(a)}
<details><summary>${T('Tungkol sa app', 'About this app')}</summary><p class="notes">${a.notes ? esc(a.notes) : T('Walang release notes.', 'No release notes.')}</p><p>${T('In-update noong', 'Updated')} ${esc(date(a.uploadedAt))}${a.downloads ? `, ${a.downloads} download` : ''}</p><p>SHA-256: <code>${esc(a.sha256)}</code></p><button type="button" class="btn alt" data-copy="${esc(a.sha256)}">${T('Kopyahin ang SHA-256', 'Copy SHA-256')}</button> <button type="button" class="btn alt" data-share="/relay/get/${encodeURIComponent(a.id)}">${T('I-share ang link', 'Share link')}</button></details></article>`).join('');
    const guide = GUIDE.map(([k, t, s], i) => `<details data-k="${k}"><summary>${t.replace('pataas', T('pataas', 'and up'))}</summary><ol>${s.map((x, j) => `<li>${T(esc(x), esc(GUIDE_EN[i][j]))}</li>`).join('')}</ol></details>`).join('');
    return `<!doctype html><html lang="fil"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>App Store</title><style>
:root{color-scheme:light;--bg:#f4f7fb;--surface:#fff;--ink:#0b1b34;--muted:#566884;--rule:#d3dce9;--brand:#2563d0;--tag:#ffc93c}
@media(prefers-color-scheme:dark){:root{color-scheme:dark;--bg:#08111e;--surface:#0e1c2f;--ink:#f0f5fc;--muted:#9fb1cb;--rule:#22344d;--brand:#7fb0ff}}
*{box-sizing:border-box}[hidden]{display:none!important}body{margin:0;background:var(--bg);color:var(--ink);font:16px/1.6 system-ui,Roboto,sans-serif}
.w{max-width:1000px;margin:auto;padding:0 18px}header{background:#0b1b34;color:#fff;padding:18px 0 34px}header a{color:#b9c9e2}
h1{font-size:clamp(32px,7vw,52px);line-height:1.05;letter-spacing:-.04em;margin:18px 0 10px}header p{color:#b9c9e2;margin:0 0 20px}
.feat{display:flex;flex-wrap:wrap;gap:16px;align-items:center;justify-content:space-between;border-top:1px solid #ffffff2a;padding-top:20px}
nav{position:sticky;top:0;z-index:2;background:var(--bg);border-bottom:1px solid var(--rule);padding:10px 0}
input{width:100%;font:inherit;padding:11px 14px;border-radius:8px;border:1px solid var(--rule);background:var(--surface);color:var(--ink)}
.chips{display:flex;gap:18px;margin-top:8px}.chips button{font:inherit;background:0;border:0;border-bottom:3px solid transparent;color:var(--muted);padding:4px 0}.chips button[aria-pressed=true]{color:var(--ink);border-color:var(--tag);font-weight:700}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(280px,1fr));gap:14px;padding-top:18px}
.app{background:var(--surface);border:1px solid var(--rule);border-radius:14px;padding:16px;transition:border-color .2s}.app:hover{border-color:var(--brand)}
.row{display:flex;gap:12px;align-items:center}.row h3{margin:0}.row p{margin:0;font-size:14px;color:var(--muted)}
.ic{width:56px;height:56px;flex:none;border-radius:15px;display:grid;place-items:center;font-size:24px;font-weight:800;color:#fff;background:hsl(var(--h) 60% 40%)}
.act{display:flex;gap:8px;margin:12px 0 8px}.btn{font:inherit;font-weight:750;min-height:44px;padding:9px 20px;border-radius:8px;border:0;background:var(--tag);color:#0b1b34;text-decoration:none;cursor:pointer}.alt{background:transparent;color:var(--ink);box-shadow:inset 0 0 0 1.5px var(--rule)}
details{font-size:14px;margin:6px 0}summary{cursor:pointer;color:var(--brand)}.notes{white-space:pre-wrap}code{word-break:break-all}
:focus-visible{outline:3px solid var(--brand);outline-offset:2px}h2{margin-top:36px}.new{font-size:12px;background:var(--tag);color:#0b1b34;border-radius:99px;padding:2px 8px}li{cursor:pointer}li.done{text-decoration:line-through;color:var(--muted)}header .alt{color:#fff;box-shadow:inset 0 0 0 1.5px #ffffff66}.top{display:flex;justify-content:space-between;align-items:center}#lg{display:flex;gap:6px;align-items:center;font:inherit;font-size:13px;background:0;color:#fff;border:1px solid #ffffff55;border-radius:8px;padding:6px 10px}html[lang=fil] .en,html[lang=en] .tl{display:none}footer{padding:24px 0 48px;color:var(--muted)}
</style></head><body><header><div class="w"><div class="top"><a href="/">‹ Homepage</a><button type="button" id="lg"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><circle cx="12" cy="12" r="9"/><path d="M3 12h18M12 3c3 3 3 15 0 18M12 3c-3 3-3 15 0 18"/></svg><b></b></button></div><h1>${T('Mga app namin', 'Our apps')}</h1><p id="sum">${T(`${apps.length} app, direkta mula sa amin.`, `${apps.length} apps, straight from us.`)}</p>
${main ? `<div class="feat"><div class="row">${ic(main)}<div><h3>${esc(main.label)}</h3><span>Version ${esc(main.versionName)}</span></div></div>${btns(main)}</div>` : ''}</div></header>
<nav><div class="w"><input id="q" type="search" placeholder="Maghanap ng app" aria-label="Maghanap ng app"><div class="chips" id="chips" hidden><button data-f="" aria-pressed="true">${T('Lahat', 'All')}</button><button data-f="in">Installed</button><button data-f="up">${T('May update', 'Updates')}</button></div></div></nav>
<main class="w"><div class="grid">${cards || `<p>${T('Wala pang app na puwedeng i-download.', 'No apps to download yet.')}</p>`}</div><p id="none" hidden>${T('Walang app na tumugma.', 'No matching app.')}</p>
<h2>${T('Paano mag-install', 'How to install')}</h2>${guide}<h3>Play Protect</h3><ol><li>${T('Pindutin ang "More details", tapos "Install anyway" kung mayroon.', 'Tap "More details", then "Install anyway" if shown.')}</li><li>${T('Kung wala: Play Store › profile icon › Play Protect › gear icon › i-off sandali ang "Scan apps with Play Protect".', 'If not: Play Store › profile icon › Play Protect › gear icon › turn off "Scan apps with Play Protect" briefly.')}</li><li>${T('I-install ang app, tapos i-on ulit agad ang Play Protect.', 'Install the app, then turn Play Protect back on right away.')}</li></ol><p>${T('Gawin lang ito sa APK na galing sa page na ito. Kung nagdududa ka, huwag ituloy at magtanong muna sa amin.', 'Only do this for APKs from this page. If in doubt, stop and ask us first.')}</p>
<h2>${T('May problema?', 'Having trouble?')}</h2>${HELP.map(([q, a], i) => `<details><summary>${T(esc(q), esc(HELP_EN[i][0]))}</summary><p>${T(esc(a), esc(HELP_EN[i][1]))}</p></details>`).join('')}</main><footer class="w">${T('I-install ang update sa ibabaw ng lumang app. Huwag i-uninstall para hindi mabura ang data.', 'Install updates over the old app. Do not uninstall, or your data will be erased.')}</footer>
<script>
var S=window.Store,f='',q=document.getElementById('q'),L='fil';
try{L=localStorage.getItem('lang')||'fil'}catch(e){}
function setLang(l){L=l;try{localStorage.setItem('lang',l)}catch(e){}var en=l==='en',b=document.getElementById('lg');document.documentElement.lang=l;
b.querySelector('b').textContent=en?'EN':'TL';b.setAttribute('aria-label',en?'Change language':'Palitan ang wika');q.placeholder=en?'Search apps':'Mag-search ng app';q.setAttribute('aria-label',q.placeholder);if(S&&S.lang)S.lang(l);paint()}
function all(s){return [].slice.call(document.querySelectorAll(s))}
function paint(){if(!S)return;var up={},n=0;all('.act').forEach(function(d){var p=d.dataset.pkg,v=p?Number(S.version(p)):-1,go=d.querySelector('.go'),old=v>=0&&v<Number(d.dataset.code);
go.textContent=v<0?'Install':old?'Update':'Open';d.querySelector('.un').hidden=v<0;d.querySelector('.un').onclick=function(){S.uninstall(p)};
go.onclick=function(e){e.preventDefault();if(v>=0&&!old)S.open(p);else S.install(d.dataset.url)};
var c=d.closest('.app');if(c){c.dataset.in=v>=0?1:'';c.dataset.up=old?1:'';if(old&&!up[p]){up[p]=1;n++}}});
document.getElementById('chips').hidden=false;sum(n);filter()}
function sum(n){var en=L==='en';document.getElementById('sum').textContent=n?(en?n+(n>1?' apps have':' app has')+' a new update.':n+' app ang may bagong update.'):(en?'All installed apps are up to date.':'Updated lahat ng naka-install na app.')}
function filter(){var t=q.value.toLowerCase(),n=0;all('.app').forEach(function(a){a.hidden=a.dataset.name.indexOf(t)<0||(f&&!a.dataset[f]);if(!a.hidden)n++});document.getElementById('none').hidden=n>0}
q.oninput=filter;
document.getElementById('lg').onclick=function(){setLang(L==='en'?'fil':'en')};
all('[data-f]').forEach(function(b){b.onclick=function(){f=b.dataset.f;all('[data-f]').forEach(function(x){x.setAttribute('aria-pressed',x===b)});filter()}});
all('li').forEach(function(li){li.tabIndex=0;li.onclick=function(){li.classList.toggle('done')};li.onkeydown=function(e){if(e.key==='Enter')li.click()}});
function copy(b,t){function say(tl,en){var old=b.innerHTML;if(b.dataset.busy)return;b.dataset.busy=1;b.textContent=L==='en'?en:tl;setTimeout(function(){b.innerHTML=old;delete b.dataset.busy},1800)}
if(navigator.clipboard)navigator.clipboard.writeText(t).then(function(){say('Nakopya','Copied')},function(){say('Hindi nakopya','Not copied')});else say('Hindi nakopya','Not copied')}
all('[data-copy]').forEach(function(b){b.onclick=function(){copy(b,b.dataset.copy)}});
all('[data-share]').forEach(function(b){b.onclick=function(){var u=location.origin+b.dataset.share;if(navigator.share)navigator.share({url:u}).catch(function(){});else copy(b,u)}});
function osv(v){var d=document.querySelector('[data-k="'+(v>=15?15:v>=13?13:v>=8?8:5)+'"]');if(v&&d)d.open=true}
var ua=navigator.userAgentData;if(ua&&ua.platform==='Android'&&ua.getHighEntropyValues)ua.getHighEntropyValues(['platformVersion']).then(function(h){osv(parseInt(h.platformVersion,10))}).catch(function(){});
setLang(L);
</script></body></html>`;
}

function register(app, d) {
    app.get('/apps', d.rateLimit('public-app-store', 240, 60 * 60 * 1000), async (req, res) => {
        try {
            const [defs, meta, locks, dls] = await Promise.all([d.loadAppDefs(), d.loadAppUpdateMeta(), d.loadAppDownloadLocks(), d.loadAppDownloads().catch(() => ({}))]);
            const hide = new Set(String(process.env.APP_STORE_HIDE || '').split(',').map((s) => s.trim().toLowerCase()).filter(Boolean));
            const apps = Object.keys(defs)
                .filter((id) => meta[id] && !hide.has(id) && d.isAllowed(id, defs[id], locks))
                .map((id) => ({ ...meta[id], id, label: String(defs[id].label || id), packageName: defs[id].packageName || '', downloads: (dls[id] && dls[id].total) || 0 }))
                .sort((a, b) => a.label.localeCompare(b.label));
            res.set('Cache-Control', 'no-store').type('html').send(page(apps));
        } catch (err) {
            console.error('app store page error:', err && err.message);
            res.status(500).type('text/plain').send('Hindi mabuksan ang page ngayon. Subukan ulit.');
        }
    });
}

module.exports = { register, page };
