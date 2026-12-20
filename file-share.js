// file-share.js (RELAY)
// -----------------------------------------------------------------------------
// "Files" container: i-upload ang kahit anong file (zip, APK, Excel, CSV, PDF, atbp.) sa Admin > Files.
// Naka-save sa POSTGRES (tabelang relay_files, bytea) dahil BURA ang disk ng Render sa bawat deploy.
//
//   Admin (kailangan ng admin key):
//     GET  /relay/admin/api/files                 listahan
//     POST /relay/admin/api/files/upload          raw body (Content-Type: application/octet-stream), metadata sa headers
//     POST /relay/admin/api/files/update          { id, name?, share?, expiresDays? }  (share = true/false)
//     POST /relay/admin/api/files/delete          { id }
//     GET  /relay/admin/api/files/:id/download    download ng admin
//
//   PUBLIC (walang login, hindi mahulaan ang token):
//     GET  /relay/f/<token>            page na may Download button
//     GET  /relay/f/<token>/download   diretsong download
//
//   PUBLIC FILES PAGE (walang login) — listahan ng lahat ng file na naka-"Ilista sa Public Files":
//     GET  /publicfiles                (alias: /public-files, /public files, /public_files -> redirect sa /publicfiles)
//     Ang file ay lalabas dito LANG kung naka-share (live ang link) AT naka-ilista. Update: { id, listed: true/false }.
//     UPLOAD (opsyonal): may "Add files" button kapag naka-set ang PUBLIC_UPLOAD_PIN (Render env; puwedeng 1 digit lang, hal. 1).
//       POST /publicfiles/check    header x-upload-pin  -> sinusuri lang ang PIN
//       POST /publicfiles/upload   raw body + headers x-upload-pin, x-filename, x-mime  -> lalabas agad sa listahan
//     PUBLIC_UPLOAD_MAX_MB (default 25, hindi lalampas sa FILE_SHARE_MAX_MB). Walang PIN = walang upload button, patay ang route.
//
// Kapag pinatay ang share, namamatay agad ang link. Kapag binuksan ulit, BAGONG token (bagong link) ang gagawin.
// Laging "attachment" ang public download (may nosniff at sandbox CSP), kaya hindi kailanman nagre-render ng HTML
// mula sa upload sa loob ng RELAY origin.
// -----------------------------------------------------------------------------
'use strict';

const FILE_ID_RE = /^[0-9a-f]{24}$/;
const TOKEN_RE = /^[0-9a-f]{32}$/;
const UNSAFE_MIME_RE = /(html|xhtml|xml|svg|javascript|ecmascript)/i;
const EXPIRY_CHOICES = [1, 7, 30, 90];
const COLS = 'id, name, mime, size, sha256, share_enabled, share_token, share_expires_at, public_listed, downloads, last_download_at, created_at';

function esc(t) {
    return String(t == null ? '' : t).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}
function sizeText(n) {
    n = Number(n) || 0;
    if (n >= 1073741824) return (n / 1073741824).toFixed(2) + ' GB';
    if (n >= 1048576) return (n / 1048576).toFixed(1) + ' MB';
    return Math.max(1, Math.round(n / 1024)) + ' KB';
}
function cleanName(raw, fallback) {
    let s = String(raw == null ? '' : raw);
    s = s.replace(/[\u0000-\u001f\u007f]/g, '').replace(/[\\/]+/g, '_').replace(/^\.+/, '').replace(/\s+/g, ' ').trim();
    if (s.length > 200) {
        const dot = s.lastIndexOf('.');
        const ext = dot > 0 && s.length - dot <= 12 ? s.slice(dot) : '';
        s = s.slice(0, 200 - ext.length) + ext;
    }
    return s || fallback;
}
function cleanMime(raw) {
    const m = String(raw || '').trim().toLowerCase().slice(0, 100);
    if (!/^[a-z0-9][a-z0-9.+-]*\/[a-z0-9][a-z0-9.+-]*$/.test(m) || UNSAFE_MIME_RE.test(m)) return 'application/octet-stream';
    return m;
}
function contentDisposition(name) {
    const ascii = String(name).replace(/[^\x20-\x7e]/g, '_').replace(/["\\;]/g, '_') || 'download';
    return `attachment; filename="${ascii}"; filename*=UTF-8''${encodeURIComponent(name).replace(/['()*]/g, (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase())}`;
}

function register(app, deps) {
    const { express, crypto, requireAdminKey, rateLimit, queryWithRetry, getPool, getBase } = deps;
    const MAX_BYTES = Math.max(1, Number(process.env.FILE_SHARE_MAX_MB || 100)) * 1024 * 1024;
    const QUOTA_BYTES = Math.max(0, Number(process.env.FILE_SHARE_QUOTA_MB || 0)) * 1024 * 1024; // 0 = walang limit
    const BOT_RE = /bot|crawler|spider|preview|facebookexternalhit|slackbot|whatsapp|telegram|discord|curl\/|wget\//i;

    // ---- Public upload (may PIN) ----
    const UPLOAD_PIN = String(process.env.PUBLIC_UPLOAD_PIN || '').trim();
    const UPLOAD_ON = UPLOAD_PIN.length >= 1;
    const PIN_SHORT = UPLOAD_PIN.length < 6;
    const PIN_NUMERIC = /^[0-9]+$/.test(UPLOAD_PIN); // numeric keypad sa phone kapag puro numero ang PIN
    if (UPLOAD_ON && PIN_SHORT) console.warn('⚠️ PUBLIC_UPLOAD_PIN is shorter than 6 characters: easy to guess. Keep PUBLIC_UPLOAD_MAX_MB and FILE_SHARE_QUOTA_MB low and review Admin > Files often.');
    const PUB_MAX = Math.min(MAX_BYTES, Math.max(1, Number(process.env.PUBLIC_UPLOAD_MAX_MB || 25)) * 1024 * 1024);
    // Maikling PIN = mas mahigpit na lockout (3 mali kada oras bawat IP); mahabang PIN = 10 mali kada 15 minuto.
    const FAIL_MAX = PIN_SHORT ? 3 : 10, FAIL_WINDOW = PIN_SHORT ? 60 * 60 * 1000 : 15 * 60 * 1000;
    const pinFails = new Map(); // ip -> [timestamps ng maling PIN]
    function pinFailCount(ip) {
        const now = Date.now();
        const a = (pinFails.get(ip) || []).filter((t) => now - t < FAIL_WINDOW);
        if (a.length) pinFails.set(ip, a); else pinFails.delete(ip);
        return a.length;
    }
    function notePinFail(ip) {
        if (pinFails.size > 5000) pinFails.clear(); // proteksyon sa memorya
        const a = pinFails.get(ip) || [];
        a.push(Date.now());
        pinFails.set(ip, a);
    }
    function pinMatches(given) {
        const h = (v) => crypto.createHash('sha256').update(String(v)).digest();
        return crypto.timingSafeEqual(h(given), h(UPLOAD_PIN));
    }
    function pinGate(req, res, next) {
        if (!UPLOAD_ON) return res.status(404).json({ success: false, message: 'Public upload is not enabled.' });
        const ip = String(req.ip || '');
        if (pinFailCount(ip) >= FAIL_MAX) return res.status(429).json({ success: false, message: 'Too many wrong PIN attempts. Please try again later.' });
        let given = '';
        try { given = decodeURIComponent(String(req.headers['x-upload-pin'] || '')).trim(); } catch (e) { given = ''; }
        if (!pinMatches(given)) {
            notePinFail(ip);
            return res.status(401).json({ success: false, message: 'Wrong PIN.' });
        }
        return next();
    }

    let schemaReady = null;
    async function ensureSchema() {
        const pool = getPool();
        if (!pool) return false;
        if (!schemaReady) {
            schemaReady = queryWithRetry(pool, `CREATE TABLE IF NOT EXISTS relay_files (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                mime TEXT NOT NULL DEFAULT 'application/octet-stream',
                size BIGINT NOT NULL,
                sha256 TEXT NOT NULL,
                data BYTEA NOT NULL,
                share_enabled BOOLEAN NOT NULL DEFAULT FALSE,
                share_token TEXT,
                share_expires_at TIMESTAMPTZ,
                downloads INTEGER NOT NULL DEFAULT 0,
                last_download_at TIMESTAMPTZ,
                created_at TIMESTAMPTZ NOT NULL DEFAULT now())`, [])
                .then(() => queryWithRetry(pool, 'ALTER TABLE relay_files ADD COLUMN IF NOT EXISTS public_listed BOOLEAN NOT NULL DEFAULT FALSE', []))
                .then(() => queryWithRetry(pool, 'CREATE UNIQUE INDEX IF NOT EXISTS relay_files_share_token_idx ON relay_files (share_token) WHERE share_token IS NOT NULL', []))
                .then(() => true)
                .catch((e) => { schemaReady = null; throw e; });
        }
        return schemaReady;
    }
    function expiryFromDays(days) {
        const d = Number(days);
        if (!Number.isFinite(d) || d <= 0) return null;
        const pick = EXPIRY_CHOICES.includes(d) ? d : Math.min(365, Math.round(d));
        return new Date(Date.now() + pick * 86400000);
    }
    function mapRow(req, r) {
        const base = getBase(req);
        const expiresAt = r.share_expires_at ? new Date(r.share_expires_at) : null;
        const expired = !!(r.share_enabled && expiresAt && expiresAt.getTime() <= Date.now());
        const live = !!(r.share_enabled && r.share_token && !expired);
        return {
            id: r.id,
            name: r.name,
            mime: r.mime,
            size: Number(r.size) || 0,
            sha256: r.sha256,
            createdAt: r.created_at,
            downloads: Number(r.downloads) || 0,
            lastDownloadAt: r.last_download_at || null,
            shareEnabled: !!r.share_enabled,
            shareExpiresAt: expiresAt ? expiresAt.toISOString() : null,
            shareExpired: expired,
            publicListed: !!(live && r.public_listed),
            shareUrl: live ? `${base}/relay/f/${r.share_token}` : null,
            directUrl: live ? `${base}/relay/f/${r.share_token}/download` : null
        };
    }
    function noDb(res) {
        return res.status(503).json({ success: false, message: 'No database is connected, so files cannot be stored permanently.' });
    }

    // ---------- ADMIN ----------
    app.get('/relay/admin/api/files', requireAdminKey, async (req, res) => {
        try {
            if (!(await ensureSchema())) return res.json({ success: true, files: [], noDatabase: true, maxBytes: MAX_BYTES });
            const r = await queryWithRetry(getPool(), `SELECT ${COLS} FROM relay_files ORDER BY created_at DESC LIMIT 1000`, []);
            res.set('Cache-Control', 'no-store');
            res.json({
                success: true,
                maxBytes: MAX_BYTES,
                quotaBytes: QUOTA_BYTES,
                totalBytes: r.rows.reduce((n, x) => n + (Number(x.size) || 0), 0),
                files: r.rows.map((x) => mapRow(req, x))
            });
        } catch (err) { res.status(500).json({ success: false, message: err.message }); }
    });

    app.post('/relay/admin/api/files/upload', requireAdminKey, rateLimit('file-share-upload', 120, 60 * 60 * 1000),
        express.raw({ type: '*/*', limit: MAX_BYTES }),
        (err, req, res, next) => {
            if (err && err.type === 'entity.too.large') {
                return res.status(413).json({ success: false, message: `The file is too large. The limit is ${sizeText(MAX_BYTES)} (set FILE_SHARE_MAX_MB on Render to change it).` });
            }
            return next(err);
        },
        async (req, res) => {
            try {
                if (!(await ensureSchema())) return noDb(res);
                const buf = req.body;
                if (!Buffer.isBuffer(buf) || buf.length < 1) return res.status(400).json({ success: false, message: 'The file is empty.' });
                if (QUOTA_BYTES > 0) {
                    const used = await queryWithRetry(getPool(), 'SELECT COALESCE(SUM(size), 0)::bigint AS n FROM relay_files', []);
                    if (Number(used.rows[0].n) + buf.length > QUOTA_BYTES) {
                        return res.status(413).json({ success: false, message: `Storage is full (limit ${sizeText(QUOTA_BYTES)}). Delete some files first.` });
                    }
                }
                let rawName = '';
                try { rawName = decodeURIComponent(String(req.headers['x-filename'] || '')); } catch (e) { rawName = ''; }
                const name = cleanName(rawName, 'file-' + Date.now());
                const mime = cleanMime(req.headers['x-mime']);
                const id = crypto.randomBytes(12).toString('hex');
                const sha256 = crypto.createHash('sha256').update(buf).digest('hex');
                const listed = String(req.headers['x-listed'] || '') === '1'; // ilista sa Public Files page (kasama na ang share)
                const share = listed || String(req.headers['x-share'] || '') === '1';
                const token = share ? crypto.randomBytes(16).toString('hex') : null;
                const expires = share ? expiryFromDays(req.headers['x-expires-days']) : null;
                await queryWithRetry(getPool(),
                    `INSERT INTO relay_files (id, name, mime, size, sha256, data, share_enabled, share_token, share_expires_at, public_listed)
                     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
                    [id, name, mime, buf.length, sha256, buf, share, token, expires, listed]);
                const row = await queryWithRetry(getPool(), `SELECT ${COLS} FROM relay_files WHERE id = $1`, [id]);
                console.log(`📁 File uploaded: ${name} (${buf.length} bytes)`);
                res.set('Cache-Control', 'no-store');
                res.json({ success: true, file: mapRow(req, row.rows[0]) });
            } catch (err) { res.status(500).json({ success: false, message: 'The file could not be saved: ' + err.message }); }
        });

    app.post('/relay/admin/api/files/update', requireAdminKey, rateLimit('file-share-update', 300, 60 * 60 * 1000), async (req, res) => {
        try {
            const body = req.body || {};
            const id = String(body.id || '');
            if (!FILE_ID_RE.test(id)) return res.status(400).json({ success: false, message: 'Invalid id.' });
            if (!(await ensureSchema())) return noDb(res);
            const cur = await queryWithRetry(getPool(), 'SELECT id, share_enabled, share_token FROM relay_files WHERE id = $1', [id]);
            if (!cur.rows.length) return res.status(404).json({ success: false, message: 'File not found.' });
            const sets = [];
            const params = [id];
            const add = (col, val) => { params.push(val); sets.push(`${col} = $${params.length}`); };
            if (Object.prototype.hasOwnProperty.call(body, 'name')) {
                if (typeof body.name !== 'string') return res.status(400).json({ success: false, message: 'The name must be text.' });
                const nm = cleanName(body.name, '');
                if (!nm) return res.status(400).json({ success: false, message: 'The name cannot be empty.' });
                add('name', nm);
            }
            const hasShare = Object.prototype.hasOwnProperty.call(body, 'share');
            const hasListed = Object.prototype.hasOwnProperty.call(body, 'listed');
            if (hasShare && typeof body.share !== 'boolean') return res.status(400).json({ success: false, message: 'share must be true or false.' });
            if (hasListed && typeof body.listed !== 'boolean') return res.status(400).json({ success: false, message: 'listed must be true or false.' });
            if (hasShare && !body.share && hasListed && body.listed) return res.status(400).json({ success: false, message: 'A file cannot be listed publicly while sharing is off.' });
            // Ang pag-lista sa Public Files ay otomatikong nagbubukas ng share (kailangan ng token para sa download link).
            const shareOn = hasShare ? body.share : (hasListed && body.listed ? true : null);
            if (shareOn !== null) {
                if (shareOn) {
                    // Bagong token sa bawat pagbubukas ng share, para ang lumang (na-revoke) link ay hindi na mabuhay ulit.
                    const newlyOn = !cur.rows[0].share_enabled || !cur.rows[0].share_token;
                    if (newlyOn) add('share_token', crypto.randomBytes(16).toString('hex'));
                    add('share_enabled', true);
                    if (newlyOn && !Object.prototype.hasOwnProperty.call(body, 'expiresDays')) add('share_expires_at', null);
                } else {
                    add('share_enabled', false);
                    add('share_token', null);
                    add('share_expires_at', null);
                    if (!hasListed) add('public_listed', false); // patay ang share = wala na rin sa Public Files
                }
            }
            if (hasListed) add('public_listed', body.listed);
            if (Object.prototype.hasOwnProperty.call(body, 'expiresDays')) {
                if (shareOn !== true && !cur.rows[0].share_enabled) return res.status(400).json({ success: false, message: 'Turn on sharing first.' });
                const d = body.expiresDays;
                if (d !== null && d !== 0 && !(Number.isFinite(Number(d)) && Number(d) > 0 && Number(d) <= 365)) {
                    return res.status(400).json({ success: false, message: 'The expiry must be between 1 and 365 days, or none.' });
                }
                if (shareOn !== false) add('share_expires_at', expiryFromDays(d));
            }
            if (!sets.length) return res.status(400).json({ success: false, message: 'Nothing to update.' });
            await queryWithRetry(getPool(), `UPDATE relay_files SET ${sets.join(', ')} WHERE id = $1`, params);
            const row = await queryWithRetry(getPool(), `SELECT ${COLS} FROM relay_files WHERE id = $1`, [id]);
            res.set('Cache-Control', 'no-store');
            res.json({ success: true, file: mapRow(req, row.rows[0]) });
        } catch (err) { res.status(500).json({ success: false, message: err.message }); }
    });

    app.post('/relay/admin/api/files/delete', requireAdminKey, rateLimit('file-share-delete', 120, 60 * 60 * 1000), async (req, res) => {
        try {
            const id = String((req.body && req.body.id) || '');
            if (!FILE_ID_RE.test(id)) return res.status(400).json({ success: false, message: 'Invalid id.' });
            if (await ensureSchema()) await queryWithRetry(getPool(), 'DELETE FROM relay_files WHERE id = $1', [id]);
            res.json({ success: true });
        } catch (err) { res.status(500).json({ success: false, message: err.message }); }
    });

    async function sendFile(res, req, row, countIt) {
        res.set({
            'Content-Type': row.mime || 'application/octet-stream',
            'Content-Length': String(row.size),
            'Content-Disposition': contentDisposition(row.name),
            'Cache-Control': 'no-store',
            'X-Content-Type-Options': 'nosniff',
            'X-Robots-Tag': 'noindex, nofollow',
            'Content-Security-Policy': "default-src 'none'; sandbox"
        });
        if (req.method === 'HEAD') return res.end();
        const r = await queryWithRetry(getPool(), 'SELECT data FROM relay_files WHERE id = $1', [row.id]);
        if (!r.rows.length) return res.status(404).type('text/plain').send('File not found.');
        if (countIt && !BOT_RE.test(String(req.get('user-agent') || ''))) {
            res.once('finish', () => {
                queryWithRetry(getPool(), 'UPDATE relay_files SET downloads = downloads + 1, last_download_at = now() WHERE id = $1', [row.id]).catch(() => { /* bilang lang ito */ });
            });
        }
        return res.end(r.rows[0].data);
    }

    app.get('/relay/admin/api/files/:id/download', requireAdminKey, async (req, res) => {
        try {
            const id = String(req.params.id || '');
            if (!FILE_ID_RE.test(id) || !(await ensureSchema())) return res.status(404).json({ success: false, message: 'File not found.' });
            const r = await queryWithRetry(getPool(), 'SELECT id, name, mime, size FROM relay_files WHERE id = $1', [id]);
            if (!r.rows.length) return res.status(404).json({ success: false, message: 'File not found.' });
            return await sendFile(res, req, r.rows[0], false);
        } catch (err) { if (!res.headersSent) res.status(500).json({ success: false, message: 'Could not download right now.' }); }
    });

    // ---------- PUBLIC ----------
    async function findShared(token) {
        if (!TOKEN_RE.test(token) || !(await ensureSchema())) return null;
        const r = await queryWithRetry(getPool(), `SELECT id, name, mime, size, sha256, created_at, downloads FROM relay_files
            WHERE share_token = $1 AND share_enabled = TRUE AND (share_expires_at IS NULL OR share_expires_at > now())`, [token]);
        return r.rows[0] || null;
    }
    function page(inner) {
        return `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex,nofollow"><meta name="theme-color" content="#05070d">
<title>Download</title>
<style>:root{color-scheme:dark}*{box-sizing:border-box}body{margin:0;background:#05070d;color:#eafcff;font:16px/1.5 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;display:flex;min-height:100vh;align-items:center;justify-content:center;padding:18px}
.card{width:100%;max-width:440px;background:#101625;border:1px solid #26334f;border-radius:16px;padding:24px;text-align:center}
h1{font-size:1.2rem;margin:.2rem 0 .6rem;word-break:break-word}.meta{color:#9aabc9;font-size:.9rem;margin-bottom:16px}
.btn{display:block;background:#22e5ff;color:#04222a;font-weight:700;text-decoration:none;padding:14px 18px;border-radius:12px;font-size:1.05rem}
details{text-align:left;margin-top:14px;color:#9aabc9;font-size:.8rem}.mono{font-family:ui-monospace,Menlo,Consolas,monospace;word-break:break-all}.none{color:#ffc857}</style></head>
<body><main class="card">${inner}</main></body></html>`;
    }
    app.get('/relay/f/:token', rateLimit('file-share-public', 120, 60 * 60 * 1000), async (req, res) => {
        try {
            const token = String(req.params.token || '').toLowerCase();
            const f = await findShared(token);
            res.set({ 'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex, nofollow' });
            if (!f) return res.status(404).type('html').send(page('<h1>📁 Link not available</h1><p class="none">This download link is invalid, has expired, or was turned off by the owner.</p>'));
            res.type('html').send(page(`<h1>📁 ${esc(f.name)}</h1>
<div class="meta">${esc(sizeText(f.size))} · ${esc(new Date(f.created_at).toISOString().slice(0, 10))}</div>
<a class="btn" href="/relay/f/${token}/download" download="${esc(f.name)}">⬇️ Download</a>
<details><summary>SHA-256 (to verify the file)</summary><p class="mono">${esc(f.sha256)}</p></details>`));
        } catch (err) { res.status(500).type('text/plain').send('Could not open the page right now.'); }
    });
    app.get('/relay/f/:token/download', rateLimit('file-share-public', 120, 60 * 60 * 1000), async (req, res) => {
        try {
            const token = String(req.params.token || '').toLowerCase();
            const f = await findShared(token);
            if (!f) return res.status(404).type('text/plain').send('This download link is invalid, has expired, or was turned off.');
            return await sendFile(res, req, f, true);
        } catch (err) { if (!res.headersSent) res.status(500).type('text/plain').send('Could not download right now.'); }
    });

    // ---------- PUBLIC FILES PAGE (/publicfiles) ----------
    // Listahan ng lahat ng file na naka-"Ilista sa Public Files" at buhay pa ang share (hindi expired, hindi pinatay).
    // Ang Download button ay diretso sa /relay/f/<token>/download, kaya pareho ang bilang ng download at proteksyon.
    const UPLOAD_JS = `<script>(function(){var b=document.getElementById('addBtn');if(!b)return;
var MAX=${PUB_MAX},p=document.getElementById('upPanel'),pin=document.getElementById('upPin'),fi=document.getElementById('upFiles'),go=document.getElementById('upGo'),msg=document.getElementById('upMsg'),bar=document.getElementById('upBar'),bw=document.getElementById('upBarW');
function say(t,bad){msg.textContent=t;msg.className='msg '+(bad?'bad':'ok')}
function mb(n){return n>=1048576?(n/1048576).toFixed(1)+' MB':Math.max(1,Math.ceil(n/1024))+' KB'}
function req(url,file,done,prog){var x=new XMLHttpRequest();x.open('POST',url);x.setRequestHeader('x-upload-pin',encodeURIComponent(pin.value));
if(file){x.setRequestHeader('Content-Type','application/octet-stream');x.setRequestHeader('x-filename',encodeURIComponent(file.name));if(file.type)x.setRequestHeader('x-mime',file.type);
if(prog)x.upload.onprogress=function(e){if(e.lengthComputable)prog(e.loaded/e.total)}}
x.onerror=function(){done(0,{message:'Network error. Please try again.'})};
x.onload=function(){var j={};try{j=JSON.parse(x.responseText)}catch(e){}done(x.status,j)};x.send(file||null)}
b.addEventListener('click',function(){p.hidden=!p.hidden;if(!p.hidden)pin.focus()});
go.addEventListener('click',function(){var fs=Array.prototype.slice.call(fi.files);
if(!pin.value)return say('Enter the upload PIN.',true);if(!fs.length)return say('Choose at least one file.',true);
for(var i=0;i<fs.length;i++){if(fs[i].size>MAX)return say(fs[i].name+' is larger than '+mb(MAX)+'.',true);if(!fs[i].size)return say(fs[i].name+' is empty.',true)}
go.disabled=true;say('Checking PIN…');
req('/publicfiles/check',null,function(st,j){if(st!==200){go.disabled=false;return say(j.message||'Could not verify the PIN.',true)}
var k=0,ok=0;bw.hidden=false;
function next(){if(k>=fs.length){bw.hidden=true;go.disabled=false;fi.value='';if(ok){say(ok+' file(s) uploaded.');setTimeout(function(){location.reload()},900)}return}
var f=fs[k];say('Uploading '+(k+1)+'/'+fs.length+': '+f.name);bar.style.width='0%';
req('/publicfiles/upload',f,function(s2,j2){if(s2>=200&&s2<300&&j2.success!==false){ok++;k++;next()}else{bw.hidden=true;go.disabled=false;say((j2&&j2.message)||('Upload failed (HTTP '+s2+').'),true);if(ok)setTimeout(function(){location.reload()},2500)}},function(r){bar.style.width=Math.round(r*100)+'%'})}
next()})});})();</script>`;
    function listPage(items, noDb, canUpload) {
        const rows = items.map((f) => {
            const dl = `/relay/f/${esc(f.share_token)}/download`;
            return `<li class="item" data-name="${esc(String(f.name).toLowerCase())}">
<div class="info"><div class="nm">${esc(fileIcon(f.name))} ${esc(f.name)}</div>
<div class="meta">${esc(sizeText(f.size))} · ${esc(new Date(f.created_at).toISOString().slice(0, 10))}${Number(f.downloads) > 0 ? ' · ' + esc(String(Number(f.downloads))) + (Number(f.downloads) === 1 ? ' download' : ' downloads') : ''}</div></div>
<a class="btn" href="${dl}" download="${esc(f.name)}">⬇️ Download</a></li>`;
        }).join('\n');
        const body = noDb
            ? '<p class="empty">The file list is not available right now. Please try again later.</p>'
            : (items.length ? `<input id="q" class="q" type="search" placeholder="Search files…" aria-label="Search files"><ul class="list" id="list">${rows}</ul><p class="empty" id="none" hidden>No files match your search.</p>`
                : '<p class="empty">There are no public files yet.</p>');
        return `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex,nofollow"><meta name="color-scheme" content="dark light">
<title>Public Files</title>
<style>
:root{color-scheme:dark light;--bg:#05070d;--card:#101625;--line:#26334f;--text:#eafcff;--muted:#9aabc9;--accent:#22e5ff;--on-accent:#04222a;--field:#0a0f1c;--ok:#3ddc84;--bad:#ff5c72}
@media (prefers-color-scheme:light){:root{--bg:#f3f6fb;--card:#ffffff;--line:#d3dcea;--text:#0f1a2e;--muted:#52627d;--accent:#0a7f98;--on-accent:#ffffff;--field:#f3f6fb;--ok:#137a43;--bad:#c4243b}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:16px/1.5 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;padding:18px}
main{max-width:720px;margin:0 auto}h1{font-size:1.4rem;margin:.4rem 0 .2rem}.sub{color:var(--muted);font-size:.9rem;margin:0 0 14px}
.q{width:100%;background:var(--field);color:var(--text);border:1px solid var(--line);border-radius:10px;padding:11px 12px;font:inherit;margin-bottom:12px}
.list{list-style:none;margin:0;padding:0;display:flex;flex-direction:column;gap:10px}
.item{display:flex;gap:12px;align-items:center;justify-content:space-between;background:var(--card);border:1px solid var(--line);border-radius:14px;padding:12px 14px}
.item[hidden]{display:none}.info{min-width:0;flex:1}.nm{font-weight:700;word-break:break-word}.meta{color:var(--muted);font-size:.82rem}
.btn{flex:0 0 auto;background:var(--accent);color:var(--on-accent);font-weight:700;text-decoration:none;padding:10px 14px;border-radius:10px;white-space:nowrap}
.empty{color:var(--muted);text-align:center;padding:26px 0}
[hidden]{display:none !important}
.top{display:flex;gap:12px;align-items:flex-start;justify-content:space-between}
button.btn{border:0;font:inherit;font-weight:700;cursor:pointer}button.btn:disabled{opacity:.55;cursor:not-allowed}
.panel{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:14px;margin:0 0 14px}
.panel label{display:flex;flex-direction:column;gap:4px;font-size:.85rem;color:var(--muted);margin:0 0 10px}
.panel input{background:var(--field);color:var(--text);border:1px solid var(--line);border-radius:10px;padding:10px;font:inherit;width:100%}
.bar{height:8px;background:var(--field);border:1px solid var(--line);border-radius:999px;overflow:hidden;margin-top:8px}.bar>i{display:block;height:100%;width:0;background:var(--accent)}
.msg{margin-top:8px;font-size:.9rem;min-height:1.2em}.msg.ok{color:var(--ok)}.msg.bad{color:var(--bad)}
@media (max-width:420px){.item{flex-direction:column;align-items:stretch}.btn{text-align:center}}
</style></head>
<body><main><div class="top"><div><h1>📁 Public Files</h1><p class="sub">Free to download. No login needed.</p></div>${canUpload ? '<button class="btn" id="addBtn" type="button">＋ Add files</button>' : ''}</div>
${canUpload ? `<section class="panel" id="upPanel" hidden>
<label>Upload PIN<input id="upPin" type="password" autocomplete="off"${PIN_NUMERIC ? ' inputmode="numeric"' : ''} placeholder="Enter the upload PIN"></label>
<label>Files (up to ${esc(sizeText(PUB_MAX))} each)<input id="upFiles" type="file" multiple></label>
<button class="btn" id="upGo" type="button">⬆️ Upload</button>
<div class="bar" id="upBarW" hidden><i id="upBar"></i></div><div class="msg" id="upMsg" role="status"></div></section>` : ''}
${body}
</main>
<script>(function(){var q=document.getElementById('q');if(!q)return;var items=Array.prototype.slice.call(document.querySelectorAll('.item')),none=document.getElementById('none');
q.addEventListener('input',function(){var t=q.value.trim().toLowerCase(),shown=0;items.forEach(function(el){var ok=!t||el.getAttribute('data-name').indexOf(t)!==-1;el.hidden=!ok;if(ok)shown++});if(none)none.hidden=shown>0})})();</script>
${canUpload ? UPLOAD_JS : ''}
</body></html>`;
    }
    function fileIcon(name) {
        const e = (String(name).split('.').pop() || '').toLowerCase();
        if (['zip', 'rar', '7z', 'gz', 'tar'].includes(e)) return '🗜️';
        if (e === 'apk') return '📲';
        if (['xls', 'xlsx', 'csv', 'ods'].includes(e)) return '📊';
        if (e === 'pdf') return '📕';
        if (['doc', 'docx', 'txt', 'md'].includes(e)) return '📄';
        if (['png', 'jpg', 'jpeg', 'gif', 'webp'].includes(e)) return '🖼️';
        if (['mp4', 'mov', 'mkv', 'webm'].includes(e)) return '🎞️';
        if (['mp3', 'wav', 'm4a'].includes(e)) return '🎵';
        return '📄';
    }
    app.get('/publicfiles', rateLimit('file-share-public-list', 240, 60 * 60 * 1000), async (req, res) => {
        res.set({ 'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex, nofollow' });
        try {
            if (!(await ensureSchema())) return res.type('html').send(listPage([], true, false));
            const r = await queryWithRetry(getPool(), `SELECT name, size, share_token, downloads, created_at FROM relay_files
                WHERE share_enabled = TRUE AND public_listed = TRUE AND share_token IS NOT NULL
                  AND (share_expires_at IS NULL OR share_expires_at > now())
                ORDER BY created_at DESC LIMIT 500`, []);
            res.type('html').send(listPage(r.rows, false, UPLOAD_ON));
        } catch (err) { res.status(500).type('html').send(listPage([], true, false)); }
    });

    // Sinusuri lang ang PIN (walang laman na body), para malaman agad kung mali bago mag-upload ng malaking file.
    app.post('/publicfiles/check', rateLimit('public-file-check', 60, 60 * 60 * 1000), pinGate, (req, res) => {
        res.set('Cache-Control', 'no-store');
        res.json({ success: true });
    });
    app.post('/publicfiles/upload', rateLimit('public-file-upload', 120, 60 * 60 * 1000), pinGate,
        express.raw({ type: '*/*', limit: PUB_MAX }),
        (err, req, res, next) => {
            if (err && err.type === 'entity.too.large') {
                return res.status(413).json({ success: false, message: `The file is too large. The limit is ${sizeText(PUB_MAX)}.` });
            }
            return next(err);
        },
        async (req, res) => {
            try {
                if (!(await ensureSchema())) return noDb(res);
                const buf = req.body;
                if (!Buffer.isBuffer(buf) || buf.length < 1) return res.status(400).json({ success: false, message: 'The file is empty.' });
                if (QUOTA_BYTES > 0) {
                    const used = await queryWithRetry(getPool(), 'SELECT COALESCE(SUM(size), 0)::bigint AS n FROM relay_files', []);
                    if (Number(used.rows[0].n) + buf.length > QUOTA_BYTES) {
                        return res.status(413).json({ success: false, message: 'Storage is full. Please tell the owner.' });
                    }
                }
                let rawName = '';
                try { rawName = decodeURIComponent(String(req.headers['x-filename'] || '')); } catch (e) { rawName = ''; }
                const name = cleanName(rawName, 'file-' + Date.now());
                const mime = cleanMime(req.headers['x-mime']);
                const id = crypto.randomBytes(12).toString('hex');
                const sha256 = crypto.createHash('sha256').update(buf).digest('hex');
                const token = crypto.randomBytes(16).toString('hex');
                // Galing sa PIN holder, kaya diretso nang naka-share at naka-ilista (puwedeng alisin ng admin anumang oras).
                await queryWithRetry(getPool(),
                    `INSERT INTO relay_files (id, name, mime, size, sha256, data, share_enabled, share_token, share_expires_at, public_listed)
                     VALUES ($1,$2,$3,$4,$5,$6,TRUE,$7,NULL,TRUE)`,
                    [id, name, mime, buf.length, sha256, buf, token]);
                console.log(`📁 Public upload: ${name} (${buf.length} bytes)`);
                res.set('Cache-Control', 'no-store');
                res.json({ success: true, file: { name, size: buf.length } });
            } catch (err) { res.status(500).json({ success: false, message: 'The file could not be saved. Please try again.' }); }
        });
    // Mga alias para hindi pumalya kung iba ang pagkakasulat ng link (hal. "public files" may space).
    app.get(/^\/public(?:-|_|%20|\+)?files\/?$/i, (req, res, next) => {
        if (/^\/publicfiles\/?$/.test(req.path)) return next();
        return res.redirect(302, '/publicfiles');
    });
}

module.exports = { register, cleanName, cleanMime, contentDisposition };
