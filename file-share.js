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
//     PAGE: search (name o SHA-256 prefix), sort, filter by type, list/grid, light/dark, copy link/SHA-256/curl,
//       boot sequence (isang beses kada session), command palette (Ctrl/Cmd+K), keyboard nav (j/k, Enter, c),
//       storage donut + size bar bawat file, at download animation (progress ring -> check),
//       "Verify a file" (SHA-256 sa browser), at drag-and-drop upload na may queue at progress bar.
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
    // Mga kategorya para sa filter chips at kulay ng icon (galing sa extension ng file).
    const KINDS = [
        ['archive', 'Archives', ['zip', 'rar', '7z', 'gz', 'tgz', 'tar', 'bz2', 'xz']],
        ['apk', 'Android', ['apk', 'aab', 'xapk', 'apks']],
        ['code', 'Code', ['js', 'ts', 'json', 'py', 'java', 'kt', 'sh', 'sql', 'yml', 'yaml', 'xml', 'html', 'css']],
        ['doc', 'Docs', ['pdf', 'doc', 'docx', 'txt', 'md', 'rtf', 'ppt', 'pptx', 'odt']],
        ['sheet', 'Sheets', ['xls', 'xlsx', 'csv', 'tsv', 'ods']],
        ['image', 'Images', ['png', 'jpg', 'jpeg', 'gif', 'webp', 'bmp', 'ico', 'heic', 'avif']],
        ['media', 'Media', ['mp4', 'mov', 'mkv', 'webm', 'avi', 'mp3', 'wav', 'm4a', 'flac', 'ogg']]
    ];
    function fileExt(name) {
        const m = /\.([a-z0-9]{1,8})$/i.exec(String(name));
        return m ? m[1].toLowerCase() : '';
    }
    function fileKind(name) {
        const e = fileExt(name);
        for (const k of KINDS) if (k[2].includes(e)) return k[0];
        return 'other';
    }

    // ---- Estilo (dark bilang default, may light mode at manual toggle) ----
    const LIGHT_VARS = '--bg:#f4f7fc;--bg2:#eaf0f9;--card:#ffffff;--line:#d3dcea;--text:#0f1a2e;--muted:#52627d;--accent:#0a7f98;--accent-2:#5b3fd6;--on-accent:#ffffff;--field:#f3f6fb;--ok:#137a43;--bad:#c4243b;';
    const PAGE_CSS = `
:root{color-scheme:dark;--bg:#05070d;--bg2:#080c16;--card:#0e1424;--line:#212d49;--text:#eafcff;--muted:#8fa1c2;--accent:#22e5ff;--accent-2:#7c5cff;--on-accent:#04222a;--field:#0a0f1c;--ok:#3ddc84;--bad:#ff5c72;--mono:ui-monospace,SFMono-Regular,Menlo,Consolas,"Liberation Mono",monospace}
@media (prefers-color-scheme:light){:root:not([data-theme=dark]){color-scheme:light;${LIGHT_VARS}}}
:root[data-theme=light]{color-scheme:light;${LIGHT_VARS}}
*{box-sizing:border-box}html{-webkit-text-size-adjust:100%}
body{margin:0;min-height:100vh;padding:20px 16px 90px;color:var(--text);font:15px/1.5 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;background:radial-gradient(900px 380px at 50% -140px,color-mix(in srgb,var(--accent) 13%,transparent),transparent) no-repeat,var(--bg)}
main{max-width:960px;margin:0 auto}
:focus-visible{outline:2px solid var(--accent);outline-offset:2px}
[hidden]{display:none !important}
.sr{position:absolute;width:1px;height:1px;overflow:hidden;clip:rect(0 0 0 0);white-space:nowrap}
.head{display:flex;gap:14px;align-items:flex-start;justify-content:space-between;margin:6px 0 16px}
h1{font-size:1.5rem;margin:0;letter-spacing:-.01em}
.sub{color:var(--muted);font-size:.9rem;margin:.25rem 0 0;max-width:54ch}
.hact{display:flex;gap:8px;align-items:center;flex:0 0 auto}
.stats{display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin:0 0 16px}
.stat{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:10px 12px}
.stat b{display:block;font:700 1.15rem/1.25 var(--mono)}
.stat span{color:var(--muted);font-size:.72rem;text-transform:uppercase;letter-spacing:.07em}
.btn{display:inline-flex;align-items:center;justify-content:center;gap:6px;background:var(--accent);color:var(--on-accent);font:inherit;font-weight:700;text-decoration:none;padding:9px 14px;border:0;border-radius:10px;white-space:nowrap;cursor:pointer;transition:filter .15s}
.btn:hover{filter:brightness(1.08)}.btn:disabled{opacity:.5;cursor:not-allowed;filter:none}
.ghost{background:var(--field);color:var(--text);border:1px solid var(--line);font:inherit;font-size:.82rem;padding:7px 11px;border-radius:9px;cursor:pointer;transition:border-color .15s}
.ghost:hover{border-color:var(--accent)}.ghost.icon{line-height:1}
.tools{display:flex;gap:8px;flex-wrap:wrap;margin:0 0 10px}
.search{position:relative;flex:1 1 240px}
.search input{width:100%;background:var(--field);color:var(--text);border:1px solid var(--line);border-radius:10px;padding:10px 40px 10px 38px;font:inherit}
.search .mag{position:absolute;left:12px;top:50%;transform:translateY(-50%);color:var(--muted);pointer-events:none}
.search kbd{position:absolute;right:10px;top:50%;transform:translateY(-50%);font:.72rem var(--mono);color:var(--muted);border:1px solid var(--line);border-radius:5px;padding:1px 6px;pointer-events:none}
.tools select{background:var(--field);color:var(--text);border:1px solid var(--line);border-radius:10px;padding:0 10px;font:inherit;font-size:.88rem;min-height:40px}
.seg{display:flex;border:1px solid var(--line);border-radius:10px;overflow:hidden}
.seg button{background:var(--field);color:var(--muted);border:0;padding:0 13px;font:inherit;font-size:.85rem;cursor:pointer}
.seg button[aria-pressed=true]{background:var(--accent);color:var(--on-accent);font-weight:700}
.chips{display:flex;gap:6px;flex-wrap:wrap;margin:0 0 10px}
.chip{background:transparent;color:var(--muted);border:1px solid var(--line);border-radius:999px;padding:4px 11px;font:inherit;font-size:.82rem;cursor:pointer}
.chip i{font:normal .74rem var(--mono);opacity:.8;margin-left:6px}
.chip[aria-pressed=true]{color:var(--text);border-color:var(--accent);background:color-mix(in srgb,var(--accent) 14%,transparent)}
.count{color:var(--muted);font:.76rem var(--mono);margin:0 0 10px;min-height:1.2em}
.list{list-style:none;margin:0;padding:0;display:flex;flex-direction:column;gap:8px}
.list.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(260px,1fr));gap:10px}
.item{background:var(--card);border:1px solid var(--line);border-radius:14px;transition:border-color .15s,box-shadow .2s}
.item:hover{border-color:color-mix(in srgb,var(--accent) 45%,var(--line))}
.item.flash{border-color:var(--ok);box-shadow:0 0 0 3px color-mix(in srgb,var(--ok) 25%,transparent)}
.main{display:flex;gap:12px;align-items:center;padding:12px 14px}
.ico{flex:0 0 44px;height:44px;border-radius:11px;display:grid;place-items:center;font:700 .7rem var(--mono);letter-spacing:.02em;color:var(--k);background:color-mix(in srgb,var(--k) 14%,transparent);border:1px solid color-mix(in srgb,var(--k) 38%,transparent)}
.k-archive{--k:#ffb454}.k-apk{--k:#3ddc84}.k-code{--k:#7c9cff}.k-doc{--k:#ff6b81}.k-sheet{--k:#37d6a0}.k-image{--k:#c084fc}.k-media{--k:#ff8a4c}.k-other{--k:#8fa1c2}
.info{min-width:0;flex:1}
.nm{font-weight:650;line-height:1.3;word-break:break-word}
.meta{display:flex;flex-wrap:wrap;gap:2px 12px;color:var(--muted);font-size:.78rem;margin-top:3px}
.hash{font-family:var(--mono)}
.acts{display:flex;gap:8px;align-items:center;flex:0 0 auto}
.detail{border-top:1px dashed var(--line);padding:12px 14px;background:var(--bg2);border-radius:0 0 14px 14px}
.kv{display:flex;gap:10px;align-items:baseline;margin:0 0 10px;font-size:.8rem}
.kv span{color:var(--muted);flex:0 0 64px}
.kv code{font:.78rem/1.5 var(--mono);word-break:break-all}
.btns{display:flex;gap:6px;flex-wrap:wrap}
.list.grid .main{flex-direction:column;align-items:flex-start}
.list.grid .acts{width:100%}.list.grid .acts .btn{flex:1}
.empty{color:var(--muted);text-align:center;padding:30px 0}
.panel{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:14px;margin:0 0 14px}
.panel label.f{display:flex;flex-direction:column;gap:4px;font-size:.82rem;color:var(--muted);margin:0 0 12px}
.panel input[type=password],.panel input[type=file]{background:var(--field);color:var(--text);border:1px solid var(--line);border-radius:10px;padding:10px;font:inherit;width:100%}
.panel summary{cursor:pointer;font-weight:650}
.hint{color:var(--muted);font-size:.82rem;margin:8px 0 10px}
.drop{display:flex;flex-direction:column;align-items:center;gap:2px;text-align:center;border:2px dashed var(--line);border-radius:12px;padding:24px 12px;cursor:pointer;color:var(--muted);transition:border-color .15s,background .15s}
.drop:hover,.drop:focus-within{border-color:var(--accent);background:color-mix(in srgb,var(--accent) 6%,transparent)}
.drop strong{color:var(--text)}
.queue{list-style:none;margin:10px 0 0;padding:0;display:flex;flex-direction:column;gap:8px}
.qi{display:grid;grid-template-columns:1fr auto auto auto;gap:4px 10px;align-items:center;font-size:.84rem}
.qn{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.qs,.qst{color:var(--muted);font:.76rem var(--mono)}
.qi[data-st=err] .qst{color:var(--bad)}.qi[data-st=ok] .qst{color:var(--ok)}
.qi .bar{grid-column:1/-1}
.bar{height:4px;background:var(--field);border-radius:999px;overflow:hidden}
.bar>i{display:block;height:100%;width:0;background:linear-gradient(90deg,var(--accent),var(--accent-2));transition:width .15s}
.row{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-top:12px}
.msg{font-size:.88rem;min-height:1.2em}.msg.ok{color:var(--ok)}.msg.bad{color:var(--bad)}
.vres{margin-top:10px;font-size:.88rem;word-break:break-all}.vres.ok{color:var(--ok)}.vres.bad{color:var(--bad)}.vres code{font:.78rem var(--mono)}
.foot{margin:26px 0 0;text-align:center;color:var(--muted);font-size:.76rem}.foot code{font-family:var(--mono)}
.toast{position:fixed;left:50%;bottom:22px;transform:translate(-50%,20px);background:var(--text);color:var(--bg);padding:9px 14px;border-radius:10px;font-size:.85rem;opacity:0;pointer-events:none;transition:opacity .2s,transform .2s;z-index:50}
.toast.on{opacity:1;transform:translate(-50%,0)}
.ov{position:fixed;inset:0;z-index:40;display:grid;place-items:center;background:color-mix(in srgb,var(--bg) 82%,transparent);backdrop-filter:blur(4px);pointer-events:none}
.ov div{border:2px dashed var(--accent);border-radius:20px;padding:40px 54px;font-size:1.2rem;font-weight:700;color:var(--accent)}
@media (max-width:560px){.main{flex-wrap:wrap}.info{flex-basis:calc(100% - 58px)}.acts{width:100%}.acts .btn{flex:1}.stat b{font-size:1rem}.head{gap:8px}.tools select,.seg{flex:1}}
@media (prefers-reduced-motion:reduce){*{transition:none !important;animation:none !important}}
`;

    // ---- Mga animation at "tech" na epekto (nasa hiwalay na layer para madaling alisin) ----
    const FX_CSS = `
@property --ang{syntax:"<angle>";initial-value:0deg;inherits:false}
body::before,body::after{content:"";position:fixed;inset:0;z-index:-1;pointer-events:none}
body::before{background-image:linear-gradient(color-mix(in srgb,var(--text) 6%,transparent) 1px,transparent 1px),linear-gradient(90deg,color-mix(in srgb,var(--text) 6%,transparent) 1px,transparent 1px);background-size:44px 44px;-webkit-mask-image:radial-gradient(ellipse 75% 62% at 50% 0%,#000 25%,transparent 78%);mask-image:radial-gradient(ellipse 75% 62% at 50% 0%,#000 25%,transparent 78%);animation:gridmove 16s linear infinite}
body::after{background:radial-gradient(420px 320px at 18% 8%,color-mix(in srgb,var(--accent) 20%,transparent),transparent 70%),radial-gradient(380px 300px at 86% 2%,color-mix(in srgb,var(--accent-2) 22%,transparent),transparent 70%);filter:blur(10px);animation:drift 18s ease-in-out infinite alternate}
@keyframes gridmove{to{background-position:0 44px,44px 0}}
@keyframes drift{to{transform:translate3d(-24px,18px,0) scale(1.06)}}
@keyframes rise{from{opacity:0;transform:translateY(14px) scale(.985)}}
@keyframes drop{from{opacity:0;transform:translateY(-6px)}}
@keyframes ping{70%{box-shadow:0 0 0 8px transparent}100%{box-shadow:0 0 0 0 transparent}}
@keyframes sheen{to{background-position:200% 0}}
@keyframes spin{to{--ang:360deg}}
@keyframes blink{50%{opacity:0}}
@keyframes sweep{to{transform:translateX(100%)}}
@keyframes floaty{50%{transform:translateY(-3px)}}
@keyframes typing{to{width:29ch}}
.status{display:flex;align-items:center;flex-wrap:wrap;gap:8px;margin:0 0 14px;padding:7px 12px;border:1px solid var(--line);border-radius:10px;background:color-mix(in srgb,var(--card) 70%,transparent);backdrop-filter:blur(8px);font:.72rem var(--mono);color:var(--muted);letter-spacing:.03em}
.status b{color:var(--ok);letter-spacing:.12em}
.status .sep{width:1px;height:12px;background:var(--line)}
.live{width:8px;height:8px;border-radius:50%;background:var(--ok);box-shadow:0 0 0 0 color-mix(in srgb,var(--ok) 70%,transparent);animation:ping 1.8s ease-out infinite}
h1{display:flex;align-items:center;gap:10px}
h1 .g{background:linear-gradient(90deg,var(--text) 0%,var(--accent) 35%,var(--accent-2) 65%,var(--text) 100%);background-size:200% 100%;-webkit-background-clip:text;background-clip:text;color:transparent;animation:sheen 7s linear infinite}
.logo{color:var(--accent);filter:drop-shadow(0 0 8px color-mix(in srgb,var(--accent) 70%,transparent));animation:floaty 4s ease-in-out infinite}
.prompt{margin:.35rem 0 0;font:.82rem var(--mono);color:var(--accent);display:flex;align-items:center}
.prompt .ps{color:var(--ok);margin-right:8px}
.prompt .t{display:inline-block;overflow:hidden;white-space:nowrap;width:0;animation:typing 1.5s steps(29) .25s forwards}
.cur{display:inline-block;width:8px;height:15px;background:var(--accent);margin-left:2px;animation:blink 1s steps(2) infinite}
.stat{position:relative;overflow:hidden}
.stat::before{content:"";position:absolute;inset:0;border-radius:inherit;padding:1px;background:conic-gradient(from var(--ang),transparent 0 62%,var(--accent) 82%,var(--accent-2) 94%,transparent);-webkit-mask:linear-gradient(#000 0 0) content-box,linear-gradient(#000 0 0);-webkit-mask-composite:xor;mask:linear-gradient(#000 0 0) content-box exclude,linear-gradient(#000 0 0);animation:spin 6s linear infinite;pointer-events:none}
.stat:nth-child(2)::before{animation-delay:-2s}.stat:nth-child(3)::before{animation-delay:-4s}
.stat b{background:linear-gradient(180deg,var(--text),color-mix(in srgb,var(--accent) 70%,var(--text)));-webkit-background-clip:text;background-clip:text;color:transparent}
.search input{transition:border-color .2s,box-shadow .25s}
.search input:focus{outline:none;border-color:var(--accent);box-shadow:0 0 0 3px color-mix(in srgb,var(--accent) 20%,transparent),0 0 26px -6px var(--accent)}
.count::after{content:"▍";margin-left:5px;color:var(--accent);animation:blink 1s steps(2) infinite}
.chip{transition:border-color .2s,background .2s,color .2s,transform .15s}.chip:hover{transform:translateY(-1px);border-color:var(--accent)}
.item{position:relative;overflow:hidden;animation:rise .55s cubic-bezier(.2,.7,.2,1) both;animation-delay:calc(var(--i,0)*45ms)}
.list.settled .item{animation:none}
.item::before{content:"";position:absolute;inset:0;border-radius:inherit;background:radial-gradient(280px circle at var(--mx,50%) var(--my,50%),color-mix(in srgb,var(--accent) 15%,transparent),transparent 62%);opacity:0;transition:opacity .25s;pointer-events:none}
.item:hover::before{opacity:1}
.item::after{content:"";position:absolute;left:0;top:12px;bottom:12px;width:3px;border-radius:0 3px 3px 0;background:var(--k);box-shadow:0 0 12px var(--k);transform:scaleY(0);transition:transform .28s cubic-bezier(.2,.7,.2,1)}
.item:hover::after,.item.open::after{transform:scaleY(1)}
.main,.detail{position:relative;z-index:1}
.item:hover .ico{box-shadow:0 0 18px -2px color-mix(in srgb,var(--k) 55%,transparent)}
.ico{transition:box-shadow .25s,transform .25s}.item:hover .ico{transform:rotate(-4deg) scale(1.05)}
.detail:not([hidden]),.panel:not([hidden]){animation:drop .28s ease-out}
.kv code{color:var(--accent)}
.btn{position:relative;overflow:hidden;box-shadow:0 8px 22px -10px var(--accent);transition:filter .15s,transform .15s,box-shadow .2s}
.btn:hover{transform:translateY(-1px);box-shadow:0 10px 26px -8px var(--accent)}.btn:active{transform:none}
.btn::after{content:"";position:absolute;inset:0;background:linear-gradient(110deg,transparent 30%,rgba(255,255,255,.5) 50%,transparent 70%);transform:translateX(-120%);transition:transform .6s}
.btn:hover::after{transform:translateX(120%)}.btn:disabled::after{display:none}
.bar>i{position:relative;overflow:hidden;box-shadow:0 0 10px var(--accent)}
.bar>i::after{content:"";position:absolute;inset:0;background:linear-gradient(90deg,transparent,rgba(255,255,255,.65),transparent);transform:translateX(-100%);animation:sweep 1.1s linear infinite}
.drop{background-image:linear-gradient(color-mix(in srgb,var(--accent) 5%,transparent),transparent)}
.foot kbd{font:.7rem var(--mono);border:1px solid var(--line);border-radius:5px;padding:1px 6px;margin:0 2px}
@media (max-width:560px){.hide-sm{display:none}}
@property --p{syntax:"<percentage>";initial-value:0%;inherits:false}
@keyframes fade{from{opacity:0}}
@keyframes pop{from{opacity:0;transform:translateY(-8px) scale(.98)}}
@keyframes grow{from{transform:scaleX(0)}}
@keyframes fill{to{--p:100%}}
@keyframes okpop{40%{transform:scale(1.07)}}
.boot{position:fixed;inset:0;z-index:100;display:flex;align-items:center;justify-content:center;padding:24px;background:var(--bg);color:var(--accent);font:.9rem/1.8 var(--mono);cursor:pointer;transition:opacity .35s ease,visibility .35s}
html:not(.booting) .boot:not(.off){display:none}
.boot.off{opacity:0;visibility:hidden;pointer-events:none}
.boot pre{margin:0;font:inherit;width:min(460px,100%);white-space:pre-wrap}
.boot pre::after{content:"";display:inline-block;width:8px;height:15px;background:var(--accent);vertical-align:-2px;animation:blink 1s steps(2) infinite}
.boot .dim{color:var(--muted)}.boot .ok{color:var(--ok)}
.boot .bskip{position:absolute;bottom:24px;font:.72rem var(--mono);color:var(--muted)}
html.booting .item,html.booting .prompt .t,html.booting .sbar>i{animation-play-state:paused}
html.idle *,html.idle body::before,html.idle body::after{animation-play-state:paused !important}
.sbar{height:3px;background:var(--field);border-radius:999px;margin-top:8px;overflow:hidden}
.sbar>i{display:block;height:100%;width:var(--w,0%);transform-origin:left;border-radius:inherit;background:linear-gradient(90deg,var(--k),color-mix(in srgb,var(--k) 35%,transparent));animation:grow .8s cubic-bezier(.2,.7,.2,1) both;animation-delay:calc(var(--i,0)*45ms + .25s)}
.list.settled .sbar>i{animation:none}
.list.grid .info{width:100%}
.item:nth-child(n+21),.item:nth-child(n+21) .sbar>i{animation:none}
.store{display:flex;gap:18px;align-items:center;background:var(--card);border:1px solid var(--line);border-radius:14px;padding:14px;margin:0 0 16px}
.donut{position:relative;flex:0 0 112px;height:112px}
.donut svg{display:block;width:100%;height:100%;transform:rotate(-90deg)}
.dtrack,.dseg{fill:none;stroke-width:5}
.dtrack{stroke:var(--line);opacity:.5}
.dseg{stroke:var(--k);transition:stroke-dasharray .9s cubic-bezier(.2,.7,.2,1),opacity .2s;filter:drop-shadow(0 0 2px color-mix(in srgb,var(--k) 60%,transparent))}
.donut svg.hl .dseg:not(.on){opacity:.22}
.dc{position:absolute;inset:0;display:flex;flex-direction:column;align-items:center;justify-content:center;text-align:center;pointer-events:none}
.dc b{font:700 .95rem/1.2 var(--mono)}.dc span{color:var(--muted);font-size:.68rem;text-transform:uppercase;letter-spacing:.07em}
.legend{list-style:none;margin:0;padding:0;display:grid;grid-template-columns:repeat(auto-fit,minmax(205px,1fr));gap:4px 12px;flex:1;min-width:0}
.lg{display:flex;align-items:center;gap:8px;width:100%;background:transparent;border:1px solid transparent;border-radius:9px;padding:5px 8px;color:var(--text);font:inherit;font-size:.82rem;cursor:pointer;text-align:left;transition:background .15s,border-color .15s}
.lg:hover,.lg[aria-pressed=true]{background:color-mix(in srgb,var(--k) 12%,transparent);border-color:color-mix(in srgb,var(--k) 40%,transparent)}
.lg i{flex:0 0 10px;height:10px;border-radius:3px;background:var(--k);box-shadow:0 0 8px color-mix(in srgb,var(--k) 70%,transparent)}
.lg span{min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.lg em{flex:none;font:normal .72rem var(--mono);color:var(--muted);margin-left:auto;white-space:nowrap}
.item.sel{border-color:var(--accent);box-shadow:0 0 0 2px color-mix(in srgb,var(--accent) 28%,transparent),0 0 24px -8px var(--accent)}
.item.sel::after{transform:scaleY(1)}
.ring{display:inline-block;width:15px;height:15px;border-radius:50%;background:conic-gradient(currentColor var(--p),color-mix(in srgb,currentColor 22%,transparent) 0);-webkit-mask:radial-gradient(farthest-side,transparent calc(100% - 2.5px),#000 calc(100% - 2px));mask:radial-gradient(farthest-side,transparent calc(100% - 2.5px),#000 calc(100% - 2px));animation:fill 1.1s cubic-bezier(.4,0,.2,1) forwards}
.btn.dl-run,.btn.dl-done{pointer-events:none}
.btn.dl-done{background:var(--ok);color:var(--bg);box-shadow:0 8px 22px -10px var(--ok);animation:okpop .4s}
.cmdk{position:fixed;inset:0;z-index:90;display:flex;align-items:flex-start;justify-content:center;padding:12vh 14px 14px;background:color-mix(in srgb,var(--bg) 70%,transparent);backdrop-filter:blur(6px);animation:fade .15s}
.cmdk-box{width:min(620px,100%);background:var(--card);border:1px solid color-mix(in srgb,var(--accent) 40%,var(--line));border-radius:14px;box-shadow:0 30px 80px -20px rgba(0,0,0,.7),0 0 40px -12px var(--accent);overflow:hidden;animation:pop .18s cubic-bezier(.2,.7,.2,1)}
.cmdk-in{display:flex;align-items:center;gap:10px;padding:12px 14px;border-bottom:1px solid var(--line)}
.cmdk-in>span{color:var(--ok);font:1rem var(--mono)}
.cmdk-in input{flex:1;min-width:0;background:transparent;border:0;outline:none;color:var(--text);font:1rem var(--mono)}
.cmdk-in kbd,.cmdk-ft kbd{font:.7rem var(--mono);color:var(--muted);border:1px solid var(--line);border-radius:5px;padding:1px 6px}
#cmdkl{list-style:none;margin:0;padding:6px;max-height:min(50vh,380px);overflow:auto}
#cmdkl li{display:flex;align-items:center;gap:10px;padding:8px 10px;border-radius:9px;cursor:pointer}
#cmdkl li.on{background:color-mix(in srgb,var(--accent) 16%,transparent)}
#cmdkl li.gh{cursor:default;font:.68rem var(--mono);text-transform:uppercase;letter-spacing:.1em;color:var(--muted);padding:8px 10px 4px}
#cmdkl li.nil{cursor:default;color:var(--muted);justify-content:center;padding:18px}
.cl{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.ch{color:var(--muted);font:.74rem var(--mono);white-space:nowrap}
.ci{flex:0 0 32px;height:24px;border-radius:7px;display:grid;place-items:center;font:700 .62rem var(--mono);color:var(--k,var(--accent));background:color-mix(in srgb,var(--k,var(--accent)) 14%,transparent)}
.cmdk-ft{padding:8px 14px;border-top:1px solid var(--line);color:var(--muted);font:.72rem var(--mono)}
@media (max-width:560px){.head{flex-direction:column;align-items:stretch}.hact{flex-wrap:wrap}.hact .btn{flex:1}.cmdk{padding-top:7vh}.store{gap:12px}.donut{flex-basis:92px;height:92px}.dc b{font-size:.8rem}}
@media (hover:none){.foot .kb{display:none}}
@media (prefers-reduced-motion:reduce){.prompt .t{width:auto}.item,.sbar>i{animation:none}.ring{animation:none;--p:100%}.boot{display:none !important}}
`;

    // ---- Client script ----
    // Isinulat bilang TOTOONG function (hindi string) para walang problema sa backtick, ${}, at backslash.
    // Isinasama sa page gamit ang clientMain.toString(), kaya sinusuri ito ng `node --check`.
    function clientMain(cfg) {
        'use strict';
        var $ = function (s, r) { return (r || document).querySelector(s); };
        var $$ = function (s, r) { return Array.prototype.slice.call((r || document).querySelectorAll(s)); };
        var root = document.documentElement;
        function store(k, v) {
            try { if (v === undefined) return localStorage.getItem(k); localStorage.setItem(k, v); } catch (e) { /* private mode */ }
            return null;
        }
        function fmtSize(n) {
            if (n >= 1073741824) return (n / 1073741824).toFixed(2) + ' GB';
            if (n >= 1048576) return (n / 1048576).toFixed(1) + ' MB';
            return Math.max(1, Math.round(n / 1024)) + ' KB';
        }
        function h(tag, cls, text) {
            var e = document.createElement(tag);
            if (cls) e.className = cls;
            if (text != null) e.textContent = text;
            return e;
        }
        function sq(s) { return "'" + String(s).replace(/'/g, "'\\''") + "'"; } // shell-safe quoting

        // ---- Toast + copy ----
        var toastEl = $('#toast'), toastT;
        function toast(t) {
            toastEl.textContent = t;
            toastEl.classList.add('on');
            clearTimeout(toastT);
            toastT = setTimeout(function () { toastEl.classList.remove('on'); }, 1800);
        }
        function copy(text, label) {
            function fallback() {
                var t = document.createElement('textarea'), ok = false;
                t.value = text; t.setAttribute('readonly', '');
                t.style.position = 'fixed'; t.style.opacity = '0';
                document.body.appendChild(t); t.select();
                try { ok = document.execCommand('copy'); } catch (e) { ok = false; }
                document.body.removeChild(t);
                toast(ok ? label + ' copied' : 'Copy failed');
            }
            if (navigator.clipboard && window.isSecureContext) {
                navigator.clipboard.writeText(text).then(function () { toast(label + ' copied'); }, fallback);
            } else fallback();
        }

        var motion = !(window.matchMedia && matchMedia('(prefers-reduced-motion: reduce)').matches);
        // "Decrypt" na epekto: unti-unting lumilitaw ang tunay na hash mula sa random hex
        function scramble(el) {
            if (!motion) return;
            var fin = el.textContent, t0 = null, hexs = '0123456789abcdef';
            function frame(t) {
                if (t0 === null) t0 = t;
                var p = Math.min(1, (t - t0) / 650), n = Math.floor(fin.length * p), out = fin.slice(0, n);
                for (var i = n; i < fin.length; i++) out += hexs.charAt(Math.floor(Math.random() * 16));
                el.textContent = p < 1 ? out : fin;
                if (p < 1) requestAnimationFrame(frame);
            }
            requestAnimationFrame(frame);
        }
        // Count-up ng stats (nagsisimula pagkatapos ng boot)
        function countUp() { $$('[data-count]').forEach(function (el) {
            var end = +el.getAttribute('data-count') || 0, size = el.getAttribute('data-fmt') === 'size', fin = el.textContent, t0 = null;
            if (!motion || !end) return;
            function frame(t) {
                if (t0 === null) t0 = t;
                var p = Math.min(1, (t - t0) / 1000), v = end * (1 - Math.pow(1 - p, 3));
                el.textContent = p < 1 ? (size ? fmtSize(Math.round(v)) : String(Math.round(v))) : fin;
                if (p < 1) requestAnimationFrame(frame);
            }
            requestAnimationFrame(frame);
        }); }
        var clk = $('#clock');
        if (clk) {
            var tick = function () { if (document.hidden) return; clk.textContent = new Date().toISOString().slice(11, 19) + ' UTC'; };
            tick(); setInterval(tick, 1000);
        }

        // Hindi pinapatakbo ang animation kapag nakatago ang tab (nakakatipid ng CPU/baterya)
        document.addEventListener('visibilitychange', function () { root.classList.toggle('idle', document.hidden); });

        // ---- Boot sequence (isang beses kada session; laktaw kapag reduced-motion o pag-click/pindot) ----
        (function () {
            var bootEl = $('#boot');
            if (!bootEl) { countUp(); return; }
            if (!root.classList.contains('booting')) { bootEl.remove(); countUp(); return; }
            var txt = $('#bootTxt'), ended = false, timer, i = 0;
            var lines = [
                ['$ relay connect --public', 'dim'],
                ['connecting... ok', 'ok'],
                ['verifying ' + cfg.n + (cfg.n === 1 ? ' object' : ' objects') + '... ok', 'ok'],
                ['sha-256 index ' + fmtSize(cfg.bytes) + ' ... ok', 'ok'],
                ['ready.', 'ok']
            ];
            function end() {
                if (ended) return;
                ended = true; clearTimeout(timer);
                bootEl.classList.add('off');
                root.classList.remove('booting');
                try { sessionStorage.setItem('pf.boot', '1'); } catch (e) { /* private mode */ }
                setTimeout(function () { if (bootEl.parentNode) bootEl.parentNode.removeChild(bootEl); }, 450);
                countUp();
            }
            function next() {
                if (ended) return;
                if (i >= lines.length) { timer = setTimeout(end, 240); return; }
                txt.appendChild(h('span', lines[i][1], lines[i][0] + '\n'));
                i++;
                timer = setTimeout(next, 170);
            }
            bootEl.addEventListener('pointerdown', end);
            document.addEventListener('keydown', function () { end(); }, { once: true });
            next();
        })();

        // ---- Theme ----
        var themeBtn = $('#theme');
        if (themeBtn) themeBtn.addEventListener('click', function () {
            var cur = root.getAttribute('data-theme') || (window.matchMedia && matchMedia('(prefers-color-scheme: light)').matches ? 'light' : 'dark');
            var next = cur === 'light' ? 'dark' : 'light';
            root.setAttribute('data-theme', next);
            store('pf.theme', next);
        });

        // ---- Listahan: search / sort / filter / view ----
        var list = $('#list'), rows = [], apply = function () {}, resetFilters = function () {};
        if (list) {
            rows = $$('.item', list).map(function (el) {
                var d = el.dataset;
                return { el: el, name: d.name, kind: d.kind, size: +d.size || 0, ts: +d.ts || 0, dl: +d.dl || 0, sha: d.sha || '' };
            });
            var q = $('#q'), sortSel = $('#sort'), countEl = $('#count'), none = $('#none');
            var state = { q: '', kind: 'all', sort: store('pf.sort') || 'new', view: store('pf.view') || 'list' };
            var cmp = {
                'new': function (a, b) { return b.ts - a.ts; },
                'old': function (a, b) { return a.ts - b.ts; },
                'az': function (a, b) { return a.name.localeCompare(b.name, undefined, { numeric: true }); },
                'za': function (a, b) { return b.name.localeCompare(a.name, undefined, { numeric: true }); },
                'big': function (a, b) { return b.size - a.size; },
                'small': function (a, b) { return a.size - b.size; },
                'dl': function (a, b) { return b.dl - a.dl || b.ts - a.ts; }
            };
            if (!cmp[state.sort]) state.sort = 'new';
            sortSel.value = state.sort;

            var sel = null;
            var pick = function (el, scroll) {
                if (sel) sel.classList.remove('sel');
                sel = el || null;
                if (sel) { sel.classList.add('sel'); if (scroll) sel.scrollIntoView({ block: 'nearest', behavior: motion ? 'smooth' : 'auto' }); }
            };
            var syncLegend = function () {};
            var first = true;
            apply = function () {
                var terms = state.q.trim().toLowerCase().split(/\s+/).filter(Boolean);
                var shown = 0, bytes = 0, prev = [];
                if (motion && !first) rows.forEach(function (r) { prev.push({ r: r, was: !r.el.hidden, box: r.el.hidden ? null : r.el.getBoundingClientRect() }); });
                var sorted = rows.slice().sort(cmp[state.sort]);
                if (sorted.some(function (r, i) { return list.children[i] !== r.el; })) sorted.forEach(function (r) { list.appendChild(r.el); });
                rows.forEach(function (r) {
                    var ok = (state.kind === 'all' || r.kind === state.kind) && terms.every(function (t) {
                        return r.name.indexOf(t) !== -1 || (t.length >= 6 && r.sha.indexOf(t) === 0); // puwede ring i-paste ang SHA-256 prefix
                    });
                    r.el.hidden = !ok;
                    if (ok) { shown++; bytes += r.size; }
                });
                none.hidden = shown > 0;
                countEl.textContent = shown + (shown === 1 ? ' file' : ' files') + (shown ? ' · ' + fmtSize(bytes) : '') +
                    (shown !== rows.length ? ' (filtered from ' + rows.length + ')' : '');
                if (motion && !first && rows.length <= 300) prev.forEach(function (p) {
                    if (p.r.el.hidden) return;
                    if (!p.was) { p.r.el.animate([{ opacity: 0, transform: 'translateY(10px) scale(.98)' }, { opacity: 1, transform: 'none' }], { duration: 280, easing: 'cubic-bezier(.2,.7,.2,1)' }); return; }
                    var nb = p.r.el.getBoundingClientRect(), dx = p.box.left - nb.left, dy = p.box.top - nb.top;
                    if (dx || dy) p.r.el.animate([{ transform: 'translate(' + dx + 'px,' + dy + 'px)' }, { transform: 'none' }], { duration: 340, easing: 'cubic-bezier(.2,.7,.2,1)' });
                });
                first = false;
                if (sel && sel.hidden) pick(null);
            };
            var setView = function (v) {
                state.view = v === 'grid' ? 'grid' : 'list';
                list.classList.toggle('grid', state.view === 'grid');
                $$('[data-view]').forEach(function (b) { b.setAttribute('aria-pressed', String(b.getAttribute('data-view') === state.view)); });
                store('pf.view', state.view);
            };
            var setKind = function (k) {
                state.kind = k;
                $$('.chip').forEach(function (c) { c.setAttribute('aria-pressed', String(c.getAttribute('data-kind') === k)); });
                syncLegend();
                apply();
            };
            resetFilters = function () { q.value = ''; state.q = ''; setKind('all'); };

            q.addEventListener('input', function () { state.q = q.value; apply(); });
            q.addEventListener('keydown', function (e) { if (e.key === 'Escape') { q.value = ''; state.q = ''; apply(); q.blur(); } });
            sortSel.addEventListener('change', function () { state.sort = cmp[sortSel.value] ? sortSel.value : 'new'; store('pf.sort', state.sort); apply(); });
            $$('.chip').forEach(function (c) { c.addEventListener('click', function () { setKind(c.getAttribute('data-kind')); }); });
            $$('[data-view]').forEach(function (b) { b.addEventListener('click', function () { setView(b.getAttribute('data-view')); }); });
            document.addEventListener('keydown', function (e) {
                var tag = (e.target && e.target.tagName) || '';
                if (e.key === '/' && !e.metaKey && !e.ctrlKey && !e.altKey && !/^(INPUT|TEXTAREA|SELECT)$/.test(tag)) { e.preventDefault(); q.focus(); q.select(); }
            });

            list.addEventListener('click', function (e) {
                var b = e.target.closest('[data-act]');
                if (!b) return;
                var li = b.closest('.item'), act = b.getAttribute('data-act'), d = li.dataset;
                var url = location.origin + '/relay/f/' + d.token;
                if (act === 'more') {
                    var det = $('.detail', li), open = det.hidden;
                    det.hidden = !open;
                    b.setAttribute('aria-expanded', String(open));
                    b.textContent = open ? 'Details ▴' : 'Details ▾';
                    li.classList.toggle('open', open);
                    if (open) { var hc = $('.kv code', li); if (hc) scramble(hc); }
                } else if (act === 'link') copy(url, 'Link');
                else if (act === 'sha') copy(d.sha, 'SHA-256');
                else if (act === 'curl') copy('curl -L -o ' + sq(d.file) + ' ' + sq(url + '/download'), 'curl command');
                else if (act === 'verify') copy('echo ' + sq(d.sha + '  ' + d.file) + ' | sha256sum -c', 'Verify command');
            });

            var raf = 0;
            list.addEventListener('pointermove', function (e) {
                var li = e.target.closest('.item');
                if (!li || raf) return;
                var x = e.clientX, y = e.clientY;
                raf = requestAnimationFrame(function () {
                    raf = 0;
                    var bx = li.getBoundingClientRect();
                    li.style.setProperty('--mx', (x - bx.left) + 'px');
                    li.style.setProperty('--my', (y - bx.top) + 'px');
                });
            });
            // ---- Storage donut (galing sa laki ng bawat uri; CSS transition lang, walang per-frame JS) ----
            var dEl = $('#donut'), lg = $('#legend');
            if (dEl && lg) {
                var NS = 'http://www.w3.org/2000/svg', tot = 0, by = {};
                rows.forEach(function (r) { by[r.kind] = (by[r.kind] || 0) + r.size; tot += r.size; });
                var ks = Object.keys(by).sort(function (a, b) { return by[b] - by[a]; });
                var svg = document.createElementNS(NS, 'svg'), cum = 0, segs = {}, cBig = $('.dc b', dEl), cSmall = $('.dc span', dEl);
                svg.setAttribute('viewBox', '0 0 42 42');
                svg.setAttribute('role', 'img');
                svg.setAttribute('aria-label', 'Storage used by file type');
                var tr = document.createElementNS(NS, 'circle');
                tr.setAttribute('class', 'dtrack'); tr.setAttribute('cx', '21'); tr.setAttribute('cy', '21'); tr.setAttribute('r', '15.9155');
                svg.appendChild(tr);
                var arcs = [];
                ks.forEach(function (k) {
                    var pct = tot ? by[k] / tot * 100 : 0, c = document.createElementNS(NS, 'circle');
                    c.setAttribute('class', 'dseg k-' + k);
                    c.setAttribute('cx', '21'); c.setAttribute('cy', '21'); c.setAttribute('r', '15.9155');
                    c.setAttribute('stroke-dasharray', '0 100');
                    c.setAttribute('stroke-dashoffset', String(100 - cum));
                    svg.appendChild(c); segs[k] = c;
                    arcs.push([c, Math.min(pct, Math.max(0.7, pct - (ks.length > 1 ? 0.8 : 0)))]);
                    cum += pct;
                    var li = h('li'), b = h('button', 'lg k-' + k);
                    b.type = 'button'; b.setAttribute('data-kind', k); b.setAttribute('aria-pressed', 'false');
                    b.appendChild(h('i'));
                    b.appendChild(h('span', null, (cfg.kl && cfg.kl[k]) || k));
                    b.appendChild(h('em', null, Math.round(pct) + '% · ' + fmtSize(by[k])));
                    li.appendChild(b); lg.appendChild(li);
                    var on = function () { svg.classList.add('hl'); segs[k].classList.add('on'); cBig.textContent = fmtSize(by[k]); cSmall.textContent = ((cfg.kl && cfg.kl[k]) || k); };
                    var off = function () { svg.classList.remove('hl'); segs[k].classList.remove('on'); cBig.textContent = fmtSize(tot); cSmall.textContent = rows.length + (rows.length === 1 ? ' file' : ' files'); };
                    b.addEventListener('mouseenter', on); b.addEventListener('mouseleave', off);
                    b.addEventListener('focus', on); b.addEventListener('blur', off);
                    b.addEventListener('click', function () { setKind(state.kind === k ? 'all' : k); });
                });
                dEl.insertBefore(svg, dEl.firstChild);
                cBig.textContent = fmtSize(tot);
                cSmall.textContent = rows.length + (rows.length === 1 ? ' file' : ' files');
                // Papasok ang mga arc pagkatapos ng boot/unang paint
                setTimeout(function () { arcs.forEach(function (a) { a[0].setAttribute('stroke-dasharray', a[1] + ' ' + (100 - a[1])); }); }, motion ? 380 : 0);
                syncLegend = function () {
                    $$('.lg', lg).forEach(function (b) { b.setAttribute('aria-pressed', String(b.getAttribute('data-kind') === state.kind)); });
                };
            }

            // ---- Download animation: progress ring -> check. Hindi hinaharangan ang totoong download. ----
            list.addEventListener('click', function (e) {
                var a = e.target.closest('a.btn');
                if (!a || !list.contains(a)) return;
                if (a.classList.contains('dl-run') || a.classList.contains('dl-done')) { e.preventDefault(); return; }
                var li = a.closest('.item');
                if (!motion) { toast('Download started'); return; }
                var html = a.innerHTML;
                a.style.minWidth = a.offsetWidth + 'px';
                a.classList.add('dl-run');
                a.textContent = '';
                a.appendChild(h('span', 'ring'));
                a.appendChild(document.createTextNode(' Downloading'));
                setTimeout(function () {
                    a.classList.remove('dl-run');
                    a.classList.add('dl-done');
                    a.textContent = '\u2713 Saved';
                    var r = rows.filter(function (x) { return x.el === li; })[0], span = li && li.querySelector('[title=Downloads]');
                    if (r && span) { r.dl++; li.dataset.dl = String(r.dl); span.textContent = '\u2193 ' + r.dl; }
                    setTimeout(function () { a.classList.remove('dl-done'); a.innerHTML = html; a.style.minWidth = ''; }, 1800);
                }, 1150);
            });

            // ---- Keyboard: j/k lipat, Enter download, c copy link, Esc alisin ang pili ----
            var visRows = function () { return $$('.item', list).filter(function (el) { return !el.hidden; }); };
            var dlOf = function (el) { return $('a.btn', el); };
            var linkOf = function (el) { return location.origin + '/relay/f/' + el.dataset.token; };
            document.addEventListener('keydown', function (e) {
                if (e.defaultPrevented || e.metaKey || e.ctrlKey || e.altKey) return;
                var cm = $('#cmdk');
                if (cm && !cm.hidden) return;
                if (/^(INPUT|TEXTAREA|SELECT|BUTTON|A|SUMMARY)$/.test((e.target && e.target.tagName) || '')) return;
                var k = e.key, v;
                if (k === 'j' || k === 'k') {
                    v = visRows();
                    if (!v.length) return;
                    var at = sel ? v.indexOf(sel) : -1;
                    at = k === 'j' ? Math.min(v.length - 1, at + 1) : Math.max(0, at === -1 ? 0 : at - 1);
                    pick(v[at], true); e.preventDefault();
                } else if (k === 'Enter' && sel && !sel.hidden) { e.preventDefault(); dlOf(sel).click(); }
                else if (k === 'c' && sel && !sel.hidden) { e.preventDefault(); copy(linkOf(sel), 'Link'); }
                else if (k === 'Escape' && sel) pick(null);
            });

            // ---- Command palette (Ctrl/Cmd+K, o ang ⌘K button sa phone) ----
            var cmdk = $('#cmdk');
            if (cmdk) (function () {
                var cin = $('#cmdkq'), cul = $('#cmdkl'), kbtn = $('#kbtn'), cmds = [], opts = [], cur = 0, back = null;
                var run = function (fn) { setTimeout(fn, 0); };
                var build = function () {
                    cmds = [];
                    var cmd = function (t, fn, hint) { cmds.push({ g: 'Commands', t: t, hint: hint || '', run: fn }); };
                    cmd('Toggle light / dark theme', function () { if (themeBtn) themeBtn.click(); });
                    cmd(state.view === 'grid' ? 'Switch to list view' : 'Switch to grid view', function () { setView(state.view === 'grid' ? 'list' : 'grid'); });
                    [['new', 'Newest'], ['old', 'Oldest'], ['az', 'Name A-Z'], ['za', 'Name Z-A'], ['big', 'Largest'], ['small', 'Smallest'], ['dl', 'Most downloaded']].forEach(function (s) {
                        cmd('Sort: ' + s[1], function () { sortSel.value = s[0]; state.sort = s[0]; store('pf.sort', s[0]); apply(); }, state.sort === s[0] ? 'current' : '');
                    });
                    cmd('Filter: All types', function () { setKind('all'); }, state.kind === 'all' ? 'current' : '');
                    $$('.chip').forEach(function (c) {
                        var kd = c.getAttribute('data-kind');
                        if (kd === 'all') return;
                        cmd('Filter: ' + c.firstChild.nodeValue, function () { setKind(kd); }, state.kind === kd ? 'current' : '');
                    });
                    cmd('Focus search', function () { q.focus(); q.select(); }, '/');
                    cmd('Clear search and filters', function () { resetFilters(); });
                    cmd('Verify a downloaded file', function () { var d = $('#verify'); if (d) { d.open = true; d.scrollIntoView({ behavior: motion ? 'smooth' : 'auto', block: 'center' }); } });
                    if ($('#addBtn')) cmd('Add files (upload)', function () { $('#addBtn').click(); });
                    rows.slice().sort(cmp['new']).forEach(function (r) { cmds.push({ g: 'Files', t: r.el.dataset.file, hint: fmtSize(r.size), kind: r.kind, ext: $('.ico', r.el).textContent, row: r }); });
                };
                var score = function (text, qs) {
                    var s = text.toLowerCase(), tot = 0;
                    for (var n = 0; n < qs.length; n++) {
                        var t = qs[n], i = s.indexOf(t);
                        if (i !== -1) { tot += i * 2 + s.length / 100; continue; }
                        var p = 0;
                        for (var j = 0; j < t.length; j++) { p = s.indexOf(t.charAt(j), p); if (p === -1) return -1; p++; }
                        tot += 1000 + p;
                    }
                    return tot;
                };
                var render = function () {
                    var qs = cin.value.trim().toLowerCase().split(/\s+/).filter(Boolean), out = [];
                    if (!qs.length) {
                        out = cmds.filter(function (c) { return c.g === 'Commands'; }).slice(0, 7).concat(cmds.filter(function (c) { return c.g === 'Files'; }).slice(0, 6));
                    } else {
                        cmds.forEach(function (c) { var s = score(c.t, qs); if (s >= 0) out.push({ c: c, s: s + (c.g === 'Files' ? 0.5 : 0) }); });
                        out.sort(function (a, b) { return a.s - b.s; });
                        out = out.slice(0, 40).map(function (o) { return o.c; });
                    }
                    cul.textContent = '';
                    opts = []; cur = 0;
                    var lastG = '';
                    out.forEach(function (c) {
                        if (c.g !== lastG) { lastG = c.g; var gh = h('li', 'gh', c.g); gh.setAttribute('role', 'presentation'); cul.appendChild(gh); }
                        var li = h('li');
                        li.setAttribute('role', 'option');
                        if (c.row) { var ci = h('span', 'ci k-' + c.kind, c.ext); li.appendChild(ci); }
                        else li.appendChild(h('span', 'ci', '>_'));
                        li.appendChild(h('span', 'cl', (c.row ? 'Download ' : '') + c.t));
                        if (c.hint) li.appendChild(h('span', 'ch', c.hint));
                        li._c = c; opts.push(li); cul.appendChild(li);
                    });
                    if (!opts.length) { var nil = h('li', 'nil', 'No results'); cul.appendChild(nil); }
                    mark(false);
                    cin.setAttribute('aria-expanded', 'true');
                };
                var mark = function (scroll) {
                    opts.forEach(function (o, i) { o.classList.toggle('on', i === cur); o.setAttribute('aria-selected', String(i === cur)); });
                    if (scroll && opts[cur]) opts[cur].scrollIntoView({ block: 'nearest' });
                };
                var open = function () {
                    back = document.activeElement;
                    cmdk.hidden = false; cin.value = '';
                    build(); render(); cin.focus();
                };
                var close = function () {
                    if (cmdk.hidden) return;
                    cmdk.hidden = true;
                    if (back && back.focus) try { back.focus(); } catch (e) { /* wala */ }
                };
                var exec = function (c, copyOnly) {
                    close();
                    if (c.row) {
                        run(function () {
                            pick(c.row.el, true);
                            if (copyOnly) copy(linkOf(c.row.el), 'Link'); else dlOf(c.row.el).click();
                        });
                    } else run(c.run);
                };
                cin.addEventListener('input', render);
                cin.addEventListener('keydown', function (e) {
                    if (e.key === 'ArrowDown') { e.preventDefault(); if (opts.length) { cur = (cur + 1) % opts.length; mark(true); } }
                    else if (e.key === 'ArrowUp') { e.preventDefault(); if (opts.length) { cur = (cur - 1 + opts.length) % opts.length; mark(true); } }
                    else if (e.key === 'Enter') { e.preventDefault(); if (opts[cur]) exec(opts[cur]._c, e.ctrlKey || e.metaKey); }
                    else if (e.key === 'Escape') { e.preventDefault(); close(); }
                    else if (e.key === 'Tab') e.preventDefault();
                });
                cul.addEventListener('click', function (e) { var li = e.target.closest('li'); if (li && li._c) exec(li._c); });
                cul.addEventListener('pointermove', function (e) {
                    var li = e.target.closest('li'), i = opts.indexOf(li);
                    if (i !== -1 && i !== cur) { cur = i; mark(false); }
                });
                cmdk.addEventListener('pointerdown', function (e) { if (e.target === cmdk) close(); });
                document.addEventListener('keydown', function (e) {
                    if ((e.ctrlKey || e.metaKey) && !e.altKey && !e.shiftKey && (e.key === 'k' || e.key === 'K')) { e.preventDefault(); if (cmdk.hidden) open(); else close(); }
                });
                if (kbtn) kbtn.addEventListener('click', open);
            })();
            setView(state.view);
            apply();
            setTimeout(function () { list.classList.add('settled'); }, 2600); // tapos na ang entrance, para hindi mag-restart kapag nag-sort

            // ---- Verify: kuwentahin ang SHA-256 ng file sa device (hindi ina-upload) at ihambing sa listahan ----
            var vf = $('#vf'), vres = $('#vres');
            if (vf) vf.addEventListener('change', function () {
                var f = vf.files && vf.files[0];
                if (!f) return;
                function out(t, cls) { vres.textContent = t; vres.className = 'vres ' + (cls || ''); }
                if (!(window.crypto && crypto.subtle)) return out('This browser cannot compute SHA-256 here (it needs HTTPS).', 'bad');
                if (f.size > 300 * 1048576) return out('That file is too large to hash in the browser (limit 300 MB).', 'bad');
                out('Hashing ' + f.name + '…');
                var fr = new FileReader();
                fr.onerror = function () { out('Could not read that file.', 'bad'); };
                fr.onload = function () {
                    crypto.subtle.digest('SHA-256', fr.result).then(function (buf) {
                        var hex = Array.prototype.map.call(new Uint8Array(buf), function (x) { return ('0' + x.toString(16)).slice(-2); }).join('');
                        var hit = rows.filter(function (r) { return r.sha === hex; })[0];
                        if (!hit) return out('✗ No listed file has this checksum: ' + hex, 'bad');
                        out('✓ Match: ' + hit.el.dataset.file, 'ok');
                        if (hit.el.hidden) resetFilters();
                        hit.el.scrollIntoView({ behavior: 'smooth', block: 'center' });
                        hit.el.classList.add('flash');
                        setTimeout(function () { hit.el.classList.remove('flash'); }, 2400);
                    }, function () { out('Could not compute the checksum.', 'bad'); });
                };
                fr.readAsArrayBuffer(f);
                vf.value = '';
            });
        }

        // ---- Upload (PIN + drag-and-drop + queue na may progress) ----
        if (cfg.upload) {
            var addBtn = $('#addBtn'), panel = $('#upPanel'), pin = $('#upPin'), fi = $('#upFiles'), qEl = $('#queue');
            var go = $('#upGo'), clr = $('#upClear'), msg = $('#upMsg'), rel = $('#upReload'), ov = $('#ov');
            var queue = [], busy = false, pinOk = false, okCount = 0, dragDepth = 0;

            var say = function (t, bad) { msg.textContent = t || ''; msg.className = 'msg' + (t ? (bad ? ' bad' : ' ok') : ''); };
            var openPanel = function (open) {
                panel.hidden = !open;
                addBtn.setAttribute('aria-expanded', String(open));
                if (open && !pin.value) pin.focus();
            };
            var setState = function (it, st, text) { it.st = st; it.stEl.textContent = text; it.li.setAttribute('data-st', st); };
            var sync = function () {
                var w = queue.filter(function (i) { return i.st === 'wait'; }).length;
                go.disabled = busy || !w;
                go.textContent = w ? '⬆ Upload ' + w + (w === 1 ? ' file' : ' files') : '⬆ Upload';
                clr.hidden = !queue.length || busy;
            };
            var send = function (url, file, done, prog) {
                var x = new XMLHttpRequest();
                x.open('POST', url);
                x.setRequestHeader('x-upload-pin', encodeURIComponent(pin.value));
                if (file) {
                    x.setRequestHeader('Content-Type', 'application/octet-stream');
                    x.setRequestHeader('x-filename', encodeURIComponent(file.name));
                    if (file.type) x.setRequestHeader('x-mime', file.type);
                    if (prog) x.upload.onprogress = function (e) { if (e.lengthComputable) prog(e.loaded / e.total); };
                }
                x.onerror = function () { done(0, { message: 'Network error. Please try again.' }); };
                x.onload = function () { var j = {}; try { j = JSON.parse(x.responseText); } catch (e) { /* hindi JSON */ } done(x.status, j); };
                x.send(file || null);
            };
            var stopAll = function (text) {
                busy = false; pinOk = false; sync(); say(text, true);
                if (okCount) rel.hidden = false;
            };
            var finish = function (fails) {
                busy = false; sync();
                if (!fails && okCount) {
                    say(okCount + (okCount === 1 ? ' file' : ' files') + ' uploaded.');
                    setTimeout(function () { location.reload(); }, 900);
                } else {
                    say(okCount + ' uploaded, ' + fails + ' failed.', true);
                    if (okCount) rel.hidden = false;
                }
            };
            var step = function (todo, k, fails) {
                if (k >= todo.length) return finish(fails);
                var it = todo[k];
                setState(it, 'up', '0%');
                say('Uploading ' + (k + 1) + ' of ' + todo.length + '…');
                send('/publicfiles/upload', it.file, function (s, j) {
                    if (s >= 200 && s < 300 && !(j && j.success === false)) {
                        okCount++; it.fill.style.width = '100%'; setState(it, 'ok', 'Done');
                        return step(todo, k + 1, fails);
                    }
                    var m = (j && j.message) || ('Failed (HTTP ' + s + ')');
                    setState(it, 'err', m);
                    if (s === 0 || s === 401 || s === 429) return stopAll(m); // PIN/lockout/network: itigil na
                    step(todo, k + 1, fails + 1);
                }, function (r) { var p = Math.round(r * 100); it.fill.style.width = p + '%'; it.stEl.textContent = p + '%'; });
            };
            var run = function () {
                var todo = queue.filter(function (i) { return i.st === 'wait'; });
                if (busy || !todo.length) return;
                if (!pin.value) { say('Enter the upload PIN.', true); pin.focus(); return; }
                busy = true; okCount = 0; sync(); say('Checking PIN…');
                send('/publicfiles/check', null, function (st, j) {
                    if (st !== 200) { busy = false; pinOk = false; sync(); return say((j && j.message) || 'Could not verify the PIN.', true); }
                    pinOk = true;
                    step(todo, 0, 0);
                });
            };
            var addFiles = function (fl) {
                var added = 0;
                Array.prototype.slice.call(fl || []).forEach(function (f) {
                    var dup = queue.some(function (i) { return i.file.name === f.name && i.file.size === f.size && i.file.lastModified === f.lastModified; });
                    if (dup) return;
                    var li = h('li', 'qi'), rm = h('button', 'ghost icon', '✕'), bar = h('div', 'bar'), fill = h('i'), stEl = h('span', 'qst', '');
                    rm.type = 'button';
                    rm.setAttribute('aria-label', 'Remove ' + f.name);
                    bar.appendChild(fill);
                    li.appendChild(h('span', 'qn', f.name));
                    li.appendChild(h('span', 'qs', fmtSize(f.size)));
                    li.appendChild(stEl);
                    li.appendChild(rm);
                    li.appendChild(bar);
                    var it = { file: f, li: li, fill: fill, stEl: stEl, st: 'wait' };
                    if (!f.size) setState(it, 'err', 'Empty file');
                    else if (f.size > cfg.max) setState(it, 'err', 'Too large (max ' + fmtSize(cfg.max) + ')');
                    else setState(it, 'wait', 'Waiting');
                    rm.addEventListener('click', function () {
                        if (it.st === 'up') return;
                        queue.splice(queue.indexOf(it), 1);
                        li.remove();
                        sync();
                    });
                    queue.push(it);
                    qEl.appendChild(li);
                    added++;
                });
                if (!added) return;
                openPanel(true);
                sync();
                if (pinOk && pin.value && !busy) run();
                else {
                    say(added + (added === 1 ? ' file' : ' files') + ' ready. ' + (pin.value ? 'Press Upload.' : 'Enter the upload PIN, then press Upload.'));
                    if (!pin.value) pin.focus();
                }
            };

            addBtn.addEventListener('click', function () { openPanel(panel.hidden); });
            pin.addEventListener('input', function () { pinOk = false; });
            pin.addEventListener('keydown', function (e) { if (e.key === 'Enter') { e.preventDefault(); run(); } });
            go.addEventListener('click', run);
            clr.addEventListener('click', function () {
                queue = queue.filter(function (i) { if (i.st === 'up') return true; i.li.remove(); return false; });
                say(''); sync();
            });
            rel.addEventListener('click', function () { location.reload(); });
            fi.addEventListener('change', function () { addFiles(fi.files); fi.value = ''; });

            // Drag-and-drop sa buong page
            var hasFiles = function (e) {
                var t = e.dataTransfer && e.dataTransfer.types;
                if (!t) return false;
                for (var i = 0; i < t.length; i++) if (t[i] === 'Files') return true;
                return false;
            };
            window.addEventListener('dragenter', function (e) { if (!hasFiles(e)) return; e.preventDefault(); dragDepth++; ov.hidden = false; });
            window.addEventListener('dragover', function (e) { if (!hasFiles(e)) return; e.preventDefault(); e.dataTransfer.dropEffect = 'copy'; });
            window.addEventListener('dragleave', function (e) { if (!hasFiles(e)) return; dragDepth = Math.max(0, dragDepth - 1); if (!dragDepth) ov.hidden = true; });
            window.addEventListener('drop', function (e) { if (!hasFiles(e)) return; e.preventDefault(); dragDepth = 0; ov.hidden = true; addFiles(e.dataTransfer.files); });
            window.addEventListener('beforeunload', function (e) { if (busy) { e.preventDefault(); e.returnValue = ''; } });
            sync();
        }
    }

    function listPage(items, noDb, canUpload) {
        const counts = {};
        let totalBytes = 0, totalDl = 0;
        items.forEach((f) => {
            f._kind = fileKind(f.name);
            counts[f._kind] = (counts[f._kind] || 0) + 1;
            totalBytes += Number(f.size) || 0;
            totalDl += Number(f.downloads) || 0;
        });
        const maxSize = Math.max(1, ...items.map((f) => Number(f.size) || 0));
        const fx = !noDb && items.length > 0;
        const rows = items.map((f, idx) => {
            const kind = f._kind, ext = fileExt(f.name);
            const when = new Date(f.created_at), okDate = !isNaN(when.getTime()); // iwas toISOString() error kapag sira ang petsa
            const day = okDate ? when.toISOString().slice(0, 10) : '';
            const dls = Number(f.downloads) || 0;
            const sha = /^[0-9a-f]{64}$/.test(String(f.sha256 || '')) ? String(f.sha256) : '';
            const tok = esc(f.share_token);
            return `<li class="item k-${kind}" style="--i:${Math.min(idx, 14)}" data-kind="${kind}" data-name="${esc(String(f.name).toLowerCase())}" data-file="${esc(f.name)}" data-size="${Number(f.size) || 0}" data-ts="${okDate ? when.getTime() : 0}" data-dl="${dls}" data-sha="${sha}" data-token="${tok}">
<div class="main"><div class="ico" aria-hidden="true">${esc((ext || 'file').toUpperCase().slice(0, 4))}</div>
<div class="info"><div class="nm">${esc(f.name)}</div>
<div class="meta"><span>${esc(sizeText(f.size))}</span>${day ? `<span title="${esc(when.toISOString())}">${day}</span>` : ''}<span title="Downloads">↓ ${dls}</span>${sha ? `<span class="hash" title="SHA-256 ${sha}">#${sha.slice(0, 10)}</span>` : ''}</div>
<div class="sbar" title="${Math.max(2, Math.round((Number(f.size) || 0) / maxSize * 100))}% of the largest file" aria-hidden="true"><i style="--w:${Math.max(2, Math.round((Number(f.size) || 0) / maxSize * 100))}%"></i></div></div>
<div class="acts"><button class="ghost" type="button" data-act="more" aria-expanded="false" aria-label="Details for ${esc(f.name)}">Details ▾</button>
<a class="btn" href="/relay/f/${tok}/download" download="${esc(f.name)}">⬇ Download</a></div></div>
<div class="detail" hidden>${sha ? `<div class="kv"><span>SHA-256</span><code>${sha}</code></div>` : ''}
<div class="btns"><button class="ghost" type="button" data-act="link">Copy link</button>${sha ? '<button class="ghost" type="button" data-act="sha">Copy SHA-256</button><button class="ghost" type="button" data-act="verify">Copy verify command</button>' : ''}<button class="ghost" type="button" data-act="curl">Copy curl</button></div></div></li>`;
        });

        const chipKinds = KINDS.filter((k) => counts[k[0]]).map((k) => [k[0], k[1]]);
        if (counts.other) chipKinds.push(['other', 'Other']);
        const chipsHtml = chipKinds.length > 1
            ? `<div class="chips" id="chips" role="group" aria-label="Filter by type"><button class="chip" type="button" data-kind="all" aria-pressed="true">All<i>${items.length}</i></button>${chipKinds.map((k) => `<button class="chip" type="button" data-kind="${k[0]}" aria-pressed="false">${esc(k[1])}<i>${counts[k[0]]}</i></button>`).join('')}</div>`
            : '';

        const stats = items.length
            ? `<div class="stats"><div class="stat"><b data-count="${items.length}">${items.length}</b><span>Files</span></div><div class="stat"><b data-count="${totalBytes}" data-fmt="size">${esc(sizeText(totalBytes))}</b><span>Total size</span></div><div class="stat"><b data-count="${totalDl}">${totalDl}</b><span>Downloads</span></div></div>`
            : '';

        const storeHtml = fx ? '<section class="store" id="store" aria-label="Storage by file type"><div class="donut" id="donut"><div class="dc"><b></b><span></span></div></div><ul class="legend" id="legend"></ul></section>' : '';
        const paletteHtml = fx ? '<div class="cmdk" id="cmdk" hidden role="dialog" aria-modal="true" aria-label="Command palette"><div class="cmdk-box"><div class="cmdk-in"><span aria-hidden="true">&gt;</span><input id="cmdkq" type="text" placeholder="Type a command or file name..." autocomplete="off" autocapitalize="off" spellcheck="false" role="combobox" aria-controls="cmdkl" aria-label="Command palette search"><kbd>Esc</kbd></div><ul id="cmdkl" role="listbox" aria-label="Results"></ul><div class="cmdk-ft"><kbd>&uarr;</kbd><kbd>&darr;</kbd> move &middot; <kbd>Enter</kbd> run &middot; <kbd>Ctrl</kbd><kbd>Enter</kbd> copy link</div></div></div>' : '';
        const bootHtml = fx ? '<div class="boot" id="boot" aria-hidden="true"><pre id="bootTxt"></pre><span class="bskip">tap or press any key to skip</span></div>' : '';
        const kl = {};
        KINDS.forEach((k) => { kl[k[0]] = k[1]; });
        kl.other = 'Other';
        const upload = canUpload ? `<section class="panel" id="upPanel" hidden>
<label class="f">Upload PIN<input id="upPin" type="password" autocomplete="off"${PIN_NUMERIC ? ' inputmode="numeric"' : ''} placeholder="Enter the upload PIN"></label>
<label class="drop" for="upFiles"><strong>Drop files here</strong><span>or click to browse · up to ${esc(sizeText(PUB_MAX))} each</span><input class="sr" id="upFiles" type="file" multiple></label>
<ul class="queue" id="queue"></ul>
<div class="row"><button class="btn" id="upGo" type="button" disabled>⬆ Upload</button><button class="ghost" id="upClear" type="button" hidden>Clear</button><button class="ghost" id="upReload" type="button" hidden>Refresh list</button><div class="msg" id="upMsg" role="status"></div></div></section>` : '';

        let content;
        if (noDb) content = '<p class="empty">The file list is not available right now. Please try again later.</p>';
        else if (!items.length) content = '<p class="empty">There are no public files yet.</p>';
        else content = `<div class="tools">
<div class="search"><svg class="mag" viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true"><circle cx="11" cy="11" r="7"/><path d="m20 20-3.5-3.5"/></svg><input id="q" type="search" placeholder="Search name or SHA-256…" aria-label="Search files" autocomplete="off"><kbd>/</kbd></div>
<select id="sort" aria-label="Sort files"><option value="new">Newest</option><option value="old">Oldest</option><option value="az">Name A–Z</option><option value="za">Name Z–A</option><option value="big">Largest</option><option value="small">Smallest</option><option value="dl">Most downloaded</option></select>
<div class="seg" role="group" aria-label="Layout"><button type="button" data-view="list" aria-pressed="true">List</button><button type="button" data-view="grid" aria-pressed="false">Grid</button></div></div>
${chipsHtml}
<p class="count" id="count" aria-live="polite"></p>
<ul class="list" id="list">${rows.join('\n')}</ul>
<p class="empty" id="none" hidden>No files match your search.</p>
<details class="panel" id="verify"><summary>🔍 Verify a downloaded file</summary><p class="hint">Pick a file from your device. Its SHA-256 is computed locally in your browser (nothing is uploaded) and compared with this list.</p><input id="vf" type="file"><div class="vres" id="vres" role="status"></div></details>
<p class="foot"><span class="kb"><kbd>/</kbd> search <kbd>Ctrl</kbd><kbd>K</kbd> commands <kbd>j</kbd><kbd>k</kbd> move <kbd>Enter</kbd> download <kbd>c</kbd> copy link · </span>Files are always sent as attachments · verify with <code>sha256sum</code></p>`;

        const cfg = JSON.stringify({ max: PUB_MAX, upload: !!canUpload, n: items.length, bytes: totalBytes, kl }).replace(/</g, '\\u003c');
        return `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex,nofollow"><meta name="color-scheme" content="dark light">
<title>Public Files</title>
<script>try{var t=localStorage.getItem('pf.theme');if(t==='light'||t==='dark')document.documentElement.setAttribute('data-theme',t)}catch(e){}</script>
${fx ? "<script>try{var d=document.documentElement;if(!sessionStorage.getItem('pf.boot')&&!(window.matchMedia&&matchMedia('(prefers-reduced-motion: reduce)').matches)){d.classList.add('booting');setTimeout(function(){d.classList.remove('booting')},3200)}}catch(e){}</script>" : ''}
<style>${PAGE_CSS}${FX_CSS}</style></head>
<body><main>
<div class="status"><span class="live"></span><b>LIVE</b><i class="sep"></i><span>relay/publicfiles</span><i class="sep"></i><span id="clock">--:--:-- UTC</span><i class="sep hide-sm"></i><span class="hide-sm">attachment-only · SHA-256</span></div>
<header class="head"><div><h1><svg class="logo" viewBox="0 0 24 24" width="28" height="28" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linejoin="round" aria-hidden="true"><path d="M12 2.5 20.5 7v10L12 21.5 3.5 17V7z"/><path d="M12 12 3.5 7M12 12l8.5-5M12 12v9.5"/></svg><span class="g">Public Files</span></h1><p class="prompt" aria-hidden="true"><span class="ps">$</span><span class="t">ls ./public --sha256 --verify</span><i class="cur"></i></p><p class="sub">Free to download. No login needed. Every file lists its SHA-256 checksum so you can verify it.</p></div>
<div class="hact">${fx ? '<button class="ghost icon" id="kbtn" type="button" aria-label="Open command palette" title="Commands (Ctrl/Cmd+K)">&#8984;K</button>' : ''}<button class="ghost icon" id="theme" type="button" aria-label="Toggle light or dark theme" title="Toggle theme"><svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><circle cx="12" cy="12" r="8"/><path d="M12 4a8 8 0 0 1 0 16z" fill="currentColor"/></svg></button>${canUpload ? '<button class="btn" id="addBtn" type="button" aria-expanded="false">＋ Add files</button>' : ''}</div></header>
${stats}
${storeHtml}
${upload}
${content}
</main>
${bootHtml}
${paletteHtml}
<div class="toast" id="toast" role="status" aria-live="polite"></div>
${canUpload ? '<div class="ov" id="ov" hidden><div>⬆ Drop files to upload</div></div>' : ''}
<script>(${clientMain.toString()})(${cfg});</script>
</body></html>`;
    }
    app.get('/publicfiles', rateLimit('file-share-public-list', 240, 60 * 60 * 1000), async (req, res) => {
        res.set({ 'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex, nofollow' });
        try {
            if (!(await ensureSchema())) return res.type('html').send(listPage([], true, false));
            const r = await queryWithRetry(getPool(), `SELECT name, size, sha256, share_token, downloads, created_at FROM relay_files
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
