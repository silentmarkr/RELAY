// app-support.js (RELAY)
// -----------------------------------------------------------------------------
// Validation para sa PUBLIC "Report a bug" ng mga companion app (hal. ShiftPay): walang API key at walang
// registered device, kaya BAWAT field ay tinitingnan at nililimitahan dito bago ma-save. Walang express/pg dito
// para madaling i-test (tingnan ang test/app-support.test.js).
//
// Ang mga screenshot ay dumarating bilang base64 sa loob ng JSON. Hindi pinagkakatiwalaan ang sinasabi ng client
// na "mime": binabasa ang unang bytes ng mismong file (JPEG / PNG / WebP lang). Kaya hindi makakapag-upload ng
// HTML/SVG/script na may pekeng .png.
// -----------------------------------------------------------------------------
'use strict';

const APP_TICKET_MAX_IMAGES = 3;
const APP_TICKET_MAX_IMAGE_BYTES = 900 * 1024; // bawat larawan, pagkatapos i-decode
const APP_TICKET_APP_ID_RE = /^[a-z0-9_]{1,40}$/;
const APP_TICKET_DEVICE_ID_RE = /^[A-Za-z0-9_-]{8,64}$/;
const APP_TICKET_ID_RE = /^[A-Za-z0-9_-]{4,80}$/;

function clamp(value, max) {
    return (typeof value === 'string' ? value : '').replace(/\u0000/g, '').trim().slice(0, max);
}

// Ibinabalik ang tunay na uri ng larawan base sa unang bytes, o null kung hindi suportado.
function sniffImage(buf) {
    if (!Buffer.isBuffer(buf) || buf.length < 12) return null;
    if (buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) return 'image/jpeg';
    if (buf.length >= 8 && buf.readUInt32BE(0) === 0x89504e47 && buf.readUInt32BE(4) === 0x0d0a1a0a) return 'image/png';
    if (buf.toString('ascii', 0, 4) === 'RIFF' && buf.toString('ascii', 8, 12) === 'WEBP') return 'image/webp';
    return null;
}

function sanitizeDiagnostics(raw) {
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null;
    const out = {};
    let count = 0;
    for (const [k, v] of Object.entries(raw)) {
        if (count >= 12) break;
        const key = String(k).replace(/[^A-Za-z0-9_ .-]/g, '').slice(0, 40);
        if (!key) continue;
        if (typeof v === 'string') out[key] = v.slice(0, 200);
        else if (typeof v === 'number' && Number.isFinite(v)) out[key] = v;
        else if (typeof v === 'boolean') out[key] = v;
        else continue;
        count++;
    }
    return count ? out : null;
}

// body = req.body. Ibinabalik { ok:true, appId, deviceId, ticket, images:[{mime,buffer}] } o { ok:false, status, message }.
function parseAppTicket(body) {
    const fail = (message, code, status = 400) => ({ ok: false, status, code, message });
    if (!body || typeof body !== 'object' || Array.isArray(body)) return fail('The request was not understood.', 'BAD_REQUEST');
    const appId = String(body.appId || '').trim();
    if (!APP_TICKET_APP_ID_RE.test(appId)) return fail('Unknown app.', 'BAD_APP');
    const deviceId = String(body.deviceId || '').trim();
    if (!APP_TICKET_DEVICE_ID_RE.test(deviceId)) return fail('Invalid device id.', 'BAD_DEVICE');
    const t = body.ticket;
    if (!t || typeof t !== 'object' || Array.isArray(t)) return fail('The ticket is missing.', 'BAD_TICKET');
    const id = String(t.id === undefined || t.id === null ? '' : t.id).trim();
    if (!APP_TICKET_ID_RE.test(id)) return fail('Invalid ticket id.', 'BAD_TICKET');
    const message = clamp(t.message, 4000);
    if (message.length < 5) return fail('Please describe the problem (at least 5 characters).', 'MSG_SHORT');
    const firstLine = message.split(/\r?\n/).find((l) => l.trim()) || '';
    const subject = clamp(t.subject, 150) || (firstLine.slice(0, 80) + (firstLine.length > 80 ? '…' : ''));
    const contact = clamp(t.contact, 120) || null;
    const diagnostics = sanitizeDiagnostics(t.diagnostics);
    let createdAt = new Date(t.createdAt);
    if (Number.isNaN(createdAt.getTime()) || createdAt.getTime() > Date.now() + 24 * 3600 * 1000) createdAt = new Date();

    const rawImages = Array.isArray(t.images) ? t.images : [];
    if (rawImages.length > APP_TICKET_MAX_IMAGES) return fail(`You attached ${rawImages.length} photos; the limit is ${APP_TICKET_MAX_IMAGES}.`, 'TOO_MANY_PHOTOS');
    const images = [];
    for (let n = 0; n < rawImages.length; n++) {
        const item = rawImages[n];
        const b64 = typeof item === 'string' ? item : (item && typeof item.data === 'string' ? item.data : '');
        const clean = b64.replace(/^data:[^;,]*;base64,/, '').replace(/\s+/g, '');
        const maxB64 = Math.ceil(APP_TICKET_MAX_IMAGE_BYTES * 4 / 3) + 8;
        if (clean.length > maxB64) return fail(`Photo ${n + 1} is too large (limit ${Math.round(APP_TICKET_MAX_IMAGE_BYTES / 1024)} KB).`, 'PHOTO_TOO_LARGE', 413);
        if (!clean || !/^[A-Za-z0-9+/]+={0,2}$/.test(clean)) return fail(`Photo ${n + 1} is damaged or not a valid image.`, 'PHOTO_INVALID');
        const buffer = Buffer.from(clean, 'base64');
        if (buffer.length > APP_TICKET_MAX_IMAGE_BYTES) return fail(`Photo ${n + 1} is ${Math.round(buffer.length / 1024)} KB; the limit is ${Math.round(APP_TICKET_MAX_IMAGE_BYTES / 1024)} KB.`, 'PHOTO_TOO_LARGE', 413);
        const mime = sniffImage(buffer);
        if (!mime) return fail(`Photo ${n + 1} is not a JPEG, PNG or WebP image.`, 'PHOTO_TYPE');
        images.push({ mime, buffer });
    }
    return {
        ok: true,
        appId,
        deviceId,
        ticket: { id, subject: subject || 'App bug report', message, contact, diagnostics, createdAt },
        images
    };
}

module.exports = { parseAppTicket, sniffImage, APP_TICKET_MAX_IMAGES, APP_TICKET_MAX_IMAGE_BYTES };
