'use strict';
/**
 * PUBLIC LEGAL PAGES — walang login.
 *
 *   GET /terms    Terms of Service
 *   GET /privacy  Privacy Policy (Data Privacy Act of 2012, RA 10173)
 *   GET /refund   Refund and Cancellation Policy   (alias: /refund-policy)
 *
 * Server-rendered, walang JavaScript at walang external resource. Ang pangalan ng negosyo, email, telepono at address
 * ay GALING SA ENV (parehong OMNIPOS_PUBLIC_* na ginagamit ng /pricing). Ang refund policy ay puwedeng palitan gamit ang
 * OMNIPOS_PUBLIC_REFUND_POLICY; kapag walang naka-set, ginagamit ang DEFAULT_REFUND_POLICY sa ibaba.
 * Mga draft ito na nakabatay sa kung paano talaga gumagana ang OmniPOS/RELAY — ipabasa sa abogado bago i-publish nang pormal.
 */
const { publicBusinessInfo } = require('./public-pricing');

const DEFAULT_REFUND_POLICY = [
    'One-time modules and themes are digital products that are activated on your installation right after payment, so they are not refundable once activated, except when we charged you twice, charged the wrong amount, or the item you paid for was not delivered and we cannot fix it.',
    'Subscriptions (monthly or yearly) can be cancelled any time and stay active until the end of the period you already paid for. We do not refund the unused part of a period that has already started.',
    'Omni Tokens that have already been spent (Cloud Backup fees, AI credits and similar) are not refundable. Unused token balance of a mistaken purchase can be reviewed within 7 days of payment.',
    'To request a refund, send a Support Ticket from Help in OmniPOS or email us with your installation ID, payment reference and reason. Approved refunds are returned to the original payment method (GCash, Maya, online banking or QR Ph) and may take several business days to appear.'
].join(' ');

const LAST_UPDATED = '1 December 2026';

function esc(s) {
    return String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

function who(info) {
    const name = info.name || 'OmniPOS';
    const lines = [];
    if (info.email) lines.push(`Email: <a href="mailto:${esc(info.email)}">${esc(info.email)}</a>`);
    if (info.phone) lines.push(`Phone: ${esc(info.phone)}`);
    if (info.address) lines.push(`Address: ${esc(info.address)}`);
    return { name, contact: lines.length ? lines.join('<br>') : 'Use Help &gt; Support Ticket inside OmniPOS.' };
}

function termsBody(info) {
    const w = who(info);
    return `
<p>These Terms of Service ("Terms") govern your use of OmniPOS, its companion apps and the online services that support them (together, the "Service"), provided by <b>${esc(w.name)}</b> ("we", "us"). By installing, activating or paying for the Service you agree to these Terms.</p>
<h2>1. The Service</h2>
<p>OmniPOS is point-of-sale and business management software. Some features are included, some are paid modules or themes (one-time payment), and some are subscriptions (monthly or yearly), Cloud Backup, or AI credits. What is available and its current price is shown on our <a href="/pricing">pricing page</a> and at checkout inside OmniPOS. The amount shown at checkout is the amount charged.</p>
<h2>2. Licence</h2>
<p>We grant you a non-exclusive, non-transferable licence to use OmniPOS for your own business on the installations you activated. You may not resell, sub-licence, copy, reverse engineer, or bypass licence, activation or integrity checks of the Service, except where the law does not allow this restriction.</p>
<h2>3. Accounts, installations and keys</h2>
<p>Activation is tied to your installation. You are responsible for keeping your device, admin passwords, passkeys and licence keys safe and for everything done with them. Tell us promptly if you think they were exposed.</p>
<h2>4. Payments</h2>
<p>Payments are made inside OmniPOS and processed by our payment providers (such as PayMongo) using GCash, Maya, online banking or QR Ph. We do not see or store your full card or e-wallet credentials. Prices are in Philippine pesos (PHP) and may change; a change does not affect a period you already paid for.</p>
<h2>5. One-time modules, subscriptions and tokens</h2>
<ul>
<li><b>One-time modules and themes</b> are paid once and stay unlocked for the installation they were bought for.</li>
<li><b>Subscriptions</b> run for 30 days (monthly) or 365 days (yearly). When a subscription is not renewed, the subscribed feature pauses after a short grace period until you renew.</li>
<li><b>Omni Tokens</b> (1 token = &#8369;1) are a prepaid balance used for Cloud Backup and AI credits. Tokens have no cash value and are not transferable.</li>
<li><b>Cloud Backup</b> data of an account that stays unpaid may be removed after the retention period shown in the app.</li>
<li>Features marked "Coming soon" or "not available yet" cannot be purchased or used until released.</li>
</ul>
<h2>6. Refunds</h2>
<p>See our <a href="/refund">Refund and Cancellation Policy</a>.</p>
<h2>7. Your data and your responsibilities</h2>
<p>Your store data (products, sales, customers, staff and so on) belongs to you. You are responsible for its accuracy, for keeping backups, for complying with the laws that apply to your business (including taxes and BIR requirements), and for having the right to enter any personal data of your customers and staff. See our <a href="/privacy">Privacy Policy</a>.</p>
<h2>8. Acceptable use</h2>
<p>Do not use the Service for anything unlawful, to attack or overload our systems, to access data that is not yours, or to resell or share paid features without our permission. We may suspend a licence that is used this way.</p>
<h2>9. AI features</h2>
<p>AI answers are generated automatically and can be wrong or incomplete. Check them before you rely on them for business, tax or legal decisions. Questions you send to the AI Assistant are processed by our AI provider to produce the answer.</p>
<h2>10. Availability and changes</h2>
<p>We work to keep the Service running but do not promise it will always be uninterrupted or error-free. We may update, change or discontinue features, and we may update these Terms; the date below shows the latest version. Continued use after a change means you accept it.</p>
<h2>11. Liability</h2>
<p>To the extent allowed by law, the Service is provided "as is" and our total liability for any claim is limited to the amount you paid us for the Service in the 3 months before the claim. We are not liable for indirect losses such as lost profit or lost data, so please keep your own backups. Nothing here limits rights you have under Philippine consumer law that cannot be waived.</p>
<h2>12. Governing law</h2>
<p>These Terms are governed by the laws of the Republic of the Philippines.</p>
<h2>13. Contact</h2>
<p>${w.contact}</p>`;
}

function privacyBody(info) {
    const w = who(info);
    return `
<p>This Privacy Policy explains how <b>${esc(w.name)}</b> ("we", "us") handles personal information when you use OmniPOS and its online services. We follow the Philippine Data Privacy Act of 2012 (Republic Act No. 10173) and its rules.</p>
<h2>1. What we collect</h2>
<ul>
<li><b>Licence and installation data:</b> installation ID, device and app version, activation and licence status, feature purchases and payment references.</li>
<li><b>Contact details you give us:</b> name, email or phone when you send a Support Ticket or contact us.</li>
<li><b>Payment data:</b> payments are processed by our payment providers (such as PayMongo). We receive the payment status, amount and reference, not your full card or e-wallet credentials.</li>
<li><b>Optional cloud data:</b> if you turn on Cloud Backup, remote operations, marketplace sync or similar features, the store data you choose to sync is sent to our servers so the feature can work.</li>
<li><b>AI questions:</b> if you use the AI Assistant, your question and the store information needed to answer it are sent to our AI provider.</li>
<li><b>Technical data:</b> IP address and basic logs used for security, abuse prevention and fixing problems.</li>
</ul>
<p>Your store's day-to-day data (sales, products, customers, staff) is kept on your own installation. We only receive the parts that you turn on to sync.</p>
<h2>2. Why we use it</h2>
<p>To activate and secure your licence, deliver the features you bought, process payments and refunds, run Cloud Backup and sync, answer support requests, prevent fraud and abuse, and improve reliability. We do not sell your personal information.</p>
<h2>3. Who we share it with</h2>
<p>Only with service providers that help us run the Service, such as hosting and database providers, payment processors, AI providers and email delivery, each only for the purpose above; and when required by law or a valid legal order.</p>
<h2>4. Customers and staff data in your store</h2>
<p>If you enter personal data of your own customers or staff into OmniPOS, you decide why and how it is used, and you are responsible for having a lawful basis and for informing them. When we process that data for you (for example in a backup), we do it only to provide the feature.</p>
<h2>5. Retention</h2>
<p>We keep data only as long as needed for the purposes above, for legal, tax and accounting needs, or to resolve disputes. Cloud Backup data of an unpaid account may be deleted after the retention period shown in the app.</p>
<h2>6. Security</h2>
<p>We use reasonable organisational, technical and physical safeguards, including access control, encrypted connections and integrity checks. No system is perfectly secure; tell us right away if you suspect a problem.</p>
<h2>7. Your rights</h2>
<p>Under the Data Privacy Act you may ask to be informed, to access, correct or object to the processing of your personal data, to request erasure or blocking where allowed, to data portability, and to file a complaint with the National Privacy Commission (privacy.gov.ph). To use these rights, contact us below.</p>
<h2>8. Children</h2>
<p>The Service is for businesses and is not directed to children.</p>
<h2>9. Changes</h2>
<p>We may update this policy; the date below shows the latest version.</p>
<h2>10. Contact</h2>
<p>${w.contact}</p>`;
}

function refundBody(info) {
    const w = who(info);
    const text = info.refundPolicy || DEFAULT_REFUND_POLICY;
    const paras = String(text).split(/\n{1,}/).map((p) => p.trim()).filter(Boolean);
    const sentences = paras.length === 1 ? paras[0].split(/(?<=\.)\s+(?=[A-Z])/) : paras;
    return `
<p>This policy applies to purchases made inside OmniPOS from <b>${esc(w.name)}</b>.</p>
<ul>${sentences.map((s) => `<li>${esc(s)}</li>`).join('')}</ul>
<h2>Contact</h2>
<p>${w.contact}</p>
<p>See also our <a href="/terms">Terms of Service</a> and <a href="/privacy">Privacy Policy</a>.</p>`;
}

const PAGES = {
    terms: { title: 'Terms of Service', body: termsBody },
    privacy: { title: 'Privacy Policy', body: privacyBody },
    refund: { title: 'Refund and Cancellation Policy', body: refundBody }
};

const CSS = ':root{--bg:#f5f7fb;--card:#fff;--text:#0f1b2d;--muted:#5b6b82;--line:#e1e7f0;--brand:#1f6feb}' +
    '@media (prefers-color-scheme:dark){:root{--bg:#0a1424;--card:#111f36;--text:#e8eefb;--muted:#9fb0cc;--line:#223253;--brand:#5da0ff}}' +
    '*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:16px/1.6 system-ui,-apple-system,Segoe UI,Roboto,Arial,sans-serif;-webkit-text-size-adjust:100%}' +
    'header{background:linear-gradient(135deg,#0b1b34,#12407f);color:#fff;padding:26px 0 20px}.wrap{max-width:820px;margin:0 auto;padding:0 16px}' +
    'header h1{margin:0 0 4px;font-size:clamp(24px,5vw,34px);line-height:1.15}header p{margin:0;color:#cfe0ff;font-size:14px}' +
    'nav{display:flex;flex-wrap:wrap;gap:6px 14px;margin-top:12px;font-size:14px}nav a{color:#fff;opacity:.85;text-decoration:none}nav a.on{opacity:1;text-decoration:underline}' +
    'main{padding:8px 0 40px}.card{background:var(--card);border:1px solid var(--line);border-radius:16px;padding:6px 20px 18px;margin-top:20px}' +
    'h2{font-size:18px;margin:22px 0 6px}p,li{color:var(--text)}li{margin:4px 0}a{color:var(--brand)}footer{color:var(--muted);font-size:13px;padding:0 0 40px}';

function renderPage(key, info) {
    const p = PAGES[key];
    const name = (info && info.name) || 'OmniPOS';
    const nav = [['/pricing', 'Pricing', ''], ['/terms', 'Terms', 'terms'], ['/privacy', 'Privacy', 'privacy'], ['/refund', 'Refunds', 'refund']]
        .map(([href, label, k]) => `<a href="${href}"${k === key ? ' class="on"' : ''}>${label}</a>`).join('');
    return `<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>${esc(p.title)} — ${esc(name)}</title>
<meta name="description" content="${esc(p.title)} for ${esc(name)}.">
<meta name="color-scheme" content="light dark"><meta name="theme-color" content="#0b1b34">
<style>${CSS}</style></head>
<body><header><div class="wrap"><h1>${esc(p.title)}</h1><p>${esc(name)} · Last updated ${LAST_UPDATED}</p><nav>${nav}</nav></div></header>
<main class="wrap"><div class="card">${p.body(info || {})}</div></main>
<footer class="wrap">&copy; ${esc(name)}. Prices are in Philippine pesos (PHP).</footer></body></html>`;
}

function register(app, opts = {}) {
    const rateLimit = opts.rateLimit || (() => (req, res, next) => next());
    const lim = rateLimit('public-legal', 120, 10 * 60 * 1000);
    const handler = (key) => (req, res) => {
        try {
            const html = renderPage(key, publicBusinessInfo(process.env));
            res.set('Cache-Control', 'public, max-age=300');
            res.type('html').send(html);
        } catch (err) {
            console.error('legal page error:', err && err.message);
            res.status(500).type('text/plain').send('This page is temporarily unavailable. Please try again.');
        }
    };
    app.get('/terms', lim, handler('terms'));
    app.get('/privacy', lim, handler('privacy'));
    app.get('/refund', lim, handler('refund'));
    app.get('/refund-policy', lim, handler('refund'));
}

module.exports = { register, renderPage, DEFAULT_REFUND_POLICY, PAGES };
