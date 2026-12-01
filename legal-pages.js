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

const CSS = `
:root{color-scheme:light;--bg:#f4f7fb;--card:#fff;--text:#102039;--muted:#60718a;--line:#dfe7f1;--brand:#2869d8;--ok:#11754a;--okbg:#e6f6ed;--chip:#edf3fb;--shadow:0 10px 30px rgba(16,32,57,.07)}
@media(prefers-color-scheme:dark){:root{color-scheme:dark;--bg:#091424;--card:#101f34;--text:#e8effb;--muted:#a3b3cb;--line:#243650;--brand:#76aaff;--ok:#63d49b;--okbg:#123829;--chip:#182a43;--shadow:0 10px 30px rgba(0,0,0,.18)}}
*{box-sizing:border-box}
html{scroll-behavior:smooth;scroll-padding-top:78px}
body{margin:0;background:var(--bg);color:var(--text);font:16px/1.6 system-ui,-apple-system,Segoe UI,Roboto,Arial,sans-serif;-webkit-text-size-adjust:100%;transition:background-color .25s ease,color .25s ease}
.wrap{max-width:1160px;margin:0 auto;padding:0 22px}
.skip-link{position:absolute;left:12px;top:-60px;z-index:100;padding:9px 13px;border-radius:10px;background:var(--card);color:var(--brand);font-weight:800}
.skip-link:focus{top:12px}
.hero{position:relative;isolation:isolate;overflow:hidden;background:linear-gradient(118deg,#09182d 0%,#10396d 58%,#1654a1 100%);color:#fff;padding:clamp(38px,6vw,66px) 0 34px}
.hero:before,.hero:after{content:"";position:absolute;z-index:-1;pointer-events:none;border-radius:50%}
.hero:before{width:430px;height:430px;right:-90px;top:-240px;background:radial-gradient(circle,rgba(118,170,255,.28),transparent 68%)}
.hero:after{width:290px;height:290px;right:15%;bottom:-260px;border:1px solid rgba(206,226,255,.13);box-shadow:0 0 0 36px rgba(206,226,255,.035),0 0 0 72px rgba(206,226,255,.025)}
.hero .wrap{position:relative}
.eyebrow{margin:0 0 10px;color:#9fc5ff;font-size:11px;font-weight:850;letter-spacing:.15em;text-transform:uppercase}
.hero h1{margin:0 0 12px;font-size:clamp(30px,5vw,48px);letter-spacing:-.04em;line-height:1.06}
.hero-meta{margin:0;color:#d1e1f7;font-size:14px}
nav.tabs{position:sticky;top:0;z-index:20;background:color-mix(in srgb,var(--card) 94%,transparent);border-bottom:1px solid var(--line);backdrop-filter:blur(14px);-webkit-backdrop-filter:blur(14px)}
nav.tabs .wrap{display:flex;gap:5px;align-items:center;overflow-x:auto;padding-top:9px;padding-bottom:9px;scrollbar-width:none}
nav.tabs .wrap::-webkit-scrollbar{display:none}
nav.tabs a{flex:0 0 auto;white-space:nowrap;text-decoration:none;color:var(--muted);padding:8px 12px;border-radius:999px;font-weight:750;font-size:13px;transition:background .18s ease,color .18s ease}
nav.tabs a.on,nav.tabs a:hover{background:var(--chip);color:var(--brand)}
nav.tabs a.on{box-shadow:inset 0 0 0 1px color-mix(in srgb,var(--brand) 22%,transparent)}
main.wrap{max-width:940px;padding-top:34px;padding-bottom:62px;scroll-margin-top:80px}
.legal-card{background:var(--card);border:1px solid var(--line);border-radius:22px;padding:clamp(23px,5vw,54px);box-shadow:var(--shadow);line-height:1.75}
.legal-intro{margin:0 0 26px;color:var(--muted);font-size:15px}
.legal-card h2{margin:30px 0 8px;padding-top:22px;border-top:1px solid var(--line);font-size:19px;letter-spacing:-.02em;line-height:1.3}
.legal-card h2:first-of-type{margin-top:26px}
.legal-card p,.legal-card li{color:var(--text)}
.legal-card p{margin:8px 0 14px}
.legal-card ul{margin:10px 0 20px;padding-left:22px}
.legal-card li{margin:8px 0;padding-left:4px}
.legal-card li::marker{color:var(--brand)}
.legal-card a{color:var(--brand);font-weight:700;text-decoration-thickness:1px;text-underline-offset:3px;transition:color .18s ease}
.legal-card a:hover{color:var(--brand)}
a:focus-visible{outline:3px solid color-mix(in srgb,var(--brand) 70%,transparent);outline-offset:3px;border-radius:5px}
footer.wrap{max-width:940px;padding-bottom:34px;color:var(--muted);font-size:12px}
.footer-inner{display:flex;justify-content:space-between;align-items:center;gap:14px;flex-wrap:wrap;border-top:1px solid var(--line);padding-top:20px}
.footer-links{display:flex;flex-wrap:wrap;gap:8px 16px}
.footer-links a{color:var(--brand);font-weight:750;text-decoration:none}
.footer-links a:hover{text-decoration:underline;text-underline-offset:3px}
@media(max-width:600px){.wrap{padding-left:17px;padding-right:17px}.hero{padding:34px 0 28px}nav.tabs .wrap{gap:2px}nav.tabs a{padding:8px 10px;font-size:12px}main.wrap{padding-top:22px;padding-bottom:42px}.legal-card{border-radius:17px;padding:22px 19px}.legal-card h2{font-size:18px;margin-top:25px;padding-top:18px}.legal-intro{font-size:14px}}
@media(prefers-reduced-motion:reduce){*,*::before,*::after{scroll-behavior:auto!important;transition-duration:.01ms!important;animation-duration:.01ms!important;animation-iteration-count:1!important}}
@media print{body{background:#fff;color:#000}.hero{padding:20px 0;background:#fff;color:#000}.hero-meta{color:#444}nav.tabs,.skip-link{display:none!important}main.wrap{max-width:none;padding:0}.legal-card{border:0;box-shadow:none;padding:0}footer.wrap{max-width:none}}
`;

function renderPage(key, info) {
    const p = PAGES[key];
    const name = (info && info.name) || 'OmniPOS';
    const nav = [['/pricing', 'Pricing', ''], ['/terms', 'Terms', 'terms'], ['/privacy', 'Privacy', 'privacy'], ['/refund', 'Refunds', 'refund']]
        .map(([href, label, k]) => `<a href="${href}"${k === key ? ' class="on" aria-current="page"' : ''}>${label}</a>`).join('');
    const footerLinks = [['/terms', 'Terms of Service'], ['/privacy', 'Privacy Policy'], ['/refund', 'Refund Policy']]
        .map(([href, label]) => `<a href="${href}">${label}</a>`).join('');
    return `<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>${esc(p.title)} — ${esc(name)}</title>
<meta name="description" content="${esc(p.title)} for ${esc(name)}.">
<meta name="color-scheme" content="light dark"><meta name="theme-color" content="#0b1b34">
<style>${CSS}</style></head>
<body><a class="skip-link" href="#content">Skip to legal information</a>
<header class="hero"><div class="wrap"><p class="eyebrow">OmniPOS · Legal information</p><h1>${esc(p.title)}</h1><p class="hero-meta">${esc(name)} · Last updated ${LAST_UPDATED}</p></div></header>
<nav class="tabs" aria-label="Main navigation"><div class="wrap">${nav}</div></nav>
<main class="wrap" id="content"><article class="legal-card" aria-label="${esc(p.title)}"><p class="legal-intro">${esc(name)} · Public policy</p>${p.body(info || {})}</article></main>
<footer class="wrap"><div class="footer-inner"><span>&copy; ${esc(name)}. Prices are in Philippine pesos (PHP).</span><nav class="footer-links" aria-label="Legal policies">${footerLinks}</nav></div></footer></body></html>`;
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
