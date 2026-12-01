'use strict';
/**
 * PUBLIC HOME PAGE — no login.
 *
 *   GET /               Home page (what OmniPOS is, features, apps, FAQ, contact)
 *   GET /robots.txt     Crawler rules (public pages allowed, /relay/ not)
 *   GET /sitemap.xml    Public pages only
 *   GET /home-assets/*  Screenshots you drop into RELAY/public/home-assets/ (png, jpg, jpeg, webp)
 *
 * Server-rendered HTML with no JavaScript and no external resources (same approach as legal-pages.js).
 * Business name, email, phone and address come from the same OMNIPOS_PUBLIC_* env values used by /pricing and the legal pages.
 *
 * SCREENSHOTS: copy real screenshots of the app into  public/home-assets/  (e.g. 01-terminal.png, 02-dashboard.png).
 * They appear automatically in the "See it in action" gallery, in file-name order. The caption is the file name without the
 * leading number and the extension ("01-sales-report.png" -> "Sales report"). With no images the gallery is simply hidden.
 */
const fs = require('fs');
const path = require('path');
const express = require('express');
const { publicBusinessInfo } = require('./public-pricing');

const ASSET_DIR = path.join(__dirname, 'public', 'home-assets');
const IMG_RE = /\.(png|jpe?g|webp)$/i;
const MAX_SHOTS = 12;

function esc(s) {
    return String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}
function jsonForHtml(o) {
    return JSON.stringify(o).replace(/</g, '\\u003c').replace(/>/g, '\\u003e').replace(/&/g, '\\u0026').replace(/\u2028/g, '\\u2028').replace(/\u2029/g, '\\u2029');
}

let shotCache = { at: 0, list: [] };
function listScreenshots() {
    if (Date.now() - shotCache.at < 60 * 1000) return shotCache.list;
    let list = [];
    try {
        list = fs.readdirSync(ASSET_DIR)
            .filter((f) => IMG_RE.test(f) && !f.startsWith('.'))
            .sort((a, b) => a.localeCompare(b, 'en', { numeric: true }))
            .slice(0, MAX_SHOTS)
            .map((f) => {
                const base = f.replace(IMG_RE, '').replace(/^\d+[\s._-]*/, '').replace(/[_-]+/g, ' ').trim();
                const caption = base ? base.charAt(0).toUpperCase() + base.slice(1) : 'OmniPOS screenshot';
                return { src: '/home-assets/' + encodeURIComponent(f), caption };
            });
    } catch (e) { list = []; }
    shotCache = { at: Date.now(), list };
    return list;
}

const FEATURES = [
    ['🧾', 'POS terminal', 'Fast checkout with barcode scanning (camera or USB scanner), retail and wholesale price levels, discounts, hold and resume sales, and split payments.'],
    ['📦', 'Inventory', 'Stock levels, reorder alerts, purchase orders, batch / lot tracking with expiry monitoring, and stock transfers between branches.'],
    ['🧮', 'Reports and shifts', 'Daily and monthly sales, profit, payment-method breakdowns, cashier shifts with X-Reading and Z-Reading.'],
    ['🏛️', 'BIR compliance tools', 'Tools that help you prepare BIR-related records, including Z-Reading and exports for your books.'],
    ['👥', 'Customers and utang', 'Customer profiles, loyalty points and a simple record of who owes you and how much.'],
    ['🏪', 'Multi-branch', 'See every branch from one dashboard, with remote operations and staff attendance with selfie time in / time out.'],
    ['🔐', 'Roles and permissions', 'Decide exactly what each cashier, staff member or manager can see and do. Sensitive actions can ask for approval.'],
    ['🤖', 'Omni AI assistant', 'Ask questions about your store, sales and inventory in plain Tagalog or English, and get answers from your own data.'],
    ['☁️', 'Cloud backup', 'Optional cloud backup and restore, so a lost or replaced phone does not mean lost records.'],
    ['🖨️', 'Receipts and printers', 'Print to Bluetooth, USB and network thermal printers, with your own business name and logo on the receipt.'],
    ['💳', 'Online payments', 'Accept QR Ph and other online payment options at the counter, alongside cash.'],
    ['🛒', 'Online marketplaces', 'Sync orders, stock and prices with Shopee, Lazada and TikTok Shop, and print shipping labels.']
];

const AUDIENCE = [
    ['Retail and sari-sari stores', 'Quick barcode checkout, wholesale and retail prices, utang tracking and low-stock alerts.'],
    ['Restaurants and cafés', 'Table and take-out orders, a self-order kiosk, a kitchen display and ingredient tracking.'],
    ['Wholesalers and distributors', 'Price levels per customer, unit-of-measure pricing, purchase orders and batch tracking.'],
    ['Growing multi-branch businesses', 'One owner view across branches, staff attendance, and role-based access for every team member.']
];

const APPS = [
    ['OmniPOS', 'The main point-of-sale app for Android phones and tablets. Also opens in a desktop browser on your local network.'],
    ['OmniKiosk', 'A self-order kiosk where customers place their own orders, with a counter screen for staff.'],
    ['Kitchen Kiosk', 'A kitchen display that shows incoming orders so the kitchen knows what to prepare, including allergy notes.'],
    ['Customer Display', 'A second screen facing the customer that shows the order and total as it is rung up.'],
    ['Price Checker', 'Let customers scan an item and see its price without asking the cashier.'],
    ['Time Clock', 'Staff time in / time out for your team on a shared device.']
];

const STEPS = [
    ['Download the app', 'Get the OmniPOS Android app from our pricing page and install it on your phone or tablet.'],
    ['Activate your license', 'Enter your activation details, choose the modules you need and set up your store name and receipt.'],
    ['Add products and start selling', 'Add products by hand, scan them in, or import a list. Then ring up your first sale.']
];

const FAQ = [
    ['What is OmniPOS?', 'OmniPOS is point-of-sale and business management software for retail and food businesses in the Philippines. It covers checkout, inventory, reports, customers, staff and more in one app.'],
    ['Do I need the internet to sell?', 'OmniPOS keeps your store data on your own device, so you can keep selling when the connection is slow or down. Features that need the internet, such as online payments, cloud backup and marketplace sync, work when you are back online.'],
    ['Which devices does it run on?', 'The OmniPOS app runs on Android phones and tablets. Other devices on your local network can open the same system in a web browser.'],
    ['How does pricing work?', 'You can buy modules once or subscribe only to what you use. All prices are in Philippine pesos and are listed on the pricing page. The amount shown at checkout is the amount charged.'],
    ['How do I pay?', 'Payments are made online through our payment providers, including e-wallets, bank transfer and cards, and are confirmed automatically.'],
    ['Can I cancel or ask for a refund?', 'Subscriptions can be cancelled at any time. Refund eligibility is explained in our Refund and Cancellation policy.'],
    ['Is my data safe?', 'Your sales data lives on your device. Cloud backup is optional. Our Privacy Policy explains what information we collect and how we use it.'],
    ['Who do I contact for help?', 'Use Help and Support Ticket inside OmniPOS, or reach us with the contact details at the bottom of this page.']
];

function nav(links) {
    return links.map(([href, label]) => `<a href="${esc(href)}">${esc(label)}</a>`).join('');
}

function buildPage(info, base, shots) {
    const name = info.name || 'OmniPOS';
    const title = 'OmniPOS — Point-of-sale and business management for Philippine retail and food businesses';
    const desc = 'OmniPOS is an all-in-one point-of-sale app for Philippine stores, restaurants and wholesalers: checkout, inventory, reports, customers, staff, BIR tools, kiosk and kitchen display, with optional cloud backup.';
    const navLinks = [['#features', 'Features'], ['#who', "Who it's for"], ['#apps', 'Apps']]
        .concat(shots.length ? [['#gallery', 'Screenshots']] : [])
        .concat([['#faq', 'FAQ'], ['/pricing', 'Pricing']]);
    const ld = {
        '@context': 'https://schema.org',
        '@graph': [
            Object.assign({ '@type': 'Organization', name, url: base + '/' }, info.email ? { email: info.email } : {}, info.phone ? { telephone: info.phone } : {}),
            { '@type': 'SoftwareApplication', name: 'OmniPOS', applicationCategory: 'BusinessApplication', operatingSystem: 'Android', description: desc, url: base + '/' }
        ]
    };
    const contactLines = [];
    if (info.email) contactLines.push(`<li><span>Email</span><a href="mailto:${esc(info.email)}">${esc(info.email)}</a></li>`);
    if (info.phone) contactLines.push(`<li><span>Phone</span>${esc(info.phone)}</li>`);
    if (info.address) contactLines.push(`<li><span>Address</span>${esc(info.address)}</li>`);
    const year = new Date().getFullYear();
    return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>${esc(title)}</title>
<meta name="description" content="${esc(desc)}">
<meta name="theme-color" content="#0b1b34">
<link rel="canonical" href="${esc(base + '/')}">
<meta property="og:type" content="website">
<meta property="og:title" content="${esc(title)}">
<meta property="og:description" content="${esc(desc)}">
<meta property="og:url" content="${esc(base + '/')}">
${shots.length ? `<meta property="og:image" content="${esc(base + shots[0].src)}">` : ''}
<script type="application/ld+json">${jsonForHtml(ld)}</script>
<style>
:root{color-scheme:light;--bg:#f4f7fb;--card:#fff;--text:#102039;--muted:#5b6c85;--line:#dfe7f1;--brand:#2869d8;--brand2:#174da9;--chip:#edf3fb;--shadow:0 10px 30px rgba(16,32,57,.07)}
@media(prefers-color-scheme:dark){:root{color-scheme:dark;--bg:#091424;--card:#101f34;--text:#e8effb;--muted:#a3b3cb;--line:#243650;--brand:#76aaff;--brand2:#a3c5ff;--chip:#182a43;--shadow:0 10px 30px rgba(0,0,0,.2)}}
*{box-sizing:border-box}
html{scroll-behavior:smooth;scroll-padding-top:76px}
body{margin:0;background:var(--bg);color:var(--text);font:16px/1.6 system-ui,-apple-system,Segoe UI,Roboto,Arial,sans-serif;-webkit-text-size-adjust:100%}
a{color:var(--brand)}
a:focus-visible,summary:focus-visible{outline:3px solid color-mix(in srgb,var(--brand) 70%,transparent);outline-offset:3px;border-radius:6px}
.wrap{max-width:1160px;margin:0 auto;padding:0 22px}
.top{position:sticky;top:0;z-index:20;background:color-mix(in srgb,var(--bg) 88%,transparent);backdrop-filter:saturate(1.4) blur(12px);-webkit-backdrop-filter:saturate(1.4) blur(12px);border-bottom:1px solid var(--line)}
.top .wrap{display:flex;align-items:center;gap:18px;min-height:62px}
.brand{font-weight:800;font-size:20px;letter-spacing:-.03em;text-decoration:none;color:var(--text);margin-right:auto}
.brand b{color:var(--brand)}
.links{display:flex;gap:4px;align-items:center}
.links a{color:var(--text);text-decoration:none;font-size:14px;font-weight:600;padding:8px 11px;border-radius:9px}
.links a:hover{background:var(--chip)}
.btn{display:inline-flex;align-items:center;justify-content:center;gap:8px;min-height:44px;padding:10px 20px;border-radius:12px;background:#2160cc;color:#fff;font-weight:700;text-decoration:none;border:1px solid transparent}
.btn:hover{filter:brightness(1.08)}
.btn.ghost{background:transparent;color:#fff;border-color:rgba(255,255,255,.45)}
.btn.ghost:hover{background:rgba(255,255,255,.1)}
.btn.sm{min-height:40px;padding:8px 16px;white-space:nowrap}
.menu{display:none}
.menu summary{list-style:none;cursor:pointer;padding:9px 13px;border:1px solid var(--line);border-radius:10px;font-weight:700;font-size:14px}
.menu summary::-webkit-details-marker{display:none}
.menu .sheet{position:absolute;left:0;right:0;top:62px;background:var(--card);border-bottom:1px solid var(--line);padding:10px 22px 16px;display:grid;gap:2px;box-shadow:var(--shadow)}
.menu .sheet a{color:var(--text);text-decoration:none;font-weight:600;padding:12px 6px;border-bottom:1px solid var(--line)}
header.hero{position:relative;isolation:isolate;overflow:hidden;background:linear-gradient(118deg,#09182d 0%,#10396d 58%,#1654a1 100%);color:#fff;padding:clamp(48px,8vw,104px) 0}
header.hero:before{content:"";position:absolute;z-index:-1;width:520px;height:520px;right:-120px;top:-260px;border-radius:50%;background:radial-gradient(circle,rgba(118,170,255,.3),transparent 68%)}
.hero-grid{display:grid;grid-template-columns:1.1fr .9fr;gap:42px;align-items:center}
.eyebrow{margin:0 0 12px;color:#9fc5ff;font-size:12px;font-weight:800;letter-spacing:.15em;text-transform:uppercase}
.hero h1{margin:0 0 16px;font-size:clamp(34px,5.4vw,58px);line-height:1.04;letter-spacing:-.045em}
.hero p.lead{margin:0 0 28px;max-width:600px;color:#d1e1f7;font-size:clamp(16px,2vw,19px)}
.cta{display:flex;flex-wrap:wrap;gap:12px}
.shot-frame{border-radius:20px;border:1px solid rgba(255,255,255,.18);background:rgba(255,255,255,.07);padding:10px;box-shadow:0 30px 60px rgba(0,0,0,.35)}
.shot-frame img{display:block;width:100%;height:auto;border-radius:12px}
.hero-chips{display:grid;grid-template-columns:1fr 1fr;gap:12px}
.hero-chips div{border:1px solid rgba(255,255,255,.16);background:rgba(255,255,255,.07);border-radius:16px;padding:16px}
.hero-chips strong{display:block;font-size:15px;margin-bottom:2px}
.hero-chips span{font-size:13px;color:#c5d8f2}
section{padding:clamp(40px,6vw,76px) 0}
section.alt{background:color-mix(in srgb,var(--card) 70%,var(--bg))}
.head{max-width:720px;margin-bottom:30px}
.head .eyebrow{color:var(--brand)}
.head h2{margin:0 0 8px;font-size:clamp(26px,3.6vw,38px);letter-spacing:-.035em;line-height:1.1}
.head p{margin:0;color:var(--muted)}
.grid{display:grid;gap:16px;grid-template-columns:repeat(auto-fill,minmax(250px,1fr))}
.card{background:var(--card);border:1px solid var(--line);border-radius:16px;padding:20px;box-shadow:var(--shadow)}
.card .ico{display:inline-grid;place-items:center;width:44px;height:44px;border-radius:12px;background:var(--chip);font-size:22px;margin-bottom:12px}
.card h3{margin:0 0 6px;font-size:17px;letter-spacing:-.01em}
.card p{margin:0;color:var(--muted);font-size:14.5px}
.gallery{display:grid;gap:18px;grid-template-columns:repeat(auto-fill,minmax(300px,1fr))}
.gallery figure{margin:0;background:var(--card);border:1px solid var(--line);border-radius:16px;overflow:hidden;box-shadow:var(--shadow)}
.gallery img{display:block;width:100%;height:auto;aspect-ratio:16/10;object-fit:cover;object-position:top;background:var(--chip)}
.gallery figcaption{padding:12px 16px;font-weight:700;font-size:14px}
.steps{counter-reset:s;display:grid;gap:16px;grid-template-columns:repeat(auto-fit,minmax(240px,1fr))}
.steps .card:before{counter-increment:s;content:counter(s);display:grid;place-items:center;width:36px;height:36px;border-radius:50%;background:var(--brand2);color:#fff;font-weight:800;margin-bottom:12px}
details.q{background:var(--card);border:1px solid var(--line);border-radius:14px;margin-bottom:10px}
details.q summary{cursor:pointer;padding:16px 18px;font-weight:700;list-style:none;display:flex;justify-content:space-between;gap:12px}
details.q summary::-webkit-details-marker{display:none}
details.q summary:after{content:"+";font-size:20px;line-height:1;color:var(--brand)}
details.q[open] summary:after{content:"–"}
details.q p{margin:0;padding:0 18px 16px;color:var(--muted)}
.band{background:linear-gradient(118deg,#09182d,#10396d 60%,#1654a1);color:#fff;border-radius:22px;padding:clamp(28px,5vw,52px);display:flex;flex-wrap:wrap;gap:22px;align-items:center;justify-content:space-between}
.band h2{margin:0 0 6px;font-size:clamp(24px,3.4vw,34px);letter-spacing:-.03em}
.band p{margin:0;color:#d1e1f7;max-width:560px}
.contact{list-style:none;margin:0;padding:0;display:grid;gap:8px}
.contact li span{display:inline-block;min-width:70px;color:var(--muted);font-size:13px;font-weight:700;text-transform:uppercase;letter-spacing:.06em}
footer{border-top:1px solid var(--line);padding:28px 0;color:var(--muted);font-size:14px}
footer .wrap{display:flex;flex-wrap:wrap;gap:12px 24px;justify-content:space-between}
footer nav{display:flex;flex-wrap:wrap;gap:6px 18px}
footer a{color:var(--muted)}
@media(max-width:900px){.hero-grid{grid-template-columns:1fr}.links{display:none}.menu{display:block}}
@media(max-width:520px){.wrap{padding:0 16px}.menu .sheet{padding:10px 16px 16px}.btn{width:100%}.btn.sm{width:auto;padding:8px 12px;font-size:14px}.top .wrap{gap:10px}}
@media(prefers-reduced-motion:reduce){html{scroll-behavior:auto}}
</style>
</head>
<body>
<div class="top"><div class="wrap">
  <a class="brand" href="/" aria-label="OmniPOS home"><b>Omni</b>POS</a>
  <nav class="links" aria-label="Main">${nav(navLinks)}</nav>
  <a class="btn sm" href="/pricing">View pricing</a>
  <details class="menu"><summary>Menu</summary><div class="sheet">${nav(navLinks)}</div></details>
</div></div>

<header class="hero"><div class="wrap hero-grid">
  <div>
    <p class="eyebrow">Point of sale · Inventory · Business management</p>
    <h1>Run your whole store from one simple app.</h1>
    <p class="lead">OmniPOS helps Philippine retail and food businesses sell faster, keep track of stock, understand their numbers and manage their team. It runs on your own Android phone or tablet.</p>
    <div class="cta"><a class="btn" href="/pricing">See pricing</a><a class="btn ghost" href="/pricing#downloads">Download the app</a></div>
  </div>
  ${shots.length
        ? `<div class="shot-frame"><img src="${esc(shots[0].src)}" alt="${esc(shots[0].caption)}" fetchpriority="high"></div>`
        : `<div class="hero-chips" aria-label="Highlights">
    <div><strong>Fast checkout</strong><span>Barcode scan, price levels, split payments</span></div>
    <div><strong>Stock control</strong><span>Alerts, purchase orders, batch tracking</span></div>
    <div><strong>Your data, your device</strong><span>Local-first, with optional cloud backup</span></div>
    <div><strong>Tagalog and English</strong><span>Made for how Philippine stores work</span></div>
  </div>`}
</div></header>

<main>
<section id="features"><div class="wrap">
  <div class="head"><p class="eyebrow">What it does</p><h2>Everything a store needs, in one place</h2><p>From the first sale of the day to the end-of-day report, OmniPOS covers the work behind the counter.</p></div>
  <div class="grid">${FEATURES.map(([i, t, d]) => `<article class="card"><span class="ico" aria-hidden="true">${i}</span><h3>${esc(t)}</h3><p>${esc(d)}</p></article>`).join('')}</div>
</div></section>

<section id="who" class="alt"><div class="wrap">
  <div class="head"><p class="eyebrow">Who it's for</p><h2>Built for the way you do business</h2><p>Use only the modules you need and add more as your business grows.</p></div>
  <div class="grid">${AUDIENCE.map(([t, d]) => `<article class="card"><h3>${esc(t)}</h3><p>${esc(d)}</p></article>`).join('')}</div>
</div></section>

${shots.length ? `<section id="gallery"><div class="wrap">
  <div class="head"><p class="eyebrow">See it in action</p><h2>A look inside OmniPOS</h2></div>
  <div class="gallery">${shots.map((s, i) => `<figure><img src="${esc(s.src)}" alt="${esc(s.caption)}" loading="${i < 2 ? 'eager' : 'lazy'}" decoding="async"><figcaption>${esc(s.caption)}</figcaption></figure>`).join('')}</div>
</div></section>` : ''}

<section id="apps"${shots.length ? ' class="alt"' : ''}><div class="wrap">
  <div class="head"><p class="eyebrow">The OmniPOS family</p><h2>One system, several apps</h2><p>Add the apps your business needs. They all work with the same store data.</p></div>
  <div class="grid">${APPS.map(([t, d]) => `<article class="card"><h3>${esc(t)}</h3><p>${esc(d)}</p></article>`).join('')}</div>
</div></section>

<section id="start"${shots.length ? '' : ' class="alt"'}><div class="wrap">
  <div class="head"><p class="eyebrow">Getting started</p><h2>Up and running in three steps</h2></div>
  <div class="steps">${STEPS.map(([t, d]) => `<article class="card"><h3>${esc(t)}</h3><p>${esc(d)}</p></article>`).join('')}</div>
</div></section>

<section id="faq"${shots.length ? ' class="alt"' : ''}><div class="wrap" style="max-width:860px">
  <div class="head"><p class="eyebrow">Questions</p><h2>Frequently asked questions</h2></div>
  ${FAQ.map(([q, a]) => `<details class="q"><summary>${esc(q)}</summary><p>${esc(a)}</p></details>`).join('')}
</div></section>

<section id="contact"><div class="wrap">
  <div class="band">
    <div><h2>Ready to see the plans?</h2><p>Review the modules, subscriptions, cloud backup and AI options. All prices are in Philippine pesos.</p></div>
    <a class="btn" href="/pricing">View pricing</a>
  </div>
  <div class="grid" style="margin-top:22px;grid-template-columns:repeat(auto-fit,minmax(280px,1fr))">
    <article class="card"><h3>Contact us</h3>${contactLines.length ? `<ul class="contact">${contactLines.join('')}</ul>` : '<p>Open Help &gt; Support Ticket inside OmniPOS and we will get back to you.</p>'}</article>
    <article class="card"><h3>Policies</h3><ul class="contact"><li><a href="${esc(info.termsUrl)}">Terms of Service</a></li><li><a href="${esc(info.privacyUrl)}">Privacy Policy</a></li><li><a href="${esc(info.refundUrl)}">Refund and Cancellation Policy</a></li></ul></article>
  </div>
</div></section>
</main>

<footer><div class="wrap"><span>© ${year} ${esc(name)}. All rights reserved.</span><nav aria-label="Footer"><a href="/">Home</a><a href="/pricing">Pricing</a><a href="${esc(info.termsUrl)}">Terms</a><a href="${esc(info.privacyUrl)}">Privacy</a><a href="${esc(info.refundUrl)}">Refund policy</a></nav></div></footer>
<script>(function(){var m=document.querySelector('.menu');if(!m)return;m.querySelectorAll('a').forEach(function(a){a.addEventListener('click',function(){m.removeAttribute('open')})})})();</script>
</body>
</html>`;
}

function register(app, opts = {}) {
    const rateLimit = opts.rateLimit || (() => (req, res, next) => next());
    const lim = rateLimit('public-home', 240, 10 * 60 * 1000);
    const baseOf = (req) => (process.env.RELAY_PUBLIC_URL || `${req.protocol}://${req.get('host')}`).replace(/\/+$/, '');

    // Screenshots dropped into public/home-assets/. Images only; no directory listing.
    app.use('/home-assets', (req, res, next) => (IMG_RE.test(req.path) ? next() : res.status(404).type('text/plain').send('Not found')),
        express.static(ASSET_DIR, { index: false, dotfiles: 'ignore', maxAge: '1h' }));

    app.get('/', lim, (req, res) => {
        try {
            const base = baseOf(req);
            res.set('Cache-Control', 'public, max-age=300');
            res.type('html').send(buildPage(publicBusinessInfo(), base, listScreenshots()));
        } catch (err) {
            console.error('public home page error:', err && err.message);
            res.status(500).type('text/plain').send('This page is temporarily unavailable. Please try again.');
        }
    });
    app.get('/robots.txt', lim, (req, res) => {
        res.set('Cache-Control', 'public, max-age=3600');
        res.type('text/plain').send(['User-agent: *', 'Allow: /', 'Disallow: /relay/', '', `Sitemap: ${baseOf(req)}/sitemap.xml`, ''].join('\n'));
    });
    app.get('/sitemap.xml', lim, (req, res) => {
        const base = baseOf(req);
        const urls = ['/', '/pricing', '/terms', '/privacy', '/refund'];
        res.set('Cache-Control', 'public, max-age=3600');
        res.type('application/xml').send(`<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${urls.map((u) => `  <url><loc>${esc(base + u)}</loc></url>`).join('\n')}\n</urlset>\n`);
    });
}

module.exports = { register, buildPage };
