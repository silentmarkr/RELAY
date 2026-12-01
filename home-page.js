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
    ['POS terminal', 'Fast checkout with barcode scanning (camera or USB scanner), retail and wholesale price levels, discounts, hold and resume sales, and split payments.'],
    ['Inventory', 'Stock levels, reorder alerts, purchase orders, batch / lot tracking with expiry monitoring, and stock transfers between branches.'],
    ['Reports and shifts', 'Daily and monthly sales, profit, payment-method breakdowns, cashier shifts with X-Reading and Z-Reading.'],
    ['BIR compliance tools', 'Tools that help you prepare BIR-related records, including Z-Reading and exports for your books.'],
    ['Customers and utang', 'Customer profiles, loyalty points and a simple record of who owes you and how much.'],
    ['Multi-branch', 'See every branch from one dashboard, with remote operations and staff attendance with selfie time in / time out.'],
    ['Roles and permissions', 'Decide exactly what each cashier, staff member or manager can see and do. Sensitive actions can ask for approval.'],
    ['Omni AI assistant', 'Ask questions about your store, sales and inventory in plain Tagalog or English, and get answers from your own data.'],
    ['Cloud backup', 'Optional cloud backup and restore, so a lost or replaced phone does not mean lost records.'],
    ['Receipts and printers', 'Print to Bluetooth, USB and network thermal printers, with your own business name and logo on the receipt.'],
    ['Online payments', 'Accept QR Ph and other online payment options at the counter, alongside cash.'],
    ['Online marketplaces', 'Sync orders, stock and prices with Shopee, Lazada and TikTok Shop, and print shipping labels.']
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

function tabLinks(tabs) {
    return tabs.map(([id, label], i) => `<a href="#${esc(id)}" role="tab" aria-controls="${esc(id)}" aria-selected="${i === 0 ? 'true' : 'false'}">${esc(label)}</a>`).join('');
}

function buildPage(info, base, shots) {
    const name = info.name || 'OmniPOS';
    const title = 'OmniPOS — Point-of-sale and business management for Philippine retail and food businesses';
    const desc = 'OmniPOS is an all-in-one point-of-sale app for Philippine stores, restaurants and wholesalers: checkout, inventory, reports, customers, staff, BIR tools, kiosk and kitchen display, with optional cloud backup.';
    // One tab per section: only the selected one is shown, so the page stays short (same idea as the pricing page).
    const tabs = [['features', 'Features'], ['who', "Who it's for"]]
        .concat(shots.length ? [['gallery', 'Screenshots']] : [])
        .concat([['apps', 'Apps'], ['start', 'Get started'], ['faq', 'FAQ'], ['contact', 'Contact']]);
    const ld = {
        '@context': 'https://schema.org',
        '@graph': [
            Object.assign({ '@type': 'Organization', name, url: base + '/' }, info.email ? { email: info.email } : {}, info.phone ? { telephone: info.phone } : {}),
            { '@type': 'SoftwareApplication', name: 'OmniPOS', applicationCategory: 'BusinessApplication', operatingSystem: 'Android', description: desc, url: base + '/' }
        ]
    };
    const contactLines = [];
    if (info.email) contactLines.push(`<dt>Email</dt><dd><a href="mailto:${esc(info.email)}">${esc(info.email)}</a></dd>`);
    if (info.phone) contactLines.push(`<dt>Phone</dt><dd>${esc(info.phone)}</dd>`);
    if (info.address) contactLines.push(`<dt>Address</dt><dd>${esc(info.address)}</dd>`);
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
<script>document.documentElement.className+=' js'</script>
<style>
:root{color-scheme:light;--bg:#f4f7fb;--surface:#fff;--ink:#0b1b34;--text:#17263f;--muted:#566884;--rule:#d3dce9;--brand:#2563d0;--tag:#ffc93c;--navy:#0b1b34}
@media(prefers-color-scheme:dark){:root{color-scheme:dark;--bg:#08111e;--surface:#0e1c2f;--ink:#f0f5fc;--text:#e4ecf8;--muted:#9fb1cb;--rule:#22344d;--brand:#7fb0ff;--navy:#0d2038}}
*{box-sizing:border-box}
html{scroll-padding-top:120px}
body{margin:0;background:var(--bg);color:var(--text);font:16px/1.6 system-ui,-apple-system,"Segoe UI",Roboto,"Helvetica Neue",Arial,sans-serif;-webkit-text-size-adjust:100%}
a{color:var(--brand)}
:focus-visible{outline:3px solid var(--brand);outline-offset:3px;border-radius:4px}
.wrap{max-width:1120px;margin:0 auto;padding:0 24px}
.top{position:sticky;top:0;z-index:20;background:var(--bg);border-bottom:1px solid var(--rule)}
.top .wrap{display:flex;align-items:center;gap:20px;min-height:62px}
.brand{font-weight:800;font-size:21px;letter-spacing:-.04em;text-decoration:none;color:var(--ink);margin-right:auto}
.brand b{color:var(--brand)}
.toplink{color:var(--text);font-weight:600;font-size:14px;text-decoration:none}
.toplink:hover{text-decoration:underline;text-underline-offset:4px}
.btn{display:inline-flex;align-items:center;justify-content:center;min-height:46px;padding:11px 22px;border-radius:8px;background:var(--tag);color:#0b1b34;font-weight:750;text-decoration:none;border:0}
.btn:hover{filter:brightness(.95)}
.btn.ghost{background:transparent;color:#fff;box-shadow:inset 0 0 0 1.5px rgba(255,255,255,.38)}
.btn.ghost:hover{background:rgba(255,255,255,.08);filter:none}
.btn.dark{background:var(--ink);color:var(--bg)}
.btn.sm{min-height:40px;padding:8px 16px;font-size:14px;white-space:nowrap}
header.hero{background:var(--navy);color:#fff;padding:clamp(40px,6vw,84px) 0}
header.hero :focus-visible{outline-color:var(--tag)}
.hero-grid{display:grid;grid-template-columns:minmax(0,1.2fr) minmax(0,.8fr);gap:56px;align-items:center}
.hero h1{margin:0 0 20px;font-size:clamp(38px,6vw,72px);line-height:.98;letter-spacing:-.05em;font-weight:800;max-width:11ch}
.hero p.lead{margin:0 0 30px;max-width:46ch;color:#b9c9e2;font-size:clamp(16px,1.6vw,18px)}
.cta{display:flex;flex-wrap:wrap;gap:12px}
.rcp-wrap{justify-self:center;width:min(310px,100%);transform:rotate(2deg);filter:drop-shadow(0 26px 34px rgba(0,0,0,.42))}
.receipt{background:#fbfbf8;color:#1b1b1b;padding:22px 20px 34px;font:12.5px/1.55 ui-monospace,SFMono-Regular,Menlo,Consolas,"Courier New",monospace;-webkit-mask:linear-gradient(#000 0 0) top/100% calc(100% - 8px) no-repeat,conic-gradient(from -45deg at bottom,#0000,#000 1deg 89deg,#0000 90deg) bottom/16px 8px repeat-x;mask:linear-gradient(#000 0 0) top/100% calc(100% - 8px) no-repeat,conic-gradient(from -45deg at bottom,#0000,#000 1deg 89deg,#0000 90deg) bottom/16px 8px repeat-x}
.receipt .c{text-align:center}
.receipt .st{font-weight:800;font-size:14px;letter-spacing:.02em}
.receipt .r{display:flex;justify-content:space-between;gap:10px}
.receipt .r span:first-child{min-width:0}
.receipt hr{border:0;border-top:1px dashed #8a8a84;margin:10px 0}
.receipt .lv{display:inline-block;background:#1b1b1b;color:#fbfbf8;padding:0 5px;margin-left:4px;font-size:11px}
.receipt .tot{font-size:16px;font-weight:800}
.receipt .bar{height:34px;margin:12px 0 0;background:repeating-linear-gradient(90deg,#1b1b1b 0 2px,#0000 2px 4px,#1b1b1b 4px 5px,#0000 5px 8px,#1b1b1b 8px 11px,#0000 11px 12px)}
.rcp-note{margin:20px 0 0;text-align:center;color:#8fa4c4;font-size:13px}
nav.tabs{position:sticky;top:62px;z-index:15;background:var(--bg);border-bottom:1px solid var(--rule)}
nav.tabs .wrap{display:flex;gap:4px;overflow-x:auto;scrollbar-width:none}
nav.tabs .wrap::-webkit-scrollbar{display:none}
nav.tabs a{white-space:nowrap;text-decoration:none;color:var(--muted);padding:15px 14px 13px;font-weight:650;font-size:15px;border-radius:0;box-shadow:inset 0 -3px 0 transparent}
nav.tabs a:hover{color:var(--ink)}
nav.tabs a[aria-selected=true]{color:var(--ink);font-weight:750;box-shadow:inset 0 -3px 0 var(--tag)}
html.js main>section.tab:not(.active){display:none}
section{padding:clamp(32px,5vw,56px) 0 clamp(40px,6vw,72px)}
.head{margin-bottom:clamp(20px,3vw,34px)}
.head h2{margin:0 0 8px;font-size:clamp(28px,3.6vw,42px);letter-spacing:-.04em;line-height:1.08;font-weight:800;color:var(--ink);max-width:26ch;text-wrap:balance}
.head p{margin:0;color:var(--muted);max-width:58ch}
.ledger{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));column-gap:56px}
.ledger>div{padding:18px 0 20px;border-top:1px solid var(--rule)}
.ledger h3,.cells h3,.steps h3{margin:0 0 4px;font-size:17px;letter-spacing:-.01em;color:var(--ink)}
.ledger p,.cells p,.steps p{margin:0;color:var(--muted);font-size:15px;max-width:52ch}
.ledger>div:hover h3{color:var(--brand)}
.who{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:40px 56px}
.who>div{border-top:3px solid var(--ink);padding-top:16px}
.who h3{margin:0 0 6px;font-size:clamp(20px,2.4vw,26px);letter-spacing:-.03em;line-height:1.15;color:var(--ink)}
.who p{margin:0;color:var(--muted);max-width:46ch}
.cells{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:1px;background:var(--rule);border:1px solid var(--rule);border-radius:10px;overflow:hidden}
.cells>div{background:var(--surface);padding:24px 22px 26px}
.gallery{display:grid;gap:30px 22px;grid-template-columns:repeat(auto-fill,minmax(300px,1fr))}
.gallery figure{margin:0}
.gallery img{display:block;width:100%;height:auto;aspect-ratio:16/10;object-fit:cover;object-position:top;border:1px solid var(--rule);border-radius:6px;background:var(--surface);cursor:zoom-in}
.gallery figcaption{margin-top:10px;font-weight:650;font-size:14.5px;color:var(--ink)}
.steps{counter-reset:s;display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:36px}
.steps>div{border-top:2px solid var(--ink);padding-top:16px}
.steps>div:before{counter-increment:s;content:counter(s);display:block;font-size:48px;line-height:1;font-weight:800;letter-spacing:-.05em;color:var(--brand);margin-bottom:12px}
.faq{max-width:780px}
details.q{border-top:1px solid var(--rule)}
details.q:last-of-type{border-bottom:1px solid var(--rule)}
details.q summary{cursor:pointer;padding:18px 0;font-weight:700;color:var(--ink);list-style:none;display:flex;justify-content:space-between;gap:16px}
details.q summary::-webkit-details-marker{display:none}
details.q summary:after{content:"+";font-size:22px;line-height:1;color:var(--brand);font-weight:500}
details.q[open] summary:after{content:"–"}
details.q p{margin:0;padding:0 0 20px;color:var(--muted);max-width:64ch}
.contact-grid{display:grid;grid-template-columns:minmax(0,1.15fr) minmax(0,.85fr);gap:48px;align-items:start}
.cta-panel{background:var(--navy);color:#fff;border-radius:12px;padding:clamp(26px,4vw,40px)}
.cta-panel h2{margin:0 0 8px;font-size:clamp(24px,3vw,34px);letter-spacing:-.035em;line-height:1.1}
.cta-panel p{margin:0 0 22px;color:#b9c9e2;max-width:44ch}
.cta-panel :focus-visible{outline-color:var(--tag)}
dl.info{margin:0 0 28px;display:grid;grid-template-columns:90px 1fr;gap:10px 16px}
dl.info dt{color:var(--muted);font-weight:650;font-size:14px}
dl.info dd{margin:0;word-break:break-word}
.policies{display:grid;gap:8px}
.info-h{margin:0 0 12px;font-size:17px;color:var(--ink)}
footer{border-top:1px solid var(--rule);padding:26px 0;color:var(--muted);font-size:14px}
footer .wrap{display:flex;flex-wrap:wrap;gap:12px 24px;justify-content:space-between}
footer nav{display:flex;flex-wrap:wrap;gap:6px 18px}
footer a{color:var(--muted)}
.lb{position:fixed;inset:0;z-index:50;background:rgba(4,9,20,.92);display:none;align-items:center;justify-content:center;flex-direction:column;gap:12px;padding:56px 16px 24px}
.lb.open{display:flex}
.lb img{max-width:min(100%,1180px);max-height:calc(100vh - 130px);width:auto;height:auto;border-radius:8px;background:#0b1b34}
.lb .cap{color:#e8effb;font-weight:650;font-size:15px;text-align:center}
.lb button{position:absolute;display:grid;place-items:center;width:46px;height:46px;border-radius:50%;border:1px solid rgba(255,255,255,.25);background:rgba(255,255,255,.12);color:#fff;font-size:22px;line-height:1;cursor:pointer}
.lb button:hover{background:rgba(255,255,255,.24)}
.lb .x{top:max(12px,env(safe-area-inset-top));right:14px}
.lb .pv{left:12px;top:50%;margin-top:-23px}
.lb .nx{right:12px;top:50%;margin-top:-23px}
.lb.one .pv,.lb.one .nx{display:none}
.lb :focus-visible{outline-color:var(--tag)}
@media(max-width:900px){.hero-grid{grid-template-columns:1fr;gap:30px}.hero h1{max-width:14ch}.cells{grid-template-columns:repeat(2,minmax(0,1fr))}.steps{grid-template-columns:1fr;gap:26px}.contact-grid{grid-template-columns:1fr;gap:32px}}
@media(max-width:700px){.ledger,.who{grid-template-columns:1fr}.who{gap:28px}.rcp-wrap{transform:none;max-height:210px;overflow:hidden;filter:none;-webkit-mask-image:linear-gradient(#000 45%,#0000);mask-image:linear-gradient(#000 45%,#0000)}.rcp-note{display:none}header.hero{padding:30px 0 0}.hero p.lead{margin-bottom:22px}}
@media(max-width:520px){.wrap{padding:0 16px}.cta .btn{flex:1 1 140px;padding:10px 12px}.cells{grid-template-columns:1fr}.toplink{display:none}nav.tabs a{padding:14px 11px 12px;font-size:14px}dl.info{grid-template-columns:76px 1fr}}
@media(prefers-reduced-motion:no-preference){
@keyframes feed{from{clip-path:inset(0 0 100% 0)}to{clip-path:inset(0 0 0 0)}}
.receipt{animation:feed 1.9s steps(34,end) .25s both}
details.q[open] p{animation:qin .22s ease both}
@keyframes qin{from{opacity:0;transform:translateY(-4px)}to{opacity:1;transform:none}}
.lb.open{animation:lbin .18s ease both}
@keyframes lbin{from{opacity:0}to{opacity:1}}
}
</style>
</head>
<body>
<div class="top"><div class="wrap">
  <a class="brand" href="/" aria-label="OmniPOS home"><b>Omni</b>POS</a>
  <a class="toplink" href="/pricing">Pricing</a>
  <a class="btn dark sm" href="/pricing">View pricing</a>
</div></div>

<header class="hero"><div class="wrap hero-grid">
  <div>
    <h1>Run your whole store from one simple app.</h1>
    <p class="lead">OmniPOS helps Philippine retail and food businesses sell faster, keep track of stock, understand their numbers and manage their team. It runs on your own Android phone or tablet.</p>
    <div class="cta"><a class="btn" href="/pricing">See pricing</a><a class="btn ghost" href="/pricing#downloads">Download the app</a></div>
  </div>
  <div>
    <div class="rcp-wrap" role="img" aria-label="Sample sale: pandesal, 3-in-1 coffee and a tray of eggs at the wholesale price level, total 333.00 pesos, paid by QR Ph">
      <div class="receipt" aria-hidden="true">
        <div class="c st">SARI-SARI NI ATE LIZ</div>
        <div class="r"><span>Order 0142</span><span>08:15 AM</span></div>
        <hr>
        <div class="r"><span>Pandesal 10 x 3.00</span><span>30.00</span></div>
        <div class="r"><span>Kape 3-in-1 6 x 8.00</span><span>48.00</span></div>
        <div class="r"><span>Itlog, tray (30)<i class="lv" style="font-style:normal">Wholesale</i></span><span>255.00</span></div>
        <hr>
        <div class="r tot"><span>TOTAL</span><span>333.00</span></div>
        <div class="r"><span>Paid via QR Ph</span><span>333.00</span></div>
        <hr>
        <div class="c">Salamat po! Balik kayo.</div>
        <div class="bar"></div>
      </div>
    </div>
    <p class="rcp-note">A sample sale with the wholesale price level applied.</p>
  </div>
</div></header>

<nav class="tabs" id="tabnav" aria-label="Page sections"><div class="wrap" id="tabs" role="tablist">${tabLinks(tabs)}</div></nav>

<main>
<section id="features" class="tab active" role="tabpanel"><div class="wrap">
  <div class="head"><h2>Everything a store needs, in one place</h2><p>From the first sale of the day to the end-of-day report, OmniPOS covers the work behind the counter.</p></div>
  <div class="ledger">${FEATURES.map(([t, d]) => `<div><h3>${esc(t)}</h3><p>${esc(d)}</p></div>`).join('')}</div>
</div></section>

<section id="who" class="tab" role="tabpanel"><div class="wrap">
  <div class="head"><h2>Built for the way you do business</h2><p>Use only the modules you need and add more as your business grows.</p></div>
  <div class="who">${AUDIENCE.map(([t, d]) => `<div><h3>${esc(t)}</h3><p>${esc(d)}</p></div>`).join('')}</div>
</div></section>

${shots.length ? `<section id="gallery" class="tab" role="tabpanel"><div class="wrap">
  <div class="head"><h2>A look inside OmniPOS</h2><p>Tap a screenshot to see it full size.</p></div>
  <div class="gallery">${shots.map((s, i) => `<figure><img src="${esc(s.src)}" alt="${esc(s.caption)}" loading="${i < 2 ? 'eager' : 'lazy'}" decoding="async"><figcaption>${esc(s.caption)}</figcaption></figure>`).join('')}</div>
</div></section>` : ''}

<section id="apps" class="tab" role="tabpanel"><div class="wrap">
  <div class="head"><h2>One system, several apps</h2><p>Add the apps your business needs. They all work with the same store data.</p></div>
  <div class="cells">${APPS.map(([t, d]) => `<div><h3>${esc(t)}</h3><p>${esc(d)}</p></div>`).join('')}</div>
</div></section>

<section id="start" class="tab" role="tabpanel"><div class="wrap">
  <div class="head"><h2>Up and running in three steps</h2></div>
  <div class="steps">${STEPS.map(([t, d]) => `<div><h3>${esc(t)}</h3><p>${esc(d)}</p></div>`).join('')}</div>
</div></section>

<section id="faq" class="tab" role="tabpanel"><div class="wrap">
  <div class="head"><h2>Frequently asked questions</h2></div>
  <div class="faq">${FAQ.map(([q, a]) => `<details class="q"><summary>${esc(q)}</summary><p>${esc(a)}</p></details>`).join('')}</div>
</div></section>

<section id="contact" class="tab" role="tabpanel"><div class="wrap contact-grid">
  <div class="cta-panel">
    <h2>Ready to see the plans?</h2>
    <p>Review the modules, subscriptions, cloud backup and AI options. All prices are in Philippine pesos.</p>
    <a class="btn" href="/pricing">View pricing</a>
  </div>
  <div>
    <h3 class="info-h">Contact us</h3>
    ${contactLines.length ? `<dl class="info">${contactLines.join('')}</dl>` : '<p>Open Help &gt; Support Ticket inside OmniPOS and we will get back to you.</p>'}
    <h3 class="info-h">Policies</h3>
    <div class="policies"><a href="${esc(info.termsUrl)}">Terms of Service</a><a href="${esc(info.privacyUrl)}">Privacy Policy</a><a href="${esc(info.refundUrl)}">Refund and Cancellation Policy</a></div>
  </div>
</div></section>
</main>

<footer><div class="wrap"><span>© ${year} ${esc(name)}. All rights reserved.</span><nav aria-label="Footer"><a href="/">Home</a><a href="/pricing">Pricing</a><a href="${esc(info.termsUrl)}">Terms</a><a href="${esc(info.privacyUrl)}">Privacy</a><a href="${esc(info.refundUrl)}">Refund policy</a></nav></div></footer>
${shots.length ? `<div class="lb${shots.length < 2 ? ' one' : ''}" id="lb" role="dialog" aria-modal="true" aria-label="Screenshot viewer"><button type="button" class="x" aria-label="Close">✕</button><button type="button" class="pv" aria-label="Previous screenshot">‹</button><img alt=""><div class="cap"></div><button type="button" class="nx" aria-label="Next screenshot">›</button></div>` : ''}
<script>(function(){
function hashId(){try{return decodeURIComponent(location.hash.slice(1))}catch(e){return ''}}
var bar=document.getElementById('tabs');
var links=[].slice.call(bar.querySelectorAll('a'));
var ids=links.map(function(a){return a.getAttribute('href').slice(1)});
var secs=ids.map(function(id){return document.getElementById(id)});
var nav=document.getElementById('tabnav');
var reduce=window.matchMedia&&window.matchMedia('(prefers-reduced-motion: reduce)').matches;
function cur(){for(var i=0;i<secs.length;i++)if(secs[i].classList.contains('active'))return ids[i];return ids[0]}
function show(id,scroll){
  if(ids.indexOf(id)<0){id=ids[0];scroll=false}
  secs.forEach(function(s){s.classList.toggle('active',s.id===id)});
  links.forEach(function(a){
    var on=a.getAttribute('href')==='#'+id;
    a.setAttribute('aria-selected',on?'true':'false');
    a.setAttribute('tabindex',on?'0':'-1');
    if(on){
      var x=a.getBoundingClientRect().left-bar.getBoundingClientRect().left+bar.scrollLeft-(bar.clientWidth-a.offsetWidth)/2;
      try{bar.scrollTo({left:Math.max(0,x),behavior:reduce?'auto':'smooth'})}catch(e){bar.scrollLeft=Math.max(0,x)}
    }
  });
  if(scroll){
    var off=62+(nav?nav.offsetHeight:44)+8;
    var top=document.getElementById(id).getBoundingClientRect().top;
    if(top<off||top>window.innerHeight*.6)window.scrollTo(0,Math.max(0,top+window.pageYOffset-off));
  }
}
function go(id){
  try{if(location.hash!=='#'+id)history.pushState(null,'','#'+id)}catch(x){}
  show(id,true);
}
links.forEach(function(a){a.addEventListener('click',function(e){e.preventDefault();go(a.getAttribute('href').slice(1))})});
bar.addEventListener('keydown',function(e){
  var i=ids.indexOf(cur()),n=ids.length,t=-1;
  if(e.key==='ArrowRight')t=(i+1)%n;else if(e.key==='ArrowLeft')t=(i-1+n)%n;else if(e.key==='Home')t=0;else if(e.key==='End')t=n-1;
  if(t<0)return;
  e.preventDefault();go(ids[t]);links[t].focus();
});
window.addEventListener('hashchange',function(){show(hashId(),true)});
show(hashId(),!!hashId());

/* Swipe left / right on the page content to move between tabs (phones). */
var sx=0,sy=0,sw=false;
document.addEventListener('touchstart',function(e){
  sw=e.touches.length===1&&!e.target.closest('#tabnav,.lb,.top');
  if(sw){sx=e.touches[0].clientX;sy=e.touches[0].clientY}
},{passive:true});
document.addEventListener('touchend',function(e){
  if(!sw||!e.changedTouches.length)return;sw=false;
  var dx=e.changedTouches[0].clientX-sx,dy=e.changedTouches[0].clientY-sy;
  if(Math.abs(dx)<90||Math.abs(dy)>Math.abs(dx)*.4)return;
  var i=ids.indexOf(cur())+(dx<0?1:-1);
  if(i>=0&&i<ids.length)go(ids[i]);
},{passive:true});

/* Screenshot viewer */
var lb=document.getElementById('lb');
if(lb){
  var imgs=[].slice.call(document.querySelectorAll('.gallery img')),at=0,last=null;
  var big=lb.querySelector('img'),cap=lb.querySelector('.cap'),xb=lb.querySelector('.x');
  var open=function(i){
    at=(i+imgs.length)%imgs.length;
    big.src=imgs[at].currentSrc||imgs[at].src;big.alt=imgs[at].alt;cap.textContent=imgs[at].alt;
    if(!lb.classList.contains('open')){last=document.activeElement;lb.classList.add('open');document.body.style.overflow='hidden'}
    xb.focus();
  };
  var close=function(){lb.classList.remove('open');document.body.style.overflow='';if(last&&last.focus)last.focus()};
  imgs.forEach(function(im,i){
    im.setAttribute('tabindex','0');im.setAttribute('role','button');im.setAttribute('aria-label','View larger: '+im.alt);
    im.addEventListener('click',function(){open(i)});
    im.addEventListener('keydown',function(e){if(e.key==='Enter'||e.key===' '){e.preventDefault();open(i)}});
  });
  xb.addEventListener('click',close);
  lb.querySelector('.pv').addEventListener('click',function(){open(at-1)});
  lb.querySelector('.nx').addEventListener('click',function(){open(at+1)});
  lb.addEventListener('click',function(e){if(e.target===lb)close()});
  document.addEventListener('keydown',function(e){
    if(!lb.classList.contains('open'))return;
    if(e.key==='Escape')close();else if(e.key==='ArrowLeft')open(at-1);else if(e.key==='ArrowRight')open(at+1);
  });
}
})();</script>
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
