'use strict';
/**
 * PUBLIC HOME PAGE — no login.
 *
 *   GET /               Home page (what OmniPOS is, features, apps, FAQ, contact)
 *   GET /robots.txt     Crawler rules (public pages allowed, /relay/ not)
 *   GET /sitemap.xml    Public pages only
 *   GET /home-assets/*  Optional screenshots dropped into RELAY/public/home-assets/ (png, jpg, jpeg, webp)
 *
 * Server-rendered HTML with no external resources (same approach as legal-pages.js). A small inline script adds the tabs and the
 * gallery effects (reveal on scroll, device frames with 3D tilt, and a viewer with zoom / pan, filmstrip, slideshow, swipe / keyboard / Back button); the page still
 * reads fine without it (the screenshots are plain links to the image).
 * Business name, email, phone and address come from the same OMNIPOS_PUBLIC_* env values used by /pricing and the legal pages.
 *
 * SCREENSHOTS: upload them in RELAY Admin > Screenshots / Images and tick "Show on homepage" (server.js passes loadGallery).
 * Each image can have a category (POS terminal, Sales report, ...): loadGallery returns { src, caption, cat, catLabel } and, when two or
 * more categories are used, the gallery shows filter chips (All / POS terminal / ...).
 * They appear in the App tour tab in the order set there (up to 12), with the caption you type. Files dropped into
 * public/home-assets/ (e.g. 01-terminal.png) still work and are listed after those. With no images the tab is hidden.
 */
const fs = require('fs');
const path = require('path');
const express = require('express');
const { publicBusinessInfo } = require('./public-pricing');

const ASSET_DIR = path.join(__dirname, 'public', 'home-assets');
const IMG_RE = /\.(png|jpe?g|webp)$/i;
const MAX_SHOTS = 60;
const INITIAL_SHOTS = 12;   // tiles shown before the "Show all" button

function esc(s) {
    return String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}
// Safe CSS url("...") for a style attribute (the caller still runs it through esc()).
function cssUrl(u) {
    return 'url("' + String(u).replace(/[\\"()\s<>]/g, (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase().padStart(2, '0')) + '")';
}
function jsonForHtml(o) {
    return JSON.stringify(o).replace(/</g, '\\u003c').replace(/>/g, '\\u003e').replace(/&/g, '\\u0026').replace(/\u2028/g, '\\u2028').replace(/\u2029/g, '\\u2029');
}

let dbCache = { at: 0, list: [], gen: 0 };
let dbInflight = null;
async function dbShots(loadGallery) {
    if (typeof loadGallery !== 'function') return [];
    if (Date.now() - dbCache.at < 60 * 1000) return dbCache.list;
    if (!dbInflight) {
        // One database read at a time (many visitors at once share it), and a result that was started before invalidate() is dropped.
        const state = { gen: dbCache.gen };
        state.p = Promise.resolve().then(() => loadGallery()).then((list) => {
            if (state.gen === dbCache.gen) dbCache = { at: Date.now(), list: Array.isArray(list) ? list.slice(0, MAX_SHOTS) : [], gen: state.gen };
        }, () => {
            // Database hiccup: keep the last good list and try again in about 30 seconds.
            if (state.gen === dbCache.gen) dbCache = { at: Date.now() - 30 * 1000, list: dbCache.list, gen: state.gen };
        }).then(() => { if (dbInflight === state) dbInflight = null; });
        dbInflight = state;
    }
    const cur = dbInflight;
    if (cur) await cur.p;
    return dbCache.list;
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
                const enc = encodeURIComponent(f).replace(/[!'()*]/g, (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase());
                return { src: '/home-assets/' + enc, caption };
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
        .concat(shots.length ? [['gallery', 'App tour']] : [])
        .concat([['apps', 'Apps'], ['start', 'Get started'], ['faq', 'FAQ'], ['contact', 'Contact']]);
    const ld = {
        '@context': 'https://schema.org',
        '@graph': [
            Object.assign({ '@type': 'Organization', name, url: base + '/' }, info.email ? { email: info.email } : {}, info.phone ? { telephone: info.phone } : {}),
            Object.assign({ '@type': 'SoftwareApplication', name: 'OmniPOS', applicationCategory: 'BusinessApplication', operatingSystem: 'Android', description: desc, url: base + '/' },
                shots.length ? { screenshot: shots.map((x) => Object.assign({ '@type': 'ImageObject', contentUrl: base + x.src, name: x.caption }, x.detail ? { description: x.detail } : {})) } : {}),
            { '@type': 'FAQPage', mainEntity: FAQ.map(([q, a]) => ({ '@type': 'Question', name: q, acceptedAnswer: { '@type': 'Answer', text: a } })) }
        ]
    };
    // Categories that appear on the homepage, in the order of the first image that uses them (for the filter chips).
    const cats = [];
    shots.forEach((x) => {
        if (!x.cat || !x.catLabel) return;
        const c = cats.find((k) => k.id === x.cat);
        if (c) c.n += 1; else cats.push({ id: x.cat, label: x.catLabel, n: 1 });
    });
    const contactLines = [];
    if (info.email) contactLines.push(`<dt>Email</dt><dd><a href="mailto:${esc(info.email)}">${esc(info.email)}</a></dd>`);
    if (info.phone) contactLines.push(`<dt>Phone</dt><dd>${esc(info.phone)}</dd>`);
    if (info.address) contactLines.push(`<dt>Address</dt><dd>${esc(info.address)}</dd>`);
    const terms = info.termsUrl || '/terms', privacy = info.privacyUrl || '/privacy', refund = info.refundUrl || '/refund';
    const year = new Date().getFullYear();
    return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>${esc(title)}</title>
<meta name="description" content="${esc(desc)}">
<meta name="theme-color" content="#0b1b34">
<meta name="robots" content="index,follow,max-image-preview:large">
<link rel="canonical" href="${esc(base + '/')}">
<meta property="og:type" content="website">
<meta property="og:site_name" content="${esc(name)}">
<meta property="og:title" content="${esc(title)}">
<meta property="og:description" content="${esc(desc)}">
<meta property="og:url" content="${esc(base + '/')}">
${shots.length ? `<meta property="og:image" content="${esc(base + shots[0].src)}">
<meta property="og:image:alt" content="${esc(shots[0].caption)}">` : ''}
<meta name="twitter:title" content="${esc(title)}">
<meta name="twitter:description" content="${esc(desc)}">
<meta name="twitter:card" content="${shots.length ? 'summary_large_image' : 'summary'}">
<script type="application/ld+json">${jsonForHtml(ld)}</script>
<script>document.documentElement.className+=' js'</script>
<style>
:root{color-scheme:light;--bg:#f4f7fb;--surface:#fff;--ink:#0b1b34;--text:#17263f;--muted:#566884;--rule:#d3dce9;--brand:#2563d0;--tag:#ffc93c;--navy:#0b1b34}
@media(prefers-color-scheme:dark){:root{color-scheme:dark;--bg:#08111e;--surface:#0e1c2f;--ink:#f0f5fc;--text:#e4ecf8;--muted:#9fb1cb;--rule:#22344d;--brand:#7fb0ff;--navy:#0d2038}}
*{box-sizing:border-box}
html{scroll-padding-top:64px}
body{margin:0;background:var(--bg);color:var(--text);font:16px/1.6 system-ui,-apple-system,"Segoe UI",Roboto,"Helvetica Neue",Arial,sans-serif;-webkit-text-size-adjust:100%}
a{color:var(--brand)}
:focus-visible{outline:3px solid var(--brand);outline-offset:3px;border-radius:4px}
.wrap{max-width:1160px;margin:0 auto;padding:0 max(24px,env(safe-area-inset-right)) 0 max(24px,env(safe-area-inset-left))}
.top{position:relative;z-index:20;background:var(--bg);border-bottom:1px solid var(--rule)}
.top .wrap{display:flex;align-items:center;gap:20px;min-height:54px}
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
button.btn{font-family:inherit;font-weight:750;line-height:1.2;cursor:pointer}
.skip{position:absolute;left:12px;top:-64px;z-index:60;background:var(--tag);color:#0b1b34;font-weight:750;padding:10px 16px;border-radius:8px;text-decoration:none}
.skip:focus{top:12px}
main:focus{outline:none}
header.hero{background:var(--navy);color:#fff;padding:clamp(24px,3.4vw,46px) 0}
header.hero :focus-visible{outline-color:var(--tag)}
.hero-grid{display:grid;grid-template-columns:minmax(0,1.4fr) minmax(0,.6fr);gap:40px;align-items:center}
.hero h1{margin:0 0 14px;font-size:clamp(30px,4.4vw,52px);line-height:1.05;letter-spacing:-.04em;font-weight:800;max-width:22ch;text-wrap:balance}
.hero p.lead{margin:0 0 20px;max-width:60ch;color:#b9c9e2;font-size:clamp(15px,1.4vw,17px);line-height:1.55}
.cta{display:flex;flex-wrap:wrap;gap:12px}
.chips{display:flex;flex-wrap:wrap;gap:8px;margin:18px 0 0;padding:0;list-style:none}
.chips li{font-size:13px;font-weight:650;color:#cfe0f7;padding:5px 12px;border-radius:999px;box-shadow:inset 0 0 0 1px rgba(255,255,255,.22)}
.rcp-wrap{justify-self:center;width:min(270px,100%);transform:rotate(2deg);filter:drop-shadow(0 26px 34px rgba(0,0,0,.42))}
.receipt{background:#fbfbf8;color:#1b1b1b;padding:18px 16px 30px;font:12px/1.5 ui-monospace,SFMono-Regular,Menlo,Consolas,"Courier New",monospace;-webkit-mask:linear-gradient(#000 0 0) top/100% calc(100% - 8px) no-repeat,conic-gradient(from -45deg at bottom,#0000,#000 1deg 89deg,#0000 90deg) bottom/16px 8px repeat-x;mask:linear-gradient(#000 0 0) top/100% calc(100% - 8px) no-repeat,conic-gradient(from -45deg at bottom,#0000,#000 1deg 89deg,#0000 90deg) bottom/16px 8px repeat-x}
.receipt .c{text-align:center}
.receipt .st{font-weight:800;font-size:14px;letter-spacing:.02em}
.receipt .r{display:flex;justify-content:space-between;gap:10px}
.receipt .r span:first-child{min-width:0}
.receipt hr{border:0;border-top:1px dashed #8a8a84;margin:10px 0}
.receipt .lv{display:inline-block;background:#1b1b1b;color:#fbfbf8;padding:0 5px;margin-left:4px;font-size:11px}
.receipt .tot{font-size:16px;font-weight:800}
.receipt .bar{height:34px;margin:12px 0 0;background:repeating-linear-gradient(90deg,#1b1b1b 0 2px,#0000 2px 4px,#1b1b1b 4px 5px,#0000 5px 8px,#1b1b1b 8px 11px,#0000 11px 12px)}
.rcp-note{margin:12px 0 0;text-align:center;color:#8fa4c4;font-size:13px}
nav.tabs{position:sticky;top:0;z-index:15;transition:box-shadow .25s ease;background:var(--bg);border-bottom:1px solid var(--rule)}
.navrow{display:flex;align-items:center;gap:12px}
.tablist{display:flex;gap:4px;overflow-x:auto;scrollbar-width:none;flex:1;min-width:0}
.tablist::-webkit-scrollbar{display:none}
.btn.navcta{flex:none;min-height:34px;padding:6px 14px;font-size:14px;white-space:nowrap;opacity:0;visibility:hidden;transform:translateY(-3px);transition:opacity .2s ease,transform .2s ease,visibility 0s linear .2s}
nav.tabs.stuck .btn.navcta{opacity:1;visibility:visible;transform:none;transition-delay:0s}
.tablist a{white-space:nowrap;text-decoration:none;color:var(--muted);padding:12px 14px 10px;font-weight:650;font-size:15px;border-radius:0;box-shadow:inset 0 -3px 0 transparent}
.tablist a:hover{color:var(--ink)}
.tablist a[aria-selected=true]{color:var(--ink);font-weight:750;box-shadow:inset 0 -3px 0 var(--tag)}
html.js main>section.tab:not(.active){display:none}
section{padding:clamp(24px,3.4vw,36px) 0 clamp(32px,4.4vw,52px)}
.head{margin-bottom:clamp(16px,2.2vw,24px)}
.head h2{margin:0 0 6px;font-size:clamp(24px,3vw,34px);letter-spacing:-.04em;line-height:1.08;font-weight:800;color:var(--ink);max-width:26ch;text-wrap:balance}
.head p{margin:0;color:var(--muted);max-width:58ch}
.ledger{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));column-gap:56px}
.ledger>div{padding:14px 0 16px;border-top:1px solid var(--rule)}
.ledger h3,.cells h3,.steps h3{margin:0 0 4px;font-size:17px;letter-spacing:-.01em;color:var(--ink)}
.ledger p,.cells p,.steps p{margin:0;color:var(--muted);font-size:15px;max-width:52ch}
.ledger>div:hover h3{color:var(--brand)}
.who{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:40px 56px}
.who>div{border-top:3px solid var(--ink);padding-top:16px}
.who h3{margin:0 0 6px;font-size:clamp(20px,2.4vw,26px);letter-spacing:-.03em;line-height:1.15;color:var(--ink)}
.who p{margin:0;color:var(--muted);max-width:46ch}
.cells{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:1px;background:var(--rule);border:1px solid var(--rule);border-radius:10px;overflow:hidden}
.cells>div{background:var(--surface);padding:20px 20px 22px}
.gallery{display:grid;gap:22px 18px;grid-template-columns:repeat(auto-fill,minmax(min(100%,230px),1fr));counter-reset:g}
html.js .gallery:not(.all):not(.filtering) .shot.extra{display:none}
html.js .gallery .shot.nf{display:none}
.gchips{display:none}
html.js .gchips{display:flex;flex-wrap:wrap;gap:8px;margin:0 0 20px}
.gchip{font:inherit;font-size:13.5px;font-weight:650;color:var(--text);background:var(--surface);border:1px solid var(--rule);border-radius:999px;padding:6px 14px;cursor:pointer;transition:background-color .2s ease,border-color .2s ease,color .2s ease}
.gchip span{opacity:.6;font-weight:600;margin-left:2px}
.gchip:hover{border-color:var(--brand)}
.gchip[aria-pressed=true]{background:var(--ink);border-color:var(--ink);color:var(--bg)}
.gal-more{display:none}
html.js .gal-more{display:flex;justify-content:center;margin-top:26px}
html.js .gal-more[hidden]{display:none}
.shot{margin:0;transition:opacity .7s ease,transform .7s cubic-bezier(.2,.7,.2,1);transition-delay:var(--d,0ms)}
.shot.fail{display:none}
html.rv-on .shot:not(.in){opacity:0;transform:translateY(24px)}
.shot-media{position:relative;display:block;aspect-ratio:4/3;overflow:hidden;isolation:isolate;border-radius:14px;border:1px solid var(--rule);background:var(--surface);cursor:zoom-in;text-decoration:none;box-shadow:0 1px 2px rgba(11,27,52,.08);transition:transform .35s cubic-bezier(.2,.7,.2,1),box-shadow .35s ease,border-color .25s ease;-webkit-tap-highlight-color:transparent}
.shot-media:before{content:"";position:absolute;inset:-28px;z-index:-1;background:var(--bgimg) center/cover no-repeat;filter:blur(22px) saturate(1.3);opacity:.45;transform:scale(1.08)}
.dev{position:absolute;left:50%;top:50%;width:100%;height:100%;transform:translate(-50%,-50%) perspective(900px) rotateX(var(--rx,0deg)) rotateY(var(--ry,0deg)) scale(var(--sc,1));transition:transform .35s cubic-bezier(.2,.7,.2,1)}
.dev img{position:absolute;inset:0;width:100%;height:100%;object-fit:contain;filter:drop-shadow(0 10px 18px rgba(0,0,0,.25));transition:opacity .45s ease}
.shot[data-dev] .dev{--bz:5px;--top:5px;--rad:20px;border-radius:var(--rad);background:#0a1220;box-shadow:0 0 0 1px rgba(255,255,255,.16),0 22px 34px -14px rgba(0,0,0,.6)}
.shot[data-o=t] .dev{width:auto;height:88%;aspect-ratio:var(--ar)}
.shot[data-o=w] .dev{width:90%;height:auto;aspect-ratio:var(--ar)}
@supports(width:1cqw){
.shot[data-dev] .shot-media{container-type:size}
.shot[data-o=t] .dev{height:88cqh;width:calc((88cqh - var(--top) - var(--bz)) * var(--ar) + 2 * var(--bz));aspect-ratio:auto}
.shot[data-o=w] .dev{width:90cqw;height:calc((90cqw - 2 * var(--bz)) / var(--ar) + var(--top) + var(--bz));aspect-ratio:auto}
}
.shot[data-dev] .dev img{left:var(--bz);top:var(--top);width:calc(100% - 2 * var(--bz));height:calc(100% - var(--top) - var(--bz));right:auto;bottom:auto;border-radius:calc(var(--rad) - var(--bz));filter:none}
.shot[data-dev=tablet] .dev{--bz:7px;--top:7px;--rad:14px}
.shot[data-dev=web] .dev{--bz:2px;--top:18px;--rad:9px}
.shot[data-dev=web] .dev img{border-radius:0 0 calc(var(--rad) - 2px) calc(var(--rad) - 2px)}
.shot[data-dev=phone] .dev:after{content:"";position:absolute;right:-3px;top:22%;width:3px;height:14%;border-radius:0 2px 2px 0;background:#1d2a40}
.shot[data-dev=web] .dev:before{content:"";position:absolute;left:8px;top:6px;width:6px;height:6px;border-radius:50%;background:#ff5f57;box-shadow:10px 0 #febc2e,20px 0 #28c840}
.shot figcaption small{display:block;margin-top:1px;font-size:12px;font-weight:600;color:var(--muted)}
html.js .shot:not(.ready) .dev img{opacity:0}
html.js .shot:not(.ready) .shot-media{background:linear-gradient(100deg,var(--surface) 30%,var(--rule) 50%,var(--surface) 70%) 0 0/300% 100%}
.shot .glow{position:absolute;inset:0;pointer-events:none;opacity:0;transition:opacity .3s ease;background:radial-gradient(260px circle at var(--mx,50%) var(--my,50%),rgba(255,255,255,.2),transparent 62%)}
.shot .zoom{position:absolute;right:12px;bottom:12px;display:grid;place-items:center;width:36px;height:36px;border-radius:50%;background:rgba(11,27,52,.74);color:#fff;opacity:0;transform:scale(.8);transition:opacity .25s ease,transform .25s ease}
.shot figcaption{display:flex;gap:8px;align-items:baseline;margin-top:9px;font-weight:650;font-size:13.5px;line-height:1.35;color:var(--ink)}
.shot figcaption:before{counter-increment:g;content:counter(g,decimal-leading-zero);font-size:12px;font-weight:700;letter-spacing:.06em;color:var(--brand);font-variant-numeric:tabular-nums}
@media(hover:hover){
.shot-media:hover{transform:translateY(-5px);box-shadow:0 22px 44px -18px rgba(11,27,52,.5);border-color:var(--brand)}
.shot-media:hover .dev{--sc:1.03}
.shot-media.tilt .dev{transition-duration:.12s}
.shot-media:hover .glow,.shot-media:hover .zoom,.shot-media:focus-visible .zoom{opacity:1}
.shot-media:hover .zoom,.shot-media:focus-visible .zoom{transform:none}
}
@media(hover:none){.shot .zoom{opacity:.9;transform:none}}
@media(prefers-reduced-motion:reduce){.shot,.shot-media,.dev,.dev img,.shot .glow,.shot .zoom{transition:none}.shot-media:hover{transform:none}.shot-media:hover .dev{--sc:1}}
nav.tabs.stuck{box-shadow:0 8px 24px -14px rgba(11,27,52,.45)}
@supports(background:color-mix(in srgb,red,blue)){.top,nav.tabs{background:color-mix(in srgb,var(--bg) 88%,transparent);-webkit-backdrop-filter:saturate(1.4) blur(10px);backdrop-filter:saturate(1.4) blur(10px)}}
.cells>div{transition:background-color .25s ease}
.cells>div:hover{background:var(--bg)}
.who>div{transition:border-color .25s ease}
.who>div:hover{border-top-color:var(--brand)}
.btn{transition:transform .2s ease,filter .2s ease,background-color .2s ease}
.btn:hover{transform:translateY(-1px)}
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
.lb{position:fixed;inset:0;z-index:50;display:none;flex-direction:column;background:rgba(4,9,20,.94);color:#e8effb}
@supports((-webkit-backdrop-filter:blur(1px)) or (backdrop-filter:blur(1px))){.lb{background:rgba(4,9,20,.78);-webkit-backdrop-filter:blur(16px) saturate(1.2);backdrop-filter:blur(16px) saturate(1.2)}}
.lb:fullscreen{background:#040914}
.lb.open{display:flex}
.lb svg{display:block}
.lb .bar{flex:none;display:flex;align-items:center;gap:6px;padding:max(10px,env(safe-area-inset-top)) max(12px,env(safe-area-inset-right)) 6px max(16px,env(safe-area-inset-left))}
.lb .ct{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;color:#cfdcf2;font-size:14px;font-weight:650;letter-spacing:.02em;font-variant-numeric:tabular-nums}
.lb button{display:grid;place-items:center;flex:none;min-width:40px;height:40px;padding:0 10px;border-radius:999px;border:1px solid rgba(255,255,255,.22);background:rgba(255,255,255,.1);color:#fff;font:inherit;font-size:20px;line-height:1;cursor:pointer;transition:background-color .2s ease}
.lb button:hover{background:rgba(255,255,255,.22)}
.lb button[hidden]{display:none}
.lb .zr{font-size:13px;font-weight:700;min-width:58px;font-variant-numeric:tabular-nums}
.lb .pl[aria-pressed=true]{background:var(--tag);border-color:var(--tag);color:#0b1b34}
.lb .pl .i2,.lb .pl[aria-pressed=true] .i1{display:none}
.lb .pl[aria-pressed=true] .i2{display:block}
.lb .stage{position:relative;flex:1;min-height:0;overflow:hidden;touch-action:none;-webkit-user-select:none;user-select:none}
.lb.zoomed .stage{cursor:grab}
.lb.grab .stage{cursor:grabbing}
.lb .zm{position:absolute;inset:0;padding:4px 12px;display:flex;align-items:center;justify-content:center;transform-origin:50% 50%;will-change:transform}
.lb .zm.sm{transition:transform .24s cubic-bezier(.2,.8,.2,1)}
.lb .zm img{display:block;max-width:100%;max-height:100%;width:auto;height:auto;border-radius:10px;background:#0b1b34;box-shadow:0 30px 80px -24px rgba(0,0,0,.75);pointer-events:none;-webkit-user-drag:none}
.lb .zm img.ld{opacity:0}
.lb .pv,.lb .nx{position:absolute;top:50%;margin-top:-23px;width:46px;height:46px;padding:0;font-size:24px;z-index:2}
.lb .pv{left:12px}
.lb .nx{right:12px}
.lb.one .pv,.lb.one .nx,.lb.one .pl,.lb.one .film{display:none}
.lb .spin{position:absolute;left:50%;top:50%;width:34px;height:34px;margin:-17px 0 0 -17px;border-radius:50%;border:3px solid rgba(255,255,255,.25);border-top-color:#fff;opacity:0;pointer-events:none}
.lb.busy .spin{opacity:1}
.lb .foot{flex:none;display:flex;flex-wrap:wrap;align-items:baseline;justify-content:center;gap:4px 16px;padding:8px 16px 4px}
.lb .cap{font-weight:650;font-size:15px;text-align:center;max-width:min(92vw,720px)}
.lb .orig{color:#cfdcf2;font-size:13.5px;font-weight:650;text-decoration:none;white-space:nowrap}
.lb .orig:hover{color:#fff;text-decoration:underline;text-underline-offset:4px}
.lb .film{position:relative;flex:none;display:flex;gap:8px;overflow-x:auto;scrollbar-width:none;touch-action:pan-x;padding:6px max(16px,env(safe-area-inset-left)) 8px}
.lb .film::-webkit-scrollbar{display:none}
.lb .film button:first-child{margin-left:auto}
.lb .film button:last-child{margin-right:auto}
.lb .film button{width:64px;height:46px;min-width:0;padding:0;border-radius:8px;overflow:hidden;border:2px solid transparent;background:#0b1b34;opacity:.55;transition:opacity .2s ease,border-color .2s ease}
.lb .film button:hover{opacity:.9}
.lb .film button.on{opacity:1;border-color:var(--tag)}
.lb .film img{display:block;width:100%;height:100%;object-fit:cover}
.lb .pbar{flex:none;height:3px;margin-bottom:env(safe-area-inset-bottom)}
.lb.playing .pbar{background:rgba(255,255,255,.14)}
.lb .pbar i{display:block;height:100%;background:var(--tag);transform-origin:0 50%;transform:scaleX(0)}
.lb .pbar.run i{animation:pbar var(--dly,4500ms) linear forwards}
@keyframes pbar{to{transform:scaleX(1)}}

/* App tour workbench: dark panel with search, module index and spec cards (always dark, in light and dark mode) */
.sr{position:absolute;width:1px;height:1px;margin:-1px;padding:0;overflow:hidden;clip:rect(0 0 0 0);white-space:nowrap;border:0}
.tour{--t-bg:#060d19;--t-panel:#0b1626;--t-line:#1c2d47;--t-text:#d9e6f8;--t-mut:#8ea3c2;--t-acc:#5fd0ff;position:relative;isolation:isolate;background:var(--t-bg);color:var(--t-text);border:1px solid var(--t-line);border-radius:14px;overflow:hidden}
.tour:before{content:"";position:absolute;inset:0;z-index:-1;pointer-events:none;background-image:linear-gradient(rgba(95,208,255,.045) 1px,transparent 1px),linear-gradient(90deg,rgba(95,208,255,.045) 1px,transparent 1px);background-size:28px 28px}
.tour :focus-visible{outline-color:var(--t-acc)}
.tbar{display:flex;flex-wrap:wrap;gap:12px 20px;align-items:center;justify-content:space-between;padding:14px 18px;border-bottom:1px solid var(--t-line)}
.gsearch,.gcount{display:none}
html.js .gsearch{display:flex}
html.js .gcount{display:block}
.gsearch{align-items:center;gap:10px;flex:1 1 300px;max-width:480px;min-height:42px;padding:0 12px;background:var(--t-panel);border:1px solid var(--t-line);border-radius:8px;color:var(--t-mut);transition:border-color .2s ease}
.gsearch:focus-within{border-color:var(--t-acc)}
.gsearch:focus-within :focus-visible{outline:0}
.gsearch input{flex:1;min-width:0;border:0;background:transparent;color:var(--t-text);font:14px ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;padding:10px 0}
.gsearch input::placeholder{color:var(--t-mut);opacity:.8}
.gsearch input::-webkit-search-cancel-button{filter:invert(.8)}
.gsearch kbd{font:12px ui-monospace,Menlo,Consolas,monospace;color:var(--t-mut);border:1px solid var(--t-line);border-radius:4px;padding:1px 6px}
.gcount{margin:0;font:13px ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;color:var(--t-mut);font-variant-numeric:tabular-nums}
.gcount b{color:var(--t-acc);font-weight:700}
.tbody{display:grid;grid-template-columns:minmax(0,1fr)}
.tmain{min-width:0;padding:18px}
html.js .tour .gchips{display:flex;flex-direction:row;gap:6px;margin:0;padding:12px 14px;overflow-x:auto;scrollbar-width:none;border-bottom:1px solid var(--t-line)}
html.js .tour .gchips::-webkit-scrollbar{display:none}
.tour .gchip{flex:none;display:flex;align-items:center;justify-content:space-between;gap:12px;width:auto;text-align:left;font-size:13.5px;font-weight:600;color:var(--t-mut);background:transparent;border:1px solid transparent;border-radius:6px;padding:8px 10px;transition:background-color .15s ease,color .15s ease}
.tour .gchip span{font:12px ui-monospace,Menlo,Consolas,monospace;opacity:1;color:var(--t-mut);font-variant-numeric:tabular-nums}
.tour .gchip:hover{background:rgba(95,208,255,.08);border-color:transparent;color:#fff}
.tour .gchip[aria-pressed=true]{background:rgba(95,208,255,.14);border-color:rgba(95,208,255,.35);color:#fff}
.tour .gchip[aria-pressed=true] span{color:var(--t-acc)}
@media(min-width:900px){
  .tbody.has-idx{grid-template-columns:236px minmax(0,1fr)}
  html.js .tour .gchips{position:sticky;top:64px;align-self:start;flex-direction:column;gap:2px;max-height:calc(100vh - 84px);overflow-y:auto;padding:14px;border-bottom:0;border-right:1px solid var(--t-line)}
  .tour .gchip{width:100%}
}
.tour .gallery{gap:16px;grid-template-columns:repeat(auto-fill,minmax(min(100%,var(--tw,250px)),1fr))}
.gdens{display:none;border:1px solid var(--t-line);border-radius:8px;overflow:hidden}
html.js .gdens{display:inline-flex}
.gdens button{font:600 12px ui-monospace,Menlo,Consolas,monospace;min-width:38px;min-height:40px;padding:0 10px;border:0;border-right:1px solid var(--t-line);background:transparent;color:var(--t-mut);cursor:pointer}
.gdens button:last-child{border-right:0}
.gdens button:hover{color:#fff}
.gdens button[aria-pressed=true]{background:rgba(95,208,255,.14);color:var(--t-acc)}
.tour .shot{display:flex;flex-direction:column;background:var(--t-panel);border:1px solid var(--t-line);border-radius:10px;overflow:hidden;transition:border-color .2s ease,opacity .7s ease,transform .7s cubic-bezier(.2,.7,.2,1)}
.tour .shot:hover{border-color:rgba(95,208,255,.55)}
.shead{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:8px 12px;border-bottom:1px solid var(--t-line);font:12px ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;color:var(--t-mut)}
.stag{color:var(--t-acc);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.sspec{flex:none;font-variant-numeric:tabular-nums}
.tour .shot-media{border:0;border-radius:0;aspect-ratio:4/3;background:#050b15;box-shadow:none}
.tour .shot-media:hover{transform:none;box-shadow:none;border-color:transparent}
.tour .shot figcaption{display:block;margin:0;padding:12px 14px 15px;font-size:inherit;font-weight:inherit;color:var(--t-text);border-top:1px solid var(--t-line)}
.tour .shot figcaption:before{content:none}
.tour .shot figcaption strong{display:block;font-size:15px;line-height:1.3;letter-spacing:-.01em;color:#fff}
.sd{margin:6px 0 0;font-size:13.5px;line-height:1.5;color:var(--t-mut);display:-webkit-box;-webkit-line-clamp:3;-webkit-box-orient:vertical;overflow:hidden}
.gempty{margin:0;padding:48px 12px;text-align:center;color:var(--t-mut)}
.tour .btn.dark{background:var(--t-acc);color:#04121f}
.lb .det{flex:0 0 100%;max-width:none;box-sizing:border-box;padding:0 max(16px,calc(50% - 360px));max-height:4.6em;overflow:auto;text-align:center;font-size:13.5px;line-height:1.5;color:#b9c9e2}
.lb .det:empty{display:none}
.lb .keys{flex:0 0 100%;text-align:center;font:12px ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;color:#7d92b3}
@media(hover:none){.lb .keys,.gsearch kbd{display:none}}
@media(prefers-reduced-motion:reduce){.tour .shot,.gsearch,.tour .gchip{transition:none}}
.lb :focus-visible{outline-color:var(--tag)}
@media(max-width:520px){.lb .bar{gap:4px}.lb button{min-width:38px;height:38px;padding:0 8px}.lb .zr{min-width:52px}.lb .film button{width:54px;height:40px}.lb .pv,.lb .nx{width:40px;height:40px;margin-top:-20px}}
@media(hover:none){.lb .zo,.lb .zi{display:none}}
@media(max-width:900px){.btn.navcta{display:none}.hero-grid{grid-template-columns:minmax(0,1fr) 230px;gap:28px;align-items:center}.hero h1{max-width:22ch}.rcp-wrap{width:230px}.rcp-note{display:none}.cells{grid-template-columns:repeat(2,minmax(0,1fr))}.steps{grid-template-columns:1fr;gap:26px}.contact-grid{grid-template-columns:1fr;gap:32px}}
@media(max-width:700px){.chips{display:none}html.js .gchips{flex-wrap:nowrap;overflow-x:auto;scrollbar-width:none;margin-right:-16px;padding-right:16px}.gchips::-webkit-scrollbar{display:none}.gchip{flex:none}.hero-grid{grid-template-columns:1fr;gap:24px}.rcp-wrap{width:min(270px,100%)}.gallery{grid-template-columns:repeat(2,minmax(0,1fr));gap:16px 10px}.shot figcaption{font-size:12.5px;gap:6px}.shot-media{border-radius:10px}.ledger,.who{grid-template-columns:1fr}.who{gap:28px}.rcp-wrap{transform:none;max-height:210px;overflow:hidden;filter:none;-webkit-mask-image:linear-gradient(#000 45%,#0000);mask-image:linear-gradient(#000 45%,#0000)}.rcp-note{display:none}header.hero{padding:30px 0 0}.hero p.lead{margin-bottom:22px}}
@media(max-width:520px){.wrap{padding:0 max(16px,env(safe-area-inset-right)) 0 max(16px,env(safe-area-inset-left))}.cta .btn{flex:1 1 140px;padding:10px 12px}.cells{grid-template-columns:1fr}.toplink{display:none}.tablist a{padding:12px 11px 10px;font-size:14px}dl.info{grid-template-columns:76px 1fr}}
@media(prefers-reduced-motion:no-preference){
@keyframes feed{from{clip-path:inset(0 0 100% 0)}to{clip-path:inset(0 0 0 0)}}
.receipt{animation:feed 1.9s steps(34,end) .25s both}
details.q[open] p{animation:qin .22s ease both}
@keyframes qin{from{opacity:0;transform:translateY(-4px)}to{opacity:1;transform:none}}
@keyframes tabin{from{opacity:0;transform:translateY(10px)}to{opacity:1;transform:none}}
html.js main>section.tab.active{animation:tabin .4s cubic-bezier(.2,.7,.2,1) both}
@keyframes lbin{from{opacity:0}to{opacity:1}}
@keyframes lbout{to{opacity:0}}
.lb.open{animation:lbin .22s ease both}
.lb.open.out{animation:lbout .18s ease both}
@keyframes spin{to{transform:rotate(360deg)}}
.lb.busy .spin{animation:spin .8s linear infinite}
@keyframes sk{to{background-position:-200% 0}}
html.js .shot:not(.ready) .shot-media{animation:sk 1.5s linear infinite}
}
@media print{.top,nav.tabs,.skip,.gal-more,.lb,.cta,.chips,.rcp-wrap,.rcp-note{display:none!important}html.js main>section.tab:not(.active),html.js .gallery .shot.extra,html.js .gallery .shot.nf{display:block!important}.gchips{display:none!important}.shot{opacity:1!important;transform:none!important}header.hero{background:#fff;color:#000;padding:16px 0}.hero p.lead{color:#333}section{break-inside:avoid-page}}
</style>
</head>
<body>
<a class="skip" href="#main">Skip to content</a>
<div class="top"><div class="wrap">
  <a class="brand" href="/" aria-label="OmniPOS home"><b>Omni</b>POS</a>
  <a class="toplink" href="/pricing">Pricing</a>
  <a class="btn dark sm" href="/pricing">View pricing</a>
</div></div>

<header class="hero"><div class="wrap hero-grid">
  <div>
    <h1>Run your whole store from one simple app.</h1>
    <p class="lead">OmniPOS helps Philippine retail and food businesses sell faster, keep track of stock, understand their numbers and manage their team. It runs on your own Android phone or tablet.</p>
    <div class="cta"><a class="btn" href="/pricing">See pricing</a><a class="btn ghost" href="/pricing#downloads">Download the app</a><a class="btn ghost" href="/apps">App Store</a></div>
    <ul class="chips" aria-label="Highlights"><li>Android phone &amp; tablet</li><li>Keeps selling even offline</li><li>Tagalog &amp; English AI assistant</li><li>Multi-branch</li></ul>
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

<nav class="tabs" id="tabnav" aria-label="Page sections"><div class="wrap navrow"><div class="tablist" id="tabs" role="tablist">${tabLinks(tabs)}</div><a class="btn navcta" href="/pricing">View pricing</a></div></nav>

<main id="main" tabindex="-1">
<section id="features" class="tab active" role="tabpanel"><div class="wrap">
  <div class="head"><h2>Everything a store needs, in one place</h2><p>From the first sale of the day to the end-of-day report, OmniPOS covers the work behind the counter.</p></div>
  <div class="ledger">${FEATURES.map(([t, d]) => `<div><h3>${esc(t)}</h3><p>${esc(d)}</p></div>`).join('')}</div>
</div></section>

<section id="who" class="tab" role="tabpanel"><div class="wrap">
  <div class="head"><h2>Built for the way you do business</h2><p>Use only the modules you need and add more as your business grows.</p></div>
  <div class="who">${AUDIENCE.map(([t, d]) => `<div><h3>${esc(t)}</h3><p>${esc(d)}</p></div>`).join('')}</div>
</div></section>

${shots.length ? `<section id="gallery" class="tab" role="tabpanel"><div class="wrap">
  <div class="head"><h2>Take a tour of OmniPOS</h2><p>${shots.length} real screens from the app${cats.length > 1 ? `, grouped into ${cats.length} modules` : ''}. Filter by module or search by keyword, then open any screen to zoom, pan or play a slideshow.</p></div>
  <div class="tour">
    <div class="tbar">
      <label class="gsearch"><span class="sr">Search screens</span><svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true"><circle cx="11" cy="11" r="7"/><path d="M20 20l-3.5-3.5"/></svg><input type="search" id="gq" placeholder="Search screens: printer, BIR, stock" autocomplete="off" spellcheck="false"><kbd aria-hidden="true">/</kbd></label>
      <div class="gdens" role="group" aria-label="Card size"><button type="button" data-d="190" aria-pressed="false" aria-label="Small cards">S</button><button type="button" data-d="250" aria-pressed="true" aria-label="Medium cards">M</button><button type="button" data-d="360" aria-pressed="false" aria-label="Large cards">L</button></div>
      <p class="gcount" id="gcount" aria-live="polite"><b>${shots.length}</b> screens</p>
    </div>
    <div class="tbody${cats.length > 1 ? ' has-idx' : ''}">
      ${cats.length > 1 ? `<div class="gchips" role="group" aria-label="Filter screens by module"><button type="button" class="gchip" data-f="" aria-pressed="true">All screens <span>${shots.length}</span></button>${cats.map((c) => `<button type="button" class="gchip" data-f="${esc(c.id)}" aria-pressed="false">${esc(c.label)} <span>${c.n}</span></button>`).join('')}</div>` : ''}
      <div class="tmain">
        <div class="gallery">${shots.map((s, i) => `<figure class="shot${i >= INITIAL_SHOTS ? ' extra' : ''}"${s.cat ? ` data-cat="${esc(s.cat)}"` : ''} data-q="${esc((s.caption + ' ' + (s.detail || '') + ' ' + (s.catLabel || '')).toLowerCase())}"${s.detail ? ` data-detail="${esc(s.detail)}"` : ''}><div class="shead"><span class="stag">${esc(s.catLabel || 'Screen')}</span><span class="sspec"></span></div><a class="shot-media" href="${esc(s.src)}" style="--bgimg:${esc(cssUrl(s.src))}" aria-label="${esc('View larger: ' + s.caption)}"><span class="dev"><img src="${esc(s.src)}" alt="${esc(s.caption)}" loading="lazy" decoding="async"></span><span class="glow" aria-hidden="true"></span><span class="zoom" aria-hidden="true"><svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M15 3h6v6M9 21H3v-6M21 3l-7 7M3 21l7-7"/></svg></span></a><figcaption><strong>${esc(s.caption)}</strong>${s.detail ? `<p class="sd">${esc(s.detail)}</p>` : ''}</figcaption></figure>`).join('')}</div>
        <p class="gempty" id="gempty" hidden>No screens match that search. Clear it or choose All screens.</p>
        ${shots.length > INITIAL_SHOTS ? `<div class="gal-more"><button type="button" class="btn dark sm" id="galmore">Show all ${shots.length} screens</button></div>` : ''}
      </div>
    </div>
  </div>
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
    <div class="policies"><a href="${esc(terms)}">Terms of Service</a><a href="${esc(privacy)}">Privacy Policy</a><a href="${esc(refund)}">Refund and Cancellation Policy</a></div>
  </div>
</div></section>
</main>

<footer><div class="wrap"><span>© ${year} ${esc(name)}. All rights reserved.</span><nav aria-label="Footer"><a href="/">Home</a><a href="/apps">App Store</a><a href="/pricing">Pricing</a><a href="${esc(terms)}">Terms</a><a href="${esc(privacy)}">Privacy</a><a href="${esc(refund)}">Refund policy</a></nav></div></footer>
${shots.length ? `<div class="lb${shots.length < 2 ? ' one' : ''}" id="lb" role="dialog" aria-modal="true" aria-label="App tour viewer"><div class="bar"><span class="ct" aria-live="polite"></span><button type="button" class="zo" aria-label="Zoom out">−</button><button type="button" class="zr" aria-label="Fit to screen">100%</button><button type="button" class="zi" aria-label="Zoom in">+</button><button type="button" class="pl" aria-pressed="false" aria-label="Start slideshow"><span class="i1"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M7 4.5v15l12-7.5z" fill="currentColor"/></svg></span><span class="i2"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M8 5v14M16 5v14" stroke-width="3"/></svg></span></button><button type="button" class="fs" aria-label="Full screen"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M15 3h6v6M9 21H3v-6M21 3l-7 7M3 21l7-7"/></svg></button><button type="button" class="x" aria-label="Close">✕</button></div><div class="stage"><div class="zm"><img alt="" draggable="false"></div><div class="spin" aria-hidden="true"></div><button type="button" class="pv" aria-label="Previous screen">‹</button><button type="button" class="nx" aria-label="Next screen">›</button></div><div class="foot"><div class="cap"></div><a class="orig" target="_blank" rel="noopener">Open original ↗</a><div class="det"></div><div class="keys" aria-hidden="true">← → browse · + − 0 zoom · P play · F full screen · Esc close</div></div><div class="film" role="group" aria-label="All screens"></div><div class="pbar" aria-hidden="true"><i></i></div></div>` : ''}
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
    var off=(nav?nav.offsetHeight:44)+8;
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
var skipLink=document.querySelector('.skip'),mainEl=document.getElementById('main');
if(skipLink&&mainEl)skipLink.addEventListener('click',function(e){e.preventDefault();mainEl.focus()});
show(hashId(),!!hashId());

/* Swipe left / right on the page content to move between tabs (phones). */
var sx=0,sy=0,sw=false;
document.addEventListener('touchstart',function(e){
  sw=e.touches.length===1&&!e.target.closest('#tabnav,.lb,.top,.gchips');
  if(sw){sx=e.touches[0].clientX;sy=e.touches[0].clientY}
},{passive:true});
document.addEventListener('touchend',function(e){
  if(!sw||!e.changedTouches.length)return;sw=false;
  var dx=e.changedTouches[0].clientX-sx,dy=e.changedTouches[0].clientY-sy;
  if(Math.abs(dx)<90||Math.abs(dy)>Math.abs(dx)*.4)return;
  var i=ids.indexOf(cur())+(dx<0?1:-1);
  if(i>=0&&i<ids.length)go(ids[i]);
},{passive:true});

/* Shadow under the tab bar once it is stuck to the top */
var topbar=document.getElementById('tabnav');
if(topbar){
  var stuck=false;
  var tick=function(){var s=topbar.getBoundingClientRect().top<=0.5;if(s!==stuck){stuck=s;topbar.classList.toggle('stuck',s)}};
  window.addEventListener('scroll',tick,{passive:true});tick();
}

/* App tour gallery: loading state, reveal on scroll, device frames with 3D tilt, and the viewer (zoom, filmstrip, slideshow) */
var tiles=[].slice.call(document.querySelectorAll('.gallery .shot'));
if(tiles.length){
  tiles.forEach(function(t){
    var im=t.querySelector('img'),dev=t.querySelector('.dev');
    var ok=function(){
      /* Pick a frame from the picture's shape: phone (tall), browser window (wide) or tablet. */
      var w=im.naturalWidth,h=im.naturalHeight;
      if(dev&&w>0&&h>0){
        var ar=w/h;
        dev.style.setProperty('--ar',ar.toFixed(4));
        t.setAttribute('data-o',ar>1.3334?'w':'t');
        t.setAttribute('data-dev',ar<.75?'phone':(ar>1.6?'web':'tablet'));
        var sp=t.querySelector('.sspec');
        if(sp)sp.textContent=w+'x'+h+' '+(ar<.75?'phone':(ar>1.6?'desktop':'tablet'));
      }
      t.classList.add('ready');
    },bad=function(){t.classList.add('fail')};
    if(im.complete&&im.naturalWidth>0)ok();
    else if(im.complete&&im.currentSrc)bad();
    else{im.addEventListener('load',ok);im.addEventListener('error',bad)}
  });

  if('IntersectionObserver' in window&&!reduce){
    document.documentElement.classList.add('rv-on');
    var batch=0,btimer=0;
    var io=new IntersectionObserver(function(es){
      es.forEach(function(e){
        if(!e.isIntersecting)return;
        io.unobserve(e.target);
        e.target.style.setProperty('--d',Math.min(batch,8)*70+'ms');batch++;
        e.target.classList.add('in');
      });
      clearTimeout(btimer);btimer=setTimeout(function(){batch=0},160);
    },{threshold:.12,rootMargin:'0px 0px -6% 0px'});
    tiles.forEach(function(t){io.observe(t)});
  }

  var gal=document.querySelector('.gallery');
  var gm=document.getElementById('galmore');
  var expand=function(focusFirst){
    if(gal.classList.contains('all'))return;
    gal.classList.add('all');if(gm)gm.parentNode.hidden=true;
    if(focusFirst){var f=gal.querySelector('.shot.extra a');if(f)f.focus()}
  };
  if(gm)gm.addEventListener('click',function(){expand(true)});
  /* Category filter chips (only rendered when the screenshots use two or more categories). */
  var chips=[].slice.call(document.querySelectorAll('.gchip'));
  var gq=document.getElementById('gq'),gcount=document.getElementById('gcount'),gempty=document.getElementById('gempty');
  var cf='';
  /* One filter for both the module chips and the search box. */
  var syncUrl=function(){
    try{
      var u=new URL(location.href),qs=gq?gq.value.trim():'';
      if(cf)u.searchParams.set('m',cf);else u.searchParams.delete('m');
      if(qs)u.searchParams.set('q',qs);else u.searchParams.delete('q');
      history.replaceState(history.state,'',u.pathname+u.search+u.hash);
    }catch(e){}
  };
  var applyFilter=function(f,init){
    if(typeof f==='string')cf=f;
    var qv=gq?gq.value.trim().toLowerCase():'';
    var words=qv?qv.split(' ').filter(Boolean):[];
    chips.forEach(function(c){c.setAttribute('aria-pressed',c.getAttribute('data-f')===cf?'true':'false')});
    var shown=0;
    tiles.forEach(function(t){
      var hay=t.getAttribute('data-q')||'';
      var hit=(!cf||t.getAttribute('data-cat')===cf)&&words.every(function(w){return hay.indexOf(w)>-1});
      t.classList.toggle('nf',!hit);
      if(hit&&!t.classList.contains('fail'))shown++;
    });
    var on=!!cf||words.length>0;
    gal.classList.toggle('filtering',on);
    if(gm)gm.parentNode.hidden=on||gal.classList.contains('all');
    if(gcount)gcount.innerHTML='<b>'+shown+'</b>'+(on?' of '+tiles.length:'')+' screens';
    if(gempty)gempty.hidden=shown>0;
    if(!init)syncUrl();
  };
  chips.forEach(function(c){c.addEventListener('click',function(){applyFilter(c.getAttribute('data-f'))})});
  /* Shareable state: ?m=module&q=search is restored on load and kept in sync, so a filtered view can be sent as a link. */
  try{
    var sp=new URLSearchParams(location.search),m0=sp.get('m')||'',q0=sp.get('q')||'';
    if(gq&&q0)gq.value=q0.slice(0,60);
    if(m0&&chips.some(function(c){return c.getAttribute('data-f')===m0}))cf=m0;
    if(cf||q0)applyFilter(cf,true);
  }catch(e){}
  /* Card size (S / M / L), remembered in this browser. */
  var dens=[].slice.call(document.querySelectorAll('.gdens button'));
  var setDens=function(v,save){
    gal.style.setProperty('--tw',v+'px');
    dens.forEach(function(b){b.setAttribute('aria-pressed',b.getAttribute('data-d')===String(v)?'true':'false')});
    if(save){try{localStorage.setItem('omni_tour_d',String(v))}catch(e){}}
  };
  dens.forEach(function(b){b.addEventListener('click',function(){setDens(b.getAttribute('data-d'),true)})});
  try{var d0=localStorage.getItem('omni_tour_d');if(d0&&dens.some(function(b){return b.getAttribute('data-d')===d0}))setDens(d0,false)}catch(e){}
  if(gq){
    gq.addEventListener('input',function(){applyFilter()});
    gq.addEventListener('keydown',function(e){if(e.key==='Escape'&&gq.value){e.preventDefault();gq.value='';applyFilter()}});
    document.addEventListener('keydown',function(e){
      if(e.key!=='/'||e.ctrlKey||e.metaKey||e.altKey)return;
      var a=document.activeElement,tg=a&&a.tagName;
      if(tg==='INPUT'||tg==='TEXTAREA'||tg==='SELECT')return;
      var sec=document.getElementById('gallery'),lbx=document.getElementById('lb');
      if(!sec||!sec.classList.contains('active')||(lbx&&lbx.classList.contains('open')))return;
      e.preventDefault();gq.focus();
    });
  }
  if(window.matchMedia&&window.matchMedia('(hover: hover)').matches){
    gal.addEventListener('pointermove',function(e){
      if(e.pointerType==='touch')return;
      var m=e.target.closest&&e.target.closest('.shot-media');if(!m)return;
      var r=m.getBoundingClientRect(),x=e.clientX-r.left,y=e.clientY-r.top;
      m.style.setProperty('--mx',x+'px');m.style.setProperty('--my',y+'px');
      /* 3D tilt toward the pointer (framed pictures only) */
      if(!reduce&&m.parentNode.hasAttribute('data-dev')&&r.width>0){
        m.classList.add('tilt');
        m.style.setProperty('--ry',((x/r.width-.5)*14).toFixed(2)+'deg');
        m.style.setProperty('--rx',((.5-y/r.height)*12).toFixed(2)+'deg');
      }
    },{passive:true});
    gal.addEventListener('pointerout',function(e){
      var m=e.target.closest&&e.target.closest('.shot-media');
      if(!m||(e.relatedTarget&&m.contains(e.relatedTarget)))return;
      m.classList.remove('tilt');m.style.setProperty('--rx','0deg');m.style.setProperty('--ry','0deg');
    },{passive:true});
  }

  var lb=document.getElementById('lb');
  if(lb){
    var big=lb.querySelector('.zm img'),zm=lb.querySelector('.zm'),stage=lb.querySelector('.stage'),cap=lb.querySelector('.cap'),ct=lb.querySelector('.ct'),orig=lb.querySelector('.orig');
    var xb=lb.querySelector('.x'),pv=lb.querySelector('.pv'),nx=lb.querySelector('.nx');
    var zo=lb.querySelector('.zo'),zi=lb.querySelector('.zi'),zr=lb.querySelector('.zr'),pl=lb.querySelector('.pl'),fsb=lb.querySelector('.fs');
    var film=lb.querySelector('.film'),pbar=lb.querySelector('.pbar'),det=lb.querySelector('.det');
    var bgEls=[].slice.call(document.querySelectorAll('.top,header.hero,nav.tabs,main,footer'));
    var at=0,last=null,token=0,pushed=false,closing=0;
    var S=1,TX=0,TY=0,MAXZ=5,playing=false,ptimer=0,DELAY=4500;
    var live=function(){return tiles.filter(function(t){return !t.classList.contains('fail')&&!t.classList.contains('nf')})};
    var isOpen=function(){return lb.classList.contains('open')};
    pbar.style.setProperty('--dly',DELAY+'ms');

    /* Zoom and pan. The picture is always centred in the stage, so the maths is relative to the stage centre. */
    var apply=function(smooth){
      zm.classList.toggle('sm',!!smooth&&!reduce);
      zm.style.transform=(S>1.001||TX||TY)?'translate('+TX+'px,'+TY+'px) scale('+S+')':'';
      lb.classList.toggle('zoomed',S>1.001);
      zr.textContent=Math.round(S*100)+'%';
    };
    var resetZoom=function(smooth){S=1;TX=0;TY=0;apply(smooth)};
    var clampPan=function(){
      var w=big.offsetWidth*S,h=big.offsetHeight*S,mx=Math.max(0,(w-stage.clientWidth)/2),my=Math.max(0,(h-stage.clientHeight)/2);
      TX=Math.min(mx,Math.max(-mx,TX));TY=Math.min(my,Math.max(-my,TY));
    };
    var zoomAt=function(ns,px,py,smooth){
      ns=Math.min(MAXZ,Math.max(1,ns));
      var r=stage.getBoundingClientRect(),cx=px-(r.left+r.width/2),cy=py-(r.top+r.height/2);
      TX=cx-(cx-TX)*(ns/S);TY=cy-(cy-TY)*(ns/S);S=ns;
      if(S<1.001){S=1;TX=0;TY=0}
      clampPan();apply(smooth);
    };
    var mid=function(){var r=stage.getBoundingClientRect();return [r.left+r.width/2,r.top+r.height/2]};
    var zoomBy=function(f){var c=mid();zoomAt(S*f,c[0],c[1],true)};

    /* Slideshow: advances every few seconds, waits while a picture is zoomed in, stops when the viewer closes. */
    var clearTimer=function(){clearTimeout(ptimer);pbar.classList.remove('run')};
    var schedule=function(){
      clearTimer();
      if(!playing||!isOpen()||document.hidden)return;
      if(!reduce){void pbar.offsetWidth;pbar.classList.add('run')}
      ptimer=setTimeout(function(){if(S>1.001){schedule();return}stepLb(1)},DELAY);
    };
    var setPlay=function(on){
      if(on&&live().length<2)on=false;
      playing=on;
      pl.setAttribute('aria-pressed',on?'true':'false');
      pl.setAttribute('aria-label',on?'Pause slideshow':'Start slideshow');
      lb.classList.toggle('playing',on);
      if(on)schedule();else clearTimer();
    };

    /* Filmstrip of thumbnails along the bottom. */
    var buildFilm=function(){
      film.textContent='';
      live().forEach(function(t,i){
        var im=t.querySelector('img'),b=document.createElement('button'),th=new Image();
        b.type='button';b.tabIndex=-1;b.setAttribute('aria-label',im.alt);
        th.alt='';th.decoding='async';th.loading='lazy';th.draggable=false;th.src=im.currentSrc||im.src;
        b.appendChild(th);
        b.addEventListener('click',function(){if(i!==at)showShot(i,i>at?1:-1,null)});
        film.appendChild(b);
      });
    };
    var markFilm=function(){
      var bs=film.children;
      for(var k=0;k<bs.length;k++){var on=k===at;bs[k].classList.toggle('on',on);if(on)bs[k].setAttribute('aria-current','true');else bs[k].removeAttribute('aria-current')}
      var b=bs[at];
      if(b){var x=b.offsetLeft-(film.clientWidth-b.offsetWidth)/2;try{film.scrollTo({left:Math.max(0,x),behavior:reduce?'auto':'smooth'})}catch(e){film.scrollLeft=Math.max(0,x)}}
    };

    /* First open grows out of the thumbnail; moving between screens slides in from the side. */
    var animLb=function(dir,thumb){
      if(reduce||!big.animate)return;
      var ease='cubic-bezier(.2,.8,.2,1)';
      if(thumb){
        var f=thumb.getBoundingClientRect(),r=big.getBoundingClientRect();
        if(f.width>0&&r.width>0){
          var sc=Math.min(f.width/r.width,f.height/r.height);
          big.animate([{transform:'translate('+(f.left+f.width/2-r.left-r.width/2)+'px,'+(f.top+f.height/2-r.top-r.height/2)+'px) scale('+sc+')',opacity:.2},{transform:'none',opacity:1}],{duration:340,easing:ease});
          return;
        }
      }
      big.animate([{opacity:0,transform:'translateX('+(dir*36)+'px) scale(.97)'},{opacity:1,transform:'none'}],{duration:260,easing:ease});
    };

    var showShot=function(i,dir,thumb){
      var list=live(),n=list.length;if(!n)return;
      at=((i%n)+n)%n;
      if(list[at].classList.contains('extra')&&!gal.classList.contains('filtering'))expand(false);
      var im=list[at].querySelector('img'),link=list[at].querySelector('a'),tg=list[at].querySelector('.stag');
      var t=++token,fired=false;
      resetZoom(false);clearTimer();
      cap.textContent=im.alt;det.textContent=list[at].getAttribute('data-detail')||'';ct.textContent=(at+1)+' / '+n+(tg?' · '+tg.textContent:'');
      lb.classList.toggle('one',n<2);
      if(n<2&&playing)setPlay(false);
      if(link)orig.href=link.getAttribute('href');
      big.alt=im.alt;
      markFilm();
      var done=function(){if(t!==token||fired)return;fired=true;big.classList.remove('ld');lb.classList.remove('busy');animLb(dir,thumb);schedule()};
      var fail=function(){if(t!==token)return;fired=true;big.classList.remove('ld');lb.classList.remove('busy');schedule()};
      big.classList.add('ld');lb.classList.add('busy');
      big.onload=done;big.onerror=fail;
      big.src=im.currentSrc||im.src;
      if(big.complete&&big.naturalWidth>0)done();
      if(n>1)[1,-1].forEach(function(d){var p=list[(((at+d)%n)+n)%n].querySelector('img');(new Image()).src=p.currentSrc||p.src});
    };
    var stepLb=function(d){if(live().length>1)showShot(at+d,d,null)};

    var openLb=function(i,thumb){
      clearTimeout(closing);lb.classList.remove('out');
      last=document.activeElement;
      var sw=window.innerWidth-document.documentElement.clientWidth;
      document.body.style.overflow='hidden';if(sw>0)document.body.style.paddingRight=sw+'px';
      bgEls.forEach(function(el){el.setAttribute('inert','')});
      buildFilm();
      lb.classList.add('open');
      showShot(i,0,thumb);
      xb.focus();
      try{history.pushState({lb:1},'');pushed=true}catch(e){pushed=false}
    };
    var finishLb=function(){
      lb.classList.remove('open','out','busy');token++;
      resetZoom(false);
      document.body.style.overflow='';document.body.style.paddingRight='';
      bgEls.forEach(function(el){el.removeAttribute('inert')});
      if(last&&last.focus){try{last.focus({preventScroll:true})}catch(e){last.focus()}}
    };
    var closeLb=function(fromPop){
      if(!isOpen()||lb.classList.contains('out'))return;
      setPlay(false);
      if(document.fullscreenElement===lb){try{var p=document.exitFullscreen();if(p&&p.catch)p.catch(function(){})}catch(e){}}
      if(pushed&&fromPop!==true){pushed=false;try{history.back()}catch(e){}}else pushed=false;
      if(reduce)finishLb();else{lb.classList.add('out');closing=setTimeout(finishLb,180)}
    };

    gal.addEventListener('click',function(e){
      var a=e.target.closest&&e.target.closest('a.shot-media');
      if(!a||e.button>0||e.metaKey||e.ctrlKey||e.shiftKey||e.altKey)return;
      var i=live().indexOf(a.parentNode);
      if(i<0)return;
      e.preventDefault();openLb(i,a.querySelector('img'));
    });
    xb.addEventListener('click',function(){closeLb()});
    pv.addEventListener('click',function(){stepLb(-1)});
    nx.addEventListener('click',function(){stepLb(1)});
    zo.addEventListener('click',function(){zoomBy(1/1.5)});
    zi.addEventListener('click',function(){zoomBy(1.5)});
    zr.addEventListener('click',function(){resetZoom(true)});
    pl.addEventListener('click',function(){setPlay(!playing)});
    if(!(document.fullscreenEnabled&&lb.requestFullscreen))fsb.hidden=true;
    fsb.addEventListener('click',function(){
      try{
        if(document.fullscreenElement){document.exitFullscreen()}
        else{var p=lb.requestFullscreen();if(p&&p.catch)p.catch(function(){})}
      }catch(e){}
    });
    window.addEventListener('popstate',function(){if(isOpen()){pushed=false;closeLb(true)}});
    document.addEventListener('visibilitychange',function(){if(!isOpen())return;if(document.hidden)clearTimer();else schedule()});

    document.addEventListener('keydown',function(e){
      if(!isOpen()||e.ctrlKey||e.metaKey||e.altKey)return;
      var k=e.key;
      if(k==='Escape'){e.preventDefault();if(S>1.001)resetZoom(true);else closeLb()}
      else if(k==='ArrowLeft'){e.preventDefault();stepLb(-1)}
      else if(k==='ArrowRight'){e.preventDefault();stepLb(1)}
      else if(k==='Home'){e.preventDefault();if(live().length>1)showShot(0,-1,null)}
      else if(k==='End'){e.preventDefault();if(live().length>1)showShot(live().length-1,1,null)}
      else if(k==='+'||k==='='){e.preventDefault();zoomBy(1.4)}
      else if(k==='-'||k==='_'){e.preventDefault();zoomBy(1/1.4)}
      else if(k==='0'){e.preventDefault();resetZoom(true)}
      else if(k==='p'||k==='P'){e.preventDefault();setPlay(!playing)}
      else if(k==='f'||k==='F'){if(!fsb.hidden){e.preventDefault();fsb.click()}}
      else if(k==='Tab'){
        var fs=[].slice.call(lb.querySelectorAll('button,a[href]')).filter(function(b){return b.tabIndex>=0&&b.getClientRects().length>0}),j=fs.indexOf(document.activeElement);
        if(!fs.length)return;
        if(e.shiftKey&&j<=0){e.preventDefault();fs[fs.length-1].focus()}
        else if(!e.shiftKey&&(j<0||j===fs.length-1)){e.preventDefault();fs[0].focus()}
      }
    });

    /* Mouse wheel / trackpad pinch zooms at the pointer. */
    stage.addEventListener('wheel',function(e){
      e.preventDefault();
      var dy=e.deltaMode===1?e.deltaY*16:e.deltaY;
      zm.classList.remove('sm');
      zoomAt(S*Math.exp(-dy*(e.ctrlKey?.012:.002)),e.clientX,e.clientY,false);
    },{passive:false});

    /* Pointer gestures: pinch to zoom, drag to pan when zoomed, double-tap to zoom, swipe to move or close, tap the dark area to close. */
    var ptr={},pinch=null,drag=null,gest=null,lastTap={t:0,x:0,y:0};
    var inImg=function(x,y){var r=big.getBoundingClientRect();return x>=r.left&&x<=r.right&&y>=r.top&&y<=r.bottom};
    stage.addEventListener('pointerdown',function(e){
      if(e.target.closest('button'))return;
      if(e.pointerType==='mouse'&&e.button!==0)return;
      try{stage.setPointerCapture(e.pointerId)}catch(x){}
      ptr[e.pointerId]={x:e.clientX,y:e.clientY};
      var ids=Object.keys(ptr);
      if(ids.length===1){
        gest={x:e.clientX,y:e.clientY,t:Date.now(),multi:false,onImg:inImg(e.clientX,e.clientY),type:e.pointerType};
        drag={x:e.clientX,y:e.clientY,tx:TX,ty:TY};
      }else if(ids.length===2){
        var a=ptr[ids[0]],b=ptr[ids[1]];
        pinch={d:Math.max(1,Math.hypot(a.x-b.x,a.y-b.y)),s:S};
        if(gest)gest.multi=true;
        drag=null;
      }
    });
    stage.addEventListener('pointermove',function(e){
      var p=ptr[e.pointerId];if(!p)return;
      p.x=e.clientX;p.y=e.clientY;
      var ids=Object.keys(ptr);
      if(pinch&&ids.length>=2){
        var a=ptr[ids[0]],b=ptr[ids[1]];
        zm.classList.remove('sm');
        zoomAt(pinch.s*Math.hypot(a.x-b.x,a.y-b.y)/pinch.d,(a.x+b.x)/2,(a.y+b.y)/2,false);
        return;
      }
      if(drag&&S>1.001){
        TX=drag.tx+(e.clientX-drag.x);TY=drag.ty+(e.clientY-drag.y);
        clampPan();apply(false);lb.classList.add('grab');
      }
    });
    var endPtr=function(e){
      if(!ptr[e.pointerId])return;
      delete ptr[e.pointerId];
      try{stage.releasePointerCapture(e.pointerId)}catch(x){}
      var ids=Object.keys(ptr);
      lb.classList.remove('grab');
      if(pinch){
        if(ids.length<2){pinch=null;if(ids.length===1){var q=ptr[ids[0]];drag={x:q.x,y:q.y,tx:TX,ty:TY}}}
        return;
      }
      if(ids.length||!gest)return;
      var g=gest;gest=null;drag=null;
      if(e.type==='pointercancel'||g.multi)return;
      var dx=e.clientX-g.x,dy=e.clientY-g.y,ax=Math.abs(dx),ay=Math.abs(dy),now=Date.now();
      if(ax<8&&ay<8&&now-g.t<400){
        if(now-lastTap.t<320&&Math.abs(e.clientX-lastTap.x)<30&&Math.abs(e.clientY-lastTap.y)<30){
          lastTap.t=0;
          zoomAt(S>1.001?1:2.5,e.clientX,e.clientY,true);
        }else{
          lastTap={t:now,x:e.clientX,y:e.clientY};
          if(!g.onImg&&S<1.001)closeLb();
        }
        return;
      }
      if(S>1.001||g.type==='mouse')return;
      if(ax>50&&ay<ax*.6)stepLb(dx<0?1:-1);
      else if(dy>90&&ax<ay*.6)closeLb();
    };
    stage.addEventListener('pointerup',endPtr);
    stage.addEventListener('pointercancel',endPtr);
  }
}
})();</script>
</body>
</html>`;
}

function register(app, opts = {}) {
    const rateLimit = opts.rateLimit || (() => (req, res, next) => next());
    const lim = rateLimit('public-home', 240, 10 * 60 * 1000);
    const loadGallery = opts.loadGallery;
    const baseOf = (req) => (process.env.RELAY_PUBLIC_URL || `${req.protocol}://${req.get('host')}`).replace(/\/+$/, '');

    // Screenshots dropped into public/home-assets/. Images only; no directory listing.
    app.use('/home-assets', (req, res, next) => (IMG_RE.test(req.path) ? next() : res.status(404).type('text/plain').send('Not found')),
        express.static(ASSET_DIR, { index: false, dotfiles: 'ignore', maxAge: '1h' }));

    app.get('/', lim, async (req, res) => {
        try {
            const base = baseOf(req);
            const shots = (await dbShots(loadGallery)).concat(listScreenshots()).slice(0, MAX_SHOTS);
            res.set('Cache-Control', 'public, max-age=60');
            res.type('html').send(buildPage(publicBusinessInfo(), base, shots));
        } catch (err) {
            console.error('public home page error:', err && err.message);
            res.status(500).type('text/plain').send('This page is temporarily unavailable. Please try again.');
        }
    });
    app.get('/robots.txt', lim, (req, res) => {
        res.set('Cache-Control', 'public, max-age=3600');
        res.type('text/plain').send(['User-agent: *', 'Allow: /', 'Disallow: /relay/', '', `Sitemap: ${baseOf(req)}/sitemap.xml`, ''].join('\n'));
    });
    app.get('/sitemap.xml', lim, async (req, res) => {
        try {
            const base = baseOf(req);
            const urls = ['/', '/apps', '/pricing', '/terms', '/privacy', '/refund'];
            let shots = [];
            try { shots = (await dbShots(loadGallery)).concat(listScreenshots()).slice(0, MAX_SHOTS); } catch (e) { shots = []; }
            // Google image sitemap: the homepage gallery images, so they can show up in image search.
            const imgXml = shots.map((x) => `<image:image><image:loc>${esc(base + x.src)}</image:loc>${x.detail ? `<image:caption>${esc(x.detail)}</image:caption>` : ''}<image:title>${esc(x.caption)}</image:title></image:image>`).join('');
            res.set('Cache-Control', 'public, max-age=3600');
            res.type('application/xml').send(`<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" xmlns:image="http://www.google.com/schemas/sitemap-image/1.1">\n${urls.map((u) => `  <url><loc>${esc(base + u)}</loc>${u === '/' ? imgXml : ''}</url>`).join('\n')}\n</urlset>\n`);
        } catch (err) {
            res.status(500).type('text/plain').send('Unavailable');
        }
    });
    return { invalidate() { dbCache.at = 0; dbCache.gen += 1; dbInflight = null; shotCache.at = 0; } };
}

module.exports = { register, buildPage };
