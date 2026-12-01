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
 * gallery effects (reveal on scroll, hover spotlight, full-screen viewer with swipe / keyboard / Back button); the page still
 * reads fine without it (the screenshots are plain links to the image).
 * Business name, email, phone and address come from the same OMNIPOS_PUBLIC_* env values used by /pricing and the legal pages.
 *
 * SCREENSHOTS: upload them in RELAY Admin > Screenshots / Images and tick "Show on homepage" (server.js passes loadGallery).
 * They appear in the Screenshots tab in the order set there (up to 12), with the caption you type. Files dropped into
 * public/home-assets/ (e.g. 01-terminal.png) still work and are listed after those. With no images the tab is hidden.
 */
const fs = require('fs');
const path = require('path');
const express = require('express');
const { publicBusinessInfo } = require('./public-pricing');

const ASSET_DIR = path.join(__dirname, 'public', 'home-assets');
const IMG_RE = /\.(png|jpe?g|webp)$/i;
const MAX_SHOTS = 12;
const INITIAL_SHOTS = 8;   // tiles shown before the "Show all" button

function esc(s) {
    return String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}
// Safe CSS url("...") for a style attribute (the caller still runs it through esc()).
function cssUrl(u) {
    return 'url("' + String(u).replace(/[\\"()\s<>]/g, (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase().padStart(2, '0')) + '"';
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
        .concat(shots.length ? [['gallery', 'Screenshots']] : [])
        .concat([['apps', 'Apps'], ['start', 'Get started'], ['faq', 'FAQ'], ['contact', 'Contact']]);
    const ld = {
        '@context': 'https://schema.org',
        '@graph': [
            Object.assign({ '@type': 'Organization', name, url: base + '/' }, info.email ? { email: info.email } : {}, info.phone ? { telephone: info.phone } : {}),
            Object.assign({ '@type': 'SoftwareApplication', name: 'OmniPOS', applicationCategory: 'BusinessApplication', operatingSystem: 'Android', description: desc, url: base + '/' },
                shots.length ? { screenshot: shots.map((x) => base + x.src) } : {}),
            { '@type': 'FAQPage', mainEntity: FAQ.map(([q, a]) => ({ '@type': 'Question', name: q, acceptedAnswer: { '@type': 'Answer', text: a } })) }
        ]
    };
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
html.js .gallery:not(.all) .shot.extra{display:none}
.gal-more{display:none}
html.js .gal-more{display:flex;justify-content:center;margin-top:26px}
html.js .gal-more[hidden]{display:none}
.shot{margin:0;transition:opacity .7s ease,transform .7s cubic-bezier(.2,.7,.2,1);transition-delay:var(--d,0ms)}
.shot.fail{display:none}
html.rv-on .shot:not(.in){opacity:0;transform:translateY(24px)}
.shot-media{position:relative;display:block;aspect-ratio:4/3;overflow:hidden;isolation:isolate;border-radius:14px;border:1px solid var(--rule);background:var(--surface);cursor:zoom-in;text-decoration:none;box-shadow:0 1px 2px rgba(11,27,52,.08);transition:transform .35s cubic-bezier(.2,.7,.2,1),box-shadow .35s ease,border-color .25s ease;-webkit-tap-highlight-color:transparent}
.shot-media:before{content:"";position:absolute;inset:-28px;z-index:-1;background:var(--bgimg) center/cover no-repeat;filter:blur(22px) saturate(1.3);opacity:.45;transform:scale(1.08)}
.shot-media img{position:absolute;inset:0;width:100%;height:100%;object-fit:contain;filter:drop-shadow(0 10px 18px rgba(0,0,0,.25));transition:transform .7s cubic-bezier(.2,.7,.2,1),opacity .45s ease}
html.js .shot:not(.ready) .shot-media img{opacity:0}
html.js .shot:not(.ready) .shot-media{background:linear-gradient(100deg,var(--surface) 30%,var(--rule) 50%,var(--surface) 70%) 0 0/300% 100%}
.shot .glow{position:absolute;inset:0;pointer-events:none;opacity:0;transition:opacity .3s ease;background:radial-gradient(260px circle at var(--mx,50%) var(--my,50%),rgba(255,255,255,.2),transparent 62%)}
.shot .zoom{position:absolute;right:12px;bottom:12px;display:grid;place-items:center;width:36px;height:36px;border-radius:50%;background:rgba(11,27,52,.74);color:#fff;opacity:0;transform:scale(.8);transition:opacity .25s ease,transform .25s ease}
.shot figcaption{display:flex;gap:8px;align-items:baseline;margin-top:9px;font-weight:650;font-size:13.5px;line-height:1.35;color:var(--ink)}
.shot figcaption:before{counter-increment:g;content:counter(g,decimal-leading-zero);font-size:12px;font-weight:700;letter-spacing:.06em;color:var(--brand);font-variant-numeric:tabular-nums}
@media(hover:hover){
.shot-media:hover{transform:translateY(-5px);box-shadow:0 22px 44px -18px rgba(11,27,52,.5);border-color:var(--brand)}
.shot-media:hover img{transform:scale(1.045)}
.shot-media:hover .glow,.shot-media:hover .zoom,.shot-media:focus-visible .zoom{opacity:1}
.shot-media:hover .zoom,.shot-media:focus-visible .zoom{transform:none}
}
@media(hover:none){.shot .zoom{opacity:.9;transform:none}}
@media(prefers-reduced-motion:reduce){.shot,.shot-media,.shot-media img,.shot .glow,.shot .zoom{transition:none}.shot-media:hover,.shot-media:hover img{transform:none}}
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
.lb{position:fixed;inset:0;z-index:50;display:none;align-items:center;justify-content:center;flex-direction:column;gap:12px;padding:64px 16px 28px;background:rgba(4,9,20,.92)}
@supports((-webkit-backdrop-filter:blur(1px)) or (backdrop-filter:blur(1px))){.lb{background:rgba(4,9,20,.74);-webkit-backdrop-filter:blur(16px) saturate(1.2);backdrop-filter:blur(16px) saturate(1.2)}}
.lb.open{display:flex}
.lb img{max-width:min(calc(100vw - 32px),1180px);max-height:calc(100vh - 150px);max-height:calc(100dvh - 150px);width:auto;height:auto;border-radius:10px;background:#0b1b34;box-shadow:0 30px 80px -24px rgba(0,0,0,.75)}
.lb img.ld{opacity:0}
.lb .cap{color:#e8effb;font-weight:650;font-size:15px;text-align:center;max-width:min(92vw,720px)}
.lb .ct{position:absolute;top:max(12px,env(safe-area-inset-top));left:18px;padding:12px 0;line-height:22px;color:#cfdcf2;font-size:14px;font-weight:650;letter-spacing:.03em;font-variant-numeric:tabular-nums}
.lb .orig{position:absolute;top:max(12px,env(safe-area-inset-top));right:72px;padding:12px 6px;line-height:22px;color:#cfdcf2;font-size:14px;font-weight:650;text-decoration:none}
.lb .orig:hover{color:#fff;text-decoration:underline;text-underline-offset:4px}
.lb button{position:absolute;display:grid;place-items:center;width:46px;height:46px;border-radius:50%;border:1px solid rgba(255,255,255,.25);background:rgba(255,255,255,.12);color:#fff;font-size:22px;line-height:1;cursor:pointer;transition:background-color .2s ease}
.lb button:hover{background:rgba(255,255,255,.24)}
.lb .x{top:max(12px,env(safe-area-inset-top));right:14px}
.lb .pv{left:12px;top:50%;margin-top:-23px}
.lb .nx{right:12px;top:50%;margin-top:-23px}
.lb.one .pv,.lb.one .nx{display:none}
.lb .spin{position:absolute;left:50%;top:50%;width:34px;height:34px;margin:-17px 0 0 -17px;border-radius:50%;border:3px solid rgba(255,255,255,.25);border-top-color:#fff;opacity:0;pointer-events:none}
.lb.busy .spin{opacity:1}
.lb :focus-visible{outline-color:var(--tag)}
@media(max-width:900px){.hero-grid{grid-template-columns:minmax(0,1fr) 230px;gap:28px;align-items:center}.hero h1{max-width:22ch}.rcp-wrap{width:230px}.rcp-note{display:none}.cells{grid-template-columns:repeat(2,minmax(0,1fr))}.steps{grid-template-columns:1fr;gap:26px}.contact-grid{grid-template-columns:1fr;gap:32px}}
@media(max-width:700px){.btn.navcta{display:none}.chips{display:none}.hero-grid{grid-template-columns:1fr;gap:24px}.rcp-wrap{width:min(270px,100%)}.gallery{grid-template-columns:repeat(2,minmax(0,1fr));gap:16px 10px}.shot figcaption{font-size:12.5px;gap:6px}.shot-media{border-radius:10px}.ledger,.who{grid-template-columns:1fr}.who{gap:28px}.rcp-wrap{transform:none;max-height:210px;overflow:hidden;filter:none;-webkit-mask-image:linear-gradient(#000 45%,#0000);mask-image:linear-gradient(#000 45%,#0000)}.rcp-note{display:none}header.hero{padding:30px 0 0}.hero p.lead{margin-bottom:22px}}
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
@media print{.top,nav.tabs,.skip,.gal-more,.lb,.cta,.chips,.rcp-wrap,.rcp-note{display:none!important}html.js main>section.tab:not(.active),html.js .gallery:not(.all) .shot.extra{display:block!important}.shot{opacity:1!important;transform:none!important}header.hero{background:#fff;color:#000;padding:16px 0}.hero p.lead{color:#333}section{break-inside:avoid-page}}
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
    <div class="cta"><a class="btn" href="/pricing">See pricing</a><a class="btn ghost" href="/pricing#downloads">Download the app</a></div>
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
  <div class="head"><h2>A look inside OmniPOS</h2><p>Tap a screenshot to see it full size. In the viewer, swipe or use the arrow keys to move between screenshots.</p></div>
  <div class="gallery">${shots.map((s, i) => `<figure class="shot${i >= INITIAL_SHOTS ? ' extra' : ''}"><a class="shot-media" href="${esc(s.src)}" style="--bgimg:${esc(cssUrl(s.src))}" aria-label="${esc('View larger: ' + s.caption)}"><img src="${esc(s.src)}" alt="${esc(s.caption)}" loading="lazy" decoding="async"><span class="glow" aria-hidden="true"></span><span class="zoom" aria-hidden="true"><svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M15 3h6v6M9 21H3v-6M21 3l-7 7M3 21l7-7"/></svg></span></a><figcaption>${esc(s.caption)}</figcaption></figure>`).join('')}</div>
  ${shots.length > INITIAL_SHOTS ? `<div class="gal-more"><button type="button" class="btn dark sm" id="galmore">Show all ${shots.length} screenshots</button></div>` : ''}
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

<footer><div class="wrap"><span>© ${year} ${esc(name)}. All rights reserved.</span><nav aria-label="Footer"><a href="/">Home</a><a href="/pricing">Pricing</a><a href="${esc(terms)}">Terms</a><a href="${esc(privacy)}">Privacy</a><a href="${esc(refund)}">Refund policy</a></nav></div></footer>
${shots.length ? `<div class="lb${shots.length < 2 ? ' one' : ''}" id="lb" role="dialog" aria-modal="true" aria-label="Screenshot viewer"><span class="ct" aria-live="polite"></span><a class="orig" target="_blank" rel="noopener">Open original ↗</a><button type="button" class="x" aria-label="Close">✕</button><button type="button" class="pv" aria-label="Previous screenshot">‹</button><div class="spin" aria-hidden="true"></div><img alt=""><div class="cap"></div><button type="button" class="nx" aria-label="Next screenshot">›</button></div>` : ''}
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

/* Shadow under the tab bar once it is stuck to the top */
var topbar=document.getElementById('tabnav');
if(topbar){
  var stuck=false;
  var tick=function(){var s=topbar.getBoundingClientRect().top<=0.5;if(s!==stuck){stuck=s;topbar.classList.toggle('stuck',s)}};
  window.addEventListener('scroll',tick,{passive:true});tick();
}

/* Screenshot gallery: loading state, reveal on scroll, hover spotlight, full-screen viewer */
var tiles=[].slice.call(document.querySelectorAll('.gallery .shot'));
if(tiles.length){
  tiles.forEach(function(t){
    var im=t.querySelector('img');
    var ok=function(){t.classList.add('ready')},bad=function(){t.classList.add('fail')};
    if(im.complete&&im.naturalWidth>0)ok();else{im.addEventListener('load',ok);im.addEventListener('error',bad)}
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
  if(window.matchMedia&&window.matchMedia('(hover: hover)').matches){
    gal.addEventListener('pointermove',function(e){
      var m=e.target.closest&&e.target.closest('.shot-media');if(!m)return;
      var r=m.getBoundingClientRect();
      m.style.setProperty('--mx',(e.clientX-r.left)+'px');m.style.setProperty('--my',(e.clientY-r.top)+'px');
    },{passive:true});
  }

  var lb=document.getElementById('lb');
  if(lb){
    var big=lb.querySelector('img'),cap=lb.querySelector('.cap'),ct=lb.querySelector('.ct'),orig=lb.querySelector('.orig');
    var xb=lb.querySelector('.x'),pv=lb.querySelector('.pv'),nx=lb.querySelector('.nx');
    var bgEls=[].slice.call(document.querySelectorAll('.top,header.hero,nav.tabs,main,footer'));
    var at=0,last=null,token=0,pushed=false,closing=0;
    var live=function(){return tiles.filter(function(t){return !t.classList.contains('fail')})};
    var isOpen=function(){return lb.classList.contains('open')};

    /* First open grows out of the thumbnail; moving between screenshots slides in from the side. */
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
      if(list[at].classList.contains('extra'))expand(false);
      var im=list[at].querySelector('img'),link=list[at].querySelector('a');
      var t=++token,fired=false;
      cap.textContent=im.alt;ct.textContent=(at+1)+' / '+n;
      lb.classList.toggle('one',n<2);
      if(link)orig.href=link.getAttribute('href');
      big.alt=im.alt;
      var done=function(){if(t!==token||fired)return;fired=true;big.classList.remove('ld');lb.classList.remove('busy');animLb(dir,thumb)};
      big.classList.add('ld');lb.classList.add('busy');
      big.onload=done;
      big.onerror=function(){if(t!==token)return;fired=true;big.classList.remove('ld');lb.classList.remove('busy')};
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
      lb.classList.add('open');
      showShot(i,0,thumb);
      xb.focus();
      try{history.pushState({lb:1},'');pushed=true}catch(e){pushed=false}
    };
    var finishLb=function(){
      lb.classList.remove('open','out','busy');token++;
      document.body.style.overflow='';document.body.style.paddingRight='';
      bgEls.forEach(function(el){el.removeAttribute('inert')});
      if(last&&last.focus){try{last.focus({preventScroll:true})}catch(e){last.focus()}}
    };
    var closeLb=function(fromPop){
      if(!isOpen()||lb.classList.contains('out'))return;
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
    lb.addEventListener('click',function(e){if(e.target===lb)closeLb()});
    window.addEventListener('popstate',function(){if(isOpen()){pushed=false;closeLb(true)}});

    document.addEventListener('keydown',function(e){
      if(!isOpen())return;
      if(e.key==='Escape'){e.preventDefault();closeLb()}
      else if(e.key==='ArrowLeft'){e.preventDefault();stepLb(-1)}
      else if(e.key==='ArrowRight'){e.preventDefault();stepLb(1)}
      else if(e.key==='Home'){e.preventDefault();if(live().length>1)showShot(0,-1,null)}
      else if(e.key==='End'){e.preventDefault();if(live().length>1)showShot(live().length-1,1,null)}
      else if(e.key==='Tab'){
        var fs=[orig,xb,pv,nx].filter(function(b){return b.getClientRects().length>0}),k=fs.indexOf(document.activeElement);
        if(!fs.length)return;
        if(e.shiftKey&&k<=0){e.preventDefault();fs[fs.length-1].focus()}
        else if(!e.shiftKey&&(k<0||k===fs.length-1)){e.preventDefault();fs[0].focus()}
      }
    });

    /* Swipe left / right for previous / next, swipe down to close. */
    var tx=0,ty=0,tt=false;
    lb.addEventListener('touchstart',function(e){tt=e.touches.length===1;if(tt){tx=e.touches[0].clientX;ty=e.touches[0].clientY}},{passive:true});
    lb.addEventListener('touchend',function(e){
      if(!tt||!e.changedTouches.length)return;tt=false;
      var dx=e.changedTouches[0].clientX-tx,dy=e.changedTouches[0].clientY-ty,ax=Math.abs(dx),ay=Math.abs(dy);
      if(ax>50&&ay<ax*.6)stepLb(dx<0?1:-1);
      else if(dy>90&&ax<ay*.6)closeLb();
    },{passive:true});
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
            const urls = ['/', '/pricing', '/terms', '/privacy', '/refund'];
            let shots = [];
            try { shots = (await dbShots(loadGallery)).concat(listScreenshots()).slice(0, MAX_SHOTS); } catch (e) { shots = []; }
            // Google image sitemap: the homepage gallery images, so they can show up in image search.
            const imgXml = shots.map((x) => `<image:image><image:loc>${esc(base + x.src)}</image:loc><image:title>${esc(x.caption)}</image:title></image:image>`).join('');
            res.set('Cache-Control', 'public, max-age=3600');
            res.type('application/xml').send(`<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" xmlns:image="http://www.google.com/schemas/sitemap-image/1.1">\n${urls.map((u) => `  <url><loc>${esc(base + u)}</loc>${u === '/' ? imgXml : ''}</url>`).join('\n')}\n</urlset>\n`);
        } catch (err) {
            res.status(500).type('text/plain').send('Unavailable');
        }
    });
    return { invalidate() { dbCache.at = 0; dbCache.gen += 1; dbInflight = null; shotCache.at = 0; } };
}

module.exports = { register, buildPage };
