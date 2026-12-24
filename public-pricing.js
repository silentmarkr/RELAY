'use strict';
/**
 * PUBLIC PRICING PAGE — walang login.
 *
 *   Page : GET /pricing
 *   JSON : GET /relay/public/pricing
 *
 * READ-ONLY. Kinukuha nito ang LIVE na presyo mula sa parehong source na ginagamit ng admin Pricing page
 * (kasama ang admin overrides), kaya kapag binago ang presyo sa admin, awtomatiko itong sumusunod dito.
 * HINDI inilalabas dito ang kahit anong internal: admin overrides, maintenance fee, gastos/cost,
 * daily caps, client data, o keys. Presyo, pangalan, laman ng bundle, at availability lang.
 */
const fs = require('fs');
const path = require('path');

const FEATURE_INFO = {
    purchase_orders: 'Create, send and track supplier purchase orders and receive stock against them.',
    batch_lot_tracking: 'Track batch/lot numbers and expiry dates, with expiry monitoring.',
    inventory_tools: 'Advanced inventory tools for counting, adjusting and managing stock.',
    customer_crm: 'Customer profiles, loyalty points and debtor (utang) tracking.',
    promo_codes: 'Create and manage promo codes and discounts.',
    advanced_reports: 'Sales analytics and advanced reports.',
    shift_management: 'Multi-cashier shift oversight and Z-Reading reports.',
    bir_compliance: 'BIR compliance tools: AGT, BIR Z-Reading and e-Journal / Sales Book / EIS exports.',
    rbac_management: 'Roles and permissions: control what each staff member can see and do.',
    multi_branch: 'Manage several branches from one dashboard.',
    ai_assistant: 'OmniPOS AI Assistant for questions about your store, sales and inventory.',
    remote_operations: 'Remote operations and staff attendance.',
    marketplace_hub: 'Shopee, Lazada and TikTok Shop: order sync, stock/price sync and shipping labels.',
    self_order_kiosk: 'OMNIKiosk self-order kiosk app and counter screen.',
    restaurant_pos: 'Restaurant POS: live floor plan, seat and course ordering, kitchen fire/hold, split bill and service charge.',
    cafe_pos: 'Caf\u00e9 POS: express ordering, drink customizer (size, milk, shots, syrup), queue numbers, barista bar and loyalty.'
};
const CLOUD_TIER_ORDER = ['basic', 'standard', 'pro'];

function num(v) { const n = Number(v); return Number.isFinite(n) ? n : null; }
function str(v, max = 160) { return String(v == null ? '' : v).slice(0, max); }

/**
 * Business / contact / policy info na ipinapakita sa public page — GALING SA ENV (walang imbento).
 *   OMNIPOS_PUBLIC_BUSINESS_NAME, OMNIPOS_PUBLIC_CONTACT_EMAIL, OMNIPOS_PUBLIC_CONTACT_PHONE,
 *   OMNIPOS_PUBLIC_ADDRESS, OMNIPOS_PUBLIC_REFUND_POLICY, OMNIPOS_PUBLIC_TERMS_URL, OMNIPOS_PUBLIC_PRIVACY_URL
 * Ang TERMS/PRIVACY URL ay puwedeng buong https:// link o path lang ("/terms", "/privacy" — ang mga page na galing sa
 * legal-pages.js ng RELAY mismo). Kapag blangko, awtomatikong /terms, /privacy at /refund ng RELAY ang gagamitin.
 * Kapag may RELAY_PUBLIC_URL, ginagawang buong link ang mga path para gumana rin sa labas ng RELAY (JSON endpoint).
 */
function publicBusinessInfo(env) {
    env = env || process.env;
    const g = (k, max) => String(env[k] || '').trim().slice(0, max);
    const email = g('OMNIPOS_PUBLIC_CONTACT_EMAIL', 120);
    const base = (() => { const v = g('RELAY_PUBLIC_URL', 300).replace(/\/+$/, ''); return /^https?:\/\/[^\s"'<>]+$/i.test(v) ? v : ''; })();
    const url = (k, fallbackPath) => {
        const v = g(k, 300);
        if (/^https?:\/\/[^\s"'<>]+$/i.test(v)) return v;
        const path = (/^\/[A-Za-z0-9._~\/-]*$/.test(v) && !v.startsWith('//') && !v.includes('..')) ? v : fallbackPath;   // walang "//host" (protocol-relative) at walang ".."
        return base ? base + path : path;
    };
    const info = {
        name: g('OMNIPOS_PUBLIC_BUSINESS_NAME', 120),
        email: /^[^\s@<>"']+@[^\s@<>"']+\.[^\s@<>"']+$/.test(email) ? email : '',
        phone: g('OMNIPOS_PUBLIC_CONTACT_PHONE', 40),
        address: g('OMNIPOS_PUBLIC_ADDRESS', 300),
        refundPolicy: g('OMNIPOS_PUBLIC_REFUND_POLICY', 1500),
        termsUrl: url('OMNIPOS_PUBLIC_TERMS_URL', '/terms'),
        privacyUrl: url('OMNIPOS_PUBLIC_PRIVACY_URL', '/privacy'),
        refundUrl: base ? base + '/refund' : '/refund'
    };
    info.any = true;   // laging may Terms / Privacy / Refund link (may sariling page na ang RELAY)
    return info;
}

function humanInterval(ms) {
    const n = num(ms);
    if (!n || n <= 0) return null;
    const h = n / 3600000;
    if (h < 1) return `Every ${Math.round(n / 60000)} minutes`;
    if (h === 1) return 'Hourly';
    if (h === 24) return 'Daily';
    if (h < 24) return `Every ${Math.round(h)} hours`;
    return `Every ${Math.round(h / 24)} days`;
}

/**
 * deps = {
 *   getFeatureCatalog(), getModulePlans(), getCloudPlans(), getUpgradeTiers(),
 *   getAvailability(featureId) -> { available:boolean }, getCloudTokenPackages(),
 *   listAiTiers() -> Promise<[]>, listAiExtraPacks() -> Promise<[]>,
 *   getBillingDays() -> { monthly, yearly }
 * }
 */
async function buildPublicPricing(deps) {
    const catalog = deps.getFeatureCatalog() || {};
    const modulePlans = deps.getModulePlans() || {};
    const cloudPlans = deps.getCloudPlans() || {};
    const tiers = deps.getUpgradeTiers() || [];
    const avail = (id) => {
        try { const a = deps.getAvailability(id); return !a || a.available !== false; } catch (_) { return true; }
    };

    const oneTime = [];
    for (const [id, e] of Object.entries(catalog)) {
        const price = num(e && e.price);
        if (!e || price === null || price <= 0) continue;   // subscription-only items have no one-time price
        oneTime.push({
            id, name: str(e.name), category: e.category === 'theme' ? 'theme' : 'module', price,
            description: FEATURE_INFO[id] || '', available: avail(id)
        });
    }
    oneTime.sort((a, b) => (a.category === b.category ? a.price - b.price || a.name.localeCompare(b.name) : (a.category === 'module' ? -1 : 1)));

    const subscriptions = [];
    for (const [id, p] of Object.entries(modulePlans)) {
        const monthly = num(p && p.price && p.price.monthly);
        const yearly = num(p && p.price && p.price.yearly);
        if (monthly === null) continue;
        subscriptions.push({ id, name: str(p.name), monthly, yearly, description: FEATURE_INFO[id] || '', available: avail(id) });
    }
    subscriptions.sort((a, b) => a.monthly - b.monthly);

    const cloudBackup = [];
    let tokenPkgs = {};
    try { tokenPkgs = deps.getCloudTokenPackages() || {}; } catch (_) { tokenPkgs = {}; }
    for (const id of CLOUD_TIER_ORDER) {
        const p = cloudPlans[id];
        if (!p) continue;
        const pk = tokenPkgs[id] || null;
        const bd = tokenPkgs[`${id}_bundle`] || null;
        cloudBackup.push({
            id, name: str(p.name).replace('Cloud Backup — ', ''), monthly: num(p.price && p.price.monthly), yearly: num(p.price && p.price.yearly),
            storageMB: num(p.storageQuotaMB), autoBackup: humanInterval(p.autoBackupIntervalMs),
            estSyncTokensPerMonth: pk ? num(pk.estSyncTokensPerMonth) : null,
            starterBundle: bd ? num(bd.amountPHP) : null
        });
    }

    const bundles = tiers.map((t) => {
        const features = (t.featureIds || []).filter((id) => catalog[id]).map((id) => ({
            id, name: str(catalog[id].name), price: num(catalog[id].price) || 0, available: avail(id)
        }));
        const alaCarte = features.reduce((s, f) => s + f.price, 0);
        const price = num(t.bundlePrice) || 0;
        return {
            id: str(t.id, 40), name: str(t.name), price, alaCarteTotal: alaCarte,
            savings: Math.max(0, alaCarte - price),
            savingsPercent: alaCarte > 0 ? Math.max(0, Math.round(((alaCarte - price) / alaCarte) * 100)) : 0,
            features
        };
    }).sort((a, b) => a.price - b.price);

    let aiTiers = [], aiPacks = [];
    try { aiTiers = (await deps.listAiTiers() || []).filter((t) => t && t.enabled !== false).map((t) => ({
        id: str(t.id, 40), name: str(t.name), price: num(t.priceTokens), monthlyCredits: num(t.monthlyCredits)
    })).filter((t) => t.price !== null); } catch (_) { aiTiers = []; }
    try { aiPacks = (await deps.listAiExtraPacks() || []).filter((p) => p && p.enabled !== false).map((p) => ({
        id: str(p.id, 40), name: str(p.name), price: num(p.priceTokens), credits: num(p.credits)
    })).filter((p) => p.price !== null && p.credits > 0); } catch (_) { aiPacks = []; }

    const billing = (deps.getBillingDays && deps.getBillingDays()) || { monthly: 30, yearly: 365 };
    return {
        success: true, currency: 'PHP', updatedAt: new Date().toISOString(), billingDays: billing,
        oneTime, subscriptions, cloudBackup, bundles, ai: { tiers: aiTiers, extraPacks: aiPacks },
        paymentMethods: ['GCash', 'Maya', 'Online Banking', 'QR Ph'],
        business: publicBusinessInfo(process.env)
    };
}

function safeJsonForHtml(obj) {
    return JSON.stringify(obj).replace(/</g, '\\u003c').replace(/>/g, '\\u003e').replace(/&/g, '\\u0026').replace(/\u2028/g, '\\u2028').replace(/\u2029/g, '\\u2029');
}
function esc(s) {
    return String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}
const peso = (n) => '₱' + Number(n).toLocaleString('en-PH', { maximumFractionDigits: 0 });

function buildJsonLd(data, pageUrl) {
    const offers = [];
    const add = (name, price, description) => {
        if (price === null || price === undefined) return;
        offers.push({ '@type': 'Offer', name, price: String(price), priceCurrency: 'PHP', description: description || undefined, url: pageUrl });
    };
    data.oneTime.forEach((f) => add(f.name, f.price, f.description));
    data.subscriptions.forEach((s) => add(`${s.name} (monthly)`, s.monthly, s.description));
    data.cloudBackup.forEach((c) => add(`Cloud Backup ${c.name} (monthly)`, c.monthly));
    data.bundles.forEach((b) => add(b.name, b.price));
    return {
        '@context': 'https://schema.org', '@type': 'Product', name: 'OmniPOS', category: 'Point-of-sale software',
        description: 'OmniPOS is a point-of-sale and business management system for retail and food businesses in the Philippines.',
        offers: { '@type': 'AggregateOffer', priceCurrency: 'PHP', offerCount: offers.length, offers }
    };
}
function buildNoscript(data) {
    const rows = [];
    data.bundles.forEach((b) => rows.push(`<li>${esc(b.name)}: ${peso(b.price)} (one-time)</li>`));
    data.oneTime.forEach((f) => rows.push(`<li>${esc(f.name)}: ${peso(f.price)} (one-time)</li>`));
    data.subscriptions.forEach((s) => rows.push(`<li>${esc(s.name)}: ${peso(s.monthly)} per month${s.yearly ? `, ${peso(s.yearly)} per year` : ''}</li>`));
    data.cloudBackup.forEach((c) => rows.push(`<li>Cloud Backup ${esc(c.name)}: ${peso(c.monthly)} per month${c.yearly ? `, ${peso(c.yearly)} per year` : ''}</li>`));
    data.ai.tiers.forEach((t) => rows.push(`<li>AI credits plan ${esc(t.name)}: ${peso(t.price)} per month (${t.monthlyCredits} credits)</li>`));
    data.ai.extraPacks.forEach((p) => rows.push(`<li>${esc(p.name)}: ${peso(p.price)}</li>`));
    return `<noscript><ul>${rows.join('')}</ul></noscript>`;
}

function register(app, deps, opts = {}) {
    const rateLimit = opts.rateLimit || (() => (req, res, next) => next());
    // Nasa public/admin/ ang file sa project na ito (dating public/ lang ang hinahanap kaya laging "Pricing is temporarily unavailable").
    const templateCandidates = [path.join(__dirname, 'public', 'admin', 'pricing-public.html'), path.join(__dirname, 'public', 'pricing-public.html')];
    const templatePath = templateCandidates.find((f) => fs.existsSync(f)) || templateCandidates[0];
    let template = null;
    const getTemplate = () => {
        if (template === null || process.env.NODE_ENV === 'development') template = fs.readFileSync(templatePath, 'utf8');
        return template;
    };
    const lim = rateLimit('public-pricing', 120, 10 * 60 * 1000);

    app.get('/relay/public/pricing', lim, async (req, res) => {
        try {
            const data = await buildPublicPricing(deps);
            res.set('Cache-Control', 'public, max-age=60');
            res.set('Access-Control-Allow-Origin', '*');
            res.json(data);
        } catch (err) {
            console.error('public pricing error:', err && err.message);
            res.status(500).json({ success: false, message: 'Pricing is temporarily unavailable. Please try again.' });
        }
    });

    const page = async (req, res) => {
        try {
            const data = await buildPublicPricing(deps);
            const base = (process.env.RELAY_PUBLIC_URL || `${req.protocol}://${req.get('host')}`).replace(/\/+$/, '');
            const html = getTemplate()
                .replace('/*__DATA__*/null', () => safeJsonForHtml(data))
                .replace('<!--__JSONLD__-->', () => `<script type="application/ld+json">${safeJsonForHtml(buildJsonLd(data, base + '/pricing'))}</script>`)
                .replace('<!--__NOSCRIPT__-->', () => buildNoscript(data))
                .replace('<!--__CANONICAL__-->', () => `<link rel="canonical" href="${esc(base + '/pricing')}">`);
            res.set('Cache-Control', 'public, max-age=60');
            res.type('html').send(html);
        } catch (err) {
            console.error('public pricing page error:', err && err.message);
            res.status(500).type('text/plain').send('Pricing is temporarily unavailable. Please try again.');
        }
    };
    // NOTE: huwag gagamitin ang /relay/pricing — iyon ay ang API-key na pricing endpoint ng mga OmniPOS client.
    app.get('/pricing', lim, page);
}

module.exports = { register, buildPublicPricing, humanInterval, publicBusinessInfo };
