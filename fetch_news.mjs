// Afghan Pulse news pipeline (runs on GitHub Actions, free). Node 20+, no packages.
// registry -> fetch -> validate -> dedupe -> categorize -> translate (Gemini free tier, optional) -> data/news.json
import { readFileSync, writeFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
const E = process.env;
const CFG = {
  sourcesFile: E.SOURCES_FILE || join(ROOT, 'backend/sources.json'),
  dataDir: E.DATA_DIR || join(ROOT, 'data'),
  maxItems: +(E.MAX_ITEMS || 600), maxAgeDays: +(E.MAX_AGE_DAYS || 7), perFeed: +(E.PER_FEED_LIMIT || 15),
  concurrency: +(E.CONCURRENCY || 6), hostGapMs: +(E.HOST_GAP_MS || 1000), timeoutMs: 20000,
  disableAfter: 5, recheckHours: 24,
  geminiKey: E.GEMINI_API_KEY || '', geminiModel: E.GEMINI_MODEL || 'gemini-2.5-flash',
  geminiBase: E.GEMINI_BASE || 'https://generativelanguage.googleapis.com/v1beta',
  maxCallsPerDay: +(E.GEMINI_MAX_CALLS_PER_DAY || 40), batch: +(E.TRANSLATE_BATCH || 12), maxTranslatePerRun: +(E.TRANSLATE_PER_RUN || 120),
  onlyCleared: E.ONLY_CLEARED === 'true',
};
const UA = 'AfghanPulseBot/1.0 (news aggregator; headlines and links only)';
const sleep = ms => new Promise(r => setTimeout(r, ms));
const rd = (f, d) => { try { return JSON.parse(readFileSync(join(CFG.dataDir, f), 'utf8')); } catch { return d; } };
const wr = (f, o) => writeFileSync(join(CFG.dataDir, f), JSON.stringify(o, null, 1));
const sha = s => createHash('sha1').update(s).digest('hex');

// ---- http ----
const gate = new Map();
async function wait(url) { let h; try { h = new URL(url).host; } catch { return; } const p = gate.get(h) || Promise.resolve(); gate.set(h, p.then(() => sleep(CFG.hostGapMs))); await p; }
async function get(url, tries = 2) {
  let last;
  for (let a = 0; a < tries; a++) {
    try {
      await wait(url);
      const res = await fetch(url, { headers: { 'User-Agent': UA, Accept: 'application/rss+xml, application/atom+xml, text/xml, */*;q=0.5' }, redirect: 'follow', signal: AbortSignal.timeout(CFG.timeoutMs) });
      if (res.status >= 500 && a < tries - 1) { await sleep(1500); continue; }
      return { status: res.status, text: (await res.text()).slice(0, 3_000_000) };
    } catch (e) { last = e; await sleep(1500); }
  }
  throw new Error(String(last?.cause?.code || last?.message || last));
}

// ---- parsing ----
const dec = s => (s || '').replace(/<!\[CDATA\[([\s\S]*?)\]\]>/g, '$1').replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#0?39;|&apos;/g, "'").replace(/&#(\d+);/g, (_, n) => String.fromCharCode(+n)).trim();
const tag = (b, n) => { const m = b.match(new RegExp(`<${n}(?:\\s[^>]*)?>([\\s\\S]*?)</${n}>`, 'i')); return m ? dec(m[1]) : ''; };
const strip = h => dec(h).replace(/<[^>]*>/g, ' ').replace(/&nbsp;/g, ' ').replace(/\s+/g, ' ').trim();
const isFeed = x => /<rss[\s>]|<feed[\s>]|<rdf:rdf/i.test(x.slice(0, 3000)) && !/^\s*<!doctype html|<html[\s>]/i.test(x.slice(0, 600));
function parse(xml) {
  return (xml.match(/<item[\s>][\s\S]*?<\/item>|<entry[\s>][\s\S]*?<\/entry>/gi) || []).map(b => {
    let link = tag(b, 'link');
    if (!/^https?:/i.test(link)) { const m = b.match(/<link[^>]*rel=["']alternate["'][^>]*href=["']([^"']+)["']/i) || b.match(/<link[^>]*href=["']([^"']+)["']/i); link = m ? dec(m[1]) : (/^https?:\/\//.test(tag(b, 'guid')) ? tag(b, 'guid') : ''); }
    const t = Date.parse(tag(b, 'pubDate') || tag(b, 'published') || tag(b, 'updated') || tag(b, 'dc:date'));
    const img = (b.match(/<media:(?:content|thumbnail)[^>]+url=["']([^"']+)["']/i) || b.match(/<enclosure[^>]+type=["']image[^>]+url=["']([^"']+)["']/i) || b.match(/<enclosure[^>]+url=["']([^"']+\.(?:jpe?g|png|webp))["']/i) || b.match(/<img[^>]+src=["']([^"']+)["']/i) || [])[1] || '';
    const desc = strip(tag(b, 'description') || tag(b, 'summary') || tag(b, 'content:encoded') || tag(b, 'content'));
    return { title: strip(tag(b, 'title')), link, time: Number.isFinite(t) ? t : null, image: /^https:/i.test(dec(img)) ? dec(img) : '', summary: desc.length > 220 ? desc.slice(0, 217).replace(/\s+\S*$/, '') + '…' : desc };
  }).filter(i => i.title && /^https?:/i.test(i.link));
}
const normLink = u => { try { const x = new URL(u); ['utm_source', 'utm_medium', 'utm_campaign', 'utm_term', 'utm_content', 'ocid', 'cmpid'].forEach(k => x.searchParams.delete(k)); return (x.host.replace(/^www\./, '') + x.pathname.replace(/\/+$/, '') + x.search).toLowerCase(); } catch { return ''; } };
const words = t => new Set(t.toLowerCase().replace(/[^\p{L}\p{N}]+/gu, ' ').split(' ').filter(w => w.length > 2));
const jacc = (a, b) => { if (!a.size || !b.size) return 0; let i = 0; for (const w of a) if (b.has(w)) i++; return i / (a.size + b.size - i); };

async function discover(site) {
  const out = [];
  try { const { status, text } = await get(site, 1); if (status < 400) for (const m of text.matchAll(/<link\b[^>]*>/gi)) { const t = m[0]; if (/rel=["']alternate["']/i.test(t) && /application\/(rss|atom)\+xml/i.test(t)) { const h = t.match(/href=["']([^"']+)["']/i); if (h) try { out.push(new URL(dec(h[1]), site).href); } catch {} } } } catch {}
  try { const o = new URL(site).origin; out.push(o + '/feed/', o + '/rss', o + '/rss.xml'); } catch {}
  return [...new Set(out)].slice(0, 5);
}

// ---- categorization ----
const KW = [['cricket', /\b(cricket|t20|odi|wicket|test match|ipl|psl|bbl|rashid khan|icc)\b/i], ['afghanistan', /\b(afghan|afghanistan|kabul|taliban|kandahar|herat|mazar|nangarhar|panjshir|helmand|pashto)\b/i], ['sports', /\b(football|fifa|uefa|champions league|nba|tennis|olympic|boxing|premier league)\b/i], ['business', /\b(economy|market|stocks?|gold|currency|inflation|bank|trade|oil price|jobs|unemployment)\b/i], ['technology', /\b(ai|artificial intelligence|android|iphone|smartphone|cyber|software|google|apple|microsoft|chip)\b/i], ['health', /\b(health|disease|virus|vaccine|hospital|medical|cancer|outbreak)\b/i], ['education', /\b(school|university|student|education|teacher|exam)\b/i], ['science', /\b(science|nasa|space|climate|research|planet)\b/i], ['politics', /\b(election|president|minister|parliament|government|sanction|diplomat|security council|treaty|talks)\b/i]];
const BASE = { afghanistan: 'afghanistan', world: 'world', politics: 'politics', business: 'business', technology: 'technology', science: 'science', health: 'health', education: 'education', entertainment: 'entertainment', sports: 'sports', cricket: 'cricket', football: 'sports', gaming: 'technology', automotive: 'other', environment: 'science', travel: 'other', lifestyle: 'other', weather: 'other' };
function categorize(src, it) {
  const base = BASE[src.category] || 'other';
  if (src.category !== 'world') return base;
  const txt = it.title + ' ' + it.summary;
  for (const [c, re] of KW) if (re.test(txt)) return c;
  return base;
}

// ---- translation (Gemini free tier; never auto-upgrades; stops on quota error) ----
async function translate(items, cache) {
  const q = rd('quota.json', { date: '', calls: 0 }); const today = new Date().toISOString().slice(0, 10); if (q.date !== today) { q.date = today; q.calls = 0; }
  const stats = { translated: 0, calls: 0, stopped: '' };
  if (!CFG.geminiKey) { stats.stopped = 'no GEMINI_API_KEY set (translation skipped)'; return stats; }
  const todo = items.filter(i => i.lang !== 'ps' && !i.titlePs).slice(0, CFG.maxTranslatePerRun);
  for (let k = 0; k < todo.length; k += CFG.batch) {
    if (q.calls >= CFG.maxCallsPerDay) { stats.stopped = 'daily call limit reached'; break; }
    const part = todo.slice(k, k + CFG.batch).map((i, n) => ({ id: n, title: i.titleOrig, summary: i.summaryOrig }));
    const prompt = 'Translate each news headline and summary into natural, readable Pashto (Afghanistan standard). Keep names, places, numbers, dates and quotes exact. Do not add, remove or change any facts, and do not add opinion. Output ONLY a JSON array of objects {"id":number,"title":string,"summary":string} with the same ids.\n\n' + JSON.stringify(part);
    try {
      q.calls++; stats.calls++;
      const res = await fetch(`${CFG.geminiBase}/models/${CFG.geminiModel}:generateContent`, { method: 'POST', headers: { 'Content-Type': 'application/json', 'x-goog-api-key': CFG.geminiKey }, body: JSON.stringify({ contents: [{ parts: [{ text: prompt }] }], generationConfig: { temperature: 0.1, responseMimeType: 'application/json' } }), signal: AbortSignal.timeout(60000) });
      if (res.status === 429 || res.status === 403) { stats.stopped = `Gemini quota/permission error HTTP ${res.status}; stopped (no paid fallback)`; break; }
      if (!res.ok) { stats.stopped = `Gemini HTTP ${res.status}`; break; }
      const j = await res.json(); const arr = JSON.parse(j.candidates?.[0]?.content?.parts?.[0]?.text || '[]');
      for (const t of arr) { const it = todo[k + t.id]; if (it && typeof t.title === 'string' && t.title.trim()) { it.titlePs = t.title.trim(); it.summaryPs = (t.summary || '').trim(); cache[sha(it.titleOrig + '|' + it.summaryOrig)] = { t: it.titlePs, s: it.summaryPs }; stats.translated++; } }
    } catch (e) { stats.stopped = 'translation error: ' + String(e.message).slice(0, 80); break; }
  }
  wr('quota.json', q); return stats;
}

// ---- main ----
async function main() {
  const t0 = Date.now(); const all = JSON.parse(readFileSync(CFG.sourcesFile, 'utf8')).sources;
  const health = rd('source-health.json', {}); const cache = rd('translations.json', {}); const prev = rd('news.json', { items: [] }).items || [];
  const sources = all.filter(s => !s.skip && (!CFG.onlyCleared || s.permission === 'cleared'));
  const fetched = []; let idx = 0;
  const worker = async () => {
    while (idx < sources.length) {
      const s = sources[idx++]; const h = health[s.id] || { consecutiveFailures: 0 };
      const hoursSince = h.lastChecked ? (Date.now() - Date.parse(h.lastChecked)) / 36e5 : 1e9;
      if (h.consecutiveFailures >= CFG.disableAfter && hoursSince < CFG.recheckHours) { health[s.id] = { ...h, status: 'disabled' }; continue; }
      let url = h.feedUrl || s.feedUrl, status = 'broken', err = '', items = [];
      try {
        const urls = url ? [url] : (s.autoDiscover === false ? [] : await discover(s.website));
        if (!urls.length) err = 'no feed url';
        for (const u of urls) {
          const { status: st, text } = await get(u);
          if (st >= 400) { err = `HTTP ${st}`; status = (st === 403 || st === 429) ? 'blocked' : 'broken'; continue; }
          if (!isFeed(text)) { err = 'not a feed'; status = 'invalid'; continue; }
          items = parse(text); url = u;
          status = items.length ? 'working' : 'empty'; err = items.length ? '' : '0 items'; if (items.length) break;
        }
      } catch (e) { err = String(e.message).slice(0, 80); }
      const ok = status === 'working';
      health[s.id] = { name: s.name, feedUrl: url || null, status, lastChecked: new Date().toISOString(), lastSuccess: ok ? new Date().toISOString() : h.lastSuccess || null, consecutiveFailures: ok ? 0 : (h.consecutiveFailures || 0) + 1, items: items.length, error: err };
      if (ok) for (const it of items.slice(0, CFG.perFeed)) fetched.push({ s, it });
    }
  };
  await Promise.all(Array.from({ length: CFG.concurrency }, worker));

  const byId = new Map(prev.map(i => [i.id, i])); const now = Date.now();
  for (const { s, it } of fetched) {
    const id = sha(normLink(it.link)).slice(0, 16); const old = byId.get(id);
    const cached = cache[sha(it.title + '|' + it.summary)];
    byId.set(id, { id, titleOrig: it.title, titlePs: old?.titlePs || cached?.t || (s.language === 'ps' ? it.title : ''), summaryOrig: it.summary, summaryPs: old?.summaryPs || cached?.s || (s.language === 'ps' ? it.summary : ''), url: it.link, sourceId: s.id, sourceName: s.name, category: categorize(s, it), imageUrl: it.image || old?.imageUrl || '', publishedAt: new Date(it.time && it.time < now + 36e5 ? it.time : (old ? Date.parse(old.publishedAt) : now)).toISOString(), lang: s.language, alsoReportedBy: old?.alsoReportedBy || [] });
  }
  let items = [...byId.values()].filter(i => now - Date.parse(i.publishedAt) < CFG.maxAgeDays * 864e5).sort((a, b) => Date.parse(b.publishedAt) - Date.parse(a.publishedAt));
  const kept = []; const ws = new Map();
  for (const i of items) {
    const w = words(i.titleOrig); let dup = null;
    for (const k of kept) { if (k.sourceId !== i.sourceId && Math.abs(Date.parse(k.publishedAt) - Date.parse(i.publishedAt)) < 2 * 864e5 && jacc(w, ws.get(k.id)) >= 0.6) { dup = k; break; } }
    if (dup) { if (!dup.alsoReportedBy.includes(i.sourceName)) dup.alsoReportedBy.push(i.sourceName); continue; }
    ws.set(i.id, w); kept.push(i);
  }
  items = kept.slice(0, CFG.maxItems);
  for (const i of items) { i.trending = i.alsoReportedBy.length >= 1; i.breaking = now - Date.parse(i.publishedAt) < 3 * 36e5 && /\b(breaking|urgent|just in)\b|عاجل|فوری/i.test(i.titleOrig); }
  const tr = await translate(items, cache);
  wr('translations.json', cache); wr('source-health.json', health);
  const counts = {}; Object.values(health).forEach(h => counts[h.status] = (counts[h.status] || 0) + 1);
  wr('news.json', { generatedAt: new Date().toISOString(), count: items.length, translation: tr, sourceStatus: counts, items });
  console.log(JSON.stringify({ seconds: Math.round((Date.now() - t0) / 1000), sources: sources.length, sourceStatus: counts, items: items.length, translation: tr }, null, 1));
}
main().catch(e => { console.error('Fatal: ' + e.message); process.exitCode = 1; });
