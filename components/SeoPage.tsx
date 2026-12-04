// components/SeoPage.tsx — shared layout for the /businesses-for-sale browse pages.
import Head from 'next/head';
import { useEffect, useState } from 'react';
import { directHref, dlcListing } from '../lib/clickout';
import { isMarketplaceDomain } from '../lib/brokerRegistry';
import {
  ListOrder, Row, Stats, STATES, TYPES, comboPath, displayTitle, fmtAsOf, fmtMoney, fmtMultiple, fmtNum,
  listingsFor, pageUrl, statePath, typePath,
} from '../lib/seo';
import type { TypeGuide } from '../lib/typeGuides';
import AlertSignup from './AlertSignup';

// Off until sql/2026-11-13_alert_subscriptions.sql is applied; the API routes need the table.
const ALERTS_ENABLED = true;

export type LinkGroup = { title: string; links: { href: string; label: string; count?: number }[] };
export type Crumb = { href: string; label: string };

type Props = {
  path: string;
  title: string;            // <title>
  h1: string;
  eyebrow: string;
  description: string;      // meta description
  intro: string;            // first paragraph, plain sentence with the numbers
  stats: Stats | null;      // null on the hub page
  rows: Row[];
  crumbs: Crumb[];
  groups: LinkGroup[];
  showState?: boolean;      // show the state next to the city (national pages)
  refreshedNote?: string;
  guide?: TypeGuide;        // buyer context + FAQ for national type pages
  noindex?: boolean;        // thin pages: render for visitors, keep out of the index
  alert?: Omit<React.ComponentProps<typeof AlertSignup>, 'path'>; // new-listing email signup
  noCsv?: boolean;          // niche pages: no CSV route yet
  finder?: { state?: string | null; vertical?: string | null }; // type + state picker, preset to this page
  query?: { state?: string; vertical?: string };                // what rows holds, to fetch it sorted by price
};

const SORTS: { key: ListOrder; label: string }[] = [
  { key: 'newest', label: 'Newest' },
  { key: 'price-desc', label: 'Price: High to Low' },
  { key: 'price-asc', label: 'Price: Low to High' },
];
const isSort = (v: string | null): v is ListOrder => SORTS.some((s) => s.key === v);
const TYPE_OPTS = Object.keys(TYPES).sort((a, b) => TYPES[a].label.localeCompare(TYPES[b].label));
const STATE_OPTS = Object.keys(STATES).sort((a, b) => STATES[a].localeCompare(STATES[b]));

// Listings without an asking price go last either way.
const byPrice = (rows: Row[], order: ListOrder) =>
  [...rows].sort((a, b) => {
    const x = a.price && a.price > 0 ? a.price : null;
    const y = b.price && b.price > 0 ? b.price : null;
    if (x == null || y == null) return x == null ? (y == null ? 0 : 1) : -1;
    return order === 'price-asc' ? x - y : y - x;
  });

const place = (r: Row, showState: boolean) => {
  const city = (r.city || '').replace(/^\s*(location|city|of)[:\s]+/i, '').trim();
  const c = city && city === city.toLowerCase() ? city.replace(/\b([a-z])/g, (m) => m.toUpperCase()) : city;
  const parts = [c || null, showState || !c ? r.state_code : null].filter(Boolean);
  return parts.join(', ') || '—';
};

// Strongest age evidence (mv_listings_page_v2): window > observed > in_db. Never seeded dates.
const domCell = (r: Row) => {
  if (!r.dom_display || !r.dom_basis) return '—';
  // Window: show one date (the day it first appeared), not the A–B range.
  if (r.dom_basis === 'window') {
    const m = r.dom_display.match(/ and (.+)$/);
    if (m) return `Listed ${m[1]}`;
  }
  return r.dom_display
    .replace('Observed by DealLedger since ', 'Observed since ')
    .replace('Listed between ', 'Listed ');
};

export default function SeoPage(p: Props) {
  const url = pageUrl(p.path);
  const shown = p.rows.length;
  const total = p.stats?.listings ?? shown;
  const asOf = fmtAsOf(p.stats?.refreshed_at);
  const csv = p.stats && !p.noCsv ? `${p.path}.csv` : null;
  const partial = total > shown;

  // Sort lives in ?sort= so it survives reloads and carries across the browse pages.
  const [sort, setSort] = useState<ListOrder>('newest');
  const [fetched, setFetched] = useState<{ key: ListOrder; rows: Row[] } | null>(null);
  const [busy, setBusy] = useState(false);
  const [fType, setFType] = useState(p.finder?.vertical || '');
  const [fState, setFState] = useState(p.finder?.state || '');
  useEffect(() => {
    const v = new URLSearchParams(window.location.search).get('sort');
    if (isSort(v)) setSort(v);
  }, []);
  useEffect(() => {
    try {
      const u = new URL(window.location.href);
      if (sort === 'newest') u.searchParams.delete('sort');
      else u.searchParams.set('sort', sort);
      window.history.replaceState(window.history.state, '', u.pathname + u.search + u.hash);
    } catch (e) { /* ignore */ }
    // The page holds the most recent LIST_LIMIT rows; when there are more, ask for the
    // highest- or lowest-priced ones instead of sorting a partial list.
    if (sort === 'newest' || !partial || !p.query || fetched?.key === sort) return;
    let live = true;
    setBusy(true);
    listingsFor(p.query, sort)
      .then((r) => { if (live && r.length) setFetched({ key: sort, rows: r }); })
      .catch(() => {})
      .finally(() => { if (live) setBusy(false); });
    return () => { live = false; };
  }, [sort]); // eslint-disable-line react-hooks/exhaustive-deps
  const exact = sort !== 'newest' && fetched?.key === sort;
  const rows = sort === 'newest' ? p.rows : exact ? fetched!.rows : byPrice(p.rows, sort);
  const withSort = (href: string) => (sort === 'newest' ? href : `${href}?sort=${sort}`);
  const listTitle = !partial
    ? `All ${fmtNum(total)} listings`
    : sort === 'newest'
      ? `${fmtNum(shown)} most recently listed of ${fmtNum(total)}`
      : exact
        ? `${fmtNum(rows.length)} ${sort === 'price-desc' ? 'highest' : 'lowest'}-priced of ${fmtNum(total)}`
        : `${fmtNum(shown)} most recently listed of ${fmtNum(total)}, by price`;
  const find = (e: React.FormEvent) => {
    e.preventDefault();
    const path = fType && fState ? comboPath(fState, fType)
      : fType ? typePath(fType)
      : fState ? statePath(fState)
      : '/businesses-for-sale';
    window.location.href = withSort(path);
  };

  const ld = [
    {
      '@context': 'https://schema.org',
      '@type': 'CollectionPage',
      name: p.h1,
      url,
      description: p.description,
      isPartOf: { '@type': 'WebSite', name: 'DealLedger', url: 'https://dealledger.org' },
      ...(p.stats?.refreshed_at ? { dateModified: p.stats.refreshed_at } : {}),
      ...(shown
        ? {
            mainEntity: {
              '@type': 'ItemList',
              numberOfItems: total,
              itemListElement: p.rows.slice(0, 30).map((r, i) => ({
                '@type': 'ListItem',
                position: i + 1,
                url: pageUrl(`/listing/${r.listing_number}`),
                name: displayTitle(r),
              })),
            },
          }
        : {}),
    },
    {
      '@context': 'https://schema.org',
      '@type': 'BreadcrumbList',
      itemListElement: p.crumbs.map((c, i) => ({ '@type': 'ListItem', position: i + 1, name: c.label, item: pageUrl(c.href) })),
    },
    ...(csv
      ? [
          {
            '@context': 'https://schema.org',
            '@type': 'Dataset',
            name: `${p.h1} — DealLedger listings`,
            description: p.description,
            url,
            license: 'https://creativecommons.org/publicdomain/zero/1.0/',
            isAccessibleForFree: true,
            creator: { '@type': 'Organization', name: 'DealLedger', url: 'https://dealledger.org' },
            ...(p.stats?.refreshed_at ? { dateModified: p.stats.refreshed_at } : {}),
            spatialCoverage: 'United States',
            variableMeasured: ['asking price', 'cash flow', 'price to cash flow', 'revenue', 'listing age (evidence basis)'],
            distribution: [{ '@type': 'DataDownload', encodingFormat: 'text/csv', contentUrl: pageUrl(csv) }],
          },
        ]
      : []),
    ...(p.guide && p.guide.faqs.length
      ? [
          {
            '@context': 'https://schema.org',
            '@type': 'FAQPage',
            mainEntity: p.guide.faqs.map((f) => ({
              '@type': 'Question',
              name: f.q,
              acceptedAnswer: { '@type': 'Answer', text: f.a },
            })),
          },
        ]
      : []),
  ];

  return (
    <>
      <Head>
        <title>{p.title}</title>
        <meta name="description" content={p.description} />
        {p.noindex ? <meta name="robots" content="noindex, follow" /> : <link rel="canonical" href={url} />}
        {csv && <link rel="alternate" type="text/csv" href={csv} title="All listings on this page as CSV (CC0)" />}
        <meta property="og:type" content="website" />
        <meta property="og:title" content={p.title} />
        <meta property="og:description" content={p.description} />
        <meta property="og:url" content={url} />
        <meta property="og:site_name" content="DealLedger" />
        <meta name="twitter:card" content="summary" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <script type="application/ld+json" dangerouslySetInnerHTML={{ __html: JSON.stringify(ld) }} />
        <link rel="preconnect" href="https://fonts.googleapis.com" />
        <link rel="preconnect" href="https://fonts.gstatic.com" crossOrigin="" />
        <link
          rel="stylesheet"
          href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:wght@400;500;600&display=swap"
        />
      </Head>

      <style jsx global>{`
        :root {
          --bg: #fafaf9; --bg-card: #f5f5f4; --ink: #1c1917; --ink-soft: #57534e; --ink-mute: #78716c;
          --rule: #d4d4d4; --accent: #c2410c; --link: #0c4a6e;
          --serif: 'IBM Plex Sans', -apple-system, system-ui, sans-serif;
          --mono: 'IBM Plex Mono', ui-monospace, monospace;
        }
        * { box-sizing: border-box; }
        body {
          margin: 0; background: var(--bg); color: var(--ink); font-family: var(--serif);
          font-size: 16px; line-height: 1.55; -webkit-font-smoothing: antialiased;
        }
        a { color: var(--link); text-decoration: underline; text-underline-offset: 2px; }
        a:hover { color: var(--accent); }
      `}</style>

      <div className="page">
        <header className="masthead">
          <div className="masthead-inner">
            <a href="/" className="brand">DealLedger</a>
            <span className="masthead-links">
              <a href="/businesses-for-sale" className="masthead-meta">BROWSE BY STATE &amp; TYPE</a>
              <a href="/alerts" className="masthead-meta masthead-alerts">GET ALERTS</a>
            </span>
          </div>
          <div className="masthead-rule" />
        </header>

        <main className="content">
          <nav className="crumbs" aria-label="Breadcrumb">
            {p.crumbs.map((c, i) => (
              <span key={c.href}>
                {i > 0 && <span className="sep"> / </span>}
                {i === p.crumbs.length - 1 ? <span>{c.label}</span> : <a href={c.href}>{c.label}</a>}
              </span>
            ))}
          </nav>
          <div className="eyebrow">— {p.eyebrow}</div>
          <h1 className="headline">{p.h1}</h1>
          <p className="intro">
            {p.intro}
            {asOf && <span className="asof"> Data as of {asOf}.</span>}
          </p>

          {p.finder && (
            <form className="finder" role="search" onSubmit={find}>
              <label className="fld">
                <span>Business type</span>
                <select value={fType} onChange={(e) => setFType(e.target.value)}>
                  <option value="">All business types</option>
                  {TYPE_OPTS.map((v) => <option key={v} value={v}>{TYPES[v].label}</option>)}
                </select>
              </label>
              <label className="fld">
                <span>State</span>
                <select value={fState} onChange={(e) => setFState(e.target.value)}>
                  <option value="">All states</option>
                  {STATE_OPTS.map((c) => <option key={c} value={c}>{STATES[c]}</option>)}
                </select>
              </label>
              <button type="submit">Show listings</button>
            </form>
          )}

          {p.stats && (
            <div className="stats">
              <div className="stat">
                <div className="stat-label">Listings</div>
                <div className="stat-value">{fmtNum(p.stats.listings)}</div>
                <div className="stat-sub">from {fmtNum(p.stats.brokers)} broker sites</div>
              </div>
              <div className="stat">
                <div className="stat-label">Newly observed, last 30 days</div>
                <div className="stat-value">{fmtNum(p.stats.new_30d)}</div>
                <div className="stat-sub">first seen on a broker site</div>
              </div>
              <div className="stat">
                <div className="stat-label">Median asking</div>
                <div className="stat-value">{fmtMoney(p.stats.median_price)}</div>
                <div className="stat-sub">median cash flow {fmtMoney(p.stats.median_cash_flow)}</div>
              </div>
              <div className="stat">
                <div className="stat-label">Price ÷ cash flow</div>
                <div className="stat-value">{fmtMultiple(p.stats.median_multiple)}</div>
                <div className="stat-sub">median, {fmtNum(p.stats.with_cash_flow)} {p.stats.with_cash_flow === 1 ? 'listing reports' : 'listings report'} cash flow</div>
              </div>
            </div>
          )}

          {ALERTS_ENABLED && p.alert && shown === 0 && <AlertSignup empty {...p.alert} path={p.path} />}

          {shown > 0 && (
            <section className="section">
              <div className="section-eyebrow">— LISTINGS</div>
              <div className="list-head">
                <h2 className="section-title">{listTitle}</h2>
                <label className="sortby">
                  Sort by
                  <select value={sort} onChange={(e) => setSort(e.target.value as ListOrder)}>
                    {SORTS.map((o) => <option key={o.key} value={o.key}>{o.label}</option>)}
                  </select>
                </label>
              </div>
              <div className={busy ? 'table busy' : 'table'}>
                <div className="t-head">
                  <div>Business</div>
                  <div>Location</div>
                  <div className="num">Asking</div>
                  <div className="num">Cash flow</div>
                  <div className="num">Listing age</div>
                </div>
                {rows.map((r) => (
                  <div className="t-row" key={r.listing_number}>
                    <div className="t-title">
                      <a href={`/listing/${r.listing_number}`}>{displayTitle(r)}</a>
                      {directHref(r.source_url) && !isMarketplaceDomain(r.broker_domain) && (
                      <a className="src" href={directHref(r.source_url)!} data-dlc={dlcListing(r.listing_number, 'seo')} target="_blank" rel="nofollow noopener noreferrer"
                        title="Open the listing on the broker’s website">
                        listing ↗
                      </a>
                      )}
                    </div>
                    <div className="t-loc">{place(r, !!p.showState)}</div>
                    <div className="num">{fmtMoney(r.price)}</div>
                    <div className="num">{fmtMoney(r.cash_flow)}</div>
                    <div className="num t-date">{domCell(r)}</div>
                  </div>
                ))}
              </div>
              <p className="more">
                A business name opens DealLedger’s record of the listing: its history, price changes and
                real age. “listing ↗” opens the listing itself on the broker’s own website. DealLedger never
                stands between you and the seller’s broker.
              </p>
              {csv && (
                <p className="download">
                  <a href={csv}>Download all {fmtNum(total)} listings as CSV</a>
                  {' '}— every column on this page plus source links, first and last seen dates, and
                  how each state and type was assigned. Public domain (CC0): use it, cite it, build on it.
                </p>
              )}
            </section>
          )}

          {/* Below the first results so it doesn't sit between searching and the listings. */}
          {ALERTS_ENABLED && p.alert && shown > 0 && <AlertSignup {...p.alert} path={p.path} />}

          {p.guide &&
            p.guide.sections.map((sec) => (
              <section className="section" key={sec.heading}>
                <div className="section-eyebrow">— BUYER NOTES</div>
                <h2 className="section-title">{sec.heading}</h2>
                <div className="prose">
                  {sec.body.map((para, i) => (
                    <p key={i}>{para}</p>
                  ))}
                </div>
              </section>
            ))}

          {p.guide && p.guide.faqs.length > 0 && (
            <section className="section">
              <div className="section-eyebrow">— QUESTIONS</div>
              <h2 className="section-title">Common questions</h2>
              <div className="prose">
                {p.guide.faqs.map((f) => (
                  <div key={f.q}>
                    <h3>{f.q}</h3>
                    <p>{f.a}</p>
                  </div>
                ))}
              </div>
            </section>
          )}

          {p.groups.filter((g) => g.links.length).map((g) => (
            <section className="section" key={g.title}>
              <div className="section-eyebrow">— BROWSE</div>
              <h2 className="section-title">{g.title}</h2>
              <ul className="links">
                {g.links.map((l) => (
                  <li key={l.href}>
                    <a href={withSort(l.href)}>{l.label}</a>
                    {l.count != null && <span className="count"> {fmtNum(l.count)}</span>}
                  </li>
                ))}
              </ul>
            </section>
          ))}

          <section className="section">
            <div className="section-eyebrow">— HOW THIS PAGE IS BUILT</div>
            <div className="prose">
              <p>
                DealLedger reads the public listings pages of business brokers directly and records when
                each listing first appears and when it comes down. Each listing shows the strongest age
                evidence we have: “Listed” gives the window in which complete crawls of the broker’s site
                saw it appear; “Observed since” is the first day our own crawl saw it; “In DealLedger since”
                is the day our database first recorded it. The last two are minimums. Price ÷ cash flow is the
                asking price divided by the seller’s stated cash flow (SDE), where both are published.
                All data is public domain (CC0). <a href="/methodology.html">Full methodology</a>.
                {p.refreshedNote ? ` ${p.refreshedNote}` : ''}
              </p>
            </div>
          </section>

          <footer className="footer">
            <div className="footer-rule" />
            <div className="footer-text">
              DealLedger · Public record · CC0 · <a href="/businesses-for-sale">All states</a> ·{' '}
              <a href="/brokers">All brokers</a> · <a href="/developers">API</a>
              <br />
              We&rsquo;d rather have a conversation than collect followers. Questions, suggestions, something we got wrong?
              <br />
              Jeff Sosville, Founder · <a href="mailto:info@dealledger.org">info@dealledger.org</a> · Call or text{' '}
              <a href="tel:+13154308845">315-430-8845</a>
            </div>
          </footer>
        </main>
      </div>

      <style jsx>{`
        .page { min-height: 100vh; }
        .masthead { padding: 24px 0 0 0; }
        .masthead-inner {
          max-width: 1100px; margin: 0 auto; padding: 0 32px 18px 32px;
          display: flex; justify-content: space-between; align-items: baseline; gap: 16px;
        }
        .brand { font-weight: 700; font-size: 22px; text-decoration: none; letter-spacing: -0.01em; }
        .masthead-meta { font-family: var(--mono); font-size: 11px; letter-spacing: 0.08em; color: var(--ink-mute); text-decoration: none; }
        .masthead-links { display: flex; gap: 18px; flex-wrap: wrap; justify-content: flex-end; }
        .masthead-alerts { color: var(--accent); }
        .masthead-rule { max-width: 1100px; margin: 0 auto; border-top: 1px solid var(--rule); }
        .content { max-width: 1100px; margin: 0 auto; padding: 40px 32px 96px 32px; }
        .crumbs { font-family: var(--mono); font-size: 12px; color: var(--ink-mute); margin-bottom: 28px; }
        .crumbs a { color: var(--ink-mute); }
        .eyebrow { font-family: var(--mono); font-size: 12px; letter-spacing: 0.1em; color: var(--accent); margin-bottom: 14px; }
        .headline { font-weight: 500; font-size: 44px; line-height: 1.1; letter-spacing: -0.015em; margin: 0 0 14px 0; }
        .intro { font-size: 17px; color: var(--ink-soft); margin: 0 0 32px 0; max-width: 72ch; }
        .asof { font-family: var(--mono); font-size: 13px; color: var(--ink-mute); white-space: nowrap; }
        .stats { display: grid; grid-template-columns: repeat(4, 1fr); border: 1px solid var(--rule); background: var(--bg-card); }
        .stat { padding: 18px 20px; border-right: 1px solid var(--rule); }
        .stat:last-child { border-right: none; }
        .stat-label { font-family: var(--mono); font-size: 10px; letter-spacing: 0.1em; text-transform: uppercase; color: var(--ink-mute); }
        .stat-value { font-family: var(--mono); font-size: 28px; margin: 6px 0 2px 0; }
        .stat-sub { font-size: 12px; color: var(--ink-mute); }
        .section { margin-top: 56px; }
        .section-eyebrow { font-family: var(--mono); font-size: 11px; letter-spacing: 0.14em; color: var(--accent); margin-bottom: 8px; }
        .section-title { font-weight: 500; font-size: 24px; line-height: 1.2; letter-spacing: -0.01em; margin: 0 0 16px 0; }
        .table { border: 1px solid var(--rule); background: var(--bg-card); font-size: 14px; transition: opacity .15s; }
        .table.busy { opacity: .5; }
        .finder { display: grid; grid-template-columns: minmax(0, 1.4fr) minmax(0, 1fr) auto; gap: 10px; align-items: end; margin: 0 0 28px 0; max-width: 760px; }
        .fld { display: flex; flex-direction: column; gap: 4px; min-width: 0; }
        .fld span { font-family: var(--mono); font-size: 10px; letter-spacing: 0.1em; text-transform: uppercase; color: var(--ink-mute); }
        .finder select, .sortby select {
          font-family: var(--mono); font-size: 13px; padding: 10px 12px; border: 1px solid var(--ink); border-radius: 0;
          background: #fff; color: var(--ink); width: 100%; min-width: 0;
        }
        .finder button {
          font-family: var(--mono); font-size: 12px; font-weight: 600; letter-spacing: 0.05em; text-transform: uppercase;
          padding: 11px 20px; background: var(--ink); color: var(--bg); border: 1px solid var(--ink); border-radius: 0; cursor: pointer; white-space: nowrap;
        }
        .list-head { display: flex; justify-content: space-between; align-items: baseline; gap: 12px; flex-wrap: wrap; }
        .sortby { display: flex; align-items: center; gap: 8px; font-family: var(--mono); font-size: 12px; color: var(--ink-mute); margin-bottom: 16px; }
        .sortby select { width: auto; padding: 7px 10px; font-size: 12px; border-color: var(--rule); }
        .t-head, .t-row {
          display: grid; grid-template-columns: 1fr 170px 90px 90px 140px;
          gap: 14px; padding: 10px 18px; border-bottom: 1px solid var(--rule); align-items: baseline;
        }
        .t-row:last-child { border-bottom: none; }
        .t-head { font-family: var(--mono); font-size: 10px; letter-spacing: 0.08em; text-transform: uppercase; color: var(--ink-mute); }
        .t-title a { color: var(--ink); text-decoration: none; font-weight: 500; }
        .t-title a:hover { color: var(--accent); text-decoration: underline; }
        .t-title .src { font-family: var(--mono); font-size: 11px; color: var(--link); margin-left: 8px; white-space: nowrap; }
        .t-loc { font-size: 13px; color: var(--ink-soft); }
        .num { font-family: var(--mono); text-align: right; }
        .t-date { font-size: 12px; color: var(--ink-soft); }
        .more { font-size: 13px; color: var(--ink-mute); margin: 12px 0 0 0; }
        .download { font-size: 14px; color: var(--ink-soft); margin: 10px 0 0 0; }
        .download a { font-family: var(--mono); font-weight: 500; }
        .links { list-style: none; padding: 0; margin: 0; columns: 3; column-gap: 32px; font-size: 15px; }
        .links li { break-inside: avoid; padding: 4px 0; }
        .count { font-family: var(--mono); font-size: 12px; color: var(--ink-mute); }
        .prose p { margin: 0; color: var(--ink-soft); max-width: 75ch; font-size: 14px; }
        .prose p + p { margin-top: 10px; }
        .prose h3 { margin: 18px 0 4px 0; font-size: 15px; font-weight: 600; color: var(--ink); }
        .prose div:first-child h3 { margin-top: 0; }
        .footer { margin-top: 80px; }
        .footer-rule { border-top: 1px solid var(--rule); margin-bottom: 20px; }
        .footer-text { font-family: var(--mono); font-size: 11px; color: var(--ink-mute); }
        @media (max-width: 900px) {
          .stats { grid-template-columns: repeat(2, 1fr); }
          .stat:nth-child(2) { border-right: none; }
          .stat:nth-child(-n + 2) { border-bottom: 1px solid var(--rule); }
          .t-head, .t-row { grid-template-columns: 1fr 76px 90px; padding: 10px 14px; }
          .t-head > :nth-child(2), .t-row > :nth-child(2), .t-head > :nth-child(4), .t-row > :nth-child(4) { display: none; }
          .links { columns: 2; }
        }
        @media (max-width: 720px) {
          .finder { grid-template-columns: 1fr; }
          .finder select, .sortby select { font-size: 16px; }
          .headline { font-size: 30px; }
          .content { padding: 28px 16px 64px 16px; }
          .masthead-inner { padding: 0 16px 18px 16px; }
          .links { columns: 1; }
        }
      `}</style>
    </>
  );
}

export { STATES };
