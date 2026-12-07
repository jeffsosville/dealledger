// components/SellerPage.tsx — /businesses-for-sale/type/{slug}/asking-prices
//
// Asking-price page for sellers who search "what is a laundromat worth". Our voice
// reports ASKING prices only: no valuation claim, no "sold", no calculator, no CTA.
// Every statistic shows its n; blocks hide below the thresholds in lib/sellerPages.ts.
import Head from 'next/head';
import { directHref, dlcBroker, dlcListing } from '../lib/clickout';
import { isMarketplaceDomain } from '../lib/brokerRegistry';
import { TYPES, displayTitle, fmtAsOf, fmtMoney, fmtMultiple, fmtNum, pageUrl, STATES } from '../lib/seo';
import {
  SELLER_MIN_BAND, SELLER_MIN_BASIS, SELLER_MIN_CHANGES, SELLER_MIN_PCT, SELLER_MIN_STATE,
  SELLER_BROKER_OVERRIDES, type SellerChange, type SellerListing, type SellerPageDef, type SellerStats, sellerPath,
} from '../lib/sellerPages';

export type SellerProps = {
  def: SellerPageDef;
  stats: SellerStats;
  sample: SellerListing[];
  changes: SellerChange[];
  title: string;
  description: string;
  faqs: { q: string; a: string }[];
  typeHref: string;                              // the existing for-sale page
  stateLinks: Record<string, string>;            // state code -> existing state x type page (only those that exist)
};

const money = (n: number | null | undefined) => (n == null ? '—' : fmtMoney(n));
const day = (iso: string) => new Date(`${iso}T00:00:00Z`).toLocaleDateString('en-US', { month: 'short', day: 'numeric', timeZone: 'UTC' });

export default function SellerPage({ def, stats: s, sample, changes, title, description, faqs, typeHref, stateLinks }: SellerProps) {
  const path = sellerPath(def.slug);
  const url = pageUrl(path);
  const t = TYPES[def.vertical];
  const asOf = fmtAsOf(s.refreshed_at);
  const showPct = s.n_price >= SELLER_MIN_PCT;
  const showMultPct = s.n_mult >= SELLER_MIN_PCT;
  const bands = (s.bands || []).filter((b) => b.n >= SELLER_MIN_BAND && b.mult_p50 != null);
  const states = (s.states || []).filter((x) => x.n >= SELLER_MIN_STATE && STATES[x.state]);
  const brokers = (s.broker_list || []).filter((b) => !isMarketplaceDomain(b.domain));
  const basis = s.cash_flow_basis || {};
  const basisTotal = (basis.sde || 0) + (basis.ebitda || 0) + (basis.unspecified || 0);
  const showChanges = changes.length >= SELLER_MIN_CHANGES && s.n_price_changes >= SELLER_MIN_CHANGES;

  const ld = [
    { '@context': 'https://schema.org', '@type': 'WebPage', name: title, url, description,
      isPartOf: { '@type': 'WebSite', name: 'DealLedger', url: 'https://dealledger.org' },
      ...(s.refreshed_at ? { dateModified: s.refreshed_at } : {}) },
    { '@context': 'https://schema.org', '@type': 'BreadcrumbList',
      itemListElement: [
        { name: 'DealLedger', href: '/' }, { name: 'Businesses for sale', href: '/businesses-for-sale' },
        { name: t.label, href: typeHref }, { name: 'Asking prices', href: path },
      ].map((c, i) => ({ '@type': 'ListItem', position: i + 1, name: c.name, item: pageUrl(c.href) })) },
    { '@context': 'https://schema.org', '@type': 'FAQPage',
      mainEntity: faqs.map((f) => ({ '@type': 'Question', name: f.q, acceptedAnswer: { '@type': 'Answer', text: f.a } })) },
  ];

  return (
    <>
      <Head>
        <title>{title}</title>
        <meta name="description" content={description} />
        <link rel="canonical" href={url} />
        <meta property="og:type" content="website" />
        <meta property="og:title" content={title} />
        <meta property="og:description" content={description} />
        <meta property="og:url" content={url} />
        <meta property="og:site_name" content="DealLedger" />
        <meta name="twitter:card" content="summary" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <script type="application/ld+json" dangerouslySetInnerHTML={{ __html: JSON.stringify(ld) }} />
        <link rel="preconnect" href="https://fonts.googleapis.com" />
        <link rel="preconnect" href="https://fonts.gstatic.com" crossOrigin="" />
        <link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:wght@400;500;600&display=swap" />
      </Head>

      <style jsx global>{`
        :root {
          --bg: #fafaf9; --bg-card: #f5f5f4; --ink: #1c1917; --ink-soft: #57534e; --ink-mute: #78716c;
          --rule: #d4d4d4; --accent: #c2410c; --link: #0c4a6e;
          --serif: 'IBM Plex Sans', -apple-system, system-ui, sans-serif;
          --mono: 'IBM Plex Mono', ui-monospace, monospace;
        }
        * { box-sizing: border-box; }
        body { margin: 0; background: var(--bg); color: var(--ink); font-family: var(--serif); font-size: 16px; line-height: 1.55; -webkit-font-smoothing: antialiased; }
        a { color: var(--link); text-decoration: underline; text-underline-offset: 2px; }
        a:hover { color: var(--accent); }
      `}</style>

      <div className="page">
        <header className="masthead">
          <div className="masthead-inner">
            <a href="/" className="brand">DealLedger</a>
            <span className="masthead-links">
              <a href="/businesses-for-sale" className="masthead-meta">BROWSE BY STATE &amp; TYPE</a>
            </span>
          </div>
          <div className="masthead-rule" />
        </header>

        <main className="content">
          <nav className="crumbs" aria-label="Breadcrumb">
            <a href="/">DealLedger</a><span className="sep"> / </span>
            <a href="/businesses-for-sale">Businesses for sale</a><span className="sep"> / </span>
            <a href={typeHref}>{t.label}</a><span className="sep"> / </span>
            <span>Asking prices</span>
          </nav>
          <div className="eyebrow">— ASKING PRICES · {t.label.toUpperCase()}</div>
          <h1 className="headline">{def.h1}</h1>
          <p className="intro">
            What sellers and their brokers are asking for {fmtNum(s.listings)} {t.noun} listed today
            on {fmtNum(s.brokers)} broker websites that DealLedger reads directly. These are asking prices,
            not completed-sale prices or valuations.
            {asOf && <span className="asof"> Data as of {asOf}.</span>}
          </p>

          <div className="stats">
            <div className="stat">
              <div className="stat-label">Listings</div>
              <div className="stat-value">{fmtNum(s.listings)}</div>
              <div className="stat-sub">duplicates across broker sites counted once</div>
            </div>
            <div className="stat">
              <div className="stat-label">Median asking</div>
              <div className="stat-value">{money(s.price_p50)}</div>
              <div className="stat-sub">n = {fmtNum(s.n_price)} with a price</div>
            </div>
            <div className="stat">
              <div className="stat-label">Asking ÷ cash flow</div>
              <div className="stat-value">{fmtMultiple(s.mult_p50)}</div>
              <div className="stat-sub">median, n = {fmtNum(s.n_mult)} with price and cash flow</div>
            </div>
            <div className="stat">
              <div className="stat-label">Broker sites</div>
              <div className="stat-value">{fmtNum(s.brokers)}</div>
              <div className="stat-sub">{asOf ? `updated ${asOf}` : 'updated daily'}</div>
            </div>
          </div>

          <p className="note">
            Some listings include the real estate, which raises the asking price.
            {def.bothWays && s.n_real_estate > 0 && (
              <> Median asking all listings {money(s.price_p50)} (n = {fmtNum(s.n_price)}); excluding the {fmtNum(s.n_real_estate)} that
                mention real estate {money(s.price_p50_ex_re)} (n = {fmtNum(s.n_price_ex_re)}). Median asking ÷ cash flow all
                listings {fmtMultiple(s.mult_p50)} (n = {fmtNum(s.n_mult)}); excluding them {fmtMultiple(s.mult_p50_ex_re)} (n = {fmtNum(s.n_mult_ex_re)}).
                The real-estate count is a lower bound: it reads title and description text.</>
            )}
            {!def.bothWays && s.n_real_estate > 0 && <> At least {fmtNum(s.n_real_estate)} of these listings mention it (a lower bound, read from title and description text).</>}
          </p>

          {(showPct || showMultPct) && (
            <section className="section">
              <div className="section-eyebrow">— RANGE</div>
              <h2 className="section-title">Asking-price range</h2>
              <div className="table">
                <div className="r-head"><div>Measure</div><div className="num">25th</div><div className="num">Median</div><div className="num">75th</div><div className="num">n</div></div>
                {showPct && (
                  <div className="r-row"><div>Asking price</div><div className="num">{money(s.price_p25)}</div><div className="num">{money(s.price_p50)}</div><div className="num">{money(s.price_p75)}</div><div className="num">{fmtNum(s.n_price)}</div></div>
                )}
                {showMultPct && (
                  <div className="r-row"><div>Asking ÷ cash flow</div><div className="num">{fmtMultiple(s.mult_p25)}</div><div className="num">{fmtMultiple(s.mult_p50)}</div><div className="num">{fmtMultiple(s.mult_p75)}</div><div className="num">{fmtNum(s.n_mult)}</div></div>
                )}
              </div>
              <p className="more">
                Cash flow is as each broker reports it (usually seller’s discretionary earnings; some brokers report EBITDA or don’t say).
                {basisTotal > 0 && <> Of the {fmtNum(basisTotal)} listings with cash flow that count here: {fmtNum(basis.sde || 0)} say SDE, {fmtNum(basis.ebitda || 0)} say EBITDA, {fmtNum(basis.unspecified || 0)} don’t say.</>}
                {(basis.sde || 0) >= SELLER_MIN_BASIS && basis.sde_mult_p50 != null && <> Median asking ÷ SDE {fmtMultiple(basis.sde_mult_p50)} (n = {fmtNum(basis.sde)}).</>}
                {(basis.ebitda || 0) >= SELLER_MIN_BASIS && basis.ebitda_mult_p50 != null && <> Median asking ÷ EBITDA {fmtMultiple(basis.ebitda_mult_p50)} (n = {fmtNum(basis.ebitda)}).</>}
                {' '}A separate median appears only once a basis reaches n = {SELLER_MIN_BASIS}.
              </p>
            </section>
          )}

          {bands.length > 0 && (
            <section className="section">
              <div className="section-eyebrow">— BY SIZE</div>
              <h2 className="section-title">Median asking ÷ cash flow, by cash-flow band</h2>
              <div className="table">
                <div className="b-head"><div>Cash flow</div><div className="num">Median multiple</div><div className="num">n</div></div>
                {bands.map((b) => (
                  <div className="b-row" key={b.band}><div>{b.band}</div><div className="num">{fmtMultiple(b.mult_p50)}</div><div className="num">{fmtNum(b.n)}</div></div>
                ))}
              </div>
              <p className="more">A band appears only when it holds at least {SELLER_MIN_BAND} listings.</p>
            </section>
          )}

          {states.length > 0 && (
            <section className="section">
              <div className="section-eyebrow">— BY STATE</div>
              <h2 className="section-title">Asking prices by state</h2>
              <div className="table">
                <div className="b-head"><div>State</div><div className="num">Median asking</div><div className="num">n</div></div>
                {states.map((x) => (
                  <div className="b-row" key={x.state}>
                    <div>{stateLinks[x.state] ? <a href={stateLinks[x.state]}>{STATES[x.state]}</a> : STATES[x.state]}</div>
                    <div className="num">{money(x.price_p50)}</div><div className="num">{fmtNum(x.n)}</div>
                  </div>
                ))}
              </div>
              <p className="more">States with at least {SELLER_MIN_STATE} listings. n counts listings in the state, with or without a price.</p>
            </section>
          )}

          {showChanges && (
            <section className="section">
              <div className="section-eyebrow">— PRICE CHANGES</div>
              <h2 className="section-title">Recent verified asking-price changes</h2>
              <div className="table">
                <div className="c-head"><div>Business</div><div className="num">From</div><div className="num">To</div><div className="num">Change</div><div className="num">Seen</div></div>
                {changes.map((c) => (
                  <div className="c-row" key={`${c.listing_number}-${c.date}`}>
                    <div className="t-title"><a href={`/listing/${c.listing_number}`}>{displayTitle({ title: c.title, city: null, state_code: null, price: c.next_price })}</a></div>
                    <div className="num">{money(c.prev_price)}</div><div className="num">{money(c.next_price)}</div>
                    <div className="num">{c.pct_change > 0 ? '+' : ''}{c.pct_change.toFixed(1)}%</div><div className="num t-date">{day(c.date)}</div>
                  </div>
                ))}
              </div>
            </section>
          )}

          {brokers.length > 0 && (
            <section className="section">
              <div className="section-eyebrow">— BROKERS</div>
              <h2 className="section-title">Brokers with {def.singular} listings</h2>
              <div className="table">
                <div className="k-head"><div>Broker site</div><div className="num">Listings</div><div>Links</div></div>
                {brokers.map((b) => (
                  <div className="k-row" key={b.slug}>
                    <div>{SELLER_BROKER_OVERRIDES[b.domain]?.label ?? b.domain}</div>
                    <div className="num">{fmtNum(b.n)}</div>
                    <div>
                      {SELLER_BROKER_OVERRIDES[b.domain]?.brokerPage === false ? null : (<><a href={`/broker/${b.slug}`}>DealLedger page</a>{' · '}</>)}
                      <a href={directHref(`https://${b.domain}`, 'broker')!} data-dlc={dlcBroker(b.slug, 'home', 'seller')} target="_blank" rel="nofollow noopener noreferrer">{b.domain} ↗</a>
                    </div>
                  </div>
                ))}
              </div>
              <p className="more">Ordered by number of listings. Counts are listings that count in the figures above.</p>
            </section>
          )}

          {sample.length > 0 && (
            <section className="section">
              <div className="section-eyebrow">— LISTINGS</div>
              <h2 className="section-title">Ten current listings</h2>
              <div className="table">
                <div className="t-head"><div>Business</div><div>State</div><div className="num">Asking</div><div className="num">Cash flow</div></div>
                {sample.map((r) => (
                  <div className="t-row" key={r.listing_number}>
                    <div className="t-title">
                      <a href={`/listing/${r.listing_number}`}>{displayTitle({ title: r.title, city: null, state_code: r.state_code, price: r.price })}</a>
                      {directHref(r.source_url) && !isMarketplaceDomain(r.broker_domain) && (
                        <a className="src" href={directHref(r.source_url)!} data-dlc={dlcListing(r.listing_number, 'seller')} target="_blank" rel="nofollow noopener noreferrer"
                          title="Open the listing on the broker’s own website">listing ↗</a>
                      )}
                    </div>
                    <div className="t-loc">{r.state_code || '—'}</div>
                    <div className="num">{money(r.price)}</div>
                    <div className="num">{money(r.cash_flow)}</div>
                  </div>
                ))}
              </div>
              <p className="more"><a href={typeHref}>See all {t.noun} for sale</a>, with listing age and a direct link to each broker.</p>
            </section>
          )}

          <section className="section">
            <div className="section-eyebrow">— QUESTIONS</div>
            <h2 className="section-title">Common questions from sellers</h2>
            <div className="prose">
              {faqs.map((f) => (<div key={f.q}><h3>{f.q}</h3><p>{f.a}</p></div>))}
            </div>
          </section>

          <section className="section">
            <div className="section-eyebrow">— HOW THIS PAGE IS BUILT</div>
            <div className="prose">
              <p>
                Asking prices are what sellers and their brokers are asking today. They are not completed sale prices or formal valuations.
                Cash flow is reported by each broker, usually as seller’s discretionary earnings. Businesses listed on more than one broker
                site are counted once. Figures update daily from broker websites DealLedger reads directly.
                {s.n_stats_excluded > 0 && <> {fmtNum(s.n_stats_excluded)} listings from {s.stats_excluded_brokers || 'one broker'} are shown on DealLedger but not counted in these figures because that broker’s list rarely changes.</>}
                {' '}All data is public domain (CC0). <a href="/methodology.html">Full methodology</a>.
              </p>
            </div>
          </section>

          <footer className="footer">
            <div className="footer-rule" />
            <div className="footer-text">
              DealLedger · Public record · CC0 · <a href="/businesses-for-sale">All states</a> · <a href="/brokers">All brokers</a> · <a href="/developers">API</a>
              <br />
              Jeff Sosville, Founder · <a href="mailto:info@dealledger.org">info@dealledger.org</a>
            </div>
          </footer>
        </main>
      </div>

      <style jsx>{`
        .page { min-height: 100vh; }
        .masthead { padding: 24px 0 0 0; }
        .masthead-inner { max-width: 1100px; margin: 0 auto; padding: 0 32px 18px 32px; display: flex; justify-content: space-between; align-items: baseline; gap: 16px; }
        .brand { font-weight: 700; font-size: 22px; text-decoration: none; letter-spacing: -0.01em; }
        .masthead-meta { font-family: var(--mono); font-size: 11px; letter-spacing: 0.08em; color: var(--ink-mute); text-decoration: none; }
        .masthead-links { display: flex; gap: 18px; flex-wrap: wrap; justify-content: flex-end; }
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
        .note { font-size: 14px; color: var(--ink-soft); margin: 16px 0 0 0; max-width: 85ch; }
        .section { margin-top: 56px; }
        .section-eyebrow { font-family: var(--mono); font-size: 11px; letter-spacing: 0.14em; color: var(--accent); margin-bottom: 8px; }
        .section-title { font-weight: 500; font-size: 24px; line-height: 1.2; letter-spacing: -0.01em; margin: 0 0 16px 0; }
        .table { border: 1px solid var(--rule); background: var(--bg-card); font-size: 14px; }
        .t-head, .t-row, .r-head, .r-row, .b-head, .b-row, .c-head, .c-row, .k-head, .k-row { display: grid; gap: 14px; padding: 10px 18px; border-bottom: 1px solid var(--rule); align-items: baseline; }
        .t-head, .t-row { grid-template-columns: 1fr 60px 100px 100px; }
        .r-head, .r-row { grid-template-columns: 1fr 100px 100px 100px 70px; }
        .b-head, .b-row { grid-template-columns: 1fr 140px 70px; }
        .c-head, .c-row { grid-template-columns: 1fr 90px 90px 80px 70px; }
        .k-head, .k-row { grid-template-columns: 1fr 80px 1.4fr; }
        .t-row:last-child, .r-row:last-child, .b-row:last-child, .c-row:last-child, .k-row:last-child { border-bottom: none; }
        .t-head, .r-head, .b-head, .c-head, .k-head { font-family: var(--mono); font-size: 10px; letter-spacing: 0.08em; text-transform: uppercase; color: var(--ink-mute); }
        .t-title a { color: var(--ink); text-decoration: none; font-weight: 500; }
        .t-title a:hover { color: var(--accent); text-decoration: underline; }
        .t-title .src { font-family: var(--mono); font-size: 11px; color: var(--link); margin-left: 8px; white-space: nowrap; font-weight: 400; }
        .t-loc { font-size: 13px; color: var(--ink-soft); }
        .num { font-family: var(--mono); text-align: right; }
        .t-date { font-size: 12px; color: var(--ink-soft); }
        .more { font-size: 13px; color: var(--ink-mute); margin: 12px 0 0 0; max-width: 85ch; }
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
          .t-head, .t-row { grid-template-columns: 1fr 90px 90px; }
          .t-head > :nth-child(2), .t-row > :nth-child(2) { display: none; }
          .r-head, .r-row { grid-template-columns: 1fr 70px 70px 70px 50px; padding: 10px 12px; }
          .c-head, .c-row { grid-template-columns: 1fr 70px 70px 60px; }
          .c-head > :nth-child(5), .c-row > :nth-child(5) { display: none; }
          .k-head, .k-row { grid-template-columns: 1fr 60px; }
          .k-head > :nth-child(3), .k-row > :nth-child(3) { grid-column: 1 / -1; }
        }
        @media (max-width: 720px) {
          .headline { font-size: 30px; }
          .content { padding: 28px 16px 64px 16px; }
          .masthead-inner { padding: 0 16px 18px 16px; }
        }
      `}</style>
    </>
  );
}
