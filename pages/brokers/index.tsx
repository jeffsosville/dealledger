// pages/brokers/index.tsx
//
// DealLedger broker registry — /brokers
// One row per broker website whose published listings DealLedger has
// observed directly. Data: `broker_directory` materialized view
// (sql/2026-10-08_broker_registry.sql), refreshed nightly after the bridge.

import type { GetServerSideProps, InferGetServerSidePropsType } from 'next';
import Head from 'next/head';
import { getSupabase } from '../../lib/supabase';
import {
  REGISTRY_COLUMNS,
  REGISTRY_VIEW,
  MARKETPLACE_DOMAINS,
  isMarketplaceDomain,
  OBSERVATION_START_LABEL,
  RegistryRow,
  cleanStates,
  displayLocation,
  displayName,
  fmtDate,
  fmtNum,
  fmtPrice,
} from '../../lib/brokerRegistry';

const fmtDelta = (n: number | null) =>
  n == null ? '—' : n === 0 ? '0' : `${n > 0 ? '+' : '−'}${fmtNum(Math.abs(n))}`;
const deltaClass = (n: number | null) =>
  n == null || n === 0 ? '' : n > 0 ? 'delta-up' : 'delta-down';

type SortKey = 'lum' | 'active_count' | 'new_count' | 'growth' | 'last_observed' | 'firm_name';

const SORTS: Record<SortKey, { label: string; ascending: boolean }> = {
  lum: { label: 'Asking value', ascending: false },
  active_count: { label: 'Active listings', ascending: false },
  new_count: { label: 'Newly observed listings', ascending: false },
  growth: { label: 'Growth', ascending: false },
  last_observed: { label: 'Most recently seen', ascending: false },
  firm_name: { label: 'Alphabetical', ascending: true },
};

const STATES = (
  'AL AK AZ AR CA CO CT DE DC FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV ' +
  'NH NJ NM NY NC ND OH OK OR PA PR RI SC SD TN TX UT VT VA WA WV WI WY'
).split(' ');

// Momentum (public.broker_momentum): net change and growth from the broker's own
// count (or a full-site specialized crawl), never from our row counts, so our
// cleanups and scraper fixes don't read as broker growth. null = not comparable.
type Momentum = { new_count: number | null; net: number | null; growth: number | null };
type Firm = RegistryRow & { lum: number; lum_priced: number } & Momentum;

type PageProps = {
  firms: Firm[];
  totalFirms: number;
  totals: { firms: number; activeFirms: number; activeListings: number; refreshedAt: string | null };
  totalLum: number;
  allLum: number;
  windowDays: number;
  sort: SortKey;
  stateFilter: string | null;
  search: string | null;
  showInactive: boolean;
};

export const getServerSideProps: GetServerSideProps<PageProps> = async ({ query, res }) => {
  const sb = getSupabase();

  const sort = (Object.keys(SORTS) as SortKey[]).includes(query.sort as SortKey)
    ? (query.sort as SortKey)
    : 'lum';
  const stateRaw = typeof query.state === 'string' ? query.state.toUpperCase() : '';
  const stateFilter = STATES.includes(stateRaw) ? stateRaw : null;
  const search =
    typeof query.q === 'string' && query.q.trim().length > 0
      ? query.q.trim().replace(/[%,()]/g, ' ').slice(0, 80)
      : null;
  // By default the registry lists firms with listings we can see today.
  // ?all=1 includes firms whose listings we have observed before but not now.
  const showInactive = query.all === '1';

  // Every firm on one page: fetch all matching rows (PostgREST caps a request
  // at 1000 rows, so page through), join LUM, and sort here.
  const rows: RegistryRow[] = [];
  for (let from = 0; ; from += 1000) {
    let q = sb.from(REGISTRY_VIEW).select(REGISTRY_COLUMNS);
    q = q.not('domain', 'in', `(${MARKETPLACE_DOMAINS.join(',')})`);
    for (const m of MARKETPLACE_DOMAINS) q = q.not('domain', 'ilike', `%.${m}`);
    if (!showInactive) q = q.gt('active_count', 0);
    if (stateFilter) q = q.or(`hq_state.eq.${stateFilter},states_listed.ilike.%${stateFilter}%`);
    if (search) q = q.or(`firm_name.ilike.%${search}%,domain.ilike.%${search}%`);
    const { data, error } = await q.order('slug').range(from, from + 999);
    if (error) { console.error('[brokers] query error', error.message); break; }
    rows.push(...((data || []) as unknown as RegistryRow[]));
    if (!data || data.length < 1000) break;
  }

  const lumByDomain = new Map<string, { lum: number; lum_priced: number }>();
  for (let from = 0; ; from += 1000) {
    const { data, error } = await sb
      .from('broker_lum')
      .select('domain, lum, lum_priced')
      .order('domain')
      .range(from, from + 999);
    if (error) { console.error('[brokers] lum query error', error.message); break; }
    for (const r of (data || []) as { domain: string; lum: number | string; lum_priced: number }[]) {
      lumByDomain.set(r.domain, { lum: Number(r.lum) || 0, lum_priced: r.lum_priced || 0 });
    }
    if (!data || data.length < 1000) break;
  }

  // Momentum window: 30 days once enough firms have a count from 30 days back
  // (broker counts were first saved Nov 16 2026), otherwise 14 days.
  type MomRow = { domain: string; net_14d: number | null; growth_14d: number | string | null;
    net_30d: number | null; growth_30d: number | string | null; new_14d: number | null; new_30d: number | null };
  const mom: MomRow[] = [];
  for (let from = 0; ; from += 1000) {
    const { data, error } = await sb
      .from('broker_momentum')
      .select('domain, net_14d, growth_14d, net_30d, growth_30d, new_14d, new_30d')
      .order('domain')
      .range(from, from + 999);
    if (error) { console.error('[brokers] momentum query error', error.message); break; }
    mom.push(...((data || []) as MomRow[]));
    if (!data || data.length < 1000) break;
  }
  const windowDays = mom.filter((m) => m.net_30d != null).length >= 30 ? 30 : 14;
  const momByDomain = new Map<string, Momentum>();
  for (const m of mom) {
    const g = windowDays === 30 ? m.growth_30d : m.growth_14d;
    momByDomain.set(m.domain, {
      new_count: windowDays === 30 ? m.new_30d : m.new_14d,
      net: windowDays === 30 ? m.net_30d : m.net_14d,
      growth: g == null ? null : Number(g),
    });
  }

  const firms: Firm[] = rows.map((r) => ({
    ...r,
    lum: lumByDomain.get(r.domain)?.lum ?? 0,
    lum_priced: lumByDomain.get(r.domain)?.lum_priced ?? 0,
    new_count: momByDomain.get(r.domain)?.new_count ?? null,
    net: momByDomain.get(r.domain)?.net ?? null,
    growth: momByDomain.get(r.domain)?.growth ?? null,
  }));
  const val = (f: Firm): number | string =>
    sort === 'firm_name'
      ? displayName(f.firm_name, f.domain).toLowerCase()
      : sort === 'last_observed'
      ? f.last_observed || ''
      : sort === 'new_count' || sort === 'growth'
      ? (f[sort] ?? -Infinity) // firms without a comparable figure sort last
      : (f[sort] as number) || 0;
  firms.sort((a, b) => {
    const va = val(a), vb = val(b);
    if (va === vb) return a.slug < b.slug ? -1 : 1;
    const cmp = va < vb ? -1 : 1;
    return SORTS[sort].ascending ? cmp : -cmp;
  });
  const totalLum = firms.reduce((s, f) => s + f.lum, 0);

  // Headline totals: always for the whole registry, independent of filters.
  // PostgREST returns at most 1000 rows per request, so page through.
  const totalRows: { domain: string; active_count: number; refreshed_at: string | null }[] = [];
  for (let from = 0; ; from += 1000) {
    const { data, error: e } = await sb
      .from(REGISTRY_VIEW)
      .select('domain, active_count, refreshed_at')
      .order('domain')
      .range(from, from + 999);
    if (e) { console.error('[brokers] totals query error', e.message); break; }
    totalRows.push(...((data || []) as typeof totalRows));
    if (!data || data.length < 1000) break;
  }
  const all = totalRows.filter(
    (r) => !isMarketplaceDomain(r.domain)
  );
  // Headline asking value: every registry firm with active listings (the
  // unfiltered default view), from the same broker_lum figures as the column,
  // so it matches the "N firms · $X" line when no filter is applied.
  const allLum = all
    .filter((r) => r.active_count > 0)
    .reduce((s, r) => s + (lumByDomain.get(r.domain)?.lum ?? 0), 0);
  const totals = {
    firms: all.length,
    activeFirms: all.filter((r) => r.active_count > 0).length,
    activeListings: all.reduce((s, r) => s + (r.active_count || 0), 0),
    refreshedAt: all[0]?.refreshed_at ?? null,
  };
  // Headline figures come only from public_stats, so /brokers, the homepage and
  // the dataset all show the same numbers. The registry sums are a fallback.
  const { data: ps } = await sb
    .from('public_stats')
    .select('listings_on_site, broker_sites_on_site, as_of')
    .limit(1)
    .maybeSingle();
  const stats = ps as { listings_on_site?: number; broker_sites_on_site?: number; as_of?: string } | null;
  if (stats?.broker_sites_on_site != null) totals.activeFirms = stats.broker_sites_on_site;
  if (stats?.listings_on_site != null) totals.activeListings = stats.listings_on_site;
  if (stats?.as_of) totals.refreshedAt = stats.as_of;

  res.setHeader('Cache-Control', 'public, s-maxage=3600, stale-while-revalidate=86400');

  return {
    props: {
      firms,
      totalFirms: firms.length,
      totals,
      totalLum,
      allLum,
      windowDays,
      sort,
      stateFilter,
      search,
      showInactive,
    },
  };
};

export default function BrokersIndex({
  firms,
  totalFirms,
  totals,
  totalLum,
  allLum,
  windowDays,
  sort,
  stateFilter,
  search,
  showInactive,
}: InferGetServerSidePropsType<typeof getServerSideProps>) {
  const today = new Date().toLocaleDateString('en-US', {
    month: 'long',
    day: 'numeric',
    year: 'numeric',
  });

  const buildHref = (overrides: Record<string, string | number | null>) => {
    const params = new URLSearchParams();
    const merged: Record<string, string | number | null> = {
      sort,
      state: stateFilter,
      q: search,
      all: showInactive ? '1' : null,
      ...overrides,
    };
    Object.entries(merged).forEach(([k, v]) => {
      if (v == null || v === '') return;
      if (k === 'sort' && v === 'lum') return;
      params.set(k, String(v));
    });
    const qs = params.toString();
    return `/brokers${qs ? '?' + qs : ''}`;
  };

  const filtered = Boolean(stateFilter || search);
  const metaDescription = `Public registry of ${fmtNum(totals.activeFirms)} U.S. business brokerage firms with ${fmtNum(
    totals.activeListings
  )} listings currently observed on their own websites. Free, open data (CC0).`;

  return (
    <>
      <Head>
        <title>U.S. Business Broker Registry — DealLedger</title>
        <meta name="description" content={metaDescription} />
        <link rel="canonical" href="https://dealledger.org/brokers" />
        {(filtered || showInactive || sort !== 'lum') && (
          <meta name="robots" content="noindex, follow" />
        )}
        <meta property="og:type" content="website" />
        <meta property="og:title" content="U.S. Business Broker Registry — DealLedger" />
        <meta property="og:description" content={metaDescription} />
        <meta property="og:url" content="https://dealledger.org/brokers" />
        <meta property="og:site_name" content="DealLedger" />
        <meta name="twitter:card" content="summary" />
        <link rel="preconnect" href="https://fonts.googleapis.com" />
        <link rel="preconnect" href="https://fonts.gstatic.com" crossOrigin="" />
        <link
          rel="stylesheet"
          href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:wght@400;500;600&display=swap"
        />
      </Head>

      <style jsx global>{`
        :root {
          --bg: #fafaf9;
          --bg-card: #f5f5f4;
          --ink: #1c1917;
          --ink-soft: #57534e;
          --ink-mute: #78716c;
          --rule: #d4d4d4;
          --accent: #c2410c;
          --link: #0c4a6e;
          /* Named --serif for historical reasons; the site is IBM Plex Sans. */
          --serif: 'IBM Plex Sans', -apple-system, system-ui, sans-serif;
          --mono: 'IBM Plex Mono', ui-monospace, monospace;
        }
        * { box-sizing: border-box; }
        body {
          margin: 0;
          background: var(--bg);
          color: var(--ink);
          font-family: var(--serif);
          font-size: 16px;
          line-height: 1.55;
          -webkit-font-smoothing: antialiased;
        }
        a {
          color: var(--link);
          text-decoration: underline;
          text-underline-offset: 2px;
        }
        a:hover { color: var(--accent); }
      `}</style>

      <div className="page">
        <header className="masthead">
          <div className="masthead-inner">
            <a href="/" className="brand">DealLedger</a>
            <div className="masthead-meta">PUBLIC RECORD · {today.toUpperCase()}</div>
          </div>
          <div className="masthead-rule" />
        </header>

        <main className="content">
          <div className="eyebrow">— BROKER REGISTRY</div>
          <h1 className="headline">U.S. Business Broker Registry</h1>
          <p className="subtitle">Observed directly on brokerage websites.</p>
          <div className="stat-strip">
            <div className="stat">
              <div className="stat-value">{fmtNum(totals.activeFirms)}</div>
              <div className="stat-label">Brokerage firms</div>
            </div>
            <div className="stat">
              <div className="stat-value">{fmtNum(totals.activeListings)}</div>
              <div className="stat-label">Active listings</div>
            </div>
            <div className="stat">
              <div className="stat-value">{fmtPrice(allLum)}</div>
              <div className="stat-label">Combined asking value</div>
            </div>
            <div className="stat">
              <div className="stat-value">{totals.refreshedAt ? fmtDate(totals.refreshedAt) : '—'}</div>
              <div className="stat-label">Last updated</div>
            </div>
          </div>
          <p className="coverage-note">
            This is our coverage, not the whole market. It lists brokerage firms whose
            sites we currently read; many firms are not yet indexed.{' '}
            <a href="mailto:info@dealledger.org?subject=Add%20my%20brokerage">Add your firm →</a>
          </p>

          <form className="filters" method="GET" action="/brokers">
            {sort !== 'lum' && <input type="hidden" name="sort" value={sort} />}
            {showInactive && <input type="hidden" name="all" value="1" />}
            <div className="filter-group">
              <label className="filter-label" htmlFor="q">Search</label>
              <input
                id="q"
                type="text"
                name="q"
                defaultValue={search || ''}
                placeholder="Firm name or website…"
                className="filter-input"
              />
            </div>
            <div className="filter-group">
              <label className="filter-label" htmlFor="state">State</label>
              <select id="state" name="state" defaultValue={stateFilter || ''} className="filter-select">
                <option value="">All states</option>
                {STATES.map((s) => (
                  <option key={s} value={s}>{s}</option>
                ))}
              </select>
            </div>
            <button type="submit" className="filter-btn">Apply</button>
            {(filtered || showInactive) && (
              <a href="/brokers" className="filter-clear">Clear</a>
            )}
          </form>

          <div className="sort-tabs">
            <span className="sort-tabs-label">Sort by:</span>
            {(Object.keys(SORTS) as SortKey[]).map((k) => (
              <a
                key={k}
                href={buildHref({ sort: k })}
                className={`sort-tab ${sort === k ? 'sort-tab-active' : ''}`}
              >
                {SORTS[k].label}
              </a>
            ))}
          </div>

          <p className="result-meta">
            {fmtNum(totalFirms)} {totalFirms === 1 ? 'firm' : 'firms'}
            {stateFilter ? ` based in or listing in ${stateFilter}` : ''}
            {search ? ` matching “${search}”` : ''}
            {showInactive ? ', including firms with no listings observed today' : ''}
            {' '}· {fmtPrice(totalLum)} combined asking value.{' '}
            <a href={buildHref({ all: showInactive ? null : '1' })}>
              {showInactive ? 'Show only firms with active listings' : 'Include firms with no active listings'}
            </a>
          </p>

          <div className="table-wrap">
            <div className="table-head">
              <div className="cell cell-rank">#</div>
              <div className="cell cell-firm">Firm</div>
              <div className="cell cell-loc">Based in</div>
              <div className="cell cell-num">Asking value</div>
              <div className="cell cell-num">Active</div>
              <div className="cell cell-num">Newly observed {windowDays}d</div>
              <div className="cell cell-num">Net {windowDays}d</div>
              <div className="cell cell-num">Growth</div>
              <div className="cell cell-num">Last seen</div>
            </div>
            {firms.map((f, i) => {
              const rank = i + 1;
              const states = cleanStates(f.states_listed);
              return (
                <a key={f.slug} className="table-row" href={`/broker/${f.slug}`}>
                  <div className="cell cell-rank">{rank}</div>
                  <div className="cell cell-firm">
                    <div className="firm-name">{displayName(f.firm_name, f.domain)}</div>
                    <div className="firm-domain">
                      {f.domain}
                      {states.length > 1 ? ` · listings in ${states.length} states` : ''}
                    </div>
                  </div>
                  <div className="cell cell-loc">{displayLocation(f)}</div>
                  <div
                    className="cell cell-num cell-lum"
                    title={`${fmtNum(f.lum_priced)} of ${fmtNum(f.active_count)} active listings counted`}
                  >
                    {fmtPrice(f.lum)}
                  </div>
                  <div className="cell cell-num">{fmtNum(f.active_count)}</div>
                  <div className="cell cell-num">{f.new_count == null ? '—' : fmtNum(f.new_count)}</div>
                  <div className={`cell cell-num ${deltaClass(f.net)}`}>{fmtDelta(f.net)}</div>
                  <div className={`cell cell-num ${deltaClass(f.growth)}`}>
                    {f.growth == null ? '—' : `${f.growth > 0 ? '+' : ''}${f.growth.toFixed(1)}%`}
                  </div>
                  <div className="cell cell-num cell-date">{fmtDate(f.last_observed)}</div>
                </a>
              );
            })}
            {firms.length === 0 && (
              <div className="empty-state">No firms match these filters.</div>
            )}
          </div>

          <section className="methodology">
            <div className="section-eyebrow">— METHODOLOGY</div>
            <h2 className="section-title">What we observe</h2>
            <div className="prose">
              <p>
                Each row is a business brokerage website. DealLedger reads the listings each
                broker publishes on its own site, records when each listing first and last
                appears, and keeps that history. We collect public pages only, never anything
                behind a login.
              </p>
              <p>
                <strong>Active</strong> is the number of listings visible on the broker’s site in
                our latest collection.{' '}
                <strong>Newly observed</strong> counts listings we first saw in the last {windowDays} days,
                for firms we were already reading at the start of that period.{' '}
                <strong>Net</strong> and <strong>Growth</strong> compare the firm’s own listing
                count today with {windowDays} days ago: the number the broker’s site states, or for
                national networks every listing we read on the site. A dash means we don’t have a
                comparable count from both dates yet. Lifetime history is on each firm’s page.{' '}<strong>Asking value</strong> is the total asking price of a
                firm’s active listings, as published on its own site. Listings without a disclosed
                price add nothing, and we leave out prices that fail our checks (a price equal to
                the stated revenue, or one figure repeated across a site). It measures what a firm
                is offering, not what anything is worth or will sell for. Hover a figure to see how
                many listings it counts. Broker-direct collection began on {OBSERVATION_START_LABEL}.
              </p>
              <p>
                Firms that operate as national networks are shown once, under the network’s
                website, not under any single office. Rankings are observational, not editorial.
              </p>
              <p>
                See something wrong about your firm? Email{' '}
                <a href="mailto:info@dealledger.org">info@dealledger.org</a> and we’ll fix it.
                Full methodology: <a href="/methodology.html">dealledger.org/methodology</a>.
              </p>
            </div>
          </section>

          <footer className="footer">
            <div className="footer-rule" />
            <div className="footer-text">
              DealLedger · Public record · CC0 · <a href="/developers">API</a>
              <br />
              An open registry of U.S. business brokers and the listings they publish.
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
          max-width: 1100px;
          margin: 0 auto;
          padding: 0 32px 18px 32px;
          display: flex;
          justify-content: space-between;
          align-items: baseline;
        }
        .brand {
          font-family: var(--serif);
          font-weight: 700;
          font-size: 22px;
          text-decoration: none;
          letter-spacing: -0.01em;
        }
        .masthead-meta {
          font-family: var(--mono);
          font-size: 11px;
          letter-spacing: 0.08em;
          color: var(--ink-mute);
        }
        .masthead-rule {
          max-width: 1100px;
          margin: 0 auto;
          border-top: 1px solid var(--rule);
        }

        .content {
          max-width: 1100px;
          margin: 0 auto;
          padding: 56px 32px 96px 32px;
        }

        .eyebrow {
          font-family: var(--mono);
          font-size: 12px;
          letter-spacing: 0.1em;
          color: var(--accent);
          margin-bottom: 14px;
        }
        .stat-strip {
          display: grid;
          grid-template-columns: repeat(4, minmax(0, 1fr));
          gap: 24px;
          margin: 24px 0 20px 0;
          padding: 22px 0;
          border-top: 1px solid var(--rule);
          border-bottom: 1px solid var(--rule);
        }
        .stat-value { font-size: 34px; font-weight: 600; letter-spacing: -0.01em; line-height: 1.1; color: var(--ink); }
        .stat-label {
          margin-top: 6px;
          font-family: var(--mono);
          font-size: 12px;
          letter-spacing: 0.08em;
          text-transform: uppercase;
          color: var(--ink-mute);
        }
        @media (max-width: 720px) {
          .stat-strip { grid-template-columns: repeat(2, minmax(0, 1fr)); }
          .stat-value { font-size: 26px; }
        }
        .headline {
          font-family: var(--serif);
          font-weight: 500;
          font-size: 44px;
          line-height: 1.1;
          letter-spacing: -0.015em;
          margin: 0 0 14px 0;
        }
        .subtitle {
          font-size: 17px;
          color: var(--ink-soft);
          margin: 0 0 8px 0;
        }

        .filters {
          display: flex;
          gap: 16px;
          align-items: flex-end;
          margin-bottom: 24px;
          flex-wrap: wrap;
        }
        .filter-group { display: flex; flex-direction: column; gap: 6px; }
        .filter-label {
          font-family: var(--mono);
          font-size: 10px;
          letter-spacing: 0.1em;
          text-transform: uppercase;
          color: var(--ink-mute);
        }
        .filter-input, .filter-select {
          font-family: var(--serif);
          font-size: 14px;
          padding: 8px 12px;
          background: var(--bg);
          border: 1px solid var(--rule);
          color: var(--ink);
          min-width: 180px;
        }
        .filter-input:focus, .filter-select:focus {
          outline: 1px solid var(--accent);
          outline-offset: -1px;
        }
        .filter-btn {
          font-family: var(--mono);
          font-size: 11px;
          letter-spacing: 0.1em;
          text-transform: uppercase;
          padding: 9px 16px;
          background: var(--ink);
          color: var(--bg);
          border: 1px solid var(--ink);
          cursor: pointer;
        }
        .filter-btn:hover { background: var(--accent); border-color: var(--accent); }
        .filter-clear {
          font-family: var(--mono);
          font-size: 11px;
          letter-spacing: 0.08em;
          text-transform: uppercase;
          color: var(--ink-mute);
          align-self: center;
          padding-bottom: 4px;
        }

        .sort-tabs {
          display: flex;
          gap: 0;
          align-items: center;
          flex-wrap: wrap;
          margin-bottom: 24px;
          padding-bottom: 16px;
          border-bottom: 1px solid var(--rule);
        }
        .sort-tabs-label {
          font-family: var(--mono);
          font-size: 11px;
          letter-spacing: 0.1em;
          text-transform: uppercase;
          color: var(--ink-mute);
          margin-right: 16px;
        }
        .sort-tab {
          font-family: var(--mono);
          font-size: 12px;
          letter-spacing: 0.04em;
          text-decoration: none;
          color: var(--ink-soft);
          padding: 8px 14px;
          margin-right: 4px;
          border: 1px solid transparent;
        }
        .sort-tab:hover { color: var(--accent); }
        .sort-tab-active {
          color: var(--ink);
          background: var(--bg-card);
          border-color: var(--rule);
        }

        .table-wrap {
          background: var(--bg-card);
          border: 1px solid var(--rule);
          font-size: 14px;
        }
        .table-head, .table-row {
          display: grid;
          grid-template-columns: 44px 1fr 130px 100px 70px 64px 64px 72px 100px;
          gap: 16px;
          padding: 12px 20px;
          border-bottom: 1px solid var(--rule);
          align-items: center;
        }
        .table-row:last-child { border-bottom: none; }
        .table-row {
          text-decoration: none;
          color: var(--ink);
          transition: background 0.1s;
        }
        .table-row:hover { background: rgba(183, 54, 26, 0.04); }
        .table-head {
          font-family: var(--mono);
          font-size: 10px;
          letter-spacing: 0.08em;
          text-transform: uppercase;
          color: var(--ink-mute);
        }
        .cell-rank {
          font-family: var(--mono);
          color: var(--ink-mute);
          font-size: 12px;
        }
        .firm-name {
          line-height: 1.3;
          font-weight: 500;
        }
        .firm-domain {
          font-family: var(--mono);
          font-size: 11px;
          color: var(--ink-mute);
          margin-top: 2px;
          overflow-wrap: anywhere;
        }
        .delta-up { color: #15803d; }
        .delta-down { color: #b91c1c; }
        .cell-date { font-size: 12px; color: var(--ink-soft); }
        .cell-lum { font-weight: 600; }
        .coverage-note {
          font-size: 14px;
          color: var(--ink-mute);
          margin: 0 0 36px 0;
          max-width: 70ch;
        }
        .result-meta {
          font-size: 13px;
          color: var(--ink-mute);
          margin: 0 0 12px 0;
        }
        .cell-loc {
          font-size: 13px;
          color: var(--ink-soft);
        }
        .cell-num {
          font-family: var(--mono);
          text-align: right;
        }

        .empty-state {
          padding: 48px 20px;
          text-align: center;
          color: var(--ink-mute);
          font-style: italic;
        }

        .pagination {
          display: flex;
          justify-content: space-between;
          align-items: center;
          margin-top: 32px;
          padding: 16px 0;
        }
        .page-link {
          font-family: var(--mono);
          font-size: 12px;
          letter-spacing: 0.04em;
          text-decoration: none;
          color: var(--ink);
          padding: 8px 14px;
          border: 1px solid var(--rule);
        }
        .page-link:hover { color: var(--accent); border-color: var(--accent); }
        .page-meta {
          font-family: var(--mono);
          font-size: 12px;
          color: var(--ink-mute);
        }

        .methodology { margin-top: 64px; }
        .section-eyebrow {
          font-family: var(--mono);
          font-size: 11px;
          letter-spacing: 0.14em;
          color: var(--accent);
          margin-bottom: 8px;
        }
        .section-title {
          font-family: var(--serif);
          font-weight: 500;
          font-size: 26px;
          line-height: 1.2;
          letter-spacing: -0.01em;
          margin: 0 0 20px 0;
        }
        .prose p {
          margin: 0 0 14px 0;
          color: var(--ink-soft);
          max-width: 64ch;
        }
        .prose p:last-child { margin-bottom: 0; }
        .prose strong {
          color: var(--ink);
          font-weight: 600;
        }

        .footer { margin-top: 80px; }
        .footer-rule { border-top: 1px solid var(--rule); margin-bottom: 20px; }
        .footer-text {
          font-family: var(--mono);
          font-size: 11px;
          letter-spacing: 0.04em;
          color: var(--ink-mute);
          line-height: 1.7;
        }

        @media (max-width: 900px) {
          .table-head, .table-row {
            grid-template-columns: 30px 1fr 80px 60px 60px;
            gap: 10px;
            padding: 10px 14px;
          }
          .cell-loc, .table-head .cell-loc,
          .cell:nth-child(6), .cell:nth-child(7), .cell:nth-child(9),
          .table-head .cell:nth-child(6), .table-head .cell:nth-child(7), .table-head .cell:nth-child(9) {
            display: none;
          }
        }
        @media (max-width: 720px) {
          .headline { font-size: 32px; }
          .content { padding: 40px 22px 64px 22px; }
          .filter-input, .filter-select { min-width: 140px; }
        }
      `}</style>
    </>
  );
}
