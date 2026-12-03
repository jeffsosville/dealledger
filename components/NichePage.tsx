// components/NichePage.tsx — a specific business type (lib/niches.ts), nationwide or in one state.
import SeoPage from './SeoPage';
import { STATES, askingRange, fmtMoney, fmtMultiple, fmtNum, stateSlug, statePath } from '../lib/seo';
import { nichePath, type NichePageProps } from '../lib/niches';
import { NICHE_GUIDES } from '../lib/nicheGuides';
import { fillGuide } from '../lib/typeGuides';

/** Niche state pages whose title and description lead with listing count and price range. */
const LISTING_COUNT_SNIPPET_NICHES = new Set(['fedex-routes']);

const comboNichePath =(code: string, slug: string) => `/businesses-for-sale/${stateSlug(code)}/${slug}`;

export default function NichePage(p: NichePageProps) {
  const s = p.stats;
  const where = p.state ? ` in ${STATES[p.state]}` : '';
  const path = p.state ? comboNichePath(p.state, p.slug) : nichePath(p.slug);
  const n = s.listings;
  const guide = p.state ? undefined : NICHE_GUIDES[p.slug];
  const multiple = s.median_multiple != null ? `, a median of ${fmtMultiple(s.median_multiple)} cash flow` : '';
  const full = !p.thin;
  const fill = (tpl: string) => fillGuide(tpl, { n: fmtNum(n), b: fmtNum(s.brokers), p: fmtMoney(s.median_price) });
  // FedEx route state pages (SEO pass 2026-12-03): lead the snippet with the live listing
  // count and asking-price range. No aggregate listing-age or market figures.
  const ctrSnippet = full && !!p.state && LISTING_COUNT_SNIPPET_NICHES.has(p.slug);
  const range = ctrSnippet ? askingRange(p.rows, n) : null;
  const title = ctrSnippet
    ? `${p.label} for Sale${where}: ${fmtNum(n)} Listings${range ? `, ${range}` : ''}`
    : guide && full ? fill(guide.title)
      : `${p.label} for Sale${where}${n ? ` (${fmtNum(n)})` : ''} — DealLedger`;
  const description = ctrSnippet
    ? `${fmtNum(n)} ${p.noun} for sale${where} from ${fmtNum(s.brokers)} broker websites${range ? `, asking ${range}` : ''}. Each listing links straight to the broker who has it. Updated daily.`
    : guide?.description && full ? fill(guide.description) : full
      ? `${fmtNum(n)} ${p.noun} for sale${where}, listed by ${fmtNum(s.brokers)} brokers. Median asking ${fmtMoney(s.median_price)}${multiple}. Evidence-based listing age and a direct link to each broker.`
      : `${p.label} for sale${where}, tracked from broker websites by DealLedger.`;
  return (
    <SeoPage
      path={path}
      noindex={p.thin}
      noCsv
      alert={{ state: p.state, vertical: p.slug, label: `${p.label}${where}` }}
      title={title}
      h1={guide?.h1 || `${p.label} for Sale${where}`}
      guide={guide}
      eyebrow={`${p.state || 'NATIONWIDE'} · ${p.label.toUpperCase()}`}
      description={description}
      intro={full
        ? `${fmtNum(n)} ${p.noun} are for sale${where} on ${fmtNum(s.brokers)} broker websites that DealLedger reads directly, with ${fmtNum(s.new_30d)} newly observed in the last 30 days. Median asking price is ${fmtMoney(s.median_price)}${multiple}. Every listing below links to the broker who has it.`
        : n === 0
          ? `DealLedger isn't tracking any ${p.noun} for sale${where} right now. We check broker websites daily; see related businesses below.`
          : `DealLedger is tracking ${fmtNum(n)} of these for sale${where} right now. Every listing below links to the broker who has it.`}
      stats={full ? s : null}
      rows={p.rows}
      finder={{ state: p.state }}
      showState={!p.state}
      crumbs={[
        { href: '/', label: 'DealLedger' },
        { href: '/businesses-for-sale', label: 'Businesses for sale' },
        ...(p.state ? [{ href: statePath(p.state), label: STATES[p.state] }] : []),
        { href: path, label: p.label },
      ]}
      groups={[
        {
          title: p.state ? `${p.label} in other states` : `${p.label} by state`,
          links: [
            ...(p.state && p.nationalCount >= 10 ? [{ href: nichePath(p.slug), label: `All ${p.label.toLowerCase()} nationwide`, count: p.nationalCount }] : []),
            ...p.states.map((o) => ({ href: comboNichePath(o.code, p.slug), label: STATES[o.code], count: o.count })),
          ],
        },
        {
          title: `Related businesses${where}`,
          links: p.related.map((r) => ({ href: p.state ? comboNichePath(p.state, r.slug) : nichePath(r.slug), label: r.label, count: r.count })),
        },
      ]}
    />
  );
}
