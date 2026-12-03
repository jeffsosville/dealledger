// /businesses-for-sale/{state}/{type} — one business type in one state.
import type { GetStaticPaths, GetStaticProps, InferGetStaticPropsType } from 'next';
import SeoPage from '../../../components/SeoPage';
import NichePage from '../../../components/NichePage';
import { nichePageProps, type NichePageProps } from '../../../lib/niches';
import {
  Row, Stats, STATES, TYPES, allStats, askingRange, comboPath, fmtMoney, fmtMultiple, fmtNum, hasComboPage,
  hasStatePage, hasTypePage, listingsFor, stateFromSlug, statePath, typeFromSlug, typePath,
} from '../../../lib/seo';
import { stateNote } from '../../../lib/stateNotes';

type ComboProps = {
  kind: 'type'; code: string; vertical: string; stats: Stats | null; thin: boolean; rows: Row[]; hasState: boolean; hasType: boolean;
  sameTypeElsewhere: { code: string; count: number }[]; otherTypesHere: { vertical: string; count: number }[];
};

type Props = ComboProps | ({ kind: 'niche' } & NichePageProps);

/** State × type pages whose title and description lead with listing count and price range. */
const LISTING_COUNT_SNIPPET_TYPES = new Set(['laundromat']);

export const getStaticPaths: GetStaticPaths = async () => ({ paths: [], fallback: 'blocking' });

export const getStaticProps: GetStaticProps<Props> = async ({ params }) => {
  const code = stateFromSlug(String(params?.state || ''));
  const slug = String(params?.type || '');
  const vertical = typeFromSlug(slug);
  if (!code) return { notFound: true, revalidate: 3600 };
  if (!vertical) {
    const niche = await nichePageProps(slug, code);
    // Unknown second segment under a real state (a city such as /california/los-angeles,
    // or a type slug an AI answer made up): send it to the state page, not a 404.
    if (!niche) return { redirect: { destination: `/businesses-for-sale/${String(params?.state)}`, permanent: false } };
    return { props: { kind: 'niche', ...niche }, revalidate: 60 * 60 * 24 };
  }
  const all = await allStats();
  const found = all.find((s) => s.scope === 'vertical_state' && s.page_state === code && s.page_vertical === vertical);
  // Below COMBO_MIN we still render (people land here from links and AI answers),
  // but as a thin noindex page without the stats block. Sitemap keeps using hasComboPage.
  const thin = !found || !hasComboPage(found);
  const stats = thin ? null : found!;
  const rows = await listingsFor({ state: code, vertical });
  const sameTypeElsewhere = all
    .filter((s) => hasComboPage(s) && s.page_vertical === vertical && s.page_state !== code)
    .sort((a, b) => b.listings - a.listings)
    .map((s) => ({ code: s.page_state as string, count: s.listings }));
  const otherTypesHere = all
    .filter((s) => hasComboPage(s) && s.page_state === code && s.page_vertical !== vertical)
    .sort((a, b) => b.listings - a.listings)
    .map((s) => ({ vertical: s.page_vertical as string, count: s.listings }));
  return {
    props: {
      kind: 'type', code, vertical, stats, thin, rows, sameTypeElsewhere, otherTypesHere,
      hasState: all.some((s) => hasStatePage(s) && s.page_state === code),
      hasType: all.some((s) => hasTypePage(s) && s.page_vertical === vertical),
    },
    revalidate: 60 * 60 * 24,
  };
};

export default function ComboOrNichePage(p: InferGetStaticPropsType<typeof getStaticProps>) {
  return p.kind === 'niche' ? <NichePage {...p} /> : <ComboPage {...p} />;
}

function ComboPage(p: ComboProps) {
  const name = STATES[p.code];
  const t = TYPES[p.vertical];
  const path = comboPath(p.code, p.vertical);
  const s = p.stats;
  const n = s ? s.listings : p.rows.length;
  const multiple = s && s.median_multiple != null ? `, a median of ${fmtMultiple(s.median_multiple)} cash flow` : '';
  const thinIntro = n === 0
    ? `DealLedger isn't tracking any ${t.noun} for sale in ${name} right now. We check broker websites daily; see nearby states and related business types below.`
    : `DealLedger is tracking ${n === 1 ? 'one' : fmtNum(n)} ${n === 1 ? t.noun.replace(/s$/, '') : t.noun} for sale in ${name} right now. Every listing below links to the broker who has it.`;
  const note = stateNote(p.vertical, p.code);
  // Laundromat state pages (SEO pass 2026-12-03): lead the snippet with the live listing
  // count and asking-price range. No aggregate listing-age or market figures.
  const ctrSnippet = s && LISTING_COUNT_SNIPPET_TYPES.has(p.vertical);
  const range = ctrSnippet ? askingRange(p.rows, s!.listings) : null;
  const title = ctrSnippet
    ? `${t.label} for Sale in ${name}: ${fmtNum(n)} Listings${range ? `, ${range}` : ''}`
    : `${t.label} for Sale in ${name}${n ? ` (${fmtNum(n)})` : ''} — DealLedger`;
  const description = !s
    ? `${t.label} for sale in ${name}, tracked from broker websites by DealLedger.`
    : ctrSnippet
      ? `${fmtNum(s.listings)} ${t.noun} for sale in ${name} from ${fmtNum(s.brokers)} broker websites${range ? `, asking ${range}` : ''}. Each listing links straight to the broker who has it. Updated daily.`
      : `${fmtNum(s.listings)} ${t.noun} for sale in ${name}, listed by ${fmtNum(s.brokers)} brokers. Median asking ${fmtMoney(s.median_price)}${multiple}. Evidence-based listing age and a direct link to each broker.`;
  return (
    <SeoPage
      path={path}
      noindex={p.thin}
      alert={{ state: p.code, vertical: p.vertical, label: `${t.label} in ${name}` }}
      title={title}
      h1={`${t.label} for Sale in ${name}`}
      eyebrow={`${p.code} · ${t.label.toUpperCase()}`}
      description={description}
      intro={(s
        ? `${fmtNum(s.listings)} ${t.noun} are for sale in ${name} across ${fmtNum(s.brokers)} broker websites, with ${fmtNum(s.new_30d)} newly observed in the last 30 days. Median asking price is ${fmtMoney(s.median_price)}${multiple}. Every listing below links to the broker who has it.`
        : thinIntro) + (note ? ` ${note}` : '')}
      stats={s}
      rows={p.rows}
      finder={{ state: p.code, vertical: p.vertical }}
      query={{ state: p.code, vertical: p.vertical }}
      crumbs={[
        { href: '/', label: 'DealLedger' },
        { href: '/businesses-for-sale', label: 'Businesses for sale' },
        ...(p.hasState ? [{ href: statePath(p.code), label: name }] : []),
        { href: path, label: t.label },
      ]}
      groups={[
        { title: `Other businesses for sale in ${name}`, links: p.otherTypesHere.map((o) => ({ href: comboPath(p.code, o.vertical), label: TYPES[o.vertical].label, count: o.count })) },
        {
          title: `${t.label} in other states`,
          links: [
            ...(p.hasType ? [{ href: typePath(p.vertical), label: `All ${t.label.toLowerCase()} nationwide` }] : []),
            ...p.sameTypeElsewhere.map((o) => ({ href: comboPath(o.code, p.vertical), label: STATES[o.code], count: o.count })),
          ],
        },
      ]}
    />
  );
}
