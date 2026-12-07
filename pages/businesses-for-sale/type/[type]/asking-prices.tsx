// /businesses-for-sale/type/{slug}/asking-prices — seller-question page (six industries only).
// Sibling of the existing type page; reads mv_seller_page_stats / mv_seller_page_listings.
// Any other slug redirects to its type page. See claude/staging/2026-12-06/seo-seller-pages-spec.md.
import type { GetStaticPaths, GetStaticProps, InferGetStaticPropsType } from 'next';
import SellerPage, { type SellerProps } from '../../../../components/SellerPage';
import { STATES, allStats, comboPath, fmtMoney, fmtMultiple, fmtNum, hasComboPage, typeFromSlug, typePath, TYPES } from '../../../../lib/seo';
import {
  SELLER_MIN_PCT, SELLER_PAGES, sellerChanges, sellerPageFromSlug, sellerSample, sellerStats,
} from '../../../../lib/sellerPages';
import { TYPE_GUIDES } from '../../../../lib/typeGuides';

export const getStaticPaths: GetStaticPaths = async () => ({
  paths: SELLER_PAGES.map((p) => ({ params: { type: p.slug } })),
  fallback: 'blocking',
});

export const getStaticProps: GetStaticProps<SellerProps> = async ({ params }) => {
  const slug = String(params?.type || '');
  const def = sellerPageFromSlug(slug);
  if (!def) {
    const v = typeFromSlug(slug);
    return { redirect: { destination: v ? typePath(v) : '/businesses-for-sale', permanent: false } };
  }
  const stats = await sellerStats(def.vertical);
  // No stats row (view empty): fall back to the type page rather than publish an empty page.
  if (!stats || !stats.listings) return { redirect: { destination: typePath(def.vertical), permanent: false } };
  const [sample, changes, all] = await Promise.all([sellerSample(def.vertical), sellerChanges(def.vertical), allStats()]);

  const stateLinks: Record<string, string> = {};
  for (const x of stats.states || []) {
    const s = all.find((a) => hasComboPage(a) && a.page_vertical === def.vertical && a.page_state === x.state);
    if (s && STATES[x.state]) stateLinks[x.state] = comboPath(x.state, def.vertical);
  }

  const n = fmtNum(stats.listings);
  const title = def.title.replace('{n}', n);
  const range = stats.n_price >= SELLER_MIN_PCT ? `, with the middle half asking ${fmtMoney(stats.price_p25)} to ${fmtMoney(stats.price_p75)}` : '';
  const mult = stats.mult_p50 != null ? ` Median asking ÷ cash flow ${fmtMultiple(stats.mult_p50)} (n = ${fmtNum(stats.n_mult)}).` : '';
  const t = TYPES[def.vertical];
  const description = `Asking prices for ${n} ${t.noun} listed on ${fmtNum(stats.brokers)} broker websites: median ${fmtMoney(stats.price_p50)} (n = ${fmtNum(stats.n_price)})${range}.${mult} Asking prices, not valuations. Updated daily.`;

  const multTxt = stats.mult_p50 != null
    ? `The median asking price is ${fmtMultiple(stats.mult_p50)} the broker-reported cash flow (n = ${fmtNum(stats.n_mult)} listings with both a price and cash flow)${stats.n_mult >= SELLER_MIN_PCT ? `, and the middle half ask between ${fmtMultiple(stats.mult_p25)} and ${fmtMultiple(stats.mult_p75)}` : ''}.`
    : `Too few listings show both an asking price and cash flow to give a median multiple.`;
  const guide = TYPE_GUIDES[def.vertical];
  const faqs: SellerProps['faqs'] = [
    { q: def.question,
      a: `DealLedger does not value businesses; it reports what ${def.multipleNoun} are listed for. Across ${n} current listings, the median asking price is ${fmtMoney(stats.price_p50)} (n = ${fmtNum(stats.n_price)} with a price)${range}. ${multTxt} These are asking prices from broker websites, not completed-sale prices, and some listings include the real estate.` },
    { q: `What multiple do ${def.multipleNoun} list at?`,
      a: `${multTxt} Cash flow is as each broker reports it (usually seller’s discretionary earnings; some brokers report EBITDA or don’t say), so the multiple is an asking multiple, not a measure of what a buyer paid.` },
    ...(guide && guide.sections[0]
      ? [{ q: `What raises or lowers the asking price of a ${def.singular}?`, a: guide.sections[0].body.slice(0, 2).join(' ') }]
      : []),
    { q: `Do I need a broker to sell a ${def.singular}?`,
      a: `No rule requires one. Some owners sell directly; many list with a broker, who typically handles marketing, buyer screening and negotiation, usually for a fee paid at closing. The listings on this page come from brokers’ own websites. DealLedger is not a broker and does not take referral fees.` },
  ];

  return {
    props: { def, stats, sample, changes, title, description, faqs, typeHref: typePath(def.vertical), stateLinks },
    revalidate: 60 * 60 * 6,
  };
};

export default function SellerAskingPrices(p: InferGetStaticPropsType<typeof getStaticProps>) {
  return <SellerPage {...p} />;
}
