// pages/go/b/[slug].tsx — LEGACY. Dec 2 2026: no longer redirects to the broker.
// Logged as 'go_legacy' (never human); local 410 page, no redirect.
import type { GetServerSideProps } from 'next';
import { requestMeta } from '../../../lib/clickout';
import { getServerSupabase } from '../../../lib/supabaseServer';

export const getServerSideProps: GetServerSideProps = async (ctx) => {
  const slug = typeof ctx.params?.slug === 'string' ? ctx.params.slug.toLowerCase() : '';
  if (!/^[a-z0-9-]{1,120}$/.test(slug)) return { notFound: true };

  ctx.res.setHeader('Cache-Control', 'no-store');
  ctx.res.setHeader('X-Robots-Tag', 'noindex, nofollow');

  const kind = ctx.query.to === 'listings' ? 'listings' : 'home';
  const { source, referrer, ua, human, ip } = requestMeta(ctx);
  try {
    await getServerSupabase().rpc('dl_click_broker', {
      p_slug: slug,
      p_kind: kind,
      p_source: 'go_legacy',
      p_referrer: referrer,
      p_ua: ua,
      p_human: false,
      p_ip: ip,
    });
  } catch { /* logging only */ }
  void source; void human;
  ctx.res.statusCode = 410;
  return { props: { href: `/broker/${slug}` } };
};

// Local response only: no redirect of any kind.
export default function GoBroker({ href }: { href: string }) {
  return (
    <main style={{ fontFamily: 'system-ui, sans-serif', padding: 32 }}>
      <meta name="robots" content="noindex, nofollow" />
      <p>This link is retired. <a href={href}>See the broker on DealLedger</a>.</p>
    </main>
  );
}
