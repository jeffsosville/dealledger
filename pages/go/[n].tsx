// pages/go/[n].tsx — LEGACY. Dec 2 2026: no longer redirects to the broker.
// Old /go links (crawler queues) are logged as 'go_legacy' (never human) and
// shown a local 410 page linking to our listing page. No redirect. Rollback: git revert this commit.
import type { GetServerSideProps } from 'next';
import { requestMeta } from '../../lib/clickout';
import { getServerSupabase } from '../../lib/supabaseServer';

// /go/0 is a honeypot: the only link to it is hidden from people (see TRAP_HREF in lib/clickout).
// Anything that requests it is automation; its IP stops counting as human for the day.

export const getServerSideProps: GetServerSideProps = async (ctx) => {
  const raw = typeof ctx.params?.n === 'string' ? ctx.params.n : '';
  if (!/^\d{1,15}$/.test(raw)) return { notFound: true };

  ctx.res.setHeader('Cache-Control', 'no-store');
  ctx.res.setHeader('X-Robots-Tag', 'noindex, nofollow');

  const { source, referrer, ua, human, ip } = requestMeta(ctx);
  if (raw === '0') {
    try { await getServerSupabase().rpc('dl_trap', { p_ua: ua, p_ip: ip, p_referrer: referrer }); } catch { /* ignore */ }
    return { notFound: true };
  }
  try {
    await getServerSupabase().rpc('dl_click', {
      p_listing_number: Number(raw),
      p_source: 'go_legacy',
      p_referrer: referrer,
      p_ua: ua,
      p_human: false,
      p_ip: ip,
    });
  } catch { /* logging only */ }
  void source; void human;
  ctx.res.statusCode = 410;
  return { props: { href: `/listing/${raw}` } };
};

// Local response only: no redirect of any kind.
export default function Go({ href }: { href: string }) {
  return (
    <main style={{ fontFamily: 'system-ui, sans-serif', padding: 32 }}>
      <meta name="robots" content="noindex, nofollow" />
      <p>This link is retired. <a href={href}>See the listing on DealLedger</a>.</p>
    </main>
  );
}
