// pages/go/[n].tsx — tracked click-out to a listing on the broker's site.
import type { GetServerSideProps } from 'next';
import { getSupabase, redirectTo, requestMeta } from '../../lib/clickout';

// /go/0 is a honeypot: the only link to it is hidden from people (see TRAP_HREF in lib/clickout).
// Anything that requests it is automation; its IP stops counting as human for the day.

export const getServerSideProps: GetServerSideProps = async (ctx) => {
  const raw = typeof ctx.params?.n === 'string' ? ctx.params.n : '';
  if (!/^\d{1,15}$/.test(raw)) return { notFound: true };

  ctx.res.setHeader('Cache-Control', 'no-store');
  ctx.res.setHeader('X-Robots-Tag', 'noindex, nofollow');

  const { source, referrer, ua, human, ip } = requestMeta(ctx);
  if (raw === '0') {
    try { await getSupabase().rpc('dl_trap', { p_ua: ua, p_ip: ip, p_referrer: referrer }); } catch { /* ignore */ }
    return { notFound: true };
  }
  try {
    const { data } = await getSupabase().rpc('dl_click', {
      p_listing_number: Number(raw),
      p_source: source,
      p_referrer: referrer,
      p_ua: ua,
      p_human: human,
      p_ip: ip,
    });
    return redirectTo(typeof data === 'string' ? data : null, `/listing/${raw}`);
  } catch {
    return redirectTo(null, `/listing/${raw}`);
  }
};

export default function Go() {
  return null;
}
