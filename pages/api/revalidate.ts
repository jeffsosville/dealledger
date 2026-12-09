// pages/api/revalidate.ts
//
// On-demand ISR refresh (2026-12-09). The browse pages (state, type, state+type)
// and listing pages are cached for 24h (`revalidate: 86400`), and the data under
// them refreshes once a day (~15:50 UTC). Without this, a correction could take up
// to ~48h to reach the public: on Dec 9 the fixed cbiteam links were in the
// database and the views but the Arkansas page still served the dead ones.
//
// Called by .github/workflows/revalidate_pages.yml after the daily refresh, or by hand:
//   curl -X POST https://dealledger.org/api/revalidate \
//     -H "x-revalidate-secret: $REVALIDATE_SECRET" -H 'content-type: application/json' \
//     -d '{"scope":"browse"}'              # every state / type / state+type page
//     -d '{"listings":[924933949]}'        # specific listing pages
//     -d '{"paths":["/businesses-for-sale/arkansas"]}'
//
// Read-only with respect to data: it only asks Next.js to rebuild cached pages.
import type { NextApiRequest, NextApiResponse } from 'next';
import {
  allStats, comboPath, hasComboPage, hasStatePage, hasTypePage, statePath, typePath,
} from '../../lib/seo';

export const config = { maxDuration: 300 };

const MAX_PATHS = 2000;
const CONCURRENCY = 8;

async function browsePaths(): Promise<string[]> {
  const all = await allStats();
  const out = new Set<string>(['/businesses-for-sale']); // / and /price-changes render per request
  for (const s of all) {
    if (hasStatePage(s)) out.add(statePath(s.page_state as string));
    if (hasTypePage(s)) out.add(typePath(s.page_vertical as string));
    if (hasComboPage(s)) out.add(comboPath(s.page_state as string, s.page_vertical as string));
  }
  return [...out];
}

export default async function handler(req: NextApiRequest, res: NextApiResponse) {
  if (req.method !== 'POST') return res.status(405).json({ error: 'POST only' });
  const secret = process.env.REVALIDATE_SECRET;
  if (!secret || req.headers['x-revalidate-secret'] !== secret) {
    return res.status(401).json({ error: 'unauthorized' });
  }

  const body = (typeof req.body === 'string' ? JSON.parse(req.body || '{}') : req.body) || {};
  const paths = new Set<string>();
  if (body.scope === 'browse') (await browsePaths()).forEach((p) => paths.add(p));
  if (Array.isArray(body.listings)) {
    for (const n of body.listings) if (/^\d+$/.test(String(n))) paths.add(`/listing/${n}`);
  }
  if (Array.isArray(body.paths)) {
    for (const p of body.paths) if (typeof p === 'string' && p.startsWith('/') && !p.startsWith('//')) paths.add(p);
  }
  if (paths.size === 0) return res.status(400).json({ error: 'nothing to revalidate' });
  if (paths.size > MAX_PATHS) return res.status(400).json({ error: `too many paths (${paths.size} > ${MAX_PATHS})` });

  const list = [...paths];
  const failed: { path: string; error: string }[] = [];
  let ok = 0;
  for (let i = 0; i < list.length; i += CONCURRENCY) {
    await Promise.all(list.slice(i, i + CONCURRENCY).map(async (p) => {
      try { await res.revalidate(p); ok += 1; }
      catch (e) { failed.push({ path: p, error: (e as Error).message.slice(0, 200) }); }
    }));
  }
  return res.status(failed.length ? 207 : 200).json({ requested: list.length, ok, failed });
}
// redeploy 2026-12-09
