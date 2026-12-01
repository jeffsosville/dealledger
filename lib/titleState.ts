// Does a listing's title name a place in a different state than the one on file?
// Used to hide the market comparison (and flag the API record) when the two disagree,
// e.g. "Bars Philadelphia" filed under Indiana. Only full state names and large cities
// whose name is unambiguous; anything else returns false (no conflict claimed).
import { STATES } from './seo';

const CITY_STATE: Record<string, string> = {
  'philadelphia': 'PA', 'pittsburgh': 'PA', 'chicago': 'IL', 'houston': 'TX', 'san antonio': 'TX',
  'dallas': 'TX', 'austin': 'TX', 'fort worth': 'TX', 'el paso': 'TX', 'phoenix': 'AZ', 'tucson': 'AZ',
  'scottsdale': 'AZ', 'san diego': 'CA', 'los angeles': 'CA', 'san francisco': 'CA', 'san jose': 'CA',
  'sacramento': 'CA', 'oakland': 'CA', 'jacksonville': 'FL', 'miami': 'FL', 'tampa': 'FL', 'orlando': 'FL',
  'fort lauderdale': 'FL', 'boca raton': 'FL', 'indianapolis': 'IN', 'charlotte': 'NC', 'raleigh': 'NC',
  'seattle': 'WA', 'spokane': 'WA', 'denver': 'CO', 'colorado springs': 'CO', 'boston': 'MA',
  'nashville': 'TN', 'memphis': 'TN', 'knoxville': 'TN', 'detroit': 'MI', 'grand rapids': 'MI',
  'las vegas': 'NV', 'reno': 'NV', 'baltimore': 'MD', 'milwaukee': 'WI', 'albuquerque': 'NM',
  'atlanta': 'GA', 'minneapolis': 'MN', 'new orleans': 'LA', 'baton rouge': 'LA', 'cincinnati': 'OH',
  'cleveland': 'OH', 'st. louis': 'MO', 'st louis': 'MO', 'kansas city': 'MO', 'salt lake city': 'UT',
  'boise': 'ID', 'omaha': 'NE', 'oklahoma city': 'OK', 'tulsa': 'OK', 'louisville': 'KY',
  'honolulu': 'HI', 'anchorage': 'AK', 'brooklyn': 'NY', 'bronx': 'NY', 'new york city': 'NY',
  'buffalo': 'NY', 'rochester ny': 'NY', 'providence': 'RI', 'hartford': 'CT', 'newark': 'NJ',
  'birmingham': 'AL', 'little rock': 'AR', 'des moines': 'IA', 'wichita': 'KS', 'charleston sc': 'SC',
};

const esc = (s: string) => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

export function titleStates(title: string | null | undefined): string[] {
  if (!title) return [];
  const t = ` ${title.toLowerCase().replace(/[^a-z.\s]/g, ' ').replace(/\s+/g, ' ')} `;
  const found = new Set<string>();
  for (const [code, name] of Object.entries(STATES)) {
    if (new RegExp(` ${esc(String(name).toLowerCase())} `).test(t)) found.add(code);
  }
  // "Washington" alone is usually DC or a street/county name; don't count it.
  if (found.has('WA') && !/ washington state /.test(t)) found.delete('WA');
  for (const [city, code] of Object.entries(CITY_STATE)) {
    if (new RegExp(` ${esc(city)} `).test(t)) found.add(code);
  }
  return [...found];
}

/** True when the title names a state/city and none of them matches the state on file. */
export function titleStateConflict(title: string | null | undefined, state: string | null | undefined): boolean {
  if (!state) return false;
  const named = titleStates(title);
  return named.length > 0 && !named.includes(state);
}
