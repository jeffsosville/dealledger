// lib/supabaseServer.ts — server-only Supabase client for click logging.
// Uses the service-role key when present (Vercel env, never NEXT_PUBLIC_*), so
// the click RPCs can be closed to the public anon role. Falls back to the anon
// client until that key is set. NEVER import this from a component.
import { createClient } from '@supabase/supabase-js';
import { getSupabase } from './supabase';

export function getServerSupabase() {
  const url = process.env.NEXT_PUBLIC_SUPABASE_URL;
  const key = process.env.SUPABASE_SERVICE_ROLE_KEY;
  if (typeof window !== 'undefined') throw new Error('server only');
  if (url && key) return createClient(url, key, { auth: { persistSession: false } });
  return getSupabase();
}
