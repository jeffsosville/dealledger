// lib/viewBeacon.ts — listing page-view beacon.
// Sends one view after the page has been visible for 3 s, and one "engaged"
// ping on the first real scroll / pointer / key event. Server dedupes per
// listing × IP × day, so repeat sends are harmless.
import { useEffect } from 'react';

const send = (n: number, e: 0 | 1) => {
  const body = JSON.stringify({ n, e });
  try {
    if (navigator.sendBeacon) navigator.sendBeacon('/api/view', new Blob([body], { type: 'application/json' }));
    else fetch('/api/view', { method: 'POST', body, headers: { 'content-type': 'application/json' }, keepalive: true });
  } catch { /* ignore */ }
};

export function useListingView(listingNumber: number | null | undefined) {
  useEffect(() => {
    if (!listingNumber) return;
    if (navigator.webdriver) return; // automated browsers self-identify
    let viewed = false;
    let engaged = false;
    let timer: ReturnType<typeof setTimeout> | null = null;

    const arm = () => {
      if (viewed || document.visibilityState !== 'visible') return;
      timer = setTimeout(() => { viewed = true; send(listingNumber, 0); }, 3000);
    };
    const onVis = () => {
      if (document.visibilityState === 'visible') arm();
      else if (timer) { clearTimeout(timer); timer = null; }
    };
    const onInput = (ev: Event) => {
      if (engaged || !ev.isTrusted) return;
      engaged = true;
      send(listingNumber, 1);
      detach();
    };
    const events = ['scroll', 'pointerdown', 'keydown', 'wheel', 'touchstart'] as const;
    const detach = () => events.forEach((t) => window.removeEventListener(t, onInput, true));

    arm();
    document.addEventListener('visibilitychange', onVis);
    events.forEach((t) => window.addEventListener(t, onInput, { capture: true, passive: true }));
    return () => {
      if (timer) clearTimeout(timer);
      document.removeEventListener('visibilitychange', onVis);
      detach();
    };
  }, [listingNumber]);
}
