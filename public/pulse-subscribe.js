// Renders the Pulse subscribe form into every <div data-pulse-subscribe>.
(function () {
  var css = '.pulse-sub{border-top:1px solid #d4d4d4;margin-top:56px;padding-top:28px;font-family:"IBM Plex Mono",Menlo,monospace}' +
    '.pulse-sub h3{font-family:Georgia,serif;font-size:20px;font-weight:700;margin:0 0 6px}' +
    '.pulse-sub p{font-family:Georgia,serif;font-size:16px;color:#78716c;margin:0 0 16px;line-height:1.5}' +
    '.pulse-sub form{display:flex;gap:8px;flex-wrap:wrap}' +
    '.pulse-sub input[type=email]{flex:1;min-width:220px;padding:10px 12px;border:1px solid #d4d4d4;background:#fff;font:14px "IBM Plex Mono",Menlo,monospace;color:#1c1917}' +
    '.pulse-sub button{padding:10px 18px;border:0;background:#1c1917;color:#fafaf9;font:13px "IBM Plex Mono",Menlo,monospace;cursor:pointer}' +
    '.pulse-sub .msg{font-size:13px;margin-top:10px;color:#0c4a6e}';
  var s = document.createElement('style'); s.textContent = css; document.head.appendChild(s);
  document.querySelectorAll('[data-pulse-subscribe]').forEach(function (el) {
    el.className = 'pulse-sub';
    el.innerHTML = '<h3>Get the Pulse by email</h3><p>New essays when I publish them. No tracking, no sequence, nothing else.</p>' +
      '<form><input type="email" name="email" placeholder="you@example.com" required aria-label="Email">' +
      '<input type="text" name="website" tabindex="-1" autocomplete="off" style="position:absolute;left:-9999px" aria-hidden="true">' +
      '<button type="submit">Subscribe</button></form><div class="msg" role="status"></div>';
    var f = el.querySelector('form'), m = el.querySelector('.msg'), btn = el.querySelector('button');
    f.addEventListener('submit', function (e) {
      e.preventDefault(); btn.disabled = true; m.textContent = 'Sending…';
      fetch('/api/pulse/subscribe', { method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ email: f.email.value, website: f.website.value, path: location.pathname }) })
        .then(function (r) { return r.json().then(function (j) { return { ok: r.ok, j: j }; }); })
        .then(function (x) {
          if (!x.ok) { m.textContent = x.j.error || 'Something went wrong.'; btn.disabled = false; return; }
          m.textContent = x.j.already ? 'You’re already subscribed.' : 'Check your email for a confirm link.';
          f.style.display = 'none';
        })
        .catch(function () { m.textContent = 'Something went wrong. Try again.'; btn.disabled = false; });
    });
  });
})();
