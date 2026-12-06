(() => {
  const root = document.documentElement;
  const $ = (s, el = document) => el.querySelector(s);
  const $$ = (s, el = document) => [...el.querySelectorAll(s)];

  // ---- theme ----
  $$('[data-theme-toggle]').forEach((b) => b.addEventListener('click', () => {
    const next = root.dataset.theme === 'dark' ? 'light' : 'dark';
    root.dataset.theme = next;
    try { localStorage.setItem('theme', next); } catch (e) {}
  }));

  // ---- copy ----
  const copyText = async (text) => {
    try { await navigator.clipboard.writeText(text); return true; } catch (e) {
      const ta = document.createElement('textarea'); ta.value = text; ta.style.position = 'fixed'; ta.style.opacity = '0';
      document.body.appendChild(ta); ta.select();
      let ok = false; try { ok = document.execCommand('copy'); } catch (_) {}
      ta.remove(); return ok;
    }
  };
  const flash = (btn, labelEl, text) => {
    btn.classList.add('copied'); const prev = labelEl.textContent; labelEl.textContent = text;
    clearTimeout(btn._t); btn._t = setTimeout(() => { btn.classList.remove('copied'); labelEl.textContent = prev; }, 1600);
  };
  $$('.code .copy').forEach((btn) => btn.addEventListener('click', async () => {
    const code = btn.closest('.code').querySelector('pre').innerText.replace(/\n$/, '');
    const ok = await copyText(code);
    flash(btn, btn.querySelector('span'), ok ? 'Copied' : 'Failed');
  }));
  $$('[data-copy]').forEach((btn) => btn.addEventListener('click', async () => {
    const ok = await copyText(btn.dataset.copy);
    flash(btn, btn.querySelector('.copy-label'), ok ? 'Copied' : 'Failed');
  }));

  // ---- tabs ----
  $$('[data-tabs]').forEach((wrap) => {
    const tabs = $$('[role=tab]', wrap);
    const select = (t) => {
      tabs.forEach((x) => { const on = x === t; x.setAttribute('aria-selected', on); x.tabIndex = on ? 0 : -1; $('#' + x.getAttribute('aria-controls')).hidden = !on; });
    };
    tabs.forEach((t, i) => {
      t.addEventListener('click', () => select(t));
      t.addEventListener('keydown', (e) => {
        const d = e.key === 'ArrowRight' ? 1 : e.key === 'ArrowLeft' ? -1 : 0;
        if (!d) return; e.preventDefault();
        const n = tabs[(i + d + tabs.length) % tabs.length]; select(n); n.focus();
      });
    });
  });

  // ---- mobile nav drawer ----
  const openNav = () => { document.body.classList.add('nav-open'); const c = $('.sidebar [data-close-nav]'); c && c.focus(); };
  const closeNav = () => document.body.classList.remove('nav-open');
  $$('[data-open-nav]').forEach((b) => b.addEventListener('click', openNav));
  $$('[data-close-nav]').forEach((b) => b.addEventListener('click', closeNav));
  $$('.sidebar a').forEach((a) => a.addEventListener('click', closeNav));

  // ---- sticky sidebar TOC: scroll-spy over sections (h2) and sub-sections (h3) ----
  const tocLinks = $$('.side-toc a');
  if (tocLinks.length) {
    const map = new Map(tocLinks.map((a) => [decodeURIComponent(a.hash.slice(1)), a]));
    const heads = [...map.keys()].map((id) => document.getElementById(id)).filter(Boolean);
    const topOf = (el) => el.getBoundingClientRect().top + window.scrollY;
    const update = () => {
      const y = window.scrollY + 140;
      let cur = null;
      for (const h of heads) { if (topOf(h) <= y) cur = h; else break; }
      if (window.innerHeight + window.scrollY >= document.body.scrollHeight - 4) cur = heads[heads.length - 1];
      const curLink = cur && map.get(cur.id);
      const section = curLink && (curLink.closest('.side-toc > li'));
      tocLinks.forEach((a) => a.classList.toggle('active', a === curLink || (section && a.parentElement === section)));
      $$('.side-toc > li').forEach((li) => li.classList.toggle('open', li === section));
    };
    let raf = 0;
    window.addEventListener('scroll', () => { cancelAnimationFrame(raf); raf = requestAnimationFrame(update); }, { passive: true });
    window.addEventListener('resize', update);
    update();
  }

  // ---- search (index is inlined at build time) ----
  const overlay = $('#search');
  if (!overlay) return;
  const indexEl = $('#search-index');
  const index = indexEl ? JSON.parse(indexEl.textContent) : [];
  const input = $('input', overlay);
  const list = $('.search-results', overlay);
  let results = [], sel = 0, lastFocus = null;
  const escH = (s) => s.replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const highlight = (text, terms) => {
    let h = escH(text);
    terms.forEach((t) => { if (t) h = h.replace(new RegExp('(' + escH(t).replace(/[.*+?^${}()|[\]\\]/g, '\\$&') + ')', 'ig'), '<mark>$1</mark>'); });
    return h;
  };
  const render = () => {
    const q = input.value.trim().toLowerCase();
    const terms = q.split(/\s+/).filter(Boolean);
    if (!terms.length) {
      results = index.filter((r) => r.k === 'h2');
    } else {
      results = index.map((r) => {
        const hay = (r.t + ' ' + r.g + ' ' + (r.x || '')).toLowerCase();
        if (!terms.every((t) => hay.includes(t))) return null;
        let s = 0; const tl = r.t.toLowerCase();
        terms.forEach((t) => { if (tl.startsWith(t)) s += 5; else if (tl.includes(t)) s += 3; else if ((r.x || '').toLowerCase().includes(t)) s += 1; });
        if (r.k === 'h2') s += 2;
        return { r, s };
      }).filter(Boolean).sort((a, b) => b.s - a.s).slice(0, 14).map((x) => x.r);
    }
    sel = 0;
    list.innerHTML = results.length
      ? results.map((r, i) => `<li role="option" aria-selected="${i === 0}"><a href="${r.u}"><span class="t">${highlight(r.t, terms)}</span><span class="g">${r.k === 'h2' ? 'Section' : escH(r.g)}</span></a></li>`).join('')
      : `<li class="empty">No results for “${escH(input.value.trim())}”</li>`;
  };
  const move = (d) => {
    const items = $$('li[role=option]', list); if (!items.length) return;
    items[sel].setAttribute('aria-selected', 'false');
    sel = (sel + d + items.length) % items.length;
    items[sel].setAttribute('aria-selected', 'true');
    items[sel].scrollIntoView({ block: 'nearest' });
  };
  const open = () => {
    lastFocus = document.activeElement;
    closeNav(); overlay.hidden = false; document.body.style.overflow = 'hidden';
    input.value = ''; render(); input.focus();
  };
  const close = () => { overlay.hidden = true; document.body.style.overflow = ''; lastFocus && lastFocus.focus && lastFocus.focus(); };
  const go = (u) => { close(); location.hash = u.slice(u.indexOf('#')); };
  $$('[data-open-search]').forEach((b) => b.addEventListener('click', open));
  overlay.addEventListener('click', (e) => { if (e.target === overlay) close(); });
  list.addEventListener('click', (e) => { const a = e.target.closest('a'); if (a) { e.preventDefault(); go(a.getAttribute('href')); } });
  input.addEventListener('input', render);
  input.addEventListener('keydown', (e) => {
    if (e.key === 'ArrowDown') { e.preventDefault(); move(1); }
    else if (e.key === 'ArrowUp') { e.preventDefault(); move(-1); }
    else if (e.key === 'Enter') { const r = results[sel]; if (r) { e.preventDefault(); go(r.u); } }
  });
  document.addEventListener('keydown', (e) => {
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') { e.preventDefault(); overlay.hidden ? open() : close(); }
    else if (e.key === '/' && overlay.hidden && !/input|textarea/i.test(document.activeElement.tagName)) { e.preventDefault(); open(); }
    else if (e.key === 'Escape') { if (!overlay.hidden) close(); else closeNav(); }
  });
  if (!/Mac|iPhone|iPad/.test(navigator.platform)) $$('kbd').forEach((k) => { if (k.textContent === '⌘K') k.textContent = 'Ctrl K'; });
})();
