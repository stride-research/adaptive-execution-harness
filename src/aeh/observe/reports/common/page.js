// Chart recipes for report.html. Each figure's data comes from a section (see section.py);
// colours come from the page's CSS tokens, so charts follow the light or dark theme.
(function () {
  const css = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  const theme = () => ({
    text: css('--text'), grid: css('--grid'), surface: css('--surface'), font: css('--font'),
    mono: css('--mono'), neutral: css('--neutral'), neutral2: css('--neutral-2'),
    slot: (i) => (i >= 1 && i <= 8 ? css('--s' + i) : css('--neutral')),
  });
  const fmt = (v) => (Math.abs(v) >= 10 ? v.toFixed(1) : v.toFixed(2));
  const axis = (t, extra) => Object.assign(
    { gridcolor: t.grid, zerolinecolor: t.grid, linecolor: t.grid, automargin: true }, extra);
  const layout = (t, extra) => Object.assign({
    paper_bgcolor: 'rgba(0,0,0,0)', plot_bgcolor: 'rgba(0,0,0,0)',
    font: { family: t.font, color: t.text, size: 12 },
    margin: { l: 10, r: 16, t: 10, b: 44 }, showlegend: false, barcornerradius: 3,
    hoverlabel: { bgcolor: t.surface, bordercolor: t.grid, font: { color: t.text } },
    legend: { orientation: 'h', x: 0, y: 1.02, yanchor: 'bottom' },
    xaxis: axis(t), yaxis: axis(t),
  }, extra);
  const SECONDS = 'seconds since run start';

  const recipes = {
    // Gantt: one row per attempt; neutral bars for waiting and returning, the stage colour for
    // the payload running.
    timeline(d, t) {
      const phaseTrace = (name, color, rows, phase) => {
        const parts = rows.flatMap((r) => r.phases.filter((p) => p.name === phase)
          .map((p) => ({ r, p })));
        return {
          type: 'bar', orientation: 'h', name, showlegend: true, hoverinfo: 'text',
          textposition: 'none', marker: { color, line: { color: t.surface, width: 1 } },
          y: parts.map(({ r }) => r.label), base: parts.map(({ p }) => p.start),
          x: parts.map(({ p }) => p.end - p.start),
          text: parts.map(({ r, p }) => `${r.label}<br>${p.name}: ${fmt(p.start)} s to `
            + `${fmt(p.end)} s (${fmt(p.end - p.start)} s)<br>stage ${r.stage}, ${r.outcome}`),
        };
      };
      const traces = [phaseTrace('waiting', t.neutral, d.rows, 'waiting')];
      d.stages.forEach((s) => traces.push(phaseTrace(
        s.name, t.slot(s.slot), d.rows.filter((r) => r.stage === s.name), 'running')));
      traces.push(phaseTrace('returning', t.neutral2, d.rows, 'returning'));
      const labels = d.rows.map((r) => r.label);
      return [traces, layout(t, {
        barmode: 'overlay', bargap: 0.25, showlegend: true,
        height: Math.max(260, labels.length * 22 + 110),
        xaxis: axis(t, { title: { text: SECONDS }, range: [0, d.end * 1.01],
          rangeslider: d.end > 600 ? { visible: true } : undefined }),
        yaxis: axis(t, { type: 'category', categoryorder: 'array', categoryarray: labels,
          autorange: 'reversed', tickfont: { family: t.mono, size: 11 } }),
      })];
    },
    // Step line of a count over time (payloads running).
    step(d, t) {
      const max = Math.max(...d.n, 1);
      return [[{
        type: 'scatter', mode: 'lines', x: d.t, y: d.n, fill: 'tozeroy',
        line: { shape: 'hv', width: 2, color: t.slot(1) }, fillcolor: t.slot(1) + '22',
        hovertemplate: `%{y} ${d.unit} at %{x:.1f} s<extra></extra>`,
      }], layout(t, {
        height: 240, xaxis: axis(t, { title: { text: SECONDS } }),
        yaxis: axis(t, { title: { text: d.unit }, rangemode: 'tozero',
          dtick: max <= 12 ? 1 : undefined }),
      })];
    },
    // Horizontal bars, one per label, coloured by slot (the stage's colour).
    bars(d, t) {
      return [[{
        type: 'bar', orientation: 'h', y: d.labels, x: d.values,
        marker: { color: d.slots.map((s) => t.slot(s)) },
        hovertemplate: `%{y}: %{x:,.1f} ${d.unit}<extra></extra>`,
      }], layout(t, {
        height: Math.max(180, d.labels.length * 30 + 70),
        xaxis: axis(t, { title: { text: d.unit } }),
        yaxis: axis(t, { categoryorder: 'array', categoryarray: d.labels, autorange: 'reversed' }),
      })];
    },
    // One stacked bar: a whole (the allocation) split into parts that add up to it.
    split(d, t) {
      const traces = d.segments.map((s) => ({
        type: 'bar', orientation: 'h', y: [''], x: [s.value], name: s.name,
        marker: { color: t.slot(s.slot), line: { color: t.surface, width: 2 } },
        hovertemplate: `${s.name}: %{x:,.1f} ${d.unit} `
          + `(${(100 * s.value / d.total).toFixed(1)} % of ${d.total.toLocaleString()})<extra></extra>`,
      }));
      return [traces, layout(t, {
        barmode: 'stack', height: 130, showlegend: true, barcornerradius: 0,
        legend: { orientation: 'h', x: 0, y: 1.02, yanchor: 'bottom', traceorder: 'normal' },
        margin: { l: 10, r: 16, t: 30, b: 36 },
        xaxis: axis(t, { range: [0, d.total], title: { text: d.unit } }),
        yaxis: axis(t, { showticklabels: false }),
      })];
    },
    // A part drawn inside its whole (busy inside held), per label.
    overlay(d, t) {
      const bar = (series, color, width) => ({
        type: 'bar', orientation: 'h', y: d.labels, x: series.values, name: series.name, width,
        marker: { color },
        hovertemplate: `%{y}<br>${series.name}: %{x:.1f} ${d.unit}<extra></extra>`,
      });
      return [[bar(d.back, t.neutral, 0.7), bar(d.front, t.slot(1), 0.4)], layout(t, {
        barmode: 'overlay', showlegend: true, height: Math.max(200, d.labels.length * 34 + 90),
        xaxis: axis(t, { title: { text: d.unit } }),
        yaxis: axis(t, { categoryorder: 'array', categoryarray: d.labels, autorange: 'reversed',
          tickfont: { family: t.mono, size: 11 } }),
      })];
    },
    // Job memory over time: process memory, /dev/shm and page cache stacked, the limit dashed,
    // and each stage's payload span as a shaded band behind.
    memory(d, t) {
      const area = (key, name, slot) => ({
        type: 'scatter', mode: 'lines', stackgroup: 'mem', name, x: d.t, y: d[key],
        line: { width: 1, color: t.slot(slot) }, fillcolor: t.slot(slot) + '66',
        hovertemplate: `${name}: %{y:,.0f} MB at %{x:.0f} s<extra></extra>`,
      });
      const traces = [area('anon', 'process memory', 1), area('shmem', '/dev/shm', 2),
        area('file', 'page cache', 3)];
      const end = d.t[d.t.length - 1];
      if (d.limit) {
        traces.push({ type: 'scatter', mode: 'lines', name: 'limit (--mem)', x: [0, end],
          y: [d.limit, d.limit], line: { color: t.text, width: 1.5, dash: 'dash' },
          hovertemplate: `limit: %{y:,.0f} MB<extra></extra>` });
      }
      // Neutral bands, alternating, so stages never borrow the memory kinds' colours. Only a stage
      // wider than 4 % of the run gets a label above the plot: short ones would overlap.
      const shapes = d.stages.map((s, i) => ({ type: 'rect', xref: 'x', yref: 'paper',
        x0: s.start, x1: s.end, y0: 0, y1: 1, fillcolor: t.neutral, opacity: i % 2 ? 0.08 : 0.2,
        line: { width: 0 }, layer: 'below' }));
      const notes = d.stages.filter((s) => s.end - s.start > 0.04 * end).map((s) => ({
        x: (s.start + s.end) / 2, y: 1, xref: 'x', yref: 'paper', yanchor: 'bottom',
        text: s.name, showarrow: false, font: { size: 10, color: t.text } }));
      return [traces, layout(t, {
        height: 340, showlegend: true, shapes, annotations: notes,
        margin: { l: 10, r: 16, t: 24, b: 80 },
        legend: { orientation: 'h', x: 0, y: -0.25, yanchor: 'top', traceorder: 'normal' },
        xaxis: axis(t, { title: { text: SECONDS }, range: [0, end] }),
        yaxis: axis(t, { title: { text: 'MB' }, rangemode: 'tozero' }),
      })];
    },
    // Paired runs: per row, the off and on values as two dots joined by a line.
    pairs(d, t) {
      const labels = d.points.map((p) => p.label);
      const line = {
        type: 'scatter', mode: 'lines', hoverinfo: 'skip', showlegend: false,
        line: { color: t.neutral, width: 2 },
        x: d.points.flatMap((p) => [p.off, p.on, null]),
        y: d.points.flatMap((p) => [p.label, p.label, null]),
      };
      const dots = (key, name, color) => ({
        type: 'scatter', mode: 'markers', name, x: d.points.map((p) => p[key]), y: labels,
        marker: { color, size: 10, line: { color: t.surface, width: 2 } },
        hovertemplate: `%{y}<br>${name}: %{x:.3f} ${d.unit}<extra></extra>`,
      });
      return [[line, dots('off', 'observation off', t.neutral2),
        dots('on', 'observation on', t.slot(1))], layout(t, {
        showlegend: true, height: Math.max(180, labels.length * 34 + 90),
        xaxis: axis(t, { title: { text: `wall time (${d.unit})` } }),
        yaxis: axis(t, { categoryorder: 'array', categoryarray: labels, autorange: 'reversed',
          tickfont: { family: t.mono, size: 11 } }),
      })];
    },
  };

  const config = { displaylogo: false, responsive: true,
    modeBarButtonsToRemove: ['select2d', 'lasso2d', 'autoScale2d', 'toggleSpikelines'] };
  function draw() {
    const charts = document.querySelectorAll('.chart');
    if (!window.Plotly) {
      charts.forEach((el) => { el.textContent = 'Chart unavailable (the chart library did not '
        + 'load). The tables have the same data.'; });
      return;
    }
    const t = theme();
    charts.forEach((el) => {
      const fig = JSON.parse(document.getElementById(el.dataset.fig).textContent);
      if (fig.data.unavailable) {  // a figure that keeps its place but cannot be drawn
        el.textContent = 'Not drawn: ' + fig.data.unavailable;
        el.classList.add('unavailable');
        return;
      }
      const [traces, lay] = recipes[fig.kind](fig.data, t);
      Plotly.react(el, traces, lay, config);
    });
  }
  draw();
  // "How was this computed": hover, focus or click a dotted-underlined number or header.
  const pop = document.getElementById('how-pop');
  let pinned = null;
  const place = (el) => {
    const r = el.getBoundingClientRect();
    pop.hidden = false;
    const w = pop.offsetWidth, h = pop.offsetHeight;
    let left = Math.min(Math.max(8, r.left), window.innerWidth - w - 8);
    let top = r.bottom + 6;
    if (top + h > window.innerHeight - 8) top = Math.max(8, r.top - h - 6);
    pop.style.left = left + 'px'; pop.style.top = top + 'px';
  };
  const open = (el) => {
    const tpl = document.getElementById(el.dataset.how);
    if (!tpl) return;
    pop.replaceChildren(tpl.content.cloneNode(true));
    place(el);
  };
  const close = () => { pop.hidden = true; pinned = null; };
  document.querySelectorAll('[data-how]').forEach((el) => {
    el.addEventListener('mouseenter', () => { if (!pinned) open(el); });
    el.addEventListener('mouseleave', () => { if (!pinned) pop.hidden = true; });
    el.addEventListener('focus', () => open(el));
    el.addEventListener('blur', () => { if (pinned !== el) pop.hidden = true; });
    el.addEventListener('click', (e) => {
      e.stopPropagation();
      if (pinned === el) { close(); return; }
      pinned = el; open(el);
    });
  });
  document.addEventListener('click', (e) => { if (pinned && !pop.contains(e.target)) close(); });
  document.addEventListener('keydown', (e) => { if (e.key === 'Escape') close(); });
  window.addEventListener('scroll', () => { if (!pop.hidden && !pinned) pop.hidden = true; },
    { passive: true });
  // Highlight, in the sticky index, the section currently at the top of the view.
  const links = new Map([...document.querySelectorAll('nav a')].map((a) => [a.dataset.target, a]));
  const spy = new IntersectionObserver((entries) => {
    entries.filter((e) => e.isIntersecting).forEach((e) => {
      links.forEach((a) => a.classList.remove('active'));
      const link = links.get(e.target.id);
      if (link) { link.classList.add('active'); link.scrollIntoView({ block: 'nearest', inline: 'nearest' }); }
    });
  }, { rootMargin: '-80px 0px -70% 0px' });
  document.querySelectorAll('section').forEach((s) => spy.observe(s));
  window.matchMedia('(prefers-color-scheme: dark)').addEventListener('change', draw);
  new MutationObserver(draw).observe(document.documentElement,
    { attributes: true, attributeFilter: ['data-theme'] });
})();
