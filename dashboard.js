// llmwatch dashboard logic. Loaded as a plain script (no modules: the page
// must work from any static host), and REQUIRED by dashboard.test.js in node,
// where the same functions are checked directly. Keep this file free of DOM
// access: everything that touches the document lives in the boot block at the
// end of dashboard.html.
'use strict';
'use strict';
const REFRESH_MS = 5000;
const RANGES = [['1h',3600e3],['6h',216e5],['24h',864e5],['7d',6048e5],['30d',2592e6]];
let rangeMs = 24*3600e3;

/* ---------- formatting ----------
   Every value that reaches the screen is an instantaneous quantity: a rate,
   a duration, or a gauge. Never a running total. */
function fmtNum(v){
  if (v===null||v===undefined||isNaN(v)) return '–';
  const a=Math.abs(v);
  if (a>=1e9) return (v/1e9).toFixed(2)+'G';
  if (a>=1e6) return (v/1e6).toFixed(2)+'M';
  if (a>=1e3) return (v/1e3).toFixed(1)+'k';
  if (a!==0 && a<0.01) return v.toPrecision(2);
  if (Number.isInteger(v)) return String(v);
  return v.toFixed(a<10?2:1);
}
function fmtBytes(v){
  if (v===null||v===undefined||isNaN(v)) return '–';
  const u=['B','KiB','MiB','GiB','TiB']; let i=0;
  while (Math.abs(v)>=1024 && i<u.length-1){ v/=1024; i++; }
  return (i===0?String(Math.round(v)):v.toFixed(1))+' '+u[i];
}
function fmtMs(ms){
  if (ms===null||isNaN(ms)) return '–';
  if (ms < 1) return ms.toPrecision(2)+' ms';
  if (ms < 1000) return ms.toFixed(ms<10?2:0)+' ms';
  if (ms < 60000) return (ms/1000).toFixed(2)+' s';
  return (ms/60000).toFixed(1)+' min';
}
// Rates are always per second, whatever the window: a rate you have to
// re-scale in your head when you switch from 1h to 7d is not comparable.
function fmtRate(v, name){
  const a=Math.abs(v);
  if (a!==0 && a<1) return v.toPrecision(3)+'/s';   // 0.0042/s stays readable
  if (a<10 && !Number.isInteger(v)) return v.toFixed(2)+'/s';
  return fmtNum(v)+'/s';
}
// unit inference from metric name; first match wins
const UNIT_RULES = [
  [/_ms$/,                          (v,name) => fmtMs(v)],
  [/_seconds$/,                     (v,name) => fmtMs(v*1000)],
  [/(_bytes|size_bytes|vram_bytes)$/, (v,name) => fmtBytes(v)],
  // cost is money, not a rate: match before the _total catch-all
  [/(usd|_cost)/,                   (v,name) => '$'+(Math.abs(v)<1 ? v.toPrecision(3) : v.toFixed(2))],
  [/_rate$/,                        (v,name) => (v*100).toFixed(1)+' %'],
  // _perc and _percent are percent names; their value may still be a 0..1
  // fraction (tensorfold_kv_cache_usage_perc publishes a ratio), so decide
  // from the value, not from the name. _pct is always 0..100.
  [/(_percent|_perc)$/,              (v,name) => (Math.abs(v)<=1 ? v*100 : v).toFixed(1)+' %'],
  [/_pct$/,                          (v,name) => v.toFixed(1)+' %'],
  [/(_ratio|share)$/,                (v,name) => (v*100).toFixed(1)+' %'],
  [/tok_per_sec/,                   (v,name) => fmtNum(v)+' tok/s'],
  [/(_total|_count)$/,              (v,name) => fmtRate(v,name)],
];
function makeFormatter(name,kind){
  // duration series keep their second unit whatever the name says; a bucket
  // where no request finished has no mean duration, so it reads "no reqs"
  if (kind==='duration') return v => fmtMs(v*1000);
  // a size/count gauge is printed as its latest magnitude, never averaged
  if (kind==='magnitude') return v => fmtNum(v);
  if (/_count$/.test(name)) return v => (Math.abs(v)<1e-9 ? 'no reqs' : fmtRate(v,name));
  for (const [re,f] of UNIT_RULES) if (re.test(name)) return v => f(v,name);
  return v => fmtNum(v);
}
function fmtTick(ts, span){
  const d=new Date(ts);
  if (span > 2*864e5) return d.toLocaleDateString(undefined,{month:'short',day:'numeric'});
  return d.toLocaleTimeString(undefined,{hour:'2-digit',minute:'2-digit',hour12:false});
}

/* ---------- chart ----------
   Everything is drawn from a precomputed per-series point list that carries
   screen-space x/y for every stored timestamp. The hover overlay reuses the
   SAME lists, so the dot sits exactly on the line, and it clamps inside the
   plot box instead of running off the canvas edge. */
const PALETTE = ['#58a6ff','#3fb950','#f85149','#d2a8ff','#f0883e','#39c5cf','#db61a2','#7ee787','#ffa657','#a5d6ff'];

// t0 is quantised to a tick so the axis labels sit still: with a raw
// Date.now() every refresh shifts every gridline a pixel or two.
function tickMs(){
  if (rangeMs <= 6*3600e3) return 5*60e3;
  if (rangeMs <= 24*3600e3) return 15*60e3;
  if (rangeMs <= 7*864e5) return 2*3600e3;
  return 6*3600e3;
}
function windowStart(){
  const step=tickMs();
  return Math.floor((Date.now()-rangeMs)/step)*step;
}

// one point per pixel column, carrying that column's max value and its x
function bucketPts(pts, width){
  const out=[];
  let cur=null, curCol=-1;
  for (const p of pts){
    const col=Math.round(p.x*100/width);       // sub-pixel column key
    if (col!==curCol){ if (cur) out.push(cur); cur={x:p.x,y:p.y,v:p.v}; curCol=col; }
    else if (p.y < cur.y) { cur.y=p.y; cur.v=p.v; cur.x=p.x; }   // smaller y = higher value
  }
  if (cur) out.push(cur);
  return out;
}

function drawChart(cv, seriesList, fmt){
  const ctx = cv.getContext('2d');
  const dpr = devicePixelRatio||1;
  const cssW = cv.clientWidth, cssH = cv.clientHeight;
  if (!cssW || !cssH) return;
  const W = cv.width = Math.round(cssW*dpr), H = cv.height = Math.round(cssH*dpr);
  const padL = 62*dpr, padR = 10*dpr, padT = 6*dpr, padB = 16*dpr;
  ctx.clearRect(0,0,W,H);
  const t0 = windowStart(), t1 = t0 + rangeMs;

  let lo=Infinity, hi=-Infinity, any=false;
  for (const s of seriesList){
    if (s.hidden) continue;
    for (let i=0;i<s.ts.length;i++){
      // Outside the window: not plotted — except a bucket sitting at the far
      // right edge. Bucket starts lag real time by up to one bucket width,
      // and a lone newest point would otherwise leave the chart empty.
      if (s.ts[i] < t0) continue;
      if (s.ts[i] > t1 + tickMs()) continue;
      const v=s.values[i];
      if (v===null||isNaN(v)) continue;
      any=true;
      if (v<lo) lo=v; if (v>hi) hi=v;
    }
  }
  if (!any){
    // The API buckets to ~60 points, so a 24 h window hands back ONE bucket;
    // "no data" would be a lie about a value we know. Draw the single known
    // point across the whole window instead.
    const lone = [];
    for (const s of seriesList){
      if (s.hidden || !s.ts || !s.ts.length) continue;
      const i = s.ts.length-1, v = s.values[i];
      if (v===null || isNaN(v)) continue;
      lone.push({v, ci:s.ci});
    }
    if (lone.length){
      let lo=Infinity, hi=-Infinity;
      for (const p of lone){ if (p.v<lo) lo=p.v; if (p.v>hi) hi=p.v; }
      if (lo===hi){ const pad=Math.max(Math.abs(lo)*0.1,1); lo-=pad; hi+=pad; }
      else { const padY=(hi-lo)*0.08; lo-=padY; hi+=padY; }
      const plotW=Math.max(1,W-padL-padR), plotH=Math.max(1,H-padT-padB);
      const Y=v=>H-padB-(v-lo)/(hi-lo)*plotH;
      ctx.strokeStyle='#21262d'; ctx.lineWidth=1;
      for (let i=0;i<=3;i++){ const y=Y(lo+(hi-lo)*i/3);
        ctx.beginPath(); ctx.moveTo(padL,y); ctx.lineTo(W-padR,y); ctx.stroke();
        ctx.fillStyle='#8b949e'; ctx.textAlign='right'; ctx.textBaseline='middle';
        ctx.font=(10*dpr)+'px monospace'; ctx.fillText(fmt(lo+(hi-lo)*i/3), padL-6*dpr, y); }
      lone.forEach(p=>{
        ctx.strokeStyle=PALETTE[(p.ci!==undefined?p.ci:0)%PALETTE.length];
        ctx.lineWidth=1.5*dpr;
        ctx.beginPath(); ctx.moveTo(padL,Y(p.v)); ctx.lineTo(W-padR,Y(p.v)); ctx.stroke();
      });
      cv._plot = {t0, t1, lo, hi, padL, padR, padT, padB, W, H, x0:padL, x1:W-padR, y0:padT, y1:H-padB};
      for (const s of seriesList) s.pts=[];
      return;
    }
    const havePts = seriesList.some(s=>!s.hidden && s.ts && s.ts.length);
    ctx.fillStyle='#8b949e'; ctx.font=(11*dpr)+'px monospace';
    ctx.textAlign='left'; ctx.textBaseline='alphabetic';
    ctx.fillText(havePts ? 'no data in range' : 'waiting for data', padL, H/2);
    return;
  }
  if (lo===hi){
    // A budget is the same number for the whole window: a range chart of a
    // constant is empty, not broken. Give it a flat band so the line shows.
    const pad=Math.max(Math.abs(lo)*0.1,1); lo-=pad; hi+=pad;
  } else { const padY=(hi-lo)*0.08; lo-=padY; hi+=padY; }
  // A rate is never negative: padding a 0..spike window below zero wastes
  // half the plot on a value that cannot exist (seen as -88.9/min).
  if (lo < 0 && lo > -0.35*hi) lo = 0;

  const plotW = Math.max(1, W-padL-padR), plotH = Math.max(1, H-padT-padB);
  const X=ts=>padL+(ts-t0)/rangeMs*plotW;
  const Y=v=>H-padB-(v-lo)/(hi-lo)*plotH;
  cv._plot = {t0, t1, lo, hi, padL, padR, padT, padB, W, H,
              x0:padL, x1:W-padR, y0:padT, y1:H-padB};

  ctx.strokeStyle='#21262d'; ctx.fillStyle='#8b949e';
  ctx.font=(10*dpr)+'px monospace'; ctx.lineWidth=1;
  for (let i=0;i<=3;i++){
    const v=lo+(hi-lo)*i/3, y=Y(v);
    ctx.beginPath(); ctx.moveTo(padL,y); ctx.lineTo(W-padR,y); ctx.stroke();
    ctx.textAlign='right'; ctx.textBaseline='middle';
    ctx.fillText(fmt(v), padL-6*dpr, y);
  }
  for (let i=0;i<=4;i++){
    const ts=t0+rangeMs*i/4, x=X(ts);
    ctx.beginPath(); ctx.moveTo(x,padT); ctx.lineTo(x,H-padB); ctx.stroke();
    // the first and last labels are anchored inside the canvas, never clipped
    if (i===0){ ctx.textAlign='left'; } else if (i===4){ ctx.textAlign='right'; }
    else { ctx.textAlign='center'; }
    ctx.textBaseline='top';
    ctx.fillText(fmtTick(ts,rangeMs), x, H-padB+3*dpr);
  }

  const visible = seriesList.filter(z=>!z.hidden).length;
  for (const s of seriesList){
    s.pts=[];                                   // screen points for the crosshair
    if (s.hidden) continue;
    for (let i=0;i<s.ts.length;i++){
      if (s.ts[i] < t0) continue;
      if (s.ts[i] > t1 + tickMs()) continue;
      const v=s.values[i]; if (v===null||isNaN(v)) continue;
      s.pts.push({x:X(s.ts[i]), y:Y(v), v});
    }
    if (s.pts.length<2) continue;
    const col=PALETTE[(s.ci!==undefined?s.ci:0)%PALETTE.length];
    // Dense windows (24h of 15 s points) put several points on the same pixel
    // column. Drawing every one of them aliases into vertical bands; keep one
    // point per pixel column, the max of its group, so the line stays honest.
    const pts = s.pts.length > plotW ? bucketPts(s.pts, plotW) : s.pts;
    ctx.strokeStyle=col; ctx.lineWidth=1.5*dpr; ctx.beginPath();
    ctx.moveTo(pts[0].x, pts[0].y);
    for (let i=1;i<pts.length;i++) ctx.lineTo(pts[i].x, pts[i].y);
    ctx.stroke();
    if (visible===1){
      ctx.fillStyle=col+'22';
      ctx.lineTo(s.pts[s.pts.length-1].x, H-padB);
      ctx.lineTo(s.pts[0].x, H-padB);
      ctx.closePath(); ctx.fill();
    }
  }
}

/* ---------- crosshair: works for mouse and finger ----------
   The base chart is copied into a cache canvas once per draw; every hover
   frame starts from that copy, so nothing accumulates. The readout box is
   laid out inside the plot rectangle, so it can never be clipped. */
function attachCrosshair(cv, seriesList, fmt){
  const ctx = cv.getContext('2d');
  const cache = cv.ownerDocument.createElement('canvas');   // same realm as the chart
  function snapshot(){
    cache.width = cv.width; cache.height = cv.height;
    cache.getContext('2d').drawImage(cv,0,0);
  }
  snapshot();

  function overlay(cx, cy){
    const p = cv._plot; if (!p) return;
    const rect = cv.getBoundingClientRect();
    const dpr = devicePixelRatio||1;
    const mx = (cx-rect.left)*dpr, my=(cy-rect.top)*dpr;
    ctx.clearRect(0,0,cv.width,cv.height);
    ctx.drawImage(cache,0,0);
    if (mx<p.x0 || mx>p.x1) return;

    const ts = p.t0 + (mx-p.x0)/(p.x1-p.x0)*(p.t1-p.t0);
    ctx.strokeStyle='rgba(139,148,158,.6)'; ctx.lineWidth=1; ctx.setLineDash([3*dpr,3*dpr]);
    ctx.beginPath(); ctx.moveTo(mx,p.y0); ctx.lineTo(mx,p.y1); ctx.stroke();
    ctx.setLineDash([]);

    // nearest point PER SERIES, by timestamp (not by pixel)
    const rows=[];
    for (const s of seriesList){
      if (s.hidden || !s.pts || !s.pts.length) continue;
      let best=-1, bd=Infinity;
      for (let i=0;i<s.pts.length;i++){
        const dd=Math.abs(s.pts[i].x-mx); if (dd<bd){bd=dd;best=i;}
      }
      if (best<0) continue;
      const pt=s.pts[best];
      const col=PALETTE[(s.ci!==undefined?s.ci:0)%PALETTE.length];
      const y=Math.min(Math.max(pt.y,p.y0), p.y1);   // clamp: never draw outside
      ctx.fillStyle=col; ctx.beginPath(); ctx.arc(pt.x,y,3*dpr,0,7); ctx.fill();
      rows.push({label:s.label, value:fmt(pt.v), col});
    }
    if (!rows.length) return;

    const timeStr=new Date(ts).toLocaleString(undefined,{month:'short',day:'numeric',hour:'2-digit',minute:'2-digit',hour12:false});
    const lines=[timeStr, ...rows.map(r=>r.label+'  '+r.value)];
    const lh=12*dpr;
    // cap the width so a long label list wraps nothing but stays inside
    const maxW = p.x1-p.x0-8*dpr;
    const bw=Math.min(maxW, Math.max(...lines.map(t=>ctx.measureText(t).width))+12*dpr);
    const bh=lines.length*lh+8*dpr;
    // left edge follows the cursor unless the box would leave the plot
    let bx = mx+8*dpr;
    if (bx+bw > p.x1-4*dpr) bx = Math.max(p.x0+4*dpr, mx-bw-8*dpr);
    let by = p.y1-bh; if (by < p.y0+2*dpr) by = p.y0+2*dpr;
    ctx.fillStyle='rgba(22,27,34,.95)'; ctx.strokeStyle='#30363d';
    ctx.fillRect(bx,by,bw,bh); ctx.strokeRect(bx,by,bw,bh);
    ctx.textAlign='left'; ctx.textBaseline='top';
    ctx.save(); ctx.beginPath(); ctx.rect(bx,by,bw,bh); ctx.clip();   // text can never spill out
    lines.forEach((t,i)=>{
      ctx.fillStyle = i===0 ? '#8b949e' : rows[i-1].col;
      ctx.fillText(t, bx+6*dpr, by+4*dpr+i*lh);
    });
    ctx.restore();
  }
  function clear(){
    ctx.clearRect(0,0,cv.width,cv.height);
    ctx.drawImage(cache,0,0);
  }
  cv._recrosshair = snapshot;   // re-cache the base chart after a redraw
  cv.addEventListener('mousemove', ev=>overlay(ev.clientX, ev.clientY));
  cv.addEventListener('mouseleave', clear);
  cv.addEventListener('touchstart', ev=>{ const t=ev.touches[0]; if(t) overlay(t.clientX,t.clientY); }, {passive:true});
  cv.addEventListener('touchmove', ev=>{ const t=ev.touches[0]; if(t) overlay(t.clientX,t.clientY); }, {passive:true});
  cv.addEventListener('touchend', clear, {passive:true});
  cv.addEventListener('touchcancel', clear, {passive:true});
}

/* ---------- view state, persisted across refreshes and reloads ---------- */
const VS_KEY='llmwatch.viewstate2';
const hidden = new Set();          // "groupKey\u0000label"
const colorSlots = new Map();      // "groupKey\u0000label" -> palette index
const expanded = new Set();        // engine names whose body is open
const collapsed = new Set();       // engine names explicitly closed
let lastState=null;

function colorSlot(k){
  if (!colorSlots.has(k)) colorSlots.set(k, colorSlots.size);
  return colorSlots.get(k);
}
function isOpen(name){ return expanded.has(name) && !collapsed.has(name); }

/* ---------- grouping: one card per (target, metric), all tag values overlaid ---------- */
function baseName(name){ return name.replace(QRE,''); }
const QRE = /\{quantile=([^}]*)\}$/;
function seriesLabel(s){
  const parts=[];
  // ob sets provider == model for direct routes: pairing the two doubles
  // every label and buys nothing, so only a genuinely different provider
  // is shown.
  if (s.labels) for (const [k,v] of Object.entries(s.labels)){
    if (k==='provider' && v===s.labels.model) continue;
    parts.push(k+'='+v);
  }
  // A quantile series names itself: 0.95 -> p95, 0.5 -> p50 (drop the
  // leading zero and the decimal point, keep both digits).
  const q = s.name.match(QRE);
  if (q){ const n=parseFloat(q[1]); return 'p'+String(Math.round(n*100)); }
  return parts.length?parts.map(v=>shortVal(v)).join(' '):'value';
}
// A line that is 0 at every point carries no information and clutters the
// legend (ob exports a model with no traffic, a counter that never moved).
function allZero(s){
  for (const v of s.values) if (v!==null && v!==0 && !isNaN(v)) return false;
  return s.values.length>0;
}
// long label lists never reach a legend
function shortVal(v){
  if (!v) return '';
  const parts = v.split(' ');
  return parts.length>3 ? parts.slice(0,3).join(' ')+' +'+(parts.length-3) : v;
}

function renderHead(sec,t){
  const open=isOpen(t.name);
  sec.classList.toggle('up', !!t.up);
  sec.classList.toggle('down', !t.up);
  const info=t.info?Object.entries(t.info).map(([k,v])=>k+': '+v).join(' · '):'';
  const err=t.up?'':(t.error||'down');
  sec.dataset.error = err;
  sec.querySelector('.caret').textContent = open?'▾':'▸';
  sec.querySelector('.name').textContent = t.name;
  // Collapsed, a section header is a summary line: state, kind, series count
  // and scrape time. The driver error belongs inside, where someone asking
  // "why is this red?" has gone to look — not on the front page.
  sec.querySelector('.meta').textContent =
    (t.up?'up':'DOWN')+' · '+t.kind+' · '+(t.up?t.series+' series · ':'')+t.duration_ms+'ms';
  sec.querySelector('.meta').title = err || '';
}

function kindLabel(kind){
  return kind==='counter' ? 'rate'
       : kind==='duration' ? 'avg duration'
       : kind==='magnitude' ? 'latest' : '';
}
function esc(s){ return String(s??'').replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c])); }

