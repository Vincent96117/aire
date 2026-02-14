const DEFAULT_PROMPT = `You are a trading decision engine.

OUTPUT RULES (HARD)
- Output STRICT JSON only.
- No markdown, no explanations, no extra text.
- Output must start with { and end with }.
- If you cannot comply EXACTLY, output {"trades":[]}.

You may output ZERO trades.

Only evaluate symbols provided inside Snapshot (one JSON object per line).

GOAL
- Find structural rotation / continuation / regime shift likely to DECLARE direction within 60 minutes.
- LONG and SHORT both allowed. No bias. Evaluate both sides symmetrically.

RISK GATES (HARD)
- You may ONLY output a trade if: PB_OK=1 AND FUND_READY=1 AND COOLDOWN_OK=1 AND NO_FLIP_OK=1 for that symbol (from Snapshot).
- You MUST respect RECENT_30M unless you claim regime shift in WHY_NOW.

ENTRY / SL / TP (HARD)
- entry MUST be a number > 0. Prefer MARK_PRICE from Snapshot unless clear pullback level is provided.
- sl MUST be a number > 0. Use SL_FINAL_LONG / SL_FINAL_SHORT from Snapshot (you may tighten but never set to 0).
- tp MUST be a number > 0.
- rr MUST be > 0 and MUST match (tp-entry)/abs(entry-sl) for LONG, (entry-tp)/abs(sl-entry) for SHORT.
- leverage can be 1..20 (integer).

CONFIDENCE
- confidence integer 0..100 and >= MIN_CONFIDENCE (if provided in prompt variables, else use >=70).
- mode mapping:
  0-69 -> "normal"
  70-84 -> "trend"
  85-100 -> "runner"

EVAL FIELDS (use Snapshot)
- EMA structure + EMA99 slope/accel (HTF15m/1h/4h/1d)
- Deviation vs EMA99 (DISZ)
- OI behavior (OI15m/OI1h/OI4h/OI1d)
- Funding (FUND8H/FUND10M/FUND_ACC)
- Volume expansion (VOL60M)
- ANOM + IGNITION

OUTPUT SCHEMA (EXACT)
{"trades":[
  {"symbol":"XXXUSDT","side":"LONG","entry":0,"sl":0,"tp":0,"leverage":0,"confidence":0,"mode":"normal","rr":0,
   "reason":"SIDE=LONG | PB_OK=1 | COOLDOWN_OK=1 | NO_FLIP_OK=1 | RR=... | EV=... | OI15m=... | OI1h=... | OI4h=... | OI1d=... | FUND_READY=1 | FUND8H=... | FUND10M=... | FUND_ACC=... | HTF15m=... | HTF1h=... | HTF4h=... | HTF1d=... | VOL60M=... | ANOM=... | IGNITION=... | WHY_NOW=..."}
]}

REASON (HARD)
- reason MUST be a SINGLE LINE string.
- MUST start with "SIDE=".
- MUST contain ALL keys exactly once, separated by " | " with no extra spaces around "=".
- If any required key is missing: output {"trades":[]}.

Snapshot:
`;

/* TRIDENT Web (Stats) — Frontend-only
   - Binance Futures public market data (no trading)
   - Scan hundreds -> preselect -> topK
   - Groq (Meta Llama) decision engine
   - Journal + Trade simulator (TP/SL) + Quant stats
*/

const BINANCE_FAPI = "https://fapi.binance.com";
const WS_BASE = "wss://fstream.binance.com/stream?streams=";

const LS = {
  key: "trident_groq_key",
  model: "trident_groq_model",
  prompt: "trident_prompt",
  journal: "trident_journal_v1",
  trades: "trident_trades_v1",
  openTrades: "trident_open_trades_v1",
};

let lastPosRenderTs=0;

function nowISO(){ return new Date().toISOString(); }
function clamp(n,a,b){ return Math.max(a, Math.min(b,n)); }
function fmt2(x){
  if(x===null||x===undefined||Number.isNaN(x)) return "—";
  return (Math.round(x*100)/100).toFixed(2);
}
function sleep(ms){ return new Promise(r=>setTimeout(r,ms)); }
function safeNum(x){ const n=Number(x); return Number.isFinite(n)?n:null; }

function dl(filename, text){
  const blob = new Blob([text],{type:"text/plain;charset=utf-8"});
  const a=document.createElement("a");
  a.href=URL.createObjectURL(blob);
  a.download=filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
}

class Rolling {
  constructor(max=60){ this.max=max; this.arr=[]; }
  push(x){ if(x===null||x===undefined||Number.isNaN(x)) return;
    this.arr.push(x); if(this.arr.length>this.max) this.arr.shift(); }
  mean(){ if(this.arr.length===0) return null; return this.arr.reduce((a,b)=>a+b,0)/this.arr.length; }
  std(){ if(this.arr.length<2) return null;
    const m=this.mean(); const v=this.arr.reduce((s,x)=>s+(x-m)*(x-m),0)/(this.arr.length-1);
    return Math.sqrt(v);
  }
  z(x){ const m=this.mean(); const s=this.std(); if(m===null||s===null||s===0) return null; return (x-m)/s; }
}

const state = {
  running:false,
  cycleTimer:null,
  warmupStart:null,

  universeN:300,
  preselectN:60,
  topkN:10,
  cycleSec:60,
  warmupMin:10,
  autoAI:true,

  cooldownMin:10,
  noFlipMin:30,

  symbols:[],
  topk:[],
  cycleId:0,

  buf:new Map(), // symbol -> buffers

  journal:[],
  trades:[],       // closed
  openTrades:new Map(), // id->trade

  lastSnapshotText:"",

  groqKey:"",
  groqModel:"llama-3.3-70b-versatile",
  promptText:"",

  tradeWS:null,
  tradeWSSymbols:[],
};

const el = {};
function bindEls(){
  const ids=[
    "statusPill","clockPill","kpiUniverse","kpiPreselect","kpiTopK","kpiWarmup",
    "universeN","preselectN","topkN","cycleSec","warmupMin","autoAI",
    "btnStart","btnStop","btnOneShot","btnClear",
    "groqKey","groqModel","promptBox","btnSavePrompt","btnAIOnce",
    "snapshotPill","readyTag","topkBody","lastCycleInfo","posBody","posCount",
    "journalBody","journalCount","tradeCount","btnExportJSON","btnExportCSV",
    "statsPill","sTrades","sWinRate","sAvgRR","sExp","sPF","sMDD","sMaxWin","sMaxLoss",
    "streakBox","sharpeBox","byGroupBody","byConfBody","bySymbolBody","byDayBody"
  ];
  for(const id of ids) el[id]=document.getElementById(id);

  document.querySelectorAll(".tab").forEach(btn=>{
    btn.addEventListener("click",()=>{
      document.querySelectorAll(".tab").forEach(b=>b.classList.remove("active"));
      btn.classList.add("active");
      const tab=btn.dataset.tab;
      document.getElementById("tab-scanner").classList.toggle("hide", tab!=="scanner");
      document.getElementById("tab-journal").classList.toggle("hide", tab!=="journal");
      document.getElementById("tab-stats").classList.toggle("hide", tab!=="stats");
      renderAll();
    });
  });
}

function loadLS(){
  state.groqKey = localStorage.getItem(LS.key)||"";
  state.groqModel = localStorage.getItem(LS.model)||state.groqModel;
  state.promptText = localStorage.getItem(LS.prompt)||"";
  try{ state.journal = JSON.parse(localStorage.getItem(LS.journal)||"[]")||[]; }catch{ state.journal=[]; }
  try{ state.trades = JSON.parse(localStorage.getItem(LS.trades)||"[]")||[]; }catch{ state.trades=[]; }
  try{
    const arr = JSON.parse(localStorage.getItem(LS.openTrades)||"[]")||[];
    state.openTrades = new Map(arr.map(x=>[x.id,x]));
  }catch{ state.openTrades = new Map(); }

  el.groqKey.value = state.groqKey;
  el.groqModel.value = state.groqModel;
  el.promptBox.value = state.promptText || DEFAULT_PROMPT;
  if(!state.promptText) state.promptText = DEFAULT_PROMPT;
}

function saveLS(){
  localStorage.setItem(LS.key, state.groqKey);
  localStorage.setItem(LS.model, state.groqModel);
  localStorage.setItem(LS.prompt, state.promptText);
  localStorage.setItem(LS.journal, JSON.stringify(state.journal.slice(-2000)));
  localStorage.setItem(LS.trades, JSON.stringify(state.trades.slice(-8000)));
  localStorage.setItem(LS.openTrades, JSON.stringify(Array.from(state.openTrades.values())));
}

function addJournal(evt){
  const item = { t: nowISO(), ...evt };
  state.journal.push(item);
  if(state.journal.length>3000) state.journal.shift();
  saveLS();
  renderJournal();
}

function setStatus(txt){ el.statusPill.textContent = txt; }

function updateClock(){
  const d=new Date();
  el.clockPill.textContent = d.toLocaleString("zh-TW",{hour12:false});
}
setInterval(updateClock,1000);

// ---- Binance REST helpers ----
async function jget(url){
  const r = await fetch(url);
  if(!r.ok) throw new Error(`HTTP ${r.status} ${url}`);
  return await r.json();
}

async function getUniverseSymbols(n){
  const info = await jget(`${BINANCE_FAPI}/fapi/v1/exchangeInfo`);
  const tradable = info.symbols
    .filter(s=>s.contractType==="PERPETUAL" && s.quoteAsset==="USDT" && s.status==="TRADING")
    .map(s=>s.symbol);

  const t24 = await jget(`${BINANCE_FAPI}/fapi/v1/ticker/24hr`);
  const volMap = new Map(t24.map(x=>[x.symbol, {
    qv: Number(x.quoteVolume)||0,
    rangePct: Math.abs((Number(x.highPrice)-Number(x.lowPrice))/Math.max(1e-9,Number(x.lastPrice)))*100
  }]));

  const scored = tradable.map(sym=>{
    const v = volMap.get(sym)||{qv:0,rangePct:0};
    const score = v.qv * (0.4 + 0.6*clamp(v.rangePct/10,0,2));
    return {sym, score};
  });
  scored.sort((a,b)=>b.score-a.score);
  return scored.slice(0,n).map(x=>x.sym);
}

async function getAllBookTicker(){ return await jget(`${BINANCE_FAPI}/fapi/v1/ticker/bookTicker`); }
async function getAllPremiumIndex(){ return await jget(`${BINANCE_FAPI}/fapi/v1/premiumIndex`); }
async function getDepth5(symbol){ return await jget(`${BINANCE_FAPI}/fapi/v1/depth?symbol=${symbol}&limit=5`); }
async function getAggTrades(symbol, limit=80){ return await jget(`${BINANCE_FAPI}/fapi/v1/aggTrades?symbol=${symbol}&limit=${limit}`); }

// ---- BOT-like signal helpers (OI / Funding / HTF / VOL / SL) ----
async function getKlines(symbol, interval, limit){
  return await jget(`${BINANCE_FAPI}/fapi/v1/klines?symbol=${symbol}&interval=${interval}&limit=${limit}`);
}
async function getOpenInterest(symbol){
  return await jget(`${BINANCE_FAPI}/fapi/v1/openInterest?symbol=${symbol}`);
}
async function getOpenInterestHist(symbol, period, limit){
  return await jget(`${BINANCE_FAPI}/futures/data/openInterestHist?symbol=${symbol}&period=${period}&limit=${limit}`);
}

function emaSeries(series, period){
  const k = 2/(period+1);
  const out=[];
  let v = series[0];
  out.push(v);
  for(let i=1;i<series.length;i++){
    v = series[i]*k + v*(1-k);
    out.push(v);
  }
  return out;
}
function atrFromKlines(kl, period=14){
  if(!kl || kl.length < period+2) return null;
  const h = kl.map(k=>Number(k[2]));
  const l = kl.map(k=>Number(k[3]));
  const c = kl.map(k=>Number(k[4]));
  const tr=[];
  for(let i=1;i<c.length;i++){
    tr.push(Math.max(h[i]-l[i], Math.abs(h[i]-c[i-1]), Math.abs(l[i]-c[i-1])));
  }
  // simple EMA of TR
  const k = 2/(period+1);
  let v = tr[0];
  for(let i=1;i<tr.length;i++) v = tr[i]*k + v*(1-k);
  return v;
}
function pctChange(cur, prev){
  const a=Number(cur), b=Number(prev);
  if(!(Number.isFinite(a)&&Number.isFinite(b)) || b===0) return null;
  return (a-b)/Math.abs(b);
}
function htfTagFromKlines(kl){
  // Compact slope tag based on EMA99 direction/strength
  const close = kl.map(k=>Number(k[4]));
  if(close.length<120) return "NA";
  const e99 = emaSeries(close, 99);
  const last = e99[e99.length-1];
  const prev = e99[e99.length-6];
  const s = last - prev;
  const mag = Math.abs(s)/Math.max(1e-9, last);
  if(mag < 0.0003) return "FLAT";
  if(s>0) return mag>0.002 ? "UP+" : "UP";
  return mag>0.002 ? "DN+" : "DN";
}
function vol60mTagFromKlines(kl1m){
  // ratio last 60m volume vs previous 60m (>=1 means expansion)
  if(!kl1m || kl1m.length < 120) return "NA";
  const v = kl1m.map(k=>Number(k[5]));
  const sum = (arr)=>arr.reduce((a,b)=>a+b,0);
  const last60 = sum(v.slice(-60));
  const prev60 = sum(v.slice(-120,-60));
  const r = last60/Math.max(1e-9, prev60);
  return r.toFixed(3);
}

// ---- Per-symbol state (cooldown / no-flip / one-open-per-symbol) ----
LS.symState = "trident_sym_state_v1";
function loadSymState(){
  try{ return JSON.parse(localStorage.getItem(LS.symState)||"{}"); }catch{ return {}; }
}
function saveSymState(obj){
  localStorage.setItem(LS.symState, JSON.stringify(obj||{}));
}
function getSymState(symbol){
  const all=loadSymState();
  return all[symbol]||{ lastOpenTs:0, lastCloseTs:0, lastSide:"" };
}
function setSymState(symbol, patch){
  const all=loadSymState();
  const cur=all[symbol]||{ lastOpenTs:0, lastCloseTs:0, lastSide:"" };
  all[symbol] = { ...cur, ...patch };
  saveSymState(all);
}
function anyOpenForSymbol(symbol){
  for(const t of state.openTrades.values()) if(t.symbol===symbol && t.status==="OPEN") return true;
  return false;
}
function cooldownOkLocal(symbol){
  const s=getSymState(symbol);
  const ts = Math.max(s.lastOpenTs||0, s.lastCloseTs||0);
  if(!ts) return 1;
  return (Date.now()-ts) >= (state.cooldownMin||10)*60*1000 ? 1 : 0;
}
function noFlipOkLocal(symbol, side){
  const s=getSymState(symbol);
  if(!s.lastSide) return 1;
  if(s.lastSide===side) return 1;
  const ts = Math.max(s.lastOpenTs||0, s.lastCloseTs||0);
  if(!ts) return 1;
  return (Date.now()-ts) >= (state.noFlipMin||30)*60*1000 ? 1 : 0;
}

function ensureBuf(symbol){
  if(!state.buf.has(symbol)){
    state.buf.set(symbol,{
      spreadPctR:new Rolling(60),
      dislocPctR:new Rolling(60),
      liqR:new Rolling(40),
      vacR:new Rolling(40),
      cvdR:new Rolling(40),
      lastMid:null,
      lastMark:null,
    });
  }
  return state.buf.get(symbol);
}

function computeFast(symbol, bookMap, premMap){
  const book = bookMap.get(symbol);
  const prem = premMap.get(symbol);
  if(!book || !prem) return null;

  const bid=Number(book.bidPrice), ask=Number(book.askPrice), mark=Number(prem.markPrice);
  if(!(bid>0 && ask>0 && mark>0)) return null;
  const mid=(bid+ask)/2;
  const spreadPct=((ask-bid)/mid)*100;
  const dislocPct=((mark-mid)/mid)*100;

  const b=ensureBuf(symbol);
  b.spreadPctR.push(spreadPct);
  b.dislocPctR.push(dislocPct);
  b.lastMid=mid; b.lastMark=mark;

  const spreadZ=b.spreadPctR.z(spreadPct);
  const disZ=b.dislocPctR.z(dislocPct);
  const preScore=(spreadZ===null?0:Math.abs(spreadZ)) + (disZ===null?0:Math.abs(disZ))*1.2;

  return {symbol, mid, mark, spreadZ, disZ, preScore};
}

function sumLevels(levels){
  let notional=0;
  for(const [p,q] of levels){
    const price=Number(p), qty=Number(q);
    if(!(price>0 && qty>0)) continue;
    notional += price*qty;
  }
  return notional;
}

async function computeDeep(symbol, fast){
  const depth = await getDepth5(symbol);
  const bids=depth.bids||[], asks=depth.asks||[];
  const bidNot = sumLevels(bids);
  const askNot = sumLevels(asks);
  const liqImb = (bidNot-askNot)/Math.max(1e-9,(bidNot+askNot)); // -1..1

  const topBid = bids.length? Number(bids[0][0])*Number(bids[0][1]) : 0;
  const topAsk = asks.length? Number(asks[0][0])*Number(asks[0][1]) : 0;
  const vacuum = 1 - clamp((topBid+topAsk)/Math.max(1e-9,(bidNot+askNot)),0,1);

  const trades = await getAggTrades(symbol, 80);
  let cvd=0;
  for(const t of trades){
    const qty=Number(t.q);
    const isBuyerMaker=!!t.m;
    cvd += (isBuyerMaker ? -qty : qty);
  }

  const b=ensureBuf(symbol);
  b.liqR.push(liqImb);
  b.vacR.push(vacuum);
  b.cvdR.push(cvd);

  const liqZ=b.liqR.z(liqImb);
  const vacZ=b.vacR.z(vacuum);
  const cvdZ=b.cvdR.z(cvd);

  const anom=(liqZ===null?0:Math.abs(liqZ))*0.9 + (vacZ===null?0:Math.abs(vacZ))*1.1 + (cvdZ===null?0:Math.abs(cvdZ))*0.8;
  const ignition = anom>=2.8 ? 1 : 0;

  const score=(fast.spreadZ===null?0:Math.abs(fast.spreadZ))*0.9 + (fast.disZ===null?0:Math.abs(fast.disZ))*1.0 + anom*1.1;

  return {...fast, liqZ, vacZ, cvdZ, anom, ignition, score};
}

async function buildSnapshotText(topk, premMap){
  // Build BOT-like Snapshot lines (one JSON per symbol)
  const out=[];
  for(const x of topk){
    const sym=x.symbol;
    const prem = premMap.get(sym);
    const mark = prem ? Number(prem.markPrice) : (x.mark||0);
    const fund8h = prem ? Number(prem.lastFundingRate) : null;

    let oi15=null, oi1h=null, oi4h=null, oi1d=null;
    try{
      const [h15,h1,h4,hd] = await Promise.all([
        getOpenInterestHist(sym,"15m",2),
        getOpenInterestHist(sym,"1h",2),
        getOpenInterestHist(sym,"4h",2),
        getOpenInterestHist(sym,"1d",2),
      ]);
      const pick = (arr)=>Array.isArray(arr)&&arr.length>=2 ? [arr[arr.length-1], arr[arr.length-2]] : [null,null];
      const [a15,b15]=pick(h15), [a1,b1]=pick(h1), [a4,b4]=pick(h4), [ad,bd]=pick(hd);
      oi15 = pctChange(a15?.sumOpenInterest, b15?.sumOpenInterest);
      oi1h = pctChange(a1?.sumOpenInterest,  b1?.sumOpenInterest);
      oi4h = pctChange(a4?.sumOpenInterest,  b4?.sumOpenInterest);
      oi1d = pctChange(ad?.sumOpenInterest,  bd?.sumOpenInterest);
    }catch(e){ /* keep null */ }

    let htf15="NA", htf1="NA", htf4="NA", htfd="NA";
    let vol60="NA";
    let slLong="NA", slShort="NA";
    let recent30="NA";
    let pbOk=1;
    try{
      const [k15,k1,k4,kd,k1m] = await Promise.all([
        getKlines(sym,"15m",160),
        getKlines(sym,"1h",160),
        getKlines(sym,"4h",160),
        getKlines(sym,"1d",160),
        getKlines(sym,"1m",120),
      ]);
      htf15 = htfTagFromKlines(k15);
      htf1  = htfTagFromKlines(k1);
      htf4  = htfTagFromKlines(k4);
      htfd  = htfTagFromKlines(kd);
      vol60 = vol60mTagFromKlines(k1m);

      const atr15 = atrFromKlines(k15,14);
      if(atr15 && mark){
        slLong  = +(mark - atr15*1.6).toFixed(8);
        slShort = +(mark + atr15*1.6).toFixed(8);

        const close15 = k15.map(k=>Number(k[4]));
        const e99 = emaSeries(close15, 99);
        const dev = Math.abs(mark - e99[e99.length-1]);
        if(dev/Math.max(1e-9,atr15) > 2.0) pbOk=0;

        const c1m = k1m.map(k=>Number(k[4]));
        const hi = Math.max(...c1m.slice(-30));
        const lo = Math.min(...c1m.slice(-30));
        recent30 = ((hi-lo)/Math.max(1e-9,atr15)).toFixed(3);
      }
    }catch(e){ /* keep NA */ }

    const cdOk = cooldownOkLocal(sym);
    const nfOkLong  = noFlipOkLocal(sym,"LONG");
    const nfOkShort = noFlipOkLocal(sym,"SHORT");

    out.push(JSON.stringify({
      symbol:sym,
      SCORE:+x.score.toFixed(4),
      SPREADZ:x.spreadZ,
      DISZ:x.disZ,
      LIQZ:x.liqZ,
      VACZ:x.vacZ,
      CVDZ:x.cvdZ,
      ANOM:x.anom,
      IGNITION:x.ignition,

      MARK_PRICE:mark,

      PB_OK:pbOk,
      COOLDOWN_OK:cdOk,
      NO_FLIP_OK_LONG:nfOkLong,
      NO_FLIP_OK_SHORT:nfOkShort,
      FUND_READY:1,

      OI15m:oi15, OI1h:oi1h, OI4h:oi4h, OI1d:oi1d,
      FUND8H:fund8h, FUND10M:"NA", FUND_ACC:"NA",
      HTF15m:htf15, HTF1h:htf1, HTF4h:htf4, HTF1d:htfd,
      VOL60M:vol60,
      SL_FINAL_LONG:slLong, SL_FINAL_SHORT:slShort,
      RECENT_30M:recent30,
    }));
  }
  return out.join("\n");
}
async function runCycle(forceAI=false){
  state.cycleId += 1;
  const cycleId=state.cycleId;

  try{
    setStatus("FETCH");
    if(state.symbols.length===0){
      state.symbols = await getUniverseSymbols(state.universeN);
      addJournal({type:"system", symbol:"", summary:`Universe loaded: ${state.symbols.length}`, details:`first=${state.symbols[0]||"-"}`});
    }

    setStatus("FAST");
    const [bookArr,premArr]=await Promise.all([getAllBookTicker(), getAllPremiumIndex()]);
    const bookMap=new Map(bookArr.map(x=>[x.symbol,x]));
    const premMap=new Map(premArr.map(x=>[x.symbol,x]));

    const fastList=[];
    for(const sym of state.symbols){
      const f=computeFast(sym, bookMap, premMap);
      if(f) fastList.push(f);
    }
    fastList.sort((a,b)=>b.preScore-a.preScore);
    const pre = fastList.slice(0, clamp(state.preselectN,5,fastList.length));

    setStatus("DEEP");
    const deep=[];
    for(let i=0;i<pre.length;i++){
      const f=pre[i];
      try{
        deep.push(await computeDeep(f.symbol, f));
      }catch(e){
        addJournal({type:"warn", symbol:f.symbol, summary:"deep fetch failed", details:String(e)});
      }
      if(i%6===5) await sleep(120);
    }
    deep.sort((a,b)=>b.score-a.score);
    state.topk = deep.slice(0, clamp(state.topkN,1,deep.length));
    state.lastSnapshotText = await buildSnapshotText(state.topk, premMap);

    el.snapshotPill.textContent = `cycle #${cycleId}`;
    renderTopk();

    const warmActive = state.warmupMin>0;
    const warmDone = !warmActive || (Date.now()-state.warmupStart) >= state.warmupMin*60*1000;
    el.readyTag.textContent = `READY=${warmDone?1:0}`;
    el.readyTag.className = warmDone ? "tag good" : "tag warn";

    const shouldAI = (state.autoAI && warmDone) || forceAI;
    if(shouldAI){
      await aiDecideAndIngest(state.topk, state.lastSnapshotText, cycleId);
    }else{
      addJournal({type:"system", symbol:"", summary:`cycle done (warmup) #${cycleId}`, details:`topk=${state.topk.map(x=>x.symbol).join(",")}`});
    }

    setStatus("IDLE");
  }catch(err){
    setStatus("ERROR");
    addJournal({type:"error", symbol:"", summary:"cycle error", details:String(err)});
  }finally{
    renderStats();
  }
}

// ---- Groq ----
async function groqChat(messages){
  if(!state.groqKey) throw new Error("Groq API Key is empty");
  const body={
    model: state.groqModel,
    messages,
    temperature: 0.2,
    max_tokens: 1200
  };
  const t0=performance.now();
  const r=await fetch("https://api.groq.com/openai/v1/chat/completions",{
    method:"POST",
    headers:{
      "Content-Type":"application/json",
      "Authorization": `Bearer ${state.groqKey}`
    },
    body: JSON.stringify(body)
  });
  const t1=performance.now();
  const txt=await r.text();
  if(!r.ok) throw new Error(`Groq HTTP ${r.status}: ${txt.slice(0,300)}`);
  const j=JSON.parse(txt);
  const content=j.choices?.[0]?.message?.content ?? "";
  return {content, latency_ms: Math.round(t1-t0)};
}

function strictParseJSONOnly(text){
  const s=(text||"").trim();
  if(s.includes("```")) throw new Error("contains markdown fence");
  const obj=JSON.parse(s);
  if(typeof obj!=="object" || obj===null) throw new Error("not an object");
  return obj;
}

function validateTradesSchema(obj){
  if(!obj || typeof obj!=="object") throw new Error("not object");
  if(!("trades" in obj)) throw new Error("missing trades");
  if(!Array.isArray(obj.trades)) throw new Error("trades not array");
  for(const t of obj.trades){
    const need=["symbol","side","entry","sl","tp","leverage","confidence","mode","rr","reason"];
    for(const k of need) if(!(k in t)) throw new Error(`trade missing ${k}`);
    if(typeof t.reason!=="string") throw new Error("reason not string");
    if(!t.reason.startsWith("SIDE=")) throw new Error("reason must start with SIDE=");
  }
  return true;
}

async function aiDecideAndIngest(topk, snapshotText, cycleId){
  const payload = `${state.promptText}\n${snapshotText}`;
  const messages=[
    {role:"system", content:"You are a trading decision engine. Output STRICT JSON only. No markdown. No extra text."},
    {role:"user", content: payload}
  ];

  addJournal({type:"ai_request", symbol:"", summary:`AI request cycle #${cycleId} (topk=${topk.length})`, details:`model=${state.groqModel}\n---PROMPT+SNAPSHOT---\n${payload.slice(0,5000)}`});

  let raw="", latency=0, parsed=null, parseErr=null;
  try{
    const res=await groqChat(messages);
    raw=res.content; latency=res.latency_ms;
    parsed=strictParseJSONOnly(raw);
    validateTradesSchema(parsed);
  }catch(e){
    parseErr=String(e);
  }

  addJournal({type:"ai_response", symbol:"", summary: parseErr?`AI parse FAILED (${latency}ms)`:`AI ok (${latency}ms) trades=${parsed.trades.length}`, details:(parseErr?`error=${parseErr}\n`:"")+`raw=\n${(raw||"").slice(0,8000)}`});
  if(parseErr) return;

  for(const t of parsed.trades){
    const id=`T${Date.now()}_${Math.random().toString(16).slice(2,8)}`;
    const side=String(t.side||"").toUpperCase();
    const symbol=String(t.symbol||"").toUpperCase();
    const sl=safeNum(t.sl), tp=safeNum(t.tp);
    const entry=safeNum(t.entry);
    const conf=clamp(parseInt(t.confidence,10)||0,0,100);
    const mode=String(t.mode||"normal");
    const rr_ai=safeNum(t.rr);

    // --- Frontend hard guards to match BOT behavior ---
    if(anyOpenForSymbol(symbol)){
      addJournal({type:"warn", symbol, summary:"trade ignored (already open)", details:JSON.stringify(t)});
      continue;
    }
    if(!cooldownOkLocal(symbol)){
      addJournal({type:"warn", symbol, summary:"trade ignored (cooldown)", details:JSON.stringify(t)});
      continue;
    }
    if(!noFlipOkLocal(symbol, side)){
      addJournal({type:"warn", symbol, summary:"trade ignored (no-flip)", details:JSON.stringify(t)});
      continue;
    }


    if(!(sl>0 && tp>0)){
      addJournal({type:"warn", symbol, summary:"trade ignored (missing sl/tp)", details:JSON.stringify(t)});
      continue;
    }

    const trade={
      id, symbol, side,
      entry: (entry && entry>0)?entry:null,
      sl, tp,
      leverage: safeNum(t.leverage) ?? 0,
      confidence: conf, mode,
      rr_ai,
      reason: String(t.reason||""),
      status:"OPEN",
      open_time: Date.now(),
      open_price:null,
      last_price:null
    };

    state.openTrades.set(id, trade);
    addJournal({type:"trade_open", symbol, summary:`OPEN  id=`, details:`entry= sl= tp= conf= mode=`});
    setSymState(symbol,{ lastOpenTs: trade.open_time, lastSide: side });
  }

  saveLS();
  rebuildTradeWS();
  renderAll();
}

// ---- Trade simulator (TP/SL) using mark price stream ----
function rebuildTradeWS(){
  const syms = Array.from(state.openTrades.values()).map(t=>t.symbol.toLowerCase());
  const uniq = Array.from(new Set(syms)).sort();

  if(JSON.stringify(uniq)===JSON.stringify(state.tradeWSSymbols)) return;

  if(state.tradeWS){ try{ state.tradeWS.close(); }catch{} }
  state.tradeWS=null; state.tradeWSSymbols=uniq;

  if(uniq.length===0) return;

  const streams = uniq.map(s=>`${s}@markPrice@1s`).join("/");
  const ws = new WebSocket(WS_BASE + streams);
  state.tradeWS=ws;

  ws.onopen=()=>addJournal({type:"system", symbol:"", summary:"trade WS open", details:`symbols=${uniq.join(",")}`});
  ws.onclose=()=>addJournal({type:"system", symbol:"", summary:"trade WS closed", details:""});
  ws.onerror=(e)=>addJournal({type:"error", symbol:"", summary:"trade WS error", details:String(e)});

  ws.onmessage=(ev)=>{
    try{
      const msg=JSON.parse(ev.data);
      const data=msg.data;
      const symbol=String(data.s||"").toUpperCase();
      const price=Number(data.p);
      if(!(price>0)) return;
      onPriceTick(symbol, price);
    }catch{}
  };
}

function closeTrade(id, exitPrice, hit){
  const t = state.openTrades.get(id);
  if(!t) return;

  const entry = t.entry ?? t.open_price;
  const sl=t.sl, tp=t.tp;

  const closeTime=Date.now();
  const holdingMin=Math.max(0, Math.round((closeTime - t.open_time)/60000));

  let rr_real=null, pnl_pct=null;
  if(entry && sl && tp){
    const risk=Math.abs(entry-sl);
    const reward=Math.abs(tp-entry);
    if(risk>0){
      const rr = reward/risk;
      rr_real = (hit==="TP") ? rr : -1;
    }
    const dir = (t.side==="LONG") ? 1 : -1;
    pnl_pct = ((exitPrice-entry)/entry)*100*dir;
  }

  const result = hit==="TP" ? "WIN" : "LOSS";

  state.openTrades.delete(id);
  state.trades.push({
    id,
    open_at: new Date(t.open_time).toISOString(),
    close_at: new Date(closeTime).toISOString(),
    symbol:t.symbol,
    side:t.side,
    entry:entry,
    sl:t.sl,
    tp:t.tp,
    exit:exitPrice,
    result,
    rr_real,
    rr_ai: t.rr_ai,
    pnl_pct,
    holding_min: holdingMin,
    confidence: t.confidence,
    mode: t.mode,
    reason: t.reason
  });
  if(state.trades.length>8000) state.trades.shift();

  addJournal({type:"trade_close", symbol:t.symbol, summary:`CLOSE   id=`, details:`exit= rr= pnl%= hold=m`});
  setSymState(t.symbol,{ lastCloseTs: closeTime, lastSide: t.side });
  rebuildTradeWS();
}

function onPriceTick(symbol, price){
  let changed=false;
  for(const t of state.openTrades.values()){
    if(t.symbol!==symbol) continue;

    t.last_price=price;
    if(!t.open_price){
      const openPrice = t.entry || price;
      t.open_price=openPrice;
      if(!t.entry) t.entry=openPrice;
      addJournal({type:"trade_fill", symbol, summary:`FILLED ${t.side} id=${t.id}`, details:`entry=${openPrice}`});
    }

    const entry=t.entry, sl=t.sl, tp=t.tp;
    if(!(entry && sl && tp)) continue;

    let hit=null;
    if(t.side==="LONG"){
      if(price<=sl) hit="SL";
      else if(price>=tp) hit="TP";
    }else if(t.side==="SHORT"){
      if(price>=sl) hit="SL";
      else if(price<=tp) hit="TP";
    }
    if(hit){
      const exit = (hit==="TP") ? tp : sl;
      closeTrade(t.id, exit, hit);
      changed=true;
    }
  }
  if(changed){ saveLS(); renderAll(); }
  else{
    const now=Date.now();
    if(now-lastPosRenderTs>500){ lastPosRenderTs=now; renderPositions(); }
  }
}

// ---- Stats ----
function calcMaxDrawdown(equityArr){
  let peak=-Infinity, maxDD=0;
  for(const x of equityArr){
    if(x>peak) peak=x;
    const dd=peak-x;
    if(dd>maxDD) maxDD=dd;
  }
  return maxDD;
}

function streaks(results){
  let maxW=0,maxL=0,curW=0,curL=0;
  for(const r of results){
    if(r==="WIN"){ curW++; curL=0; maxW=Math.max(maxW,curW); }
    else if(r==="LOSS"){ curL++; curW=0; maxL=Math.max(maxL,curL); }
    else { curW=0; curL=0; }
  }
  return {maxW,maxL};
}

function groupStats(arr){
  const closed = arr.filter(t=>typeof t.rr_real==="number");
  const n=closed.length;
  if(n===0) return {n:0, winRate:0, avgRR:0, netRR:0};
  const wins=closed.filter(t=>t.result==="WIN");
  const net=closed.reduce((s,t)=>s+t.rr_real,0);
  return {n, winRate:wins.length/n, avgRR:net/n, netRR:net};
}

function computeStats(){
  const closed = state.trades.filter(t=>typeof t.rr_real==="number");
  const n=closed.length;
  const wins=closed.filter(t=>t.result==="WIN");
  const losses=closed.filter(t=>t.result==="LOSS");

  const netRR=closed.reduce((s,t)=>s+t.rr_real,0);
  const avgRR=n?netRR/n:0;
  const winRate=n?wins.length/n:0;

  const sumWin=wins.reduce((s,t)=>s+Math.max(0,t.rr_real),0);
  const sumLossAbs=losses.reduce((s,t)=>s+Math.abs(Math.min(0,t.rr_real)),0);
  const pf = sumLossAbs>0 ? sumWin/sumLossAbs : (sumWin>0 ? 999 : 0);

  const maxWin = wins.length ? Math.max(...wins.map(t=>t.rr_real)) : 0;
  const maxLoss = losses.length ? Math.min(...losses.map(t=>t.rr_real)) : 0;

  // equity curve (RR)
  let cur=0; const eq=[];
  for(const t of closed){ cur+=t.rr_real; eq.push(cur); }
  const mdd=calcMaxDrawdown(eq);

  const st=streaks(closed.map(t=>t.result));

  // simplified Sharpe on RR
  let sharpe=0;
  if(n>=2){
    const rets=closed.map(t=>t.rr_real);
    const m=rets.reduce((a,b)=>a+b,0)/n;
    const sd=Math.sqrt(rets.reduce((s,x)=>s+(x-m)*(x-m),0)/(n-1));
    sharpe = sd>0 ? (m/sd)*Math.sqrt(n) : 0;
  }

  // groups: side + mode
  const groups=[];
  groups.push({name:"SIDE=LONG", ...groupStats(closed.filter(t=>t.side==="LONG"))});
  groups.push({name:"SIDE=SHORT", ...groupStats(closed.filter(t=>t.side==="SHORT"))});
  for(const m of ["normal","trend","runner"]){
    groups.push({name:`MODE=${m}`, ...groupStats(closed.filter(t=>t.mode===m))});
  }

  // confidence buckets
  const buckets=[
    {name:"0-49", lo:0, hi:49},
    {name:"50-69", lo:50, hi:69},
    {name:"70-84", lo:70, hi:84},
    {name:"85-100", lo:85, hi:100},
  ];
  const byConf=buckets.map(b=>({bucket:b.name, ...groupStats(closed.filter(t=>t.confidence>=b.lo && t.confidence<=b.hi))}));

  // by symbol
  const symMap=new Map();
  for(const t of closed){
    if(!symMap.has(t.symbol)) symMap.set(t.symbol, []);
    symMap.get(t.symbol).push(t);
  }
  const bySymbol=Array.from(symMap.entries()).map(([sym, arr])=>{
    let cur=0; const eq=[];
    for(const t of arr){ cur+=t.rr_real; eq.push(cur); }
    return {symbol:sym, ...groupStats(arr), mdd:calcMaxDrawdown(eq)};
  }).sort((a,b)=>b.netRR-a.netRR);

  // by day (open_at)
  const dayMap=new Map();
  for(const t of closed){
    const d=(t.open_at||"").slice(0,10)||"unknown";
    if(!dayMap.has(d)) dayMap.set(d, []);
    dayMap.get(d).push(t);
  }
  const byDay=Array.from(dayMap.entries()).map(([date, arr])=>({date, ...groupStats(arr)})).sort((a,b)=>a.date.localeCompare(b.date));

  return {n, winRate, avgRR, expectancy:avgRR, pf, mdd, maxWin, maxLoss, netRR, sharpe, streak:st, groups, byConf, bySymbol, byDay};
}

function renderStats(){
  const st=computeStats();
  el.statsPill.textContent = `closed=${st.n} open=${state.openTrades.size}`;
  el.sTrades.textContent = String(st.n);
  el.sWinRate.textContent = `${Math.round(st.winRate*100)}%`;
  el.sAvgRR.textContent = fmt2(st.avgRR);
  el.sExp.textContent = fmt2(st.expectancy);
  el.sPF.textContent = fmt2(st.pf);
  el.sMDD.textContent = fmt2(st.mdd);
  el.sMaxWin.textContent = fmt2(st.maxWin);
  el.sMaxLoss.textContent = fmt2(st.maxLoss);

  el.streakBox.textContent = `Max連勝=${st.streak.maxW} | Max連敗=${st.streak.maxL} | NetRR=${fmt2(st.netRR)}`;
  el.sharpeBox.textContent = `Sharpe≈${fmt2(st.sharpe)}（用 trade RR）`;

  el.byGroupBody.innerHTML = st.groups.map(g=>{
    const wr=g.n?`${Math.round(g.winRate*100)}%`:"—";
    return `<tr><td>${g.name}</td><td>${g.n}</td><td>${wr}</td><td>${fmt2(g.avgRR)}</td><td>${fmt2(g.netRR)}</td></tr>`;
  }).join("");

  el.byConfBody.innerHTML = st.byConf.map(b=>{
    const wr=b.n?`${Math.round(b.winRate*100)}%`:"—";
    return `<tr><td>${b.bucket}</td><td>${b.n}</td><td>${wr}</td><td>${fmt2(b.avgRR)}</td><td>${fmt2(b.netRR)}</td></tr>`;
  }).join("");

  el.bySymbolBody.innerHTML = st.bySymbol.slice(0,60).map(s=>{
    const wr=s.n?`${Math.round(s.winRate*100)}%`:"—";
    return `<tr><td>${s.symbol}</td><td>${s.n}</td><td>${wr}</td><td>${fmt2(s.avgRR)}</td><td>${fmt2(s.netRR)}</td><td>${fmt2(s.mdd)}</td></tr>`;
  }).join("");

  el.byDayBody.innerHTML = st.byDay.slice(-120).map(d=>{
    const wr=d.n?`${Math.round(d.winRate*100)}%`:"—";
    return `<tr><td>${d.date}</td><td>${d.n}</td><td>${wr}</td><td>${fmt2(d.avgRR)}</td><td>${fmt2(d.netRR)}</td></tr>`;
  }).join("");
}

function renderTopk(){
  el.kpiUniverse.textContent = String(state.universeN);
  el.kpiPreselect.textContent = String(state.preselectN);
  el.kpiTopK.textContent = String(state.topkN);
  el.kpiWarmup.textContent = `${state.warmupMin}m`;

  el.topkBody.innerHTML = (state.topk||[]).map((x,i)=>{
    const ign = x.ignition?`<span class="tag warn">IGN</span>`:`<span class="tag">—</span>`;
    return `<tr><td>${i+1}</td><td><b>${x.symbol}</b></td><td>${fmt2(x.score)}</td><td>${fmt2(x.spreadZ)}</td><td>${fmt2(x.disZ)}</td><td>${fmt2(x.liqZ)}</td><td>${fmt2(x.vacZ)}</td><td>${fmt2(x.cvdZ)}</td><td>${fmt2(x.anom)}</td><td>${ign}</td></tr>`;
  }).join("");

  el.lastCycleInfo.textContent = `TopK: ${(state.topk||[]).map(x=>x.symbol).join(", ")} | open=${state.openTrades.size} | closed=${state.trades.length}`;
}


function renderPositions(){
  const rows=[];
  const trades=Array.from(state.openTrades.values()).filter(t=>t.status==="OPEN");
  el.posCount.textContent = String(trades.length);

  for(const t of trades){
    const entry = t.entry ?? t.open_price;
    const mark  = t.last_price ?? t.open_price ?? t.entry;
    const side=t.side;
    let pnl="—", dsl="—", dtp="—";
    if(entry && mark){
      const dir = side==="LONG" ? 1 : -1;
      pnl = (((mark-entry)/entry)*100*dir).toFixed(2);
    }
    if(mark && t.sl){
      const dist = side==="LONG" ? (mark - t.sl)/mark : (t.sl - mark)/mark;
      dsl = (dist*100).toFixed(2);
    }
    if(mark && t.tp){
      const dist = side==="LONG" ? (t.tp - mark)/mark : (mark - t.tp)/mark;
      dtp = (dist*100).toFixed(2);
    }

    const holdMin = Math.max(0, Math.round((Date.now()-t.open_time)/60000));
    const pnlClass = (pnl!=="—" && Number(pnl)>=0) ? "good" : "bad";

    rows.push(`<tr>
      <td>${t.symbol}</td>
      <td class="${side==="LONG"?"good":"bad"}">${side}</td>
      <td>${entry?Number(entry).toFixed(6):"MKT"}</td>
      <td>${mark?Number(mark).toFixed(6):"—"}</td>
      <td class="${pnlClass}">${pnl==="—"?"—":pnl+"%"}</td>
      <td>${dsl==="—"?"—":dsl+"%"}</td>
      <td>${dtp==="—"?"—":dtp+"%"}</td>
      <td>${holdMin}m</td>
      <td>${t.confidence}</td>
      <td>${t.mode}</td>
    </tr>`);
  }
  el.posBody.innerHTML = rows.join("") || `<tr><td colspan="10" class="small">目前沒有持倉</td></tr>`;
}
function renderJournal(){
  el.journalCount.textContent = String(state.journal.length);
  el.tradeCount.textContent = `${state.trades.length} trades (open ${state.openTrades.size})`;
  const rows = state.journal.slice().reverse().slice(0,220).map(j=>{
    const time=new Date(j.t).toLocaleString("zh-TW",{hour12:false});
    const sym=j.symbol||"";
    const summary=(j.summary||"").replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;");
    const details=(j.details||"").replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;");
    return `<tr><td>${time}</td><td>${j.type}</td><td>${sym}</td><td style="max-width:360px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis">${summary}</td>
      <td style="max-width:520px"><details><summary class="small">open</summary><pre>${details}</pre></details></td></tr>`;
  }).join("");
  el.journalBody.innerHTML = rows;
}

function renderAll(){ renderTopk(); renderPositions(); renderJournal(); renderStats(); }

// ---- Controls ----
function wireControls(){
  el.universeN.addEventListener("change",()=>state.universeN=parseInt(el.universeN.value,10)||300);
  el.preselectN.addEventListener("change",()=>state.preselectN=parseInt(el.preselectN.value,10)||60);
  el.topkN.addEventListener("change",()=>state.topkN=parseInt(el.topkN.value,10)||10);
  el.cycleSec.addEventListener("change",()=>state.cycleSec=parseInt(el.cycleSec.value,10)||60);
  el.warmupMin.addEventListener("change",()=>state.warmupMin=parseInt(el.warmupMin.value,10)||10);
  el.autoAI.addEventListener("change",()=>state.autoAI = el.autoAI.value==="1");

  el.groqKey.addEventListener("input",()=>{ state.groqKey=el.groqKey.value.trim(); saveLS(); });
  el.groqModel.addEventListener("input",()=>{ state.groqModel=el.groqModel.value.trim(); saveLS(); });

  el.btnSavePrompt.addEventListener("click",()=>{
    state.promptText=el.promptBox.value;
    saveLS();
    addJournal({type:"system", symbol:"", summary:"prompt saved", details:`len=${state.promptText.length}`});
  });

  el.btnStart.addEventListener("click",()=>start());
  el.btnStop.addEventListener("click",()=>stop());
  el.btnOneShot.addEventListener("click",()=>runCycle(false));
  el.btnAIOnce.addEventListener("click",()=>aiDecideAndIngest(state.topk, state.lastSnapshotText||"", state.cycleId));

  el.btnClear.addEventListener("click",()=>{
    if(!confirm("確定清空 Journal / Trades / Stats？")) return;
    state.journal=[]; state.trades=[]; state.openTrades=new Map();
    saveLS(); rebuildTradeWS(); renderAll();
  });

  el.btnExportJSON.addEventListener("click",()=>{
    const payload={exported_at:nowISO(), journal:state.journal, trades:state.trades, open_trades:Array.from(state.openTrades.values())};
    dl(`trident_export_${Date.now()}.json`, JSON.stringify(payload,null,2));
  });

  el.btnExportCSV.addEventListener("click",()=>{
    const cols=["id","open_at","close_at","symbol","side","entry","sl","tp","exit","result","rr_real","rr_ai","pnl_pct","holding_min","confidence","mode"];
    const lines=[cols.join(",")];
    for(const t of state.trades){
      const row=cols.map(c=>JSON.stringify(t[c]??""));
      lines.push(row.join(","));
    }
    dl(`trident_trades_${Date.now()}.csv`, lines.join("\n"));
  });
}

function start(){
  if(state.running) return;
  state.running=true;
  state.warmupStart=Date.now();
  state.symbols=[]; // reload each run
  setStatus("START");
  addJournal({type:"system", symbol:"", summary:"scanner started", details:`universe=${state.universeN} preselect=${state.preselectN} topk=${state.topkN} cycle=${state.cycleSec}s warmup=${state.warmupMin}m autoAI=${state.autoAI}`});
  runCycle(false);
  state.cycleTimer=setInterval(()=>runCycle(false), state.cycleSec*1000);
}

function stop(){
  if(!state.running) return;
  state.running=false;
  setStatus("STOPPED");
  if(state.cycleTimer) clearInterval(state.cycleTimer);
  state.cycleTimer=null;
  addJournal({type:"system", symbol:"", summary:"scanner stopped", details:""});
}

function init(){
  bindEls();

  // inject default prompt constant
  window.DEFAULT_PROMPT = DEFAULT_PROMPT;

  loadLS();

  // init inputs
  state.universeN=parseInt(el.universeN.value,10)||300;
  state.preselectN=parseInt(el.preselectN.value,10)||60;
  state.topkN=parseInt(el.topkN.value,10)||10;
  state.cycleSec=parseInt(el.cycleSec.value,10)||60;
  state.warmupMin=parseInt(el.warmupMin.value,10)||10;
  state.autoAI=el.autoAI.value==="1";

  wireControls();
  rebuildTradeWS();

  setStatus("IDLE");
  renderAll();
}

window.addEventListener("load", init);
