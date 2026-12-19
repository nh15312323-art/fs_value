// 사용법: node tests/ui_pattern_test.mjs (Playwright + Chromium 필요)
// 재무 표 탭의 「CAN SLIM · VCP 조회」: 가짜 API(종목 7개, 시세 요약, 시장 맥락, 일별 시세 묶음)로
// 후보 거름(시총·거래대금·52주 고가 -25%·불연속·시세 없음)·요청한 종목코드·판정 결과(해당/판정 불가)·항목별 자세히·보기 필터·정렬·CSV·모바일 폭을 확인한다.
import fs from 'node:fs'; import os from 'node:os'; import path from 'node:path'; import { pathToFileURL, fileURLToPath } from 'node:url';
import http from 'node:http'; import { createRequire } from 'node:module';
const src = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'src', 'index.js');
const tmp = path.join(os.tmpdir(), 'fs_value_uipat_' + process.pid + '.mjs');
fs.writeFileSync(tmp, fs.readFileSync(src, 'utf8') + '\nexport { HTML_PAGE };\n');
const { HTML_PAGE } = await import(pathToFileURL(tmp).href); fs.unlinkSync(tmp);
const require = createRequire('/opt/npm-tools/node_modules/'); const { chromium } = require('playwright');
// ---- 모의 재무(순이익 연 30% 성장, 주식수 고정, 자본 작음 → CAN SLIM C·A·S 충족) / 약한 종목
const RC = { 1: '11013', 2: '11012', 3: '11014' };
function mk(code, cfg) {
  const R = (y) => 1000e8 * Math.pow(1 + cfg.g, y - 2019), eq = (y) => cfg.eq0 * Math.pow(1.1, y - 2019);
  const base = (y, rc, lab, po, f, cf) => ({ corp_code: code, bsns_year: String(y), reprt_code: rc, period_label: y + ' ' + lab, period_order: y * 10 + po, fs_div: 'CFS',
    revenue: R(y) * f, cogs: R(y) * f * 0.6, operating_income: R(y) * 0.12 * f, net_income: R(y) * 0.08 * f, parent_net_income: R(y) * 0.08 * f,
    ocf: R(y) * 0.12 * cf, capex: R(y) * 0.04 * cf, fcf: R(y) * 0.08 * cf, total_equity: eq(y), parent_equity: eq(y), total_liabilities: 500e8, cash: 300e8, total_shares: 1e7, treasury_shares: 0,
    filing_date: y + '0' + (po * 2) + '15', per_at_filing: 10, pbr_at_filing: 1.2, fcf_yield_at_filing: 0.06, price_at_period_end: 20000, receivables: 150e8, inventory: 100e8, payables: 100e8, tangible_assets: 600e8, current_assets: 900e8, current_liabilities: 500e8 });
  const rows = [];
  for (let y = 2019; y <= 2024; y++) { for (const q of [1, 2, 3]) rows.push(base(y, RC[q], q + '분기', q, 0.25, q / 4)); rows.push(base(y, '11011', '사업보고서', 4, 1, 1)); }
  for (const q of [1, 2]) rows.push(base(2025, RC[q], q + '분기', q, 0.25, q / 4));
  return rows;
}
const STRONG = { g: 0.30, eq0: 600e8 }, WEAK = { g: 0.02, eq0: 3000e8 };
// 코드, 이름, 종목코드, 재무, 시세 요약[종가, 52주고가, ... 시총, 거래대금20일, 불연속]
const D0 = '20261113';
const COMP = [['A', '추세주', '000001', STRONG], ['B', '횡보주', '000002', WEAK], ['C', '이력짧음', '000003', WEAK], ['D', '멀리있음', '000004', STRONG], ['E', '시총미달', '000005', STRONG], ['F', '불연속주', '000006', STRONG], ['G', '시세없음', '000007', STRONG]]
  .map((x) => ({ corp_code: x[0], corp_name: x[1], stock_code: x[2], ind: '26110', n: 1, acc_mt: 12, cfg: x[3] }));
const DATA = {}; COMP.forEach((c) => { DATA[c.corp_code] = mk(c.corp_code, c.cfg); });
// [마지막 거래일, 종가, 52주 고가, 52주 저가, 거래일 수, 거래량, 거래대금, 20일 평균 거래대금, 시가총액, 불연속]
const SNAP = { date: D0, rows: {
  '000001': [D0, 88.5, 100, 30, 252, 1e6, 5e9, 5e9, 8e11, 0],
  '000002': [D0, 100, 102, 98, 252, 1e6, 5e9, 5e9, 8e11, 0],
  '000003': [D0, 100, 100, 90, 60, 1e6, 5e9, 5e9, 8e11, 0],
  '000004': [D0, 60, 100, 50, 252, 1e6, 5e9, 5e9, 8e11, 0],
  '000005': [D0, 95, 100, 50, 252, 1e6, 5e9, 5e9, 3e10, 0],
  '000006': [D0, 95, 100, 50, 252, 1e6, 5e9, 5e9, 8e11, 1],
} };
// ---- 모의 일별 시세: 평일 달력
const wd = []; { let d = new Date(Date.UTC(2026, 11, 31)); while (wd.length < 400) { if (d.getUTCDay() % 6) wd.push(d.toISOString().slice(0, 10).replace(/-/g, '')); d = new Date(d.getTime() - 86400000); } }
const cal = wd.filter((d) => d <= D0).sort(); // 오름차순, 마지막 = D0
function build(start, segs) { const c = [start]; segs.forEach(([to, steps]) => { const a = c[c.length - 1]; for (let k = 1; k <= steps; k++) c.push(k === steps ? to : a + (to - a) * k / steps); }); return c; }
const closeA = build(30, [[100, 208], [75, 10], [90, 8], [81, 6], [88, 8], [83.6, 5], [88.5, 6]]); // 252개
const volA = closeA.map((_, k) => k >= closeA.length - 10 ? 5e5 : 1e6);
const toStr = (closes, vols, n) => { const c = closes.slice(-n), v = vols.slice(-n), d = cal.slice(-n); return d.map((x, k) => x + ',' + c[k] + ',' + v[k]).join(';'); };
const closeB = Array.from({ length: 252 }, (_, k) => 100 + (k % 2 ? 0.5 : -0.5)), volB = closeB.map(() => 1e6); // 4% 이상 조정 없음
const closeC = build(80, [[100, 59]]), volC = closeC.map(() => 1e6); // 60일뿐
const SERIES = { '000001': toStr(closeA, volA, 252), '000002': toStr(closeB, volB, 252), '000003': toStr(closeC, volC, 60) };
// 시장 맥락: 코스피 140일 상승, 분포 400개(-10%~+29.9%)
const kos = cal.slice(-140).map((d, k) => [d, 2500 + k]);
const rsFrom = cal[cal.length - 1 - 126];
const CTX = { date: D0, kospi: kos, rs: { from: rsFrom, to: D0, n: 400, rets: Array.from({ length: 400 }, (_, k) => (k - 100) / 1000) } };
let calls = { ctx: 0, series: [], snap: 0 };
const srv = http.createServer((q, r) => {
  const p = q.url.split('?')[0], u = new URL(q.url, 'http://x');
  if (p === '/') { r.setHeader('content-type', 'text/html;charset=utf-8'); return r.end(HTML_PAGE); }
  r.setHeader('content-type', 'application/json');
  if (p === '/api/auth/status') return r.end('{"protected":false,"ok":true}');
  if (p.startsWith('/api/stock/list')) return r.end(JSON.stringify({ stocks: [] }));
  if (p === '/api/db/companies') return r.end(JSON.stringify({ companies: COMP.map((c) => ({ corp_code: c.corp_code, corp_name: c.corp_name, stock_code: c.stock_code, ind: c.ind, n: c.n, acc_mt: c.acc_mt })) }));
  if (p === '/api/backtest/fin-batch') { const cs = (u.searchParams.get('codes') || '').split(','); return r.end(JSON.stringify({ rows: [].concat.apply([], cs.map((c) => DATA[c] || [])) })); }
  if (p === '/api/fin/market-snap') { calls.snap++; return r.end(JSON.stringify(SNAP)); }
  if (p === '/api/data/fresh') return r.end('{"market_last":"' + D0 + '","screen_last":null}');
  if (p === '/api/pattern/context') { calls.ctx++; return r.end(JSON.stringify(CTX)); }
  if (p === '/api/pattern/series') { const cs = (u.searchParams.get('codes') || '').split(','); calls.series.push(cs); const rows = {}; cs.forEach((c) => { if (SERIES[c]) rows[c] = SERIES[c]; }); return r.end(JSON.stringify({ date: D0, from: cal[0], n: Object.keys(rows).length, rows })); }
  if (p.startsWith('/api/industry/')) return r.end('{"map":{}}');
  r.statusCode = 404; r.end(JSON.stringify({ error: 'none' }));
}).listen(0);
const base = 'http://localhost:' + srv.address().port + '/';
const b = await chromium.launch({ args: ['--no-sandbox'] });
let fail = 0; const ok = (n, v, d) => { if (!v) fail++; console.log((v ? 'PASS' : 'FAIL') + '  ' + n + (d ? '  ' + d : '')); };
const errs = [];
const ctx = await b.newContext({ viewport: { width: 390, height: 844 }, acceptDownloads: true });
const pg = await ctx.newPage(); pg.on('pageerror', (e) => errs.push(String(e))); pg.on('console', (m) => { if (m.type() === 'error' && /오류/.test(m.text())) errs.push(m.text()); });
await pg.goto(base); await pg.waitForTimeout(500);
await pg.click('#bn_find'); await pg.click('#tabBtnFt'); await pg.waitForTimeout(200);
ok('재무 표 탭에 「CAN SLIM · VCP 조회」 카드가 있음', await pg.isVisible('#patCard') && (await pg.textContent('#patCard')).includes('CAN SLIM · VCP 조회'));
// 재무 표를 먼저 불러오지 않고 바로 조회 → 스스로 불러온 뒤 판정
await pg.click('#patCard button:has-text("CAN SLIM · VCP 조회")'); await pg.waitForSelector('#patTbl', { timeout: 15000 }).catch(() => {});
const meta = await pg.textContent('#patOut');
ok('재무 표 자료를 자동으로 불러옴(시세 요약 1회), 시장 맥락 1회, 시세 묶음 1회', calls.snap === 1 && calls.ctx === 1 && calls.series.length === 1, JSON.stringify([calls.snap, calls.ctx, calls.series.length]));
ok('시세는 후보 3개(추세주·횡보주·이력짧음)만 요청', calls.series[0] && calls.series[0].slice().sort().join() === '000001,000002,000003', calls.series[0] && calls.series[0].join());
ok('후보 수와 제외 사유 표시: 7개 중 3개 판정', /7개 중 52주 고가 -25% 이내 후보 3개/.test(meta) && /시세 요약 없음 1/.test(meta) && /가격 불연속 의심 1/.test(meta) && /시가총액 기준 미달 1/.test(meta) && /52주 고가 -25% 초과 하락 1/.test(meta), meta.slice(0, 260));
ok('시장 조건 M 충족 표시(코스피 50일선 위·상승)', /시장 조건 M\(모든 종목 공통\): 충족/.test(meta));
const names = () => pg.$$eval('#patTbl tbody tr td.an-first > a:first-child', (e) => e.map((x) => x.textContent.trim()));
ok('기본 보기: CAN SLIM 근접 이상 또는 VCP 형태 충족 → 추세주만', (await names()).join() === '추세주', (await names()).join());
const row = await pg.$eval('#patTbl tbody tr', (tr) => tr.textContent);
ok('추세주: CAN SLIM 해당 6/6, VCP 해당', /해당\s*6\/6/.test(row) && /VCP|해당/.test(row) && (await pg.$$eval('#patTbl tbody tr:first-child td:nth-child(4) b', (e) => e[0].textContent)) === '해당', row.replace(/\s+/g, ' ').slice(0, 200));
const chips = await pg.$$eval('#patTbl tbody tr:first-child td:nth-child(3) span[title]', (e) => e.map((x) => x.textContent + ':' + getComputedStyle(x).backgroundColor));
ok('CAN SLIM 칩 6개(C, A-EPS, A-ROE, S, L, N)가 모두 초록', chips.length === 6 && chips.every((c) => /rgb\(22, 163, 74\)/.test(c)) && chips.map((c) => c.split(':')[0]).join(',') === 'C,Ae,Ar,S,L,N', chips.join(' | '));
ok('VCP 풋프린트 표기(…주 25/5 3T)와 판정 사유 없음', /\d+주 25\/5 3T/.test(row), row.replace(/\s+/g, ' '));
// 자세히: CAN SLIM 7행 + 트렌드 7행 + VCP 7행
await pg.click('#patTbl tbody tr:first-child a:has-text("자세히")'); await pg.waitForTimeout(100);
const nDet = await pg.$$eval('#patTbl tbody tr:nth-child(2) table tbody tr', (e) => e.length);
ok('자세히: 항목 표 21행(CAN SLIM 7 + 트렌드 7 + VCP 7)', nDet === 21, nDet);
const det = await pg.textContent('#patTbl tbody tr:nth-child(2)');
ok('자세히에 M 제외 안내·트렌드 템플릿·VCP 조건 이름이 보임', det.includes('M은 종목과 무관한 시장 조건') && det.includes('주가 > 50일선') && det.includes('수축마다 직전보다 얕아짐') && det.includes('거래량 마름'));
// 후보 전체
await pg.selectOption('#patFilter', 'all'); await pg.waitForTimeout(100);
ok('후보 전체 보기 = 3개, 정렬 기본은 판정 순(추세주 먼저)', (await names()).length === 3 && (await names())[0] === '추세주', (await names()).join());
const txtAll = await pg.textContent('#patTbl');
ok('횡보주: VCP 미해당(수축 0회), 이력짧음: 판정 불가 + 사유(시세 60일)', /미해당/.test(txtAll) && /60일뿐이라 판정하지 않음/.test(txtAll), txtAll.replace(/\s+/g, ' ').slice(0, 300));
await pg.click('#patTbl thead th[data-k="name"]'); await pg.waitForTimeout(100);
ok('종목 열 정렬(가나다 오름차순)', (await names()).join() === [...(await names())].sort((a, b) => a.localeCompare(b, 'ko')).join(), (await names()).join());
await pg.selectOption('#patFilter', 'both'); await pg.waitForTimeout(100);
ok('보기: 둘 다 → 추세주 1개', (await names()).join() === '추세주');
await pg.selectOption('#patFilter', 'any');
// CSV
const [dl] = await Promise.all([pg.waitForEvent('download'), pg.click('#patCard button:has-text("CSV 저장")')]);
const csv = fs.readFileSync(await dl.path(), 'utf8');
ok('CSV: 머리글·추세주 행·점검표 안내', csv.includes('CAN SLIM 판정') && csv.includes('"추세주"') && csv.includes('점검표이며 매수 신호가 아님'), csv.split('\n')[1]);
// 시가총액 기준을 0으로 → 시총미달 종목이 후보에 들어와 시세 요청에 포함(없으면 판정 불가)
await pg.fill('#patMinCap', '0'); await pg.click('#patCard button:has-text("CAN SLIM · VCP 조회")'); await pg.waitForTimeout(800);
ok('시총 기준 0 → 후보 4개(시총미달 포함), 시세 묶음을 다시 요청', /후보 4개/.test(await pg.textContent('#patOut')) && calls.series.length === 2 && calls.series[1].includes('000005'), (await pg.textContent('#patOut')).slice(0, 120));
ok('시세 요약은 재요청하지 않음(이미 불러온 자료 사용)', calls.snap === 1);
// 종목분석의 CAN SLIM 점검표가 공용 함수(anCanslimItems)로 바뀐 뒤에도 같은 항목·판정으로 그려지는지
const card = await pg.evaluate(() => {
  const mkc = (cg, roe) => ({ list: [{ epsYoy: 0.3, roe: 0.1, shareChg: 0 }, { epsYoy: 0.3, roe: 0.1, shareChg: 0 }, { epsYoy: 0.3, roe: roe, shareChg: 0 }], qg: { rows: [{ name: 'EPS', g: [cg] }] } });
  const T = { ok: true, date: '20261113', close: 100, n: 252, passed: 7, total: 7, checks: [], rs6: { pct: 90, ret: 0.3, n: 400, from: '20260101', to: '20261113' }, market: { close: 2700, sma50: 2600, up: true, rising: true }, belowHi: 0.05, volRatio: 1.5 };
  const res = {};
  AN_STATE.trend = T; AN_STATE.trendErr = null; res.full = anRenderTrend(mkc(0.3, 0.2));
  AN_STATE.trend = T; res.cFail = anRenderTrend(mkc(0.2, 0.2));
  AN_STATE.trend = null; AN_STATE.trendErr = '추세 조회 실패'; res.none = anRenderTrend(mkc(0.3, 0.2));
  AN_STATE.trend = null; AN_STATE.trendErr = null;
  const cnt = (h, w) => (h.match(new RegExp('>' + w + '<', 'g')) || []).length;
  return { fullPass: cnt(res.full, '충족'), cFailFail: cnt(res.cFail, '미충족'), noneNa: cnt(res.none, '판정 불가'), noneErr: res.none.includes('추세 조회 실패'), labels: ['C 당기 분기', 'A 최근 3년', 'A ROE 17%', 'S 유통주식수', 'L 주도주', 'M 시장 방향', 'N 신고가'].every((x) => res.full.includes(x)) };
});
ok('종목분석 카드: 시세가 좋으면 CAN SLIM 7항목 + RS≥70 참고 줄이 모두 충족으로 표시', card.labels && card.fullPass === 8, JSON.stringify(card));
ok('종목분석 카드: C만 낮추면 미충족 1개', card.cFailFail === 1, JSON.stringify(card));
ok('종목분석 카드: 시세 조회 실패 시 L·M·N은 판정 불가(C·A·S는 재무로 계속 판정), 오류 문구 유지', card.noneNa >= 3 && card.noneErr, JSON.stringify(card));
// 모바일 폭: 페이지 자체가 가로로 넘치지 않음
const ov = await pg.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
ok('아이폰 폭에서 페이지 가로 넘침 없음', ov <= 1, 'overflow ' + ov);
await pg.locator('#patCard').screenshot({ path: path.join(os.tmpdir(), 'fs_value_pat.png') }).catch(() => {});
ok('화면 오류 없음', errs.length === 0, errs.join(' | ').slice(0, 200));
await b.close(); srv.close();
console.log(fail ? 'FAILED ' + fail : 'ALL PASS'); process.exit(fail ? 1 : 0);
