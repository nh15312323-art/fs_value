// /api/pattern/series, /api/pattern/context: 실제 SQLite(node:sqlite)로 확인한다.
// 확인: 고른 종목만·364일 구간 안만·거래량 결측은 0·잘못된 코드 제외·150개 상한·json_each 실패 시 대체 경로·시장 맥락(코스피 140일, 수익률 분포 300개 미만이면 null).
const fs = require('fs'), path = require('path');
const { DatabaseSync } = require('node:sqlite');
const text = fs.readFileSync(path.join(__dirname, '..', 'src', 'index.js'), 'utf8');
const i = text.indexOf('    if (pathname === "/api/pattern/series") {'), j = text.indexOf('    // 지주회사 NAV 계산기용', i);
if (i < 0 || j < 0) throw new Error('구간 없음');
const handler = new Function('env', 'searchParams', 'pathname', 'addDaysStr', 'KOSPI_NAME', 'return (async () => {\n' + text.slice(i, j) + '\n return null; })()');
const addDaysStr = (s, n) => { const d = new Date(Date.UTC(+s.slice(0, 4), +s.slice(4, 6) - 1, +s.slice(6, 8) + n)); return d.toISOString().slice(0, 10).replace(/-/g, ''); };
const db = new DatabaseSync(':memory:');
db.exec('CREATE TABLE market_raw_daily (market_date TEXT NOT NULL, stock_code TEXT NOT NULL, close_price REAL, volume INTEGER, trading_value REAL, market_cap REAL, PRIMARY KEY (market_date, stock_code))');
db.exec('CREATE TABLE market_index_daily (market_date TEXT NOT NULL, idx_name TEXT NOT NULL, close_price REAL, PRIMARY KEY (market_date, idx_name))');
let noJson = false;
const DB = { prepare: (sql) => { if (noJson && sql.indexOf('json_each') >= 0) return { bind: () => ({ first: async () => { throw new Error('no such function: json_each'); }, all: async () => { throw new Error('no such function: json_each'); } }) }; const st = db.prepare(sql); const mk = (b) => ({ first: async () => st.get(...b) || null, all: async () => ({ results: st.all(...b) }) }); return { bind: (...b) => mk(b), first: async () => st.get() || null, all: async () => ({ results: st.all() }) }; } };
const D0 = '20261113';
const days = []; for (let k = 0; k < 520; k++) { const d = addDaysStr(D0, -k); const wd = new Date(Date.UTC(+d.slice(0, 4), +d.slice(4, 6) - 1, +d.slice(6, 8))).getUTCDay(); if (wd % 6) days.push(d); } days.reverse();
const start = addDaysStr(D0, -364);
const ins = db.prepare('INSERT INTO market_raw_daily VALUES (?,?,?,?,?,?)');
days.forEach((d, k) => { ins.run(d, 'AAAAAA', d < start ? 9999 : 1000 + k, k % 7 === 0 ? null : 100 + k, 1, null); ins.run(d, 'BBBBBB', 500, 10, 1, null); });
for (let c = 0; c < 400; c++) { const code = 'X' + String(c).padStart(5, '0'); ins.run(addDaysStr(D0, -(days.length > 130 ? 0 : 0)) === D0 ? days[days.length - 127] : D0, code, 1000, 1, 1, null); ins.run(D0, code, 1000 + c * 5 - 100, 1, 1, null); } // 분포용: 수익률 -10%~+90%
let fail = 0; const check = (n, ok, d) => { if (!ok) fail++; console.log((ok ? 'PASS' : 'FAIL') + '  ' + n + (d !== undefined ? '  ' + d : '')); };
const call = async (p, qs) => { const r = await handler({ DB }, new URLSearchParams(qs || ''), p, addDaysStr, '코스피'); return { status: r.status, j: await r.json() }; };
const parse = (s) => s.split(';').map((x) => { const a = x.split(','); return { d: a[0], c: +a[1], v: +a[2] }; });
(async () => {
  let r = await call('/api/pattern/series', 'codes=AAAAAA,BBBBBB,zz,ABC12,AAAAAA');
  check('기준일·시작일(364일 전)', r.j.date === D0 && r.j.from === start, r.j.date + ' ' + r.j.from);
  const A = parse(r.j.rows.AAAAAA), inWin = days.filter((d) => d >= start);
  check('A: 구간 안 거래일만(밖의 9999 제외), 개수 일치', A.length === inWin.length && A.every((x) => x.c !== 9999), A.length + ' vs ' + inWin.length);
  check('A: 종가 값·날짜 일치(첫날·마지막날)', A[0].d === inWin[0] && A[A.length - 1].d === D0 && A[A.length - 1].c === 1000 + (days.length - 1), JSON.stringify(A[A.length - 1]));
  check('A: 거래량 결측은 0', A.some((x) => x.v === 0) && A.every((x) => Number.isFinite(x.v)));
  check('요청하지 않은 종목은 안 나옴, 잘못된 코드는 무시', Object.keys(r.j.rows).sort().join() === 'AAAAAA,BBBBBB' && r.j.n === 2, Object.keys(r.j.rows).join());
  r = await call('/api/pattern/series', 'codes=zz,12');
  check('유효한 코드가 없으면 400', r.status === 400);
  const many = []; for (let c = 0; c < 400; c++) many.push('X' + String(c).padStart(5, '0'));
  r = await call('/api/pattern/series', 'codes=' + many.join(','));
  check('150종목 상한', r.j.n === 150, r.j.n);
  noJson = true; r = await call('/api/pattern/series', 'codes=' + many.slice(0, 120).join(',') + ',AAAAAA'); noJson = false;
  check('json_each를 못 쓰면 90개씩 나눠 조회해도 같은 결과(121종목 중 시세 있는 것)', r.j.n === 121 && r.j.rows.AAAAAA && parse(r.j.rows.AAAAAA).length === inWin.length, r.j.n);
  // 시장 맥락: 코스피 지수가 없으면
  r = await call('/api/pattern/context');
  check('코스피 이력이 없으면 kospi 빈 배열, rs null(만들지 않음)', r.j.kospi.length === 0 && r.j.rs === null && r.j.date === D0);
  const kdays = days.slice(-140); const ki = db.prepare('INSERT INTO market_index_daily VALUES (?,?,?)'); kdays.forEach((d, k) => ki.run(d, '코스피', 2500 + k));
  r = await call('/api/pattern/context');
  check('코스피 140거래일(오름차순)', r.j.kospi.length === 140 && r.j.kospi[0][0] === kdays[0] && r.j.kospi[139][0] === D0 && r.j.kospi[139][1] === 2639);
  const dStart = kdays[kdays.length - 1 - 126];
  check('수익률 분포: 시작일 = 코스피 127번째 최근 거래일, 정렬, 400개', r.j.rs && r.j.rs.from === dStart && r.j.rs.n >= 400 && r.j.rs.rets.every((x, k, a) => k === 0 || a[k - 1] <= x), JSON.stringify(r.j.rs && { from: r.j.rs.from, n: r.j.rs.n }));
  // 분포 값: X종목 c의 수익률 = (1000+5c-100)/1000-1
  const exp = []; for (let c = 0; c < 400; c++) exp.push(Math.round(((1000 + c * 5 - 100) / 1000 - 1) * 10000) / 10000);
  const got = r.j.rs.rets.filter((x) => x >= -0.1001 && x <= 1.8951).length;
  check('분포에 X종목 수익률(-10%~+189.5%) 400개가 모두 들어 있음', got >= 400, got);
  db.exec("DELETE FROM market_raw_daily WHERE stock_code LIKE 'X%' AND stock_code > 'X00100'");
  r = await call('/api/pattern/context');
  check('종목이 300개 미만이면 분포를 만들지 않음', r.j.rs === null);
  console.log(fail ? 'FAILED ' + fail : 'ALL PASS'); process.exit(fail ? 1 : 0);
})();
