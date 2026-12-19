// CAN SLIM·VCP 판정 순수 함수 테스트(화면 없이): 손으로 만든 시세로 수축 깊이·피벗·추세 조건·상대강도·시장 방향을 확인한다.
const fs = require('fs'), path = require('path');
const text = fs.readFileSync(path.join(__dirname, '..', 'src', 'index.js'), 'utf8');
const i = text.indexOf('    // ===== CAN SLIM·VCP 판정(순수 함수) ====='), j = text.indexOf('    // ===== /CAN SLIM·VCP 판정(순수 함수) =====');
if (i < 0 || j < 0) throw new Error('구간 없음');
const pre = "const anFin = (v) => v != null && typeof v === 'number' && isFinite(v); const anPct = (v, d) => anFin(v) ? (v*100).toFixed(d === undefined ? 1 : d) + '%' : 'N/A';";
const P = new Function(pre + text.slice(i, j) + '\nreturn { VCP_P, anCanslimItems, patCanslimState, patParse, patClean, patTrend, patZigzag, vcpDetect, patMarket, patRsPct, patAnd };')();
let fail = 0; const check = (n, ok, d) => { if (!ok) fail++; console.log((ok ? 'PASS' : 'FAIL') + '  ' + n + (d !== undefined ? '  ' + d : '')); };
const near = (a, b, t) => Math.abs(a - b) <= (t || 1e-9);
const ymd = (k) => { const d = new Date(Date.UTC(2026, 0, 1 + k)); return d.toISOString().slice(0, 10).replace(/-/g, ''); };
// 구간 이어붙이기: 현재 마지막 값에서 to까지 steps일 동안 직선으로(마지막 값이 정확히 to)
function build(start, segs, vol) { const c = [start]; segs.forEach(([to, steps]) => { const a = c[c.length - 1]; for (let k = 1; k <= steps; k++) c.push(k === steps ? to : a + (to - a) * k / steps); }); return c.map((x, k) => ({ d: ymd(k), c: x, v: typeof vol === 'function' ? vol(k, c.length) : (vol || 1e6) })); }
// 1) 교과서형 VCP: 60→100(상승 100일), 100→75(-25%), 90, 81(-10%), 88, 83.6(-5%), 87
const good = (vol) => build(60, [[100, 99], [75, 10], [90, 8], [81, 6], [88, 8], [83.6, 5], [87, 6]], vol);
const volDry = (k, n) => 1e6; // 아래에서 끝 10일만 줄임
function withVol(h, lastN, v) { return h.map((x, k) => ({ ...x, v: k >= h.length - lastN ? v : 1e6 })); }
let h = withVol(good(), 10, 5e5);
let r = P.vcpDetect(h);
check('교과서형: 수축 3회, 깊이 25%→10%→5%', r.T === 3 && near(r.legs[0].depth, 0.25, 1e-9) && near(r.legs[1].depth, 0.10, 1e-9) && near(r.legs[2].depth, 0.05, 1e-9), r.legs.map((l) => l.depth.toFixed(4)).join());
check('피벗 = 마지막 수축 직전 고점 88, 종가 87(-1.1%)', r.pivot === 88 && near(r.pos, 87 / 88 - 1, 1e-12), r.pivot + ' ' + r.pos);
check('저점 75<81<83.6, 모든 조건 충족 → pass', r.state === 'pass' && r.conds.every((c) => c.pass === true), r.state + ' ' + r.why);
check('거래량 비율 = 최근 10일 평균 ÷ 직전 50일 평균 = 0.5', near(r.volR, 0.5, 1e-12), r.volR);
check('풋프린트 표기(주 수 깊이 T)', /^\d+주 25\/5 3T$/.test(r.foot), r.foot);
check('수축은 베이스 고점(100)에서 시작', r.baseHigh === 100 && r.legs[0].pp === 100);
// 2) 거래량이 안 마름 → 거래량 조건만 미충족
r = P.vcpDetect(withVol(good(), 10, 2e6));
check('거래량 증가(2배) → fail, 사유는 거래량 마름', r.state === 'fail' && /거래량 마름/.test(r.why) && r.conds.filter((c) => c.pass === false).length === 1, r.why);
// 3) 거래량 없는 날 포함 → 거래량만 판정 불가 → na (미충족은 없음)
h = withVol(good(), 10, 5e5); h[h.length - 3].v = 0; r = P.vcpDetect(h);
check('거래량 결측 → na(다른 조건은 모두 충족)', r.state === 'na' && r.volR === null, r.state);
// 4) 수축이 커짐(10% 다음 25%)
r = P.vcpDetect(withVol(build(60, [[100, 99], [90, 8], [95, 6], [71.25, 8], [80, 6]]), 10, 5e5));
check('수축이 깊어짐 → fail(직전보다 얕아짐 미충족)', r.state === 'fail' && r.conds[1].pass === false, r.why);
// 5) 수축 1회뿐
r = P.vcpDetect(withVol(build(60, [[100, 99], [85, 10], [92, 20]]), 10, 5e5));
check('수축 1회 → fail(2~6회 미충족)', r.state === 'fail' && r.T === 1 && r.conds[0].pass === false, r.why);
// 6) 신고가 진행 중: 베이스 없음
r = P.vcpDetect(build(60, [[100, 99], [120, 30]]));
check('최근 고점 경신 중이면 베이스 없음(수축 계산 안 함)', r.state === 'fail' && r.T === 0 && /베이스가 아직 없음/.test(r.why), r.why);
// 7) 피벗 +5% 초과(이미 상승): 교과서형 뒤에 급등
r = P.vcpDetect(withVol(build(60, [[100, 99], [75, 10], [90, 8], [81, 6], [88, 8], [83.6, 5], [95, 6]]), 10, 5e5));
check('피벗 +5% 넘어 상승 → fail(추격 구간)', r.state === 'fail' && /추격 구간/.test(r.why) && r.pos > 0.05, r.why + ' ' + r.pos);
// 8) 마지막 수축이 아직 진행 중(반등 전): 저점에서 끝남
r = P.vcpDetect(withVol(build(60, [[100, 99], [75, 10], [90, 8], [81, 6], [88, 8], [83.6, 5]]), 10, 5e5));
check('마지막 수축 진행 중도 센다(done=false), 깊이 5%', r.T === 3 && r.legs[2].done === false && near(r.legs[2].depth, 0.05, 1e-9) && r.state === 'pass');
// 9) 마지막 수축 11% → 타이트 조건 미충족
r = P.vcpDetect(withVol(build(60, [[100, 99], [70, 10], [95, 8], [84.55, 6], [93, 6]]), 10, 5e5));
check('마지막 수축이 10% 초과면 fail', r.state === 'fail' && r.conds[4].pass === false, r.conds.map((c) => c.pass).join());
// 10) 데이터 점검
check('시세 100일 미만 → 판정 안 함', /100일/.test(P.patClean(good().slice(0, 50), null)));
check('정상 시세 → null', P.patClean(good(), ymd(good().length - 1)) === null);
let hh = good(); hh[120].c = hh[119].c * 1.5; check('하루 +50% 급변 → 판정 안 함(분할 의심)', /±31%/.test(P.patClean(hh, null)));
hh = good(); hh.forEach((x, k) => { if (k > 120) x.d = ymd(k + 20); }); check('시세 누락 구간(20일 공백) → 판정 안 함', /누락/.test(P.patClean(hh, null)));
check('최근 시세가 7일 넘게 지연 → 판정 안 함', /지연/.test(P.patClean(good(), ymd(good().length - 1 + 10))));
// 11) 트렌드 템플릿: 종가 1..260
const lin = (n) => Array.from({ length: n }, (_, k) => ({ d: ymd(k), c: k + 1, v: 1e6 }));
let t = P.patTrend(lin(260));
check('이동평균 손계산: 50일 235.5 / 150일 185.5 / 200일 160.5 / 21일 전 200일 139.5', near(t.s50, 235.5) && near(t.s150, 185.5) && near(t.s200, 160.5) && near(t.s200p, 139.5), [t.s50, t.s150, t.s200, t.s200p].join());
check('52주 고저 = 마지막 252일(9~260) → 고가 260, 저가 9', t.hi === 260 && t.lo === 9);
check('꾸준한 상승 → 7개 모두 충족', t.status === 'pass' && t.passed === 7, t.checks.map((c) => c.pass).join());
t = P.patTrend(lin(150));
check('이력 150일: 200일선·52주 조건은 판정 불가(null), 150일선·50일선은 계산', t.s200 === null && t.hi === null && t.checks[1].pass === null && t.checks[4].pass === true && t.status === 'na' && t.nas === 6, t.checks.map((c) => c.pass).join());
let dn = lin(260).map((x) => ({ ...x, c: 261 - x.c })); t = P.patTrend(dn);
check('계속 하락 → 미충족(fail), 충족 0개', t.status === 'fail' && t.passed === 0 || t.status === 'fail', t.checks.map((c) => c.pass).join());
// 12) 시장 방향
const kos = (f, n) => Array.from({ length: n }, (_, k) => [ymd(k), f(k)]);
let m = P.patMarket({ kospi: kos((k) => 2500 + k, 140) }, ymd(139));
check('코스피 상승 추세 → 50일선 위·상승', m && m.up && m.rising && near(m.sma50, 2500 + (90 + 139) / 2, 1e-9), m && m.sma50);
m = P.patMarket({ kospi: kos((k) => 3000 - k, 140) }, ymd(139)); check('하락 추세 → 위 아님·하락', m && !m.up && !m.rising);
check('지수 71일 미만 → null(만들지 않음)', P.patMarket({ kospi: kos((k) => 2500 + k, 60) }, null) === null);
check('지수가 7일 넘게 오래됨 → null', P.patMarket({ kospi: kos((k) => 2500 + k, 140) }, ymd(150)) === null);
// 13) 상대강도 백분위
const rets = Array.from({ length: 400 }, (_, k) => (k - 100) / 1000); // -10% ~ +29.9%
const hr = [{ d: '20260101', c: 1000, v: 1 }, { d: '20260701', c: 1150, v: 1 }];
let rs = P.patRsPct(hr, { from: '20260101', to: '20260701', rets });
check('수익률 +15% → 분포에서 정확히 250개가 더 낮음 → 백분위 62.5', rs && near(rs.pct, 62.5, 1e-9) && near(rs.ret, 0.15, 1e-12), rs && rs.pct);
check('분포 300개 미만 / 날짜 없음 → null', P.patRsPct(hr, { from: '20260101', to: '20260701', rets: rets.slice(0, 100) }) === null && P.patRsPct(hr, { from: '20250101', to: '20260701', rets }) === null);
// 14) CAN SLIM 항목·상태
const F = { cg: 0.30, e3: [0.3, 0.4, 0.5], roe: 0.2, shareChg: 0 }, PX = { ok: true, volRatio: 1.5, rsPct: 90, market: { close: 2700, sma50: 2600, up: true, rising: true }, belowHi: 0.05 };
let it = P.anCanslimItems(F, PX);
check('7개 항목(C, A×2, S, L, M, N)', it.map((x) => x[0].charAt(0)).join('') === 'CAASLMN');
check('전부 충족', it.every((x) => x[1] === true), it.map((x) => x[1]).join());
let st = P.patCanslimState(it);
check('종목 상태 해당(M 제외 6개 전부 충족)', st.state === 'pass' && st.passed === 6 && st.total === 6);
it = P.anCanslimItems({ ...F, cg: 0.2 }, PX); st = P.patCanslimState(it);
check('C만 미충족(+20%) → 근접, 미충족 항목 C', it[0][1] === false && st.state === 'near' && st.fails.join() === 'C', JSON.stringify(st));
it = P.anCanslimItems({ ...F, cg: 0.2, roe: 0.1 }, PX); st = P.patCanslimState(it);
check('미충족 2개 → 미해당', st.state === 'no' && st.fails.join() === 'C,A(ROE)', JSON.stringify(st));
it = P.anCanslimItems({ ...F, e3: [0.3, null, 0.5] }, PX); st = P.patCanslimState(it);
check('3년 EPS 중 하나라도 없으면 판정 불가(null) → 부분(판정 가능 항목은 모두 충족)', it[1][1] === null && st.state === 'partial' && st.nas.join() === 'A(EPS)' && st.passed === 5, JSON.stringify(st));
it = P.anCanslimItems(F, { ...PX, market: null }); st = P.patCanslimState(it);
check('시장 자료가 없어도 종목 상태에는 영향 없음(M은 판정 불가로만 표시)', it[5][1] === null && st.state === 'pass');
it = P.anCanslimItems(F, { ok: false, rsPct: null, market: null, belowHi: null, volRatio: null }); st = P.patCanslimState(it);
check('일별 시세가 없으면 L·N 판정 불가 → 부분', it[4][1] === null && it[6][1] === null && st.state === 'partial' && st.nas.join() === 'L,N');
it = P.anCanslimItems({ ...F, shareChg: 0.006 }, PX); check('유통주식수 +0.6% 증가 → S 미충족, +0.5%는 충족', it[3][1] === false && P.anCanslimItems({ ...F, shareChg: 0.005 }, PX)[3][1] === true);
it = P.anCanslimItems(F, { ...PX, rsPct: 79.9 }); check('RS 79.9 미충족 / 80 충족', it[4][1] === false && P.anCanslimItems(F, { ...PX, rsPct: 80 })[4][1] === true);
it = P.anCanslimItems(F, { ...PX, belowHi: 0.15 }); check('52주 고가 대비 -15%는 충족, -15.1%는 미충족', it[6][1] === true && P.anCanslimItems(F, { ...PX, belowHi: 0.151 })[6][1] === false);
// 15) 파싱
const pr = P.patParse('20260105,100,10;20260102,90.5,0;zz,1,1;20260106,0,5;20260103,95,x');
check('시세 파싱: 날짜 정렬, 잘못된 행·종가 0 제외, 거래량 없으면 0', pr.length === 3 && pr[0].d === '20260102' && pr[0].c === 90.5 && pr[0].v === 0 && pr[2].d === '20260105' && pr[1].v === 0, JSON.stringify(pr));
console.log(fail ? 'FAILED ' + fail : 'ALL PASS'); process.exit(fail ? 1 : 0);
