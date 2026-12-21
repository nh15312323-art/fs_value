// CAGR 보완 지표(anSteady) 순수 함수 테스트: 손으로 계산한 값과 비교한다. 사용법: node tests/steady_test.js
const fs = require('fs'), path = require('path');
const text = fs.readFileSync(path.join(__dirname, '..', 'src', 'index.js'), 'utf8');
const i = text.indexOf('function anSteady('); if (i < 0) throw new Error('anSteady 없음');
let depth = 0, j = text.indexOf('{', i), k = j; for (; k < text.length; k++) { if (text[k] === '{') depth++; else if (text[k] === '}') { depth--; if (depth === 0) break; } }
const anSteady = new Function("const anFin = (v) => v != null && typeof v === 'number' && isFinite(v);\n" + text.slice(i, k + 1) + '\nreturn anSteady;')();
let fail = 0; const check = (n, ok, d) => { if (!ok) fail++; console.log((ok ? 'PASS' : 'FAIL') + '  ' + n + (d !== undefined ? '  ' + d : '')); };
const near = (a, b) => typeof a === 'number' && Math.abs(a - b) <= 1e-9;
const mk = (vals, key, y0) => vals.map((v, k) => { const o = { year: (y0 || 2020) + k }; o[key || 'revenue'] = v; return o; });
// 1) 매년 10% 성장: 3/3, 중앙값 10%, 최대 1년 기여 = 12.1/33.1
let r = anSteady(mk([100, 110, 121, 133.1]), 'revenue', 3);
check('꾸준한 성장: 증가 3/3, 중앙값 10%, 최대 기여 12.1/33.1', r.ups === 3 && near(r.upFrac, 1) && near(r.med, 0.1) && near(r.share, 12.1 / 33.1), JSON.stringify(r));
// 2) 한 해 폭증: 100,100,100,200 → CAGR은 26%지만 증가 1/3, 중앙값 0%, 최대 기여 100%
r = anSteady(mk([100, 100, 100, 200]), 'revenue', 3);
check('마지막 해 폭증: 증가 1/3, 중앙값 0, 기여 100%', r.ups === 1 && near(r.med, 0) && near(r.share, 1), JSON.stringify(r));
// 3) 한 해 폭증 뒤 감소: 기여 100%를 넘을 수 있다(전체 60 중 한 해에 +100)
r = anSteady(mk([100, 200, 150, 160]), 'revenue', 3);
check('폭증 후 감소: 증가 2/3, 중앙값 = 10/150, 기여 100/60 = 167%', r.ups === 2 && near(r.med, 10 / 150) && near(r.share, 100 / 60), JSON.stringify(r));
// 4) 중간 연도 누락 → 계산 안 함(빠진 해를 메우지 않음)
const gap = mk([100, 110, 121, 133.1]); gap.splice(2, 1);
check('중간 연도(2022) 없음 → null', anSteady(gap, 'revenue', 3) === null);
check('구간 시작 연도 자체가 없음(자료 2년뿐, N=3) → null', anSteady(mk([100, 110]), 'revenue', 3) === null);
// 5) 적자에서 흑자로: 수준 비교는 되지만 전년 ≤0인 해가 있어 증가율 중앙값은 N/A
r = anSteady(mk([-10, -5, 5, 20], 'ebit'), 'ebit', 3);
check('적자→흑자: 증가 3/3, 중앙값 null, 기여 15/30', r.ups === 3 && r.med === null && near(r.share, 0.5), JSON.stringify(r));
// 6) N=4(짝수): 증가율 10%, -10%, 21.2121%, 10% → 중앙값 = (10%+10%)/2
r = anSteady(mk([100, 110, 99, 120, 132]), 'revenue', 4);
check('N=4 짝수 중앙값 10%, 증가 3/4', r.ups === 3 && near(r.med, 0.1) && near(r.upFrac, 0.75), JSON.stringify(r));
// 7) 전체 증가분이 0 이하이면 기여 N/A
r = anSteady(mk([100, 90, 95]), 'revenue', 2);
check('끝 < 시작: 기여 null, 증가 1/2', r.share === null && r.ups === 1, JSON.stringify(r));
// 8) 값이 같은 해는 증가로 세지 않는다 / 값 없는 해(null) 포함 → null
check('중간 값이 null → null', anSteady(mk([100, null, 120, 130]), 'revenue', 3) === null);
// 9) EPS: 구간 안(시작 다음 해부터)에 주식수 30% 초과 변동이 있으면 null, 시작 연도의 변동은 구간 밖이라 무시, 다른 지표에는 적용 안 함
const e1 = mk([100, 110, 121, 133.1], 'eps'); e1[2].shareChg = 0.5;
const e2 = mk([100, 110, 121, 133.1], 'eps'); e2[0].shareChg = 0.5;
check('EPS 구간 안 주식수 +50% → null', anSteady(e1, 'eps', 3) === null);
check('EPS 시작 연도의 주식수 변동은 구간 밖 → 계산됨', anSteady(e2, 'eps', 3) !== null);
const e3 = mk([100, 110, 121, 133.1], 'revenue'); e3[2].shareChg = 0.5;
check('매출에는 주식수 규칙 적용 안 함', anSteady(e3, 'revenue', 3) !== null);
// 10) 빈 입력·잘못된 N
check('빈 목록·N=0 → null', anSteady([], 'revenue', 3) === null && anSteady(mk([1, 2]), 'revenue', 0) === null);
console.log(fail ? 'FAIL=' + fail : 'ALL PASS'); process.exit(fail ? 1 : 0);
