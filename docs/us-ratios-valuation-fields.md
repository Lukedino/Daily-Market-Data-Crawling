# us_ratios 의 PER·PEG 재료 열 (2026-12-30)

`us_ratios_{연도}.parquet` 맨 뒤에 붙는 열이다. 이미 받던 야후 `info` 응답에서 꺼내므로 요청 수는 늘지 않는다.
값이 비거나 허용 범위를 벗어나면 결측으로 두고 수집은 계속한다. 값이 하나도 없는 종목은 행을 저장하지 않고(2027-01-01부터)
로그 `financials_ratios_empty` 에 개수만 남기며, 절반 이상이 그러면 받은 것을 게시한 뒤 `financials_collection_empty` 로 실패한다. 크립토 파일에는 이 열이 없다.
2026-12-30 이전 행은 비어 있다. **2026-12-30 이전에 마지막으로 쓴 파일과 빈 연도 슬롯에는 열 자체가 없다** — 열 이름을 지정해 읽는 쪽은
파일의 스키마에 있는 열만 골라야 한다(없는 열을 지정하면 읽기가 실패한다).

| 열 | 형 | 야후 필드 | 뜻 |
|----|----|-----------|----|
| `SnapPrice` | 실수 | regularMarketPrice | `PE`·`ForwardPE` 의 분자로 쓰인 실제 정규장 가격(양수만). 장중에 손으로 돌리면 종가가 아니라 그때의 장중 가격이다 |
| `SnapPriceDate` | 날짜 | regularMarketTime | 그 가격 시각의 **UTC 날짜**(거래소 현지 날짜가 아니다. 미국 정규장이면 둘이 같다). 1월 1일 수집이면 전 거래일이다. `SnapDate` 는 수집일 |
| `PriceCurrency` | 글자 | currency | 가격의 통화(영문 3자, `GBp` 같은 소단위 표기는 원문 그대로). `EPS`·`ForwardEPS` 도 이 통화다 |
| `FinancialCurrency` | 글자 | financialCurrency | 재무제표의 통화. 다르면 ADR·해외 기업. 전망 EPS 의 통화라는 보장은 없다 |
| `ForwardEPS` | 실수 | forwardEps | **다음 회계연도** 전망 EPS. 향후 12개월(NTM)이 아니다 |
| `EPSCurrentYear` | 실수 | epsCurrentYear | **진행 중인 회계연도** 전망 EPS. 재무 통화일 수 있다(아래) |
| `LastFiscalYearEnd` | 날짜 | lastFiscalYearEnd | 마지막으로 실적이 반영된 회계연도 말 |
| `NextFiscalYearEnd` | 날짜 | nextFiscalYearEnd | 위 날짜 + 1년으로 계산된 값(52·53주 회사는 실제와 며칠 차이) |
| `MostRecentQuarter` | 날짜 | mostRecentQuarter | `EPS`(최근 4분기)에 반영된 마지막 분기 말 |
| `LastSplitDate` | 날짜 | lastSplitDate | 최근 분할일. 분할 이력이 없거나 1980년 전이면 빈 값 |
| `LastSplitFactor` | 글자 | lastSplitFactor | `"4:1"` = 1주가 4주. 병합·특수 비율(`"8:9"`)도 있다 |

## PEG 계산

```
성장률 g(%) = (ForwardEPS / EPSCurrentYear - 1) * 100
PEG        = (가격 / EPSCurrentYear) / g
```

- g 는 % 숫자다(20% 면 `20`, `0.2` 가 아니다). 예: 가격 100, 올해 5, 다음 해 6 → g 20, PEG 1.0.
- 분자는 `ForwardPE` 가 아니라 올해 전망 EPS 로 나눈 PER 이다.
- g 는 "진행 중인 회계연도 → 다음 회계연도" **1년**의 컨센서스 EPS 성장률이다. 두 값이 같은 기준(대개 일회성 제외)의 연간 값이라
  기간 환산이 없다. 5년 장기 성장률로 계산한 흔한 PEG 와 다르므로 "1년 전망 PEG" 로 표시한다.
- `ForwardEPS / EPS` 로 성장률을 만들지 않는다. `EPS` 는 보고(GAAP) 실적이라 일회성 항목이 가짜 성장률이 되고 기간도 1년이 아니다.
- 야후 자체의 5년 PEG 는 쓰지 않는다. `trailingPegRatio` 는 실측 주식 90여 종목 모두 비었고, `pegRatio` 는 쓴 성장률과 기간을 알 수 없다.

**숨길 조건**(하나라도 해당하면 PEG 를 내지 않는다)

1. 가격이나 두 EPS 중 하나라도 비거나 0 이하. 적자에서는 부호가 뒤집힌다.
2. `PriceCurrency` ≠ `FinancialCurrency` 이거나 하나라도 비었다. `EPSCurrentYear` 의 통화를 알 수 없다:
   실측에서 ASML·NVO·BABA 는 재무 통화, TSM·SAP 는 달러였다. 그대로 나누면 NVO 는 -85% 가 나온다(실제 -2%).
3. g 가 0 이하다(PEG 가 정의되지 않는다). 양수라도 너무 작거나 크면 숨긴다(범위는 소비자가 정한다. 올해 이익이 바닥이면 1,000% 도 나온다).
4. `LastSplitDate` 가 `SnapPriceDate` 근처이거나 그 뒤에 분할이 있었다. 뒤의 분할은 이 파일로 알 수 없고 가격 이력에서 본다.

**대상 기간 표시**: `MostRecentQuarter > LastFiscalYearEnd` 일 때만 `EPSCurrentYear` = `NextFiscalYearEnd` 에 끝나는 해,
`ForwardEPS` = 그다음 해라고 적는다. 두 날짜가 같으면(연간 실적을 막 발표한 뒤 다음 분기 발표까지) 야후의 전망이 아직 한 해 전일 수 있다 —
실측 11종목 중 AVGO·TOL·CIEN 3종목이 그랬다. 이때 g 는 여전히 이어진 두 해의 성장률이지만 이미 끝난 해가 기준이므로 숨기는 편이 안전하다.
12월 결산사는 대개 2~5월 수집분이 여기에 걸린다.

## 실측 (2026-12-30, 가격은 12-29 종가)

- 무작위 80종목(주식 75·ETF 5): 주식 기준 가격 74 · 통화 75/74 · `ForwardEPS` 73 · `EPSCurrentYear` 68 · 결산일 3종 74 · 분할 37.
  ETF 는 가격·통화만 있다. `SnapPrice / ForwardEPS` = `ForwardPE`, `SnapPrice / EPS` = `PE` 가 전부 맞았다(오차 0.00002% 이내).
- 위 조건 1·2 를 통과한 주식은 75 중 54, 그중 g 가 5~40% 인 것은 42.
- g 를 야후 성장 전망 표(`earningsTrend` 의 `+1y`)와 대조: 고른 23종목 중 통화가 같고 두 EPS 가 양수인 16종목에서 15개 일치, KO 만 0.2%p 차이.
- `ForwardEPS` 는 같은 표의 `+1y` 평균과 같거나 몇 % 이내다. 예외는 일회성 제외 기준이 갈리는 적자 기업(SNAP·RIVN)과 추정 기관이 적은 TM.

## 넣지 않은 것

성장 전망 표(`earningsTrend`: 전망 대상 연도의 종료일, 추정 기관 수, 추정 통화)는 종목당 요청이 1회 늘어(6 → 7) 넣지 않았다.
약 1,080종목에서 3~4분이 더 걸릴 것으로 본다. 위의 "대상 기간"과 ADR 통화 문제를 확실히 풀 방법은 이것이다.
장기(5년) 성장률은 이 표에서도 비어 있다(`LTG` 23종목 모두 결측).
