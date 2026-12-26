# 한국 정기보고서 접수 기록 (kr_dart, 2026-12-27)

사업·반기·분기보고서가 언제 접수되고 언제 정정됐는지를 접수 연도별로 모은다. 금액은 없다.
DART 재무 API 는 늘 마지막 정정본을 주므로, 정정 전 값을 받으려면 그때의 접수번호가 필요하다.

- 코드 `data/kr_filings.py` · 워크플로 `.github/workflows/kr-filings.yml` · 시험 `tests/test_kr_filings.py`
- Drive `[Database] Market Crawling Data/kr_dart/kr_filings_YYYY.parquet`

## 열

| 열 | 뜻 |
|---|---|
| `rcept_no` | 접수번호. 유일한 기본 키. 회사·결산월로 중복을 없애지 않는다 |
| `rcept_dt` | 접수일. 파일의 연도 기준 |
| `corp_code`, `corp_name`, `corp_cls`, `flr_nm` | 고유번호, 회사 이름, 시장 구분(Y·K·N·E), 제출인 |
| `stock_code` / `stock_code_map` | 공시검색 응답의 종목코드 / 고유번호 목록의 종목코드. 한 번 받은 코드는 원천이 비워도 지우지 않는다 |
| `listed_state` | `listed_code` 둘 중 하나에 코드가 있음 · `no_code` 목록에 있으나 코드 없음 · `unknown` 목록에 없는 회사 |
| `report_nm`, `rm` | 보고서 이름 원문, 비고(`정`=뒤에 정정 있음, `철`=철회). 뒤에 바뀔 수 있어 최신 값으로 고친다 |
| `report_kind`, `period_ym` | `annual`·`half`·`quarter`·`unknown`, 결산월 `YYYY-MM` |
| `is_amendment`, `amend_kind` | 다시 제출한 보고서인가, 머리말 원문(여럿이면 쉼표). `정정명령부과`·`정정제출요구` 는 감독원이 원래 보고서에 붙인 표시라 정정으로 치지 않는다. 이름을 모르면 `is_amendment` 는 빈 값 |
| `first_seen_at` | **우리가** 처음 본 시각(UTC) |
| `source_state`, `state_changed_at` | `seen` / `missing`(다시 조회했을 때 없음), 그 상태가 바뀐 시각(바뀐 적 없으면 빈 값) |

## 쓸 때 조심할 것

- `first_seen_at` 은 당시 공개 시각이 아니다. 과거분은 모두 우리가 모은 날이 찍힌다. 과거 시점은 `rcept_dt` 로 판단한다.
- 접수일까지만 알 수 있다. 같은 날 접수된 원본과 정정본의 장중 앞뒤는 모르므로 **하루 단위 분석만** 된다.
- `corp_cls`·`corp_name`·`stock_code` 는 조회한 때의 값이다. 그 시절의 시장 구분으로 쓰지 않는다.
- 완결은 "원천이 알려 준 건수와 일치" 까지다. 원천이 빠뜨린 것은 알 수 없다. 표본 대조도 같은 원천의 다른 조회와 견주는 것이다.
- `missing` 이 공식 철회를 뜻하지는 않는다. 철회 표시는 `rm` 을 본다.

## 동작

- **과거분(`kr-filings-backfill --year`)** 은 달 단위로 받는다. 덜 끝난 연도면 남은 달만 이어 받고, 다 끝난 연도를 다시 돌리면 전부 다시 확인한다.
  오래된 구간을 저절로 돌아가며 재검사하지는 않는다. 필요하면 그 연도를 다시 돌린다.
- **최근분(`kr-filings-recent`)** 은 마지막 완료 지점 7일 앞부터 어제까지 하루씩 받는다. 85일 넘게 멈췄거나 과거분이 없으면
  `kr_filings_backfill_required` 로 멈춘다. 전년도와 올해에서 완료 지점 앞의 달이 하나라도 덜 끝났을 때도 같다
  (로그의 `kr_filings_month_unfinished` 가 그 달이다). 새해에 올해 파일이 없으면 전년도 몫은 저장하고 `kr_filings_slot_absent` 로 끝난다.
- **읽기 전용(`--plan`)** 은 조회와 대조만 한다. 호출 수는 그대로 든다. `--sample N` 은 정정이 여러 번 있는 회사 N곳을 회사 지정 조회로
  다시 받아 접수번호 집합을 견주고 건수만 남긴다. 한 번 더 받아도 다르면 지표를 남기고
  `kr_filings_sample_mismatch` 로 실패한다(`sample_company_only` 는 구간 조회가 빠뜨린 번호 수).
  최근분은 전년도와 올해만 살피므로, 그보다 오래된 연도가 다 끝났는지는 연도별 `--plan` 으로 확인한다(`filings_added=0` 이면 다 들어 있다).
  `--dry-run` 은 다른 모드와 같이 아무것도 부르지 않는다.
- 여러 쪽을 넘기는 동안 쪽 번호·전체 건수·전체 쪽 수가 같고 고유 접수번호 수가 전체 건수와 같아야 한다. 끝이 최근 7일 안이고
  여러 쪽이면 전체를 한 번 더 읽어 접수번호 집합이 같을 때만 받아들인다. 어긋나면 구간을 처음부터 다시 받는다(읽기는 합쳐서 최대 4번).
- 이미 끝난 달이 0건이면 `kr_filings_month_empty` 로 실패하고 완료로 적지 않는다. 진행 중인 이번 달과 최근분의 하루 구간만 0건을
  받아들이되 잇달아 두 번 확인한다. 이번 달이 0건이면 과거분은 그달의 완료 지점을 적지 않는다.
- 오늘 목록은 계속 바뀌므로 받지 않는다. 접수일 다음 날 받으므로 자료가 하루 늦다.
- 사라진 번호를 다루는 법이 다르다. 과거분은 그달에 다른 자료가 있으면 사라진 번호만 `missing` 으로 바꾼다. 최근분은 하루가 통째로
  비면 `kr_filings_vanished` 로 멈춘다. 원천 화면에서 정말 없어졌는지 보고 그 연도를 과거분으로 다시 돌리면 `missing` 으로 정리되고 최근분이 다시 돈다.
- 최근분은 전년도와 올해 두 파일에 같은 접수번호가 있거나 생기면 `kr_filings_conflict` 로 멈춘다. 과거분은 한 해 파일만 읽으므로
  다른 해와의 중복은 보지 않는다. 여러 해를 합쳐 쓸 때는 `rcept_no` 가 유일한지 확인한다.
- 완료 지점과 확인 시각은 parquet 스키마 메타데이터 `kr_filings_months` 에 달별로 둔다. 자료와 같은 파일이라 따로 앞서 가지 않는다.
  행이 바뀌거나 완료 지점이 나아가면 쓴다. 같은 날 같은 자료를 다시 받으면 쓰지 않는다.
  `checked_at` 은 마지막으로 **저장한** 확인 시각이다. 바뀐 것이 없어 쓰지 않은 확인은 실행 로그에만 남는다.
- 호출 상한은 **한 번 실행마다** 5,000회(재시도 포함, `--budget`)다. 하루 여러 번 돌린 합은 세지 않는다. 과거분은 매달 1~2일(KST)에
  돌지 않는다. 월간 재무 수집이 같은 키를 쓰기 때문이다. 최근분은 호출이 적어 1~2일에도 돈다. **월간 재무를 다른 날 손으로 돌린다면 그날은 과거분을 돌리지 않는다**(코드가 막아 주지 않는다). 상한이나 한도 초과로 멈추면 끝난 달까지 저장하고 **실패로 끝난다** — 다시 돌리면 이어 간다.
- `kr_dart/` 에 쓰는 것은 이 워크플로 하나여야 한다. 교체 직전에 파일이 읽을 때와 같은지 보지만, 그 확인과 업로드 사이의 아주 짧은
  틈은 남는다. 줄 세우기는 Actions 안에서만 통하므로, 로컬에서 `--upload-drive` 로 쓰기 실행을 하면 워크플로와 겹칠 수 있다. 워크플로가
  돌지 않을 때만 하고, 손으로 파일을 바꾸지 않는다.

## 자주 볼 코드

| 코드 | 할 일 |
|---|---|
| `kr_filings_backfill_required` | 로그에 `kr_filings_month_unfinished` 가 있으면 그 달의 연도를 backfill 로 다시 돌린다 |
| `kr_filings_slot_absent` | 로그의 `filings_file` 을 Drive `kr_dart/` 에 올린다 |
| `kr_filings_budget_reached`·`kr_filings_quota_exceeded` | 끝난 달은 저장됐다. 다음 날 같은 연도를 다시 돌린다 |
| `kr_filings_incomplete` | 받는 동안 목록이 계속 바뀌었다. 저녁이나 다음 날 다시 돌린다 |
| `kr_filings_vanished` | 전에 있던 구간이 0건이다. 위 "사라진 번호" 절차대로 한다 |
| `kr_filings_month_empty` | 끝난 달이 0건이다. 나중에 그 연도를 다시 돌린다. 계속 같으면 원천 화면을 본다 |
| `kr_filings_sample_mismatch` | 구간 조회와 회사 지정 조회가 다르다. 쓰기를 시작하지 말고 원인부터 본다 |
| `kr_filings_baseline_invalid` | Drive 파일의 형식이 다르거나 완료 지점이 오늘 이후다. 파일을 사람이 본다 |
| `kr_filings_response_invalid`·`kr_filings_conflict` | 응답 모양이 바뀌었거나 같은 번호의 접수일·회사가 달라졌다. 사람이 본다 |
| `kr_filings_file_changed` | 도중에 다른 쓰기가 있었다. 덮지 않았으니 다시 돌린다 |

## 켜는 순서

1. Drive `[Database] Market Crawling Data/` 에 폴더 `kr_dart` 를 만들고 `kr_filings_placeholders/` 의 15개(2016~2030)를 올린다.
2. Actions → `KR Filings` 를 `backfill`, 한 연도, `read_only=true`, `sample=5` 로 한 번. 성공했고
   `sample_companies` 와 `sample_with_original` 이 0 보다 큰지 본다.
   `kr_filings_response_invalid` 가 없으면 한 쪽 100건이라는 쪽수 가정이 실제와 맞는 것이다. `filings_unparsed_listed` 가 크면 이름 해석부터 고친다.
3. 같은 연도를 `read_only=false` 로 돌리고, 한 번 더 돌려 `kr_filings_unchanged` 가 나오는지 본다.
4. 나머지 연도를 하나씩 돌린다. 올해까지 끝낸다.
5. `recent` 를 `read_only=false` 로 한 번 돌려 확인한 뒤, 워크플로의 `schedule` 세 줄 주석을 푼다(예약 실행은 늘 최근분·쓰기).
   외부 디스패처로 부른다면 `mode=recent`, `read_only=false` 를 넘긴다.
6. 2031년 전에 `python scripts/make_kr_filings_placeholders.py --years 2031` 로 다음 슬롯을 만들어 올린다.

되돌리기: 워크플로를 끄고(`gh workflow disable`) `kr_dart/` 폴더를 지운다. 다른 수집은 이 폴더를 읽지 않는다.

## 예상 호출

달마다 `올림(그달 건수 ÷ 100)` 회에 고유번호 목록 1회. 한 해 24,000건(상장사 12,000건의 2배로 잡은 추정)이면
최대 240 + 12 + 1 = 253회, 11년이면 약 2,800회다. 한 번에 1.7~1.9초로 보면 한 해 7~8분, 전체 80~90분이다.
최근 7일에 걸친 여러 쪽 구간만 두 번 읽으므로
지난 연도에는 늘지 않고, 올해분은 그달 쪽수만큼 는다. 최근분은 평소 하루 11회 안팎이고 마감 직후에는 붐빈 날의 쪽수가 두 배로 든다.
실제 건수는 아직 세지 않았다.
