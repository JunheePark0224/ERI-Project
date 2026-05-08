# ERI × LTC 2차원 매트릭스 분석 — 심화 개인 프로젝트

## 프로젝트 개요

1차 팀 프로젝트(01_original_project)에서 ERI–LTC 상관계수가 r = -0.184로 약하게 나타났습니다. 당시에는 원인을 충분히 분석하지 못한 채 마무리되었으나, 이후 돌아보며 두 지표가 서로 다른 차원을 측정하고 있음을 발견하였습니다.

| 지표 | 측정 내용 |
|------|-----------|
| ERI  | 구조적 취약성 (인프라 부족, 독거노인 비율 등) |
| LTC  | 현재화된 돌봄 수요 (실제 중증 신청 비율) |

이 발견을 바탕으로 두 지표를 상관관계가 아닌 **2차원 매트릭스**로 재해석하여, 60개 구를 4가지 정책 유형으로 분류하고 노인 복지 자원 배분 우선순위를 도출하는 심화 분석을 개인 프로젝트로 진행하였습니다.

---

## 기술 스택

| 분류 | 기술 |
|------|------|
| 데이터베이스 | MySQL 8.0 |
| 분석 | SQL (윈도우 함수: RANK, LAG) |
| 시각화 | Python 3, Matplotlib, Pandas |

---

## 분석 흐름

```
ERI 결과 데이터 + LTC 고중증 비율 데이터
      ↓
구별 2019~2024 평균 산출 (avg_panel)
      ↓
ERI × LTC 2차원 매트릭스 분류 (4가지 유형)
      ↓
유형별 심층 분석 (윈도우 함수: RANK, LAG)
      ↓
연도별 유형 변화 탐지 (matrix_yearly)
      ↓
B유형 ERI 상승 구 탐지 (인사이트 3)
      ↓
시각화 및 정책 제언
```

---

## 매트릭스 유형 정의

| 유형 | 조건 | 정책 방향 |
|------|------|-----------|
| A: 즉각개입 | ERI↑ LTC↑ | 즉각적인 돌봄 인력 및 시설 확충 |
| B: 선제투자 | ERI↑ LTC↓ | 구조적 취약성 악화 전 선제적 인프라 투자 |
| C: 서비스확충 | ERI↓ LTC↑ | 인프라보다 서비스 공급 확대 |
| D: 안정지역 | ERI↓ LTC↓ | 현 수준 유지 및 모니터링 |

---

## 주요 발견

- **부산 역설**: 부산은 ERI 최상위(B유형 19개 중 10개)인데 LTC는 낮음 → 잠재 위험 집중 지역
- **강남/서초/송파 역설**: ERI 낮은데 LTC 높음 → 인프라가 좋을수록 서비스 이용률 높아지는 현상
- **B→A 유형 변화**: 인천_동구가 2019→2024 사이 잠재 위험이 현실화
- **위험 악화 구**: 부산_북구(+2.79), 부산_금정구(+2.48), 서울_중구(+2.12) ERI 지속 상승 중

### ERI × LTC 2차원 매트릭스 산점도
![Matrix Scatter](./visualization/matrix_scatter.png)

### B유형 ERI 상승 구 시계열 트렌드
![B Type ERI Trend](./visualization/b_type_eri_trend.png)

---

## 재현 방법

### 0. 사전 요구사항

- MySQL 8.0
- Python 3 + 아래 패키지 설치

```bash
pip install pandas matplotlib adjustText
```

> 시각화 코드의 한글 폰트는 Windows 기준 `Malgun Gothic`으로 설정되어 있습니다. Mac/Linux 환경에서는 `matrix_scatter.py`, `b_type_eri_trend.py` 상단의 `plt.rcParams['font.family']` 값을 설치된 한글 폰트명으로 변경하세요.

### 1. 인코딩 변환

`data/` 폴더에서 실행합니다.

```bash
cd data
python clean_encoding.py
```

`clean_dim_region.csv`, `clean_eri_month_long.csv`, `clean_ltc_highseverity_month_long.csv` 3개 파일이 생성됩니다.

### 2. MySQL Uploads 폴더에 파일 복사

MySQL은 `LOAD DATA INFILE` 실행 시 `secure_file_priv`로 지정된 폴더에서만 파일을 읽습니다. 생성된 `clean_` 파일 3개를 해당 경로에 복사합니다.

```
# Windows 기준 기본 경로
C:/ProgramData/MySQL/MySQL Server 8.0/Uploads/
```

> 경로가 다를 경우 MySQL에서 아래 명령어로 확인하세요.
> ```sql
> SHOW VARIABLES LIKE 'secure_file_priv';
> ```
> 확인된 경로와 다르다면 `01_setup.sql`의 `LOAD DATA INFILE` 경로를 직접 수정하세요.

### 3. SQL 순서대로 실행

MySQL Workbench 또는 CLI에서 아래 순서대로 실행합니다.

```
01_setup.sql          # 스키마/테이블 생성 및 데이터 로드
02_avg_panel.sql      # 구별 전체 평균 산출
03_matrix.sql         # 매트릭스 분류 + insight1 export
04_analysis.sql       # 유형별 심층 분석 (윈도우 함수)
05_yearly_matrix.sql  # 연도별 유형 분류
06_insights.sql       # 인사이트 2, 3 분석 + export
```

> `03_matrix.sql`과 `05_yearly_matrix.sql`의 분류 기준값(mean_eri = 75.3577, mean_ltc = 0.3346)은 `02_avg_panel.sql` 실행 결과에서 산출된 전체 평균값입니다. 동일한 데이터를 사용하면 값이 일치합니다.

### 4. Export 결과물 이동

`03_matrix.sql`과 `06_insights.sql` 실행 후 생성되는 CSV 파일들이 MySQL Uploads 폴더에 저장됩니다. 해당 파일들을 `data/` 폴더로 이동합니다.

```
insight1_matrix_classification.csv  →  data/
insight2_type_change.csv            →  data/
insight3_b_type_rising.csv          →  data/
```

### 5. 시각화 실행

**반드시 `visualization/` 폴더에서 실행해야 합니다.** (`../data/` 상대경로 의존)

```bash
cd visualization
python matrix_scatter.py
python b_type_eri_trend.py
```

---

## 폴더 구조

```
02_advanced_analysis/
│
├── data/                                     # 분석 데이터
│   ├── dim_region.csv                        # 60개 구 기준 정보
│   ├── eri_month_long.csv                    # ERI 월별 패널
│   ├── ltc_highseverity_month_long.csv       # LTC 고중증 비율 패널
│   ├── clean_encoding.py                     # 인코딩 변환 스크립트
│   ├── eri_yearly_change_result.csv          # 연도별 ERI 변화율
│   ├── matrix_yearly_result.csv             # 연도별 유형 분류
│   ├── insight1_matrix_classification.csv   # 인사이트 1: 전체 유형 분류
│   ├── insight2_type_change.csv             # 인사이트 2: 유형 변화 구
│   └── insight3_b_type_rising.csv           # 인사이트 3: B유형 ERI 상승 구
│
├── sql/                                      # SQL 분석 스크립트
│   ├── 01_setup.sql
│   ├── 02_avg_panel.sql
│   ├── 03_matrix.sql
│   ├── 04_analysis.sql
│   ├── 05_yearly_matrix.sql
│   └── 06_insights.sql
│
└── visualization/                            # 시각화 코드 및 결과
    ├── matrix_scatter.py                     # ERI × LTC 산점도
    ├── b_type_eri_trend.py                   # B유형 ERI 트렌드
    ├── matrix_scatter.png                    # 시각화 결과
    └── b_type_eri_trend.png                  # 시각화 결과
```