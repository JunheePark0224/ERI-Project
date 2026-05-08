# Elderly Risk Index (ERI) — 노인 취약 지수 분석 프로젝트

> 5개 대도시 60개 구를 대상으로 노인 취약 지수(ERI)를 설계하고,  
> 심화 분석을 통해 노인 복지 자원 배분 우선순위를 도출한 프로젝트입니다.

---

## 프로젝트 구성

| 폴더 | 내용 | 형태 |
|------|------|------|
| [01_original_project](./01_original_project) | ERI 설계 및 빅데이터 파이프라인 구현 | 팀 프로젝트 |
| [02_advanced_analysis](./02_advanced_analysis) | ERI × LTC 2차원 매트릭스 심화 분석 | 개인 프로젝트 |

---

## 1차 프로젝트 — ERI 빅데이터 파이프라인

공공데이터(의료 / 사회경제 / 교통) 8개 지표를 통합하여 월별 노인 취약 지수(ERI)를 설계하고, Hadoop / Spark 기반 빅데이터 파이프라인으로 구현하였습니다. 장기요양(LTC) 실데이터를 활용해 지수의 유효성을 검증하였습니다.

**주요 결과**
- 60개 구 × 72개월(2019~2024) ERI 패널 구축
- 최고위험 지역: 부산 중구(93.2점), 부산 영도구(92.5점)
- ERI–LTC 전체 상관계수 **r = -0.184**

![ERI vs LTC Scatter](./01_original_project/result/ERI_vs_LTC_Scatter.png)

---

## 1차 → 2차 전환 배경

1차 프로젝트에서 ERI–LTC 상관계수가 r = -0.184로 약하게 나타났습니다. 당시에는 원인을 충분히 분석하지 못한 채 마무리되었으나, 이후 돌아보며 두 지표가 서로 다른 차원을 측정하고 있음을 발견하였습니다.

| 지표 | 측정 내용 |
|------|-----------|
| ERI | 구조적 취약성 (인프라 부족, 독거노인 비율 등) |
| LTC | 현재화된 돌봄 수요 (실제 중증 신청 비율) |

상관관계가 약한 것은 모델의 실패가 아니라, **두 지표가 서로 다른 차원을 측정하기 때문**이었습니다. 이 발견을 바탕으로 두 지표를 함께 활용하는 2차원 매트릭스 분석을 기획하였습니다.

---

## 2차 프로젝트 — ERI × LTC 매트릭스 심화 분석

ERI와 LTC를 두 축으로 한 2차원 매트릭스로 60개 구를 4가지 정책 유형으로 분류하고, SQL 윈도우 함수를 활용하여 유형별 심층 분석 및 정책 우선순위를 도출하였습니다.

**매트릭스 유형 정의**

| 유형 | 조건 | 정책 방향 |
|------|------|-----------|
| A: 즉각개입 | ERI↑ LTC↑ | 즉각적인 돌봄 인력 및 시설 확충 |
| B: 선제투자 | ERI↑ LTC↓ | 구조적 취약성 악화 전 선제적 인프라 투자 |
| C: 서비스확충 | ERI↓ LTC↑ | 인프라보다 서비스 공급 확대 |
| D: 안정지역 | ERI↓ LTC↓ | 현 수준 유지 및 모니터링 |

![ERI × LTC 매트릭스 산점도](./02_advanced_analysis/visualization/matrix_scatter.png)

**주요 발견**
- **부산 역설**: ERI 최상위인데 LTC 낮음 → B유형 19개 중 10개가 부산 집중
- **강남/서초/송파 역설**: ERI 낮은데 LTC 높음 → 인프라 좋을수록 서비스 이용률 높아지는 현상
- **잠재 위험 현실화**: 인천_동구가 2019→2024 사이 B→A 유형으로 전환
- **위험 악화 구**: 부산_북구(+2.79), 부산_금정구(+2.48), 서울_중구(+2.12) ERI 지속 상승

![B유형 ERI 트렌드](./02_advanced_analysis/visualization/b_type_eri_trend.png)

---

## 기술 스택

| 구분 | 기술 |
|------|------|
| 1차: 빅데이터 인프라 | Hadoop HDFS, Apache Hive, Impala |
| 1차: 데이터 처리 | Apache Spark (PySpark RDD) |
| 1차: 전처리 / 시각화 | Python, Pandas, GeoPandas, Tableau |
| 2차: 분석 | MySQL 8.0, SQL (윈도우 함수: RANK, LAG) |
| 2차: 시각화 | Python, Matplotlib |

---

## 폴더 구조

```
ERI_Project/
├── README.md                        ← 현재 파일 (대표 README)
├── 01_original_project/             ← 1차 팀 프로젝트
│   ├── README.md
│   ├── curated/                     # PySpark ETL 스크립트
│   ├── lookup/                      # 기준 참조 테이블
│   ├── raw/                         # 원본 데이터
│   ├── result/                      # ERI 산출 및 검증 결과
│   └── validation/                  # LTC 원본 데이터
└── 02_advanced_analysis/            ← 2차 개인 심화 분석
    ├── README.md
    ├── data/                        # 분석 데이터 및 결과 CSV
    ├── sql/                         # SQL 분석 스크립트 (01~06)
    └── visualization/               # 시각화 코드 및 PNG
```