# Elderly Risk Index (ERI) — Big Data Pipeline Project

## 프로젝트 개요

5개 대도시(서울 / 부산 / 대구 / 광주 / 인천) 60개 구를 대상으로 노인 취약성을 정량화한 복합 지수(ERI)를 설계하고, Hadoop / Spark 기반 빅데이터 파이프라인으로 구현한 팀 프로젝트입니다.

공공데이터(의료 / 사회경제 / 교통)를 수집하여 8개 지표를 통합한 월별 ERI 패널을 구축하고, 장기요양(LTC) 실데이터를 활용해 지수의 유효성을 검증하였습니다.

---

## 기술 스택

| 분류 | 기술 |
|------|------|
| 빅데이터 인프라 | Hadoop HDFS, Apache Hive, Impala |
| 데이터 처리 | Apache Spark (PySpark RDD) |
| 전처리 | Python, Pandas, GeoPandas |
| 시각화 | Tableau |
| 데이터 출처 | KOSIS, 복지부, 국가철도공단 등 공공포털 |

---

## 데이터 파이프라인

```
공공 원본 데이터
      ↓
Pre-Raw Standardization (Python / GeoPandas)
      ↓
Raw Zone (HDFS)
      ↓
Curated ETL (PySpark) — 8개 지표 정제
      ↓
ERI 산출 (PySpark RDD) — Min-Max 정규화 + 위험 방향 정렬 + 평균 집계
      ↓
LTC 검증 — 장기요양 고중증 비율과 상관관계 분석
```

---

## ERI 구성 지표 (8개)

| 도메인 | 지표 |
|--------|------|
| 의료 | 전문의 수, 병상 수, 의료기관 수 |
| 사회경제 | 노인 독거가구 비율, 사회복지시설 수 |
| 주거 | 월세 가격 지수 |
| 교통 | 버스정류장 수, 지하철역 수 |

---

## 주요 결과

- 60개 구 × 72개월(2019~2024) ERI 패널 구축 완료
- ERI–LTC 전체 상관계수 **r = -0.184** (약한 음의 상관)
- 최고위험 지역: 부산 중구(93.2), 부산 영도구(92.5)
- 월별 상관 트렌드에서 2024년 3월 급락(r = -0.65) 구간 발견

### ERI 히트맵 (지역 × 월별)
![ERI Heatmap](./result/ERI_Heatmap.png)

### Top 10 고위험 지역 (2024년 12월 기준)
![Top 10 High Risk Districts](./result/Top_10_High-Risk_Districts_2024-12.png)

### ERI vs LTC 산점도
![ERI vs LTC Scatter](./result/ERI_vs_LTC_Scatter.png)

### 월별 ERI–LTC 상관 트렌드
![Monthly ERI LTC Correlation Trend](./result/Monthly_ERI_LTC_Correlation_Trend.png)

---

## 폴더 구조

```
01_original_project/
│
├── curated/                        # PySpark ETL 스크립트
│   ├── busstop_count_etl.py
│   ├── doctor_specialty_etl.py
│   ├── elderly_single_person_household_ratio_etl.py
│   ├── hospital_beds_wardtype_etl.py
│   ├── housing_rent_price_index_etl.py
│   ├── medical_provider_type_facilitycount_etl.py
│   ├── social_welfare_facility_count_area_etl.py
│   └── subwaystation_count_etl.py
│
├── lookup/                         # 기준 참조 테이블
│   ├── dim_region.csv              # 60개 구 정의
│   └── dim_time.csv                # 월별 타임라인
│
├── raw/                            # 원본 및 정제 데이터
│   ├── medical/                    # 의료 데이터
│   │   ├── original/               # 미가공 원본
│   │   ├── pre-raw-standardization/# 전처리 스크립트
│   │   └── *.csv                   # 표준화된 RAW 파일
│   ├── socioecon/                  # 사회경제 데이터
│   │   ├── original/
│   │   ├── pre-raw-standardization/
│   │   └── *.csv
│   └── transport/                  # 교통 데이터
│       ├── busstop/
│       └── subway/
│
├── result/                         # ERI 산출 및 검증
│   ├── eri_rdd_job.py              # ERI 산출 스크립트
│   ├── build_ltc_highseverity.py   # LTC 고중증 비율 산출
│   ├── build_eri_ltc_validation_panel.py  # ERI-LTC 매칭
│   ├── calculate_r.py              # 상관계수 계산
│   ├── debug_ltc_parsing.py        # 디버깅 스크립트
│   ├── show_problem_regions.py     # 문제 지역 탐지
│   ├── show_regions.py             # 지역 목록 확인
│   ├── eri_month_long.csv          # ERI 패널 결과
│   ├── ltc_highseverity_month_long.csv    # LTC 고중증 패널
│   ├── eri_ltc_validation_panel.csv       # ERI-LTC 매칭 패널
│   ├── eri_ltc_monthly_corr.csv    # 월별 상관계수
│   └── *.png                       # 시각화 결과물
│
└── validation/                     # LTC 원본 데이터
    └── ltc_grade_assessment_month_YYYY_MM.csv
```