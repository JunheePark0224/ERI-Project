import pandas as pd

files = [
    'dim_region.csv',
    'eri_month_long.csv',
    'ltc_highseverity_month_long.csv'
]

for f in files:
    df = pd.read_csv(f, encoding='utf-8-sig')
    # BOM 없는 순수 utf-8로 저장
    df.to_csv(f'clean_{f}', index=False, encoding='utf-8', 
              errors='replace')
    print(f'완료: clean_{f}')