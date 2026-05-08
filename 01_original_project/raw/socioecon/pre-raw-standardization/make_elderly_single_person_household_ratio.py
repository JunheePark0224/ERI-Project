import pandas as pd

# Read file paths
input_path = r"C:\Users\jukun\Desktop\Big Data Practice\Project\Project Files\raw\socioecon\original\독거노인가구비율_시도_시_군_구__20251123215628.csv"
output_path = r"C:\Users\jukun\Desktop\Big Data Practice\Project\Project Files\raw\socioecon\elderly_single_person_household_ratio_year_2015_2024.csv"

# Read CSV file with multi-level header (2 rows)
df = pd.read_csv(input_path, header=[0, 1], encoding='utf-8-sig')

# Add new columns with multi-level column names to match the structure
df[('sido_short', 'sido_short')] = None
df[('sigungu_name', 'sigungu_name')] = None

# Track current sido for filling sigungu rows
current_sido = None

# Extract sido_short and sigungu_name for each row
for idx, row in df.iterrows():
    region_name = row[('행정구역별', '행정구역별')]
    region_clean = region_name.strip()
    
    # Check if this is a sido-level row (no indentation)
    if not region_name.startswith('　'):
        # This is a sido-level row
        if '서울특별시' in region_clean:
            current_sido = '서울'
        elif '부산광역시' in region_clean:
            current_sido = '부산'
        elif '광주광역시' in region_clean:
            current_sido = '광주'
        elif '인천광역시' in region_clean:
            current_sido = '인천'
        elif '대구광역시' in region_clean:
            current_sido = '대구'
        else:
            current_sido = None
        
        # Set sido_short for sido-level row
        df.at[idx, ('sido_short', 'sido_short')] = current_sido
        # sido-level rows don't have sigungu_name
        df.at[idx, ('sigungu_name', 'sigungu_name')] = None
    else:
        # This is a sigungu-level row (has indentation)
        # Inherit sido_short from current sido
        df.at[idx, ('sido_short', 'sido_short')] = current_sido
        
        # Set sigungu_name only if sido_short is one of the 5 target cities
        # and the region doesn't end with '군'
        if current_sido in ['서울', '부산', '광주', '인천', '대구'] and not region_clean.endswith('군'):
            df.at[idx, ('sigungu_name', 'sigungu_name')] = region_clean
        else:
            df.at[idx, ('sigungu_name', 'sigungu_name')] = None

# Rearrange column order (sido_short, sigungu_name right after 행정구역별)
cols = df.columns.tolist()
# Find index of ('행정구역별', '행정구역별') column
admin_col_idx = 0  # It's the first column
# New column order: 행정구역별, sido_short, sigungu_name, rest of columns
new_cols = [cols[0]] + [('sido_short', 'sido_short'), ('sigungu_name', 'sigungu_name')] + cols[1:-2]
df = df[new_cols]

# Save result
df.to_csv(output_path, index=False, encoding='utf-8-sig')
