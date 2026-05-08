import pandas as pd

# Read file paths
input_path = r"C:\Users\jukun\Desktop\Big Data Practice\Project\Project Files\raw\socioecon\original\408_DT_30404_N0002_20251125214048.csv"
output_path = r"C:\Users\jukun\Desktop\Big Data Practice\Project\Project Files\raw\socioecon\housing_rent_price_index_month_2016_2024.csv"

# Read CSV file
df = pd.read_csv(input_path, encoding='utf-8-sig')

# Insert sido_short and sigungu_name columns after '지역별' column
# Find the index of '지역별' column
region_col_idx = df.columns.get_loc('지역별')

# Add new columns
df.insert(region_col_idx + 1, 'sido_short', None)
df.insert(region_col_idx + 2, 'sigungu_name', None)

# Track current sido for filling sigungu rows
current_sido = None

# List of regions that are actually 군 but appear without '군' suffix
gun_regions = ['기장', '달성']

# Extract sido_short and sigungu_name for each row
for idx, row in df.iterrows():
    region_name = row['지역별']
    
    # Skip if region_name is NaN or not a string
    if pd.isna(region_name) or not isinstance(region_name, str):
        continue
    
    region_clean = region_name.strip()
    
    # Check if this is a sido-level row
    # Sido-level: 서울, 부산, 광주, 인천, 대구
    if region_clean == '서울':
        current_sido = '서울'
        df.at[idx, 'sido_short'] = current_sido
        df.at[idx, 'sigungu_name'] = None
    elif region_clean == '부산':
        current_sido = '부산'
        df.at[idx, 'sido_short'] = current_sido
        df.at[idx, 'sigungu_name'] = None
    elif region_clean == '광주':
        current_sido = '광주'
        df.at[idx, 'sido_short'] = current_sido
        df.at[idx, 'sigungu_name'] = None
    elif region_clean == '인천':
        current_sido = '인천'
        df.at[idx, 'sido_short'] = current_sido
        df.at[idx, 'sigungu_name'] = None
    elif region_clean == '대구':
        current_sido = '대구'
        df.at[idx, 'sido_short'] = current_sido
        df.at[idx, 'sigungu_name'] = None
    elif region_clean == '전국':
        # Reset current sido for national level
        current_sido = None
        df.at[idx, 'sido_short'] = None
        df.at[idx, 'sigungu_name'] = None
    else:
        
        # Check if current_sido is one of the 5 target cities
        if current_sido in ['서울', '부산', '광주', '인천', '대구']:
            df.at[idx, 'sido_short'] = current_sido
            
            # Check if it ends with '군' or is in the gun_regions list - if so, set sigungu_name to None
            if region_clean.endswith('군') or region_clean in gun_regions:
                df.at[idx, 'sigungu_name'] = None
            else:
                # Append '구' to the region name if it doesn't already end with '구'
                if region_clean.endswith('구'):
                    df.at[idx, 'sigungu_name'] = region_clean
                else:
                    df.at[idx, 'sigungu_name'] = region_clean + '구'
        else:
            # Not in target cities, set both to None
            df.at[idx, 'sido_short'] = None
            df.at[idx, 'sigungu_name'] = None

# Save result
df.to_csv(output_path, index=False, encoding='utf-8-sig')
