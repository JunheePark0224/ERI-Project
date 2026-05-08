import pandas as pd

df = pd.read_csv(r"C:\Users\jukun\Desktop\Big Data Practice\Project\Project Files\result\eri_ltc_validation_panel.csv")

r = df['eri_score'].corr(df['high_severity_ratio'])

print("ERI-LTC Overall Correlation (r):", r)
