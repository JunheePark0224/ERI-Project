import matplotlib.pyplot as plt
import pandas as pd

# 한글 폰트 설정 (Windows)
plt.rcParams['font.family'] = 'Malgun Gothic'
plt.rcParams['axes.unicode_minus'] = False

# 데이터 로드
yearly = pd.read_csv('../data/eri_yearly_change_result.csv', header=None)
yearly.columns = ['region_key', 'year', 'yearly_avg_eri', 'eri_change']
yearly['yearly_avg_eri'] = pd.to_numeric(yearly['yearly_avg_eri'], errors='coerce')

i3 = pd.read_csv('../data/insight3_b_type_rising.csv', header=None)
i3.columns = ['region_key', 'sido_short', 'avg_eri', 'avg_ltc', 'eri_2019', 'eri_2024', 'eri_change']

# ERI 상승 상위 6개 구
top6 = i3[i3['eri_change'] > 0].nlargest(6, 'eri_change')['region_key'].tolist()
colors = ['#E63946', '#F4A261', '#2A9D8F', '#457B9D', '#6A4C93', '#E9C46A']

fig, ax = plt.subplots(figsize=(12, 7))
fig.patch.set_facecolor('#F8F9FA')
ax.set_facecolor('#F8F9FA')

for i, region in enumerate(top6):
    data = yearly[yearly['region_key'] == region].sort_values('year')
    change = i3[i3['region_key'] == region]['eri_change'].values[0]
    label = f'{region} (+{change:.2f})'
    ax.plot(data['year'], data['yearly_avg_eri'], marker='o', linewidth=2.2,
            markersize=7, color=colors[i], label=label, zorder=3)
    last = data.iloc[-1]
    ax.annotate(f"{last['yearly_avg_eri']:.1f}",
                xy=(last['year'], last['yearly_avg_eri']),
                xytext=(last['year'] + 0.1, last['yearly_avg_eri'] + 0.15),
                fontsize=8, color=colors[i], fontweight='bold')

ax.set_xlabel('연도', fontsize=12, labelpad=10, color='#333333')
ax.set_ylabel('연평균 ERI 점수', fontsize=12, labelpad=10, color='#333333')
ax.set_title('B유형(선제투자) 중 ERI 상승 구 시계열 트렌드 (2019~2024)\n구조적 취약성이 악화되고 있는 선제 투자 우선순위 지역',
             fontsize=13, fontweight='bold', pad=16, color='#1a1a2e')

ax.set_xticks([2019, 2020, 2021, 2022, 2023, 2024])
ax.grid(True, linestyle='--', alpha=0.3, color='#cccccc')
ax.tick_params(colors='#555555')

ax.legend(loc='lower right', fontsize=9.5, framealpha=0.9, edgecolor='#cccccc',
          facecolor='white', title='구 (2019→2024 ERI 변화)', title_fontsize=10)

ax.text(0.02, 0.04,
        '※ ERI 점수가 높을수록 구조적 취약성이 높음\n※ 현재 B유형(ERI↑ LTC↓)이면서 ERI 상승 중인 구 = 선제 투자 우선순위',
        transform=ax.transAxes, fontsize=8.5, color='#666666',
        verticalalignment='bottom',
        bbox=dict(boxstyle='round,pad=0.4', facecolor='white', alpha=0.7, edgecolor='#cccccc'))

plt.tight_layout()
plt.savefig('b_type_eri_trend.png', dpi=180, bbox_inches='tight', facecolor='#F8F9FA')
plt.close()
print("저장 완료: b_type_eri_trend.png")