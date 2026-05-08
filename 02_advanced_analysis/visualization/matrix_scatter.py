import matplotlib.pyplot as plt
import pandas as pd
from adjustText import adjust_text

# 한글 폰트 설정 (Windows)
plt.rcParams['font.family'] = 'Malgun Gothic'
plt.rcParams['axes.unicode_minus'] = False

# 데이터 로드
df = pd.read_csv('../data/insight1_matrix_classification.csv', header=None)
df.columns = ['region_key', 'sido_short', 'sigungu_name', 'avg_eri', 'avg_ltc', 'matrix_type']

# 기준선 (60개 구 전체 평균)
eri_mid = 75.3577325208333
ltc_mid = 0.33464330509259266

# 유형별 색상
color_map = {
    'A: 즉각개입':  '#E63946',
    'B: 선제투자':  '#F4A261',
    'C: 서비스확충': '#457B9D',
    'D: 안정지역':  '#2d6a4f'
}

fig, ax = plt.subplots(figsize=(16, 11))
fig.patch.set_facecolor('#F8F9FA')
ax.set_facecolor('#F8F9FA')

# 4분면 배경
ax.axvspan(eri_mid, df['avg_eri'].max() + 2, alpha=0.04, color='#E63946')
ax.axvspan(df['avg_eri'].min() - 2, eri_mid, alpha=0.04, color='#457B9D')

# 기준선
ax.axvline(x=eri_mid, color='#666666', linestyle='--', linewidth=1.2, alpha=0.6)
ax.axhline(y=ltc_mid, color='#666666', linestyle='--', linewidth=1.2, alpha=0.6)

# 산점도
for mtype, color in color_map.items():
    subset = df[df['matrix_type'] == mtype]
    ax.scatter(subset['avg_eri'], subset['avg_ltc'],
               c=color, s=100, alpha=0.85, edgecolors='white',
               linewidths=0.8, zorder=3, label=f'{mtype} ({len(subset)}개)')

# 60개 구 레이블 전부 표시 (adjustText로 겹침 방지)
texts = []
for _, row in df.iterrows():
    color = color_map[row['matrix_type']]
    t = ax.text(row['avg_eri'], row['avg_ltc'], row['region_key'],
                fontsize=6.5, color=color, fontweight='bold', zorder=4)
    texts.append(t)

adjust_text(texts, ax=ax,
            arrowprops=dict(arrowstyle='-', color='#aaaaaa', lw=0.4),
            expand_points=(1.5, 1.5),
            force_points=(0.3, 0.3))

# 4분면 레이블
ax.text(88, ltc_mid + 0.025, 'A: 즉각개입\n(ERI↑ LTC↑)', fontsize=9,
        color='#E63946', fontweight='bold', ha='center', alpha=0.7)
ax.text(88, ltc_mid - 0.032, 'B: 선제투자\n(ERI↑ LTC↓)', fontsize=9,
        color='#F4A261', fontweight='bold', ha='center', alpha=0.7)
ax.text(50, ltc_mid + 0.025, 'C: 서비스확충\n(ERI↓ LTC↑)', fontsize=9,
        color='#457B9D', fontweight='bold', ha='center', alpha=0.7)
ax.text(50, ltc_mid - 0.032, 'D: 안정지역\n(ERI↓ LTC↓)', fontsize=9,
        color='#2d6a4f', fontweight='bold', ha='center', alpha=0.7)

# 축 설정
ax.set_xlabel('평균 ERI 점수 (구조적 취약성 지수)', fontsize=12, labelpad=10, color='#333333')
ax.set_ylabel('평균 LTC 고중증 비율 (실제 돌봄 수요)', fontsize=12, labelpad=10, color='#333333')
ax.set_title('ERI × LTC 2차원 매트릭스 분석\n5개 대도시 60개 구 노인 복지 자원 배분 우선순위',
             fontsize=14, fontweight='bold', pad=16, color='#1a1a2e')

ax.set_xlim(28, 100)
ax.set_ylim(0.22, 0.45)
ax.grid(True, linestyle='--', alpha=0.3, color='#cccccc')
ax.tick_params(colors='#555555')

# 범례
ax.legend(loc='upper left', fontsize=9.5, framealpha=0.9, edgecolor='#cccccc',
          facecolor='white', title='유형 분류', title_fontsize=10)

plt.tight_layout()
plt.savefig('matrix_scatter.png', dpi=180, bbox_inches='tight', facecolor='#F8F9FA')
plt.close()
print("저장 완료: matrix_scatter.png")