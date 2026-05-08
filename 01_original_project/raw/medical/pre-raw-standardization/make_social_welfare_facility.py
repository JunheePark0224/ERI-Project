import pandas as pd
from pathlib import Path


def main():
    # Base directory: raw/medical
    base_dir = Path(__file__).resolve().parents[1]

    # Input: original KOSIS file
    input_path = base_dir / "original" / "socialwelfare.csv"

    # Output: standardized raw file (UTF-8)
    output_path = base_dir / "social_welfare_facility_count_area_year_2005_2024.csv"

    # Read original CSV
    df = pd.read_csv(input_path, encoding="cp949")

    # Region column name in the original file
    region_col = "소재지(시군구)별"

    if region_col not in df.columns:
        raise ValueError(
            f"Expected column '{region_col}' not found. Columns = {list(df.columns)}"
        )

    # Sido mapping (only the 5 cities you want)
    sido_map = {
        "서울특별시": "서울",
        "부산광역시": "부산",
        "대구광역시": "대구",
        "인천광역시": "인천",
        "광주광역시": "광주",
    }

    # Initialize new columns
    df["sido_short"] = pd.NA
    df["sigungu_name"] = pd.NA

    current_sido = None

    # Parse region information
    for idx, raw_label in df[region_col].astype(str).items():
        label = raw_label.strip()

        # Reset context for total/summary rows
        if label in ["전국", "전체", "계", "소계"]:
            current_sido = None
            continue

        # Sido-level row (only 5 cities)
        if label in sido_map:
            current_sido = sido_map[label]
            df.at[idx, "sido_short"] = current_sido
            continue

        # 🚨 Important Fix:
        # If label is NOT a known sido in sido_map AND is NOT 군/구,
        # then reset current_sido to None
        # → prevents wrongly inheriting previous sido (광주 등)
        if not label.endswith("군") and not label.endswith("구"):
            current_sido = None
            df.at[idx, "sido_short"] = None
            continue

        # 군 → only assign sido_short, sigungu stays NA
        if label.endswith("군"):
            df.at[idx, "sido_short"] = current_sido
            continue

        # 구 → assign both sido_short and sigungu_name
        if label.endswith("구"):
            df.at[idx, "sido_short"] = current_sido
            df.at[idx, "sigungu_name"] = label
            continue

    # Reorder columns
    cols = list(df.columns)
    region_idx = cols.index(region_col)
    new_order = (
        cols[:region_idx + 1]
        + ["sido_short", "sigungu_name"]
        + [c for c in cols if c not in ["sido_short", "sigungu_name", region_col]]
    )
    df = df[new_order]

    # Save as UTF-8
    df.to_csv(output_path, index=False, encoding="utf-8-sig")
    print("Done.")


if __name__ == "__main__":
    main()
