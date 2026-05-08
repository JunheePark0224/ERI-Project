import pandas as pd
from pathlib import Path


def main():
    # Path settings
    base_dir = Path(__file__).resolve().parents[1]
    input_path = base_dir / "medical_provider_type_facilitycount_quarter_2009_2025.csv"
    output_path = base_dir / "medical_provider_type_facilitycount_quarter_2009_2025.csv"

    df = pd.read_csv(input_path, encoding="utf-8-sig")

    # Mapping for top-level cities
    sido_map = {
        "서울": "서울",
        "부산": "부산",
        "대구": "대구",
        "인천": "인천",
        "광주": "광주",
    }

    df["sido_short"] = pd.NA
    df["sigungu_name"] = pd.NA

    current_sido = None

    for idx, raw_label in df["시군구별"].astype(str).items():
        label = raw_label.strip()

        if label in ["전체", "전국"]:
            current_sido = None
            continue

        if label in sido_map.keys():
            current_sido = sido_map[label]
            df.at[idx, "sido_short"] = current_sido
            continue

        if label.endswith("군"):
            df.at[idx, "sido_short"] = current_sido
            continue

        if label.endswith("구"):
            df.at[idx, "sido_short"] = current_sido
            df.at[idx, "sigungu_name"] = label
            continue

        df.at[idx, "sido_short"] = current_sido

    # Place new columns next to 시군구별
    cols = list(df.columns)
    si_idx = cols.index("시군구별")
    new_order = (
        cols[:si_idx + 1]
        + ["sido_short", "sigungu_name"]
        + [c for c in cols if c not in ["sido_short", "sigungu_name", "시군구별"]]
    )

    df = df[new_order]

    df.to_csv(output_path, index=False, encoding="utf-8-sig")
    print("Done.")


if __name__ == "__main__":
    main()
