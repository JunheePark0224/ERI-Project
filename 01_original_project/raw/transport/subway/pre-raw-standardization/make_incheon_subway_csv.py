import pandas as pd
from pathlib import Path

# Paths
SCRIPT_DIR = Path(__file__).resolve().parent
SUBWAY_DIR = SCRIPT_DIR.parent

INPUT_FILE = SUBWAY_DIR / "original" / "인천교통공사_인천지하철 역 주소 및 전화번호_20250630.csv"
OUTPUT_FILE = SUBWAY_DIR / "subway_incheon_raw.csv"


def extract_gu(addr: str):
    """Extract the first token ending with '구'."""
    if not isinstance(addr, str):
        return None
    for token in addr.split():
        if token.endswith("구"):
            return token
    return None


def main():
    # Read CSV (Incheon dataset is usually EUC-KR encoded)
    df = pd.read_csv(INPUT_FILE, encoding="cp949")

    # Rename columns to match standardized format
    df = df.rename(columns={
        "호선": "선명",
        "주소": "주소"
    })

    # Add district column
    df["구"] = df["주소"].apply(extract_gu)

    # Save as UTF-8 CSV
    df.to_csv(OUTPUT_FILE, index=False, encoding="utf-8-sig")
    print(f"✔ Saved to: {OUTPUT_FILE}")


if __name__ == "__main__":
    main()
