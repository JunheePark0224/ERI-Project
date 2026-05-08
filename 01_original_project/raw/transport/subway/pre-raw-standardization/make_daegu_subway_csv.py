import pandas as pd
from pathlib import Path

# Paths
SCRIPT_DIR = Path(__file__).resolve().parent
SUBWAY_DIR = SCRIPT_DIR.parent

INPUT_FILE = SUBWAY_DIR / "original" / "국가철도공단_대구_지하철_주소데이터_20230901.csv"
OUTPUT_FILE = SUBWAY_DIR / "subway_daegu_raw.csv"


def extract_gu(addr: str):
    """Extract the first token ending with '구' from the address."""
    if not isinstance(addr, str):
        return None
    for token in addr.split():
        if token.endswith("구"):
            return token
    return None


def main():
    # Read original Daegu subway CSV (EUC-KR encoding)
    df = pd.read_csv(INPUT_FILE, encoding="cp949")

    # Add district (구) column
    df["구"] = df["도로명주소"].apply(extract_gu)

    # Save cleaned CSV as UTF-8
    df.to_csv(OUTPUT_FILE, index=False, encoding="utf-8-sig")
    print(f"✔ Saved to: {OUTPUT_FILE}")


if __name__ == "__main__":
    main()
