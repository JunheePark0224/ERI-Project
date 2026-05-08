import pandas as pd
from pathlib import Path

# Paths
SCRIPT_DIR = Path(__file__).resolve().parent
SUBWAY_DIR = SCRIPT_DIR.parent
INPUT_FILE = SUBWAY_DIR / "original" / "국가철도공단_광주1호선_주소데이터_20241021.csv"
OUTPUT_FILE = SUBWAY_DIR / "subway_gwangju_raw.csv"


def extract_gu(addr: str):
    """Extract the first token ending with '구' from the address."""
    if not isinstance(addr, str):
        return None
    for token in addr.split():
        if token.endswith("구"):
            return token
    return None


def main():
    # Read CSV (Gwangju subway data is encoded in CP949/EUC-KR)
    df = pd.read_csv(INPUT_FILE, encoding="cp949")

    # Determine district (구) using 지번주소 → 도로명주소 fallback
    def get_gu(row):
        gu = extract_gu(row.get("지번주소", ""))
        if gu is None:
            gu = extract_gu(row.get("도로명주소", ""))
        return gu

    df["구"] = df.apply(get_gu, axis=1)

    # Save final cleaned file as UTF-8
    df.to_csv(OUTPUT_FILE, index=False, encoding="utf-8-sig")
    print(f"✔ Saved to: {OUTPUT_FILE}")


if __name__ == "__main__":
    main()
