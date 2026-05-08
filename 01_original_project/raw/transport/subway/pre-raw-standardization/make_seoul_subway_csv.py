import pandas as pd
import geopandas as gpd
from shapely.geometry import Point
from pathlib import Path

# Directories
SCRIPT_DIR = Path(__file__).resolve().parent      # .../subway/pre-raw-standardization
SUBWAY_DIR = SCRIPT_DIR.parent                    # .../subway

# File paths
seoul_subway_csv = SUBWAY_DIR / "original" / "서울시 역사마스터 정보_원본.csv"
seoul_gu_shp = SCRIPT_DIR / "bnd_sigungu_11_2024_2Q.shp"
output_csv = SUBWAY_DIR / "subway_seoul_raw.csv"

def main():
    # Load Seoul subway station master CSV
    # If encoding error occurs, set encoding="cp949" explicitly.
    df = pd.read_csv(seoul_subway_csv, encoding="euc-kr")

    # Coordinate column names
    lat_col = "위도"
    lon_col = "경도"

    # Ensure numeric coordinates
    df[lat_col] = pd.to_numeric(df[lat_col], errors="coerce")
    df[lon_col] = pd.to_numeric(df[lon_col], errors="coerce")

    # Convert to GeoDataFrame (WGS84)
    geometry = [Point(xy) for xy in zip(df[lon_col], df[lat_col])]  # Point(lon, lat)
    station_gdf = gpd.GeoDataFrame(df, geometry=geometry, crs="EPSG:4326")

    # Load Seoul sigungu boundary shapefile
    gu_gdf = gpd.read_file(seoul_gu_shp)

    # District name column in this shapefile
    name_col = "SIGUNGU_NM"
    if name_col not in gu_gdf.columns:
        raise ValueError(f"{name_col} not found in shapefile columns: {list(gu_gdf.columns)}")

    # Align CRS
    if gu_gdf.crs != station_gdf.crs:
        gu_gdf = gu_gdf.to_crs(station_gdf.crs)

    # Spatial join (station point → district polygon)
    joined = gpd.sjoin(
        station_gdf,
        gu_gdf[[name_col, "geometry"]],
        how="left",
        predicate="within"
    )

    # Clean columns
    joined = joined.rename(columns={name_col: "구"})
    joined = joined.drop(columns=[c for c in ["index_right", "geometry"] if c in joined.columns])

    # Save as UTF-8 CSV to subway folder
    joined.to_csv(output_csv, index=False, encoding="utf-8-sig")

    print(f"Done! Saved to: {output_csv}")

if __name__ == "__main__":
    main()
