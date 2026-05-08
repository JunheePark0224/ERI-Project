import pandas as pd
import geopandas as gpd
from shapely.geometry import Point
from pathlib import Path

# Directories
SCRIPT_DIR = Path(__file__).resolve().parent      # .../busstop/pre-raw-standardization
BUSSTOP_DIR = SCRIPT_DIR.parent                   # .../busstop

# File paths
busan_csv = BUSSTOP_DIR / "original" / "부산광역시_버스 정류소 정보_20250121.csv"
busan_gu_shp = SCRIPT_DIR / "bnd_sigungu_21_2024_2Q.shp"
output_csv = BUSSTOP_DIR / "bus_stops_busan_raw.csv"

def main():
    # Load Busan bus stop CSV
    # If encoding error occurs, try encoding="cp949" or "euc-kr"
    df = pd.read_csv(busan_csv)

    # Coordinate column names (from your example)
    lon_col = "gpsx"   # longitude
    lat_col = "gpsy"   # latitude

    # Ensure numeric coordinates
    df[lon_col] = pd.to_numeric(df[lon_col], errors="coerce")
    df[lat_col] = pd.to_numeric(df[lat_col], errors="coerce")

    # Convert to GeoDataFrame (WGS84)
    geometry = [Point(xy) for xy in zip(df[lon_col], df[lat_col])]
    bus_gdf = gpd.GeoDataFrame(df, geometry=geometry, crs="EPSG:4326")

    # Load Busan sigungu boundary shapefile
    gu_gdf = gpd.read_file(busan_gu_shp)

    # District name column in this shapefile
    name_col = "SIGUNGU_NM"
    if name_col not in gu_gdf.columns:
        raise ValueError(f"{name_col} not found in shapefile columns: {list(gu_gdf.columns)}")

    # Align CRS if different
    if gu_gdf.crs != bus_gdf.crs:
        gu_gdf = gu_gdf.to_crs(bus_gdf.crs)

    # Spatial join (point → polygon)
    joined = gpd.sjoin(
        bus_gdf,
        gu_gdf[[name_col, "geometry"]],
        how="left",
        predicate="within"
    )

    # Clean columns
    joined = joined.rename(columns={name_col: "구"})
    joined = joined.drop(columns=[c for c in ["index_right", "geometry"] if c in joined.columns])

    # Save as UTF-8 CSV to busstop folder
    joined.to_csv(output_csv, index=False, encoding="utf-8-sig")

    print(f"Done! Saved to: {output_csv}")

if __name__ == "__main__":
    main()
