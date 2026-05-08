import pandas as pd
import geopandas as gpd
from shapely.geometry import Point
from pathlib import Path

# Directories
SCRIPT_DIR = Path(__file__).resolve().parent          
BUSSTOP_DIR = SCRIPT_DIR.parent                       

# File paths
seoul_xlsx = BUSSTOP_DIR / "original" / "서울시버스정류소위치정보(20251103).xlsx"
seoul_gu_shp = SCRIPT_DIR / "bnd_sigungu_11_2024_2Q.shp"
output_csv = BUSSTOP_DIR / "bus_stops_seoul_raw.csv"

def main():
    # Load Seoul bus stop Excel
    df = pd.read_excel(seoul_xlsx)

    # Coordinate column names
    lon_col = "X좌표"
    lat_col = "Y좌표"

    # Ensure numeric coordinates
    df[lon_col] = pd.to_numeric(df[lon_col], errors="coerce")
    df[lat_col] = pd.to_numeric(df[lat_col], errors="coerce")

    # Convert to GeoDataFrame (WGS84)
    geometry = [Point(xy) for xy in zip(df[lon_col], df[lat_col])]
    bus_gdf = gpd.GeoDataFrame(df, geometry=geometry, crs="EPSG:4326")

    # Load Seoul sigungu boundary
    gu_gdf = gpd.read_file(seoul_gu_shp)

    # Detect district name column
    name_col = "SIGUNGU_NM"
    if name_col not in gu_gdf.columns:
        raise ValueError(f"{name_col} not found in shapefile columns: {list(gu_gdf.columns)}")

    # Align CRS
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
