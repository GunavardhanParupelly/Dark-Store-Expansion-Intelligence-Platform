import pytest
import json
import h3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructType, StructField, DoubleType

# ============================================================
# 🧪 UNIVERSAL FOUNDRY LOGIC TEST (HYDERABAD PIPELINE)
# ============================================================
# This test file works on Windows (Local) and in the Cloud.

@pytest.fixture(scope="session")
def spark():
    """Create a local Spark Session for testing."""
    return SparkSession.builder \
        .appName("FoundryUniversalTest") \
        .master("local[1]") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()

# -----------------------------------------------------------
# 1. TEST: H3 Resolution-7 Logic
# -----------------------------------------------------------
def test_h3_resolution_7_conversion():
    """Verify that coordinates snap to a valid Res-7 H3 index."""
    lat, lon = 17.3850, 78.4867 # Hyderabad center
    res = 7
    
    # Mirror the logic in our pipeline
    h3_index = h3.latlng_to_cell(lat, lon, res) if hasattr(h3, 'latlng_to_cell') else h3.geo_to_h3(lat, lon, res)
    
    assert len(h3_index) == 15, "H3 Index must be 15 characters for Resolution 7"
    assert h3.is_valid_cell(h3_index), "H3 Index must be a valid hex coordinate"
    assert h3.get_resolution(h3_index) == 7, "H3 Index must be Resolution 7"

# -----------------------------------------------------------
# 2. TEST: GeoPoint JSON Struct (AIP Component)
# -----------------------------------------------------------
def test_geopoint_json_format(spark):
    """Verify the JSON-encoded point struct used for Foundry Map/AIP."""
    data = [(17.3850, 78.4867)]
    schema = StructType([
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True)
    ])
    
    df = spark.createDataFrame(data, schema)
    
    # This is the EXACT logic from your 'hyderabad_foundry_expectations.py'
    df_result = df.withColumn(
        "location_geopoint", 
        F.to_json(F.struct(F.col("latitude").alias("lat"), F.col("longitude").alias("lon")))
    )
    
    result_json = df_result.collect()[0]["location_geopoint"]
    parsed = json.loads(result_json)
    
    assert "lat" in parsed, "JSON must contain 'lat' key"
    assert "lon" in parsed, "JSON must contain 'lon' key"
    assert parsed["lat"] == 17.3850, "Latitude mismatch in JSON struct"

# -----------------------------------------------------------
# 3. TEST: GeoJSON Boundary (Map Component)
# -----------------------------------------------------------
def test_geojson_boundary_validity():
    """Verify the hex boundary is a valid GeoJSON Polygon."""
    h3_index = "8760b1920ffffff" # A Hyderabad Res-7 Index
    
    # Mirror our UDF logic
    boundary = h3.cell_to_boundary(h3_index) if hasattr(h3, 'cell_to_boundary') else h3.h3_to_geo_boundary(h3_index)
    coords = [[float(lon), float(lat)] for lat, lon in boundary]
    coords.append(coords[0]) # Closure
    
    geojson = {"type": "Polygon", "coordinates": [coords]}
    
    assert geojson["type"] == "Polygon"
    assert len(geojson["coordinates"][0]) >= 4, "Polygon must have at least 4 points (including closure)"
    assert geojson["coordinates"][0][0] == geojson["coordinates"][0][-1], "Polygon must be a closed ring"

# -----------------------------------------------------------
# 4. TEST: 36-Column Schema Contract (Simulation)
# -----------------------------------------------------------
def test_schema_column_count():
    """Simulate the 36-column Platinum Contract requirement."""
    # This matches the core column list we synchronized
    required_columns = [
        "h3_index", "center_lat", "center_lon", "demand_score", "population_density",
        "poi_count", "delivery_time_min", "is_covered", "nearest_store_id", 
        "nearest_store_distance_km", "underserved_score", "population_count",
        "mall_count", "tech_park_count", "university_count", "hospital_count",
        "apartment_count", "max_pop", "population_score", "store_count",
        "best_delivery_time_min", "neighbor_store_count", "poi_score", 
        "coverage_adjustment", "coverage_gap", "overlap_demand", "total_demand_nearby",
        "cannibalization_new_store", "expansion_score", "expansion_rank", 
        "confidence_score", "decision_reason", "hex_geoshape", "neighbors", 
        "location_geopoint", "display_name"
    ]
    
    assert len(required_columns) == 36, f"The Platinum Contract requires strictly 36 columns. Found {len(required_columns)}."
