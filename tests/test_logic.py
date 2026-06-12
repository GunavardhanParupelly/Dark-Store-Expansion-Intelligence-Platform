import pytest
import json
import h3
# We import from the production pipeline to ensure our logic is what passes the tests
from the_centeral_hyd_code import _h3_to_boundary_safe, _get_neighbors_safe

def test_h3_to_boundary_geojson_valid():
    """Test that a valid H3 index produces a correct GeoJSON Polygon."""
    test_h3 = "876189259ffffff" # Valid H3 index
    result = _h3_to_boundary_safe(test_h3)
    
    assert result is not None
    data = json.loads(result)
    assert data["type"] == "Polygon"
    assert len(data["coordinates"][0]) >= 4
    # Check that first and last points are the same
    assert data["coordinates"][0][0] == data["coordinates"][0][-1]

def test_h3_to_boundary_geojson_invalid():
    """Test that an invalid H3 index returns None."""
    assert _h3_to_boundary_safe("invalid_hex") is None
    assert _h3_to_boundary_safe(None) is None

def test_get_neighbors():
    """Test that we can retrieve adjacent H3 cells."""
    test_h3 = "876189259ffffff"
    neighbors = _get_neighbors_safe(test_h3)
    
    assert isinstance(neighbors, list)
    assert len(neighbors) > 0
    for n in neighbors:
        # Check if is_valid_cell exists, else use h3_is_valid
        is_valid = h3.is_valid_cell(n) if hasattr(h3, "is_valid_cell") else h3.h3_is_valid(n)
        assert is_valid

if __name__ == "__main__":
    # This allows running the file directly with 'python test_logic.py'
    pytest.main([__file__])
