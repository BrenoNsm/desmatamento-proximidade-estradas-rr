import geopandas as gpd
import pytest
from shapely.geometry import box
from backend.acquisition.pipeline_v2 import AREA
from backend.acquisition.environment_inpe_v3 import reconstruct,resolve

def test_reconstruct_overlaps_and_prior_years():
    grid=gpd.GeoDataFrame({"cell_id":["a"]},geometry=[box(0,0,1000,1000)],crs=AREA)
    domain=grid[["geometry"]]
    masks=gpd.GeoDataFrame(geometry=[box(0,0,200,1000),box(100,0,300,1000)],crs=AREA)
    increments=gpd.GeoDataFrame({"year":[2008,2009]},geometry=[box(300,0,400,1000),box(350,0,450,1000)],crs=AREA)
    r=reconstruct(grid,domain,masks,increments,[2008,2009,2010])
    assert r.forest_ha.tolist()==pytest.approx([70,60,55])

def test_catalogue_requires_all_roles():
    with pytest.raises(ValueError):
        resolve({"x:yearly_deforestation_biome":"annual"}, {})


def test_resolve_actual_inpe_catalogue():
    names={"baseline":"accumulated_deforestation_2007_biome","nonforest":"no_forest_biome","water":"hydrography_biome","biome":"amazon_biome_border"}
    catalogue={"prodes-amazon-nb:"+name:"" for name in names.values()}
    assert resolve(catalogue,{})=={role:"prodes-amazon-nb:"+name for role,name in names.items()}
