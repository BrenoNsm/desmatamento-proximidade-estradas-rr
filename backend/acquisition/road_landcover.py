"""MapBiomas pixel-area reductions by exclusive road-distance zones and municipality."""
import argparse
import hashlib
import json
from pathlib import Path
import geopandas as gpd
import pandas as pd
from backend.acquisition.landcover_v3 import ASSET,GROUPS,sha,grouped,reduce
from backend.acquisition.pipeline_v2 import AREA

from backend.core.paths import ROOT
ZONE=ROOT/"data/v2/zones.parquet"
ROAD=ROOT/"data/v2/roads.parquet"
OUT=ROOT/"data/v3/road_landcover"
BANDS=["0-5km","5-10km","10-20km",">20km"]

def zones():
    g=gpd.read_parquet(ZONE)
    g["CD_MUN"]=g.CD_MUN.astype(str)
    g=g[["CD_MUN","NM_MUN","ring_id","geometry"]].dissolve(by=["CD_MUN","NM_MUN","ring_id"]).reset_index()
    if not set(g.ring_id).issubset(BANDS):raise ValueError("Faixas viárias incompatíveis")
    g["territory_ha"]=g.to_crs(AREA).geometry.area/10000
    g=g[g.territory_ha>0].copy()
    g["cell_id"]=g.CD_MUN+":"+g.ring_id
    return g.sort_values("cell_id").reset_index(drop=True)

def main():
    import ee
    p=argparse.ArgumentParser();p.add_argument("--project",required=True);p.add_argument("--start",type=int,default=2020);p.add_argument("--end",type=int,default=2025);p.add_argument("--batch-size",type=int,default=1);a=p.parse_args()
    if a.start>=a.end or a.batch_size<1:p.error("Período ou lote inválido")
    ee.Initialize(project=a.project)
    g=zones();grid=g[["cell_id","geometry"]].to_crs(4326)
    years=list(range(a.start,a.end+1));asset=ee.Image(ASSET)
    if any(f"classification_{y}" not in set(asset.bandNames().getInfo()) for y in years):raise ValueError("Ano indisponível")
    zone_hash=sha(ZONE);road_hash=sha(ROAD)
    config=hashlib.sha256(json.dumps([ASSET,GROUPS,30,a.batch_size],sort_keys=True).encode()).hexdigest()[:16]
    cache=OUT/"cache"/zone_hash/config
    images={y:grouped(asset.select(f"classification_{y}")) for y in years}
    expected=g.set_index("cell_id").territory_ha
    def checked(image,key):
        t=reduce(image,grid,a.batch_size,cache/key)
        totals=t.groupby("cell_id").area_ha.sum().reindex(expected.index,fill_value=0)
        # Small slivers can have large relative rasterization errors; retain explicit coverage diagnostics.
        if abs(totals.sum()-expected.sum())>expected.sum()*.01:raise ValueError("Área estadual divergente em mais de 1%")
        return t
    annual=[];flows=[]
    for y in years:
        print("[COBERTURA POR FAIXA]",y,flush=True)
        t=checked(images[y],str(y));t["year"]=y;annual.append(t)
    for y,z in [*zip(years,years[1:]),(years[0],years[-1])]:
        if any(int(t.start.iloc[0])==y and int(t.end.iloc[0])==z for t in flows):continue
        print("[TRANSIÇÕES POR FAIXA]",y,z,flush=True)
        t=checked(images[y].multiply(100).add(images[z]).toInt16(),f"transition-{y}-{z}")
        t["start"]=y;t["end"]=z;t["from_code"]=t.code//100;t["to_code"]=t.code%100;flows.append(t.drop(columns="code"))
    lookup=g[["cell_id","CD_MUN","ring_id"]]
    OUT.mkdir(parents=True,exist_ok=True)
    for name,frames in [("coverage",annual),("transitions",flows)]:
        t=pd.concat(frames,ignore_index=True).merge(lookup,on="cell_id",validate="many_to_one")
        tmp=OUT/(name+".tmp");t.to_parquet(tmp,index=False);tmp.replace(OUT/(name+".parquet"))
    m={"asset":ASSET,"groups":GROUPS,"years":years,"bands":BANDS,"zone_sha256":zone_hash,"road_sha256":road_hash,"scale_m":30,"method":"Redução direta de pixelArea nos polígonos exclusivos de distância viária V2, recortados por município. Rede OSM contemporânea fixa."}
    tmp=OUT/"manifest.tmp";tmp.write_text(json.dumps(m,ensure_ascii=False),encoding="utf-8");tmp.replace(OUT/"manifest.json")
    print("[OK]",OUT,flush=True)

def load():
    p=OUT/"manifest.json"
    if not p.exists():return {"available":False}
    m=json.loads(p.read_text())
    if m["zone_sha256"]!=sha(ZONE) or m["road_sha256"]!=sha(ROAD) or m["asset"]!=ASSET or m["groups"]!=json.loads(json.dumps(GROUPS)):
        raise ValueError("Base de proximidade desatualizada")
    g=zones()
    return {"available":True,"manifest":m,"zones":json.loads(g.drop(columns="geometry").to_json(orient="records")),"annual":json.loads(pd.read_parquet(OUT/"coverage.parquet").to_json(orient="records")),"transitions":json.loads(pd.read_parquet(OUT/"transitions.parquet").to_json(orient="records"))}

if __name__=="__main__":main()
