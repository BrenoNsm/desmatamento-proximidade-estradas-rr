"""Consecutive-year MapBiomas transitions over IBGE municipalities."""
import argparse
import hashlib
import json
from pathlib import Path
import geopandas as gpd
import pandas as pd
from backend.acquisition.landcover_v3 import ASSET,GROUPS,sha,grouped,reduce
from backend.acquisition.municipal_landcover import TARGET,BOUNDARY

OUT=TARGET/"dynamics"

def base():
    m=json.loads((TARGET/"manifest.json").read_text())
    if m["boundary_sha256"]!=sha(BOUNDARY) or m["asset"]!=ASSET or m["groups"]!=json.loads(json.dumps(GROUPS)):
        raise ValueError("Base municipal incompatível; atualize municipal_landcover.py")
    return m

def main():
    import ee
    p=argparse.ArgumentParser();p.add_argument("--project",required=True);p.add_argument("--batch-size",type=int,default=1);a=p.parse_args()
    if a.batch_size<1:p.error("Lote inválido")
    m=base();years=sorted(m["years"])
    if any(b-a!=1 for a,b in zip(years,years[1:])):raise ValueError("Anos não consecutivos")
    ee.Initialize(project=a.project)
    grid=gpd.read_parquet(BOUNDARY)
    grid["CD_MUN"]=grid.CD_MUN.astype(str)
    grid=grid.sort_values("CD_MUN").reset_index(drop=True)[["CD_MUN","geometry"]].rename(columns={"CD_MUN":"cell_id"}).to_crs(4326)
    asset=ee.Image(ASSET)
    config=hashlib.sha256(json.dumps([ASSET,GROUPS,30,a.batch_size],sort_keys=True).encode()).hexdigest()[:16]
    cache=TARGET/"cache"/m["boundary_sha256"]/config
    frames=[]
    for y,z in zip(years,years[1:]):
        print("[DINÂMICA]",y,z,flush=True)
        image=grouped(asset.select(f"classification_{y}")).multiply(100).add(grouped(asset.select(f"classification_{z}"))).toInt16()
        t=reduce(image,grid,a.batch_size,cache/f"transition-{y}-{z}")
        totals=t.groupby("cell_id").area_ha.sum().reindex(grid.cell_id,fill_value=0)
        for k,v in totals.items():
            expected=m["territory_ha"][k]
            if abs(v-expected)>expected*.01:raise ValueError("Área amostrada inválida: "+k)
        t["from_code"]=t.code//100;t["to_code"]=t.code%100;t["start"]=y;t["end"]=z
        frames.append(t.drop(columns="code").rename(columns={"cell_id":"municipality"}))
    if not frames:raise ValueError("São necessários dois anos")
    OUT.mkdir(parents=True,exist_ok=True)
    tmp=OUT/"transitions.tmp";pd.concat(frames,ignore_index=True).to_parquet(tmp,index=False);tmp.replace(OUT/"transitions.parquet")
    manifest={k:m[k] for k in ("asset","groups","years","boundary_sha256","scale_m")}
    manifest["method"]="Transições reais de pixels entre anos consecutivos, agregadas diretamente por município."
    tmp=OUT/"manifest.tmp";tmp.write_text(json.dumps(manifest,ensure_ascii=False),encoding="utf-8");tmp.replace(OUT/"manifest.json")
    print("[OK]",OUT,flush=True)

def load():
    m=base()
    if not (OUT/"manifest.json").exists():return {"available":False}
    d=json.loads((OUT/"manifest.json").read_text())
    if any(d[k]!=m[k] for k in ("asset","groups","years","boundary_sha256","scale_m")):raise ValueError("Transições anuais desatualizadas")
    t=pd.read_parquet(OUT/"transitions.parquet")
    return {"available":True,"manifest":d,"transitions":json.loads(t.to_json(orient="records"))}

if __name__=="__main__":main()
