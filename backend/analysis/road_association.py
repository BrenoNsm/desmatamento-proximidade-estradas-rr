"""Descriptive cell-level road association, distinct from direct buffer reductions."""
import json
import numpy as np
import pandas as pd
from backend.analysis.environment_explorer import inputs,municipalities,assigned

def analyze(resolution,municipality=""):
    _,target,m,g=inputs(resolution)
    if municipality:
        g=g[assigned(g,municipalities())==municipality].copy()
    t=pd.read_parquet(target/"transitions.parquet")
    valid=t[~t.from_code.isin([0,10])&~t.to_code.isin([0,10])]
    recognized=valid.groupby("cell_id").area_ha.sum()
    sampled=t.groupby("cell_id").area_ha.sum()
    changed=valid[valid.from_code!=valid.to_code].groupby("cell_id").area_ha.sum()
    conversion=valid[(valid.from_code==1)&valid.to_code.isin([3,4])].groupby("cell_id").area_ha.sum()
    f=g[["cell_id","distance_km","road_density"]].copy()
    f["recognized_ha"]=f.cell_id.map(recognized)
    f["quality_pct"]=100*f.recognized_ha/f.cell_id.map(sampled).where(lambda x:x>0)
    f["change_pct"]=100*f.cell_id.map(changed).fillna(0)/f.recognized_ha.where(lambda x:x>0)
    f["conversion_pct"]=100*f.cell_id.map(conversion).fillna(0)/f.recognized_ha.where(lambda x:x>0)
    good=f.quality_pct.ge(95)&f.recognized_ha.gt(0)&np.isfinite(f.distance_km)&np.isfinite(f.road_density)
    v=f[good].copy()
    def rho(x,y):
        a=v[x].rank(method="average");b=v[y].rank(method="average")
        if len(a)<3 or a.nunique()<2 or b.nunique()<2:return None
        return float(a.corr(b))
    return {"period":m["transition"],"included":len(v),"excluded":len(f)-len(v),"resolution":resolution,
            "association":{x:{y:rho(x,y) for y in ("change_pct","conversion_pct")} for x in ("distance_km","road_density")},
            "rows":json.loads(v.to_json(orient="records"))}
