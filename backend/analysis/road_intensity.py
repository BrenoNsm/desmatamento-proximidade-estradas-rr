"""Local thematic grid for road proximity. No external acquisition or inference."""
import pandas as pd
import numpy as np
from fastapi import HTTPException
from backend.analysis.environment_explorer import inputs, municipalities, assigned

def intensity(resolution,mode,year,start,end,code,municipality):
    _,target,m,g=inputs(resolution)
    known={int(c) for c in m["groups"]}-{0,10}
    if mode not in ("coverage","change","conversion") or code not in known:
        raise HTTPException(422,"Indicador inválido")
    if mode=="coverage":
        if year not in m["years"]:raise HTTPException(422,"Ano indisponível")
        a=pd.read_parquet(target/"coverage.parquet")
        a=a[a.year==year]
        valid=a[a.code.isin(known)]
        chosen=valid[valid.code==code]
        denominator=a
    else:
        if [start,end]!=list(m["transition"]):
            raise HTTPException(422,"A grade possui transições apenas para "+ "–".join(map(str,m["transition"]))+". Os gráficos por faixa possuem também intervalos anuais.")
        a=pd.read_parquet(target/"transitions.parquet")
        valid=a[a.from_code.isin(known)&a.to_code.isin(known)]
        chosen=valid[valid.from_code!=valid.to_code] if mode=="change" else valid[(valid.from_code==1)&valid.to_code.isin([3,4])]
        denominator=valid
    g=g[["cell_id","territory_ha","distance_km","road_density","geometry"]].copy()
    mun=municipalities()
    g["municipality"]=assigned(g,mun)
    g["municipality_name"]=g.municipality.map(dict(zip(mun.CD_MUN,mun.NM_MUN)))
    sampled=a.groupby("cell_id").area_ha.sum()
    recognized=valid.groupby("cell_id").area_ha.sum()
    den=denominator.groupby("cell_id").area_ha.sum()
    amount=chosen.groupby("cell_id").area_ha.sum()
    g["sampled_ha"]=g.cell_id.map(sampled)
    g["denominator_ha"]=g.cell_id.map(den)
    g["quality_pct"]=100*g.cell_id.map(recognized).fillna(0)/g.sampled_ha.where(g.sampled_ha>0)
    good=g.quality_pct.ge(95)&g.denominator_ha.gt(0)
    g["area_ha"]=g.cell_id.map(amount).fillna(0).where(good)
    g["value"]=100*g.area_ha/g.denominator_ha.where(g.denominator_ha>0)
    # Threshold computed statewide, independent of municipal filter.
    positive=g.value[g.value.gt(0)&np.isfinite(g.value)]
    threshold=float(positive.quantile(.9)) if len(positive) else None
    g["high"]=g.value.ge(threshold)&g.value.gt(0) if threshold is not None else False
    g["centroid_band"]=pd.cut(g.distance_km,[-np.inf,5,10,20,np.inf],labels=["0-5km","5-10km","10-20km",">20km"],right=True).astype(object)
    if municipality:
        if municipality not in set(mun.CD_MUN):raise HTTPException(422,"Município inválido")
        g=g[g.municipality==municipality].copy()
    return g,threshold,m["transition"]
