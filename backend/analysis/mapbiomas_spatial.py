"""MapBiomas spatial inference: fixed-grid adjacency, reproducible permutations, BH."""
import json
from functools import lru_cache
import numpy as np
import pandas as pd
from scipy.sparse import csr_matrix
from statsmodels.stats.multitest import multipletests
from backend.analysis.environment_explorer import inputs, municipalities, assigned
from backend.acquisition.landcover_v3 import sha

VERSION=1
SEED=42
def statistics(values,i,j,permutations=999,neighbor="rook",seed=SEED):
    v=np.asarray(values,dtype=float);i=np.asarray(i);j=np.asarray(j)
    lookup={(int(x),int(y)):k for k,(x,y) in enumerate(zip(i,j))}
    offsets=[(1,0),(-1,0),(0,1),(0,-1)]
    if neighbor=="queen":offsets += [(1,1),(1,-1),(-1,1),(-1,-1)]
    adjacency=[[lookup[(int(x)+dx,int(y)+dy)] for dx,dy in offsets if (int(x)+dx,int(y)+dy) in lookup] for x,y in zip(i,j)]
    active=np.array([bool(a) for a in adjacency],dtype=bool)
    idx=np.flatnonzero(active);n=len(idx);islands=int(len(v)-n)
    if n<3 or np.std(v[active])==0:
        return {"global":None,"local":[],"reason":"Variância nula ou menos de três células conectadas.","islands":islands}
    lookup2={old:new for new,old in enumerate(idx)}
    rows=[];cols=[];weights=[]
    for k,old in enumerate(idx):
        ns=adjacency[old]
        rows.extend([k]*len(ns));cols.extend(lookup2[x] for x in ns);weights.extend([1/len(ns)]*len(ns))
    w=csr_matrix((weights,(rows,cols)),shape=(n,n))
    vv=v[active];z=(vv-vv.mean())/vv.std();lag=w@z;local=z*lag;obs=float(local.mean())
    rng=np.random.default_rng(seed);expected=-1/(n-1)
    sims=np.empty(permutations)
    for k in range(permutations):
        p=rng.permutation(z);sims[k]=np.mean(p*(w@p))
    gp=(1+np.count_nonzero(np.abs(sims-expected)>=abs(obs-expected)-1e-12))/(permutations+1)
    # Conditional local null: focal z fixed, d distinct neighbors sampled from n-1 other cells.
    # Shared index draws by degree, with focal index omitted by remapping. Uniform without replacement
    # within each permutation; independent Monte Carlo draws between permutations.
    degrees=np.diff(w.indptr)
    draws={}
    for d in np.unique(degrees):
        draws[int(d)]=np.array([rng.choice(n-1,int(d),replace=False) for _ in range(permutations)])
    p=np.ones(n)
    for k in range(n):
        sample=draws[int(degrees[k])]
        others=sample+(sample>=k)
        simulated=z[k]*z[others].mean(axis=1)
        center=-z[k]**2/(n-1)
        p[k]=(1+np.count_nonzero(np.abs(simulated-center)>=abs(local[k]-center)-1e-12))/(permutations+1)
    q=multipletests(p,method="fdr_bh")[1]
    result=[]
    for k,old in enumerate(idx):
        quadrant="HH" if z[k]>0 and lag[k]>0 else "LL" if z[k]<0 and lag[k]<0 else "HL" if z[k]>0 and lag[k]<0 else "LH" if z[k]<0 and lag[k]>0 else "ZERO"
        result.append({"index":int(old),"I":float(local[k]),"p":float(p[k]),"q":float(q[k]),"z":float(z[k]),"lag":float(lag[k]),"neighbors":int(degrees[k]),"quadrant":quadrant,"cluster":quadrant if q[k]<=.05 and quadrant!="ZERO" else "NS"})
    return {"global":{"I":obs,"expected":expected,"p":float(gp),"n":n,"islands":islands,"permutations":permutations,"seed":seed},"local":result,"null_distribution":sims.tolist(),"islands":islands}

def analyze(resolution=5,mode="change",year=None,code=1,from_code=1,to_code=3,neighbor="rook",permutations=999):
    _,target,m,g=inputs(resolution)
    year=year if year is not None else m["years"][-1]
    codes={int(c) for c in m["groups"]}-{0,10}
    if mode not in ("coverage","change","conversion","transition") or neighbor not in ("rook","queen") or not 99<=permutations<=9999 or year not in m["years"] or code not in codes or from_code not in codes or to_code not in codes or (mode=="transition" and from_code==to_code):
        raise ValueError("Parâmetros de análise inválidos")
    return cached(resolution,mode,year,code,from_code,to_code,neighbor,permutations,sha(target/"coverage.parquet"),sha(target/"transitions.parquet"),m["grid_sha256"],sha(target/"manifest.json"))

@lru_cache(maxsize=4)
def cached(resolution,mode,year,code,from_code,to_code,neighbor,permutations,coverage_hash,transition_hash,grid_hash,manifest_hash):
    _,target,m,g=inputs(resolution)
    g=g[["cell_id","i","j","territory_ha","distance_km","road_density","geometry"]].sort_values("cell_id").reset_index(drop=True)
    mun=municipalities();g["municipality"]=assigned(g,mun)
    if mode=="coverage":
        a=pd.read_parquet(target/"coverage.parquet");a=a[a.year==year]
        recognized=a[~a.code.isin([0,10])]
        chosen=recognized[recognized.code==code]
        period=[year];label=m["groups"][str(code)][0]
    else:
        a=pd.read_parquet(target/"transitions.parquet")
        recognized=a[~a.from_code.isin([0,10])&~a.to_code.isin([0,10])]
        if mode=="conversion":chosen=recognized[(recognized.from_code==1)&recognized.to_code.isin([3,4])];label="Floresta → pastagem/agricultura"
        elif mode=="transition":chosen=recognized[(recognized.from_code==from_code)&(recognized.to_code==to_code)];label=m["groups"][str(from_code)][0]+" → "+m["groups"][str(to_code)][0]
        else:chosen=recognized[recognized.from_code!=recognized.to_code];label="Mudanças entre classes"
        period=m["transition"]
    sampled=a.groupby("cell_id").area_ha.sum()
    valid=recognized.groupby("cell_id").area_ha.sum()
    area=chosen.groupby("cell_id").area_ha.sum()
    g["sampled_ha"]=g.cell_id.map(sampled)
    g["recognized_ha"]=g.cell_id.map(valid).fillna(0)
    g["quality_pct"]=100*g.recognized_ha/g.sampled_ha.where(g.sampled_ha>0)
    g["area_ha"]=g.cell_id.map(area).fillna(0).where(g.recognized_ha>0)
    g["value"]=100*g.area_ha/g.recognized_ha.where(g.recognized_ha>0)
    good=g.quality_pct.ge(95)&g.recognized_ha.gt(0)&np.isfinite(g.value)
    f=g[good].reset_index(drop=True)
    r=statistics(f.value,f.i,f.j,permutations,neighbor)
    g["cluster"]="EX";g.loc[good,"cluster"]="NA"
    lookup={}
    for row in r["local"]:
        cell=f.iloc[row.pop("index")]
        row["cell_id"]=cell.cell_id
        row["municipality"]=None if pd.isna(cell.municipality) else str(cell.municipality)
        row["value"]=float(cell.value);row["area_ha"]=float(cell.area_ha)
        lookup[cell.cell_id]=row
    for key in ("I","p","q","z","lag","neighbors","quadrant"):
        g[key]=g.cell_id.map({k:v[key] for k,v in lookup.items()})
    g["cluster"]=g.cell_id.map({k:v["cluster"] for k,v in lookup.items()}).fillna(g.cluster)
    g["municipality_name"]=g.municipality.map(dict(zip(mun.CD_MUN,mun.NM_MUN)))
    counts=g.cluster.value_counts().to_dict()
    r.update({"grid":json.loads(g.to_json(drop_id=True)),"counts":{k:int(v) for k,v in counts.items()},"excluded":int((~good).sum()),"eligible":int(good.sum()),"period":period,"label":label,"neighbor":neighbor,"resolution":resolution,"permutations":permutations,"seed":SEED,"denominator":"Área reconhecida da célula; nos dois extremos para transições.","municipalities":json.loads(mun.drop(columns="geometry").to_json(orient="records")),"version":VERSION})
    return r
