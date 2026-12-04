"""Cached spatial interpretation, independent of other pages."""
import argparse
import fcntl
import json
import os
import time
from datetime import datetime,timezone
from pathlib import Path
from urllib.request import Request,urlopen
from urllib.error import HTTPError,URLError
from backend.narratives.environment_narrative import ROOT,MODEL,ENDPOINT,SKILL,fingerprint,monitoring_context
from backend.acquisition.landcover_v3 import sha

VERSION=1
def context(resolution):
    from backend.analysis.mapbiomas_spatial import analyze
    r=analyze(resolution=resolution,mode="change",neighbor="rook",permutations=999)
    mun=[]
    for m in r["municipalities"]:
        rows=[v for v in r["local"] if v["municipality"]==m["CD_MUN"]]
        mun.append({"name":m["NM_MUN"],"tested":len(rows),"counts":{k:sum(v["cluster"]==k for v in rows) for k in ("HH","LL","HL","LH","NS")}})
    return {"version":VERSION,"skill_sha256":sha(SKILL),"algorithm_version":r["version"],"resolution":resolution,"label":r["label"],"period":r["period"],"neighbor":r["neighbor"],"global":r["global"],"counts":r["counts"],"excluded":r["excluded"],"eligible":r["eligible"],"islands":r["islands"],"reason":r.get("reason"),"municipalities":mun,"denominator":r["denominator"]}

def read(resolution):
    try:d=context(resolution)
    except FileNotFoundError:return {"status":"pending"}
    if d is None:return {"status":"pending"}
    digest=fingerprint(d)
    p=ROOT/"data/v3/spatial/narratives"/(digest+".json")
    return {"status":"ready",**json.loads(p.read_text())} if p.exists() else {"status":"pending","fingerprint":digest}

def generate(resolution):
    d=context(resolution)
    if d is None:raise RuntimeError("Processe MapBiomas primeiro")
    digest=fingerprint(d)
    folder=ROOT/"data/v3/spatial/narratives";folder.mkdir(parents=True,exist_ok=True)
    target=folder/(digest+".json")
    with (ROOT/"data/nvidia-rate.lock").open("a+") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        if target.exists():return json.loads(target.read_text())
        key=os.getenv("NVIDIA_API_KEY")
        if not key:raise RuntimeError("Defina NVIDIA_API_KEY")
        lock.seek(0);raw=lock.read().strip()
        time.sleep(max(0,3-(time.time()-(float(raw) if raw else 0))))
        lock.seek(0);lock.truncate();lock.write(str(time.time()));lock.flush();os.fsync(lock.fileno())
        model=os.getenv("NVIDIA_MODEL",MODEL)
        system=SKILL.read_text(encoding="utf-8")+"\n\nEscreva 4 a 6 parágrafos de prosa científica em português brasileiro, sem títulos, listas ou JSON. Use apenas as estatísticas fornecidas. Interprete Moran global comparando I ao esperado e pseudo-p bilateral, depois categorias locais após BH, células excluídas e ilhas, e distribuição municipal por ponto de referência. Não confunda valores altos relativos à média estadual com risco absoluto. Não atribua causalidade, não invente localização, números ou significância, não trate ausência de significância como ausência de mudança. Explique que a inferência depende da vizinhança, resolução, permutações e pressupostos de FDR. Se global for nulo, explique a indisponibilidade."
        body={"model":model,"messages":[{"role":"system","content":system},{"role":"user","content":json.dumps(d,ensure_ascii=False)}],"temperature":.2,"max_tokens":4096,"stream":False}
        if model==MODEL:body["chat_template_kwargs"]={"enable_thinking":False}
        req=Request(ENDPOINT,data=json.dumps(body).encode(),headers={"Authorization":"Bearer "+key,"Content-Type":"application/json"})
        try:
            with urlopen(req,timeout=180) as response:result=json.load(response)
        except HTTPError as e:raise RuntimeError(f"NVIDIA HTTP {e.code}; sem repetição automática") from None
        except (URLError,TimeoutError):raise RuntimeError("Falha de conexão NVIDIA; sem repetição automática") from None
        choice=result["choices"][0];text=choice["message"].get("content")
        if not isinstance(text,str) or not text.strip() or choice.get("finish_reason")=="length":raise RuntimeError("Resposta vazia ou truncada")
        text=text.strip()
        if text.startswith(("{","[","```")):
            (folder/(digest+".invalid.json")).write_text(json.dumps({"response":text},ensure_ascii=False),encoding="utf-8")
            raise RuntimeError("Resposta fora do formato de prosa; diagnóstico local salvo")
        saved={"fingerprint":digest,"model":model,"label":d["label"],"period":d["period"],"text":text,"created_utc":datetime.now(timezone.utc).isoformat()}
        tmp=target.with_suffix(".tmp");tmp.write_text(json.dumps(saved,ensure_ascii=False),encoding="utf-8");tmp.replace(target)
        return saved

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--cell-km",type=int,default=5);a=p.parse_args()
    print("[OK] Análise espacial em cache:",generate(a.cell_km)["fingerprint"])
