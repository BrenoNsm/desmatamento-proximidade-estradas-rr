"""Cached road-proximity interpretation, independent of other pages."""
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
    from backend.acquisition.road_landcover import load as load_road
    from backend.analysis.road_association import analyze
    data=load_road()
    if not data["available"]:return None
    m=data["manifest"]
    stock={};flows={}
    for r in data["annual"]:
        key=(r["year"],r["ring_id"])
        v=stock.setdefault(key,{"year":key[0],"band":key[1],"sampled_ha":0,"classes":{}})
        v["sampled_ha"]+=r["area_ha"]
        c=str(r["code"]);v["classes"][c]=v["classes"].get(c,0)+r["area_ha"]
    for r in data["transitions"]:
        for scope in ("state",r["CD_MUN"]):
            key=(scope,r["start"],r["end"],r["ring_id"])
            v=flows.setdefault(key,{"scope":scope,"start":key[1],"end":key[2],"band":key[3],"sampled_ha":0,"recognized_ha":0,"changed_ha":0,"conversion_ha":0})
            h=r["area_ha"];v["sampled_ha"]+=h
            a,b=r["from_code"],r["to_code"]
            if a in (0,10) or b in (0,10):continue
            v["recognized_ha"]+=h
            if a!=b:v["changed_ha"]+=h
            if a==1 and b in (3,4):v["conversion_ha"]+=h
    for v in flows.values():
        d=v["recognized_ha"]
        v["change_pct"]=100*v["changed_ha"]/d if d else None
        v["conversion_pct"]=100*v["conversion_ha"]/d if d else None
    for v in stock.values():
        d=v["sampled_ha"]
        v["shares_pct"]={k:100*h/d for k,h in v["classes"].items()} if d else {}
    assoc=analyze(resolution);assoc.pop("rows",None)
    names={r["CD_MUN"]:r["NM_MUN"] for r in data["zones"]}
    return {"version":VERSION,"skill_sha256":sha(SKILL),"years":m["years"],"groups":m["groups"],"method":m["method"],"municipalities":names,"stock":sorted(stock.values(),key=lambda v:(v["year"],v["band"])),"flows":sorted(flows.values(),key=lambda v:(v["scope"],v["start"],v["end"],v["band"])),"cell_association":assoc}

def read(resolution):
    try:d=context(resolution)
    except FileNotFoundError:return {"status":"pending"}
    if d is None:return {"status":"pending"}
    digest=fingerprint(d)
    p=ROOT/"data/v3/road_landcover/narratives"/(digest+".json")
    return {"status":"ready",**json.loads(p.read_text())} if p.exists() else {"status":"pending","fingerprint":digest}

def generate(resolution):
    d=context(resolution)
    if d is None:raise RuntimeError("Processe road_landcover.py primeiro")
    digest=fingerprint(d)
    folder=ROOT/"data/v3/road_landcover/narratives";folder.mkdir(parents=True,exist_ok=True)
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
        system=SKILL.read_text(encoding="utf-8")+"\n\nInterprete exclusivamente os dados fornecidos em português brasileiro, em 5 a 7 parágrafos de prosa natural, sem JSON, títulos ou listas. Compare faixas de distância, áreas absolutas e proporções, cobertura florestal, conversão floresta para pastagem/agricultura, intervalos anuais e diferenças municipais. Use os percentuais calculados e explicite seus denominadores. Estoques usam área amostrada; transformações usam pixels reconhecidos nos dois extremos, não área inicial de floresta. Diferencie o cruzamento direto por polígonos da correlação de Spearman por células. A rede OSM é contemporânea e fixa; não inferir causalidade, precedência temporal, significância ou legalidade. Não somar fluxos anuais como área única. Não inventar números ou causas. Se a associação for nula, declare indisponível."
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
        saved={"fingerprint":digest,"model":model,"text":text,"created_utc":datetime.now(timezone.utc).isoformat()}
        tmp=target.with_suffix(".tmp");tmp.write_text(json.dumps(saved,ensure_ascii=False),encoding="utf-8");tmp.replace(target)
        return saved

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--cell-km",type=int,default=5);a=p.parse_args()
    print("[OK] Análise viária em cache:",generate(a.cell_km)["fingerprint"])
