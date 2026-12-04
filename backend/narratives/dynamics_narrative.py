"""Cached interpretation of historical dynamics, separate from Panorama."""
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
from backend.acquisition.annual_dynamics import load

VERSION=1
def context(resolution):
    from backend.api.api_v3 import explorer_municipal
    municipal=explorer_municipal()
    if not municipal["available"]:return None
    dynamics=load()
    if not dynamics["available"]:return None
    m=municipal["manifest"]
    # Summarize recognized flows without conflating yearly changes with unique area.
    rows=dynamics["transitions"]
    totals={}
    for r in rows:
        a,b=r["from_code"],r["to_code"]
        if a in (0,10) or b in (0,10):continue
        key=(r["start"],r["end"],r["municipality"])
        v=totals.setdefault(key,{"start":key[0],"end":key[1],"municipality":key[2],"recognized_ha":0,"changed_ha":0,"classes":{}})
        h=r["area_ha"];v["recognized_ha"]+=h
        for c in {a,b}:
            k=v["classes"].setdefault(str(c),{"gain":0,"loss":0,"persistent":0})
            if a==b:k["persistent"]+=h
            elif c==a:k["loss"]+=h
            else:k["gain"]+=h
        if a!=b:v["changed_ha"]+=h
    grid=ROOT/"data/v3"/str(resolution)/"grid.parquet"
    monitor=monitoring_context(resolution,sha(grid)) if grid.exists() else {"available":False}
    return {"version":VERSION,"skill_sha256":sha(SKILL),"years":m["years"],"groups":m["groups"],"municipalities":municipal["municipalities"],"annual":sorted(municipal["annual"],key=lambda r:(r["municipality"],r["year"],r["code"])),"flows":sorted(totals.values(),key=lambda r:(r["start"],r["municipality"])),"monitoring":monitor}

def read(resolution):
    try:d=context(resolution)
    except FileNotFoundError:return {"status":"pending"}
    if d is None:return {"status":"pending"}
    digest=fingerprint(d)
    p=ROOT/"data/v3/municipal/dynamics/narratives"/(digest+".json")
    return {"status":"ready",**json.loads(p.read_text())} if p.exists() else {"status":"pending","fingerprint":digest}

def generate(resolution):
    d=context(resolution)
    if d is None:raise RuntimeError("Processe a base municipal e as transições anuais primeiro")
    digest=fingerprint(d)
    folder=ROOT/"data/v3/municipal/dynamics/narratives";folder.mkdir(parents=True,exist_ok=True)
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
        system=SKILL.read_text(encoding="utf-8")+"\n\nInterprete exclusivamente os dados fornecidos em português brasileiro. Escreva 5 a 7 parágrafos em prosa natural, sem JSON, títulos ou listas. Compare trajetórias anuais, ganhos e perdas, persistência, intervalos de maior transformação e diferenças municipais absolutas e proporcionais. Para chuva e fogo, compare apenas meses completos equivalentes, explicite a escala estadual e não infira causalidade. Não some fluxos anuais como área única. Diferencie saldo de estoque e saldo de transições reconhecidas. Não invente valores, causas ou previsões. Não confunda pixel-dias de fogo com hectares queimados."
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
    print("[OK] Análise histórica em cache:",generate(a.cell_km)["fingerprint"])
