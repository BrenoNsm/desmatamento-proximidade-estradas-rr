# GeoForest Lab

Laboratório geoespacial de pesquisa sobre cobertura, transformação ambiental e infraestrutura viária em Roraima. A interface atual usa React/TypeScript e FastAPI; fontes MapBiomas, OSM, IBGE e PRODES. Projeto experimental, sem inferência causal.

## Instalação e execução

Na raiz do repositório (Debian, Python 3.13 utilizado no ambiente de desenvolvimento):

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
cd frontend
npm install
npm run build
cd ..
python -m uvicorn backend.api.api_v3:app --host 127.0.0.1 --port 8000
```

Abra http://127.0.0.1:8000. Dados locais já processados não precisam ser baixados novamente em uma atualização de código. Não execute os comandos de aquisição abaixo se as bases existentes já atendem ao período desejado.

## Estrutura

- `backend/api/`: FastAPI e endpoints.
- `backend/acquisition/`: aquisição, processamento geográfico e produtos persistentes.
- `backend/analysis/`: exploração, associação, Moran e modelos.
- `backend/narratives/`: interpretação assistida por IA e cache.
- `backend/core/paths.py`: raiz estável do projeto.
- `frontend/`: interface.
- `config/`: configurações de aquisição.
- `data/`: bases, manifestos e caches locais, não versionados.
- `docs/`: guias técnicos; `docs/archive/` contém READMEs históricos, com comandos antigos.
- `legacy/`: Streamlit, scripts V1, HTML antigo e dependências históricas; não usados pela interface React normal. O HTML é fallback da API quando não há build.
- `skills/`: instruções de geração de texto.
- `tests/`: testes automatizados.

## Dados e atualização seletiva

Execute sempre na raiz, com o ambiente virtual ativo. Preserve `data/` e `research_v2.json` local, caso exista. A configuração padrão versionada é `config/research_v2.auto.json`; a configuração local antiga pode ser informada explicitamente.

```bash
python -m backend.acquisition.pipeline_v2 --config config/research_v2.auto.json
python -m backend.acquisition.research_grid --cell-km 5
python -u -m backend.acquisition.landcover_v3 --project SEU_PROJETO_EE --cell-km 5 --start 2020 --end 2025 --batch-size 50
python -u -m backend.acquisition.municipal_landcover --project SEU_PROJETO_EE --start 2020 --end 2025 --batch-size 1
python -u -m backend.acquisition.annual_dynamics --project SEU_PROJETO_EE --batch-size 1
python -u -m backend.acquisition.road_landcover --project SEU_PROJETO_EE --start 2020 --end 2025 --batch-size 1
python -u -m backend.acquisition.recent_monitoring --project SEU_PROJETO_EE --cell-km 5 --start 2020-01-01
```

Os comandos acima são aquisição inicial ou atualização deliberada, não passos de inicialização do servidor. Use autenticação Earth Engine e um projeto autorizado. Os produtos históricos PRODES e proxies ambientais continuam disponíveis no backend, mas não são a fonte principal das cinco guias atuais.

## Narrativas opcionais

A chave NVIDIA deve existir apenas no ambiente, nunca no Git. As narrativas são geradas manualmente e armazenadas em cache; a interface não faz solicitações ao modelo.

```bash
read -rsp "Chave NVIDIA: " NVIDIA_API_KEY
export NVIDIA_API_KEY
echo
python -u -m backend.narratives.environment_narrative --cell-km 5
python -u -m backend.narratives.dynamics_narrative --cell-km 5
python -u -m backend.narratives.road_narrative --cell-km 5
python -u -m backend.narratives.spatial_narrative --cell-km 5
```

## Verificação

```bash
python -m compileall -q backend tests
python -m pytest -q
cd frontend && npm run build
```

As cinco guias atuais são Panorama ambiental, Exploração ambiental, Dinâmica ambiental, Proximidade das estradas e Padrões espaciais. Modelagem e metodologia serão desenvolvidas posteriormente. Resultados espaciais e narrativas requerem validação científica independente antes da publicação.
