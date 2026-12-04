import {useEffect,useRef,useState} from 'react';
import maplibregl,{type GeoJSONSource,type ExpressionSpecification} from 'maplibre-gl';
import type {FeatureCollection,Geometry} from 'geojson';
import {get,fmt} from './api';

type Cell={cell_id:string;municipality_name:string|null;centroid_band:string|null;distance_km:number|null;value:number|null;area_ha:number|null;denominator_ha:number|null;quality_pct:number|null;high:boolean};
type Result={grid:FeatureCollection<Geometry,Cell>;threshold:number|null;transition:number[];resolution:number};
type Props={resolution:number;mode:'coverage'|'change'|'conversion';year:number;start:number;end:number;code:number;municipality:string;selectedBand:string;title:string;periodLabel:string;onBand:(s:string)=>void};
const empty:FeatureCollection={type:'FeatureCollection',features:[]};
const bandColors=['#176d9a','#267f89','#6a7b42','#7c8290'];
const bandNames=['0-5km','5-10km','10-20km','>20km'];
const warm=['#fff4c4','#fed976','#fd9a42','#e34a33','#930026'];
const cool=['#e9f3e3','#b7d9b2','#79b98a','#398452','#104d36'];
function fit(m:maplibregl.Map,fc:FeatureCollection){
 const b=new maplibregl.LngLatBounds();
 function walk(x:unknown){if(!Array.isArray(x))return;if(typeof x[0]==='number'&&typeof x[1]==='number')b.extend([x[0],x[1]]);else x.forEach(walk)}
 fc.features.forEach(f=>{if('coordinates' in f.geometry)walk(f.geometry.coordinates)});
 if(!b.isEmpty())m.fitBounds(b,{padding:35,maxZoom:11,duration:250})
}
export default function RoadIntensityMap(props:Props){
 const {resolution,mode,year,start,end,code,municipality,selectedBand,title,periodLabel,onBand}=props;
 const host=useRef<HTMLDivElement>(null),map=useRef<maplibregl.Map|null>(null),bandCallback=useRef(onBand);
 bandCallback.current=onBand;
 const [ready,setReady]=useState(false),[result,setResult]=useState<Result|null>(null),[zones,setZones]=useState<FeatureCollection|null>(null),[roads,setRoads]=useState<FeatureCollection|null>(null),[view,setView]=useState<'intensity'|'high'|'bands'>('intensity'),[showBands,setShowBands]=useState(true),[showRoads,setShowRoads]=useState(true),[opacity,setOpacity]=useState(.82),[selected,setSelected]=useState<Cell|null>(null),[busy,setBusy]=useState(false),[error,setError]=useState(''),[mapError,setMapError]=useState('');
 const query=new URLSearchParams({resolution:String(resolution),mode,year:String(year),start:String(start),end:String(end),code:String(code),municipality}).toString();
 useEffect(()=>{const ac=new AbortController();setBusy(true);setResult(null);setSelected(null);setError('');get<Result>('/api/road-landcover/intensity?'+query,ac.signal).then(r=>{if(!ac.signal.aborted)setResult(r)}).catch(e=>{if(!ac.signal.aborted)setError(e.message)}).finally(()=>{if(!ac.signal.aborted)setBusy(false)});return()=>ac.abort()},[query]);
 useEffect(()=>{const ac=new AbortController();setZones(null);get<FeatureCollection>('/api/road-landcover/map?municipality='+encodeURIComponent(municipality),ac.signal).then(r=>{if(!ac.signal.aborted)setZones(r)}).catch(e=>{if(!ac.signal.aborted)setMapError(e.message)});return()=>ac.abort()},[municipality]);
 useEffect(()=>{const ac=new AbortController();get<FeatureCollection>('/api/roads?detail=major',ac.signal).then(r=>{if(!ac.signal.aborted)setRoads(r)}).catch(e=>{if(!ac.signal.aborted)setMapError(e.message)});return()=>ac.abort()},[]);
 useEffect(()=>{if(!host.current)return;const m=new maplibregl.Map({container:host.current,style:'https://basemaps.cartocdn.com/gl/positron-gl-style/style.json',center:[-61,2],zoom:5.5});map.current=m;m.addControl(new maplibregl.NavigationControl(),'top-right');m.addControl(new maplibregl.ScaleControl({unit:'metric'}));m.on('load',()=>{
 for(const id of ['cells','zones','roads'])m.addSource(id,{type:'geojson',data:empty});
 const band:ExpressionSpecification=['match',['get','ring_id'],'0-5km','#176d9a','5-10km','#267f89','10-20km','#6a7b42','#7c8290'];
 m.addLayer({id:'cells',source:'cells',type:'fill',paint:{'fill-color':'#dadada','fill-opacity':.82}});
 m.addLayer({id:'cell-outline',source:'cells',type:'line',filter:['==',['get','cell_id'],''],paint:{'line-color':'#172a32','line-width':2.5}});
 m.addLayer({id:'bands-fill',source:'zones',type:'fill',layout:{visibility:'none'},paint:{'fill-color':band,'fill-opacity':.40}});
 m.addLayer({id:'bands-line',source:'zones',type:'line',paint:{'line-color':band,'line-width':['interpolate',['linear'],['zoom'],5,.6,9,1.2,13,2],'line-opacity':.92}});
 m.addLayer({id:'band-selected',source:'zones',type:'line',filter:['==',['get','ring_id'],''],paint:{'line-color':'#134b75','line-width':2.8}});
 m.addLayer({id:'roads-halo',source:'roads',type:'line',paint:{'line-color':'#ffffff','line-width':2.8,'line-opacity':.85}});
 m.addLayer({id:'roads',source:'roads',type:'line',paint:{'line-color':'#29343f','line-width':1.2}});
 setReady(true)});
 m.on('click','cells',e=>{const p=e.features?.[0]?.properties;if(p)setSelected(p as Cell)});
 m.on('click','bands-fill',e=>{const p=e.features?.[0]?.properties;if(p?.ring_id)bandCallback.current(String(p.ring_id))});
 m.on('mouseenter','cells',()=>m.getCanvas().style.cursor='pointer');m.on('mouseleave','cells',()=>m.getCanvas().style.cursor='');
 m.on('error',e=>setMapError(e.error?.message||'Erro cartográfico'));
 const observer=new ResizeObserver(()=>m.resize());observer.observe(host.current);
 return()=>{observer.disconnect();m.remove();map.current=null;setReady(false)}},[]);
 useEffect(()=>{if(!ready||!map.current)return;(map.current.getSource('cells') as GeoJSONSource).setData(result?.grid||empty)},[result,ready]);
 useEffect(()=>{if(!ready||!map.current)return;const m=map.current;(m.getSource('zones') as GeoJSONSource).setData(zones||empty);if(zones?.features.length)fit(m,zones)},[zones,ready]);
 useEffect(()=>{if(!ready||!map.current)return;const m=map.current;(m.getSource('roads') as GeoJSONSource).setData(roads||empty);for(const id of ['roads','roads-halo'])m.setLayoutProperty(id,'visibility',showRoads?'visible':'none')},[roads,showRoads,ready]);
 const colors=mode==='coverage'&&code===1?cool:warm;
 const cuts=mode==='coverage'?[0,10,25,50,75]:[0,1,5,15,40];
 useEffect(()=>{if(!ready||!map.current)return;const m=map.current;
 const scale:ExpressionSpecification=['step',['coalesce',['get','value'],-1],'#b0b5ba',cuts[0],colors[0],cuts[1],colors[1],cuts[2],colors[2],cuts[3],colors[3],cuts[4],colors[4]];
 const high:ExpressionSpecification=['case',['==',['get','value'],null],'#b0b5ba',['==',['get','high'],true],'#bd2637','#ecebe4'];
 m.setPaintProperty('cells','fill-color',view==='high'?high:scale);m.setPaintProperty('cells','fill-opacity',opacity);
 m.setLayoutProperty('cells','visibility',view==='bands'?'none':'visible');
 m.setLayoutProperty('cell-outline','visibility',view==='bands'?'none':'visible');
 m.setLayoutProperty('bands-fill','visibility',view==='bands'?'visible':'none');
 for(const id of ['bands-line','band-selected'])m.setLayoutProperty(id,'visibility',showBands||view==='bands'?'visible':'none');
 m.setFilter('band-selected',['==',['get','ring_id'],selectedBand]);
 m.setFilter('cell-outline',['==',['get','cell_id'],selected?.cell_id||'']);
 },[ready,view,showBands,selectedBand,selected,mode,code,opacity]);
 const cells=result?.grid.features.map(f=>f.properties)||[],valid=cells.filter(c=>c.value!==null),high=valid.filter(c=>c.high);
 return <div className="road-intensity"><div className="road-view-switch" role="group" aria-label="Visualização cartográfica">
 {([['intensity','Intensidade territorial'],['high','Maiores valores'],['bands','Somente faixas']] as const).map(([id,label])=><button key={id} className={'button '+(view===id?'primary':'secondary')} aria-pressed={view===id} onClick={()=>{setView(id);setSelected(null)}}>{label}</button>)}
 </div><div className="explorer-layers"><label><input type="checkbox" checked={showBands} onChange={e=>setShowBands(e.target.checked)}/> Contornos das faixas reais</label><label><input type="checkbox" checked={showRoads} onChange={e=>setShowRoads(e.target.checked)}/> Estradas principais</label><label>Opacidade <input type="range" min=".3" max="1" step=".05" value={opacity} onChange={e=>setOpacity(Number(e.target.value))}/></label></div>
 <div className="road-map-frame"><div ref={host} className="map-canvas explorer-map road-intensity-canvas"/>{busy&&<div className="road-map-status" role="status">Carregando indicador…</div>}{error&&view!=='bands'&&<div className="road-map-status" role="alert">{error}</div>}</div>
 {mapError&&<p className="muted">{mapError}</p>}
 <div className="road-map-legends"><div><b>{view==='bands'?'Distância à estrada':view==='high'?'Concentração descritiva':'Intensidade · '+title+' (%)'}</b><div className="legend">{view==='bands'?bandNames.map((b,i)=><span key={b}><i style={{background:bandColors[i]}}/>{b}</span>):view==='high'?<><span><i style={{background:'#bd2637'}}/>Valor ≥ P90 positivo estadual</span><span><i style={{background:'#ecebe4'}}/>Demais valores válidos</span><span><i style={{background:'#b0b5ba'}}/>Sem qualidade suficiente</span></>:<>{cuts.map((v,i)=><span key={v}><i style={{background:colors[i]}}/>{i===4?'≥ '+v+'%':v+' a < '+cuts[i+1]+'%'}</span>)}<span><i style={{background:'#b0b5ba'}}/>Sem qualidade suficiente</span></>}</div></div>{view!=='bands'&&showBands&&<div><b>Contornos de distância real</b><div className="legend">{bandNames.map((b,i)=><span key={b}><i style={{background:'transparent',border:'2px solid '+bandColors[i]}}/>{b}</span>)}</div></div>}</div>
 {view==='high'&&<p>{result?.threshold!=null?<><b>{fmt(result.threshold,2)}%</b> é o percentil 90 dos valores positivos das células válidas de todo o estado. {high.length} células destacadas entre {valid.length} válidas neste recorte. Empates podem incluir mais de 10% das positivas.</>:'Não há limiar disponível.'} Não é teste de significância nem mapa LISA.</p>}
 {selected&&view!=='bands'&&<div className="road-cell-detail"><div><b>Célula {selected.cell_id}</b><p>{selected.municipality_name||'Município não atribuído'} · {periodLabel}</p></div><div><small>Indicador</small><strong>{selected.value==null?'—':fmt(selected.value,2)+'%'}</strong></div><div><small>Área do indicador</small><strong>{fmt(selected.area_ha,1)} ha</strong></div><div><small>Denominador</small><strong>{fmt(selected.denominator_ha,0)} ha</strong></div><div><small>Distância do centroide</small><strong>{fmt(selected.distance_km,2)} km</strong><small>{selected.centroid_band||'—'}</small></div><div><small>Qualidade</small><strong>{fmt(selected.quality_pct,2)}%</strong></div><button className="button secondary" onClick={()=>setSelected(null)}>Fechar</button></div>}
 <p className="muted">A intensidade é calculada por célula de {resolution} km, sem interpolação. Os contornos representam faixas geométricas reais; uma célula pode atravessar várias faixas. O mapa não atribui os pixels da célula a uma faixa específica. A seleção municipal da grade utiliza ponto interno de referência.</p>
 {result&&<a className="button secondary" href={'/api/road-landcover/intensity/export?'+query}>Exportar indicadores do mapa CSV</a>}
 </div>
}
