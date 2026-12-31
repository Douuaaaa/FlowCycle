"""Tableau de bord Streamlit ; Spark produit les fichiers Parquet en amont."""
import json
import pandas as pd
import streamlit as st
from flowcycle.config import paths
st.set_page_config(page_title="FlowCycle | Mobilité",page_icon="🚲",layout="wide")
st.markdown("""<style>
.stApp{background:#f6f9fa} [data-testid="stMetric"]{background:white;padding:16px;border-radius:12px;border:1px solid #dce8e6} .block-container{padding-top:2rem} h1,h2,h3{color:#143b42} [data-testid="stSidebar"]{background:#e8f3f1}
</style>""",unsafe_allow_html=True)
st.title("FlowCycle")
st.caption("Analyse décisionnelle de la mobilité à vélo · Apache Spark")
ds=st.sidebar.selectbox("Source des données",["demo","real"],format_func=lambda v:"Démo synthétique" if v=="demo" else "Citi Bike officiel")
_,out=paths(ds)
if ds=="demo": st.info("Données fictives générées avec une graine fixe. Aucun indicateur de cette démo ne décrit la mobilité réelle de New York.")
if st.sidebar.button("Actualiser les résultats"): st.rerun()
if not (out/"quality.json").exists():
    st.warning("Le traitement Spark n'a pas encore produit de résultat pour cette source.")
    st.code(f"python -m flowcycle.data {'demo' if ds=='demo' else 'real --months 202401'}\npython -m flowcycle.pipeline --dataset {ds}\npython -m flowcycle.ml --dataset {ds}",language="bash")
    st.stop()
q=json.loads((out/"quality.json").read_text())
def read(name,**kwargs):
    p=out/name
    if not p.exists(): return pd.DataFrame()
    frame=pd.read_parquet(p,**kwargs)
    for name in ["hour_ts","started_at","ended_at"]:
        if name in frame and isinstance(frame[name].dtype,pd.DatetimeTZDtype):
            frame[name]=frame[name].dt.tz_convert("America/New_York").dt.tz_localize(None)
    return frame
def station_network_payload(edges, metrics, labels):
    """Visual layout only; centrality is read from Spark GraphX outputs."""
    import numpy as np
    ids=sorted(set(edges.start_station_id)|set(edges.end_station_id))
    n=len(ids); index={sid:i for i,sid in enumerate(ids)}
    rng=np.random.default_rng(42)
    angles=np.linspace(0,2*np.pi,n,endpoint=False)
    pos=np.column_stack((np.cos(angles),np.sin(angles)))+rng.normal(0,.13,(n,2))
    src=np.array([index[s] for s in edges.start_station_id],dtype=int)
    dst=np.array([index[s] for s in edges.end_station_id],dtype=int)
    weights=edges.weight.to_numpy(dtype=float)
    strength=.55+.45*np.log1p(weights)/max(1,np.log1p(weights).max())
    k=1.8/max(1,np.sqrt(n))
    for step in range(115):
        delta=pos[:,None,:]-pos[None,:,:]
        dist2=np.maximum((delta*delta).sum(axis=2),.0001)
        forces=(delta*(k*k/dist2)[:,:,None]).sum(axis=1)
        dif=pos[src]-pos[dst]
        length=np.sqrt((dif*dif).sum(axis=1))
        attractive=dif*(length*strength/k)[:,None]
        np.add.at(forces,src,-attractive)
        np.add.at(forces,dst,attractive)
        forces-=.12*pos
        norm=np.maximum(np.linalg.norm(forces,axis=1),1e-9)
        temp=.12*(1-step/115)+.008
        pos+=forces*(np.minimum(norm,temp)/norm)[:,None]
        pos-=pos.mean(axis=0)
    span=np.maximum(np.ptp(pos,axis=0),.001)
    pos=pos/max(span)*1.7
    m=metrics.set_index("station_id")
    ranks=m.pagerank.reindex(ids) if "pagerank" in m else pd.Series(float("nan"),index=ids)
    volume=(m.arrivals+m.departures).reindex(ids).fillna(0)
    sizes=ranks.fillna(0) if ranks.notna().any() else volume
    denom=max(float(sizes.max()),1e-9)
    nodes=[]
    for i,sid in enumerate(ids):
        row=m.loc[sid] if sid in m.index else pd.Series({"arrivals":0,"departures":0})
        arrivals=int(row.arrivals); departures=int(row.departures)
        nodes.append({"id":sid,"name":str(labels.get(sid,sid)),"x":float(pos[i,0]),"y":float(pos[i,1]),
                      "size":4+10*float(sizes.iloc[i]/denom)**.65,
                      "rank":None if pd.isna(ranks.iloc[i]) else float(ranks.iloc[i]),
                      "arrivals":arrivals,"departures":departures})
    return {"nodes":nodes,"edges":[{"s":int(s),"t":int(t),"w":int(w)} for s,t,w in zip(src,dst,weights)]}


def station_network_html(payload):
    # Escape HTML-sensitive characters so station names cannot end the script tag.
    safe=json.dumps(payload,ensure_ascii=True,allow_nan=False).replace("<","\\u003c").replace(">","\\u003e").replace("&","\\u0026")
    return """<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8">
<style>
*{box-sizing:border-box}body{margin:0;font:13px system-ui,sans-serif;color:#e3edf3;background:#101d2c}
#panel{position:relative;height:650px;width:100%;overflow:hidden;border-radius:12px;background:radial-gradient(ellipse at 50% 45%,#1a3248,#101d2c 78%)}
canvas{width:100%;height:100%;display:block;cursor:grab;touch-action:none}
canvas:active{cursor:grabbing}
.legend{position:absolute;top:15px;left:16px;background:#111e2ddd;border:1px solid #365166;border-radius:8px;padding:11px 13px;line-height:1.8;pointer-events:none}
.dot{display:inline-block;width:10px;height:10px;border:1px solid #fff;border-radius:50%;margin-right:6px}
#reset{position:absolute;right:14px;top:14px;border:1px solid #476176;background:#1c3145;color:white;border-radius:7px;padding:9px 12px;cursor:pointer}
#tip{display:none;position:absolute;max-width:290px;padding:10px 12px;white-space:pre-line;pointer-events:none;background:#0b1725ed;color:#f3f8fa;border:1px solid #567384;border-radius:8px;box-shadow:0 4px 10px #0004;z-index:2}
.hint{position:absolute;bottom:12px;left:15px;color:#afc4d4;pointer-events:none;font-size:12px}
</style></head><body><div id="panel"><canvas id="graph" aria-label="Réseau des stations de vélo"></canvas>
<div class="legend"><b>Flux du réseau complet</b><br><span class="dot" style="background:#39a7d6"></span>Départs ≥ arrivées<br><span class="dot" style="background:#f2aa57"></span>Arrivées > départs</div>
<button id="reset">Réinitialiser la vue</button><div id="tip"></div>
<div class="hint">Survol : détails · Clic : connexions et sens · Molette : zoom · Glisser : déplacer</div></div>
<script>
const data=__PAYLOAD__, nodes=data.nodes, edges=data.edges, panel=document.getElementById('panel'), canvas=document.getElementById('graph'), ctx=canvas.getContext('2d'), tip=document.getElementById('tip');
let W=1,H=1,zoom=1,ox=0,oy=0,selected=-1,hover=-1,drag=null;
const maxW=Math.max(1,...edges.map(e=>e.w)), fmt=n=>n.toLocaleString('fr-FR');
function point(n){const scale=Math.min(W,H)*.48*zoom;return [W/2+ox+n.x*scale,H/2+oy+n.y*scale];}
function draw(){
 ctx.clearRect(0,0,W,H);const active=selected>=0?selected:hover;
 for(const e of edges){const a=point(nodes[e.s]),b=point(nodes[e.t]),highlight=active>=0&&(e.s===active||e.t===active);
  ctx.strokeStyle=highlight?'rgba(126,211,240,.90)':active>=0?'rgba(112,153,190,.075)':'rgba(137,182,226,.26)';
  ctx.lineWidth=(highlight?1.5:.45)+1.25*Math.sqrt(e.w/maxW);
  ctx.beginPath();
  if(e.s===e.t){const r=nodes[e.s].size;ctx.arc(a[0]+r,a[1]-r,r,0,Math.PI*2);}
  else{ctx.moveTo(...a);ctx.lineTo(...b);}ctx.stroke();
  if(highlight&&e.s!==e.t){
    const dx=b[0]-a[0],dy=b[1]-a[1],d=Math.hypot(dx,dy)||1;
    const x=b[0]-dx/d*(nodes[e.t].size+2),y=b[1]-dy/d*(nodes[e.t].size+2),alpha=Math.atan2(dy,dx);
    ctx.fillStyle='#9de3f5';ctx.beginPath();ctx.moveTo(x,y);ctx.lineTo(x-8*Math.cos(alpha-.42),y-8*Math.sin(alpha-.42));ctx.lineTo(x-8*Math.cos(alpha+.42),y-8*Math.sin(alpha+.42));ctx.closePath();ctx.fill();
  }
 }
 const neighbours=new Set(active<0?[]:[active]);if(active>=0)for(const e of edges){if(e.s===active)neighbours.add(e.t);if(e.t===active)neighbours.add(e.s);}
 nodes.forEach((n,i)=>{const [x,y]=point(n);ctx.globalAlpha=active<0||neighbours.has(i)?1:.34;ctx.beginPath();ctx.arc(x,y,n.size,0,Math.PI*2);ctx.fillStyle=n.departures>=n.arrivals?'#39a7d6':'#f2aa57';ctx.fill();ctx.strokeStyle=i===active?'#ffffff':'#d0e7f7';ctx.lineWidth=i===active?2.8:1;ctx.stroke();ctx.globalAlpha=1;
 if(i===active){ctx.font='600 12px system-ui';ctx.fillStyle='#f3f8ff';ctx.textAlign='center';ctx.fillText(n.id,x,y-n.size-8);}
 });
}
function resize(){W=panel.clientWidth;H=panel.clientHeight;const d=window.devicePixelRatio||1;canvas.width=W*d;canvas.height=H*d;ctx.setTransform(d,0,0,d,0,0);draw();}
function hit(x,y){let best=-1,dist=Infinity;nodes.forEach((n,i)=>{const p=point(n),d=Math.hypot(x-p[0],y-p[1]);if(d<=n.size+4&&d<dist){best=i;dist=d;}});return best;}
function coords(e){const r=canvas.getBoundingClientRect();return [e.clientX-r.left,e.clientY-r.top];}
canvas.addEventListener('pointermove',e=>{const [x,y]=coords(e);if(drag){ox=drag.ox+x-drag.x;oy=drag.oy+y-drag.y;tip.style.display='none';draw();return;}
 const found=hit(x,y);if(found!==hover){hover=found;draw();}
 if(found>=0){const n=nodes[found];tip.textContent=n.name+'\\nDéparts : '+fmt(n.departures)+' · Arrivées : '+fmt(n.arrivals)+'\\nPageRank : '+(n.rank===null?'non calculé':n.rank.toFixed(4));tip.style.display='block';tip.style.left=Math.max(3,Math.min(x+15,W-tip.offsetWidth-5))+'px';tip.style.top=Math.max(3,Math.min(y+12,H-tip.offsetHeight-5))+'px';}else tip.style.display='none';
});
canvas.addEventListener('pointerdown',e=>{const[x,y]=coords(e);drag={x,y,ox,oy};canvas.setPointerCapture(e.pointerId);});
canvas.addEventListener('pointerup',e=>{if(!drag)return;const[x,y]=coords(e);if(Math.hypot(x-drag.x,y-drag.y)<5){const f=hit(x,y);selected=f===selected?-1:f;}drag=null;draw();});
canvas.addEventListener('pointercancel',()=>{drag=null;});
canvas.addEventListener('pointerleave',()=>{hover=-1;tip.style.display='none';draw();});
canvas.addEventListener('wheel',e=>{e.preventDefault();const[x,y]=coords(e);const z=Math.max(.35,Math.min(7,zoom*Math.exp(-e.deltaY*.001)));ox=x-W/2-(x-W/2-ox)*z/zoom;oy=y-H/2-(y-H/2-oy)*z/zoom;zoom=z;draw();},{passive:false});
function reset(){zoom=1;ox=0;oy=0;selected=-1;hover=-1;tip.style.display='none';draw();}
document.getElementById('reset').addEventListener('click',reset);canvas.addEventListener('dblclick',reset);new ResizeObserver(resize).observe(panel);resize();
</script></body></html>""".replace("__PAYLOAD__",safe)


stations=read("stations").sort_values("trips",ascending=False)
stations["label"]=stations.station_name+" ("+stations.start_station_id+")"
labels=dict(zip(stations.start_station_id,stations.label))
lo=pd.Timestamp(q["first_hour"]).date();hi=pd.Timestamp(q["last_hour"]).date()
section=st.sidebar.radio("Navigation",["Vue générale","Stations et temporalité","Profils et météo","Anomalies","Prévision","Streaming","Graphe","Qualité"],index=0)
when=st.sidebar.date_input("Période d’analyse",value=(lo,hi),min_value=lo,max_value=hi)
if not isinstance(when,(tuple,list)) or len(when)!=2: st.stop()
station=st.sidebar.selectbox("Station de départ",["Toutes"]+stations.start_station_id.tolist(),format_func=lambda x:labels.get(x,x))
st.sidebar.caption("Filtres : vues historiques, profils, stations et anomalies. Prévision, graphe et qualité portent sur le jeu complet.")
# Un repère pédagogique par page, valable pour les deux sources de données.
page_guides={
    "Vue générale": "Les indicateurs résument les trajets, leur durée et les stations actives. La courbe compare les départs par jour ; les barres identifient les stations de départ les plus fréquentées. Ces agrégats Spark aident à repérer les périodes et stations prioritaires.",
    "Stations et temporalité": "Le classement compare les stations par nombre de départs et durée moyenne. Les graphiques répartissent les trajets par heure, jour, semaine ou mois pour repérer les pics de demande. Les totaux par jour de semaine dépendent aussi du nombre de jours observés.",
    "Profils et météo": "Les graphiques comparent les abonnés et occasionnels, les types de vélos et la demande horaire selon la météo. Les moyennes calculées après jointure météo décrivent des associations, sans prouver une causalité.",
    "Anomalies": "Le percentile 99 signale les trajets particulièrement longs. Le score z absolu ≥ 3 identifie des volumes inhabituels par station et heure active. Ces signaux statistiques nécessitent une vérification : ils ne prouvent pas un incident.",
    "Prévision": "MLlib utilise une régression Random Forest pour estimer le nombre de trajets par heure. La courbe compare observations, prédictions et référence ; une MAE et une RMSE faibles et un R² élevé indiquent de meilleures estimations sur le test. Le scénario de 24 h suppose une météo constante.",
    "Streaming": "Spark Structured Streaming rejoue progressivement des trajets historiques provenant de fichiers JSON. Les courbes suivent les trajets et les alertes par micro-lot ; le tableau indique aussi leur temps de traitement. Il s’agit d’une simulation, pas d’un flux Citi Bike en direct ni de Kafka.",
    "Graphe": "GraphX modélise les stations comme des nœuds et les liaisons orientées comme des arêtes pondérées par le nombre de trajets. Dans le réseau interactif, la taille traduit PageRank (ou le volume s’il manque), la couleur la balance des flux, et l’épaisseur le poids des liaisons.",
    "Qualité": "Les contrôles PySpark comparent les lignes brutes, les trajets valides, les rejets et la météo manquante. La concordance RDD/DataFrames vérifie les agrégats comparés ; le temps de traitement est mesuré sur le poste local. Zéro rejet ne garantit pas l’absence de toute erreur."
}
st.info(page_guides[section])
if section in ["Vue générale","Stations et temporalité","Profils et météo"]:
    filters=[("date",">=",when[0]),("date","<=",when[1])]
    if station!="Toutes": filters.append(("start_station_id","==",station))
    cube=read("cube",filters=filters)
    if cube.empty: st.warning("Aucun trajet pour ces filtres."); st.stop()
    cube["hour_ts"]=pd.to_datetime(cube.hour_ts)
    cube["date"]=pd.to_datetime(cube.date)
    cube["hour"]=cube.hour_ts.dt.hour
    total=int(cube.trips.sum())
    bystation=cube.groupby("start_station_id",as_index=False).agg(trips=("trips","sum"),minutes=("total_minutes","sum"))
    bystation["duration_mean"]=bystation.minutes/bystation.trips
    bystation["station"]=bystation.start_station_id.map(labels).fillna(bystation.start_station_id)
    bystation=bystation.sort_values("trips",ascending=False)
    if section=="Vue générale":
        c=st.columns(4);c[0].metric("Trajets",f"{total:,}".replace(","," "));c[1].metric("Durée moyenne",f"{cube.total_minutes.sum()/total:.1f} min")
        known=bystation[bystation.start_station_id!="UNKNOWN"]; c[2].metric("Stations de départ actives",len(known));c[3].metric("Trajets / station active",f"{known.trips.mean():.0f}" if not known.empty else "—")
        st.subheader("Évolution des départs"); daily=cube.groupby("date").trips.sum();st.line_chart(daily,color="#16877b")
        st.subheader("Stations les plus fréquentées");st.bar_chart(bystation.head(12).set_index("station").trips,color="#16877b")
        st.caption("Une station active a au moins un départ dans la période filtrée.")
    elif section=="Stations et temporalité":
        st.subheader("Classement et durée moyenne");st.dataframe(bystation[["station","trips","duration_mean"]],hide_index=True,use_container_width=True)
        left,right=st.columns(2)
        with left:
            st.subheader("Départs par heure");st.bar_chart(cube.groupby("hour").trips.sum().reindex(range(24),fill_value=0))
        with right:
            st.subheader("Départs par jour de semaine");days=["Lun","Mar","Mer","Jeu","Ven","Sam","Dim"];g=cube.groupby(cube.date.dt.dayofweek).trips.sum().reindex(range(7),fill_value=0);g.index=days;st.bar_chart(g)
        st.subheader("Départs par semaine et par mois")
        gran=st.radio("Granularité",["Semaine","Mois"],horizontal=True)
        p=cube.date.dt.to_period("W" if gran=="Semaine" else "M").astype(str);st.line_chart(cube.groupby(p).trips.sum())
        st.subheader("Jours ouvrables / week-end");st.bar_chart(cube.groupby(cube.date.dt.dayofweek.ge(5).map({True:"Week-end",False:"Ouvrable"})).trips.sum())
    else:
        st.subheader("Profils d’usagers"); profiles=cube.groupby("member_casual").agg(trips=("trips","sum"),minutes=("total_minutes","sum")); profiles["duration_mean"]=profiles.minutes/profiles.trips
        c1,c2=st.columns(2)
        with c1: st.bar_chart(profiles.trips)
        with c2: st.dataframe(profiles[["trips","duration_mean"]],use_container_width=True)
        st.subheader("Type de vélo");st.bar_chart(cube.groupby("rideable_type").trips.sum())
        st.subheader("Météo et demande horaire")
        h=read("hourly");h.hour_ts=pd.to_datetime(h.hour_ts)
        # Inclut les heures à zéro de la période commune.
        h=h[(h.hour_ts.dt.date>=when[0])&(h.hour_ts.dt.date<=when[1])].drop(columns="trips")
        c=cube.groupby("hour_ts",as_index=False).trips.sum()
        h=h.merge(c,on="hour_ts",how="left");h.trips=h.trips.fillna(0)
        ok=h.dropna(subset=["temperature_2m","precipitation","cloud_cover"]).copy()
        st.caption(f"Couverture météo : {len(ok)} / {len(h)} heures. Moyennes descriptives, pas une relation causale.")
        if not ok.empty:
            ok["Pluie"]=ok.precipitation.gt(0).map({True:"Avec pluie",False:"Sans pluie"})
            ok["Température (°C)"]=(ok.temperature_2m//5*5).astype(int).astype(str)+" à "+(ok.temperature_2m//5*5+5).astype(int).astype(str)
            left,right=st.columns(2)
            with left: st.bar_chart(ok.groupby("Pluie").trips.mean());st.caption("Trajets moyens / heure")
            with right: st.bar_chart(ok.groupby("Température (°C)").trips.mean())
            st.scatter_chart(ok,x="cloud_cover",y="trips")
elif section=="Anomalies":
    st.subheader("Trajets atypiques");st.caption(f"Durée supérieure au percentile 99 : {q['duration_p99_min']:.1f} min. Signal descriptif et non preuve d'un incident.")
    a=read("trip_anomalies");a.started_at=pd.to_datetime(a.started_at)
    a=a[(a.started_at.dt.date>=when[0])&(a.started_at.dt.date<=when[1])]
    if station!="Toutes": a=a[a.start_station_id==station]
    st.metric("Trajets signalés",len(a));st.dataframe(a.sort_values("duration_min",ascending=False).head(500),hide_index=True,use_container_width=True)
    st.subheader("Variations inhabituelles par station")
    st.caption("Score z absolu ≥ 3 sur les heures actives, au moins 5 heures de référence. Analyse descriptive a posteriori.")
    a=read("station_anomalies");a.hour_ts=pd.to_datetime(a.hour_ts)
    a=a[(a.hour_ts.dt.date>=when[0])&(a.hour_ts.dt.date<=when[1])]
    if station!="Toutes":a=a[a.start_station_id==station]
    st.dataframe(a.sort_values("z",ascending=False).head(500),hide_index=True,use_container_width=True)
elif section=="Prévision":
    st.subheader("Demande horaire estimée par MLlib")
    if not (out/"ml_metrics.json").exists(): st.info(f"Lancer : python -m flowcycle.ml --dataset {ds}");st.stop()
    m=json.loads((out/"ml_metrics.json").read_text())
    c=st.columns(4);c[0].metric("MAE modèle",f"{m['mae']:.2f}");c[1].metric("RMSE modèle",f"{m['rmse']:.2f}");c[2].metric("MAE référence",f"{m['baseline_mae']:.2f}");c[3].metric("R²",f"{m['r2']:.3f}")
    st.caption(f"Unités MAE/RMSE : trajets/heure. {m['train_hours']} heures train, {m['test_hours']} test chronologique. Météo observée sur le test.")
    p=read("predictions");st.line_chart(p.set_index("hour_ts")[["trips","prediction","baseline"]].sort_index())
    st.subheader("Scénario des prochaines 24 heures");st.line_chart(read("forecast").set_index("hour_ts").sort_index())
    st.warning("Scénario conditionnel : dernière météo connue répétée sur 24 h, pas une prévision météorologique réelle.")
elif section=="Streaming":
    st.subheader("Rejeu historique — suivi des micro-lots")
    st.caption("Flux séparé des indicateurs historiques : ne pas additionner les deux.")
    files=sorted((out/"stream_results").glob("batch_*.json"))
    if not files: st.info(f"Terminal 1 : python -m flowcycle.stream --dataset {ds}\n\nTerminal 2 : python -m flowcycle.replay --dataset {ds}");st.stop()
    batches=[];rows=[]
    for f in files:
        b=json.loads(f.read_text());rows.extend(b["rows"]);batches.append({"batch":b["batch_id"],"trips":sum(r["trips"] for r in b["rows"]),"alerts":sum(r["alerts"] for r in b["rows"]),"seconds":b["processed_seconds"]})
    b=pd.DataFrame(batches).set_index("batch");c=st.columns(3);c[0].metric("Trajets rejoués",int(b.trips.sum()));c[1].metric("Alertes de durée",int(b.alerts.sum()));c[2].metric("Micro-lots",len(b))
    st.line_chart(b[["trips","alerts"]]);st.dataframe(b,use_container_width=True)
    if rows: st.bar_chart(pd.DataFrame(rows).groupby("start_station_id").trips.sum().sort_values(ascending=False).head(15))
elif section=="Graphe":
    st.subheader("Analyse du réseau des stations · GraphX")
    e=read("edges")
    g=read("graph_metrics")
    if e.empty:
        st.info("Aucune liaison disponible. Exécuter le pipeline Spark.")
        st.stop()
    e=e.dropna(subset=["start_station_id","end_station_id","weight"]).copy()
    e["start_station_id"]=e.start_station_id.astype(str)
    e["end_station_id"]=e.end_station_id.astype(str)
    e=e[e.weight>0].sort_values("weight",ascending=False)
    if e.empty:
        st.info("Aucune liaison avec un poids positif.")
        st.stop()
    outgoing=e.groupby("start_station_id").weight.sum().rename("departures")
    incoming=e.groupby("end_station_id").weight.sum().rename("arrivals")
    metrics=pd.concat([outgoing,incoming],axis=1).fillna(0)
    metrics.index.name="station_id"
    metrics=metrics.reset_index()
    if not g.empty:
        ranks=g[["station_id","pagerank"]].copy()
        ranks["station_id"]=ranks.station_id.astype(str)
        metrics=metrics.merge(ranks.drop_duplicates("station_id"),on="station_id",how="left")
    metrics["volume"]=metrics.arrivals+metrics.departures
    metrics=metrics.sort_values(["pagerank","volume"] if "pagerank" in metrics else ["volume"],ascending=False)
    network,details=st.tabs(["Réseau interactif","Tableau et PageRank"])
    with network:
        st.caption("Les nœuds sont les stations et les arêtes représentent les trajets orientés. Le sous-graphe est extrait du jeu complet, pas des filtres historiques.")
        a,b,c=st.columns([2,1,1])
        with a:
            focus=st.selectbox("Station à explorer",[""]+sorted(metrics.station_id.tolist()),format_func=lambda x:labels.get(x,x) if x else "Vue du réseau")
        with b:
            node_limit=st.select_slider("Stations maximum",[25,50,100,150,200,240,300],value=240)
        with c:
            edge_limit=st.select_slider("Liaisons maximum",[100,300,600,900,1200,1600],value=900)
        include_loops=st.checkbox("Inclure les trajets revenant à leur station de départ",value=False)
        candidate=e if include_loops else e[e.start_station_id!=e.end_station_id]
        if focus:
            incident=candidate[(candidate.start_station_id==focus)|(candidate.end_station_id==focus)]
            neighbours=pd.concat([incident[["start_station_id","weight"]].rename(columns={"start_station_id":"neighbour"}),incident[["end_station_id","weight"]].rename(columns={"end_station_id":"neighbour"})])
            neighbours=neighbours[neighbours.neighbour!=focus].groupby("neighbour").weight.sum().nlargest(node_limit-1)
            chosen={focus}|set(neighbours.index)
        else:
            chosen=set(metrics.head(node_limit).station_id)
        selected=candidate[candidate.start_station_id.isin(chosen)&candidate.end_station_id.isin(chosen)].head(edge_limit)
        if selected.empty:
            st.info("Aucune liaison ne correspond à ces filtres.")
        else:
            shown=set(selected.start_station_id)|set(selected.end_station_id)
            cn=st.columns(4)
            cn[0].metric("Nœuds (stations)",len(shown))
            cn[1].metric("Arêtes orientées",len(selected))
            cn[2].metric("Trajets représentés",f"{int(selected.weight.sum()):,}".replace(","," "))
            cn[3].metric("Stations avec PageRank",int(metrics.loc[metrics.station_id.isin(shown),"pagerank"].notna().sum()) if "pagerank" in metrics else 0)
            st.subheader("Graphe interactif des flux entre stations")
            st.caption("Taille des nœuds : PageRank GraphX du réseau complet (volume total si PageRank absent). Couleur : balance entre arrivées et départs. Épaisseur des arêtes : nombre de trajets. Cliquer sur un nœud pour afficher le sens de ses liaisons.")
            import streamlit.components.v1 as components
            components.html(station_network_html(station_network_payload(selected,metrics,labels)),height=650,scrolling=False)
            with st.expander("Stations affichées et métriques"):
                st.dataframe(metrics[metrics.station_id.isin(shown)],hide_index=True,use_container_width=True)
        if g.empty:
            st.info(f"Pour dimensionner les nœuds selon PageRank : ./run_graph.sh {ds}")
    with details:
        st.caption("Arêtes orientées ; poids = nombre de trajets enregistrés.")
        st.dataframe(e.head(30),hide_index=True,use_container_width=True)
        if g.empty:
            st.info(f"GraphX optionnel : ./run_graph.sh {ds}")
        else:
            st.subheader("GraphX — stations centrales (PageRank topologique)")
            st.bar_chart(g.nlargest(15,"pagerank").set_index("station_id").pagerank)
            st.dataframe(g.sort_values("pagerank",ascending=False),hide_index=True,use_container_width=True)
else:
    st.subheader("Contrôle qualité et reproductibilité")
    c=st.columns(4);c[0].metric("Lignes brutes",q["raw_rows"]);c[1].metric("Trajets valides",q["valid"]);c[2].metric("Rejets",sum(q["rejected"].values()));c[3].metric("Météo manquante",q["missing_weather_trips"])
    st.success("Agrégats RDD et DataFrames identiques." if q["rdd_equals_dataframe"] else "Désaccord")
    st.json(q)
    st.caption("Temps mesuré sur le poste exécutant le pipeline. Les résultats changent avec le matériel et le volume.")
