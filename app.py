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
def station_graph_dot(edges, central_ids):
    """Sous-graphe orienté : seules les liaisons sélectionnées sont affichées."""
    def quote(value):
        return json.dumps(str(value),ensure_ascii=False)
    stations_ids=set(edges.start_station_id) | set(edges.end_station_id)
    max_weight=max(1,float(edges.weight.max()))
    lines=['digraph flowcycle {',
           'graph [rankdir=LR, bgcolor="white", pad="0.3", nodesep="0.45", ranksep="0.65"];',
           'node [shape=circle, style=filled, fontname="Arial", fontsize=12, color="#16877b", fillcolor="#e3f4f0"];',
           'edge [color="#64748b", fontcolor="#334155", fontname="Arial", fontsize=11, arrowsize=0.75];']
    for sid in sorted(stations_ids):
        style='fillcolor="#16877b", fontcolor="white"' if sid in central_ids else 'fillcolor="#e3f4f0", fontcolor="#143b42"'
        lines.append(f'{quote(sid)} [label={quote(sid)}, {style}];')
    for row in edges.itertuples(index=False):
        weight=int(row.weight)
        width=1+3*weight/max_weight
        lines.append(f'{quote(row.start_station_id)} -> {quote(row.end_station_id)} [label={quote(weight)}, penwidth={width:.2f}];')
    return "\n".join(lines+['}'])

stations=read("stations").sort_values("trips",ascending=False)
stations["label"]=stations.station_name+" ("+stations.start_station_id+")"
labels=dict(zip(stations.start_station_id,stations.label))
lo=pd.Timestamp(q["first_hour"]).date();hi=pd.Timestamp(q["last_hour"]).date()
section=st.sidebar.radio("Navigation",["Vue générale","Stations et temporalité","Profils et météo","Anomalies","Prévision","Streaming","Graphe","Qualité"],index=0)
when=st.sidebar.date_input("Période d’analyse",value=(lo,hi),min_value=lo,max_value=hi)
if not isinstance(when,(tuple,list)) or len(when)!=2: st.stop()
station=st.sidebar.selectbox("Station de départ",["Toutes"]+stations.start_station_id.tolist(),format_func=lambda x:labels.get(x,x))
st.sidebar.caption("Filtres : vues historiques, profils, stations et anomalies. Prévision, graphe et qualité portent sur le jeu complet.")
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
    st.subheader("Relations entre stations")
    e=read("edges")
    g=read("graph_metrics")
    if e.empty:
        st.info("Aucune liaison disponible. Exécuter le pipeline Spark.")
        st.stop()
    e=e.dropna(subset=["start_station_id","end_station_id","weight"]).copy()
    e["start_station_id"]=e.start_station_id.astype(str)
    e["end_station_id"]=e.end_station_id.astype(str)
    e=e[e.weight>0].sort_values("weight",ascending=False)
    network,details=st.tabs(["Réseau graphique","Tableau et PageRank"])
    with network:
        st.subheader("Réseau orienté des stations")
        st.caption("Sous-graphe des liaisons les plus fréquentées du jeu complet. Les flèches indiquent le sens du trajet et leur épaisseur représente le volume. Le graphe n'est pas une carte géographique.")
        ids=sorted(set(e.start_station_id)|set(e.end_station_id))
        left,right=st.columns([2,1])
        with left:
            focus=st.selectbox("Station à explorer",[""]+ids,format_func=lambda x:labels.get(x,x) if x else "Toutes les stations")
        with right:
            limit=st.slider("Nombre maximal de liaisons",5,30,12)
        include_loops=st.checkbox("Inclure les départs et retours à la même station",value=False)
        selected=e if include_loops else e[e.start_station_id!=e.end_station_id]
        if focus:
            selected=selected[(selected.start_station_id==focus)|(selected.end_station_id==focus)]
        selected=selected.head(limit)
        if selected.empty:
            st.info("Aucune liaison ne correspond à ces filtres.")
        else:
            central_ids=set() if g.empty else set(g.nlargest(15,"pagerank").station_id.astype(str))
            shown_ids=set(selected.start_station_id)|set(selected.end_station_id)
            c=st.columns(3)
            c[0].metric("Stations affichées",len(shown_ids))
            c[1].metric("Liaisons affichées",len(selected))
            c[2].metric("Trajets représentés",f"{int(selected.weight.sum()):,}".replace(","," "))
            if central_ids:
                st.caption("Nœuds en vert foncé : stations parmi les 15 premiers scores PageRank calculés par GraphX sur le réseau complet.")
            try:
                import graphviz
                st.graphviz_chart(station_graph_dot(selected,central_ids),use_container_width=True)
            except ImportError:
                st.warning("Installer Graphviz dans cet environnement : python -m pip install graphviz")
            name_rows=[{"Station":sid,"Nom":labels.get(sid,sid)} for sid in sorted(shown_ids)]
            with st.expander("Identifiants des stations affichées"):
                st.dataframe(pd.DataFrame(name_rows),hide_index=True,use_container_width=True)
        if g.empty:
            st.info(f"Pour calculer la centralité GraphX : ./run_graph.sh {ds}")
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
