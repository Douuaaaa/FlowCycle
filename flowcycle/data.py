"""Génération synthétique reproductible et import des données officielles."""
import argparse, calendar, csv, datetime as dt, json, math, random, shutil, zipfile
from pathlib import Path
from .config import COLUMNS, WEATHER, paths
def write_csv(path, cols, rows):
    path.parent.mkdir(parents=True,exist_ok=True)
    with path.open("w",newline="",encoding="utf-8") as f:
        w=csv.DictWriter(f,fieldnames=cols); w.writeheader(); w.writerows(rows)
def demo(days=28, scale=1, seed=42):
    if days<7 or scale<1: raise ValueError("Au moins 7 jours et scale >= 1")
    raw,_=paths("demo"); (raw/"trips").mkdir(parents=True,exist_ok=True)
    rng=random.Random(seed); start=dt.datetime(2024,1,1)
    weather=[]; count=0; stations=[("S%02d"%i,"Station fictive %02d"%i,40.72+i*.002,-73.99+i*.002) for i in range(1,9)]
    with (raw/"trips"/"demo.csv").open("w",newline="",encoding="utf-8") as f:
        writer=csv.DictWriter(f,fieldnames=COLUMNS); writer.writeheader()
        first=None
        for h in range(days*24):
            hour=start+dt.timedelta(hours=h); temp=round(6+4*math.sin((hour.hour-7)*math.pi/12)+rng.uniform(-2,2),1)
            rain=round(rng.uniform(.1,4),1) if rng.random()<.18 else 0
            cloud=rng.randrange(0,101)
            weather.append(dict(datetime=hour.isoformat(sep=" "),temperature_2m=temp,precipitation=rain,cloud_cover=cloud))
            rush=45 if hour.hour in (7,8,9,17,18,19) else (17 if 6<=hour.hour<=22 else 4)
            n=max(0,round((rush+temp*1.1-rain*4+rng.gauss(0,4))*(.8 if hour.weekday()>=5 else 1)*scale))
            for _ in range(n):
                count+=1; a=rng.choices(stations,weights=[8,6,5,4,3,2,1,1])[0]; b=rng.choice(stations)
                s=hour+dt.timedelta(seconds=rng.randrange(3600))
                duration= round(rng.uniform(4,48),1) if count%211 else 160
                e=s+dt.timedelta(minutes=duration)
                row=dict(zip(COLUMNS,[f"D{count:09}",rng.choice(["classic_bike","electric_bike"]),s.isoformat(sep=" "),e.isoformat(sep=" "),a[1],a[0],b[1],b[0],a[2],a[3],b[2],b[3],rng.choices(["member","casual"],[75,25])[0]]))
                if first is None: first=row.copy()
                writer.writerow(row)
        if first:
            writer.writerow(first)
            writer.writerow({**first,"ride_id":"INVALID","ended_at":"not-a-date"})
    write_csv(raw/"weather.csv", WEATHER, weather)
    (raw/"source.json").write_text(json.dumps({"dataset":"demo","synthetic":True,"seed":seed,"days":days,"scale":scale,"generated_valid":count,"injected_duplicate":1,"injected_invalid":1},indent=2))
    print(f"Démo synthétique : {count} trajets valides + 2 cas qualité ; {raw}")
def real(months):
    import requests
    raw,_=paths("real"); (raw/"trips").mkdir(parents=True,exist_ok=True); (raw/"archives").mkdir(exist_ok=True)
    dates=[dt.datetime.strptime(month,"%Y%m") for month in sorted(set(months))]
    if any(dates[i+1].year*12+dates[i+1].month-dates[i].year*12-dates[i].month!=1 for i in range(len(dates)-1)): raise ValueError("Choisir des mois consécutifs.")
    for month in sorted(set(months)):
        url=f"https://s3.amazonaws.com/tripdata/{month}-citibike-tripdata.zip"
        archive=raw/"archives"/f"{month}.zip"
        if not archive.exists():
            with requests.get(url,stream=True,timeout=(30,180)) as r:
                r.raise_for_status()
                tmp=archive.with_suffix(".part")
                with tmp.open("wb") as f:
                    for chunk in r.iter_content(1024*1024): f.write(chunk)
                tmp.replace(archive)
        with zipfile.ZipFile(archive) as z:
            csvs=[x for x in z.infolist() if x.filename.lower().endswith(".csv") and "__MACOSX" not in x.filename]
            if not csvs: raise ValueError(f"Aucun CSV dans {archive}")
            for i,entry in enumerate(csvs):
                with z.open(entry) as src,(raw/"trips"/f"{month}_{i}.csv").open("wb") as dest: shutil.copyfileobj(src,dest)
    # Empêche de joindre par erreur des trajets hors période sélectionnée.
    keep=set(months)
    for f in (raw/"trips").glob("*.csv"):
        if f.name.split("_")[0] not in keep: f.unlink()
    first=min(dates).date(); last=max(dates).date(); last=last.replace(day=calendar.monthrange(last.year,last.month)[1])
    url="https://archive-api.open-meteo.com/v1/archive"
    params=dict(latitude=40.7128,longitude=-74.006,start_date=str(first),end_date=str(last),hourly="temperature_2m,precipitation,cloud_cover",timezone="America/New_York")
    r=requests.get(url,params=params,timeout=120); r.raise_for_status(); h=r.json()["hourly"]
    write_csv(raw/"weather.csv",WEATHER,[dict(zip(WEATHER,[t,h["temperature_2m"][i],h["precipitation"][i],h["cloud_cover"][i]])) for i,t in enumerate(h["time"])])
    (raw/"source.json").write_text(json.dumps({"dataset":"real","synthetic":False,"months":sorted(keep),"weather":r.url,"trips":"https://citibikenyc.com/system-data"},indent=2))
    print("Import officiel terminé:",raw)
if __name__=="__main__":
    p=argparse.ArgumentParser(); p.add_argument("mode",choices=["demo","real"]); p.add_argument("--days",type=int,default=28); p.add_argument("--scale",type=int,default=1); p.add_argument("--months",nargs="+",default=["202401"])
    a=p.parse_args(); demo(a.days,a.scale) if a.mode=="demo" else real(a.months)
