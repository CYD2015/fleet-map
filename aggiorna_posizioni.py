#!/usr/bin/env python3
"""
Aggiorna le posizioni AIS della flotta Cassetta e scrive positions.json,
il file letto dalla pagina della mappa (index.html).

Su GitHub viene eseguito in automatico ogni 2 ore (vedi .github/workflows/aggiorna.yml).

Fonti supportate:
  aisstream       gratuita (https://aisstream.io). Ascolta il flusso AIS per
                  qualche minuto e registra le barche che trasmettono.
                  Richiede:  pip install websockets
  myshiptracking  a pagamento, a crediti (https://api.myshiptracking.com).
                  Restituisce subito l'ultima posizione nota di ogni barca.
                  1 credito per barca per richiesta.

Uso:
  export AIS_API_KEY="la-tua-chiave"
  python3 aggiorna_posizioni.py --source aisstream
  python3 aggiorna_posizioni.py --source myshiptracking

Le barche che in un giro non trasmettono restano sulla mappa con l'ultima
posizione nota (il file conserva lo storico dell'ultimo avvistamento).
"""
import argparse
import asyncio
import json
import os
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent


def now_iso():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def load_fleet(path):
    fleet = json.loads(Path(path).read_text(encoding="utf-8"))
    out = {}
    for b in fleet:
        mmsi = str(b["mmsi"]).strip()
        if len(mmsi) != 9 or not mmsi.isdigit():
            print(f"! MMSI non valido, ignorato: {mmsi}", file=sys.stderr)
            continue
        out[mmsi] = (b.get("nome") or "").strip()
    return out


def load_previous(path):
    p = Path(path)
    if not p.exists():
        return {}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        return {str(b["mmsi"]): b for b in data.get("boats", [])}
    except (ValueError, KeyError):
        return {}


def valid(lat, lon):
    return lat is not None and lon is not None and -90 <= lat <= 90 and -180 <= lon <= 180 \
        and not (lat == 0 and lon == 0)


# ---------------------------------------------------------------- AISStream
async def _aisstream(fleet, key, seconds):
    import websockets  # pip install websockets

    found = {}
    sub = {
        "APIKey": key,
        "BoundingBoxes": [[[-90, -180], [90, 180]]],
        "FiltersShipMMSI": list(fleet)[:200],
        "FilterMessageTypes": ["PositionReport", "StandardClassBPositionReport",
                               "ExtendedClassBPositionReport"],
    }
    loop = asyncio.get_running_loop()
    deadline = loop.time() + seconds
    async with websockets.connect("wss://stream.aisstream.io/v0/stream") as ws:
        await ws.send(json.dumps(sub))  # va inviato entro 3 secondi
        while loop.time() < deadline and len(found) < len(fleet):
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=max(1, deadline - loop.time()))
            except asyncio.TimeoutError:
                break
            msg = json.loads(raw)
            if "error" in msg:
                raise RuntimeError(f"AISStream: {msg['error']}")
            mtype = msg.get("MessageType")
            body = msg.get("Message", {}).get(mtype, {})
            meta = msg.get("MetaData", {})
            mmsi = str(meta.get("MMSI") or body.get("UserID") or "")
            if mmsi not in fleet:
                continue
            lat = body.get("Latitude", meta.get("latitude", meta.get("Latitude")))
            lon = body.get("Longitude", meta.get("longitude", meta.get("Longitude")))
            if not valid(lat, lon):
                continue
            found[mmsi] = {
                "mmsi": mmsi,
                "name": (meta.get("ShipName") or "").strip(),
                "lat": round(lat, 5), "lon": round(lon, 5),
                "sog": body.get("Sog"),
                "time_utc": now_iso(),
            }
            print(f"  ✓ {mmsi} {found[mmsi]['name']}  {lat:.4f}, {lon:.4f}")
    return found


def fetch_aisstream(fleet, key, seconds):
    if len(fleet) > 200:
        print("! AISStream accetta al massimo 200 MMSI per connessione: uso i primi 200.",
              file=sys.stderr)
    return asyncio.run(_aisstream(fleet, key, seconds))


# ----------------------------------------------------------- MyShipTracking
def fetch_myshiptracking(fleet, key):
    found = {}
    ids = list(fleet)
    for i in range(0, len(ids), 100):  # massimo 100 barche per richiesta
        chunk = ids[i:i + 100]
        url = "https://api.myshiptracking.com/api/v2/vessel/bulk?" + urllib.parse.urlencode(
            {"mmsi": ",".join(chunk)})
        req = urllib.request.Request(url, headers={"Authorization": f"Bearer {key}",
                                                   "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=60) as r:
            data = json.loads(r.read().decode("utf-8"))
        if data.get("status") != "success":
            raise RuntimeError(f"MyShipTracking: {data.get('code')} {data.get('message')}")
        rows = data.get("data") or []
        if isinstance(rows, dict):
            rows = [rows]
        for v in rows:
            mmsi = str(v.get("mmsi"))
            lat, lon = v.get("lat"), v.get("lng")
            if mmsi not in fleet or not valid(lat, lon):
                continue
            rec = v.get("received")
            found[mmsi] = {
                "mmsi": mmsi,
                "name": (v.get("vessel_name") or "").strip(),
                "lat": round(float(lat), 5), "lon": round(float(lon), 5),
                "sog": v.get("speed"),
                "time_utc": (rec.replace(" ", "T") + ("" if rec.endswith("Z") else "Z")) if rec else now_iso(),
            }
            print(f"  ✓ {mmsi} {found[mmsi]['name']}  {lat}, {lon}")
    return found


# --------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", choices=["aisstream", "myshiptracking"], default="aisstream")
    ap.add_argument("--key", default=os.environ.get("AIS_API_KEY"), help="chiave API (o variabile AIS_API_KEY)")
    ap.add_argument("--fleet", default=str(HERE / "flotta.json"))
    ap.add_argument("--out", default=str(HERE / "positions.json"))
    ap.add_argument("--listen", type=int, default=360,
                    help="AISStream: secondi di ascolto (default 360 = 6 minuti)")
    a = ap.parse_args()

    if not a.key:
        sys.exit("Manca la chiave API: usa --key oppure export AIS_API_KEY=...")

    fleet = load_fleet(a.fleet)
    previous = load_previous(a.out)
    print(f"Flotta: {len(fleet)} barche · fonte: {a.source}")

    if a.source == "aisstream":
        found = fetch_aisstream(fleet, a.key, a.listen)
    else:
        found = fetch_myshiptracking(fleet, a.key)

    boats = []
    for mmsi, nome in fleet.items():
        b = found.get(mmsi) or previous.get(mmsi)
        if not b:
            continue
        b = dict(b)
        b["name"] = nome or b.get("name") or ""   # il nome in flotta.json ha la precedenza
        boats.append(b)

    payload = {
        "generated_utc": now_iso(),
        "source": {"aisstream": "AISStream.io", "myshiptracking": "MyShipTracking"}[a.source],
        "boats": boats,
    }
    tmp = Path(a.out).with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    tmp.replace(a.out)
    print(f"Ricevute ora: {len(found)} · sulla mappa: {len(boats)} · scritto {a.out}")


if __name__ == "__main__":
    main()
