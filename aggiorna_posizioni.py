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
DIAG = {}   # informazioni di controllo scritte in positions.json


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
URL_AIS = "wss://stream.aisstream.io/v0/stream"


async def _stream_check(key, seconds=15):
    """Prova di funzionamento: ascolta tutte le navi nella Manica per pochi
    secondi. Se arrivano messaggi, la chiave e il flusso funzionano."""
    import websockets
    sub = {"APIKey": key, "BoundingBoxes": [[[49.5, -2.5], [51.5, 2.0]]],
           "FilterMessageTypes": ["PositionReport"]}
    n = 0
    loop = asyncio.get_running_loop()
    deadline = loop.time() + seconds
    async with websockets.connect(URL_AIS, open_timeout=20) as ws:
        await ws.send(json.dumps(sub))
        while loop.time() < deadline:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=max(0.5, deadline - loop.time()))
            except asyncio.TimeoutError:
                break
            msg = json.loads(raw)
            if "error" in msg:
                raise RuntimeError(f"AISStream: {msg['error']}")
            n += 1
    return n


async def _listen(fleet, key, deadline, found):
    """Una connessione: riempie `found` finché arriva la scadenza o cade il collegamento."""
    import websockets
    sub = {
        "APIKey": key,
        "BoundingBoxes": [[[-90, -180], [90, 180]]],
        "FiltersShipMMSI": list(fleet)[:200],
        "FilterMessageTypes": ["PositionReport", "StandardClassBPositionReport",
                               "ExtendedClassBPositionReport"],
    }
    loop = asyncio.get_running_loop()
    async with websockets.connect(URL_AIS, open_timeout=20) as ws:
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
            DIAG["fleet_messages"] = DIAG.get("fleet_messages", 0) + 1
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


async def _aisstream(fleet, key, seconds, found):
    errors = []
    try:
        DIAG["stream_test_messages_15s"] = await _stream_check(key)
        print(f"Prova flusso AIS (Manica, 15 s): {DIAG['stream_test_messages_15s']} messaggi")
    except Exception as e:  # la prova non deve bloccare la raccolta
        errors.append(f"prova Manica: {type(e).__name__}: {e}")
        print("! " + errors[-1])
        if "AISStream:" in str(e):   # chiave non valida o simili: inutile continuare
            DIAG["errors"] = errors
            return
    DIAG["fleet_messages"] = 0
    loop = asyncio.get_running_loop()
    deadline = loop.time() + seconds
    attempts = 0
    while loop.time() < deadline - 5 and len(found) < len(fleet) and attempts < 6:
        attempts += 1
        try:
            await _listen(fleet, key, deadline, found)
        except Exception as e:  # collegamento caduto: annoto e riprovo
            errors.append(f"tentativo {attempts}: {type(e).__name__}: {e}")
            print("! " + errors[-1])
            if "AISStream:" in str(e):
                break
            await asyncio.sleep(5)
    DIAG["connection_attempts"] = attempts
    if errors:
        DIAG["errors"] = errors[-6:]


def fetch_aisstream(fleet, key, seconds):
    if len(fleet) > 200:
        print("! AISStream accetta al massimo 200 MMSI per connessione: uso i primi 200.",
              file=sys.stderr)
    found = {}
    asyncio.run(_aisstream(fleet, key, seconds, found))
    return found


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

    fleet = load_fleet(a.fleet)
    previous = load_previous(a.out)
    print(f"Flotta: {len(fleet)} barche · fonte: {a.source}")

    # Qualunque problema viene annotato in positions.json invece di fermare tutto:
    # la mappa resta pubblicata con le ultime posizioni note.
    found = {}
    if not a.key:
        DIAG["errors"] = ["Manca la chiave API (secret AIS_API_KEY vuoto o assente)"]
        print("! " + DIAG["errors"][0])
    else:
        try:
            if a.source == "aisstream":
                found = fetch_aisstream(fleet, a.key, a.listen)
            else:
                found = fetch_myshiptracking(fleet, a.key)
        except Exception as e:
            DIAG.setdefault("errors", []).append(f"{type(e).__name__}: {e}")
            print("! " + DIAG["errors"][-1])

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
        "diagnostics": {**DIAG, "fleet_size": len(fleet), "received_this_run": len(found),
                        "listen_seconds": a.listen if a.source == "aisstream" else None},
    }
    tmp = Path(a.out).with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    tmp.replace(a.out)
    print(f"Ricevute ora: {len(found)} · sulla mappa: {len(boats)} · scritto {a.out}")


if __name__ == "__main__":
    main()
