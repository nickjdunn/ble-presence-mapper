# /opt/ble-presence-mapper/main.py
import json
import math
import sqlite3
import asyncio
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field, field_validator
import paho.mqtt.client as mqtt
import websockets

app = FastAPI(title="BLE Presence Tracking Mapper Engine")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

DB_PATH = "presence_fingerprints.db"
MQTT_BROKER = "10.17.17.10"
MQTT_USER = "presence-mapper"
MQTT_PASSWORD = "CatTracker2026!"
TARGET_BEACON_ID = "fsc_bp108b_cat"

HA_WS_URL = "ws://10.17.17.10:8123/api/websocket"
HA_TOKEN = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJlZWM2NDVhNTU4Mjc0ZTk3ODc5ZTc2NGFmOWViNDQ1NyIsImlhdCI6MTc4MDA3Mzg3NiwiZXhwIjoyMDk1NDMzODc2fQ.TvHwl_R02VPFYYE9DRymbSTWntolFXkT5gFVGQaCa5c"

# iBeacon UUID/Major/Minor -> Home Assistant device_tracker entity
BEACON_DEVICE_MAP: Dict[str, str] = {
    "fda50693-a4e2-4fb1-afcf-c6c0cc203b10-1-100": "device_tracker.nick",
    "fda50693-a4e2-4fb1-afcf-c6c0cc203b10-1-101": "device_tracker.friend",
}

OUTLIER_SIGMA = 1.5
DEFAULT_TOLERANCE = 1.0

live_mqtt_cache: Dict[str, int] = {}
ha_areas_list: List[Dict[str, str]] = []
# Per-device room presence (supports overlapping multi-user states)
device_room_presence: Dict[str, str] = {}
# Runtime intrusion handling from last predict/test call per device
intrusion_state: Dict[str, List[Dict[str, Any]]] = {}


def _beacon_key(uuid: str, major: int, minor: int) -> str:
    return f"{uuid.lower().strip()}-{major}-{minor}"


def resolve_device_tracker(uuid: str, major: int, minor: int) -> Optional[str]:
    return BEACON_DEVICE_MAP.get(_beacon_key(uuid, major, minor))


def init_db():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS property_layout (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            feature_type TEXT,
            name TEXT,
            geometry TEXT
        )
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS proxy_nodes (
            id TEXT PRIMARY KEY,
            x REAL,
            y REAL,
            environment TEXT
        )
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS fingerprint_sweeps (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
            room_name TEXT,
            real_x REAL,
            real_y REAL,
            proxy_rssi_json TEXT
        )
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS indoor_fingerprints (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL,
            session_name TEXT NOT NULL,
            room_id TEXT NOT NULL,
            proxy_name TEXT NOT NULL,
            rssi INTEGER NOT NULL,
            timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS merged_room_profiles (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            room_id TEXT NOT NULL UNIQUE,
            mean_rssi_json TEXT NOT NULL,
            std_dev_json TEXT NOT NULL,
            whitelisted_proxies TEXT NOT NULL,
            tolerance_coeff REAL DEFAULT 1.0,
            updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS beacon_device_mappings (
            beacon_key TEXT PRIMARY KEY,
            device_tracker_entity TEXT NOT NULL
        )
        """
    )
    for key, entity in BEACON_DEVICE_MAP.items():
        cursor.execute(
            "INSERT OR IGNORE INTO beacon_device_mappings (beacon_key, device_tracker_entity) VALUES (?, ?)",
            (key, entity),
        )
    conn.commit()
    conn.close()


init_db()


async def fetch_ha_areas():
    global ha_areas_list
    try:
        async with websockets.connect(HA_WS_URL) as ws:
            await ws.recv()
            await ws.send(json.dumps({"type": "auth", "access_token": HA_TOKEN}))
            auth_res = json.loads(await ws.recv())
            if auth_res.get("type") != "auth_ok":
                print("HA WebSocket Authentication Failed! Check your token.")
                return
            await ws.send(json.dumps({"id": 1, "type": "config/area_registry/list"}))
            response = json.loads(await ws.recv())
            if response.get("success"):
                ha_areas_list = [
                    {"id": area["area_id"], "name": area["name"]} for area in response["result"]
                ]
                print(f"Successfully synced {len(ha_areas_list)} rooms/areas from Home Assistant!")
            else:
                print("Failed to pull area list from Home Assistant registry.")
    except Exception as e:
        print(f"Error communicating with HA WebSocket: {e}")


async def ha_call_service(domain: str, service: str, target: Dict[str, Any], data: Dict[str, Any]):
    try:
        async with websockets.connect(HA_WS_URL) as ws:
            await ws.recv()
            await ws.send(json.dumps({"type": "auth", "access_token": HA_TOKEN}))
            auth_res = json.loads(await ws.recv())
            if auth_res.get("type") != "auth_ok":
                return False
            msg_id = int(datetime.now(timezone.utc).timestamp())
            await ws.send(
                json.dumps(
                    {
                        "id": msg_id,
                        "type": "call_service",
                        "domain": domain,
                        "service": service,
                        "target": target,
                        "service_data": data,
                    }
                )
            )
            result = json.loads(await ws.recv())
            return result.get("success", False)
    except Exception as e:
        print(f"HA service call failed: {e}")
        return False


async def update_device_tracker_room(entity_id: str, room_id: str, room_display: str):
    """Set device_tracker state to room without clobbering other devices."""
    device_room_presence[entity_id] = room_id
    await ha_call_service(
        "homeassistant",
        "set_state",
        {"entity_id": entity_id},
        {
            "state": room_display,
            "attributes": {
                "room_id": room_id,
                "source": "ble_presence_mapper",
                "friendly_name": entity_id.split(".")[-1].title(),
            },
        },
    )


def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("Successfully connected to Home Assistant Mosquitto Broker!")
        client.subscribe("espresense/rooms/+/+")
    else:
        print(f"MQTT Connection failed with return code {rc}")


def on_message(client, userdata, msg):
    try:
        parts = msg.topic.split("/")
        if len(parts) >= 4:
            proxy_name, device_id = parts[2], parts[3]
            payload = json.loads(msg.payload.decode("utf-8"))
            rssi = int(payload.get("rssi", -100))
            live_mqtt_cache[proxy_name] = rssi
    except Exception:
        pass


async def mqtt_loop():
    client = mqtt.Client()
    client.username_pw_set(MQTT_USER, MQTT_PASSWORD)
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect_async(MQTT_BROKER, 1883, 60)
    client.loop_start()
    while True:
        await asyncio.sleep(1)


@app.on_event("startup")
async def startup_event():
    asyncio.create_task(mqtt_loop())
    asyncio.create_task(fetch_ha_areas())


# --- Pydantic models ---


class PropertyFeature(BaseModel):
    feature_type: str = Field(..., min_length=1)
    name: str = Field(..., min_length=1)
    geometry: List[Dict[str, float]]

    @field_validator("geometry")
    @classmethod
    def geometry_not_empty(cls, v: List[Dict[str, float]]) -> List[Dict[str, float]]:
        if not v:
            raise ValueError("geometry must contain at least one point")
        return v


class SessionCreate(BaseModel):
    room_id: str = Field(..., min_length=1)
    session_name: Optional[str] = None


class SessionRename(BaseModel):
    session_name: str = Field(..., min_length=1, max_length=128)


class OutlierAction(BaseModel):
    fingerprint_id: int
    action: Literal["keep", "discard"]


class MergeRequest(BaseModel):
    room_id: str = Field(..., min_length=1)
    session_ids: List[str] = Field(..., min_length=1)
    finalize: bool = False
    outlier_actions: List[OutlierAction] = Field(default_factory=list)
    tolerance_coeff: float = Field(default=DEFAULT_TOLERANCE, ge=0.1, le=5.0)


class BeaconIdentity(BaseModel):
    uuid: str = Field(..., min_length=8)
    major: int = Field(..., ge=0, le=65535)
    minor: int = Field(..., ge=0, le=65535)


class PredictTestRequest(BaseModel):
    rssi_frame: Dict[str, int]
    beacon: BeaconIdentity
    ignored_proxies: List[str] = Field(default_factory=list)
    penalized_proxies: List[str] = Field(default_factory=list)
    tolerance_coeff: float = Field(default=DEFAULT_TOLERANCE, ge=0.1, le=5.0)
    adopt_proxy: Optional[str] = None
    adopt_room_id: Optional[str] = None

    @field_validator("rssi_frame")
    @classmethod
    def rssi_frame_not_empty(cls, v: Dict[str, int]) -> Dict[str, int]:
        if not v:
            raise ValueError("rssi_frame must contain at least one proxy reading")
        return v


class AdoptProxyRequest(BaseModel):
    room_id: str = Field(..., min_length=1)
    proxy_name: str = Field(..., min_length=1)


# --- DB helpers ---


def _row_to_dict(row: sqlite3.Row) -> Dict[str, Any]:
    return {k: row[k] for k in row.keys()}


def get_merged_profile(room_id: str) -> Optional[Dict[str, Any]]:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.execute("SELECT * FROM merged_room_profiles WHERE room_id = ?", (room_id,))
    row = cur.fetchone()
    conn.close()
    if not row:
        return None
    return {
        "room_id": row["room_id"],
        "mean_rssi": json.loads(row["mean_rssi_json"]),
        "std_dev": json.loads(row["std_dev_json"]),
        "whitelisted_proxies": json.loads(row["whitelisted_proxies"]),
        "tolerance_coeff": row["tolerance_coeff"],
    }


def get_all_merged_profiles() -> List[Dict[str, Any]]:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.execute("SELECT * FROM merged_room_profiles")
    rows = cur.fetchall()
    conn.close()
    result = []
    for row in rows:
        result.append(
            {
                "room_id": row["room_id"],
                "mean_rssi": json.loads(row["mean_rssi_json"]),
                "std_dev": json.loads(row["std_dev_json"]),
                "whitelisted_proxies": json.loads(row["whitelisted_proxies"]),
                "tolerance_coeff": row["tolerance_coeff"],
            }
        )
    return result


def _compute_stats(
    readings: List[Dict[str, Any]], discard_ids: set
) -> Tuple[Dict[str, float], Dict[str, float], List[Dict[str, Any]]]:
    """Return mean, std per proxy, and anomaly list for readings outside 1.5 sigma."""
    by_proxy: Dict[str, List[Tuple[int, Dict[str, Any]]]] = {}
    for r in readings:
        if r["id"] in discard_ids:
            continue
        by_proxy.setdefault(r["proxy_name"], []).append((r["rssi"], r))

    means: Dict[str, float] = {}
    stds: Dict[str, float] = {}
    anomalies: List[Dict[str, Any]] = []

    for proxy, pairs in by_proxy.items():
        values = [p[0] for p in pairs]
        if not values:
            continue
        mean = sum(values) / len(values)
        variance = sum((v - mean) ** 2 for v in values) / len(values)
        std = math.sqrt(variance) if variance > 0 else 0.0
        means[proxy] = round(mean, 2)
        stds[proxy] = round(std, 2)

        threshold = OUTLIER_SIGMA * std if std > 0 else 0
        for rssi, row in pairs:
            if std > 0 and abs(rssi - mean) > threshold:
                anomalies.append(
                    {
                        "fingerprint_id": row["id"],
                        "proxy_name": proxy,
                        "session_id": row["session_id"],
                        "session_name": row["session_name"],
                        "rssi": rssi,
                        "mean": round(mean, 2),
                        "std_dev": round(std, 2),
                        "deviation_sigma": round(abs(rssi - mean) / std, 2) if std > 0 else 0,
                        "default_action": "discard",
                    }
                )
    return means, stds, anomalies


def _match_confidence(
    rssi_frame: Dict[str, int],
    profile: Dict[str, Any],
    ignored: set,
    penalized: set,
    tolerance: float,
) -> float:
    whitelist = set(profile["whitelisted_proxies"])
    mean_map = profile["mean_rssi"]
    std_map = profile["std_dev"]
    scores: List[float] = []

    for proxy, rssi in rssi_frame.items():
        if proxy in ignored:
            continue
        if proxy not in whitelist:
            continue
        if proxy not in mean_map:
            continue
        mean = mean_map[proxy]
        std = max(std_map.get(proxy, 1.0), 1.0)
        z = abs(rssi - mean) / std
        # Gaussian-like score scaled by tolerance coefficient
        raw = math.exp(-0.5 * (z / tolerance) ** 2)
        if proxy in penalized:
            raw *= 0.35
        scores.append(raw)

    if not scores:
        return 0.0
    return round(100.0 * (sum(scores) / len(scores)), 1)


# --- API routes ---


@app.get("/")
def read_index():
    return FileResponse("index.html")


@app.get("/api/ha/rooms")
def get_rooms():
    return ha_areas_list


@app.get("/api/proxies/live")
def get_live_proxies():
    return {"proxies": dict(live_mqtt_cache), "count": len(live_mqtt_cache)}


@app.get("/api/rooms/profiles")
def list_room_profiles():
    profiles = get_all_merged_profiles()
    room_names = {a["id"]: a["name"] for a in ha_areas_list}
    for p in profiles:
        p["room_name"] = room_names.get(p["room_id"], p["room_id"])
    return profiles


@app.get("/api/sessions")
def list_sessions(room_id: str):
    if not room_id.strip():
        raise HTTPException(status_code=400, detail="room_id is required")
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.execute(
        """
        SELECT session_id, session_name, room_id,
               COUNT(*) as sample_count,
               MIN(timestamp) as started_at,
               MAX(timestamp) as last_capture
        FROM indoor_fingerprints
        WHERE room_id = ?
        GROUP BY session_id, session_name, room_id
        ORDER BY last_capture DESC
        """,
        (room_id,),
    )
    rows = [_row_to_dict(r) for r in cur.fetchall()]
    conn.close()
    return rows


@app.post("/api/sessions")
def create_session(body: SessionCreate):
    session_id = str(uuid.uuid4())
    name = body.session_name or f"Take {datetime.now(timezone.utc).strftime('%H:%M')}"
    return {"session_id": session_id, "session_name": name, "room_id": body.room_id}


@app.patch("/api/sessions/{session_id}")
def rename_session(session_id: str, body: SessionRename):
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute(
        "UPDATE indoor_fingerprints SET session_name = ? WHERE session_id = ?",
        (body.session_name, session_id),
    )
    if cur.rowcount == 0:
        conn.close()
        raise HTTPException(status_code=404, detail="Session not found")
    conn.commit()
    conn.close()
    return {"status": "success", "session_id": session_id, "session_name": body.session_name}


@app.post("/api/map/feature")
def save_feature(feature: PropertyFeature):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO property_layout (feature_type, name, geometry) VALUES (?, ?, ?)",
        (feature.feature_type, feature.name, json.dumps(feature.geometry)),
    )
    conn.commit()
    conn.close()
    return {"status": "success"}


@app.post("/api/calibrate/merge")
async def calibrate_merge(body: MergeRequest):
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    placeholders = ",".join("?" * len(body.session_ids))
    cur.execute(
        f"""
        SELECT id, session_id, session_name, room_id, proxy_name, rssi
        FROM indoor_fingerprints
        WHERE room_id = ? AND session_id IN ({placeholders})
        """,
        [body.room_id, *body.session_ids],
    )
    readings = [_row_to_dict(r) for r in cur.fetchall()]
    conn.close()

    if not readings:
        raise HTTPException(status_code=404, detail="No fingerprint data for selected sessions")

    action_map = {a.fingerprint_id: a.action for a in body.outlier_actions}
    discard_ids = {fid for fid, act in action_map.items() if act == "discard"}
    keep_ids = {fid for fid, act in action_map.items() if act == "keep"}

    means, stds, anomalies = _compute_stats(readings, discard_ids)

    # Auto-discard unactioned anomalies on finalize unless explicitly kept
    anomaly_ids = {a["fingerprint_id"] for a in anomalies}
    if body.finalize:
        for a in anomalies:
            fid = a["fingerprint_id"]
            if fid in keep_ids:
                continue
            if fid not in action_map:
                discard_ids.add(fid)

    if body.finalize:
        means, stds, _ = _compute_stats(readings, discard_ids)
        whitelist = sorted(set(means.keys()))
        conn = sqlite3.connect(DB_PATH)
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO merged_room_profiles (room_id, mean_rssi_json, std_dev_json, whitelisted_proxies, tolerance_coeff, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(room_id) DO UPDATE SET
                mean_rssi_json = excluded.mean_rssi_json,
                std_dev_json = excluded.std_dev_json,
                whitelisted_proxies = excluded.whitelisted_proxies,
                tolerance_coeff = excluded.tolerance_coeff,
                updated_at = excluded.updated_at
            """,
            (
                body.room_id,
                json.dumps(means),
                json.dumps(stds),
                json.dumps(whitelist),
                body.tolerance_coeff,
                datetime.now(timezone.utc).isoformat(),
            ),
        )
        conn.commit()
        conn.close()

    # Build human-readable anomaly summary
    by_proxy: Dict[str, int] = {}
    for a in anomalies:
        if a["fingerprint_id"] in discard_ids and a["fingerprint_id"] not in keep_ids:
            by_proxy[a["proxy_name"]] = by_proxy.get(a["proxy_name"], 0) + 1
        elif not body.finalize:
            by_proxy[a["proxy_name"]] = by_proxy.get(a["proxy_name"], 0) + 1

    messages = [
        f"Detected {count} signal drop{'s' if count != 1 else ''} on Proxy {proxy}"
        for proxy, count in by_proxy.items()
    ]

    pending_anomalies = [a for a in anomalies if a["fingerprint_id"] not in discard_ids and a["fingerprint_id"] not in keep_ids]

    return {
        "status": "merged" if body.finalize else "preview",
        "room_id": body.room_id,
        "means": means,
        "std_devs": stds,
        "whitelisted_proxies": sorted(set(means.keys())),
        "anomalies": anomalies,
        "pending_anomalies": pending_anomalies,
        "notifications": messages,
        "total_anomalies": len(anomalies),
        "finalize": body.finalize,
    }


@app.post("/api/rooms/whitelist/adopt")
def adopt_proxy_to_whitelist(body: AdoptProxyRequest):
    profile = get_merged_profile(body.room_id)
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    if profile:
        wl = list(profile["whitelisted_proxies"])
        if body.proxy_name not in wl:
            wl.append(body.proxy_name)
        means = profile["mean_rssi"]
        stds = profile["std_dev"]
        if body.proxy_name not in means and body.proxy_name in live_mqtt_cache:
            means[body.proxy_name] = float(live_mqtt_cache[body.proxy_name])
            stds[body.proxy_name] = 3.0
        cur.execute(
            """
            UPDATE merged_room_profiles
            SET whitelisted_proxies = ?, mean_rssi_json = ?, std_dev_json = ?, updated_at = ?
            WHERE room_id = ?
            """,
            (
                json.dumps(sorted(wl)),
                json.dumps(means),
                json.dumps(stds),
                datetime.now(timezone.utc).isoformat(),
                body.room_id,
            ),
        )
    else:
        rssi_val = live_mqtt_cache.get(body.proxy_name, -70)
        cur.execute(
            """
            INSERT INTO merged_room_profiles (room_id, mean_rssi_json, std_dev_json, whitelisted_proxies, tolerance_coeff, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                body.room_id,
                json.dumps({body.proxy_name: float(rssi_val)}),
                json.dumps({body.proxy_name: 3.0}),
                json.dumps([body.proxy_name]),
                DEFAULT_TOLERANCE,
                datetime.now(timezone.utc).isoformat(),
            ),
        )
    conn.commit()
    conn.close()
    return {"status": "adopted", "room_id": body.room_id, "proxy_name": body.proxy_name}


@app.post("/api/predict/test")
async def predict_test(body: PredictTestRequest):
    entity_id = resolve_device_tracker(body.beacon.uuid, body.beacon.major, body.beacon.minor)
    if not entity_id:
        raise HTTPException(
            status_code=400,
            detail=f"No device_tracker mapping for beacon {_beacon_key(body.beacon.uuid, body.beacon.major, body.beacon.minor)}",
        )

    if body.adopt_proxy and body.adopt_room_id:
        adopt_proxy_to_whitelist(AdoptProxyRequest(room_id=body.adopt_room_id, proxy_name=body.adopt_proxy))

    profiles = get_all_merged_profiles()
    ignored = set(body.ignored_proxies)
    penalized = set(body.penalized_proxies)
    room_names = {a["id"]: a["name"] for a in ha_areas_list}

    intrusions: List[Dict[str, Any]] = []
    room_scores: List[Dict[str, Any]] = []

    # Check each room profile for unknown proxies in the frame
    for profile in profiles:
        wl = set(profile["whitelisted_proxies"])
        unknown = [p for p in body.rssi_frame if p not in wl and p not in ignored]
        for proxy in unknown:
            intrusions.append(
                {
                    "proxy_name": proxy,
                    "rssi": body.rssi_frame[proxy],
                    "room_id": profile["room_id"],
                    "room_name": room_names.get(profile["room_id"], profile["room_id"]),
                }
            )

    # Deduplicate intrusions by proxy (same unknown proxy flagged once with best-guess room)
    seen_proxies: set = set()
    unique_intrusions: List[Dict[str, Any]] = []
    for item in intrusions:
        if item["proxy_name"] in seen_proxies:
            continue
        seen_proxies.add(item["proxy_name"])
        unique_intrusions.append(item)

    tolerance = body.tolerance_coeff
    best_room_id: Optional[str] = None
    best_score = -1.0

    for profile in profiles:
        score = _match_confidence(
            body.rssi_frame,
            profile,
            ignored,
            penalized,
            tolerance,
        )
        entry = {
            "room_id": profile["room_id"],
            "room_name": room_names.get(profile["room_id"], profile["room_id"]),
            "confidence": score,
        }
        room_scores.append(entry)
        if score > best_score:
            best_score = score
            best_room_id = profile["room_id"]

    room_scores.sort(key=lambda x: x["confidence"], reverse=True)

    # Update HA tracker for this device only (multi-user safe, overlapping allowed)
    if best_room_id and best_score >= 25.0:
        display = room_names.get(best_room_id, best_room_id)
        await update_device_tracker_room(entity_id, best_room_id, display)

    intrusion_state[entity_id] = unique_intrusions

    return {
        "device_tracker": entity_id,
        "room_scores": room_scores,
        "best_match": {
            "room_id": best_room_id,
            "confidence": best_score,
            "room_name": room_names.get(best_room_id, "") if best_room_id else None,
        },
        "intrusions": unique_intrusions,
        "ignored_proxies": list(ignored),
        "penalized_proxies": list(penalized),
        "tolerance_coeff": tolerance,
    }


@app.websocket("/api/calibrate/sweep")
async def websocket_sweep_endpoint(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            data = await websocket.receive_text()
            payload = json.loads(data)
            mode = payload.get("mode", "outdoor")

            if mode == "indoor":
                session_id = payload.get("session_id")
                session_name = payload.get("session_name", "Unnamed Take")
                room_id = payload.get("room")
                if not session_id or not room_id:
                    await websocket.send_text(
                        json.dumps({"error": "indoor mode requires session_id and room"})
                    )
                    continue
                fused = dict(live_mqtt_cache)
                conn = sqlite3.connect(DB_PATH)
                cur = conn.cursor()
                for proxy_name, rssi in fused.items():
                    cur.execute(
                        """
                        INSERT INTO indoor_fingerprints (session_id, session_name, room_id, proxy_name, rssi)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (session_id, session_name, room_id, proxy_name, int(rssi)),
                    )
                conn.commit()
                conn.close()
                await websocket.send_text(
                    json.dumps(
                        {
                            "status": "captured",
                            "proxies_recorded": len(fused),
                            "session_id": session_id,
                        }
                    )
                )
            else:
                fused_rssi_snapshot = dict(live_mqtt_cache)
                conn = sqlite3.connect(DB_PATH)
                cursor = conn.cursor()
                cursor.execute(
                    "INSERT INTO fingerprint_sweeps (room_name, real_x, real_y, proxy_rssi_json) VALUES (?, ?, ?, ?)",
                    (
                        payload["room"],
                        payload["x"],
                        payload["y"],
                        json.dumps(fused_rssi_snapshot),
                    ),
                )
                conn.commit()
                conn.close()
                await websocket.send_text(json.dumps({"status": "logged"}))
    except WebSocketDisconnect:
        pass
