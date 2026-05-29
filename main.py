# /opt/ble-presence-mapper/main.py
import json
import sqlite3
import asyncio
from typing import List, Dict, Any
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import paho.mqtt.client as mqtt
import websockets

app = FastAPI(title="BLE Presence Tracking Mapper Engine")

# Enable mobile phone cross-origin access over your local network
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

# --- HOME ASSISTANT WEBSOCKET CONFIGURATION ---
HA_WS_URL = "ws://10.17.17.10:8123/api/websocket"
HA_TOKEN = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJlZWM2NDVhNTU4Mjc0ZTk3ODc5ZTc2NGFmOWViNDQ1NyIsImlhdCI6MTc4MDA3Mzg3NiwiZXhwIjoyMDk1NDMzODc2fQ.TvHwl_R02VPFYYE9DRymbSTWntolFXkT5gFVGQaCa5c"

live_mqtt_cache: Dict[str, int] = {}
ha_areas_list: List[Dict[str, str]] = [] # Cached areas downloaded directly from HA

def init_db():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS property_layout (
            id INTEGER PRIMARY KEY AUTOINCREMENT, 
            feature_type TEXT, 
            name TEXT, 
            geometry TEXT
        )
    ''')
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS proxy_nodes (
            id TEXT PRIMARY KEY, 
            x REAL, 
            y REAL, 
            environment TEXT
        )
    ''')
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS fingerprint_sweeps (
            id INTEGER PRIMARY KEY AUTOINCREMENT, 
            timestamp DATETIME DEFAULT CURRENT_TIMESTAMP, 
            room_name TEXT, 
            real_x REAL, 
            real_y REAL, 
            proxy_rssi_json TEXT
        )
    ''')
    conn.commit()
    conn.close()

init_db()

# --- FETCH ROOMS/AREAS DIRECTLY FROM HOME ASSISTANT ---
async def fetch_ha_areas():
    global ha_areas_list
    try:
        async with websockets.connect(HA_WS_URL) as ws:
            # Handle HA's initial connection authentication handshake challenge
            await ws.recv()
            await ws.send(json.dumps({"type": "auth", "access_token": HA_TOKEN}))
            
            auth_res = json.loads(await ws.recv())
            if auth_res.get("type") != "auth_ok":
                print("HA WebSocket Authentication Failed! Check your token.")
                return

            # Fire the registry request to pull all defined rooms (areas)
            await ws.send(json.dumps({"id": 1, "type": "config/area_registry/list"}))
            
            response = json.loads(await ws.recv())
            if response.get("success"):
                ha_areas_list = [{"id": area["area_id"], "name": area["name"]} for area in response["result"]]
                print(f"Successfully synced {len(ha_areas_list)} rooms/areas directly from Home Assistant!")
            else:
                print("Failed to pull area list from Home Assistant registry.")
    except Exception as e:
        print(f"Error communicating with HA WebSocket: {e}")

# --- MQTT BACKGROUND WORKER ---
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("Successfully connected to Home Assistant Mosquitto Broker!")
        client.subscribe("espresense/rooms/+/+") 
    else:
        print(f"MQTT Connection failed with return code {rc}")

def on_message(client, userdata, msg):
    try:
        parts = msg.topic.split('/')
        if len(parts) >= 4:
            room_name, device_id = parts[2], parts[3]
            if device_id == TARGET_BEACON_ID:
                payload = json.loads(msg.payload.decode('utf-8'))
                rssi = payload.get("rssi", -100)
                live_mqtt_cache[room_name] = rssi
    except Exception as e:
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

# --- API ENDPOINTS ---
@app.get("/api/ha/rooms")
def get_rooms():
    return ha_areas_list

class PropertyFeature(BaseModel):
    feature_type: str
    name: str
    geometry: List[Dict[str, float]]

@app.post("/api/map/feature")
def save_feature(feature: PropertyFeature):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO property_layout (feature_type, name, geometry) VALUES (?, ?, ?)", 
        (feature.feature_type, feature.name, json.dumps(feature.geometry))
    )
    conn.commit()
    conn.close()
    return {"status": "success"}

@app.websocket("/api/calibrate/sweep")
async def websocket_sweep_endpoint(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            data = await websocket.receive_text()
            payload = json.loads(data)
            
            fused_rssi_snapshot = dict(live_mqtt_cache)
            
            conn = sqlite3.connect(DB_PATH)
            cursor = conn.cursor()
            cursor.execute(
                "INSERT INTO fingerprint_sweeps (room_name, real_x, real_y, proxy_rssi_json) VALUES (?, ?, ?, ?)", 
                (payload["room"], payload["x"], payload["y"], json.dumps(fused_rssi_snapshot))
            )
            conn.commit()
            conn.close()
    except WebSocketDisconnect:
        pass

@app.get("/")
def read_index():
    return FileResponse("index.html")
