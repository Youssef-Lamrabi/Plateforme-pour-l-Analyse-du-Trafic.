import os
import time
import random
import math
import requests
import json
import logging
from datetime import datetime

# Configuration du Logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(message)s')
logger = logging.getLogger(__name__)

# ================= CONFIGURATION =================
REST_PROXY_URL = os.environ.get("REST_PROXY_URL", "http://rest-proxy:8083/topics/traccar_positions")
HEADERS = {"Content-Type": "application/vnd.kafka.json.v2+json"}
VEHICLE_COUNT = int(os.environ.get("VEHICLE_COUNT", "1000"))  # Par défaut 1000 véhicules

# Centre de Casablanca
CASA_LAT = 33.5731
CASA_LON = -7.5898
RADIUS = 0.1  # ~11km de rayon

# ================= GENERATEUR IMEI (Standard Industriel) =================
def generate_imei():
    """Génère un faux IMEI réaliste à 15 chiffres (Ex: 86634505...)"""
    # Préfixes courants de trackers GPS (86=Chine, 35=Europe...)
    prefix = random.choice(["86", "35", "99", "01"]) 
    # 12 chiffres aléatoires
    suffix = "".join([str(random.randint(0, 9)) for _ in range(13)])
    return prefix + suffix

# ================= CLASSE VÉHICULE =================
class Vehicle:
    def __init__(self):
        # IDENTITÉ UNIQUE ET FIXE
        # Cet ID est généré UNE FOIS au démarrage et ne changera JAMAIS pour cette voiture.
        self.imei = generate_imei()
        
        # État initial
        self.lat = CASA_LAT + random.uniform(-RADIUS, RADIUS)
        self.lon = CASA_LON + random.uniform(-RADIUS, RADIUS)
        self.course = random.uniform(0, 360)
        self.speed = random.uniform(0, 60)
        self.battery = random.uniform(50, 100)
        self.ignition = True
        
    def move(self):
        """Simule la physique de conduite"""
        # Varier la vitesse
        self.speed += random.uniform(-5, 5)
        self.speed = max(0, min(120, self.speed)) # Max 120 km/h
        
        # Gestion du contact (Ignition)
        if self.speed == 0:
            # 5% de chance de couper le moteur si à l'arrêt
            if random.random() < 0.05: self.ignition = False
        else:
            self.ignition = True

        # Gestion batterie (se vide doucement)
        self.battery -= 0.001
        if self.battery < 0: self.battery = 100 # On remplace la batterie magiquement

        # Virages
        turn = 10 if self.speed > 20 else 30
        self.course += random.uniform(-turn, turn)
        self.course %= 360
        
        # Calcul déplacement géo
        dist_km = self.speed / 3600.0 
        delta_lat = (dist_km / 111.0) * math.cos(math.radians(self.course))
        delta_lon = (dist_km / 111.0) * math.sin(math.radians(self.course))
        
        self.lat += delta_lat
        self.lon += delta_lon
        
        # Geofencing (Rester dans Casa)
        if abs(self.lat - CASA_LAT) > RADIUS:
            self.course = (180 - self.course) % 360
            self.lat = max(CASA_LAT - RADIUS, min(CASA_LAT + RADIUS, self.lat))
        if abs(self.lon - CASA_LON) > RADIUS:
            self.course = (360 - self.course) % 360
            self.lon = max(CASA_LON - RADIUS, min(CASA_LON + RADIUS, self.lon))

    def get_data(self):
        """Format de données standard Traccar/Teltonika"""
        return {
            "deviceId": self.imei,         # L'IMEI fixe (ex: 8649300...)
            "timestamp": int(datetime.utcnow().timestamp() * 1000),
            "latitude": round(self.lat, 6),
            "longitude": round(self.lon, 6),
            "speed": round(self.speed, 1),
            "course": round(self.course, 1),
            # Attributs supplémentaires réalistes
            "attributes": {
                "ignition": self.ignition,
                "batteryLevel": round(self.battery, 1),
                "motion": self.speed > 0,
                "accuracy": 3.5  # Précision GPS en mètres
            }
        }

# ================= MAIN =================
def wait_for_service():
    logger.info("⏳ Connexion au Proxy Kafka...")
    while True:
        try:
            requests.get(REST_PROXY_URL.replace("/topics/traccar_positions", ""), timeout=2)
            break
        except:
            time.sleep(2)

def send_batch(batch_records):
    # Enveloppe Kafka JSON standard
    payload = {
        "records": [
            {
                "value": {
                    "data": rec, 
                    "received_at": datetime.utcnow().isoformat(), 
                    "source": "simulator-fleet"
                }
            }
            for rec in batch_records
        ]
    }
    try:
        r = requests.post(REST_PROXY_URL, headers=HEADERS, data=json.dumps(payload), timeout=2)
        return r.status_code == 200
    except:
        return False

if __name__ == "__main__":
    wait_for_service()
    
    # CRÉATION DE LA FLOTTE (On instancie les objets une seule fois)
    logger.info(f"🏭 Usine: Fabrication de {VEHICLE_COUNT} traceurs GPS...")
    fleet = [Vehicle() for _ in range(VEHICLE_COUNT)]
    
    logger.info(f"✅ Flotte déployée: {len(fleet)} véhicules.")
    logger.info(f"🔎 Exemple IMEI: {fleet[0].imei}")
    
    iteration = 0
    while True:
        start = time.time()
        iteration += 1
        
        # 1. Mise à jour de la physique de TOUTE la flotte
        batch_data = []
        for v in fleet:
            v.move() # La voiture bouge, mais garde son IMEI (self.imei)
            batch_data.append(v.get_data())
            
        # 2. Envoi optimisé par paquets (Batching)
        chunk_size = 500 # Paquets de 500 pour optimiser le réseau
        sent_count = 0
        for i in range(0, len(batch_data), chunk_size):
            chunk = batch_data[i:i + chunk_size]
            if send_batch(chunk):
                sent_count += len(chunk)
                
        # 3. Timing
        duration = time.time() - start
        if iteration % 5 == 0:
            logger.info(f"📡 #{iteration} | Flotte: {VEHICLE_COUNT} | Envoyés: {sent_count} | Latence Simu: {duration:.2f}s")
            
        time.sleep(max(0, 1.0 - duration))