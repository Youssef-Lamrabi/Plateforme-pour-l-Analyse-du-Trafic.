"""
Pont HTTP optimisé Real-Time entre Traccar et Kafka
Latence cible: < 20ms
"""
from flask import Flask, request, jsonify
from kafka import KafkaProducer
from kafka.errors import KafkaError
import json
import logging
import os
from datetime import datetime
import time

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

app = Flask(__name__)

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092').split(',')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'traccar_positions')

# Producer global avec optimisations REAL-TIME
producer = None

def get_producer():
    """Producer Kafka optimisé pour latence minimale"""
    global producer
    if producer is None:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            
            # REAL-TIME CONFIG
            acks=0,  # Pas d'attente (latence minimale)
            compression_type='lz4',  # Compression rapide
            linger_ms=5,  # Batch mini: 5ms
            batch_size=8192,  # Batch plus petit pour latence
            buffer_memory=33554432,  # 32MB buffer
            max_in_flight_requests_per_connection=10,  # Plus de requêtes parallèles
            
            # Retry minimal
            retries=2,
            retry_backoff_ms=50,
            request_timeout_ms=5000,
        )
        logger.info(f"✓ Producer Kafka initialisé - Mode REAL-TIME")
        logger.info(f"  Servers: {KAFKA_BOOTSTRAP_SERVERS}")
        logger.info(f"  Topic: {KAFKA_TOPIC}")
    return producer

# Métriques
stats = {
    'total_received': 0,
    'total_sent': 0,
    'total_errors': 0,
    'last_latency_ms': 0
}

@app.route('/health', methods=['GET'])
def health():
    """Health check"""
    try:
        get_producer()
        return jsonify({
            "status": "healthy",
            "kafka_connected": True,
            "topic": KAFKA_TOPIC,
            "stats": stats
        }), 200
    except Exception as e:
        return jsonify({"status": "unhealthy", "error": str(e)}), 503

@app.route('/events', methods=['POST'])
def receive_event():
    """
    Endpoint principal - Reçoit positions GPS de Traccar
    Latence cible: < 20ms
    """
    start_time = time.time()
    
    try:
        data = request.get_json()
        
        if not data:
            stats['total_errors'] += 1
            return jsonify({"error": "No data"}), 400
        
        stats['total_received'] += 1
        
        # Enrichissement minimal (pour ne pas ralentir)
        enriched = {
            "data": data,
            "received_at": datetime.utcnow().isoformat(),
            "source": "traccar"
        }
        
        # Envoi ASYNCHRONE à Kafka (ne bloque pas)
        prod = get_producer()
        future = prod.send(KAFKA_TOPIC, value=enriched)
        
        # Callbacks non-bloquants
        def on_success(metadata):
            stats['total_sent'] += 1
            
        def on_error(e):
            stats['total_errors'] += 1
            logger.error(f"Kafka error: {e}")
        
        future.add_callback(on_success)
        future.add_errback(on_error)
        
        # Calcul latence
        latency_ms = (time.time() - start_time) * 1000
        stats['last_latency_ms'] = round(latency_ms, 2)
        
        if latency_ms > 20:
            logger.warning(f"⚠ Latence élevée: {latency_ms:.2f}ms")
        
        # Retour IMMÉDIAT (202 Accepted)
        return jsonify({
            "status": "accepted",
            "latency_ms": latency_ms
        }), 202
        
    except Exception as e:
        stats['total_errors'] += 1
        logger.error(f"Error: {e}", exc_info=True)
        return jsonify({"error": str(e)}), 500

@app.route('/stats', methods=['GET'])
def get_stats():
    """Métriques de performance"""
    return jsonify(stats), 200

if __name__ == '__main__':
    logger.info("=" * 60)
    logger.info("BRIDGE REAL-TIME - Traccar → Kafka")
    logger.info(f"Mode: ULTRA LOW LATENCY (acks=0)")
    logger.info(f"Target: < 20ms per message")
    logger.info("=" * 60)
    
    # Production mode avec Gunicorn recommandé
    # Pour dev: Flask built-in
    app.run(host='0.0.0.0', port=5000, debug=False, threaded=True)