"""
Notification orchestration
"""
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional, List
import httpx
import json
from kafka import KafkaProducer, KafkaConsumer
import os
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Notifications Service", version="1.0.0")

# Kafka setup
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)



# Service URLs
EMAIL_SERVICE_URL = os.getenv("EMAIL_SERVICE_URL", "http://localhost:9020")
PUSH_NOTIFICATION_SERVICE_URL = os.getenv("PUSH_NOTIFICATION_SERVICE_URL", "http://localhost:9022")
SMS_SERVICE_URL = os.getenv("SMS_SERVICE_URL", "http://localhost:9021")

# In-memory data store (for demo purposes)
data_db = {}


@app.get("/")
def health_check():
    return {"service": "applens-netflix-notifications-service", "status": "healthy", "port": 9019}


@app.get("/health")
def detailed_health():
    return {
        "service": "applens-netflix-notifications-service",
        "status": "healthy",
        "port": 9019,
        "version": "1.0.0"
    }



from threading import Thread

def consume_events():
    """Consume events from Kafka"""
    consumer = KafkaConsumer(
        *['user-events', 'billing-events', 'subscription-events', 'payment-events'],
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='earliest',
        group_id='applens-netflix-notifications-service'
    )
    
    logger.info(f"Listening for events on topics: {', '.join(['user-events', 'billing-events', 'subscription-events', 'payment-events'])}")
    for message in consumer:
        event = message.value
        event_type = event.get("event_type")
        topic = message.topic
        logger.info(f"Received event: {event_type} from topic: {topic}")
        # Process event here

@app.on_event("startup")
def startup_event():
    """Start Kafka consumer on startup"""
    Thread(target=consume_events, daemon=True).start()
    logger.info("applens-netflix-notifications-service started. Consumer initialized.")



@app.post("/api/send")
def call_send():
    """Call applens-netflix-email-service service"""
    try:
        with httpx.Client() as client:
            response = client.post(f"{EMAIL_SERVICE_URL}/email/send", json={})
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-email-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-email-service unavailable")


@app.post("/api/send")
def call_send():
    """Call applens-netflix-sms-service service"""
    try:
        with httpx.Client() as client:
            response = client.post(f"{SMS_SERVICE_URL}/sms/send", json={})
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-sms-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-sms-service unavailable")


@app.post("/api/send")
def call_send():
    """Call applens-netflix-push-notification-service service"""
    try:
        with httpx.Client() as client:
            response = client.post(f"{PUSH_NOTIFICATION_SERVICE_URL}/push/send", json={})
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-push-notification-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-push-notification-service unavailable")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=9019)
