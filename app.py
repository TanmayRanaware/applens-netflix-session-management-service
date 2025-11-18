"""
User session management
"""
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional, List
import httpx
import json
from kafka import KafkaProducer
import os
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Session Management Service", version="1.0.0")

# Kafka setup
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)



# Service URLs
AUTHENTICATION_SERVICE_URL = os.getenv("AUTHENTICATION_SERVICE_URL", "http://localhost:9002")
USER_SERVICE_URL = os.getenv("USER_SERVICE_URL", "http://localhost:9001")

# In-memory data store (for demo purposes)
data_db = {}


@app.get("/")
def health_check():
    return {"service": "applens-netflix-session-management-service", "status": "healthy", "port": 9024}


@app.get("/health")
def detailed_health():
    return {
        "service": "applens-netflix-session-management-service",
        "status": "healthy",
        "port": 9024,
        "version": "1.0.0"
    }



@app.post("/events/sample")
def send_sample_event():
    """Send a sample event to Kafka"""
    event_type = "session.created"
    producer.send("session-events", {
        "event_type": event_type,
        "service": "applens-netflix-session-management-service",
        "timestamp": "2025-01-12T10:00:00Z"
    })
    logger.info(f"Published {event_type} to session-events")
    return {"status": "sent", "event_type": event_type, "topic": "session-events"}



@app.get("/api/user/{user_id}s")
def call_users(user_id: str = "default"):
    """Call applens-netflix-user-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{USER_SERVICE_URL}/users/{user_id}")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-user-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-user-service unavailable")


@app.post("/api/validate")
def call_validate():
    """Call applens-netflix-authentication-service service"""
    try:
        with httpx.Client() as client:
            response = client.post(f"{AUTHENTICATION_SERVICE_URL}/auth/validate", json={})
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-authentication-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-authentication-service unavailable")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=9024)
