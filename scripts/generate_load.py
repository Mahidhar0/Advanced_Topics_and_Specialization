import time
import random
import httpx
import sys

URL = "http://127.0.0.1:8000/api/v1/events"

PAYLOAD_TEMPLATES = [
    {
        "event_type": "click",
        "session_id": "session_load_gen",
        "target_url": "https://example.com/pricing",
        "element_id": "checkout-button",
        "page_load_time_ms": 120.5
    },
    {
        "event_type": "purchase",
        "session_id": "session_load_gen",
        "item_id": "item-widget-abc",
        "amount": 99.99,
        "quantity": 1,
        "currency": "USD"
    },
    {
        "event_type": "system",
        "session_id": "session_load_gen",
        "component": "auth-service",
        "metric_name": "login_failures",
        "metric_value": 0.0,
        "status": "info"
    }
]

def generate_noise():
    print("🚀 Streaming events to http://127.0.0.1:8000/api/v1/events...")
    print("Press CTRL+C to stop.")
    
    with httpx.Client() as client:
        while True:
            # Pick a template and randomize values slightly
            payload = random.choice(PAYLOAD_TEMPLATES).copy()
            payload["session_id"] = f"sess_{random.randint(1000, 9999)}"
            
            if payload["event_type"] == "click":
                payload["page_load_time_ms"] = round(random.uniform(50, 800), 1)
            elif payload["event_type"] == "purchase":
                payload["amount"] = round(random.uniform(5, 1200), 2)
                payload["quantity"] = random.randint(1, 5)
            elif payload["event_type"] == "system":
                payload["metric_value"] = round(random.uniform(10, 95), 1)
                if payload["metric_value"] > 85:
                    payload["status"] = "critical"
                elif payload["metric_value"] > 70:
                    payload["status"] = "warning"
                else:
                    payload["status"] = "info"
            
            try:
                client.post(URL, json=payload, timeout=2.0)
            except Exception as e:
                print(f"❌ Connection error: {e}. Is the server running?", file=sys.stderr)
                time.sleep(2.0)
                continue
                
            # Intermittently fetch cached analytics summary to populate cache hits/misses
            if random.random() < 0.1:
                try:
                    client.get("http://127.0.0.1:8000/api/v1/analytics/summary")
                except Exception:
                    pass
                    
            # Yield/sleep to regulate request rate (approx 50-100 requests/sec)
            time.sleep(random.uniform(0.01, 0.03))

if __name__ == "__main__":
    try:
        generate_noise()
    except KeyboardInterrupt:
        print("\nStopping load generator.")
