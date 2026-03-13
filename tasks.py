"""
tasks.py — Task handler registry
Add new task types here. Each handler receives a Job and returns a result dict.
"""
import time
import random
from models import Job


# ── Handlers ──────────────────────────────────────────────────────────────────

def send_email(job: Job) -> dict:
    payload = job.payload
    job.log(f"Connecting to SMTP server...")
    time.sleep(random.uniform(0.3, 0.8))
    job.log(f"Sending to {payload.get('to', '?')} — subject: {payload.get('subject', '(none)')}")
    time.sleep(random.uniform(0.2, 0.5))
    if random.random() < 0.12:
        raise ConnectionError("SMTP server refused connection (simulated)")
    job.log("Email delivered successfully")
    return {"status": "delivered", "recipient": payload.get("to"), "message_id": f"msg_{random.randint(10000,99999)}"}


def process_payment(job: Job) -> dict:
    payload = job.payload
    amount = payload.get("amount", 0)
    job.log(f"Authorizing ${amount:.2f} with payment gateway...")
    time.sleep(random.uniform(0.4, 0.9))
    job.log("Contacting bank for authorization...")
    time.sleep(random.uniform(0.3, 0.7))
    if random.random() < 0.18:
        raise TimeoutError("Payment gateway timed out (simulated)")
    if random.random() < 0.05:
        raise ValueError("Card declined by issuer (simulated)")
    txn_id = f"TXN-{random.randint(100000, 999999)}"
    job.log(f"Payment approved: {txn_id}")
    return {"transaction_id": txn_id, "amount": amount, "status": "approved"}


def generate_report(job: Job) -> dict:
    payload = job.payload
    report_type = payload.get("report_type", "generic")
    rows = payload.get("rows", 1000)
    job.log(f"Querying database for '{report_type}' report ({rows} rows)...")
    time.sleep(random.uniform(0.5, 1.2))
    job.log("Aggregating and formatting data...")
    time.sleep(random.uniform(0.3, 0.8))
    if random.random() < 0.08:
        raise TimeoutError("Database query exceeded timeout (simulated)")
    filename = f"{report_type}_{int(time.time())}.pdf"
    job.log(f"Report saved: {filename}")
    return {"filename": filename, "rows_processed": rows, "report_type": report_type}


def send_notification(job: Job) -> dict:
    payload = job.payload
    job.log(f"Dispatching push notification to {payload.get('user_id', '?')}...")
    time.sleep(random.uniform(0.1, 0.4))
    if random.random() < 0.05:
        raise ConnectionError("Push service unavailable (simulated)")
    job.log("Notification delivered")
    return {"status": "sent", "platform": payload.get("platform", "unknown")}


# ── Registry ──────────────────────────────────────────────────────────────────

TASK_REGISTRY: dict = {
    "send_email":        send_email,
    "process_payment":   process_payment,
    "generate_report":   generate_report,
    "send_notification": send_notification,
}


def get_handler(task_type: str):
    handler = TASK_REGISTRY.get(task_type)
    if not handler:
        raise KeyError(f"No handler registered for task_type='{task_type}'")
    return handler
