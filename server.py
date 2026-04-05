from fastapi import FastAPI, APIRouter, HTTPException
from dotenv import load_dotenv
from starlette.middleware.cors import CORSMiddleware
from motor.motor_asyncio import AsyncIOMotorClient
import os
import logging
from pathlib import Path
from pydantic import BaseModel, Field, ConfigDict
from typing import List, Optional
import uuid
from datetime import datetime, timezone, timedelta
from enum import Enum

ROOT_DIR = Path(__file__).parent
load_dotenv(ROOT_DIR / '.env')

# MongoDB connection
mongo_url = os.environ['MONGO_URL']
client = AsyncIOMotorClient(mongo_url)
db = client[os.environ['DB_NAME']]

# Create the main app
app = FastAPI(title="AnyTask API")

# ── CORS MUST be added to `app` before including routers ─────────────────────
# allow_origins="*" means any device (mobile, desktop, any network) can call this
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],          # ← Changed from env var to * so mobile always works
    allow_credentials=False,      # ← Must be False when allow_origins=["*"]
    allow_methods=["*"],
    allow_headers=["*"],
)

# Create a router with the /api prefix
api_router = APIRouter(prefix="/api")

# ── Enums ─────────────────────────────────────────────────────────────────────
class TaskStatus(str, Enum):
    PENDING   = "pending"
    COMPLETED = "completed"
    OVERDUE   = "overdue"

class TaskPriority(str, Enum):
    LOW    = "low"
    MEDIUM = "medium"
    HIGH   = "high"

# ── Models ────────────────────────────────────────────────────────────────────
class TaskBase(BaseModel):
    title:          str
    scheduled_time: str                              # ISO string e.g. "2025-01-15T09:00:00Z"
    description:    Optional[str]      = ""
    priority:       Optional[TaskPriority] = TaskPriority.MEDIUM

class TaskCreate(TaskBase):
    pass

class TaskUpdate(BaseModel):
    title:          Optional[str]          = None
    scheduled_time: Optional[str]          = None
    description:    Optional[str]          = None
    status:         Optional[TaskStatus]   = None
    priority:       Optional[TaskPriority] = None

class Task(TaskBase):
    model_config = ConfigDict(extra="ignore")
    id:         str        = Field(default_factory=lambda: str(uuid.uuid4()))
    status:     TaskStatus = TaskStatus.PENDING
    created_at: str        = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

class StatusCheck(BaseModel):
    model_config = ConfigDict(extra="ignore")
    id:          str      = Field(default_factory=lambda: str(uuid.uuid4()))
    client_name: str
    timestamp:   datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

class StatusCheckCreate(BaseModel):
    client_name: str

# ── Root health check (fixes the 404 on "/") ─────────────────────────────────
@app.get("/")
async def root():
    return {"status": "ok", "message": "AnyTask API is running 🚀"}

@app.get("/health")
async def health():
    """Railway / uptime monitors ping this."""
    try:
        await db.command("ping")
        return {"status": "healthy", "db": "connected"}
    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))

# ── Task Endpoints (static routes BEFORE parameterized ones) ──────────────────

@api_router.get("/")
async def api_root():
    return {"message": "AnyTask API", "docs": "/docs"}

@api_router.get("/tasks", response_model=List[Task])
async def get_all_tasks():
    tasks = await db.tasks.find({}, {"_id": 0}).to_list(1000)
    return tasks

@api_router.get("/tasks/today", response_model=List[Task])
async def get_today_tasks():
    today = datetime.now(timezone.utc).date().isoformat()
    tasks = await db.tasks.find({}, {"_id": 0}).to_list(1000)
    return [t for t in tasks if t.get("scheduled_time", "").startswith(today)]

@api_router.get("/tasks/stats/summary")
async def get_task_stats():
    tasks = await db.tasks.find({}, {"_id": 0}).to_list(1000)
    total     = len(tasks)
    completed = sum(1 for t in tasks if t.get("status") == "completed")
    pending   = sum(1 for t in tasks if t.get("status") == "pending")
    now       = datetime.now(timezone.utc).isoformat()
    overdue   = sum(
        1 for t in tasks
        if t.get("status") == "pending" and t.get("scheduled_time", "") < now
    )
    today         = datetime.now(timezone.utc).date().isoformat()
    today_tasks   = [t for t in tasks if t.get("scheduled_time", "").startswith(today)]
    today_total   = len(today_tasks)
    today_done    = sum(1 for t in today_tasks if t.get("status") == "completed")
    today_progress = round((today_done / today_total * 100) if today_total > 0 else 0)
    return {
        "total": total,
        "completed": completed,
        "pending": pending,
        "overdue": overdue,
        "today_total": today_total,
        "today_completed": today_done,
        "today_progress": today_progress,
    }

@api_router.post("/tasks/mark-all-completed")
async def mark_all_completed():
    result = await db.tasks.update_many(
        {"status": "pending"}, {"$set": {"status": "completed"}}
    )
    return {"message": f"Marked {result.modified_count} tasks as completed"}

@api_router.delete("/tasks/clear-completed")
async def clear_completed():
    result = await db.tasks.delete_many({"status": "completed"})
    return {"message": f"Deleted {result.deleted_count} completed tasks"}

@api_router.post("/tasks", response_model=Task)
async def create_task(task_input: TaskCreate):
    task = Task(
        title=task_input.title,
        scheduled_time=task_input.scheduled_time,
        description=task_input.description or "",
        priority=task_input.priority or TaskPriority.MEDIUM,
    )
    await db.tasks.insert_one(task.model_dump())
    return task

# ── Parameterized routes — MUST come after static routes above ────────────────

@api_router.get("/tasks/{task_id}", response_model=Task)
async def get_task(task_id: str):
    task = await db.tasks.find_one({"id": task_id}, {"_id": 0})
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    return task

@api_router.put("/tasks/{task_id}", response_model=Task)
async def update_task(task_id: str, task_update: TaskUpdate):
    if not await db.tasks.find_one({"id": task_id}):
        raise HTTPException(status_code=404, detail="Task not found")
    update_data = {k: v for k, v in task_update.model_dump().items() if v is not None}
    if update_data:
        await db.tasks.update_one({"id": task_id}, {"$set": update_data})
    return await db.tasks.find_one({"id": task_id}, {"_id": 0})

@api_router.patch("/tasks/{task_id}/status", response_model=Task)
async def update_task_status(task_id: str, status: TaskStatus):
    if not await db.tasks.find_one({"id": task_id}):
        raise HTTPException(status_code=404, detail="Task not found")
    await db.tasks.update_one({"id": task_id}, {"$set": {"status": status.value}})
    return await db.tasks.find_one({"id": task_id}, {"_id": 0})

@api_router.delete("/tasks/{task_id}")
async def delete_task(task_id: str):
    result = await db.tasks.delete_one({"id": task_id})
    if result.deleted_count == 0:
        raise HTTPException(status_code=404, detail="Task not found")
    return {"message": "Task deleted successfully"}

# ── Streak ────────────────────────────────────────────────────────────────────

@api_router.get("/streak")
async def get_streak():
    tasks = await db.tasks.find({"status": "completed"}, {"_id": 0}).to_list(1000)
    if not tasks:
        return {"streak": 0, "last_completed_date": None}

    completed_dates = set()
    for task in tasks:
        if task.get("scheduled_time"):
            completed_dates.add(task["scheduled_time"][:10])

    if not completed_dates:
        return {"streak": 0, "last_completed_date": None}

    sorted_dates = sorted(completed_dates, reverse=True)
    today        = datetime.now(timezone.utc).date()
    streak       = 0
    current_date = today

    for _ in range(len(sorted_dates)):
        if current_date.isoformat() in completed_dates:
            streak += 1
            current_date -= timedelta(days=1)
        elif (today - current_date).days == 0:
            current_date -= timedelta(days=1)
        else:
            break

    return {"streak": streak, "last_completed_date": sorted_dates[0]}

# ── Status checks (legacy endpoints) ─────────────────────────────────────────

@api_router.post("/status", response_model=StatusCheck)
async def create_status_check(input: StatusCheckCreate):
    obj = StatusCheck(**input.model_dump())
    doc = obj.model_dump()
    doc["timestamp"] = doc["timestamp"].isoformat()
    await db.status_checks.insert_one(doc)
    return obj

@api_router.get("/status", response_model=List[StatusCheck])
async def get_status_checks():
    checks = await db.status_checks.find({}, {"_id": 0}).to_list(1000)
    for c in checks:
        if isinstance(c["timestamp"], str):
            c["timestamp"] = datetime.fromisoformat(c["timestamp"])
    return checks

# ── Mount router + logging ────────────────────────────────────────────────────
app.include_router(api_router)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

@app.on_event("shutdown")
async def shutdown_db_client():
    client.close()