from fastapi import FastAPI, APIRouter, HTTPException, WebSocket, WebSocketDisconnect
from dotenv import load_dotenv
from starlette.middleware.cors import CORSMiddleware
from motor.motor_asyncio import AsyncIOMotorClient
import os
import logging
import json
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
app = FastAPI()

# ✅ FIX 1: CORS middleware MUST be added BEFORE including routers.
# Previously it was added after app.include_router(), which caused CORS headers
# to be missing on some hosting platforms (Render, Railway, etc).
app.add_middleware(
    CORSMiddleware,
    allow_credentials=True,
    allow_origins=os.environ.get('CORS_ORIGINS', '*').split(','),
    allow_methods=["*"],
    allow_headers=["*"],
)

# Create a router with the /api prefix
api_router = APIRouter(prefix="/api")

# Task Status Enum
class TaskStatus(str, Enum):
    PENDING = "pending"
    COMPLETED = "completed"
    OVERDUE = "overdue"

# Task Priority Enum
class TaskPriority(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"

# Task Models
class TaskBase(BaseModel):
    title: str
    scheduled_time: str  # ISO string format
    description: Optional[str] = ""
    priority: Optional[TaskPriority] = TaskPriority.MEDIUM

class TaskCreate(TaskBase):
    pass

class TaskUpdate(BaseModel):
    title: Optional[str] = None
    scheduled_time: Optional[str] = None
    description: Optional[str] = None
    status: Optional[TaskStatus] = None
    priority: Optional[TaskPriority] = None

class Task(TaskBase):
    model_config = ConfigDict(extra="ignore")
    
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    status: TaskStatus = TaskStatus.PENDING
    created_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

# Status check models (keeping existing)
class StatusCheck(BaseModel):
    model_config = ConfigDict(extra="ignore")
    
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    client_name: str
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

class StatusCheckCreate(BaseModel):
    client_name: str


# ✅ FIX 2: WebSocket connection manager added.
# The frontend was attempting to connect to /ws but no handler existed,
# causing repeated 403 Forbidden errors. This manager handles connections
# and allows the server to broadcast real-time task updates to all clients.
class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
        logger.info(f"WebSocket client connected. Total: {len(self.active_connections)}")

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)
        logger.info(f"WebSocket client disconnected. Total: {len(self.active_connections)}")

    async def broadcast(self, message: dict):
        """Send a JSON message to all connected clients."""
        disconnected = []
        for connection in self.active_connections:
            try:
                await connection.send_text(json.dumps(message))
            except Exception:
                disconnected.append(connection)
        # Clean up any broken connections
        for conn in disconnected:
            self.disconnect(conn)


manager = ConnectionManager()

# Configure logging (moved up so manager can use logger)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# ✅ FIX 2 (continued): /ws endpoint registered on the main app (not the router)
# so it's reachable at ws://<host>/ws exactly as the frontend expects.
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            # Keep the connection alive; receive any pings from the client
            data = await websocket.receive_text()
            # Echo back a simple acknowledgement (optional)
            await websocket.send_text(json.dumps({"type": "ack", "data": data}))
    except WebSocketDisconnect:
        manager.disconnect(websocket)


# ==================== TASK ENDPOINTS ====================
# Note: Static routes must come BEFORE parameterized routes

@api_router.get("/tasks", response_model=List[Task])
async def get_all_tasks():
    """Get all tasks"""
    tasks = await db.tasks.find({}, {"_id": 0}).to_list(1000)
    return tasks

@api_router.get("/tasks/today", response_model=List[Task])
async def get_today_tasks():
    """Get tasks scheduled for today"""
    today = datetime.now(timezone.utc).date().isoformat()
    tasks = await db.tasks.find({}, {"_id": 0}).to_list(1000)
    today_tasks = [
        task for task in tasks 
        if task.get('scheduled_time', '').startswith(today)
    ]
    return today_tasks

@api_router.get("/tasks/stats/summary")
async def get_task_stats():
    """Get task statistics"""
    tasks = await db.tasks.find({}, {"_id": 0}).to_list(1000)
    
    total = len(tasks)
    completed = sum(1 for t in tasks if t.get('status') == 'completed')
    pending = sum(1 for t in tasks if t.get('status') == 'pending')
    
    # Calculate overdue tasks
    now = datetime.now(timezone.utc).isoformat()
    overdue = sum(
        1 for t in tasks 
        if t.get('status') == 'pending' and t.get('scheduled_time', '') < now
    )
    
    # Calculate today's progress
    today = datetime.now(timezone.utc).date().isoformat()
    today_tasks = [t for t in tasks if t.get('scheduled_time', '').startswith(today)]
    today_total = len(today_tasks)
    today_completed = sum(1 for t in today_tasks if t.get('status') == 'completed')
    today_progress = round((today_completed / today_total * 100) if today_total > 0 else 0)
    
    return {
        "total": total,
        "completed": completed,
        "pending": pending,
        "overdue": overdue,
        "today_total": today_total,
        "today_completed": today_completed,
        "today_progress": today_progress
    }

@api_router.post("/tasks/mark-all-completed")
async def mark_all_completed():
    """Mark all pending tasks as completed"""
    result = await db.tasks.update_many(
        {"status": "pending"},
        {"$set": {"status": "completed"}}
    )
    # ✅ Broadcast update to all WebSocket clients
    await manager.broadcast({"type": "tasks_updated", "action": "mark_all_completed"})
    return {"message": f"Marked {result.modified_count} tasks as completed"}

@api_router.delete("/tasks/clear-completed")
async def clear_completed():
    """Delete all completed tasks"""
    result = await db.tasks.delete_many({"status": "completed"})
    # ✅ Broadcast update to all WebSocket clients
    await manager.broadcast({"type": "tasks_updated", "action": "clear_completed"})
    return {"message": f"Deleted {result.deleted_count} completed tasks"}

@api_router.post("/tasks", response_model=Task)
async def create_task(task_input: TaskCreate):
    """Create a new task"""
    task = Task(
        title=task_input.title,
        scheduled_time=task_input.scheduled_time,
        description=task_input.description or "",
        priority=task_input.priority or TaskPriority.MEDIUM
    )
    task_dict = task.model_dump()
    await db.tasks.insert_one(task_dict)
    # ✅ Broadcast new task to all WebSocket clients
    await manager.broadcast({"type": "task_created", "task": task_dict})
    return task

# Parameterized routes MUST come after static routes
@api_router.get("/tasks/{task_id}", response_model=Task)
async def get_task(task_id: str):
    """Get a specific task by ID"""
    task = await db.tasks.find_one({"id": task_id}, {"_id": 0})
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    return task

@api_router.put("/tasks/{task_id}", response_model=Task)
async def update_task(task_id: str, task_update: TaskUpdate):
    """Update a task"""
    existing_task = await db.tasks.find_one({"id": task_id}, {"_id": 0})
    if not existing_task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    update_data = {k: v for k, v in task_update.model_dump().items() if v is not None}
    if update_data:
        await db.tasks.update_one({"id": task_id}, {"$set": update_data})
    
    updated_task = await db.tasks.find_one({"id": task_id}, {"_id": 0})
    # ✅ Broadcast update to all WebSocket clients
    await manager.broadcast({"type": "task_updated", "task": updated_task})
    return updated_task

@api_router.patch("/tasks/{task_id}/status", response_model=Task)
async def update_task_status(task_id: str, status: TaskStatus):
    """Update task status"""
    existing_task = await db.tasks.find_one({"id": task_id}, {"_id": 0})
    if not existing_task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    await db.tasks.update_one({"id": task_id}, {"$set": {"status": status.value}})
    updated_task = await db.tasks.find_one({"id": task_id}, {"_id": 0})
    # ✅ Broadcast status change to all WebSocket clients
    await manager.broadcast({"type": "task_status_changed", "task_id": task_id, "status": status.value})
    return updated_task

@api_router.delete("/tasks/{task_id}")
async def delete_task(task_id: str):
    """Delete a task"""
    result = await db.tasks.delete_one({"id": task_id})
    if result.deleted_count == 0:
        raise HTTPException(status_code=404, detail="Task not found")
    # ✅ Broadcast deletion to all WebSocket clients
    await manager.broadcast({"type": "task_deleted", "task_id": task_id})
    return {"message": "Task deleted successfully"}

@api_router.get("/streak")
async def get_streak():
    """Get productivity streak - consecutive days with completed tasks"""
    tasks = await db.tasks.find({"status": "completed"}, {"_id": 0}).to_list(1000)
    
    if not tasks:
        return {"streak": 0, "last_completed_date": None}
    
    # Get unique dates with completed tasks
    completed_dates = set()
    for task in tasks:
        if task.get('scheduled_time'):
            task_date = task['scheduled_time'][:10]  # Get YYYY-MM-DD
            completed_dates.add(task_date)
    
    if not completed_dates:
        return {"streak": 0, "last_completed_date": None}
    
    # Sort dates in descending order
    sorted_dates = sorted(completed_dates, reverse=True)
    
    # Calculate streak from today
    today = datetime.now(timezone.utc).date()
    streak = 0
    current_date = today
    
    for i in range(len(sorted_dates)):
        date_str = current_date.isoformat()
        if date_str in completed_dates:
            streak += 1
            current_date = current_date - timedelta(days=1)
        elif (today - current_date).days == 0:
            # If today has no completed tasks, start from yesterday
            current_date = current_date - timedelta(days=1)
        else:
            break
    
    return {
        "streak": streak,
        "last_completed_date": sorted_dates[0] if sorted_dates else None
    }

# ==================== EXISTING ENDPOINTS ====================

@api_router.get("/")
async def root():
    return {"message": "AnyTask API"}

@api_router.post("/status", response_model=StatusCheck)
async def create_status_check(input: StatusCheckCreate):
    status_dict = input.model_dump()
    status_obj = StatusCheck(**status_dict)
    doc = status_obj.model_dump()
    doc['timestamp'] = doc['timestamp'].isoformat()
    await db.status_checks.insert_one(doc)
    return status_obj

@api_router.get("/status", response_model=List[StatusCheck])
async def get_status_checks():
    status_checks = await db.status_checks.find({}, {"_id": 0}).to_list(1000)
    for check in status_checks:
        if isinstance(check['timestamp'], str):
            check['timestamp'] = datetime.fromisoformat(check['timestamp'])
    return status_checks

# Include the router in the main app
# ✅ FIX 1 (continued): Router included AFTER middleware is registered above.
app.include_router(api_router)


@app.on_event("shutdown")
async def shutdown_db_client():
    client.close()