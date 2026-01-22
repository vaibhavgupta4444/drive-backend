import os
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
import socketio
from app.database import Base, engine
from app.routes import file_router
from app.config import get_settings
from app.socketio_handlers import setup_socketio_handlers
from app.socketio_handlers import set_socketio_instance

settings = get_settings()


@asynccontextmanager
async def lifespan(app: FastAPI):
    Base.metadata.create_all(bind=engine)
    os.makedirs(settings.UPLOAD_DIR, exist_ok=True)
    print(f"Database tables created")
    print(f"Upload directory created: {settings.UPLOAD_DIR}")
    
    yield
    
    # Shutdown
    print("Shutting down...")


app = FastAPI(
    title="G-Drive API",
    description="File management system with upload progress tracking",
    version="1.0.0",
    lifespan=lifespan
)


sio = socketio.AsyncServer(
    cors_allowed_origins=["http://192.168.1.11:5173", "http://localhost:5173","*"],
    async_mode='asgi'
)

setup_socketio_handlers(sio)


set_socketio_instance(sio)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://192.168.1.11:5173", "http://localhost:5173", "http://localhost:3000"],  # Frontend URLs
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

socket_app = socketio.ASGIApp(sio, app)

app.include_router(file_router)


@app.get("/")
async def root():
    return {
        "message": "G-Drive API",
        "version": "1.0.0",
        "docs": "/docs"
    }


@app.get("/health")
async def health_check():
    return {"status": "healthy"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:socket_app",
        host="0.0.0.0",
        port=8000,
        reload=True
    )
