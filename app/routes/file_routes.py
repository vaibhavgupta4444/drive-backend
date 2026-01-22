import os
from typing import Optional
from fastapi import APIRouter, Depends, UploadFile, File, HTTPException, Query, Form, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, StreamingResponse
from sqlalchemy.orm import Session
from sqlalchemy.exc import IntegrityError
from app.database import get_db
from app.schemas import (
    FolderCreate,
    FileUploadResponse,
    FileItemResponse,
    FileListResponse,
    UploadProgress
)
from app.services import FileService
from app.config import get_settings
import asyncio
import json
import uuid

router = APIRouter(prefix="/api/files", tags=["files"])
settings = get_settings()

# Store for upload progress and websocket connections
upload_progress_store = {}
websocket_connections = {}


def get_unique_filename(db: Session, original_filename: str, parent_path: str = "") -> str:
    """Generate a unique filename by adding a counter if the file already exists"""
    from app.models.file_model import FileItem
    
    # Create the full path
    file_path = os.path.join(parent_path, original_filename) if parent_path else original_filename
    
    # Check if this path already exists in database
    existing_file = db.query(FileItem).filter(FileItem.path == file_path).first()
    
    if not existing_file:
        return original_filename
    
    # Extract name and extension
    name, ext = os.path.splitext(original_filename)
    counter = 1
    
    while True:
        # Create new filename with counter
        new_filename = f"{name}_{counter}{ext}"
        new_path = os.path.join(parent_path, new_filename) if parent_path else new_filename
        
        # Check if this new path exists
        existing_file = db.query(FileItem).filter(FileItem.path == new_path).first()
        if not existing_file:
            return new_filename
        
        counter += 1


@router.post("/folders", response_model=FileUploadResponse, status_code=201)
async def create_folder(
    folder: FolderCreate,
    db: Session = Depends(get_db)
):
    """Create a new folder"""
    try:
        db_folder = FileService.create_folder(db, folder)
        return db_folder
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.post("/upload", response_model=FileUploadResponse, status_code=201)
async def upload_file(
    file: UploadFile = File(...),
    is_public: bool = Form(False),
    parent_id: Optional[int] = Form(None),
    db: Session = Depends(get_db)
):
    """
    Upload a file with basic progress tracking.
    For real-time progress, use the /upload-stream endpoint with WebSocket.
    """
    try:
        # Validate file size
        file.file.seek(0, 2)  # Seek to end
        file_size = file.file.tell()
        file.file.seek(0)  # Reset to beginning
        
        if file_size > settings.MAX_FILE_SIZE:
            raise HTTPException(
                status_code=413,
                detail=f"File size exceeds maximum allowed size of {settings.MAX_FILE_SIZE} bytes"
            )
        
        db_file = FileService.save_file(db, file, is_public, parent_id)
        return db_file
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.post("/upload-chunked")
async def upload_file_chunked(
    file: UploadFile = File(...),
    is_public: bool = Form(False),
    parent_id: Optional[int] = Form(None),
    db: Session = Depends(get_db)
):
    """
    Upload a file with chunk-based progress tracking.
    Returns progress updates as JSON stream.
    """
    async def generate_progress():
        try:
            # Get file size
            file.file.seek(0, 2)
            total_size = file.file.tell()
            file.file.seek(0)
            
            # Determine parent path
            parent_path = ""
            if parent_id:
                parent = FileService.get_file_by_id(db, parent_id)
                if parent:
                    parent_path = parent.path
            
            file_path = os.path.join(parent_path, file.filename)
            full_path = os.path.join(settings.UPLOAD_DIR, file_path)
            os.makedirs(os.path.dirname(full_path), exist_ok=True)
            
            uploaded_bytes = 0
            
            with open(full_path, "wb") as buffer:
                while True:
                    chunk = await file.read(settings.CHUNK_SIZE)
                    if not chunk:
                        break
                    
                    buffer.write(chunk)
                    uploaded_bytes += len(chunk)
                    
                    # Calculate progress
                    percentage = (uploaded_bytes / total_size) * 100 if total_size > 0 else 0
                    
                    progress = UploadProgress(
                        filename=file.filename,
                        uploaded_bytes=uploaded_bytes,
                        total_bytes=total_size,
                        percentage=round(percentage, 2),
                        status="uploading"
                    )
                    
                    yield f"data: {progress.model_dump_json()}\n\n"
                    await asyncio.sleep(0.01)  # Small delay for client to process
            
            # Save to database
            from app.models.file_model import FileItem
            db_file = FileItem(
                name=file.filename,
                path=file_path,
                size=total_size,
                is_folder=False,
                is_public=is_public,
                parent_id=parent_id,
                mime_type=file.content_type
            )
            db.add(db_file)
            db.commit()
            db.refresh(db_file)
            
            # Final progress
            final_progress = UploadProgress(
                filename=file.filename,
                uploaded_bytes=total_size,
                total_bytes=total_size,
                percentage=100.0,
                status="completed"
            )
            yield f"data: {final_progress.model_dump_json()}\n\n"
            
        except Exception as e:
            error_progress = UploadProgress(
                filename=file.filename,
                uploaded_bytes=0,
                total_bytes=0,
                percentage=0,
                status="failed"
            )
            yield f"data: {error_progress.model_dump_json()}\n\n"
    
    return StreamingResponse(
        generate_progress(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
        }
    )


@router.websocket("/ws/upload")
async def websocket_upload_endpoint(websocket: WebSocket):
    """WebSocket endpoint for file upload with real-time progress"""
    await websocket.accept()
    session_id = str(uuid.uuid4())
    websocket_connections[session_id] = websocket
    
    try:
        # Wait for upload metadata
        data = await websocket.receive_json()
        filename = data.get('filename')
        is_public = data.get('is_public', False)
        parent_id = data.get('parent_id')
        total_size = data.get('total_size', 0)
        
        if not filename:
            await websocket.send_json({
                'error': 'Filename is required'
            })
            return
            
        # Send ready signal
        await websocket.send_json({
            'status': 'ready',
            'session_id': session_id
        })
        
        # Receive file chunks
        uploaded_bytes = 0
        parent_path = ""
        
        # Get database session
        from app.database import SessionLocal
        db = SessionLocal()
        
        try:
            if parent_id:
                parent = FileService.get_file_by_id(db, parent_id)
                if parent:
                    parent_path = parent.path
            
            file_path = os.path.join(parent_path, filename)
            full_path = os.path.join(settings.UPLOAD_DIR, file_path)
            os.makedirs(os.path.dirname(full_path), exist_ok=True)
            
            with open(full_path, "wb") as buffer:
                while True:
                    message = await websocket.receive()
                    
                    if message['type'] == 'websocket.receive':
                        if 'bytes' in message:
                            # Received file chunk
                            chunk = message['bytes']
                            buffer.write(chunk)
                            uploaded_bytes += len(chunk)
                            
                            # Calculate and send progress
                            percentage = (uploaded_bytes / total_size) * 100 if total_size > 0 else 0
                            
                            progress = {
                                'filename': filename,
                                'uploaded_bytes': uploaded_bytes,
                                'total_bytes': total_size,
                                'percentage': round(percentage, 2),
                                'status': 'uploading'
                            }
                            
                            await websocket.send_json(progress)
                            
                        elif 'text' in message:
                            # Check for completion signal
                            text_data = json.loads(message['text'])
                            if text_data.get('action') == 'complete':
                                break
            
            # Save to database
            from app.models.file_model import FileItem
            db_file = FileItem(
                name=filename,
                path=file_path,
                size=uploaded_bytes,
                is_folder=False,
                is_public=is_public,
                parent_id=parent_id,
                mime_type=data.get('mime_type', 'application/octet-stream')
            )
            db.add(db_file)
            db.commit()
            db.refresh(db_file)
            
            # Send completion
            final_progress = {
                'filename': filename,
                'uploaded_bytes': uploaded_bytes,
                'total_bytes': total_size,
                'percentage': 100.0,
                'status': 'completed',
                'file_id': db_file.id
            }
            await websocket.send_json(final_progress)
            
        except Exception as e:
            # Send error
            error_progress = {
                'filename': filename,
                'uploaded_bytes': 0,
                'total_bytes': 0,
                'percentage': 0,
                'status': 'failed',
                'error': str(e)
            }
            await websocket.send_json(error_progress)
        finally:
            db.close()
            
    except WebSocketDisconnect:
        pass
    except Exception as e:
        try:
            await websocket.send_json({
                'error': str(e)
            })
        except:
            pass
    finally:
        if session_id in websocket_connections:
            del websocket_connections[session_id]


@router.post("/upload-websocket")
async def upload_file_websocket(
    session_id: str = Form(...),
    file: UploadFile = File(...),
    is_public: bool = Form(False),
    parent_id: Optional[int] = Form(None),
    db: Session = Depends(get_db)
):
    """
    Upload endpoint that works with WebSocket for progress tracking.
    This is used as a fallback for browsers that don't support binary WebSocket uploads.
    """
    if session_id not in websocket_connections:
        raise HTTPException(status_code=400, detail="Invalid session ID")
    
    websocket = websocket_connections[session_id]
    
    try:
        # Get file size
        file.file.seek(0, 2)
        total_size = file.file.tell()
        file.file.seek(0)
        
        # Determine parent path
        parent_path = ""
        if parent_id:
            parent = FileService.get_file_by_id(db, parent_id)
            if parent:
                parent_path = parent.path
        
        file_path = os.path.join(parent_path, file.filename)
        full_path = os.path.join(settings.UPLOAD_DIR, file_path)
        os.makedirs(os.path.dirname(full_path), exist_ok=True)
        
        uploaded_bytes = 0
        
        with open(full_path, "wb") as buffer:
            while True:
                chunk = await file.read(settings.CHUNK_SIZE)
                if not chunk:
                    break
                
                buffer.write(chunk)
                uploaded_bytes += len(chunk)
                
                # Calculate progress
                percentage = (uploaded_bytes / total_size) * 100 if total_size > 0 else 0
                
                progress = {
                    'filename': file.filename,
                    'uploaded_bytes': uploaded_bytes,
                    'total_bytes': total_size,
                    'percentage': round(percentage, 2),
                    'status': "uploading"
                }
                
                await websocket.send_json(progress)
                await asyncio.sleep(0.01)
        
        # Save to database
        from app.models.file_model import FileItem
        db_file = FileItem(
            name=file.filename,
            path=file_path,
            size=total_size,
            is_folder=False,
            is_public=is_public,
            parent_id=parent_id,
            mime_type=file.content_type
        )
        db.add(db_file)
        db.commit()
        db.refresh(db_file)
        
        # Final progress
        final_progress = {
            'filename': file.filename,
            'uploaded_bytes': total_size,
            'total_bytes': total_size,
            'percentage': 100.0,
            'status': "completed",
            'file_id': db_file.id
        }
        await websocket.send_json(final_progress)
        
        return {"message": "Upload completed", "file_id": db_file.id}
        
    except Exception as e:
        error_progress = {
            'filename': file.filename,
            'uploaded_bytes': 0,
            'total_bytes': 0,
            'percentage': 0,
            'status': "failed",
            'error': str(e)
        }
        try:
            await websocket.send_json(error_progress)
        except:
            pass
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/upload-socketio")
async def upload_file_socketio(
    session_id: str = Form(...),
    file: UploadFile = File(...),
    is_public: bool = Form(False),
    parent_id: Optional[int] = Form(None),
    db: Session = Depends(get_db)
):
    """
    Upload endpoint that works with Socket.IO for progress tracking.
    This is used as a fallback for browsers that don't support binary Socket.IO uploads.
    """
    from app.socketio_handlers import upload_sessions, get_socketio_instance
    
    if session_id not in upload_sessions:
        raise HTTPException(status_code=400, detail="Invalid session ID")
    
    session = upload_sessions[session_id]
    client_id = session.get('client_id')
    sio = get_socketio_instance()
    
    try:
        # Get file size
        file.file.seek(0, 2)
        total_size = file.file.tell()
        file.file.seek(0)
        
        # Update session with actual file size
        session['total_size'] = total_size
        
        # Determine parent path
        parent_path = ""
        if parent_id:
            parent = FileService.get_file_by_id(db, parent_id)
            if parent:
                parent_path = parent.path
        
        # Get unique filename to avoid duplicates
        unique_filename = get_unique_filename(db, file.filename, parent_path)
        file_path = os.path.join(parent_path, unique_filename)
        full_path = os.path.join(settings.UPLOAD_DIR, file_path)
        os.makedirs(os.path.dirname(full_path), exist_ok=True)
        
        uploaded_bytes = 0
        
        with open(full_path, "wb") as buffer:
            while True:
                chunk = await file.read(settings.CHUNK_SIZE)
                if not chunk:
                    break
                
                buffer.write(chunk)
                uploaded_bytes += len(chunk)
                
                # Calculate progress
                percentage = (uploaded_bytes / total_size) * 100 if total_size > 0 else 0
                
                progress = {
                    'filename': unique_filename,
                    'uploaded_bytes': uploaded_bytes,
                    'total_bytes': total_size,
                    'percentage': round(percentage, 2),
                    'status': "uploading"
                }
                
                # Send progress via Socket.IO
                if client_id and sio:
                    await sio.emit('upload:progress', progress, to=client_id)
                await asyncio.sleep(0.01)
        
        # Save to database with unique filename
        from app.models.file_model import FileItem
        try:
            db_file = FileItem(
                name=unique_filename,
                path=file_path,
                size=total_size,
                is_folder=False,
                is_public=is_public,
                parent_id=parent_id,
                mime_type=file.content_type
            )
            db.add(db_file)
            db.commit()
            db.refresh(db_file)
        except IntegrityError:
            # If still somehow duplicate, rollback and try again with a different name
            db.rollback()
            unique_filename = get_unique_filename(db, file.filename, parent_path)
            file_path = os.path.join(parent_path, unique_filename)
            
            db_file = FileItem(
                name=unique_filename,
                path=file_path,
                size=total_size,
                is_folder=False,
                is_public=is_public,
                parent_id=parent_id,
                mime_type=file.content_type
            )
            db.add(db_file)
            db.commit()
            db.refresh(db_file)
        
        # Final progress
        final_progress = {
            'filename': unique_filename,
            'uploaded_bytes': total_size,
            'total_bytes': total_size,
            'percentage': 100.0,
            'status': "completed",
            'file_id': db_file.id
        }
        
        # Send completion via Socket.IO
        if client_id and sio:
            await sio.emit('upload:completed', final_progress, to=client_id)
        
        # Clean up session
        if session_id in upload_sessions:
            del upload_sessions[session_id]
        
        return {"message": "Upload completed", "file_id": db_file.id}
        
    except Exception as e:
        error_progress = {
            'filename': file.filename,
            'uploaded_bytes': 0,
            'total_bytes': 0,
            'percentage': 0,
            'status': "failed",
            'error': str(e)
        }
        
        # Send error via Socket.IO
        if client_id and sio:
            await sio.emit('upload:error', error_progress, to=client_id)
        
        # Clean up session
        if session_id in upload_sessions:
            del upload_sessions[session_id]
            
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/", response_model=FileListResponse)
async def list_files(
    parent_id: Optional[int] = Query(None, description="Parent folder ID"),
    is_public: Optional[bool] = Query(None, description="Filter by public/private"),
    skip: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=1000),
    db: Session = Depends(get_db)
):
    """List files and folders"""
    items, total = FileService.list_items(db, parent_id, is_public, skip, limit)
    return FileListResponse(items=items, total=total)


@router.get("/{file_id}", response_model=FileItemResponse)
async def get_file_info(
    file_id: int,
    db: Session = Depends(get_db)
):
    """Get file or folder information by ID"""
    item = FileService.get_file_by_id(db, file_id)
    if not item:
        raise HTTPException(status_code=404, detail="File not found")
    return item


@router.get("/{file_id}/download")
async def download_file(
    file_id: int,
    db: Session = Depends(get_db)
):
    """Download a file"""
    item = FileService.get_file_by_id(db, file_id)
    if not item:
        raise HTTPException(status_code=404, detail="File not found")
    
    if item.is_folder:
        raise HTTPException(status_code=400, detail="Cannot download a folder")
    
    file_path = FileService.get_file_path(db, file_id)
    if not file_path or not os.path.exists(file_path):
        raise HTTPException(status_code=404, detail="File not found on disk")
    
    return FileResponse(
        path=file_path,
        filename=item.name,
        media_type=item.mime_type or "application/octet-stream"
    )


@router.delete("/{file_id}", status_code=204)
async def delete_file(
    file_id: int,
    db: Session = Depends(get_db)
):
    """Delete a file or folder (recursive for folders)"""
    success = FileService.delete_item(db, file_id)
    if not success:
        raise HTTPException(status_code=404, detail="File not found")
    return None


@router.patch("/{file_id}/visibility")
async def update_visibility(
    file_id: int,
    is_public: bool,
    db: Session = Depends(get_db)
):
    """Update file/folder visibility (public/private)"""
    item = FileService.get_file_by_id(db, file_id)
    if not item:
        raise HTTPException(status_code=404, detail="File not found")
    
    item.is_public = is_public
    db.commit()
    db.refresh(item)
    
    return {"message": "Visibility updated", "is_public": item.is_public}
