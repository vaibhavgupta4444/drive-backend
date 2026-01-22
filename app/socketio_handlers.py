import os
import uuid
import asyncio
import aiofiles
from typing import Dict, Any
import socketio
from sqlalchemy.orm import Session
from app.database import SessionLocal
from app.services import FileService
from app.config import get_settings

settings = get_settings()

# Store for active upload sessions
upload_sessions: Dict[str, Dict[str, Any]] = {}

# Global reference to the socketio server instance
_socketio_instance = None

def set_socketio_instance(sio):
    
    global _socketio_instance
    _socketio_instance = sio

def get_socketio_instance():
    
    return _socketio_instance

def setup_socketio_handlers(sio: socketio.AsyncServer):

    
    @sio.event
    async def connect(sid, environ, auth):
    
        print(f"Socket.IO client connected: {sid}")
        await sio.emit('connected', {'message': 'Connected to server'}, to=sid)
    
    @sio.event
    async def disconnect(sid):
        
        print(f"Socket.IO client disconnected: {sid}")
       
        sessions_to_remove = []
        for session_id, session in upload_sessions.items():
            if session.get('client_id') == sid:
                sessions_to_remove.append(session_id)
        
        for session_id in sessions_to_remove:
            del upload_sessions[session_id]
    
    @sio.event
    async def upload_start(sid, data):
        """Handle upload start request"""
        try:
            filename = data.get('filename')
            is_public = data.get('is_public', False)
            parent_id = data.get('parent_id')
            total_size = data.get('total_size', 0)
            mime_type = data.get('mime_type', 'application/octet-stream')
            
            if not filename:
                await sio.emit('upload:error', {'message': 'Filename is required'}, to=sid)
                return
            
            # Create upload session
            session_id = str(uuid.uuid4())
            upload_sessions[session_id] = {
                'client_id': sid,
                'filename': filename,
                'is_public': is_public,
                'parent_id': parent_id,
                'total_size': total_size,
                'mime_type': mime_type,
                'uploaded_bytes': 0,
                'file_handle': None,
                'file_path': None
            }
            
            # Determine file path
            db = SessionLocal()
            try:
                parent_path = ""
                if parent_id:
                    parent = FileService.get_file_by_id(db, parent_id)
                    if parent:
                        parent_path = parent.path
                
                file_path = os.path.join(parent_path, filename)
                full_path = os.path.join(settings.UPLOAD_DIR, file_path)
                os.makedirs(os.path.dirname(full_path), exist_ok=True)
                
                # Open file for writing
                file_handle = await aiofiles.open(full_path, 'wb')
                upload_sessions[session_id]['file_handle'] = file_handle
                upload_sessions[session_id]['file_path'] = file_path
                upload_sessions[session_id]['full_path'] = full_path
                upload_sessions[session_id]['db'] = db
                
                await sio.emit('upload:ready', {'session_id': session_id}, to=sid)
                
            except Exception as e:
                db.close()
                await sio.emit('upload:error', {'message': str(e)}, to=sid)
        
        except Exception as e:
            await sio.emit('upload:error', {'message': str(e)}, to=sid)
    
    @sio.event
    async def upload_chunk(sid, data):
        """Handle file chunk upload"""
        try:
            chunk_data = data.get('data')
            offset = data.get('offset', 0)
            
            # Find session for this client
            session = None
            session_id = None
            for s_id, s_data in upload_sessions.items():
                if s_data.get('client_id') == sid:
                    session = s_data
                    session_id = s_id
                    break
            
            if not session:
                await sio.emit('upload:error', {'message': 'No active upload session'}, to=sid)
                return
            
            file_handle = session['file_handle']
            if not file_handle:
                await sio.emit('upload:error', {'message': 'File not open for writing'}, to=sid)
                return
            
            # Write chunk
            await file_handle.write(chunk_data)
            session['uploaded_bytes'] += len(chunk_data)
            
            # Calculate progress
            percentage = (session['uploaded_bytes'] / session['total_size']) * 100 if session['total_size'] > 0 else 0
            
            # Send progress update
            progress_data = {
                'filename': session['filename'],
                'uploaded_bytes': session['uploaded_bytes'],
                'total_bytes': session['total_size'],
                'percentage': round(percentage, 2),
                'status': 'uploading'
            }
            await sio.emit('upload:progress', progress_data, to=sid)
            
        except Exception as e:
            await sio.emit('upload:error', {'message': str(e)}, to=sid)
    
    @sio.event
    async def upload_complete(sid, data=None):
        """Handle upload completion"""
        try:
            # Find session for this client
            session = None
            session_id = None
            for s_id, s_data in upload_sessions.items():
                if s_data.get('client_id') == sid:
                    session = s_data
                    session_id = s_id
                    break
            
            if not session:
                await sio.emit('upload:error', {'message': 'No active upload session'}, to=sid)
                return
            
            # Close file handle
            file_handle = session['file_handle']
            if file_handle:
                await file_handle.close()
            
            # Save to database
            db = session['db']
            try:
                from app.models.file_model import FileItem
                db_file = FileItem(
                    name=session['filename'],
                    path=session['file_path'],
                    size=session['uploaded_bytes'],
                    is_folder=False,
                    is_public=session['is_public'],
                    parent_id=session['parent_id'],
                    mime_type=session['mime_type']
                )
                db.add(db_file)
                db.commit()
                db.refresh(db_file)
                
                # Send completion
                completion_data = {
                    'filename': session['filename'],
                    'total_bytes': session['uploaded_bytes'],
                    'file_id': db_file.id,
                    'status': 'completed'
                }
                await sio.emit('upload:completed', completion_data, to=sid)
                
            except Exception as e:
                await sio.emit('upload:error', {'message': str(e)}, to=sid)
            finally:
                db.close()
            
            # Clean up session
            if session_id:
                del upload_sessions[session_id]
                
        except Exception as e:
            await sio.emit('upload:error', {'message': str(e)}, to=sid)
    
    @sio.on('upload:session')
    async def handle_upload_session(sid, data):
        """Handle upload session request for fallback method"""
        print(f"EMITTING SESSION for client {sid}")
        print(f"Session data: {data}")
        try:
            filename = data.get('filename')
            is_public = data.get('is_public', False)
            parent_id = data.get('parent_id')
            total_size = data.get('total_size', 0)
            mime_type = data.get('mime_type', 'application/octet-stream')
            
            if not filename:
                await sio.emit('upload:error', {'message': 'Filename is required'}, to=sid)
                return
            
            # Create upload session
            session_id = str(uuid.uuid4())
            upload_sessions[session_id] = {
                'client_id': sid,
                'filename': filename,
                'is_public': is_public,
                'parent_id': parent_id,
                'total_size': total_size,
                'mime_type': mime_type,
                'uploaded_bytes': 0
            }
            
            print(f"Created session {session_id} for {filename}")
            await sio.emit('upload:session:ready', {'session_id': session_id}, to=sid)
            
        except Exception as e:
            print(f"Error in upload session: {e}")
            await sio.emit('upload:error', {'message': str(e)}, to=sid)
    
    @sio.on('delete:file')
    async def handle_delete_file(sid, data):
        """Handle file deletion request"""
        print(f"DELETE FILE request from client {sid}")
        print(f"Delete data: {data}")
        try:
            file_id = data.get('file_id')
            
            if not file_id:
                await sio.emit('delete:error', {'message': 'File ID is required'}, to=sid)
                return
            
            # Get database session
            db = SessionLocal()
            try:
                # Get file info first
                file_item = FileService.get_file_by_id(db, file_id)
                if not file_item:
                    await sio.emit('delete:error', {'message': 'File not found'}, to=sid)
                    return
                
                # Delete the file/folder
                success = FileService.delete_item(db, file_id)
                
                if success:
                    await sio.emit('delete:success', {
                        'file_id': file_id,
                        'filename': file_item.name,
                        'message': f'{"Folder" if file_item.is_folder else "File"} deleted successfully'
                    }, to=sid)
                else:
                    await sio.emit('delete:error', {'message': 'Failed to delete file'}, to=sid)
                    
            except Exception as e:
                print(f"Error deleting file: {e}")
                await sio.emit('delete:error', {'message': str(e)}, to=sid)
            finally:
                db.close()
                
        except Exception as e:
            print(f"Error in delete file: {e}")
            await sio.emit('delete:error', {'message': str(e)}, to=sid)
    
    @sio.on('delete:folder')
    async def handle_delete_folder(sid, data):
        """Handle folder deletion request (recursive)"""
        print(f"DELETE FOLDER request from client {sid}")
        print(f"Delete folder data: {data}")
        try:
            folder_id = data.get('folder_id')
            
            if not folder_id:
                await sio.emit('delete:error', {'message': 'Folder ID is required'}, to=sid)
                return
            
            # Get database session
            db = SessionLocal()
            try:
                # Get folder info first
                folder_item = FileService.get_file_by_id(db, folder_id)
                if not folder_item:
                    await sio.emit('delete:error', {'message': 'Folder not found'}, to=sid)
                    return
                
                if not folder_item.is_folder:
                    await sio.emit('delete:error', {'message': 'Item is not a folder'}, to=sid)
                    return
                
                # Delete the folder recursively
                success = FileService.delete_item(db, folder_id)
                
                if success:
                    await sio.emit('delete:success', {
                        'folder_id': folder_id,
                        'foldername': folder_item.name,
                        'message': f'Folder "{folder_item.name}" deleted successfully'
                    }, to=sid)
                else:
                    await sio.emit('delete:error', {'message': 'Failed to delete folder'}, to=sid)
                    
            except Exception as e:
                print(f"Error deleting folder: {e}")
                await sio.emit('delete:error', {'message': str(e)}, to=sid)
            finally:
                db.close()
                
        except Exception as e:
            print(f"Error in delete folder: {e}")
            await sio.emit('delete:error', {'message': str(e)}, to=sid)
    
    @sio.on('delete:multiple')
    async def handle_delete_multiple(sid, data):
        """Handle multiple files/folders deletion request"""
        print(f"DELETE MULTIPLE request from client {sid}")
        print(f"Delete multiple data: {data}")
        try:
            file_ids = data.get('file_ids', [])
            
            if not file_ids or not isinstance(file_ids, list):
                await sio.emit('delete:error', {'message': 'File IDs array is required'}, to=sid)
                return
            
            # Get database session
            db = SessionLocal()
            deleted_items = []
            failed_items = []
            
            try:
                for file_id in file_ids:
                    try:
                      
                        file_item = FileService.get_file_by_id(db, file_id)
                        if not file_item:
                            failed_items.append({
                                'file_id': file_id,
                                'error': 'File not found'
                            })
                            continue
                        
                        # Delete the file/folder
                        success = FileService.delete_item(db, file_id)
                        
                        if success:
                            deleted_items.append({
                                'file_id': file_id,
                                'filename': file_item.name,
                                'is_folder': file_item.is_folder
                            })
                        else:
                            failed_items.append({
                                'file_id': file_id,
                                'filename': file_item.name,
                                'error': 'Failed to delete'
                            })
                            
                    except Exception as e:
                        failed_items.append({
                            'file_id': file_id,
                            'error': str(e)
                        })
                
                # Send response
                await sio.emit('delete:multiple:complete', {
                    'deleted_count': len(deleted_items),
                    'failed_count': len(failed_items),
                    'deleted_items': deleted_items,
                    'failed_items': failed_items,
                    'message': f'Deleted {len(deleted_items)} items, {len(failed_items)} failed'
                }, to=sid)
                    
            except Exception as e:
                print(f"Error in bulk delete: {e}")
                await sio.emit('delete:error', {'message': str(e)}, to=sid)
            finally:
                db.close()
                
        except Exception as e:
            print(f"Error in delete multiple: {e}")
            await sio.emit('delete:error', {'message': str(e)}, to=sid)

async def send_upload_progress(session_id: str, progress_data: Dict[str, Any]):
    if session_id in upload_sessions:
        session = upload_sessions[session_id]
        client_id = session.get('client_id')
        if client_id:
            session['last_progress'] = progress_data