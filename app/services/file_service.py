import os
import shutil
from typing import List, Optional
from sqlalchemy.orm import Session
from fastapi import UploadFile
from app.models.file_model import FileItem
from app.schemas.file_schema import FolderCreate
from app.config import get_settings

settings = get_settings()


class FileService:
    @staticmethod
    def create_folder(db: Session, folder_data: FolderCreate) -> FileItem:
        """Create a new folder in the database and filesystem"""
        # Generate folder path
        parent_path = ""
        if folder_data.parent_id:
            parent = db.query(FileItem).filter(FileItem.id == folder_data.parent_id).first()
            if parent:
                parent_path = parent.path
        
        folder_path = os.path.join(parent_path, folder_data.name)
        full_path = os.path.join(settings.UPLOAD_DIR, folder_path)
        
        # Create physical folder
        os.makedirs(full_path, exist_ok=True)
        
        # Create database entry
        db_folder = FileItem(
            name=folder_data.name,
            path=folder_path,
            is_folder=True,
            is_public=folder_data.is_public,
            parent_id=folder_data.parent_id,
            size=0
        )
        db.add(db_folder)
        db.commit()
        db.refresh(db_folder)
        
        return db_folder

    @staticmethod
    def save_file(
        db: Session,
        file: UploadFile,
        is_public: bool = False,
        parent_id: Optional[int] = None
    ) -> FileItem:
        """Save uploaded file to filesystem and database"""
        # Determine parent path
        parent_path = ""
        if parent_id:
            parent = db.query(FileItem).filter(FileItem.id == parent_id).first()
            if parent:
                parent_path = parent.path
        
        file_path = os.path.join(parent_path, file.filename)
        full_path = os.path.join(settings.UPLOAD_DIR, file_path)
        
        # Ensure directory exists
        os.makedirs(os.path.dirname(full_path), exist_ok=True)
        
        # Save file
        file_size = 0
        with open(full_path, "wb") as buffer:
            shutil.copyfileobj(file.file, buffer)
            file_size = os.path.getsize(full_path)
        
        # Create database entry
        db_file = FileItem(
            name=file.filename,
            path=file_path,
            size=file_size,
            is_folder=False,
            is_public=is_public,
            parent_id=parent_id,
            mime_type=file.content_type
        )
        db.add(db_file)
        db.commit()
        db.refresh(db_file)
        
        return db_file

    @staticmethod
    def get_file_by_id(db: Session, file_id: int) -> Optional[FileItem]:
        """Get file or folder by ID"""
        return db.query(FileItem).filter(FileItem.id == file_id).first()

    @staticmethod
    def list_items(
        db: Session,
        parent_id: Optional[int] = None,
        is_public: Optional[bool] = None,
        skip: int = 0,
        limit: int = 100
    ) -> tuple[List[FileItem], int]:
        """List files and folders with optional filters"""
        query = db.query(FileItem)
        
        # Filter by parent
        if parent_id is not None:
            query = query.filter(FileItem.parent_id == parent_id)
        else:
            query = query.filter(FileItem.parent_id.is_(None))
        
        # Filter by public/private
        if is_public is not None:
            query = query.filter(FileItem.is_public == is_public)
        
        total = query.count()
        items = query.offset(skip).limit(limit).all()
        
        return items, total

    @staticmethod
    def delete_item(db: Session, file_id: int) -> bool:
        """Delete file or folder (recursively for folders)"""
        item = db.query(FileItem).filter(FileItem.id == file_id).first()
        if not item:
            return False
        
        full_path = os.path.join(settings.UPLOAD_DIR, item.path)
        
        # Delete from filesystem
        if item.is_folder:
            if os.path.exists(full_path):
                shutil.rmtree(full_path)
            # Delete all children from database
            FileService._delete_children(db, file_id)
        else:
            if os.path.exists(full_path):
                os.remove(full_path)
        
        # Delete from database
        db.delete(item)
        db.commit()
        
        return True

    @staticmethod
    def _delete_children(db: Session, parent_id: int):
        """Recursively delete all children of a folder"""
        children = db.query(FileItem).filter(FileItem.parent_id == parent_id).all()
        for child in children:
            if child.is_folder:
                FileService._delete_children(db, child.id)
            db.delete(child)

    @staticmethod
    def get_file_path(db: Session, file_id: int) -> Optional[str]:
        """Get full filesystem path for a file"""
        item = db.query(FileItem).filter(FileItem.id == file_id).first()
        if not item:
            return None
        return os.path.join(settings.UPLOAD_DIR, item.path)
