from pydantic import BaseModel, Field
from typing import Optional, List
from datetime import datetime


class FileItemBase(BaseModel):
    name: str
    is_folder: bool = False
    is_public: bool = False
    parent_id: Optional[int] = None


class FileItemCreate(FileItemBase):
    pass


class FolderCreate(BaseModel):
    name: str
    is_public: bool = False
    parent_id: Optional[int] = None


class FileUploadResponse(BaseModel):
    id: int
    name: str
    path: str
    size: int
    is_folder: bool
    is_public: bool
    mime_type: Optional[str]
    created_at: datetime
    
    class Config:
        from_attributes = True


class FileItemResponse(BaseModel):
    id: int
    name: str
    path: str
    size: int
    is_folder: bool
    is_public: bool
    parent_id: Optional[int]
    mime_type: Optional[str]
    created_at: datetime
    updated_at: Optional[datetime]
    
    class Config:
        from_attributes = True


class FileListResponse(BaseModel):
    items: List[FileItemResponse]
    total: int


class UploadProgress(BaseModel):
    filename: str
    uploaded_bytes: int
    total_bytes: int
    percentage: float
    status: str  # "uploading", "completed", "failed"
