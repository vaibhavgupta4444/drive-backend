from sqlalchemy import Column, Integer, String, Boolean, DateTime, BigInteger, ForeignKey
from sqlalchemy.orm import relationship
from sqlalchemy.sql import func
from app.database.database import Base


class FileItem(Base):
    __tablename__ = "file_items"

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, nullable=False)
    path = Column(String, nullable=False, unique=True)
    size = Column(BigInteger, default=0)
    is_folder = Column(Boolean, default=False)
    is_public = Column(Boolean, default=False)
    parent_id = Column(Integer, ForeignKey("file_items.id"), nullable=True)
    mime_type = Column(String, nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), onupdate=func.now())
    
    # Self-referential relationship for folder hierarchy
    parent = relationship("FileItem", remote_side=[id], backref="children")

    def __repr__(self):
        return f"<FileItem(name={self.name}, is_folder={self.is_folder})>"
