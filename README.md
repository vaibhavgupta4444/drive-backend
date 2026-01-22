# G-Drive Backend API

A modular FastAPI backend for file and folder management with PostgreSQL.

## Features

- 📁 Upload files and folders
- 🔒 Public/Private file visibility
- 📊 Real-time upload progress tracking
- 🗑️ Delete files and folders (recursive)
- 📋 List and filter files
- ⬇️ Download files
- 🔄 Hierarchical folder structure

## Project Structure

```
backend/
├── app/
│   ├── main.py              # FastAPI application entry point
│   ├── config.py            # Configuration settings
│   ├── database/            # Database configuration
│   │   ├── __init__.py
│   │   └── database.py
│   ├── models/              # SQLAlchemy models
│   │   ├── __init__.py
│   │   └── file_model.py
│   ├── schemas/             # Pydantic schemas
│   │   ├── __init__.py
│   │   └── file_schema.py
│   ├── services/            # Business logic
│   │   ├── __init__.py
│   │   └── file_service.py
│   └── routes/              # API routes
│       ├── __init__.py
│       └── file_routes.py
├── requirements.txt
├── .env.example
└── README.md
```

## Setup

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Configure PostgreSQL

Install PostgreSQL and create a database:

```sql
CREATE DATABASE gdrive;
```

### 3. Environment Variables

Create a `.env` file from `.env.example`:

```bash
cp .env.example .env
```

Update the database URL and other settings as needed.

### 4. Run the Application

```bash
cd backend
uvicorn app.main:app --reload
```

The API will be available at `http://localhost:8000`

API documentation: `http://localhost:8000/docs`

## API Endpoints

### Folders

- **POST** `/api/files/folders` - Create a new folder
- **GET** `/api/files/` - List files and folders
- **GET** `/api/files/{file_id}` - Get file/folder details
- **DELETE** `/api/files/{file_id}` - Delete file/folder

### Files

- **POST** `/api/files/upload` - Upload a file (basic)
- **POST** `/api/files/upload-chunked` - Upload with progress tracking (Server-Sent Events)
- **GET** `/api/files/{file_id}/download` - Download a file
- **PATCH** `/api/files/{file_id}/visibility` - Update public/private status

## Upload Progress Tracking

The `/api/files/upload-chunked` endpoint provides real-time progress updates using Server-Sent Events (SSE):

```javascript
const formData = new FormData();
formData.append('file', file);
formData.append('is_public', 'false');

const eventSource = new EventSource('/api/files/upload-chunked');
eventSource.onmessage = (event) => {
  const progress = JSON.parse(event.data);
  console.log(`${progress.percentage}% uploaded`);
};
```

## Database Schema

### FileItem Model

- `id`: Primary key
- `name`: File/folder name
- `path`: Relative path from upload directory
- `size`: File size in bytes
- `is_folder`: Boolean flag
- `is_public`: Public/private visibility
- `parent_id`: Foreign key to parent folder
- `mime_type`: File MIME type
- `created_at`: Creation timestamp
- `updated_at`: Last update timestamp

## Configuration

Edit `app/config.py` or use environment variables:

- `DATABASE_URL`: PostgreSQL connection string
- `UPLOAD_DIR`: Directory for file storage
- `MAX_FILE_SIZE`: Maximum file size (default: 100MB)
- `CHUNK_SIZE`: Chunk size for progress tracking (default: 1MB)
