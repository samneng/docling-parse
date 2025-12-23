from fastapi import FastAPI
from pydantic import BaseModel
import httpx
import tempfile
from docling.document_converter import DocumentConverter
from fastapi.middleware.cors import CORSMiddleware
from typing import Optional
import os
import asyncio

app = FastAPI()

# =========================
# CORS
# =========================
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # change in production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

converter = DocumentConverter()

# =========================
# Supported file types
# =========================
SUPPORTED_EXTENSIONS = {".pdf", ".pptx", ".docx", ".xlsx", ".md", ".txt"}

MIME_EXTENSION_MAP = {
    "application/pdf": ".pdf",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": ".docx",
    "application/vnd.openxmlformats-officedocument.presentationml.presentation": ".pptx",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": ".xlsx",
    "text/markdown": ".md",
    "text/plain": ".txt",
}

MAX_FILE_MB = 500
MAX_FILE_BYTES = MAX_FILE_MB * 1024 * 1024  # 500MB
DOWNLOAD_CHUNK_SIZE = 8 * 1024 * 1024  # 8MB chunks for better performance
DOWNLOAD_TIMEOUT = 300  # 5 minutes timeout for large files


def get_extension_from_filename(filename: str) -> Optional[str]:
    if not filename or "." not in filename:
        return None
    return os.path.splitext(filename)[-1].lower()


# =========================
# Request Model
# =========================
class ConvertRequest(BaseModel):
    fileUrl: str


# =========================
# Main Endpoint
# =========================
@app.post("/api/extract")
async def convert(data: ConvertRequest):
    fileUrl = data.fileUrl.strip()
    tmp_path = None
    ext = None

    try:
        # ============================================
        # 1. DOWNLOAD FILE WITH STREAM + SIZE CHECK
        # ============================================
        timeout = httpx.Timeout(DOWNLOAD_TIMEOUT, connect=30.0)

        async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
            try:
                async with client.stream("GET", fileUrl) as response:
                    if response.status_code != 200:
                        return {"error": f"Cannot download file. Status: {response.status_code}"}

                    # ---- Check Content-Length header (if exists) ----
                    content_length = response.headers.get("Content-Length")
                    if content_length:
                        size = int(content_length)
                        if size > MAX_FILE_BYTES:
                            return {
                                "error": f"File too large ({size/1024/1024:.2f} MB). Limit is {MAX_FILE_MB} MB."
                            }

                    # ============================================
                    # 2. Detect File Extension
                    # ============================================
                    ext = get_extension_from_filename(fileUrl)

                    if not ext or ext not in SUPPORTED_EXTENSIONS:
                        content_type = response.headers.get("Content-Type", "").split(";")[0]
                        ext = MIME_EXTENSION_MAP.get(content_type)

                    if not ext or ext not in SUPPORTED_EXTENSIONS:
                        return {
                            "error": f"Unsupported or unknown file type (Content-Type={response.headers.get('Content-Type')})"
                        }

                    # ============================================
                    # 3. WRITE FILE TO DISK WITH SIZE CHECK
                    # ============================================
                    downloaded_bytes = 0

                    try:
                        with tempfile.NamedTemporaryFile(delete=False, suffix=ext) as tmp:
                            tmp_path = tmp.name

                            async for chunk in response.aiter_bytes(chunk_size=DOWNLOAD_CHUNK_SIZE):
                                if chunk:
                                    downloaded_bytes += len(chunk)

                                    # abort if exceeds limit
                                    if downloaded_bytes > MAX_FILE_BYTES:
                                        tmp.close()
                                        if os.path.exists(tmp_path):
                                            os.remove(tmp_path)
                                        return {
                                            "error": f"File exceeds size limit ({downloaded_bytes/1024/1024:.2f} MB > {MAX_FILE_MB} MB)"
                                        }

                                    tmp.write(chunk)
                                    # Flush periodically to ensure data is written (every 32MB)
                                    if downloaded_bytes % (DOWNLOAD_CHUNK_SIZE * 4) == 0:
                                        tmp.flush()
                                        os.fsync(tmp.fileno())

                    except asyncio.TimeoutError:
                        if tmp_path and os.path.exists(tmp_path):
                            os.remove(tmp_path)
                        return {"error": "File download timed out"}
                    except Exception as e:
                        if tmp_path and os.path.exists(tmp_path):
                            os.remove(tmp_path)
                        return {"error": f"Failed to write file: {str(e)}"}

            except httpx.TimeoutException:
                if tmp_path and os.path.exists(tmp_path):
                    os.remove(tmp_path)
                return {"error": "File download timed out"}
            except httpx.RequestError as e:
                if tmp_path and os.path.exists(tmp_path):
                    os.remove(tmp_path)
                return {"error": f"Failed to connect: {str(e)}"}
        # ============================================
        # 4A. HANDLE TXT FILE SEPARATELY
        # ============================================
        if ext == ".txt":
            try:
                # For large text files, read in chunks to avoid memory issues
                text_parts = []
                with open(tmp_path, "r", encoding="utf-8", errors="ignore") as f:
                    while True:
                        chunk = f.read(10 * 1024 * 1024)  # 10MB chunks
                        if not chunk:
                            break
                        text_parts.append(chunk)
                text = "".join(text_parts)
                return {"text": text}
            finally:
                try:
                    if tmp_path and os.path.exists(tmp_path):
                        os.remove(tmp_path)
                except:
                    pass

        # ============================================
        # 4. PROCESS WITH DOCLING
        # ============================================
        try:
            # Run docling conversion in thread pool to avoid blocking
            loop = asyncio.get_event_loop()
            result = await loop.run_in_executor(None, converter.convert, tmp_path)
            doc = result.document

            if not hasattr(doc, "export_to_markdown"):
                return {"error": "Docling failed to parse document"}

            markdown = doc.export_to_markdown()

        except Exception as e:
            return {"error": f"Docling conversion failed: {str(e)}"}
        finally:
            # ============================================
            # 5. CLEAN UP TEMP FILE
            # ============================================
            try:
                if tmp_path and os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except:
                pass

        # ============================================
        # 6. SUCCESS RESPONSE
        # ============================================
        return {"text": markdown}

    except Exception as e:
        # Ensure cleanup on any unexpected error
        try:
            if tmp_path and os.path.exists(tmp_path):
                os.remove(tmp_path)
        except:
            pass
        return {"error": f"Server error: {str(e)}"}


# =========================
# Dev Server
# =========================
if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app:app", host="0.0.0.0", port=8000, reload=True)
