import os
import re
import sys
import time
import shutil
import secrets
import inspect
import tempfile
import threading
import traceback
import subprocess
import logging
import asyncio

from functools import lru_cache
from pathlib import Path
from datetime import datetime, timezone
from typing import Optional

import instaloader
from instaloader.exceptions import (
    InstaloaderException,
    ConnectionException,
    TooManyRequestsException,
    LoginRequiredException,
    ProfileNotExistsException,
    QueryReturnedNotFoundException,
    BadResponseException,
)

from fastapi import FastAPI, Header, HTTPException, Depends, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field


# --------------------------------------------------
# LOGGING (configured first so config errors are logged)
# --------------------------------------------------

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    stream=sys.stdout,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)

logger = logging.getLogger("instagram_scraper")


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

API_KEY = os.getenv("API_KEY", "").strip()
REQUESTED_MEDIA_DIR = Path(os.getenv("MEDIA_DIR", "/data"))

MAX_POST_LIMIT = int(os.getenv("MAX_POST_LIMIT", "20"))
SCRAPE_TIMEOUT = int(os.getenv("SCRAPE_TIMEOUT", "600"))
REELS_TIMEOUT = int(os.getenv("REELS_TIMEOUT", "900"))

# Per-HTTP-request timeout used by Instaloader itself (seconds).
INSTA_REQUEST_TIMEOUT = int(os.getenv("INSTA_REQUEST_TIMEOUT", "60"))

if not API_KEY or len(API_KEY) < 4:
    raise RuntimeError("API_KEY must be configured with at least 4 characters")

if MAX_POST_LIMIT < 1 or MAX_POST_LIMIT > 100:
    raise RuntimeError("MAX_POST_LIMIT must be between 1 and 100")

if SCRAPE_TIMEOUT < 30 or REELS_TIMEOUT < 30:
    raise RuntimeError("Timeout values must be at least 30 seconds")

if INSTA_REQUEST_TIMEOUT < 5:
    raise RuntimeError("INSTA_REQUEST_TIMEOUT must be at least 5 seconds")


def resolve_media_dir(requested: Path) -> Path:
    """
    Create the media directory and prove it is writable.
    If it is not, fall back to a temp dir so the service still boots
    and /debug/selftest can report exactly what went wrong.
    """
    try:
        requested.mkdir(parents=True, exist_ok=True)
        probe = requested / ".write_probe"
        probe.write_text("ok")
        probe.unlink()
        return requested.resolve()
    except Exception:
        logger.exception(
            "MEDIA_DIR %s is not usable; falling back to a temp directory",
            requested,
        )
        fallback = Path(tempfile.gettempdir()) / "media"
        fallback.mkdir(parents=True, exist_ok=True)
        logger.warning("Using fallback media directory: %s", fallback)
        return fallback.resolve()


MEDIA_DIR = resolve_media_dir(REQUESTED_MEDIA_DIR)

SCRAPE_LOCK = threading.Lock()

# Does the installed Instaloader accept request_timeout?
_LOADER_PARAMS = inspect.signature(instaloader.Instaloader.__init__).parameters
LOADER_SUPPORTS_REQUEST_TIMEOUT = "request_timeout" in _LOADER_PARAMS


# --------------------------------------------------
# FASTAPI APPLICATION
# --------------------------------------------------

app = FastAPI(
    title="Instagram Scrape API",
    description="Self-hosted public Instagram profile and media API",
    version="1.2.0",
    docs_url="/docs",
    redoc_url="/redoc",
)


# --------------------------------------------------
# DIAGNOSTIC MIDDLEWARE AND GLOBAL ERROR HANDLER
# --------------------------------------------------

@app.middleware("http")
async def log_requests(request: Request, call_next):
    start = time.monotonic()
    logger.info("-> %s %s", request.method, request.url.path)
    try:
        response = await call_next(request)
    except Exception:
        logger.error(
            "!! %s %s raised after %.2fs",
            request.method,
            request.url.path,
            time.monotonic() - start,
        )
        raise
    logger.info(
        "<- %s %s %s (%.2fs)",
        response.status_code,
        request.method,
        request.url.path,
        time.monotonic() - start,
    )
    return response


@app.exception_handler(Exception)
async def unhandled_exception_handler(request: Request, exc: Exception):
    """
    Anything that reaches here is a genuine bug (not a mapped Instagram error).
    The full traceback goes to the Railway logs.
    """
    logger.error(
        "UNHANDLED %s %s\n%s",
        request.method,
        request.url.path,
        traceback.format_exc(),
    )
    return JSONResponse(
        status_code=500,
        content={
            "error": type(exc).__name__,
            "detail": str(exc)[:300],
            "path": request.url.path,
        },
    )


# --------------------------------------------------
# REQUEST MODELS
# --------------------------------------------------

class ScrapeRequest(BaseModel):
    username: str = Field(..., min_length=1, max_length=30)
    limit: int = Field(default=10, ge=1, le=100)
    download_videos: bool = True


class ReelsRequest(BaseModel):
    username: str = Field(..., min_length=1, max_length=30)


# --------------------------------------------------
# AUTHENTICATION
# --------------------------------------------------

def verify_api_key(x_api_key: Optional[str] = Header(default=None)):
    if not x_api_key:
        raise HTTPException(status_code=401, detail="Missing API key")

    # Compare as bytes: compare_digest raises TypeError on non-ASCII str,
    # which would otherwise surface as a 500 before any endpoint code runs.
    if not secrets.compare_digest(
        API_KEY.encode("utf-8"),
        x_api_key.strip().encode("utf-8"),
    ):
        raise HTTPException(status_code=403, detail="Invalid API key")

    return True


# --------------------------------------------------
# INPUT VALIDATION AND FILESYSTEM HELPERS
# --------------------------------------------------

def validate_username(username: str) -> str:
    username = username.strip().lstrip("@")

    if not re.fullmatch(r"[A-Za-z0-9._]{1,30}", username):
        raise HTTPException(status_code=400, detail="Invalid Instagram username")

    return username


def fs_error(action: str, path: Path, exc: Exception) -> HTTPException:
    """Log a filesystem failure with traceback and return a clear 500."""
    logger.exception("Filesystem error while %s: %s", action, path)
    return HTTPException(
        status_code=500,
        detail=f"Filesystem error while {action} ({type(exc).__name__}: {str(exc)[:200]})",
    )


def get_user_folder(username: str, subfolder: str = "") -> Path:
    try:
        folder = (MEDIA_DIR / username / subfolder).resolve()
    except (OSError, RuntimeError) as exc:
        raise fs_error("resolving media folder", MEDIA_DIR / username, exc)

    if folder != MEDIA_DIR and MEDIA_DIR not in folder.parents:
        raise HTTPException(status_code=400, detail="Invalid media directory")

    try:
        folder.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise fs_error("creating media folder", folder, exc)

    return folder


def get_files(folder: Path):
    files = []

    try:
        paths = list(folder.rglob("*"))
    except OSError as exc:
        raise fs_error("listing media folder", folder, exc)

    for path in paths:
        try:
            if path.is_file():
                files.append({
                    "name": path.name,
                    "path": str(path),
                    "size_bytes": path.stat().st_size,
                })
        except OSError:
            logger.exception("Could not read file information: %s", path)

    return files


# --------------------------------------------------
# INSTALOADER CONFIGURATION
# --------------------------------------------------

def create_loader() -> instaloader.Instaloader:
    kwargs = dict(
        quiet=True,
        download_pictures=False,
        download_videos=True,
        download_video_thumbnails=False,
        download_geotags=False,
        download_comments=False,
        save_metadata=False,
        compress_json=False,
        max_connection_attempts=2,
    )

    if LOADER_SUPPORTS_REQUEST_TIMEOUT:
        kwargs["request_timeout"] = float(INSTA_REQUEST_TIMEOUT)
    else:
        logger.warning(
            "Installed Instaloader has no request_timeout parameter; "
            "upgrade with: pip install -U instaloader"
        )

    try:
        return instaloader.Instaloader(**kwargs)
    except OSError as exc:
        # Instaloader touches its config/session directories on init
        logger.exception("Instaloader could not initialise")
        raise HTTPException(
            status_code=500,
            detail=f"Instaloader init failed ({type(exc).__name__}: {str(exc)[:200]})",
        )


@lru_cache(maxsize=1)
def cli_help_text() -> str:
    """Help output of the installed Instaloader CLI (cached)."""
    try:
        completed = subprocess.run(
            [sys.executable, "-m", "instaloader", "--help"],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        return (completed.stdout or "") + (completed.stderr or "")
    except Exception:
        logger.exception("Could not read Instaloader CLI help")
        return ""


def cli_supports(flag: str) -> bool:
    return flag in cli_help_text()


def map_instaloader_error(exc: Exception) -> HTTPException:
    """Translate known Instagram failures into meaningful status codes."""
    logger.warning("Instagram error: %s: %s", type(exc).__name__, exc)

    if isinstance(exc, TooManyRequestsException):
        return HTTPException(429, f"Instagram rate limit hit: {str(exc)[:300]}")
    if isinstance(exc, (ProfileNotExistsException, QueryReturnedNotFoundException)):
        return HTTPException(404, f"Not found on Instagram: {str(exc)[:300]}")
    if isinstance(exc, LoginRequiredException):
        return HTTPException(403, f"Instagram requires login for this request: {str(exc)[:300]}")
    if isinstance(exc, (ConnectionException, BadResponseException)):
        return HTTPException(502, f"Instagram connection error: {str(exc)[:300]}")
    return HTTPException(502, f"Instagram error ({type(exc).__name__}): {str(exc)[:300]}")


# --------------------------------------------------
# HEALTH CHECK
# --------------------------------------------------

@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": "instagram-scraper",
        "version": "1.2.0",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


# --------------------------------------------------
# DEBUG SELF TEST
# --------------------------------------------------

def _selftest_sync() -> dict:
    checks = {}

    # --- Environment ---
    checks["environment"] = {
        "python": sys.version.split()[0],
        "instaloader_version": getattr(instaloader, "__version__", "unknown"),
        "uid": os.getuid() if hasattr(os, "getuid") else None,
        "cwd": os.getcwd(),
        "home": os.getenv("HOME"),
        "port_env": os.getenv("PORT"),
        "railway_environment": os.getenv("RAILWAY_ENVIRONMENT"),
    }

    # --- Media directory ---
    media = {
        "configured": str(REQUESTED_MEDIA_DIR),
        "active": str(MEDIA_DIR),
        "using_fallback": MEDIA_DIR != REQUESTED_MEDIA_DIR.resolve(),
        "exists": MEDIA_DIR.exists(),
        "is_mount_point": os.path.ismount(MEDIA_DIR),
        "os_access_write": os.access(MEDIA_DIR, os.W_OK),
    }
    try:
        probe = MEDIA_DIR / f".selftest_{secrets.token_hex(4)}"
        probe.write_text("selftest")
        media["read_back_ok"] = probe.read_text() == "selftest"
        probe.unlink()
        media["writable"] = True
    except Exception as exc:
        logger.exception("Selftest: media directory write failed")
        media["writable"] = False
        media["error"] = f"{type(exc).__name__}: {str(exc)[:200]}"
    try:
        usage = shutil.disk_usage(MEDIA_DIR)
        media["disk_free_mb"] = round(usage.free / 1024 / 1024, 1)
        media["disk_total_mb"] = round(usage.total / 1024 / 1024, 1)
    except Exception as exc:
        media["disk_error"] = f"{type(exc).__name__}: {str(exc)[:200]}"
    checks["media_dir"] = media

    # --- Instaloader library + CLI ---
    loader_check = {
        "module_importable": True,
        "supports_request_timeout": LOADER_SUPPORTS_REQUEST_TIMEOUT,
        "request_timeout_seconds": INSTA_REQUEST_TIMEOUT,
        "cli_on_path": shutil.which("instaloader"),
    }
    try:
        create_loader()
        loader_check["loader_created"] = True
    except Exception as exc:
        loader_check["loader_created"] = False
        loader_check["loader_error"] = f"{type(exc).__name__}: {str(exc)[:200]}"
    try:
        completed = subprocess.run(
            [sys.executable, "-m", "instaloader", "--version"],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        loader_check["cli_version_output"] = (completed.stdout or completed.stderr).strip()[:200]
        loader_check["cli_returncode"] = completed.returncode
        loader_check["cli_supports_reels_flag"] = cli_supports("--reels")
        loader_check["cli_supports_request_timeout_flag"] = cli_supports("--request-timeout")
    except Exception as exc:
        logger.exception("Selftest: Instaloader CLI check failed")
        loader_check["cli_error"] = f"{type(exc).__name__}: {str(exc)[:200]}"
    checks["instaloader"] = loader_check

    # --- Config sanity ---
    checks["config"] = {
        "api_key_length": len(API_KEY),
        "api_key_ascii_only": API_KEY.isascii(),
        "max_post_limit": MAX_POST_LIMIT,
        "scrape_timeout": SCRAPE_TIMEOUT,
        "reels_timeout": REELS_TIMEOUT,
        "scrape_lock_held": SCRAPE_LOCK.locked(),
    }

    return checks


def _probe_instagram_sync(username: str) -> dict:
    started = time.monotonic()
    try:
        loader = create_loader()
        profile = instaloader.Profile.from_username(loader.context, username)
        return {
            "ok": True,
            "username": profile.username,
            "followers": profile.followers,
            "seconds": round(time.monotonic() - started, 2),
        }
    except Exception as exc:
        logger.exception("Selftest: Instagram probe failed")
        return {
            "ok": False,
            "error_type": type(exc).__name__,
            "error": str(exc)[:300],
            "seconds": round(time.monotonic() - started, 2),
        }


@app.get("/debug/selftest", dependencies=[Depends(verify_api_key)])
async def debug_selftest(probe_instagram: bool = False, username: str = "instagram"):
    """
    Checks media directory writability, Instaloader availability and config.
    Add ?probe_instagram=true to also test a live Instagram request
    (shows whether Railway's IP is being blocked).
    """
    report = await asyncio.to_thread(_selftest_sync)

    if probe_instagram:
        username = validate_username(username)
        try:
            report["instagram_probe"] = await asyncio.wait_for(
                asyncio.to_thread(_probe_instagram_sync, username),
                timeout=INSTA_REQUEST_TIMEOUT + 30,
            )
        except asyncio.TimeoutError:
            report["instagram_probe"] = {"ok": False, "error": "probe timed out"}

    report["overall_ok"] = bool(
        report["media_dir"].get("writable")
        and report["instaloader"].get("loader_created")
        and (not probe_instagram or report["instagram_probe"].get("ok"))
    )
    report["timestamp"] = datetime.now(timezone.utc).isoformat()

    logger.info("Selftest result: overall_ok=%s", report["overall_ok"])
    return report


# --------------------------------------------------
# PROFILE SCRAPER WORKER
# --------------------------------------------------

def run_profile_scrape(body: ScrapeRequest, username: str):
    acquired = SCRAPE_LOCK.acquire(blocking=False)

    if not acquired:
        raise HTTPException(status_code=429, detail="Another scraping job is running")

    try:
        limit = min(body.limit, MAX_POST_LIMIT)
        folder = get_user_folder(username)
        loader = create_loader()

        logger.info("Fetching profile %s", username)
        profile = instaloader.Profile.from_username(loader.context, username)

        if profile.is_private:
            raise HTTPException(status_code=403, detail="Private profiles are not supported")

        result = {
            "success": True,
            "profile": {
                "username": profile.username,
                "full_name": profile.full_name,
                "biography": profile.biography,
                "followers": profile.followers,
                "following": profile.followees,
                "posts_count": profile.mediacount,
                "verified": profile.is_verified,
                "profile_url": "https://www.instagram.com/" + username + "/",
            },
            "posts": [],
            "downloaded_files": [],
            "errors": [],
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

        for post in profile.get_posts():

            if len(result["posts"]) >= limit:
                break

            item = {
                "shortcode": post.shortcode,
                "caption": post.caption or "",
                "date": post.date_utc.isoformat(),
                "likes": post.likes,
                "comments": post.comments,
                "is_video": post.is_video,
                "post_url": "https://www.instagram.com/p/" + post.shortcode + "/",
            }

            if post.is_video:

                try:
                    item["video_url"] = post.video_url
                except Exception as video_error:
                    logger.exception("Could not retrieve video URL: %s", post.shortcode)
                    result["errors"].append({
                        "shortcode": post.shortcode,
                        "error": str(video_error)[:300],
                    })

                if body.download_videos:
                    try:
                        loader.download_post(post, target=str(folder))
                        item["downloaded"] = True
                    except Exception as download_error:
                        logger.exception("Video download failed: %s", post.shortcode)
                        item["downloaded"] = False
                        result["errors"].append({
                            "shortcode": post.shortcode,
                            "error": str(download_error)[:300],
                        })

            result["posts"].append(item)

        result["count"] = len(result["posts"])

        try:
            result["downloaded_files"] = [
                str(path) for path in folder.rglob("*") if path.is_file()
            ]
        except OSError:
            logger.exception("Could not list downloaded files in %s", folder)
            result["errors"].append({"error": "Could not list downloaded files"})

        logger.info("Scrape finished for %s: %s posts", username, result["count"])
        return result

    finally:
        SCRAPE_LOCK.release()


# --------------------------------------------------
# PROFILE SCRAPER ENDPOINT
# --------------------------------------------------

@app.post("/scrape", dependencies=[Depends(verify_api_key)])
async def scrape_profile(body: ScrapeRequest):

    username = validate_username(body.username)

    try:
        return await asyncio.wait_for(
            asyncio.to_thread(run_profile_scrape, body, username),
            timeout=SCRAPE_TIMEOUT,
        )

    except asyncio.TimeoutError:
        # The worker thread keeps running (and keeps the lock) until
        # Instaloader's own request_timeout/connection attempts give up.
        logger.error("Profile scraping timed out for %s", username)
        raise HTTPException(status_code=504, detail="Profile scraping timed out")

    except HTTPException:
        raise

    except InstaloaderException as error:
        raise map_instaloader_error(error)

    except OSError as error:
        logger.exception("Filesystem error while scraping %s", username)
        raise HTTPException(
            status_code=500,
            detail=f"Filesystem error ({type(error).__name__}: {str(error)[:200]})",
        )

    except Exception as error:
        # Genuine bug: surfaces as a 500 with the traceback in the logs.
        logger.exception("Unexpected error while scraping %s", username)
        raise HTTPException(
            status_code=500,
            detail=f"Unexpected error ({type(error).__name__}: {str(error)[:200]})",
        )


# --------------------------------------------------
# REELS DOWNLOADER
# --------------------------------------------------

@app.post("/download-reels", dependencies=[Depends(verify_api_key)])
def download_reels(body: ReelsRequest):

    username = validate_username(body.username)

    acquired = SCRAPE_LOCK.acquire(blocking=False)

    if not acquired:
        raise HTTPException(status_code=429, detail="Another scraping job is running")

    try:
        folder = get_user_folder(username, "reels")

        if not cli_supports("--reels"):
            raise HTTPException(
                status_code=501,
                detail="Installed Instaloader CLI has no --reels option; "
                       "upgrade with: pip install -U instaloader",
            )

        command = [
            sys.executable, "-m", "instaloader",
            "--reels",
            "--no-pictures",
            "--dirname-pattern", str(folder),
            "--filename-pattern", "{date_utc:%Y%m%d_%H%M%S}_{shortcode}",
            "--max-connection-attempts", "2",
        ]

        if cli_supports("--request-timeout"):
            command += ["--request-timeout", str(INSTA_REQUEST_TIMEOUT)]

        command.append(username)

        logger.info("Running reels download for %s", username)

        completed = subprocess.run(
            command,
            capture_output=True,
            text=True,
            timeout=REELS_TIMEOUT,
            check=False,
            shell=False,
        )

        if completed.returncode != 0:
            logger.warning(
                "Instaloader CLI exited %s for %s: %s",
                completed.returncode,
                username,
                (completed.stderr or completed.stdout)[-500:],
            )

        files = get_files(folder)

        return {
            "success": completed.returncode == 0,
            "username": username,
            "download_directory": str(folder),
            "files": files,
            "file_count": len(files),
            "message": (
                completed.stderr[-2000:] if completed.stderr else completed.stdout[-2000:]
            ),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    except subprocess.TimeoutExpired:
        logger.error("Reels download timed out for %s", username)
        raise HTTPException(status_code=504, detail="Reels download timed out")

    except HTTPException:
        raise

    except FileNotFoundError as error:
        logger.exception("Could not launch Instaloader subprocess")
        raise HTTPException(
            status_code=500,
            detail=f"Could not launch Instaloader ({str(error)[:200]})",
        )

    except OSError as error:
        logger.exception("Filesystem/OS error during reels download for %s", username)
        raise HTTPException(
            status_code=500,
            detail=f"OS error ({type(error).__name__}: {str(error)[:200]})",
        )

    except Exception as error:
        logger.exception("Unexpected error during reels download for %s", username)
        raise HTTPException(
            status_code=500,
            detail=f"Unexpected error ({type(error).__name__}: {str(error)[:200]})",
        )

    finally:
        SCRAPE_LOCK.release()


# --------------------------------------------------
# LIST DOWNLOADED MEDIA
# --------------------------------------------------

@app.get("/media/{username}", dependencies=[Depends(verify_api_key)])
def list_media(username: str):

    username = validate_username(username)
    folder = get_user_folder(username)
    files = get_files(folder)

    return {
        "username": username,
        "file_count": len(files),
        "files": files,
    }


# --------------------------------------------------
# DOWNLOAD A MEDIA FILE
# --------------------------------------------------

@app.get(
    "/media/{username}/file/{filename}",
    dependencies=[Depends(verify_api_key)],
)
def download_media_file(username: str, filename: str):

    username = validate_username(username)

    if (
        not filename
        or filename in (".", "..")
        or "/" in filename
        or "\\" in filename
    ):
        raise HTTPException(status_code=400, detail="Invalid filename")

    folder = get_user_folder(username)

    try:
        matches = [
            path for path in folder.rglob("*")
            if path.is_file() and path.name == filename
        ]
    except OSError as exc:
        raise fs_error("searching media folder", folder, exc)

    if not matches:
        raise HTTPException(status_code=404, detail="File not found")

    return FileResponse(path=str(matches[0]), filename=matches[0].name)


# --------------------------------------------------
# DELETE DOWNLOADED MEDIA
# --------------------------------------------------

@app.delete("/media/{username}", dependencies=[Depends(verify_api_key)])
def delete_media(username: str):

    username = validate_username(username)

    try:
        folder = (MEDIA_DIR / username).resolve()
    except (OSError, RuntimeError) as exc:
        raise fs_error("resolving media folder", MEDIA_DIR / username, exc)

    if MEDIA_DIR not in folder.parents:
        raise HTTPException(status_code=400, detail="Invalid media directory")

    acquired = SCRAPE_LOCK.acquire(blocking=False)

    if not acquired:
        raise HTTPException(status_code=429, detail="A scraping job is running")

    try:
        if folder.exists():
            shutil.rmtree(folder)

        logger.info("Deleted media folder for %s", username)

        return {
            "success": True,
            "username": username,
            "message": "Media folder deleted",
        }

    except OSError as exc:
        raise fs_error("deleting media folder", folder, exc)

    finally:
        SCRAPE_LOCK.release()


# --------------------------------------------------
# ROOT
# --------------------------------------------------

@app.get("/")
def root():
    return {
        "name": "Instagram Scrape API",
        "status": "running",
        "health": "/health",
        "documentation": "/docs",
        "authenticated_endpoints": [
            "/scrape",
            "/download-reels",
            "/media/{username}",
            "/media/{username}/file/{filename}",
            "/debug/selftest",
        ],
    }


# --------------------------------------------------
# STARTUP / SHUTDOWN
# --------------------------------------------------

@app.on_event("startup")
def startup_event():
    logger.info("Instagram Scraper API started")
    logger.info("Media directory: %s (requested: %s)", MEDIA_DIR, REQUESTED_MEDIA_DIR)
    logger.info("Instaloader version: %s", getattr(instaloader, "__version__", "unknown"))
    logger.info(
        "Instaloader request_timeout supported: %s (value: %ss)",
        LOADER_SUPPORTS_REQUEST_TIMEOUT,
        INSTA_REQUEST_TIMEOUT,
    )
    logger.info("Maximum post limit: %s", MAX_POST_LIMIT)


@app.on_event("shutdown")
def shutdown_event():
    logger.info("Instagram Scraper API shutting down")
