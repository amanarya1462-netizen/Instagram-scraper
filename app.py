
import os
import re
import secrets
import shutil
import subprocess
import threading
import logging
from pathlib import Path
from datetime import datetime, timezone
from typing import Optional

import instaloader
from fastapi import FastAPI, Header, HTTPException, Depends
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

API_KEY = os.getenv("API_KEY", "")
MEDIA_DIR = Path(os.getenv("MEDIA_DIR", "/data")).resolve()

MAX_POST_LIMIT = int(os.getenv("MAX_POST_LIMIT", "20"))
SCRAPE_TIMEOUT = int(os.getenv("SCRAPE_TIMEOUT", "600"))
REELS_TIMEOUT = int(os.getenv("REELS_TIMEOUT", "900"))

if not API_KEY or len(API_KEY) < 24:
    raise RuntimeError(
        "API_KEY must be configured with at least 24 characters"
    )

if MAX_POST_LIMIT < 1 or MAX_POST_LIMIT > 100:
    raise RuntimeError("MAX_POST_LIMIT must be between 1 and 100")

if SCRAPE_TIMEOUT < 30 or REELS_TIMEOUT < 30:
    raise RuntimeError("Timeout values must be at least 30 seconds")

MEDIA_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s %(message)s"
)

logger = logging.getLogger("instagram_scraper")

# Instagram scraping requests are serialized to reduce
# concurrent requests and avoid excessive server load.
SCRAPE_LOCK = threading.Lock()


# --------------------------------------------------
# FASTAPI APPLICATION
# --------------------------------------------------

app = FastAPI(
    title="Instagram Scrape API",
    description="Self-hosted public Instagram profile and media API",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)


# --------------------------------------------------
# REQUEST MODELS
# --------------------------------------------------

class ScrapeRequest(BaseModel):
    username: str = Field(
        ...,
        min_length=1,
        max_length=30
    )

    limit: int = Field(
        default=10,
        ge=1,
        le=100
    )

    download_videos: bool = True


class ReelsRequest(BaseModel):
    username: str = Field(
        ...,
        min_length=1,
        max_length=30
    )


# --------------------------------------------------
# AUTHENTICATION
# --------------------------------------------------

def verify_api_key(
    x_api_key: Optional[str] = Header(default=None)
):
    if not x_api_key:
        raise HTTPException(
            status_code=401,
            detail="Missing API key"
        )

    if not secrets.compare_digest(API_KEY, x_api_key):
        raise HTTPException(
            status_code=403,
            detail="Invalid API key"
        )

    return True


# --------------------------------------------------
# INPUT VALIDATION
# --------------------------------------------------

def validate_username(username: str) -> str:
    username = username.strip().lstrip("@")

    if not re.fullmatch(r"[A-Za-z0-9._]{1,30}", username):
        raise HTTPException(
            status_code=400,
            detail="Invalid Instagram username"
        )

    return username


def get_user_folder(username: str, subfolder: str = "") -> Path:
    folder = (MEDIA_DIR / username / subfolder).resolve()

    if folder != MEDIA_DIR and MEDIA_DIR not in folder.parents:
        raise HTTPException(
            status_code=400,
            detail="Invalid media directory"
        )

    folder.mkdir(parents=True, exist_ok=True)
    return folder


# --------------------------------------------------
# INSTALOADER CONFIGURATION
# --------------------------------------------------

def create_loader() -> instaloader.Instaloader:
    return instaloader.Instaloader(
        quiet=True,
        download_pictures=False,
        download_videos=True,
        download_video_thumbnails=False,
        download_geotags=False,
        download_comments=False,
        save_metadata=False,
        compress_json=False,
        max_connection_attempts=2
    )


# --------------------------------------------------
# HEALTH CHECK
# --------------------------------------------------

@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": "instagram-scraper",
        "version": "1.0.0",
        "timestamp": datetime.now(timezone.utc).isoformat()
    }


# --------------------------------------------------
# PROFILE SCRAPER
# --------------------------------------------------

@app.post("/scrape", dependencies=[Depends(verify_api_key)])
def scrape_profile(body: ScrapeRequest):

    username = validate_username(body.username)

    limit = min(body.limit, MAX_POST_LIMIT)

    folder = get_user_folder(username)

    try:
        if not SCRAPE_LOCK.acquire(blocking=False):
            raise HTTPException(
                status_code=429,
                detail="Another scraping job is running"
            )

        try:
            loader = create_loader()

            profile = instaloader.Profile.from_username(
                loader.context,
                username
            )

            if profile.is_private:
                raise HTTPException(
                    status_code=403,
                    detail="Private profiles are not supported"
                )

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
                    "profile_url": (
                        "https://www.instagram.com/"
                        + username
                        + "/"
                    )
                },
                "posts": [],
                "downloaded_files": [],
                "errors": [],
                "timestamp": datetime.now(
                    timezone.utc
                ).isoformat()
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
                    "post_url": (
                        "https://www.instagram.com/p/"
                        + post.shortcode
                        + "/"
                    )
                }

                if post.is_video:
                    item["video_url"] = post.video_url

                    if body.download_videos:
                        try:
                            loader.download_post(
                                post,
                                target=str(folder)
                            )

                            item["downloaded"] = True

                        except Exception as download_error:
                            item["downloaded"] = False

                            result["errors"].append({
                                "shortcode": post.shortcode,
                                "error": str(download_error)[:300]
                            })

                result["posts"].append(item)

            result["count"] = len(result["posts"])

            result["downloaded_files"] = [
                str(path)
                for path in folder.rglob("*")
                if path.is_file()
            ]

            return result

        finally:
            SCRAPE_LOCK.release()

    except HTTPException:
        raise

    except Exception as error:
        logger.exception("Profile scraping failed")

        raise HTTPException(
            status_code=502,
            detail="Instagram profile request failed: "
                   + str(error)[:300]
        )


# --------------------------------------------------
# REELS DOWNLOADER
# --------------------------------------------------

@app.post(
    "/download-reels",
    dependencies=[Depends(verify_api_key)]
)
def download_reels(body: ReelsRequest):

    username = validate_username(body.username)

    folder = get_user_folder(username, "reels")

    try:
        if not SCRAPE_LOCK.acquire(blocking=False):
            raise HTTPException(
                status_code=429,
                detail="Another scraping job is running"
            )

        try:
            command = [
                "instaloader",
                "--reels",
                "--no-pictures",
                "--dirname-pattern",
                str(folder),
                "--filename-pattern",
                "{date_utc:%Y%m%d_%H%M%S}_{shortcode}",
                "--max-connection-attempts",
                "2",
                username
            ]

            completed = subprocess.run(
                command,
                capture_output=True,
                text=True,
                timeout=REELS_TIMEOUT,
                check=False,
                shell=False
            )

            files = [
                {
                    "name": path.name,
                    "path": str(path),
                    "size_bytes": path.stat().st_size
                }
                for path in folder.rglob("*")
                if path.is_file()
            ]

            return {
                "success": completed.returncode == 0,
                "username": username,
                "download_directory": str(folder),
                "files": files,
                "file_count": len(files),
                "message": (
                    completed.stderr[-2000:]
                    if completed.stderr
                    else completed.stdout[-2000:]
                ),
                "timestamp": datetime.now(
                    timezone.utc
                ).isoformat()
            }

        finally:
            SCRAPE_LOCK.release()

    except subprocess.TimeoutExpired:
        raise HTTPException(
            status_code=504,
            detail="Reels download timed out"
        )

    except HTTPException:
        raise

    except Exception as error:
        logger.exception("Reels download failed")

        raise HTTPException(
            status_code=502,
            detail="Reels download failed: "
                   + str(error)[:300]
        )


# --------------------------------------------------
# LIST DOWNLOADED MEDIA
# --------------------------------------------------

@app.get(
    "/media/{username}",
    dependencies=[Depends(verify_api_key)]
)
def list_media(username: str):

    username = validate_username(username)
    folder = get_user_folder(username)

    files = [
        {
            "name": path.name,
            "path": str(path),
            "size_bytes": path.stat().st_size
        }
        for path in folder.rglob("*")
        if path.is_file()
    ]

    return {
        "username": username,
        "file_count": len(files),
        "files": files
    }


# --------------------------------------------------
# DELETE DOWNLOADED MEDIA
# --------------------------------------------------

@app.delete(
    "/media/{username}",
    dependencies=[Depends(verify_api_key)]
)
def delete_media(username: str):

    username = validate_username(username)
    folder = get_user_folder(username)

    if not SCRAPE_LOCK.acquire(blocking=False):
        raise HTTPException(
            status_code=429,
            detail="A scraping job is running"
        )

    try:
        if folder.exists():
            shutil.rmtree(folder)

        return {
            "success": True,
            "username": username,
            "message": "Media folder deleted"
        }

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
            "/media/{username}"
        ]
    }


# --------------------------------------------------
# STARTUP
# --------------------------------------------------

@app.on_event("startup")
def startup_event():
    logger.info("Instagram Scraper API started")
    logger.info("Media directory: %s", MEDIA_DIR)


@app.on_event("shutdown")
def shutdown_event():
    logger.info("Instagram Scraper API shutting down")
    
