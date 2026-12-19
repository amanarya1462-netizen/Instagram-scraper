import os
import re
import secrets
import subprocess
from pathlib import Path

import instaloader
import requests
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

app = FastAPI(title="Instagram Public Scraper")

API_KEY = os.environ.get("API_KEY", "")
MEDIA_DIR = Path(os.environ.get("MEDIA_DIR", "/data"))
MEDIA_DIR.mkdir(parents=True, exist_ok=True)


class ScrapeRequest(BaseModel):
    username: str
    limit: int = Field(default=10, ge=1, le=20)
    download_videos: bool = True


def authorize(key):
    if not API_KEY or not key or not-
  
