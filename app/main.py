"""FastAPI 演练服务：网页 + 控制接口 + 双 SIP/UDP 端点。"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .engine import DrillEngine

SIP_HOST = os.getenv("SIP_HOST", "127.0.0.1")
EXT_PORT = int(os.getenv("EXT_PORT", "5060"))
PEER_PORT = int(os.getenv("PEER_PORT", "5061"))

engine = DrillEngine(host=SIP_HOST, ext_port=EXT_PORT, peer_port=PEER_PORT)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await engine.start()
    yield
    engine.stop()


app = FastAPI(title="SIP 会话计时器演练", lifespan=lifespan)


class DialBody(BaseModel):
    target: str = Field(default="", description="可选对端 SIP URI，缺省用内置对端")


class AdvanceBody(BaseModel):
    seconds: float = Field(gt=0, le=100000)


class HoldBody(BaseModel):
    hold: bool


class DigitsBody(BaseModel):
    digits: str = Field(default="", description="要输入的分机号，例如 1234#")


class DropBody(BaseModel):
    drop: bool


@app.get("/api/state")
async def get_state():
    return engine.snapshot()


@app.post("/api/dial")
async def dial(body: DialBody):
    try:
        return await engine.dial(body.target.strip())
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/advance")
async def advance(body: AdvanceBody):
    return await engine.advance(body.seconds)


@app.post("/api/hold")
async def hold(body: HoldBody):
    return await engine.set_hold(body.hold)


@app.post("/api/release-parked")
async def release_parked():
    return await engine.release_parked()


@app.post("/api/resend")
async def resend():
    try:
        return await engine.resend_last_answer()
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/dtmf")
async def dtmf(body: DigitsBody):
    try:
        return await engine.submit_dtmf(body.digits)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/dtmf/resend")
async def dtmf_resend():
    try:
        return await engine.resend_dtmf()
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/dtmf/drop")
async def dtmf_drop(body: DropBody):
    return await engine.set_drop_next_info(body.drop)


@app.post("/api/reset")
async def reset():
    return await engine.reset()


static_dir = Path(__file__).parent / "static"
app.mount("/static", StaticFiles(directory=static_dir), name="static")


@app.get("/")
async def index():
    return FileResponse(static_dir / "index.html")
