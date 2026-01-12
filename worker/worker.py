import asyncio
import json
import os
import time
import websockets
import cv2
import numpy as np

from aiortc import RTCPeerConnection, RTCSessionDescription
from aiortc.contrib.media import MediaRelay
from aiortc.mediastreams import VideoStreamTrack
from aiortc.sdp import candidate_from_sdp
from av import VideoFrame

from ultralytics import YOLO

relay = MediaRelay()

SIGNALING_URL = os.environ.get("SIGNALING_URL", "ws://signaling:3000")
ROOM_ID = os.environ.get("ROOM_ID", "demo")

# Ajustes (puedes hacerlos env vars si quieres)
MODEL_PATH = os.environ.get("YOLO_MODEL", "yolov8n.pt")
INFER_FPS = float(os.environ.get("INFER_FPS", "30"))          # inferencias por segundo
OUT_FPS = float(os.environ.get("OUT_FPS", "30"))             # fps de salida (webRTC)
INFER_WIDTH = int(os.environ.get("INFER_WIDTH", "960"))      # resize para inferencia (mejora rendimiento)
CONF = float(os.environ.get("YOLO_CONF", "0.35"))

# -------- ICE helpers (aiortc 1.8 compatible) --------

def ice_to_json(candidate) -> dict:
    return {
        "candidate": candidate.candidate,
        "sdpMid": candidate.sdpMid,
        "sdpMLineIndex": candidate.sdpMLineIndex,
    }

def ice_from_json(data: dict):
    candsdp = (data.get("candidate") or "").strip()
    if not candsdp:
        return None
    cand = candidate_from_sdp(candsdp)
    cand.sdpMid = data.get("sdpMid")
    cand.sdpMLineIndex = data.get("sdpMLineIndex")
    return cand

async def connect_with_retry(url: str, retries: int = 120, delay: float = 0.5):
    last_err = None
    for _ in range(retries):
        try:
            return await websockets.connect(url)
        except Exception as e:
            last_err = e
            await asyncio.sleep(delay)
    raise last_err


# -------- YOLO processor (no bloquea recv) --------

class YoloProcessor:
    """
    Mantiene el último frame recibido y el último frame anotado.
    Ejecuta YOLO en un task aparte a INFER_FPS.
    """
    def __init__(self, model_path: str, infer_fps: float, infer_width: int, conf: float):
        self.model = YOLO(model_path)
        self.infer_period = 1.0 / max(0.1, infer_fps)
        self.infer_width = infer_width
        self.conf = conf

        self._latest_bgr = None
        self._latest_annotated = None
        self._lock = asyncio.Lock()
        self._task = None
        self._running = False

    async def push(self, bgr: np.ndarray):
        async with self._lock:
            self._latest_bgr = bgr

    async def get_annotated(self):
        async with self._lock:
            return self._latest_annotated

    def start(self):
        if self._task is None:
            self._running = True
            self._task = asyncio.create_task(self._loop())

    async def stop(self):
        self._running = False
        if self._task:
            await self._task
            self._task = None

    async def _loop(self):
        while self._running:
            t0 = time.time()

            async with self._lock:
                frame = None if self._latest_bgr is None else self._latest_bgr.copy()

            if frame is not None:
                h, w = frame.shape[:2]

                # Resize para inferencia (manteniendo aspect ratio)
                if self.infer_width > 0 and w > self.infer_width:
                    new_w = self.infer_width
                    new_h = int(h * (new_w / w))
                    infer_img = cv2.resize(frame, (new_w, new_h), interpolation=cv2.INTER_LINEAR)
                    sx = w / new_w
                    sy = h / new_h
                else:
                    infer_img = frame
                    sx = sy = 1.0

                # YOLO
                results = self.model.predict(infer_img, conf=self.conf, verbose=False)[0]

                annotated = frame  # por defecto sin cambios
                if results.boxes is not None and len(results.boxes) > 0:
                    b = results.boxes
                    xyxy = b.xyxy.cpu().numpy()
                    confs = b.conf.cpu().numpy()
                    clss = b.cls.cpu().numpy()
                    names = results.names

                    # Escala cajas al tamaño original si hicimos resize
                    xyxy[:, [0, 2]] *= sx
                    xyxy[:, [1, 3]] *= sy

                    annotated = frame.copy()
                    for (x1, y1, x2, y2), cf, ci in zip(xyxy, confs, clss):
                        x1, y1, x2, y2 = map(int, [x1, y1, x2, y2])
                        cv2.rectangle(annotated, (x1, y1), (x2, y2), (0, 255, 0), 2)
                        label = f"{names[int(ci)]} {cf:.2f}"
                        cv2.putText(
                            annotated, label, (x1, max(20, y1 - 8)),
                            cv2.FONT_HERSHEY_SIMPLEX, 0.7, (0, 255, 0), 2, cv2.LINE_AA
                        )

                async with self._lock:
                    self._latest_annotated = annotated

            # limita FPS de inferencia
            dt = time.time() - t0
            await asyncio.sleep(max(0.0, self.infer_period - dt))


class AnnotatedVideoTrack(VideoStreamTrack):
    """
    Track WebRTC de salida:
    - recibe frames del track remoto
    - alimenta al procesador
    - emite el último anotado a OUT_FPS
    """
    def __init__(self, source_track, processor: YoloProcessor, out_fps: float):
        super().__init__()
        self.source = source_track
        self.processor = processor
        self.out_period = 1.0 / max(1.0, out_fps)

    async def recv(self):
        frame = await self.source.recv()
        bgr = frame.to_ndarray(format="bgr24")

        # empuja último frame al procesador
        await self.processor.push(bgr)

        annotated = await self.processor.get_annotated()
        if annotated is None:
            annotated = bgr

        out = VideoFrame.from_ndarray(annotated, format="bgr24")
        out.pts = frame.pts
        out.time_base = frame.time_base

        # regula salida un poco (opcional)
        await asyncio.sleep(self.out_period)
        return out


async def run():
    pc = None
    processor = YoloProcessor(MODEL_PATH, INFER_FPS, INFER_WIDTH, CONF)
    processor.start()

    ws = await connect_with_retry(SIGNALING_URL)
    try:
        await ws.send(json.dumps({"type": "join", "role": "worker", "roomId": ROOM_ID}))
        print("Connected to signaling as worker. room:", ROOM_ID)

        async for raw in ws:
            msg = json.loads(raw)

            if msg.get("type") == "replaced":
                print("Worker replaced; exiting.")
                return

            if msg.get("type") == "offer":
                offer = msg["sdp"]

                if pc:
                    await pc.close()

                pc = RTCPeerConnection()

                @pc.on("icecandidate")
                async def on_icecandidate(event):
                    if event.candidate is None:
                        return
                    await ws.send(json.dumps({"type": "ice", "candidate": ice_to_json(event.candidate)}))

                @pc.on("track")
                def on_track(track):
                    print("Got track:", track.kind)
                    if track.kind == "video":
                        source = relay.subscribe(track)
                        pc.addTrack(AnnotatedVideoTrack(source, processor, OUT_FPS))

                await pc.setRemoteDescription(RTCSessionDescription(sdp=offer["sdp"], type=offer["type"]))
                answer = await pc.createAnswer()
                await pc.setLocalDescription(answer)

                await ws.send(json.dumps({
                    "type": "answer",
                    "sdp": {"sdp": pc.localDescription.sdp, "type": pc.localDescription.type}
                }))
                print("Answer sent.")

            elif msg.get("type") == "ice":
                if pc and msg.get("candidate") is not None and isinstance(msg["candidate"], dict):
                    c = msg["candidate"]
                    cand_str = (c.get("candidate") or "").strip()
                    if cand_str == "":
                        continue
                    ice = ice_from_json(c)
                    await pc.addIceCandidate(ice)

    finally:
        await ws.close()
        await processor.stop()


if __name__ == "__main__":
    asyncio.run(run())
