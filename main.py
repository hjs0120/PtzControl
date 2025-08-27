# ptz_mqtt_worker.py
from __future__ import annotations
import os, json, time, threading, logging, logging.config
from typing import Dict, List
from queue import Queue, Empty

# ---------- 로깅 ----------
def setup_logging():
    path = os.path.join(os.path.dirname(__file__), "logger.json")
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            logging.config.dictConfig(json.load(f))
    else:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s:%(lineno)d - %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
setup_logging()
log = logging.getLogger("ptz_worker")

# ---------- 설정 ----------
try:
    from config import CONFIG
except Exception:
    CONFIG = {}
BACKEND_HOST = os.getenv("BACKEND_HOST", CONFIG.get("BACKEND_HOST", "127.0.0.1:7000"))
MQTT_BROKER  = os.getenv("MQTT_BROKER",  CONFIG.get("MQTT_BROKER", "127.0.0.1"))
MQTT_PORT    = int(os.getenv("MQTT_PORT", CONFIG.get("MQTT_PORT", 1883)))
MQTT_USER    = os.getenv("MQTT_USERNAME", CONFIG.get("MQTT_USERNAME", "")) or None
MQTT_PASS    = os.getenv("MQTT_PASSWORD", CONFIG.get("MQTT_PASSWORD", "")) or None
MQTT_TOPIC   = os.getenv("MQTT_TOPIC",    CONFIG.get("MQTT_TOPIC", "detect/events")).rstrip("/")

# ---------- 원본 구조에서 발췌한 핵심: 스토어 로딩 & PTZ-Detect 매칭 ----------
# (원본 main.py는 여러 Store를 초기화하고 getData()로 적재 후,
#  setProcess()에서 ptzCCTV.linkedCCTV를 이용해 DetectCCTV/SharedDetectData를 매칭하여
#  Ptz(...) 인스턴스를 만든다 – 그 로직만 가져왔다)  :contentReference[oaicite:1]{index=1}
from store.cctvStore import DetectCCTVStore, PtzCCTVStore, DetectCCTV, PtzCCTV
from videoProcess.sharedData import SharedDetectData
from ptz import Ptz

def load_backend():
    det_store = DetectCCTVStore(BACKEND_HOST)
    ptz_store = PtzCCTVStore(BACKEND_HOST)
    det_store.getData()
    ptz_store.getData()
    return det_store.detectCCTV, ptz_store.ptzCCTV

class PTZRuntime:
    """PTZ 1대에 대한 제어 워커(큐 기반)"""
    def __init__(self, ptz_cctv: PtzCCTV, detect_list_for_this_ptz: List[DetectCCTV], onvif_port: int = 80):
        self.spec = ptz_cctv
        self.q: "Queue[dict]" = Queue(maxsize=200)
        self.onvif_port = getattr(ptz_cctv, "onvifPort", onvif_port)
        # Ptz(...)가 필요로 하는 shared/detect 리스트 구성 (원본 setProcess()와 동일 개념) :contentReference[oaicite:2]{index=2}
        self.shared_list = [SharedDetectData() for _ in detect_list_for_this_ptz]
        self.detect_list = detect_list_for_this_ptz
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.ready = threading.Event()

    def start(self):
        self.thread.start()
        self.ready.wait(timeout=10)

    def _loop(self):
        self.ptz = Ptz(self.spec, self.onvif_port, self.shared_list, self.detect_list)
        # 원본과 동일하게 connect(), 실패 시 재시도
        for _ in range(20):
            if self.ptz.connect():
                break
            time.sleep(1.0)
        else:
            log.error(f"[PTZ{self.spec.index}] connect failed")
            self.ready.set()
            return

        threading.Thread(target=self.ptz.moveToBaseThread, daemon=True).start()
        log.info(f"[PTZ{self.spec.index}] connected")
        self.ready.set()

        cooldown = 0.25
        last = 0.0
        while True:
            try:
                cmd = self.q.get(timeout=1.0)
            except Empty:
                continue
            if cmd is None:
                return
            now = time.time()
            if now - last < cooldown:
                # 군더더기 제거: 최신 명령만 반영
                latest = cmd
                try:
                    while True:
                        nxt = self.q.get_nowait()
                        if nxt is None:
                            break
                        latest = nxt
                except Empty:
                    pass
                cmd = latest
            self._handle(cmd)
            last = time.time()

    def _handle(self, msg: dict):
        # 지원 페이로드:
        # 1) {"pan":..,"tilt":..,"zoom":..}
        # 2) {"x":..,"y":..,"z":..}  # 픽셀 좌표
        if "pan" in msg and "tilt" in msg:
            pan, tilt = float(msg["pan"]), float(msg["tilt"])
            zoom = float(msg.get("zoom", getattr(self.spec, "autoZoomValue", 0.2)))
            self.ptz.absoluteMove(pan, tilt, zoom)
            log.info(f"[PTZ{self.spec.index}] abs -> ({pan:.4f},{tilt:.4f},{zoom:.3f})")
            return

        if "x" in msg and "y" in msg:
            x, y = float(msg["x"]), float(msg["y"])
            z = float(msg.get("z", getattr(self.spec, "autoZoomValue", 0.2)))
            try:
                # linkedPtzValue가 있다면 정규화 후 변환, 없으면 기본 변환
                if getattr(self.ptz, "linkedPtzValue", None):
                    pan_n, tilt_n = self.ptz.normalizePointInBaseRect((x, y), self.ptz.linkedPtzValue)
                    pan, tilt = self.ptz.changeToPanTilt(pan_n, tilt_n)
                else:
                    pan, tilt = self.ptz.changeToPanTilt(x, y)
                self.ptz.absoluteMove(pan, tilt, z)
                log.info(f"[PTZ{self.spec.index}] xy -> ({pan:.4f},{tilt:.4f},{z:.3f}) from ({x},{y})")
            except Exception as e:
                log.warning(f"[PTZ{self.spec.index}] move error: {e}")

def build_ptz_runtimes(detect_cctvs: List[DetectCCTV], ptz_cctvs: List[PtzCCTV]) -> Dict[int, PTZRuntime]:
    # 원본 setProcess()처럼: PTZ마다 linkedCCTV에 해당하는 DetectCCTV를 모아 Ptz 인스턴스 구성 :contentReference[oaicite:3]{index=3}
    detect_by_idx = {d.index: d for d in detect_cctvs}
    ptz_map: Dict[int, PTZRuntime] = {}
    for p in ptz_cctvs:
        linked = getattr(p, "linkedCCTV", []) or []
        det_for_ptz = [detect_by_idx[i] for i in linked if i in detect_by_idx]
        rt = PTZRuntime(p, det_for_ptz, onvif_port=80)
        rt.start()
        ptz_map[p.index] = rt
    return ptz_map

# ---------- MQTT ----------
import paho.mqtt.client as mqtt

def start_mqtt(ptz_map: Dict[int, PTZRuntime], ptz_cctvs: List[PtzCCTV]):
    # CCTV -> PTZ 인덱스 매핑 (linkedCCTV 기반)
    cctv_to_ptz: Dict[int, int] = {}
    for p in ptz_cctvs:
        for c_idx in getattr(p, "linkedCCTV", []) or []:
            cctv_to_ptz[c_idx] = p.index

    cli = mqtt.Client(client_id="ptz-worker", clean_session=True)
    if MQTT_USER:
        cli.username_pw_set(MQTT_USER, MQTT_PASS)

    def on_connect(c, u, f, rc):
        sub = MQTT_TOPIC if MQTT_TOPIC.endswith("#") else (MQTT_TOPIC + "/#")
        log.info(f"[MQTT] connected rc={rc}, sub={sub}")
        c.subscribe(sub, qos=0)

    def on_message(c, u, msg):
        try:
            payload = json.loads(msg.payload.decode("utf-8"))
        except Exception as e:
            log.warning(f"[MQTT] bad json: {e}")
            return

        # cctvIndex → PTZ 선택 (없으면 무시)
        cctv_idx = int(payload.get("cctvIndex", -1))
        ptz_idx = cctv_to_ptz.get(cctv_idx, None)
        if ptz_idx is None or ptz_idx not in ptz_map:
            log.info(f"[MQTT] no PTZ for CCTV {cctv_idx}")
            return

        cmd = {"cmd": "move"}
        if "pan" in payload and "tilt" in payload:
            cmd.update(pan=payload["pan"], tilt=payload.get("tilt"), zoom=payload.get("zoom"))
        elif "x" in payload and "y" in payload:
            cmd.update(x=payload["x"], y=payload["y"], z=payload.get("z"))
        else:
            # objectCoord: [[x,y], ...] 지원(대표 1개 사용)
            oc = payload.get("objectCoord")
            if isinstance(oc, list) and oc and len(oc[0]) >= 2:
                cmd.update(x=oc[0][0], y=oc[0][1], z=payload.get("z"))
            else:
                return

        try:
            ptz_map[ptz_idx].q.put_nowait(cmd)
        except Exception as e:
            log.warning(f"[MQTT] queue full for PTZ{ptz_idx}: {e}")

    cli.on_connect = on_connect
    cli.on_message = on_message
    cli.on_disconnect = lambda c,u,rc: log.info(f"[MQTT] disconnected rc={rc}")

    cli.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    cli.loop_forever()

# ---------- entry ----------
def main():
    detect_cctvs, ptz_cctvs = load_backend()
    ptz_map = build_ptz_runtimes(detect_cctvs, ptz_cctvs)
    start_mqtt(ptz_map, ptz_cctvs)

if __name__ == "__main__":
    main()
