# ptz_mqtt_worker.py
from __future__ import annotations
import os, json, time, threading, logging, logging.config
from typing import Dict, List
from queue import Queue, Empty

from config import CONFIG

# ---------- 로깅 ----------
def setup_logging():
    path = os.path.join(os.path.dirname(__file__), "logger.json")
    if os.path.exists(path):
        # RotatingFileHandler 경로 보장
        try:
            os.makedirs("/app/logs", exist_ok=True)
        except Exception:
            pass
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
MQTT_CLIENT_ID = os.getenv("CLIENT_ID_ptz_control", CONFIG.get("CLIENT_ID_ptz_control", "ptz-Control"))
SERVER_INDEX = int(os.getenv("SERVER_INDEX", CONFIG.get("SERVER_INDEX", 1)))

# --- DRY 모드 플래그
def _as_bool(v):
    s = str(v).strip().lower()
    return s in ("1","true","t","yes","y","on")
DRY_MODE = _as_bool(os.getenv("DRY_MODE", CONFIG.get("DRY_MODE", False)))
FALLBACK_LINKED = CONFIG.get("DEFAULT_LINKED_PTZ_VALUE")

# ---------- 원본 구조에서 발췌한 핵심: 스토어 로딩 & PTZ-Detect 매칭 ----------
# (원본 main.py는 여러 Store를 초기화하고 getData()로 적재 후,
#  setProcess()에서 ptzCCTV.linkedCCTV를 이용해 DetectCCTV/SharedDetectData를 매칭하여
#  Ptz(...) 인스턴스를 만든다 – 그 로직만 가져왔다)  :contentReference[oaicite:1]{index=1}
from store.cctvStore import DetectCCTVStore, PtzCCTVStore, DetectCCTV, PtzCCTV
from ptz import Ptz

from queue import Queue

def load_backend():
    det_store = DetectCCTVStore(BACKEND_HOST)
    ptz_store = PtzCCTVStore(BACKEND_HOST)
    det_store.getData()
    ptz_store.getData()
    return det_store.detectCCTV, ptz_store.ptzCCTV

def _filter_by_server_idx(items, server_idx: int):
    """
    각 카메라 객체의 videoServerIdx가 server_idx인 것만 반환.
    (문자열로 내려와도 int 변환 시도)
    """
    out = []
    for it in items:
        v = getattr(it, "videoServerIdx", None)
        if v is not None:
            try: v = int(v)
            except: pass
        if v == server_idx:
            out.append(it)
    return out


def _coerce_lpv(val):
    """
    linkedPtzValue를 [(float,float) x 4]로 강제 캐스팅.
    허용 입력:
      - list: [[x,y], [x,y], [x,y], [x,y]]
      - dict 쌍: [{"pan":..,"tilt":..}, ...] 또는 [{"x":..,"y":..}, ...]
      - str(JSON): "[[...],[...],[...],[...]]"
    실패 시 None 반환(→ 폴백/기본값 사용)
    """
    if val is None:
        return None
    # 문자열(JSON) → 파싱
    if isinstance(val, str):
        s = val.strip()
        if (s.startswith("[") and s.endswith("]")) or (s.startswith("{") and s.endswith("}")):
            try:
                val = json.loads(s)
            except Exception:
                log.warning("linkedPtzValue JSON parse failed: %s", s[:80])
                return None
        else:
            return None
    # 리스트 → float 쌍 4개로
    if isinstance(val, list) and len(val) >= 4:
        out = []
        try:
            for p in val[:4]:
                if isinstance(p, (list, tuple)) and len(p) >= 2:
                    out.append((float(p[0]), float(p[1])))
                elif isinstance(p, dict) and "pan" in p and "tilt" in p:
                    out.append((float(p["pan"]), float(p["tilt"])))
                elif isinstance(p, dict) and "x" in p and "y" in p:
                    out.append((float(p["x"]), float(p["y"])))
                else:
                    return None
            return out if len(out) == 4 else None
        except Exception:
            return None
    return None

# ---------- Detect 중심 기본값/매핑 주입 ----------
def _apply_detect_side_defaults(detect_cctvs, ptz_cctvs):
    """
    DetectCCTV별로:
      - 어떤 PTZ에 연결되는지(_linked_ptz_index) 확정 (백엔드 값 우선)
      - linkedPtzValue가 None/빈값이면 CONFIG.DEFAULT_DETECT_MAPS로 채움
      - PTZ.linkedCCTV가 비었거나 누락되었으면 여기서 보완
    """
    defaults = CONFIG.get("DEFAULT_DETECT_MAPS", [])
    def_by_detect = {int(d["detectIndex"]): d for d in defaults if "detectIndex" in d}
    ptz_by_idx = {int(p.index): p for p in ptz_cctvs}

    # PTZ.linkedCCTV 기본 보장
    for p in ptz_cctvs:
        if not getattr(p, "linkedCCTV", None):
            p.linkedCCTV = []

    for d in detect_cctvs:
        _co = _coerce_lpv(getattr(d, "linkedPtzValue", None))
        if _co is not None:
            d.linkedPtzValue = _co

        # 1) 백엔드에서 PTZ 연결이 이미 있으면 우선
        found_ptz = None
        for p in ptz_cctvs:
            if int(d.index) in (getattr(p, "linkedCCTV", []) or []):
                found_ptz = int(p.index); break
        # 2) 없으면 config 기본으로
        if found_ptz is None:
            dd = def_by_detect.get(int(d.index))
            if dd and int(dd.get("ptzIndex", 0)) in ptz_by_idx:
                found_ptz = int(dd["ptzIndex"])
                if int(d.index) not in ptz_by_idx[found_ptz].linkedCCTV:
                    ptz_by_idx[found_ptz].linkedCCTV.append(int(d.index))
        # 3) 라우팅용 저장
        d._linked_ptz_index = found_ptz
        # 4) 보정 4점 없으면 config로 채움
        if not getattr(d, "linkedPtzValue", None):
            dd = def_by_detect.get(int(d.index))
            if dd and dd.get("linkedPtzValue"):
                _co = _coerce_lpv(dd["linkedPtzValue"])
                if _co is not None:
                    d.linkedPtzValue = _co
    # 디버그 로그
    try:
        pairs = [(int(d.index), getattr(d, "_linked_ptz_index", None)) for d in detect_cctvs]
        log.info("[INIT] detect→ptz mapping: %s", pairs)
    except Exception:
        pass



class PTZRuntime:
    """PTZ 1대에 대한 제어 워커(큐 기반)"""
    #def __init__(self, ptz_cctv: PtzCCTV, detect_list_for_this_ptz: List[DetectCCTV], onvif_port: int = 80):
    def __init__(self, ptz_cctv: PtzCCTV, detect_list_for_this_ptz: List[DetectCCTV], onvif_port: int = 80, dry: bool = False, fallback_linked=None):
        self.spec = ptz_cctv
        self.q: "Queue[dict]" = Queue(maxsize=200)
        self.onvif_port = getattr(ptz_cctv, "onvifPort", onvif_port)
        # Ptz(...)가 필요로 하는 shared/detect 리스트 구성 (원본 setProcess()와 동일 개념) :contentReference[oaicite:2]{index=2}
        self.shared_list = [Queue() for _ in detect_list_for_this_ptz]
        self.detect_list = detect_list_for_this_ptz
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.ready = threading.Event()
        self.dry = dry
        self.fallback_linked = fallback_linked

    def start(self):
        self.thread.start()
        self.ready.wait(timeout=10)

    def _loop(self):
        self.ptz = Ptz(self.spec, self.onvif_port, self.shared_list, self.detect_list)
        # 디텍트별 4점 보정 맵 구성: { detect_index: [[..]x4], ... }
        self.ptz.linkedPtzValueMap = { int(d.index): getattr(d, "linkedPtzValue", None) for d in self.detect_list if getattr(d, "linkedPtzValue", None) }
        self.ptz.dry = self.dry
        if self.dry and self.fallback_linked:
            self.ptz.linkedPtzValue = self.fallback_linked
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
        # 1) 절대값은 그대로
        if "pan" in msg and "tilt" in msg:
            pan, tilt = float(msg["pan"]), float(msg["tilt"])
            zoom = float(msg.get("zoom", getattr(self.spec, "autoZoomValue", 0.2)))
            self.ptz.absoluteMove(pan, tilt, zoom)
            log.info(f"[PTZ{self.spec.index}] abs -> ({pan:.4f},{tilt:.4f},{zoom:.3f})")
            return
        # 2) 픽셀 좌표는 PTZ 쪽에 srcIndex/frameSize 포함해 위임(디텍트별 보정 사용)
        if "x" in msg and "y" in msg:
            payload = {
                "x": int(msg["x"]),
                "y": int(msg["y"]),
                "srcIndex": msg.get("srcIndex"),
                "frameSize": msg.get("frameSize"),
            }
            self.ptz.controlPtzThread(payload)
            log.info(f"[PTZ{self.spec.index}] xy -> dispatch from CCTV{payload['srcIndex']} ({payload['x']},{payload['y']})")

def build_ptz_runtimes(detect_cctvs: List[DetectCCTV], ptz_cctvs: List[PtzCCTV]) -> Dict[int, PTZRuntime]:
    """
    Detect 중심 매핑: d._linked_ptz_index 기준으로 PTZ별 Detect 리스트 구성
    """
    ptz_map: Dict[int, PTZRuntime] = {}
    for p in ptz_cctvs:
        det_for_ptz = [d for d in detect_cctvs if getattr(d, "_linked_ptz_index", None) == int(p.index)]
        rt = PTZRuntime(p, det_for_ptz, onvif_port=80, dry=DRY_MODE, fallback_linked=None)
        rt.start()
        ptz_map[p.index] = rt
    return ptz_map

# ---------- MQTT ----------
import paho.mqtt.client as mqtt

def start_mqtt(ptz_map: Dict[int, PTZRuntime], ptz_cctvs: List[PtzCCTV], detect_cctvs: List[DetectCCTV]):
    # Detect 중심: 각 Detect의 _linked_ptz_index로 라우팅 테이블 작성
    cctv_to_ptz: Dict[int, int] = {
        int(d.index): int(getattr(d, "_linked_ptz_index"))
        for d in detect_cctvs if getattr(d, "_linked_ptz_index", None) is not None
    }

    cli = mqtt.Client(client_id=MQTT_CLIENT_ID, clean_session=True)
    if MQTT_USER:
        cli.username_pw_set(MQTT_USER, MQTT_PASS)

    def on_connect(c, u, f, rc):
        sub = MQTT_TOPIC if MQTT_TOPIC.endswith("#") else (MQTT_TOPIC + "/#")
        log.info(f"[MQTT] connected rc={rc}, sub={sub}, dry={DRY_MODE}")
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

        # ← 디텍트 출처를 함께 전달(srcIndex)
        cmd = {"cmd": "move", "srcIndex": cctv_idx}
        # 1) pos 우선 사용
        p = payload.get("pos")
        if isinstance(p, dict) and "x" in p and "y" in p:
            cmd.update(x=int(p["x"]), y=int(p["y"]))
        # 2) (폴백) 직접 x,y
        elif "x" in payload and "y" in payload:
            cmd.update(x=int(payload["x"]), y=int(payload["y"]))
        # 3) (폴백) objectCoord[0]
        else:
            oc = payload.get("objectCoord")
            if isinstance(oc, list) and oc and len(oc[0]) >= 2:
                cmd.update(x=int(oc[0][0]), y=int(oc[0][1]))
            else:
                return

        # frameSize 동봉 시 함께 전달
        fs = payload.get("frameSize")
        if isinstance(fs, dict) and "w" in fs and "h" in fs:
            cmd["frameSize"] = {"w": int(fs["w"]), "h": int(fs["h"])}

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
    # 서버 인덱스 기반 필터링(명시 필드 videoServerIdx 사용)
    srv_idx = SERVER_INDEX
    detect_cctvs = _filter_by_server_idx(detect_cctvs, srv_idx)
    ptz_cctvs    = _filter_by_server_idx(ptz_cctvs,    srv_idx)
    # (선택) 안정된 순서를 원하면 index 기준 정렬
    try:
        detect_cctvs.sort(key=lambda x: (x.index is None, int(x.index)))
        ptz_cctvs.sort(key=lambda x: (x.index is None, int(x.index)))
    except Exception:
        pass
    log.info(f"[INIT] serverIndex={srv_idx} → detect={len(detect_cctvs)}, ptz={len(ptz_cctvs)}")

    # Detect 중심 기본값/매핑 적용(필터된 리스트에 대해)
    _apply_detect_side_defaults(detect_cctvs, ptz_cctvs)
    ptz_map = build_ptz_runtimes(detect_cctvs, ptz_cctvs)
    start_mqtt(ptz_map, ptz_cctvs, detect_cctvs)


if __name__ == "__main__":
    main()
