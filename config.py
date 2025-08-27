CONFIG = {
    "SERVER_INDEX": 1,
    "BACKEND_HOST": "192.168.0.3:7000",

    # MQTT
    "MQTT_BROKER": "192.168.0.180",
    "MQTT_PORT": 1883,
    "MQTT_TOPIC": "detect/events",
    "CLIENT_ID": "Ptz-Control", 
    "MQTT_USERNAME": "kiot",
    "MQTT_PASSWORD": "kiot!@34",     

    # --- DRY 모드: ONVIF 미접속(시뮬레이션) / 제어만 로깅
    # 환경변수 DRY_MODE=1 이 우선, 없으면 이 값 사용
    "DRY_MODE": True,

    # ──────────────────────────────────────────────────────────────
    # PTZ 기본 매핑(백엔드가 linkedPtzValue/linkedCCTV를 아직 안 줄 때 사용)
    # - 각 항목 = 1대의 PTZ 카메라
    # - ptzIndex: PTZ 인덱스
    # - detects: 이 PTZ를 트리거하는 디텍트 카메라들의 목록
    #   · 각 detect 항목은 { index: 디텍트인덱스, linkedPtzValue: [[pan,tilt] x4] }
    #   · TL → TR → BR → BL 순
    #   · 아래 수치는 샘플(대칭). 현장 보정값으로 교체하면 됨.
    # ──────────────────────────────────────────────────────────────
    "DEFAULT_LINK_MAPS": [
        {"ptzIndex": 1,
         "detects": [
            {"index": 1, "linkedPtzValue": [[-0.5,  0.5], [ 0.5,  0.5], [ 0.5, -0.5], [-0.5, -0.5]]},
            {"index": 2, "linkedPtzValue": [[-0.5,  0.5], [ 0.5,  0.5], [ 0.5, -0.5], [-0.5, -0.5]]}
         ]},
        {"ptzIndex": 2,
         "detects": [
            {"index": 3, "linkedPtzValue": [[-0.5,  0.5], [ 0.5,  0.5], [ 0.5, -0.5], [-0.5, -0.5]]},
            {"index": 4, "linkedPtzValue": [[-0.5,  0.5], [ 0.5,  0.5], [ 0.5, -0.5], [-0.5, -0.5]]}
         ]},
        {"ptzIndex": 3,
         "detects": [
            {"index": 5, "linkedPtzValue": [[-0.5,  0.5], [ 0.5,  0.5], [ 0.5, -0.5], [-0.5, -0.5]]},
            {"index": 6, "linkedPtzValue": [[-0.5,  0.5], [ 0.5,  0.5], [ 0.5, -0.5], [-0.5, -0.5]]}
         ]},
        {"ptzIndex": 4,
         "detects": [
            {"index": 7, "linkedPtzValue": [[-0.5,  0.5], [ 0.5,  0.5], [ 0.5, -0.5], [-0.5, -0.5]]},
            {"index": 8, "linkedPtzValue": [[-0.5,  0.5], [ 0.5,  0.5], [ 0.5, -0.5], [-0.5, -0.5]]}
         ]},
        {"ptzIndex": 5,
         "detects": [
            {"index": 9,  "linkedPtzValue": [[-0.5,  0.5], [ 0.5,  0.5], [ 0.5, -0.5], [-0.5, -0.5]]},
            {"index": 10, "linkedPtzValue": [[-0.5,  0.5], [ 0.5,  0.5], [ 0.5, -0.5], [-0.5, -0.5]]}
         ]}
    ],

}