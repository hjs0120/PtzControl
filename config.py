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
    # Detect 중심 기본값:
    # - 각 디텍트 카메라가 어떤 PTZ에 연결되는지, 그리고 그 디텍트 전용 4점 보정값을 정의
    # - TL → TR → BR → BL 순서, [pan, tilt]
    "DEFAULT_DETECT_MAPS": [
        {"detectIndex": 1, "ptzIndex": 1,
         "linkedPtzValue": [[-0.5, 0.5], [0.5, 0.5], [0.5, -0.5], [-0.5, -0.5]]},
        {"detectIndex": 2, "ptzIndex": 1,
         "linkedPtzValue": [[-0.5, 0.5], [0.5, 0.5], [0.5, -0.5], [-0.5, -0.5]]},
        {"detectIndex": 3, "ptzIndex": 2,
         "linkedPtzValue": [[-0.5, 0.5], [0.5, 0.5], [0.5, -0.5], [-0.5, -0.5]]},
        {"detectIndex": 4, "ptzIndex": 2,
         "linkedPtzValue": [[-0.5, 0.5], [0.5, 0.5], [0.5, -0.5], [-0.5, -0.5]]},
        {"detectIndex": 5, "ptzIndex": 3,
         "linkedPtzValue": [[-0.5, 0.5], [0.5, 0.5], [0.5, -0.5], [-0.5, -0.5]]},
        {"detectIndex": 6, "ptzIndex": 3,
         "linkedPtzValue": [[-0.5, 0.5], [0.5, 0.5], [0.5, -0.5], [-0.5, -0.5]]},
        {"detectIndex": 7, "ptzIndex": 4,
         "linkedPtzValue": [[-0.5, 0.5], [0.5, 0.5], [0.5, -0.5], [-0.5, -0.5]]},
        {"detectIndex": 8, "ptzIndex": 4,
         "linkedPtzValue": [[-0.5, 0.5], [0.5, 0.5], [0.5, -0.5], [-0.5, -0.5]]},
        {"detectIndex": 9, "ptzIndex": 5,
         "linkedPtzValue": [[-0.5, 0.5], [0.5, 0.5], [0.5, -0.5], [-0.5, -0.5]]},
        {"detectIndex": 10, "ptzIndex": 5,
         "linkedPtzValue": [[-0.5, 0.5], [0.5, 0.5], [0.5, -0.5], [-0.5, -0.5]]},
    ],


}