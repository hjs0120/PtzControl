from queue import Queue
from onvif import ONVIFCamera
from zeep import Transport
from onvif.exceptions import ONVIFError
import threading
import math
import time
from queue import Empty
from store.cctvStore import PtzCCTV
from store.cctvStore import DetectCCTV

import json

import logging
log = logging.getLogger(__name__)

class Ptz:
    def __init__(self, ptzCCTV: PtzCCTV, port, sharedDetectDataList: list, detectCCTVList: list[DetectCCTV]):
        self.ip = ptzCCTV.onvifUrl
        self.port = int(port)
        self.username = ptzCCTV.onvifID
        self.password = ptzCCTV.onvifPW
        self.basePtzValue = ptzCCTV.basePtzValue
        self.autoZoomValue = ptzCCTV.autoZoomValue

        self.dry = getattr(ptzCCTV, "dry", False)  # 외부에서 주입 가능
        self.linkedPtzValue = []  # 외부에서 주입 가능
        self.linkedPtzValueMap = {} 
        
        
        self.onMove = False
        self.baseFlag = True
        
        self.sharedDetectDataList = sharedDetectDataList
        self.detectCCTVList = detectCCTVList
        
        self.ptzCoordintes = []
        self.ptzFlag = 0
        
    def connect(self):
        # DRY 모드: 실제 ONVIF 미접속, 대신 스텁/요청객체 준비 후 True 반환
        if getattr(self, "dry", False):
            self.xMax, self.xMin = 1.0, -1.0
            self.yMax, self.yMin = 1.0, -1.0
            self.zMax, self.zMin = 1.0,  0.0
            self.profile = type("Profile", (), {"token": "dry"})()
            class _PTZStub:
                def Stop(self, *a, **k): pass
                def AbsoluteMove(self, *a, **k): pass
                def GetStatus(self, *a, **k): return type("S", (), {"Position": None})()
            self.ptz = _PTZStub()
            self.absRequest = type("AbsReq", (), {})()
            self.absRequest.ProfileToken = self.profile.token
            self.absRequest.Position = {"PanTilt": {"x": 0.0, "y": 0.0}, "Zoom": {"x": 0.0}}
            log.info("DRY_MODE: connect skipped; stub ready.")
            return True
        try:
            transport = Transport(timeout=1000)
            self.cam = ONVIFCamera(self.ip, self.port, self.username, self.password, transport=transport, wsdl_dir='/usr/local/wsdl/')
            
            self.media = self.cam.create_media_service()
            self.profile = self.media.GetProfiles()[0]
            self.ptz = self.cam.create_ptz_service()
            
            self.configRequest = self.ptz.create_type('GetConfigurationOptions')
            self.configRequest.ConfigurationToken = self.profile.PTZConfiguration.token
            self.ptzConfigOptions = self.ptz.GetConfigurationOptions(self.configRequest)
            
            self.absRequest = self.ptz.create_type('AbsoluteMove')
            self.absRequest.ProfileToken = self.profile.token
            self.relRequest = self.ptz.create_type('RelativeMove')
            self.relRequest.ProfileToken = self.profile.token

            self.xMax = float(self.ptzConfigOptions.Spaces.AbsolutePanTiltPositionSpace[0].XRange.Max)
            self.xMin = float(self.ptzConfigOptions.Spaces.AbsolutePanTiltPositionSpace[0].XRange.Min)
            self.yMax = float(self.ptzConfigOptions.Spaces.AbsolutePanTiltPositionSpace[0].YRange.Max)
            self.yMin = float(self.ptzConfigOptions.Spaces.AbsolutePanTiltPositionSpace[0].YRange.Min)
            self.zMax = float(self.ptzConfigOptions.Spaces.ZoomSpeedSpace[0].XRange.Max)
            self.zMin = float(self.ptzConfigOptions.Spaces.ZoomSpeedSpace[0].XRange.Min)
            
            self.status = self.ptz.GetStatus({'ProfileToken': self.profile.token})
            log.info("Connected to ONVIF camera successfully.")
            return True
        
        except Exception as e:
            #print(f"Error connecting to the ONVIF device: {e}")
            log.error("Error connecting to the ONVIF device", exc_info=True)
            return False
        
    def AutoControlProc(self, ptzAvailable):
        for index, item in enumerate(self.sharedDetectDataList):
            # item이 Queue면 그대로, 아니면 .ptzCoordsQueue 사용
            q = item if isinstance(item, Queue) else getattr(item, "ptzCoordsQueue", None)
            if q is None:
                continue
            getCoordThread = threading.Thread(target=self.getCoordThread, args=[q, index], daemon=True)
            getCoordThread.start()
        
        if not ptzAvailable:
            return
        
        moveToBaseThread = threading.Thread(target=self.moveToBaseThread, daemon= True)
        moveToBaseThread.start()
        prevPtzCoordinates = []
        
        while True :
            if self.ptzCoordintes != prevPtzCoordinates and self.ptzCoordintes != []:
                prevPtzCoordinates = self.ptzCoordintes
                controlPtzThread = threading.Thread(target=self.controlPtzThread, args=[self.ptzCoordintes], daemon=True)
                controlPtzThread.start()
            time.sleep(0.5)
    
    def controlPtzThread(self, ptzCoordintes):
        # ptzCoordintes: (x,y) 또는 {"x","y","srcIndex","frameSize"} dict
        if isinstance(ptzCoordintes, dict):
            x = ptzCoordintes.get("x"); y = ptzCoordintes.get("y")
            src = ptzCoordintes.get("srcIndex")
            frameSize = ptzCoordintes.get("frameSize")  # {"w":..,"h":..}
        else:
            try: x,y = ptzCoordintes
            except Exception: return
            src = None
            frameSize = None

        # 디텍트별 4점 보정 우선 → 없으면 단일 linkedPtzValue 폴백
        linked = None
        if src is not None and self.linkedPtzValueMap:
            linked = self.linkedPtzValueMap.get(int(src))
        if not linked:
            linked = self.linkedPtzValue
        if not linked or len(linked) < 4:
            return

        pan, tilt = self.normalizePointInBaseRect((x, y), linked, frameSize=frameSize)
        pan, tilt = self.changeToPanTilt(pan, tilt)
        self.autoZoomValue
        self.absoluteMove(pan, tilt, 0.2)
            
    def getCoordThread(self, eventObjectQueue: Queue, processindex: int):
        flagID = processindex + 1    
        eventObjectCoordinates = []
        prevPtzCoord = []

        while True:
            try:
                coordinate = eventObjectQueue.get_nowait()
            except Empty as e:
                time.sleep(0.5)
                continue
            
            if coordinate is not None:
                eventObjectCoordinates.append(coordinate)
                continue
            
            if len(eventObjectCoordinates) == 0: 
                self.ptzCoordintes = []
                prevPtzCoord = []
                self.ptzFlag = 0
                continue
            
            if self.ptzFlag == 0:
                self.ptzFlag = flagID
                prevPtzCoord = []
                
            if self.ptzFlag != flagID :
                eventObjectCoordinates = []
                continue
            
            self.linkedPtzValue = self.detectCCTVList[processindex].linkedPtzValue
            self.autoZoomValue = self.detectCCTVList[processindex].autoZoomValue
            
            if prevPtzCoord == [] :
                prevPtzCoord = eventObjectCoordinates[0]
                self.ptzCoordintes = prevPtzCoord
                eventObjectCoordinates = []
                continue
            
            minDist =  self.calculatDistance(prevPtzCoord, eventObjectCoordinates[0])
            minCoord = eventObjectCoordinates[0]
            for eventObjectCoordinate in eventObjectCoordinates:
                dist = self.calculatDistance(prevPtzCoord, eventObjectCoordinate)
                if dist < minDist:
                    minDist = dist
                    minCoord = eventObjectCoordinate
                    
            prevPtzCoord = minCoord
            self.ptzCoordintes = prevPtzCoord
            
            eventObjectCoordinates = []
                  
    def calculatDistance(self, point1, point2):
        x1, y1 = point1
        x2, y2 = point2
        distance = math.sqrt((x2 - x1)**2 + (y2 - y1)**2)
        return distance         
            
    def calculatePointsDirection(self, startPoint, endPoint, precision=10):
        MoveParameter = 0.03
        
        dx = endPoint[0] - startPoint[0]
        dy = endPoint[1] - startPoint[1]
        angleRad = math.atan2(dy, dx)
        newStartPoint = [0, 0]
        
        direction = [math.cos(angleRad), math.sin(angleRad)]
        scale = MoveParameter / math.sqrt(direction[0]**2 + direction[1]**2)
        scaled_direction = [coord * scale for coord in direction]
        
        direction = [round(coord, precision) for coord in scaled_direction]
        
        point1 = newStartPoint
        point2 = [newStartPoint[0] + direction[0], -(newStartPoint[1] + direction[1])]
        
        return point1, point2
    
    def calculatekeyboardDirection(self, W, A, S, D):
        MoveParameter = 0.01
        pan, tilt = 0, 0
        if W: tilt += MoveParameter
        if A: pan -= MoveParameter
        if S: tilt -= MoveParameter
        if D: pan += MoveParameter
        return pan, tilt
    
    def absoluteMove(self, pan, tilt, zoom):
        # DRY: 실제 제어는 패스, 값만 로깅
        if getattr(self, "dry", False):
            log.info("[DRY] PTZ move -> pan=%.4f, tilt=%.4f, zoom=%.3f", pan, tilt, zoom)
            return
        # 실모드: 정상 호출
        if not hasattr(self, "absRequest"):
            self.absRequest = type("AbsReq", (), {})()
            self.absRequest.ProfileToken = getattr(self, "profile", type("P", (), {"token": "dry"})()).token
        self.absRequest.Position = {"PanTilt": {"x": float(pan), "y": float(tilt)}, "Zoom": {"x": float(zoom)}}
        try:
            self.ptz.Stop({'ProfileToken': self.absRequest.ProfileToken})
            self.ptz.AbsoluteMove(self.absRequest)
        except Exception as e:
            log.error("AbsoluteMove error", exc_info=True)
        
    def moveToBaseThread(self):
        # DRY라도 스레드는 유지(주기 대기만; 실제 장치 질의 X)
        if getattr(self, "dry", False):
            log.debug("DRY_MODE: moveToBaseThread idle loop started.")
            return
        prevTime = time.time()
        prevPosition = self.ptz.GetStatus({'ProfileToken': self.profile.token}).Position
        while True:
            try:
                currentTime = time.time()
                currentPosition = self.ptz.GetStatus({'ProfileToken': self.profile.token}).Position
                if prevPosition != currentPosition:
                    prevPosition = currentPosition
                    prevTime = currentTime
                    if self.onMove == False:
                        self.onMove = True
                        if self.baseFlag == True :
                            self.baseFlag = False
                else :
                    if currentTime - prevTime > 0.5:
                        if self.onMove == True:
                            self.onMove = False
                    if currentTime - prevTime > 25:
                        if self.basePtzValue != None and self.basePtzValue != []:
                            if self.baseFlag == False :
                                pan, tilt = self.changeToPanTilt(self.basePtzValue[0], self.basePtzValue[1])
                                self.absoluteMove(pan, tilt, self.basePtzValue[2])
                                self.baseFlag = True
                            
                time.sleep(0.1)
            except Exception as e:
                log.error("base 이동 에러", exc_info=True)
                
    def changeToPanTilt(self, x, y):
        outputPan = -(2*self.xMax - x) if x >= self.xMax else x
        if self.yMax < 0:
            ouputTilt = -y if y < -self.yMax else self.yMax
        else : 
            ouputTilt = y if y < self.yMax else self.yMax
        return outputPan, ouputTilt
    
    def normalizePointInBaseRect(self, pos, targetRect, frameSize=None):
        # frameSize가 있으면 그 해상도 기준으로 정규화, 없으면 1920x1080 기본
        if isinstance(frameSize, dict) and frameSize.get("w") and frameSize.get("h"):
            w = max(1, int(frameSize["w"]))
            h = max(1, int(frameSize["h"]))
        else:
            w, h = 1920, 1080
        normalizedX = (pos[0] / w * 2) - 1
        normalizedY = ((h - pos[1]) / h * 2) - 1
        # print(targetRect)  # 디버그 출력 제거
        pan, tilt = 0, 0
        for i, point in enumerate(targetRect):
            for j, coordinate in enumerate(point):
                mapper = (1 - normalizedX) * (1 - normalizedY) / 4 if i == 0 \
                else (1 + normalizedX) * (1 - normalizedY) / 4 if i == 1 \
                else (1 + normalizedX) * (1 + normalizedY) / 4 if i == 2 \
                else (1 - normalizedX) * (1 + normalizedY) / 4
                
                if not j:
                    pan += coordinate * mapper 
                else:
                    tilt += coordinate * mapper
                    
        return pan, tilt
