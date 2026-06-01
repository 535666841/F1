# -*- coding: utf-8 -*-
"""
F1键盘同步器 - 外网信令中转服务器
部署到免费云平台（Render/Railway/Fly.io），实现：
1. 房间管理 - 主控端创建房间，被控端加入房间
2. 设备发现 - 被控端自动发现同房间的主控端
3. 消息中转 - 主控端指令通过服务器转发给被控端

部署方式：
  方式1 - 直接运行: python relay_server.py
  方式2 - Docker:   docker build -t f1-relay . && docker run -p 8890:8890 f1-relay
  方式3 - 部署到 Render.com: 推送到 GitHub，连接 Render 自动部署

免费部署推荐：
  - Render.com: 750小时/月免费，支持 WebSocket
  - Railway.app: $5免费额度/月
  - Fly.io: 3台共享CPU免费
"""

import asyncio
import json
import time
import hashlib
import uuid
from typing import Dict, Set, Optional
from collections import defaultdict

try:
    import websockets
    from websockets.server import serve
    _WS_AVAILABLE = True
except ImportError:
    _WS_AVAILABLE = False

# ==================== 配置 ====================
RELAY_PORT = 8890
HEARTBEAT_TIMEOUT = 30  # 心跳超时（秒）
CLEANUP_INTERVAL = 10   # 清理间隔（秒）
MAX_ROOMS = 100         # 最大房间数
MAX_DEVICES_PER_ROOM = 25  # 每房间最大设备数


# ==================== 房间管理 ====================
class Room:
    """房间 - 一个主控端 + 多个被控端"""

    def __init__(self, room_id: str, password: str = ""):
        self.room_id = room_id
        self.password = password
        self.master_ws = None          # 主控端 WebSocket
        self.master_info = {}          # 主控端信息
        self.slaves: Dict[str, dict] = {}  # device_id -> {ws, info}
        self.created_at = time.time()

    @property
    def master_online(self) -> bool:
        return self.master_ws is not None

    @property
    def slave_count(self) -> int:
        return len(self.slaves)

    def to_dict(self) -> dict:
        """序列化为字典（用于发现响应）"""
        return {
            "room_id": self.room_id,
            "has_password": bool(self.password),
            "master_online": self.master_online,
            "master_name": self.master_info.get("device_name", "Unknown"),
            "slave_count": self.slave_count,
            "created_at": self.created_at
        }


class RelayServer:
    """信令中转服务器"""

    def __init__(self):
        self.rooms: Dict[str, Room] = {}           # room_id -> Room
        self.connections: Dict = {}                  # ws -> {room_id, role, device_id}
        self._lock = asyncio.Lock()

    async def register_master(self, ws, room_id: str, password: str,
                               device_name: str, device_id: str):
        """主控端注册"""
        async with self._lock:
            # 检查房间是否已存在
            if room_id in self.rooms:
                room = self.rooms[room_id]
                if room.master_ws is not None and room.master_ws != ws:
                    # 房间已有主控端，踢掉旧的
                    try:
                        await room.master_ws.close(4001, "被新主控端替换")
                    except Exception:
                        pass

                room.master_ws = ws
                room.master_info = {
                    "device_name": device_name,
                    "device_id": device_id
                }
                room.password = password
            else:
                # 检查房间数量限制
                if len(self.rooms) >= MAX_ROOMS:
                    await self._send_error(ws, "服务器房间数已满")
                    return False

                room = Room(room_id, password)
                room.master_ws = ws
                room.master_info = {
                    "device_name": device_name,
                    "device_id": device_id
                }
                self.rooms[room_id] = room

            # 记录连接信息
            self.connections[ws] = {
                "room_id": room_id,
                "role": "master",
                "device_id": device_id,
                "device_name": device_name,
                "connected_at": time.time()
            }

            # 通知主控端注册成功
            await self._send(ws, {
                "type": "register_resp",
                "success": True,
                "room_id": room_id,
                "slaves": [
                    {
                        "device_id": sid,
                        "device_name": s["info"].get("device_name", "Unknown")
                    }
                    for sid, s in room.slaves.items()
                ]
            })

            # 通知房间内所有被控端：主控端上线
            await self._broadcast_to_slaves(room, {
                "type": "master_online",
                "master_name": device_name
            })

            print(f"[Relay] 主控端注册: {device_name} -> 房间 {room_id}")
            return True

    async def register_slave(self, ws, room_id: str, password: str,
                              device_name: str, device_id: str):
        """被控端注册"""
        async with self._lock:
            room = self.rooms.get(room_id)

            # 房间不存在，自动创建（无主控端模式）
            if room is None:
                if len(self.rooms) >= MAX_ROOMS:
                    await self._send_error(ws, "服务器房间数已满")
                    return False
                room = Room(room_id, password)
                self.rooms[room_id] = room

            # 密码验证
            if room.password and room.password != password:
                await self._send_error(ws, "房间密码错误")
                return False

            # 设备数限制
            if len(room.slaves) >= MAX_DEVICES_PER_ROOM:
                await self._send_error(ws, "房间设备数已满")
                return False

            # 如果被控端已在房间中，替换旧的
            if device_id in room.slaves:
                old_ws = room.slaves[device_id].get("ws")
                if old_ws and old_ws != ws:
                    try:
                        await old_ws.close(4002, "被新连接替换")
                    except Exception:
                        pass

            # 注册被控端
            room.slaves[device_id] = {
                "ws": ws,
                "info": {
                    "device_name": device_name,
                    "device_id": device_id
                }
            }

            # 记录连接信息
            self.connections[ws] = {
                "room_id": room_id,
                "role": "slave",
                "device_id": device_id,
                "device_name": device_name,
                "connected_at": time.time()
            }

            # 通知被控端注册成功
            slave_list = [
                {
                    "device_id": sid,
                    "device_name": s["info"].get("device_name", "Unknown")
                }
                for sid, s in room.slaves.items()
            ]

            await self._send(ws, {
                "type": "register_resp",
                "success": True,
                "room_id": room_id,
                "master_online": room.master_online,
                "master_name": room.master_info.get("device_name", ""),
                "slaves": slave_list
            })

            # 通知主控端：新被控端加入
            if room.master_ws:
                await self._send(room.master_ws, {
                    "type": "slave_joined",
                    "device_id": device_id,
                    "device_name": device_name
                })

            print(f"[Relay] 被控端注册: {device_name} -> 房间 {room_id}")
            return True

    async def discover_rooms(self, ws):
        """发现所有房间（被控端使用）"""
        async with self._lock:
            rooms_info = []
            for room in self.rooms.values():
                info = room.to_dict()
                rooms_info.append(info)

        await self._send(ws, {
            "type": "discover_resp",
            "rooms": rooms_info
        })

    async def relay_message(self, ws, message: dict):
        """中转消息"""
        conn_info = self.connections.get(ws)
        if not conn_info:
            await self._send_error(ws, "未注册，无法发送消息")
            return

        room_id = conn_info["room_id"]
        role = conn_info["role"]
        room = self.rooms.get(room_id)

        if not room:
            await self._send_error(ws, "房间不存在")
            return

        msg_type = message.get("type", "")

        # 主控端 -> 所有被控端（广播指令）
        if role == "master":
            # 需要中转的消息类型
            relay_types = {
                "start_all", "stop_all", "bind_all",
                "key_sync", "emergency_stop",
                "heartbeat"  # 主控端心跳也转发
            }

            if msg_type in relay_types:
                # 转发给房间内所有被控端
                await self._broadcast_to_slaves(room, message)
            elif msg_type == "send_to_slave":
                # 发送给指定被控端
                target_id = message.get("data", {}).get("device_id")
                if target_id and target_id in room.slaves:
                    target_ws = room.slaves[target_id].get("ws")
                    if target_ws:
                        await self._send(target_ws, message)
            else:
                # 其他消息也尝试转发
                await self._broadcast_to_slaves(room, message)

        # 被控端 -> 主控端
        elif role == "slave":
            if room.master_ws:
                # 在消息中附加发送者信息
                message["from_device"] = conn_info.get("device_id", "")
                message["from_name"] = conn_info.get("device_name", "")
                await self._send(room.master_ws, message)

    async def handle_disconnect(self, ws):
        """处理断开连接"""
        async with self._lock:
            conn_info = self.connections.pop(ws, None)
            if not conn_info:
                return

            room_id = conn_info["room_id"]
            role = conn_info["role"]
            device_id = conn_info["device_id"]
            device_name = conn_info["device_name"]

            room = self.rooms.get(room_id)
            if not room:
                return

            if role == "master":
                # 主控端断开
                room.master_ws = None
                room.master_info = {}

                # 通知所有被控端
                await self._broadcast_to_slaves(room, {
                    "type": "master_offline",
                    "master_name": device_name
                })

                # 如果房间没有被控端，删除房间
                if not room.slaves:
                    del self.rooms[room_id]

                print(f"[Relay] 主控端断开: {device_name} <- 房间 {room_id}")

            elif role == "slave":
                # 被控端断开
                room.slaves.pop(device_id, None)

                # 通知主控端
                if room.master_ws:
                    await self._send(room.master_ws, {
                        "type": "slave_left",
                        "device_id": device_id,
                        "device_name": device_name
                    })

                # 如果房间没有主控端也没有被控端，删除房间
                if not room.master_ws and not room.slaves:
                    del self.rooms[room_id]

                print(f"[Relay] 被控端断开: {device_name} <- 房间 {room_id}")

    async def handle_heartbeat(self, ws):
        """处理心跳"""
        conn_info = self.connections.get(ws)
        if conn_info:
            conn_info["last_heartbeat"] = time.time()
        await self._send(ws, {"type": "heartbeat_resp", "timestamp": int(time.time() * 1000)})

    async def cleanup_stale(self):
        """清理超时连接"""
        now = time.time()
        stale_ws = []

        async with self._lock:
            for ws, info in self.connections.items():
                last_hb = info.get("last_heartbeat", info.get("connected_at", now))
                if now - last_hb > HEARTBEAT_TIMEOUT:
                    stale_ws.append(ws)

        for ws in stale_ws:
            try:
                await ws.close(4003, "心跳超时")
            except Exception:
                pass
            await self.handle_disconnect(ws)

    # ==================== 工具方法 ====================

    async def _send(self, ws, message: dict):
        """发送消息"""
        try:
            data = json.dumps(message, ensure_ascii=False)
            await ws.send(data)
        except Exception as e:
            print(f"[Relay] 发送失败: {e}")

    async def _send_error(self, ws, error_msg: str):
        """发送错误消息"""
        await self._send(ws, {"type": "error", "message": error_msg})

    async def _broadcast_to_slaves(self, room: Room, message: dict):
        """广播消息到房间内所有被控端"""
        stale = []
        for device_id, slave in room.slaves.items():
            ws = slave.get("ws")
            if ws:
                try:
                    await self._send(ws, message)
                except Exception:
                    stale.append(device_id)

        # 清理发送失败的
        for device_id in stale:
            room.slaves.pop(device_id, None)

    def get_stats(self) -> dict:
        """获取服务器统计"""
        return {
            "rooms": len(self.rooms),
            "connections": len(self.connections),
            "total_slaves": sum(r.slave_count for r in self.rooms.values()),
            "rooms_detail": [r.to_dict() for r in self.rooms.values()]
        }


# ==================== WebSocket 处理器 ====================

relay = RelayServer()


async def handler(websocket):
    """WebSocket 连接处理器"""
    print(f"[Relay] 新连接: {websocket.remote_address}")

    try:
        async for raw_message in websocket:
            try:
                message = json.loads(raw_message)
            except json.JSONDecodeError:
                await relay._send_error(websocket, "无效的JSON消息")
                continue

            msg_type = message.get("type", "")

            if msg_type == "register_master":
                room_id = message.get("room_id", "default")
                password = message.get("password", "")
                device_name = message.get("device_name", "Master")
                device_id = message.get("device_id", str(uuid.uuid4()))
                await relay.register_master(
                    websocket, room_id, password, device_name, device_id
                )

            elif msg_type == "register_slave":
                room_id = message.get("room_id", "default")
                password = message.get("password", "")
                device_name = message.get("device_name", "Slave")
                device_id = message.get("device_id", str(uuid.uuid4()))
                await relay.register_slave(
                    websocket, room_id, password, device_name, device_id
                )

            elif msg_type == "discover":
                await relay.discover_rooms(websocket)

            elif msg_type == "heartbeat":
                await relay.handle_heartbeat(websocket)

            elif msg_type == "get_stats":
                await relay._send(websocket, {
                    "type": "stats_resp",
                    "stats": relay.get_stats()
                })

            else:
                # 其他消息走中转
                await relay.relay_message(websocket, message)

    except websockets.exceptions.ConnectionClosed:
        pass
    except Exception as e:
        print(f"[Relay] 连接异常: {e}")
    finally:
        await relay.handle_disconnect(websocket)
        print(f"[Relay] 连接关闭: {websocket.remote_address}")


async def cleanup_task():
    """定期清理超时连接"""
    while True:
        await asyncio.sleep(CLEANUP_INTERVAL)
        await relay.cleanup_stale()


async def main():
    """启动服务器"""
    if not _WS_AVAILABLE:
        print("[RelayServer] websockets 未安装，请执行: pip install websockets")
        return
    print(f"[Relay] 信令中转服务器启动，端口: {RELAY_PORT}")
    print(f"[Relay] 最大房间数: {MAX_ROOMS}，每房间最大设备: {MAX_DEVICES_PER_ROOM}")

    async with serve(handler, "0.0.0.0", RELAY_PORT):
        asyncio.create_task(cleanup_task())
        await asyncio.Future()  # 永久运行


if __name__ == "__main__":
    asyncio.run(main())
