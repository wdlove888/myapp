"""
工单系统 - WebSocket 服务端
部署于 Railway / Render 等免费云平台
"""

import asyncio
import json
import logging
import os
import uuid
from datetime import datetime

import websockets
from websockets.server import WebSocketServerProtocol

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# 连接池：role -> websocket
connections: dict[str, WebSocketServerProtocol] = {}

# 工单缓存：order_id -> order_data（仅缓存未回复工单，供B端重连补发）
pending_orders: dict[str, dict] = {}


def now_str() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


async def send_json(ws: WebSocketServerProtocol, data: dict):
    """安全发送 JSON 消息"""
    try:
        await ws.send(json.dumps(data, ensure_ascii=False))
    except Exception as e:
        logger.warning(f"发送消息失败: {e}")


async def broadcast_to_role(role: str, data: dict):
    """向指定角色发送消息"""
    ws = connections.get(role)
    if ws:
        await send_json(ws, data)
    else:
        logger.info(f"角色 {role} 未连接，消息暂存")


async def handler(websocket: WebSocketServerProtocol):
    """处理每个客户端连接"""
    client_role = None
    remote = websocket.remote_address
    logger.info(f"新连接: {remote}")

    try:
        # 第一条消息必须是注册消息
        raw = await asyncio.wait_for(websocket.recv(), timeout=30)
        msg = json.loads(raw)

        if msg.get("type") != "register" or msg.get("role") not in ("A", "B"):
            await send_json(websocket, {
                "type": "error",
                "message": "请先发送注册消息: {\"type\": \"register\", \"role\": \"A\"} 或 \"B\""
            })
            return

        client_role = msg["role"]

        # 踢掉同角色旧连接
        old_ws = connections.get(client_role)
        if old_ws and old_ws != websocket:
            logger.info(f"角色 {client_role} 重新连接，断开旧连接")
            try:
                await old_ws.close(1001, "新连接替代")
            except Exception:
                pass

        connections[client_role] = websocket
        logger.info(f"角色 {client_role} 已注册，来自 {remote}")

        # 通知对端上线
        other_role = "B" if client_role == "A" else "A"
        await broadcast_to_role(other_role, {
            "type": "peer_online",
            "role": client_role,
            "timestamp": now_str()
        })

        # 告知自己连接成功
        await send_json(websocket, {
            "type": "connected",
            "role": client_role,
            "peer_online": other_role in connections,
            "timestamp": now_str()
        })

        # B端重连时，补发所有未回复的工单
        if client_role == "B" and pending_orders:
            logger.info(f"向B端补发 {len(pending_orders)} 条未回复工单")
            for order in pending_orders.values():
                await send_json(websocket, order)

        # 主消息循环
        async for raw_msg in websocket:
            try:
                data = json.loads(raw_msg)
                msg_type = data.get("type")
                logger.info(f"[{client_role}] 收到消息类型: {msg_type}")

                if msg_type == "new_order":
                    # A 发工单 → 存缓存 → 转发给 B
                    order_id = data.get("order_id") or str(uuid.uuid4())
                    data["order_id"] = order_id
                    data["timestamp"] = data.get("timestamp", now_str())
                    pending_orders[order_id] = data
                    logger.info(f"新工单 #{order_id[:8]}: {data.get('title')}")

                    # 转发给 B
                    await broadcast_to_role("B", data)

                    # 确认 A 发送成功
                    await send_json(websocket, {
                        "type": "order_sent",
                        "order_id": order_id,
                        "timestamp": now_str()
                    })

                elif msg_type == "reply":
                    # B 回复工单 → 从缓存移除 → 转发给 A
                    order_id = data.get("order_id")
                    data["timestamp"] = data.get("timestamp", now_str())

                    if order_id in pending_orders:
                        del pending_orders[order_id]
                        logger.info(f"工单 #{order_id[:8]} 已回复，移出缓存")

                    # 转发给 A
                    await broadcast_to_role("A", data)

                    # 通知 A 工单状态更新
                    await broadcast_to_role("A", {
                        "type": "status_update",
                        "order_id": order_id,
                        "status": "replied",
                        "timestamp": now_str()
                    })

                    # 确认 B 提交成功
                    await send_json(websocket, {
                        "type": "reply_sent",
                        "order_id": order_id,
                        "timestamp": now_str()
                    })

                elif msg_type == "ping":
                    await send_json(websocket, {"type": "pong", "timestamp": now_str()})

                else:
                    logger.warning(f"未知消息类型: {msg_type}")

            except json.JSONDecodeError:
                logger.warning(f"[{client_role}] 收到非JSON消息")
            except Exception as e:
                logger.error(f"[{client_role}] 处理消息异常: {e}")

    except asyncio.TimeoutError:
        logger.warning(f"{remote} 注册超时，断开")
    except websockets.exceptions.ConnectionClosed as e:
        logger.info(f"[{client_role or '未注册'}] 连接关闭: {e.code} {e.reason}")
    except Exception as e:
        logger.error(f"[{client_role or '未注册'}] 异常: {e}")
    finally:
        # 清理连接
        if client_role and connections.get(client_role) == websocket:
            del connections[client_role]
            logger.info(f"角色 {client_role} 已下线")

            # 通知对端下线
            other_role = "B" if client_role == "A" else "A"
            await broadcast_to_role(other_role, {
                "type": "peer_offline",
                "role": client_role,
                "timestamp": now_str()
            })


async def main():
    port = int(os.environ.get("PORT", 8765))
    host = "0.0.0.0"

    logger.info(f"工单系统服务器启动，监听 {host}:{port}")

    async with websockets.serve(
        handler,
        host,
        port,
        ping_interval=30,    # 每30秒发送ping，保持连接活跃
        ping_timeout=10,
        max_size=10 * 1024 * 1024,  # 最大消息10MB（支持图片传输）
        close_timeout=5,
    ):
        logger.info("服务器就绪，等待连接...")
        await asyncio.Future()  # 永久运行


if __name__ == "__main__":
    asyncio.run(main())
