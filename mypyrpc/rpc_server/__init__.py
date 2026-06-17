"""
服务端骨架 (Server Skeleton)

职责:
1. 服务注册表: service_name -> method_name -> MethodHandler
2. 请求分发器: 收到 REQUEST 帧时，根据 header["svc"] + header["m"]
   查注册表，调用对应 handler
3. 服务端启动: accept 连接后，把分发器绑定为帧处理器
4. 每个请求在独立协程中处理，不阻塞其他请求的 IO

MethodHandler 是一个抽象接口，由代码生成器的 register_xxx() 生成具体子类。
用户通过继承 IDL 生成的 *Handler 抽象类来实现业务逻辑。

为避免慢客户端 / 慢 handler 堆积，提供:
  - 每个连接最大并发处理数 (max_concurrent_per_conn)
  - 超出后返回 BACKPRESSURE 错误
"""

from __future__ import annotations

import abc
import asyncio
import logging
from typing import Any, Awaitable, Callable, Dict, Optional

from mypyrpc.rpc_codec import (
    Frame, FrameType, RPCError, ErrorCode,
    make_response, make_error, encode_value, decode_value,
)
from mypyrpc.rpc_transport import MultiplexedConnection, serve

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 方法处理器抽象
# ---------------------------------------------------------------------------

class MethodHandler(abc.ABC):
    """单个方法的处理器，由代码生成器创建子类。"""

    @abc.abstractmethod
    async def handle(self, payload: Dict, stub: "ServerCallContext") -> Any:
        """
        处理请求，返回可序列化的响应体 (已编码的值)。
        抛出的异常会被包装为 ERROR 帧返回。
        """
        ...


# ---------------------------------------------------------------------------
# 调用上下文 (传递给 handler)
# ---------------------------------------------------------------------------

class ServerCallContext:
    """
    服务端调用上下文，供 handler 中使用:
      - conn:       底层连接 (可用来反向调用客户端、取元数据)
      - stream_id:  当前请求 stream_id
      - cancelled:  是否已被客户端取消
      - cancel_event: 客户端 CANCEL 到来时触发
    也提供 encode/decode 便捷方法。
    """

    def __init__(self, conn: MultiplexedConnection, stream_id: int):
        self.conn = conn
        self.stream_id = stream_id
        self.cancelled = False
        self.cancel_event = asyncio.Event()

    def cancel(self):
        self.cancelled = True
        self.cancel_event.set()

    # 便捷编解码 (和生成代码里的 stub 参数保持一致)
    @staticmethod
    def encode_value(value: Any, type_name: str) -> Any:
        return encode_value(value, type_name)

    @staticmethod
    def decode_value(raw: Any, type_name: str) -> Any:
        return decode_value(raw, type_name)


# ---------------------------------------------------------------------------
# 服务注册表
# ---------------------------------------------------------------------------

class ServiceRegistry:
    """
    全局注册表:
      - register(service, method, handler)
      - lookup(service, method) -> handler | None
    """

    def __init__(self):
        self._handlers: Dict[str, Dict[str, MethodHandler]] = {}

    def register(self, service: str, method: str, handler: MethodHandler):
        self._handlers.setdefault(service, {})[method] = handler
        logger.info("Registered %s.%s", service, method)

    def lookup(self, service: str, method: str) -> Optional[MethodHandler]:
        return self._handlers.get(service, {}).get(method)

    def unregister(self, service: str, method: Optional[str] = None):
        if method is None:
            self._handlers.pop(service, None)
        else:
            self._handlers.get(service, {}).pop(method, None)

    def list_services(self) -> Dict[str, list]:
        return {s: list(m.keys()) for s, m in self._handlers.items()}


# 全局默认注册表 (IDL 生成代码会使用它)
service_registry = ServiceRegistry()


# ---------------------------------------------------------------------------
# 请求分发器
# ---------------------------------------------------------------------------

class RequestDispatcher:
    """
    接收 REQUEST 帧，查表调用 handler，把结果写回连接。

    分发策略:
      1. 解析 header 中的 svc + m
      2. 在 registry 查找 handler
      3. 用 per-conn 计数器控制并发 (非阻塞 CAS)
      4. 为每个请求创建独立协程处理 (不阻塞读循环)
      5. 捕获所有异常，转为 ERROR 帧
    """

    def __init__(self, registry: Optional[ServiceRegistry] = None,
                 max_concurrent_per_conn: int = 512):
        self._registry = registry or service_registry
        self._max_concurrent = max_concurrent_per_conn
        # 每个连接: counter (dict + lock-free 原子增减，必要时用 Lock)
        self._counts: Dict[int, int] = {}
        self._counts_lock: Dict[int, asyncio.Lock] = {}

    def bind(self, conn: MultiplexedConnection):
        """把分发器绑定为连接的帧处理器"""
        cid = id(conn)
        self._counts[cid] = 0
        self._counts_lock[cid] = asyncio.Lock()
        conn.set_frame_handler(self.on_frame)

    async def on_frame(self, frame: Frame, conn: MultiplexedConnection):
        """作为 MultiplexedConnection 的 on_frame_cb"""
        if frame.frame_type == FrameType.CANCEL:
            # 客户端取消 —— 标记上下文 (如果上下文被存储)
            ctx: Optional[ServerCallContext] = getattr(
                conn, f"_ctx_{frame.stream_id}", None)
            if ctx:
                ctx.cancel()
                try:
                    delattr(conn, f"_ctx_{frame.stream_id}")
                except AttributeError:
                    pass
            return

        if frame.frame_type != FrameType.REQUEST:
            return

        sid = frame.stream_id
        svc = frame.header.get("svc", "")
        method = frame.header.get("m", "")

        handler = self._registry.lookup(svc, method)
        if handler is None:
            err = RPCError(
                ErrorCode.METHOD_NOT_FOUND,
                f"Method {svc}.{method} not found",
                {"available": self._registry.list_services()},
            )
            try:
                conn.send_frame(make_error(sid, err))
            except Exception:
                pass
            return

        cid = id(conn)
        lock = self._counts_lock.get(cid)
        if lock is None:
            lock = asyncio.Lock()
            self._counts_lock[cid] = lock
            self._counts[cid] = 0

        # 非阻塞地尝试计数 +1 (用 try/finally 模式检查)
        admitted = False
        async with lock:
            if self._counts[cid] < self._max_concurrent:
                self._counts[cid] += 1
                admitted = True

        if not admitted:
            err = RPCError(
                ErrorCode.BACKPRESSURE,
                f"Too many concurrent requests on conn, limit={self._max_concurrent}",
            )
            try:
                conn.send_frame(make_error(sid, err))
            except Exception:
                pass
            return

        # 创建上下文，挂到 conn 上 (供 CANCEL 使用)
        ctx = ServerCallContext(conn, sid)
        setattr(conn, f"_ctx_{sid}", ctx)

        # 在独立任务中处理，释放读循环
        asyncio.create_task(self._run_handler(
            handler, frame.payload, ctx, conn, cid,
        ))

    async def _run_handler(
        self,
        handler: MethodHandler,
        payload: Any,
        ctx: ServerCallContext,
        conn: MultiplexedConnection,
        conn_id: int,
    ):
        sid = ctx.stream_id
        try:
            result = await handler.handle(payload or {}, ctx)
            if not ctx.cancelled and not conn.is_closed:
                try:
                    conn.send_frame(make_response(sid, result))
                except RPCError as e:
                    # 背压等写错误
                    conn.send_frame(make_error(sid, e))
        except RPCError as e:
            if not ctx.cancelled and not conn.is_closed:
                try:
                    conn.send_frame(make_error(sid, e))
                except Exception:
                    pass
        except Exception as e:
            logger.exception("Handler for stream %s raised", sid)
            if not ctx.cancelled and not conn.is_closed:
                try:
                    conn.send_frame(make_error(
                        sid, RPCError(ErrorCode.INTERNAL,
                                      f"Internal error: {type(e).__name__}: {e}")))
                except Exception:
                    pass
        finally:
            lock = self._counts_lock.get(conn_id)
            if lock is not None:
                async with lock:
                    self._counts[conn_id] = max(0, self._counts.get(conn_id, 1) - 1)
            try:
                delattr(conn, f"_ctx_{sid}")
            except AttributeError:
                pass


# ---------------------------------------------------------------------------
# RPC Server 启动器
# ---------------------------------------------------------------------------

class RPCServer:
    """简化的服务端入口"""

    def __init__(self, host: str = "127.0.0.1", port: int = 8888,
                 registry: Optional[ServiceRegistry] = None,
                 dispatcher: Optional[RequestDispatcher] = None,
                 max_concurrent_per_conn: int = 512,
                 **transport_kwargs):
        self.host = host
        self.port = port
        self.registry = registry or service_registry
        self.dispatcher = dispatcher or RequestDispatcher(
            self.registry, max_concurrent_per_conn=max_concurrent_per_conn)
        self._transport_kwargs = transport_kwargs

    async def _on_accept(self, conn: MultiplexedConnection):
        self.dispatcher.bind(conn)
        conn.start()
        logger.info("Client connected: %s", conn.peer_name)
        await conn.closed_event.wait()
        logger.info("Client disconnected: %s", conn.peer_name)

    async def run_forever(self):
        logger.info("RPC server listening on %s:%s", self.host, self.port)
        await serve(self.host, self.port, self._on_accept, **self._transport_kwargs)
