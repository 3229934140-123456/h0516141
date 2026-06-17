"""
客户端存根 (Client Stub)

职责:
1. RPCClient: 管理到服务端的连接 (可带连接池 / 自动重连)
2. RPCStub:   提供 call() 方法，被 IDL 生成的 *Client 类使用
               - 调用底层 connection.request() 发送 REQUEST 帧
               - 阻塞等待对应 stream_id 的响应
               - 超时自动失败，连接断开所有挂起请求失败

RPCStub 还提供 encode_value / decode_value 让生成代码统一编解码，
使得业务调用看起来就是普通的 async 方法。

连接池/自动重连策略 (可选):
  - RPCClient 默认用单连接，暴露 acquire() / release()
  - 连接断开后 acquire() 会自动触发重连
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Dict, List, Optional

from mypyrpc.rpc_codec import (
    Frame, FrameType, RPCError, ErrorCode,
    make_request, encode_value, decode_value,
)
from mypyrpc.rpc_transport import MultiplexedConnection, connect

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# RPCStub: 供生成代码使用的调用代理
# ---------------------------------------------------------------------------

class RPCStub:
    """
    对 MultiplexedConnection 的薄封装，主要价值:
    1. 给 IDL 生成的 *Client 类提供稳定的 call() API
    2. 统一 encode/decode (Stub 提供给生成代码的参数名)
    3. 为未来的重试 / 连接切换留钩子
    """

    def __init__(self, connection_provider):
        """
        connection_provider: 一个可 await 的 callable，返回 MultiplexedConnection。
          - 简单用法: lambda: conn
          - 连接池/重连: RPCClient 实例的 acquire 方法
        """
        self._provider = connection_provider
        # 临时保留最近一次成功的连接 (优化: 避免每次都 acquire)
        self._last_conn: Optional[MultiplexedConnection] = None

    # 给生成代码用的编解码别名
    @staticmethod
    def encode_value(value: Any, type_name: str) -> Any:
        return encode_value(value, type_name)

    @staticmethod
    def decode_value(raw: Any, type_name: str) -> Any:
        return decode_value(raw, type_name)

    async def _get_conn(self) -> MultiplexedConnection:
        if self._last_conn and not self._last_conn.is_closed:
            return self._last_conn
        conn = await self._provider()
        self._last_conn = conn
        return conn

    async def call(self, service: str, method: str,
                   payload: Any, timeout_ms: int = 5000,
                   retry_on_conn_error: int = 0) -> Any:
        """
        发起一次 RPC 调用:
          1. 获取连接 (可触发重连)
          2. 组装 REQUEST 帧 (make_request)
          3. 调用 connection.request() —— 内部会分配 stream_id、
             挂 Future、等待响应、超时、发 CANCEL
          4. 可选的重试 (仅对连接错误)

        返回: 反序列化后的 payload (可能是编码后的 dict，由生成代码 decode)
        """
        last_err: Optional[Exception] = None
        attempts = 1 + max(0, retry_on_conn_error)
        for attempt in range(attempts):
            try:
                conn = await self._get_conn()
                frame = make_request(0, service, method, payload)
                return await conn.request(frame, timeout_ms=timeout_ms)
            except RPCError as e:
                # 只有连接关闭才重试
                if e.code != ErrorCode.CONNECTION_CLOSED or attempt == attempts - 1:
                    raise
                last_err = e
                self._last_conn = None
                await asyncio.sleep(min(0.05 * (2 ** attempt), 0.5))
            except (ConnectionError, OSError) as e:
                if attempt == attempts - 1:
                    raise RPCError(ErrorCode.CONNECTION_CLOSED,
                                   f"Connection error after {attempts} attempts: {e}")
                last_err = e
                self._last_conn = None
                await asyncio.sleep(min(0.05 * (2 ** attempt), 0.5))
        # should not reach here
        raise last_err or RPCError(ErrorCode.INTERNAL, "call failed")


# ---------------------------------------------------------------------------
# RPCClient: 连接管理 (单连接 / 连接池 / 自动重连)
# ---------------------------------------------------------------------------

class RPCClient:
    """
    客户端入口:
      - 管理到 (host, port) 的连接
      - 可选: 连接池 size > 1 时按轮转分发
      - 自动重连: 连接断开后下一次 acquire() 自动新建
      - 暴露 create_stub() 给生成代码

    典型用法:
        client = RPCClient("127.0.0.1", 8888, pool_size=2)
        stub = client.create_stub()
        calc = CalculatorClient(stub)
        result = await calc.Add(1, 2)
    """

    def __init__(self, host: str, port: int,
                 pool_size: int = 1,
                 auto_reconnect: bool = True,
                 reconnect_backoff_ms: int = 200,
                 reconnect_max_delay_ms: int = 5000,
                 **transport_kwargs):
        self._host = host
        self._port = port
        self._pool_size = max(1, pool_size)
        self._auto = auto_reconnect
        self._backoff = reconnect_backoff_ms / 1000
        self._max_delay = reconnect_max_delay_ms / 1000
        self._tkw = transport_kwargs

        self._pool: List[Optional[MultiplexedConnection]] = [None] * self._pool_size
        self._pool_locks: List[asyncio.Lock] = [asyncio.Lock() for _ in range(self._pool_size)]
        self._rr = 0  # round-robin 指针
        self._closed = False
        self._conn_attempts = 0  # 失败重连次数 (用于指数退避)

    # ------------------------------------------------------------------
    # 连接池
    # ------------------------------------------------------------------

    async def acquire(self) -> MultiplexedConnection:
        """从连接池取一个连接，必要时建立新连接。"""
        if self._closed:
            raise RPCError(ErrorCode.CONNECTION_CLOSED, "RPCClient is closed")
        idx = self._rr % self._pool_size
        self._rr = (self._rr + 1) % self._pool_size

        lock = self._pool_locks[idx]
        async with lock:
            conn = self._pool[idx]
            if conn and not conn.is_closed:
                self._conn_attempts = 0
                return conn
            # 需要 (重) 连
            delay = 0.0
            if self._conn_attempts > 0:
                delay = min(self._backoff * (2 ** (self._conn_attempts - 1)), self._max_delay)
                await asyncio.sleep(delay)
            try:
                conn = await connect(self._host, self._port, **self._tkw)
                self._pool[idx] = conn
                self._conn_attempts = 0
                return conn
            except (ConnectionError, OSError, asyncio.TimeoutError) as e:
                self._conn_attempts += 1
                if not self._auto:
                    raise RPCError(ErrorCode.CONNECTION_CLOSED,
                                   f"Failed to connect: {e}")
                raise RPCError(ErrorCode.CONNECTION_CLOSED,
                               f"Connect failed (attempt #{self._conn_attempts}, "
                               f"backoff {delay:.2f}s): {e}")

    # ------------------------------------------------------------------
    # 便捷 API
    # ------------------------------------------------------------------

    def create_stub(self) -> RPCStub:
        return RPCStub(self.acquire)

    async def close(self):
        if self._closed:
            return
        self._closed = True
        for i in range(self._pool_size):
            conn = self._pool[i]
            if conn:
                try:
                    await conn.close()
                except Exception:
                    pass
            self._pool[i] = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.close()
