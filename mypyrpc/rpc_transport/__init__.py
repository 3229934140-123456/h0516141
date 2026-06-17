"""
传输层 (Transport Layer)

职责:
1. 管理单个 TCP 连接上的多路复用 (multiplexing)
   - 为每个请求分配递增 stream_id
   - 用 dict[stream_id -> Future] 挂起响应
   - 接收到响应时，根据 stream_id 唤醒对应 Future

2. 连接管理
   - 心跳 (PING/PONG) 保活
   - 连接断开通知所有挂起请求失败

3. 背压 (Backpressure) 处理
   - 发送队列有最大长度，超出后拒绝新请求 (BACKPRESSURE 错误)
   - 采用 asyncio.Queue 作为内部缓冲，qsize() 作为水位线
   - 高水位: 暂停调用方 (raise)，低水位: 恢复

4. 帧读写
   - 用 asyncio.StreamReader/StreamWriter 读写原始字节
   - 用 FrameReader 增量解析帧
   - 后台协程持续读帧并分发

对外接口:
  - MultiplexedConnection.send_frame(frame) -> None     (写，带背压)
  - MultiplexedConnection.request(frame, timeout) -> result (请求-响应模式)
  - MultiplexedConnection.on_frame(callback)            (入站帧回调，服务端用)
  - MultiplexedConnection.close() / .closed_event
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Awaitable, Callable, Dict, Optional

from mypyrpc.rpc_codec import (
    Frame, FrameType, FrameReader, encode_frame,
    RPCError, ErrorCode, make_error, make_response,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 背压感知的发送队列
# ---------------------------------------------------------------------------

class BoundedSendQueue:
    """
    有界发送队列 —— 实现背压：
      - HIGH_WATERMARK: 超过此值时拒绝新 send
      - LOW_WATERMARK:  降到此值后恢复
    队列满时 send_frame() 立即抛 RPCError(BACKPRESSURE)，
    调用方可以降级、重试、或转其他连接。
    """

    def __init__(self, writer: asyncio.StreamWriter,
                 high_watermark: int = 1024,
                 low_watermark: int = 256):
        self._writer = writer
        self._queue: "asyncio.Queue[bytes]" = asyncio.Queue(maxsize=high_watermark + 256)
        self._high = high_watermark
        self._low = low_watermark
        self._paused = False
        self._drain_task: Optional[asyncio.Task] = None
        self._closed = False

    def start(self):
        self._drain_task = asyncio.create_task(self._drain_loop())

    def __len__(self) -> int:
        return self._queue.qsize()

    @property
    def paused(self) -> bool:
        return self._paused

    def put(self, raw: bytes) -> None:
        if self._closed:
            raise RPCError(ErrorCode.CONNECTION_CLOSED, "Send queue closed")
        if self._queue.qsize() >= self._high:
            self._paused = True
            raise RPCError(
                ErrorCode.BACKPRESSURE,
                f"Send queue overflow ({self._queue.qsize()} >= {self._high})",
            )
        self._queue.put_nowait(raw)

    async def _drain_loop(self):
        """后台循环：持续把队列字节写入 socket，并等待 drain 完成"""
        try:
            while not self._closed:
                raw = await self._queue.get()
                try:
                    self._writer.write(raw)
                    # 当 socket 缓冲区高水位时，drain() 会挂起直到可写
                    await self._writer.drain()
                except (ConnectionError, OSError, asyncio.CancelledError):
                    break
                finally:
                    self._queue.task_done()
                # 恢复
                if self._paused and self._queue.qsize() <= self._low:
                    self._paused = False
        except Exception as e:  # pragma: no cover
            logger.error("Send queue drain error: %s", e)
        finally:
            self._closed = True

    async def close(self):
        self._closed = True
        if self._drain_task and not self._drain_task.done():
            self._drain_task.cancel()
            try:
                await self._drain_task
            except asyncio.CancelledError:
                pass


# ---------------------------------------------------------------------------
# 多路复用连接
# ---------------------------------------------------------------------------

class MultiplexedConnection:
    """
    多路复用的 TCP 连接。

    请求多路复用原理:
      1. 客户端用 _next_stream_id (原子递增) 分配唯一请求 ID
      2. 发出 REQUEST 帧前，创建 Future 放入 _pending[stream_id]
      3. 读循环收到 RESPONSE/ERROR 帧时，根据 stream_id 找到 Future
         并 set_result / set_exception 唤醒调用方

    连接断开:
      close() 或 socket 出错时，遍历 _pending 全部 set_exception(CONNECTION_CLOSED)
    """

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                 is_client: bool = True,
                 send_high_watermark: int = 1024,
                 ping_interval_ms: int = 30000,
                 ping_timeout_ms: int = 10000):
        self._reader = reader
        self._writer = writer
        self._is_client = is_client
        self._addr = writer.get_extra_info("peername")

        self._sendq = BoundedSendQueue(writer, high_watermark=send_high_watermark)
        self._frame_reader = FrameReader()

        # 多路复用: stream_id -> (future, deadline_ts)
        self._pending: Dict[int, "asyncio.Future[Any]"] = {}
        self._deadlines: Dict[int, float] = {}
        self._next_stream_id = 1 if is_client else 0  # 客户端用奇数/服务端用偶数亦可
        self._id_lock = asyncio.Lock()

        # 入站帧回调 (服务端用: 处理 REQUEST; 客户端也可以自定义)
        self._on_frame_cb: Optional[Callable[[Frame, "MultiplexedConnection"], Awaitable[None]]] = None

        self.closed_event = asyncio.Event()
        self._closed = False
        self._read_task: Optional[asyncio.Task] = None
        self._ping_task: Optional[asyncio.Task] = None
        self._ping_interval = ping_interval_ms / 1000
        self._ping_timeout = ping_timeout_ms / 1000
        self._pong_event: Optional[asyncio.Event] = None

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------

    def start(self, on_frame_cb: Optional[Callable] = None):
        if on_frame_cb is not None:
            self._on_frame_cb = on_frame_cb
        self._sendq.start()
        self._read_task = asyncio.create_task(self._read_loop())
        self._ping_task = asyncio.create_task(self._ping_loop())
        # 超时清理协程
        asyncio.create_task(self._timeout_cleaner_loop())

    def set_frame_handler(self, cb: Callable[[Frame, "MultiplexedConnection"], Awaitable[None]]):
        self._on_frame_cb = cb

    @property
    def is_closed(self) -> bool:
        return self._closed

    @property
    def peer_name(self):
        return self._addr

    @property
    def pending_count(self) -> int:
        return len(self._pending)

    async def close(self):
        if self._closed:
            return
        self._closed = True
        # 让所有挂起请求失败
        err = RPCError(ErrorCode.CONNECTION_CLOSED, f"Connection to {self._addr} closed")
        for sid, fut in list(self._pending.items()):
            if not fut.done():
                fut.set_exception(err)
            self._pending.pop(sid, None)
        self._deadlines.clear()
        try:
            await self._sendq.close()
            self._writer.close()
            await self._writer.wait_closed()
        except Exception:
            pass
        for t in (self._read_task, self._ping_task):
            if t and not t.done():
                t.cancel()
                try:
                    await t
                except asyncio.CancelledError:
                    pass
        self.closed_event.set()

    # ------------------------------------------------------------------
    # 发送 / 请求
    # ------------------------------------------------------------------

    def send_frame(self, frame: Frame):
        """立即发送一帧 (背压: 队列满则抛 RPCError)"""
        raw = encode_frame(frame)
        self._sendq.put(raw)

    async def request(self, frame: Frame, timeout_ms: int = 5000) -> Any:
        """
        请求-响应模式: 发送帧并阻塞到对应响应返回。
        - 用递增 stream_id 匹配 (frame.stream_id 会被覆写)
        - 超时自动取消等待并向对端发 CANCEL 帧
        """
        async with self._id_lock:
            sid = self._next_stream_id
            self._next_stream_id += 2 if not self._is_client else 1
            # 避免 0 （0 保留给无流）
            if sid == 0:
                sid = self._next_stream_id
                self._next_stream_id += 1
        frame.stream_id = sid

        if self._closed:
            raise RPCError(ErrorCode.CONNECTION_CLOSED, "Connection already closed")

        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        self._pending[sid] = fut
        self._deadlines[sid] = loop.time() + timeout_ms / 1000

        try:
            self.send_frame(frame)
        except Exception as e:
            self._pending.pop(sid, None)
            self._deadlines.pop(sid, None)
            if not fut.done():
                fut.set_exception(e)
            raise

        try:
            return await asyncio.wait_for(fut, timeout=timeout_ms / 1000 + 0.5)
        except asyncio.TimeoutError:
            # 超时: 本地抛异常 + 通知对端取消
            self._pending.pop(sid, None)
            self._deadlines.pop(sid, None)
            if not fut.done():
                fut.set_exception(RPCError(ErrorCode.TIMEOUT,
                                           f"Request {sid} timed out after {timeout_ms}ms"))
            # 发 CANCEL (非阻塞)
            try:
                if not self._closed:
                    self.send_frame(Frame(FrameType.CANCEL, sid))
            except Exception:
                pass
            raise
        except RPCError:
            raise
        finally:
            # 清理
            self._pending.pop(sid, None)
            self._deadlines.pop(sid, None)

    # ------------------------------------------------------------------
    # 读循环：帧分发
    # ------------------------------------------------------------------

    async def _read_loop(self):
        try:
            while not self._closed:
                data = await self._reader.read(65536)
                if not data:  # EOF
                    break
                self._frame_reader.feed(data)
                while self._frame_reader.has_frame():
                    frame = next(self._frame_reader)
                    await self._dispatch_frame(frame)
        except (ConnectionError, OSError, asyncio.CancelledError) as e:
            logger.info("Connection %s read error: %s", self._addr, e)
        except RPCError as e:
            logger.error("Protocol error on %s: %s", self._addr, e)
        except Exception as e:  # pragma: no cover
            logger.exception("Unexpected error in read loop: %s", e)
        finally:
            await self.close()

    async def _dispatch_frame(self, frame: Frame):
        """
        帧分发策略:
        - RESPONSE/ERROR: 按 stream_id 命中 _pending 并唤醒
        - PING: 回 PONG
        - PONG: 置位 _pong_event
        - CANCEL: 服务端可以根据 stream_id 中断处理 (此处清理 pending)
        - REQUEST/SETUP: 交给 on_frame_cb 上层处理 (服务端分发器)
        """
        ft = frame.frame_type

        if ft == FrameType.PING:
            try:
                self.send_frame(Frame(FrameType.PONG, frame.stream_id))
            except Exception:
                pass
            return

        if ft == FrameType.PONG:
            if self._pong_event:
                self._pong_event.set()
            return

        if ft == FrameType.CANCEL:
            # 对端要求取消 —— 服务端可在 _on_frame_cb 里做真正中断
            # 这里仅作为一种通用信号，转发给上层
            pass

        if ft in (FrameType.RESPONSE, FrameType.ERROR):
            fut = self._pending.pop(frame.stream_id, None)
            self._deadlines.pop(frame.stream_id, None)
            if fut and not fut.done():
                if ft == FrameType.ERROR:
                    err = RPCError.from_dict(frame.header)
                    fut.set_exception(err)
                else:
                    fut.set_result(frame.payload)
            return

        # REQUEST / SETUP / 其他 → 上层
        if self._on_frame_cb:
            try:
                await self._on_frame_cb(frame, self)
            except Exception as e:
                logger.exception("Frame handler error: %s", e)
                # 回一个错误
                try:
                    self.send_frame(make_error(
                        frame.stream_id,
                        RPCError(ErrorCode.INTERNAL, f"Handler error: {e}"),
                    ))
                except Exception:
                    pass

    # ------------------------------------------------------------------
    # 心跳
    # ------------------------------------------------------------------

    async def _ping_loop(self):
        """客户端定期发 PING，若 PONG 超时则断连"""
        if not self._is_client:
            return
        try:
            while not self._closed:
                await asyncio.sleep(self._ping_interval)
                if self._closed:
                    break
                self._pong_event = asyncio.Event()
                try:
                    self.send_frame(Frame(FrameType.PING, 0))
                except RPCError:
                    break
                try:
                    await asyncio.wait_for(self._pong_event.wait(), timeout=self._ping_timeout)
                except asyncio.TimeoutError:
                    logger.warning("Ping timeout to %s, closing", self._addr)
                    await self.close()
                    break
        except asyncio.CancelledError:
            pass

    # ------------------------------------------------------------------
    # 超时清理器 (兜底，防止 request() 路径被阻塞导致的泄漏)
    # ------------------------------------------------------------------

    async def _timeout_cleaner_loop(self):
        while not self._closed:
            await asyncio.sleep(0.5)
            if not self._deadlines:
                continue
            now = asyncio.get_running_loop().time()
            expired = [sid for sid, dl in self._deadlines.items() if dl < now]
            for sid in expired:
                fut = self._pending.pop(sid, None)
                self._deadlines.pop(sid, None)
                if fut and not fut.done():
                    fut.set_exception(RPCError(ErrorCode.TIMEOUT,
                                               f"Request {sid} timed out (cleaner)"))


# ---------------------------------------------------------------------------
# 工厂函数
# ---------------------------------------------------------------------------

async def connect(host: str, port: int, **kwargs) -> MultiplexedConnection:
    """客户端: 连接到 RPC 服务端"""
    reader, writer = await asyncio.open_connection(host, port)
    conn = MultiplexedConnection(reader, writer, is_client=True, **kwargs)
    conn.start()
    return conn


async def serve(host: str, port: int,
                on_accept: Callable[[MultiplexedConnection], Awaitable[None]],
                **kwargs):
    """服务端: 监听并接受连接"""
    async def _cb(reader, writer):
        conn = MultiplexedConnection(reader, writer, is_client=False, **kwargs)
        try:
            await on_accept(conn)
        except Exception as e:
            logger.exception("on_accept error: %s", e)
        finally:
            await conn.close()

    server = await asyncio.start_server(_cb, host, port)
    async with server:
        await server.serve_forever()
