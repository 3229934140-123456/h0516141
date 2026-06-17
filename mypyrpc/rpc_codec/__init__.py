"""
协议编解码层 (Codec)

帧格式 (二进制协议，所有整数大端序 big-endian):
----------------------------------------------------------------
| 字节数  | 字段          | 说明                                   |
|---------|--------------|----------------------------------------|
| 4       | MAGIC        | 魔数 0x5250434B ("RPCR")               |
| 1       | VERSION      | 协议版本，当前为 1                      |
| 1       | FRAME_TYPE   | 帧类型 (FrameType 枚举)                |
| 4       | STREAM_ID    | 请求 ID，用于多路复用匹配响应           |
| 4       | PAYLOAD_LEN  | payload 字节数 (N)                     |
| 4       | HEADER_LEN   | header JSON 字节数 (H)                 |
| H       | HEADER_JSON  | JSON 编码的头信息 (服务名/方法名/错误码) |
| N       | PAYLOAD      | msgpack 编码的请求/响应体               |
----------------------------------------------------------------

- STREAM_ID: 客户端生成的递增唯一 ID；服务端响应使用相同 ID
- 多路复用：同一连接上并发请求通过 STREAM_ID 区分
- 最大帧大小: 64MB (防攻击)
"""

from __future__ import annotations

import enum
import json
import struct
import io
from typing import Any, Dict, Optional, Tuple

# 第三方 msgpack 用于高效序列化
try:
    import msgpack
except ImportError:  # pragma: no cover
    msgpack = None


# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------

MAGIC = 0x5250434B          # "RPCR"
VERSION = 1
MAX_FRAME_SIZE = 64 * 1024 * 1024  # 64 MB
HEADER_SIZE = 4 + 1 + 1 + 4 + 4 + 4  # = 18 bytes


class FrameType(enum.IntEnum):
    """帧类型枚举"""
    REQUEST = 1        # 客户端 → 服务端: 方法调用
    RESPONSE = 2       # 服务端 → 客户端: 方法返回
    ERROR = 3          # 服务端 → 客户端: 方法异常
    PING = 4           # 心跳请求
    PONG = 5           # 心跳响应
    CANCEL = 6         # 客户端 → 服务端: 取消请求
    SETUP = 7          # 连接建立后的协商


class RPCError(Exception):
    """RPC 层异常基类"""
    def __init__(self, code: int, message: str, details: Any = None):
        super().__init__(f"[RPC:{code}] {message}")
        self.code = code
        self.message = message
        self.details = details

    def to_dict(self) -> Dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": self.details}

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "RPCError":
        return cls(d.get("code", -1), d.get("message", "unknown"), d.get("details"))


class ErrorCode:
    """通用错误码"""
    OK = 0
    TIMEOUT = 1
    CANCELLED = 2
    CONNECTION_CLOSED = 3
    SERVICE_NOT_FOUND = 4
    METHOD_NOT_FOUND = 5
    INVALID_ARGUMENT = 6
    INTERNAL = 7
    BACKPRESSURE = 8


# ---------------------------------------------------------------------------
# 序列化 / 反序列化 (值层面)
# ---------------------------------------------------------------------------

def _msgpack_pack(obj: Any) -> bytes:
    if msgpack is not None:
        return msgpack.packb(obj, use_bin_type=True)
    # fallback: 用 pickle-less 纯 Python JSON + 特殊编码
    return json.dumps(obj, ensure_ascii=False).encode("utf-8")


def _msgpack_unpack(data: bytes) -> Any:
    if msgpack is not None:
        return msgpack.unpackb(data, raw=False, strict_map_key=False)
    return json.loads(data.decode("utf-8"))


_TYPE_ENCODERS = {}
_TYPE_DECODERS = {}


def register_type(type_name: str, encoder, decoder):
    """为自定义类型注册编码器 / 解码器"""
    _TYPE_ENCODERS[type_name] = encoder
    _TYPE_DECODERS[type_name] = decoder


def encode_value(value: Any, type_name: str) -> Any:
    """将 Python 值编码为可序列化的基本类型"""
    enc = _TYPE_ENCODERS.get(type_name)
    if enc:
        return enc(value)
    # 基础类型直接返回
    if type_name in ("bool", "i8", "i16", "i32", "i64", "u8", "u16", "u32", "u64",
                     "f32", "f64", "string", "bytes", "int", "float", "str"):
        if value is None:
            return None
        if type_name == "string":
            return str(value)
        if type_name == "bytes":
            return list(bytes(value)) if isinstance(value, (bytes, bytearray)) else value
        return value
    if type_name == "list":
        return [encode_value(v, "any") for v in value] if value else value
    if type_name == "map":
        return {str(k): encode_value(v, "any") for k, v in value.items()} if value else value
    # 结构体: 尝试 to_dict
    if hasattr(value, "to_dict"):
        return value.to_dict()
    return value


def decode_value(raw: Any, type_name: str) -> Any:
    """从基本类型解码为 Python 值"""
    dec = _TYPE_DECODERS.get(type_name)
    if dec:
        return dec(raw)
    if raw is None:
        return None
    if type_name in ("i8", "i16", "i32", "i64", "u8", "u16", "u32", "u64", "int"):
        return int(raw)
    if type_name in ("f32", "f64", "float"):
        return float(raw)
    if type_name == "string" or type_name == "str":
        return str(raw)
    if type_name == "bytes":
        return bytes(raw) if isinstance(raw, list) else raw
    if type_name == "bool":
        return bool(raw)
    return raw


# ---------------------------------------------------------------------------
# 帧编解码 (Frame Layer)
# ---------------------------------------------------------------------------

class Frame:
    """协议帧"""
    __slots__ = ("frame_type", "stream_id", "header", "payload")

    def __init__(self, frame_type: FrameType, stream_id: int,
                 header: Optional[Dict] = None, payload: Any = None):
        self.frame_type = frame_type
        self.stream_id = stream_id
        self.header = header or {}
        self.payload = payload


def encode_frame(frame: Frame) -> bytes:
    """将 Frame 编码为二进制字节串"""
    header_bytes = json.dumps(frame.header, ensure_ascii=False).encode("utf-8")
    payload_bytes = _msgpack_pack(frame.payload) if frame.payload is not None else b""

    total = HEADER_SIZE + len(header_bytes) + len(payload_bytes)
    if total > MAX_FRAME_SIZE:
        raise RPCError(ErrorCode.INVALID_ARGUMENT,
                       f"Frame too large: {total} > {MAX_FRAME_SIZE}")

    buf = bytearray(HEADER_SIZE)
    struct.pack_into(">I", buf, 0, MAGIC)
    buf[4] = VERSION
    buf[5] = int(frame.frame_type)
    struct.pack_into(">I", buf, 6, frame.stream_id & 0xFFFFFFFF)
    struct.pack_into(">I", buf, 10, len(payload_bytes))
    struct.pack_into(">I", buf, 14, len(header_bytes))

    return bytes(buf) + header_bytes + payload_bytes


def decode_frame_header(data: bytes) -> Tuple[FrameType, int, int, int]:
    """仅解码帧头部，返回 (frame_type, stream_id, payload_len, header_len)"""
    if len(data) < HEADER_SIZE:
        raise RPCError(ErrorCode.INVALID_ARGUMENT, "Truncated frame header")
    magic = struct.unpack_from(">I", data, 0)[0]
    if magic != MAGIC:
        raise RPCError(ErrorCode.INVALID_ARGUMENT,
                       f"Bad magic: 0x{magic:08X}, expected 0x{MAGIC:08X}")
    version = data[4]
    if version != VERSION:
        raise RPCError(ErrorCode.INVALID_ARGUMENT, f"Unsupported version: {version}")
    frame_type = FrameType(data[5])
    stream_id = struct.unpack_from(">I", data, 6)[0]
    payload_len = struct.unpack_from(">I", data, 10)[0]
    header_len = struct.unpack_from(">I", data, 14)[0]
    if header_len + payload_len + HEADER_SIZE > MAX_FRAME_SIZE:
        raise RPCError(ErrorCode.INVALID_ARGUMENT, "Frame exceeds max size")
    return frame_type, stream_id, payload_len, header_len


def decode_frame(data: bytes) -> Frame:
    """从完整二进制帧解码 Frame"""
    frame_type, stream_id, payload_len, header_len = decode_frame_header(data)
    header_start = HEADER_SIZE
    payload_start = header_start + header_len
    header_bytes = data[header_start:payload_start]
    payload_bytes = data[payload_start:payload_start + payload_len]
    header = json.loads(header_bytes.decode("utf-8")) if header_bytes else {}
    payload = _msgpack_unpack(payload_bytes) if payload_bytes else None
    return Frame(frame_type, stream_id, header, payload)


# ---------------------------------------------------------------------------
# 增量式帧读取器 (解决 TCP 粘包问题)
# ---------------------------------------------------------------------------

class FrameReader:
    """从 TCP 字节流中增量解析帧"""

    def __init__(self):
        self._buf = bytearray()
        self._pending_header: Optional[Tuple] = None  # (ft, sid, plen, hlen)

    def feed(self, data: bytes) -> None:
        self._buf.extend(data)

    def __iter__(self):
        return self

    def __next__(self) -> Frame:
        # 若尚未解析头，尝试解析
        if self._pending_header is None:
            if len(self._buf) < HEADER_SIZE:
                raise StopIteration
            header_bytes = bytes(self._buf[:HEADER_SIZE])
            self._pending_header = decode_frame_header(header_bytes)
        ft, sid, plen, hlen = self._pending_header
        total_needed = HEADER_SIZE + hlen + plen
        if len(self._buf) < total_needed:
            raise StopIteration
        # 取出完整帧
        frame_data = bytes(self._buf[:total_needed])
        del self._buf[:total_needed]
        self._pending_header = None
        return decode_frame(frame_data)

    def has_frame(self) -> bool:
        if self._pending_header is None:
            if len(self._buf) < HEADER_SIZE:
                return False
            header_bytes = bytes(self._buf[:HEADER_SIZE])
            self._pending_header = decode_frame_header(header_bytes)
        ft, sid, plen, hlen = self._pending_header
        return len(self._buf) >= HEADER_SIZE + hlen + plen


# ---------------------------------------------------------------------------
# 便捷: 请求 / 响应构造
# ---------------------------------------------------------------------------

def make_request(stream_id: int, service: str, method: str, payload: Any) -> Frame:
    return Frame(FrameType.REQUEST, stream_id,
                 header={"svc": service, "m": method},
                 payload=payload)


def make_response(stream_id: int, payload: Any) -> Frame:
    return Frame(FrameType.RESPONSE, stream_id, payload=payload)


def make_error(stream_id: int, err: RPCError) -> Frame:
    return Frame(FrameType.ERROR, stream_id,
                 header=err.to_dict(),
                 payload=None)
