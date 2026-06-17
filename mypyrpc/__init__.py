"""
自定义 RPC 框架
模块结构:
- rpc_idl:      IDL 解析与代码生成
- rpc_codec:    协议编解码 (帧格式、序列化)
- rpc_transport: 传输层 (多路复用连接、背压)
- rpc_server:   服务端骨架 (分发、注册)
- rpc_client:   客户端存根 (调用代理、超时)
"""

__version__ = "0.1.0"
