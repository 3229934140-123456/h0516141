"""
IDL (接口定义语言) 模块

语法示例 (example.idl):
----------------------------------------
namespace example

service Calculator {
    Add(i32 a, i32 b) -> i32
    Subtract(i32 a, i32 b) -> i32
    Multiply(i64 a, i64 b) -> i64
    Divide(f64 a, f64 b) -> f64
    Greet(string name) -> string
    GetUser(i64 id) -> User
}

struct User {
    i64 id
    string name
    i32 age
    string email
}

enum Status {
    OK = 0
    NOT_FOUND = 1
    INTERNAL_ERROR = 2
}
----------------------------------------

支持的类型:
  基础: bool, i8, i16, i32, i64, u8, u16, u32, u64, f32, f64, string, bytes
  复合: list<T>, map<K,V>, optional<T>
  用户定义: struct, enum
"""

import re
import os
from dataclasses import dataclass, field
from typing import List, Dict, Optional, Tuple


# ---------------------------------------------------------------------------
# 1. IDL 数据模型
# ---------------------------------------------------------------------------

@dataclass
class TypeRef:
    """类型引用"""
    name: str
    is_list: bool = False
    is_map: bool = False
    is_optional: bool = False
    key_type: Optional["TypeRef"] = None
    value_type: Optional["TypeRef"] = None
    inner: Optional["TypeRef"] = None  # for list<T> or optional<T>

    def py_type(self) -> str:
        if self.is_map:
            return f"Dict[{self.key_type.py_type()}, {self.value_type.py_type()}]"
        if self.is_list:
            return f"List[{self.inner.py_type()}]"
        if self.is_optional:
            return f"Optional[{self.inner.py_type()}]"
        mapping = {
            "bool": "bool", "i8": "int", "i16": "int", "i32": "int", "i64": "int",
            "u8": "int", "u16": "int", "u32": "int", "u64": "int",
            "f32": "float", "f64": "float",
            "string": "str", "bytes": "bytes",
        }
        return mapping.get(self.name, self.name)


@dataclass
class StructField:
    name: str
    type: TypeRef
    tag: int = 0


@dataclass
class EnumValue:
    name: str
    value: int


@dataclass
class EnumDef:
    name: str
    values: List[EnumValue] = field(default_factory=list)


@dataclass
class StructDef:
    name: str
    fields: List[StructField] = field(default_factory=list)


@dataclass
class MethodDef:
    name: str
    params: List[Tuple[str, TypeRef]] = field(default_factory=list)  # (name, type)
    return_type: Optional[TypeRef] = None


@dataclass
class ServiceDef:
    name: str
    methods: List[MethodDef] = field(default_factory=list)


@dataclass
class IDLModel:
    namespace: str = ""
    structs: List[StructDef] = field(default_factory=list)
    enums: List[EnumDef] = field(default_factory=list)
    services: List[ServiceDef] = field(default_factory=list)


# ---------------------------------------------------------------------------
# 2. IDL 解析器
# ---------------------------------------------------------------------------

class IDLParser:
    """递归下降解析器，将 .idl 文本解析为 IDLModel"""

    TOKEN_REGEX = re.compile(
        r"\s*(?:"
        r"(//[^\n]*)|"
        r"(\{)|\s*(\})|\s*(\()|\s*(\))|\s*(<)|\s*(>)|\s*(,)\s*|\s*(:)\s*|\s*(=)\s*|(\.)|"
        r"([a-zA-Z_][a-zA-Z0-9_]*)|"
        r"(-?\d+)|"
        r'(\"([^\"\\]|\\.)*\")|'
        r"(->)"
        r")"
    )

    def __init__(self, text: str):
        self.text = text
        self.pos = 0
        self.tokens: List[Tuple[str, str]] = []
        self.tok_idx = 0
        self._tokenize()

    def _tokenize(self):
        text = self.text
        pos = 0
        while pos < len(text):
            m = self.TOKEN_REGEX.match(text, pos)
            if not m:
                if text[pos].isspace():
                    pos += 1
                    continue
                raise SyntaxError(f"Unexpected char at {pos}: {text[pos:pos+20]!r}")
            pos = m.end()
            groups = m.groups()
            if groups[0]:  # comment
                continue
            kinds = [
                ("LBRACE", 1), ("RBRACE", 2),
                ("LPAREN", 3), ("RPAREN", 4),
                ("LT", 5), ("GT", 6),
                ("COMMA", 7), ("COLON", 8),
                ("EQ", 9), ("DOT", 10),
                ("IDENT", 11), ("NUMBER", 12),
                ("STRING", 13), ("ARROW", 15),
            ]
            for kind, idx in kinds:
                if groups[idx] is not None:
                    self.tokens.append((kind, groups[idx]))
                    break
        self.tokens.append(("EOF", ""))

    def _peek(self) -> Tuple[str, str]:
        return self.tokens[self.tok_idx]

    def _eat(self, kind: str, value: Optional[str] = None) -> str:
        t_kind, t_val = self.tokens[self.tok_idx]
        if t_kind != kind or (value is not None and t_val != value):
            raise SyntaxError(f"Expected {kind}{'='+value if value else ''}, got {t_kind}={t_val!r}")
        self.tok_idx += 1
        return t_val

    def parse(self) -> IDLModel:
        model = IDLModel()
        while self._peek()[0] != "EOF":
            kind, val = self._peek()
            if kind == "IDENT" and val == "namespace":
                self._eat("IDENT", "namespace")
                model.namespace = self._eat("IDENT")
            elif kind == "IDENT" and val == "service":
                model.services.append(self._parse_service())
            elif kind == "IDENT" and val == "struct":
                model.structs.append(self._parse_struct())
            elif kind == "IDENT" and val == "enum":
                model.enums.append(self._parse_enum())
            else:
                raise SyntaxError(f"Unexpected top-level token: {val!r}")
        return model

    def _parse_type(self) -> TypeRef:
        kind, val = self._peek()
        if kind == "IDENT" and val == "list":
            self._eat("IDENT", "list")
            self._eat("LT")
            inner = self._parse_type()
            self._eat("GT")
            return TypeRef(name="list", is_list=True, inner=inner)
        if kind == "IDENT" and val == "map":
            self._eat("IDENT", "map")
            self._eat("LT")
            k = self._parse_type()
            self._eat("COMMA")
            v = self._parse_type()
            self._eat("GT")
            return TypeRef(name="map", is_map=True, key_type=k, value_type=v)
        if kind == "IDENT" and val == "optional":
            self._eat("IDENT", "optional")
            self._eat("LT")
            inner = self._parse_type()
            self._eat("GT")
            return TypeRef(name="optional", is_optional=True, inner=inner)
        name = self._eat("IDENT")
        return TypeRef(name=name)

    def _parse_struct(self) -> StructDef:
        self._eat("IDENT", "struct")
        name = self._eat("IDENT")
        self._eat("LBRACE")
        fields: List[StructField] = []
        tag = 0
        while self._peek()[0] != "RBRACE":
            t = self._parse_type()
            f_name = self._eat("IDENT")
            tag += 1
            fields.append(StructField(name=f_name, type=t, tag=tag))
        self._eat("RBRACE")
        return StructDef(name=name, fields=fields)

    def _parse_enum(self) -> EnumDef:
        self._eat("IDENT", "enum")
        name = self._eat("IDENT")
        self._eat("LBRACE")
        values: List[EnumValue] = []
        auto_val = 0
        while self._peek()[0] != "RBRACE":
            v_name = self._eat("IDENT")
            v_val = auto_val
            if self._peek()[0] == "EQ":
                self._eat("EQ")
                v_val = int(self._eat("NUMBER"))
                auto_val = v_val
            values.append(EnumValue(name=v_name, value=v_val))
            auto_val += 1
        self._eat("RBRACE")
        return EnumDef(name=name, values=values)

    def _parse_service(self) -> ServiceDef:
        self._eat("IDENT", "service")
        name = self._eat("IDENT")
        self._eat("LBRACE")
        methods: List[MethodDef] = []
        while self._peek()[0] != "RBRACE":
            m_name = self._eat("IDENT")
            self._eat("LPAREN")
            params: List[Tuple[str, TypeRef]] = []
            first = True
            while self._peek()[0] != "RPAREN":
                if not first:
                    self._eat("COMMA")
                first = False
                t = self._parse_type()
                p_name = self._eat("IDENT")
                params.append((p_name, t))
            self._eat("RPAREN")
            ret = None
            if self._peek()[0] == "ARROW":
                self._eat("ARROW")
                ret = self._parse_type()
            methods.append(MethodDef(name=m_name, params=params, return_type=ret))
        self._eat("RBRACE")
        return ServiceDef(name=name, methods=methods)


# ---------------------------------------------------------------------------
# 3. 代码生成器
# ---------------------------------------------------------------------------

class CodeGenerator:
    """从 IDLModel 生成 Python 代码，包括：
    - 数据类 (struct / enum)
    - 服务端接口 (Handler 抽象基类)
    - 客户端存根 (Client Stub)
    - 服务注册辅助函数
    """

    def __init__(self, model: IDLModel):
        self.model = model

    def generate(self) -> str:
        lines: List[str] = []
        self._gen_header(lines)
        self._gen_enums(lines)
        self._gen_structs(lines)
        self._gen_handlers(lines)
        self._gen_clients(lines)
        self._gen_registry(lines)
        return "\n".join(lines)

    def _gen_header(self, lines: List[str]):
        lines.append('"""')
        lines.append(f"Generated code from IDL. Namespace: {self.model.namespace}")
        lines.append('DO NOT EDIT manually.')
        lines.append('"""')
        lines.append("")
        lines.append("from __future__ import annotations")
        lines.append("from dataclasses import dataclass, field")
        lines.append("from typing import Dict, List, Optional, Any, Tuple")
        lines.append("from enum import IntEnum")
        lines.append("import abc")
        lines.append("")
        lines.append("from mypyrpc.rpc_codec import FrameType")
        lines.append("from mypyrpc.rpc_codec import encode_value as _codec_enc")
        lines.append("from mypyrpc.rpc_codec import decode_value as _codec_dec")
        lines.append("from mypyrpc.rpc_codec import RPCError, ErrorCode")
        lines.append("from mypyrpc.rpc_client import RPCStub")
        lines.append("from mypyrpc.rpc_server import MethodHandler, service_registry")
        lines.append("")

    def _gen_enums(self, lines: List[str]):
        for e in self.model.enums:
            lines.append(f"class {e.name}(IntEnum):")
            for v in e.values:
                lines.append(f"    {v.name} = {v.value}")
            lines.append("")

    def _gen_structs(self, lines: List[str]):
        for s in self.model.structs:
            lines.append("@dataclass")
            lines.append(f"class {s.name}:")
            for f in s.fields:
                py_t = f.type.py_type()
                lines.append(f"    {f.name}: {py_t}")
            lines.append("")
            lines.append(f"    def to_dict(self) -> Dict[str, Any]:")
            lines.append(f"        from mypyrpc.rpc_codec import encode_value as _ev")
            lines.append(f"        return {{")
            for f in s.fields:
                tn = f.type.name
                if f.type.is_list:
                    tn = "list"
                elif f.type.is_map:
                    tn = "map"
                lines.append(f"            {f.tag!r}: _ev(self.{f.name}, {tn!r}),")
            lines.append(f"        }}")
            lines.append("")
            lines.append(f"    @classmethod")
            lines.append(f"    def from_dict(cls, d: Dict[str, Any]) -> {s.name}:")
            lines.append(f"        from mypyrpc.rpc_codec import decode_value as _dv")
            args = []
            for f in s.fields:
                tn = f.type.name
                if f.type.is_list:
                    tn = "list"
                elif f.type.is_map:
                    tn = "map"
                args.append(f"            _dv(d.get({f.tag!r}), {tn!r})")
            lines.append(f"        return cls(")
            lines.append(",\n".join(args))
            lines.append(f"        )")
            lines.append("")

    def _gen_handlers(self, lines: List[str]):
        for svc in self.model.services:
            lines.append(f"class {svc.name}Handler(abc.ABC):")
            lines.append(f'    """服务端 {svc.name} 抽象处理器，子类必须实现所有方法。"""')
            for m in svc.methods:
                args_sig = ["self"]
                for pname, ptype in m.params:
                    args_sig.append(f"{pname}: {ptype.py_type()}")
                ret_sig = m.return_type.py_type() if m.return_type else "None"
                lines.append(f"")
                lines.append(f"    @abc.abstractmethod")
                lines.append(f"    async def {m.name}({', '.join(args_sig)}) -> {ret_sig}:")
                lines.append(f"        ...")
            lines.append("")

    def _gen_clients(self, lines: List[str]):
        for svc in self.model.services:
            lines.append(f"class {svc.name}Client:")
            lines.append(f'    """客户端 {svc.name} 存根：将方法调用转为网络请求。"""')
            lines.append("")
            lines.append(f"    def __init__(self, stub: RPCStub, timeout_ms: int = 5000):")
            lines.append(f"        self._stub = stub")
            lines.append(f"        self._service = {svc.name!r}")
            lines.append(f"        self._timeout_ms = timeout_ms")
            lines.append("")
            for m in svc.methods:
                args_sig = ["self"]
                for pname, ptype in m.params:
                    args_sig.append(f"{pname}: {ptype.py_type()}")
                ret_sig = m.return_type.py_type() if m.return_type else "None"
                param_dicts = []
                for i, (pname, ptype) in enumerate(m.params):
                    param_dicts.append(f"            {i!r}: self._stub.encode_value({pname}, {ptype.name!r})")
                ret_decode = "None"
                if m.return_type:
                    ret_decode = f"self._stub.decode_value(raw, {m.return_type.name!r})"
                lines.append("")
                lines.append(f"    async def {m.name}({', '.join(args_sig)}) -> {ret_sig}:")
                lines.append(f"        payload = {{")
                lines.append(",\n".join(param_dicts))
                lines.append(f"        }}")
                lines.append(f"        raw = await self._stub.call(")
                lines.append(f"            service=self._service,")
                lines.append(f"            method={m.name!r},")
                lines.append(f"            payload=payload,")
                lines.append(f"            timeout_ms=self._timeout_ms,")
                lines.append(f"        )")
                lines.append(f"        return {ret_decode}")
            lines.append("")

    def _gen_registry(self, lines: List[str]):
        for svc in self.model.services:
            lines.append(f"def register_{svc.name.lower()}(handler: {svc.name}Handler):")
            lines.append(f'    """注册 {svc.name} 服务到全局服务注册表。"""')
            for i, m in enumerate(svc.methods):
                decodes = []
                for j, (pname, ptype) in enumerate(m.params):
                    decodes.append(f"                self._stub.decode_value(payload.get({j!r}), {ptype.name!r})")
                ret_encode = "None"
                if m.return_type:
                    ret_encode = f"self._stub.encode_value(result, {m.return_type.name!r})"
                lines.append(f"")
                lines.append(f"    class _H{i}(MethodHandler):")
                lines.append(f"        async def handle(self, payload: Dict, stub) -> Any:")
                lines.append(f"            args = (")
                lines.append(",\n".join(decodes))
                lines.append(f"            )")
                lines.append(f"            result = await handler.{m.name}(*args)")
                lines.append(f"            return {ret_encode}")
                lines.append(f"    service_registry.register({svc.name!r}, {m.name!r}, _H{i}())")
            lines.append("")


# ---------------------------------------------------------------------------
# 4. CLI 入口
# ---------------------------------------------------------------------------

def compile_idl(idl_path: str, out_path: str) -> str:
    """读取 .idl 文件，生成 Python 代码并写入 out_path"""
    with open(idl_path, "r", encoding="utf-8") as f:
        text = f.read()
    parser = IDLParser(text)
    model = parser.parse()
    gen = CodeGenerator(model)
    code = gen.generate()
    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        f.write(code)
    return code


if __name__ == "__main__":
    import sys
    if len(sys.argv) != 3:
        print("Usage: python -m mypyrpc.rpc_idl.compiler <input.idl> <output.py>")
        sys.exit(1)
    compile_idl(sys.argv[1], sys.argv[2])
    print(f"Generated {sys.argv[2]} from {sys.argv[1]}")
