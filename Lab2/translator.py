import re
import sys
from dataclasses import dataclass

KEYWORDS = {
    "class", "public", "private", "protected", "static",
    "void", "int", "double", "float", "boolean", "String",
    "if", "else", "while", "for", "return", "new",
    "true", "false",
    "System", "out", "println", "this",
}

PRIMITIVE_TYPES = {"int", "double", "float", "boolean", "String"}

TOKEN_SPEC = [
    ("COMMENT1", r"//[^\n]*"),
    ("COMMENT2", r"/\*.*?\*/"),
    ("WS", r"[ \t\r\n]+"),
    ("STRING", r"\"([^\"\\]|\\.)*\""),
    ("NUMBER", r"\d+(\.\d+)?"),
    ("OP", r"==|!=|<=|>=|\+\+|--|\+=|-=|\*=|/=|&&|\|\||[+\-*/<>=!]"),
    ("PUNC", r"[{}();,.\[\].]"),
    ("IDENT", r"[A-Za-z_]\w*"),
]

MASTER_RE = re.compile("|".join(f"(?P<{k}>{v})" for k, v in TOKEN_SPEC), re.DOTALL)


@dataclass(frozen=True)
class Token:
    kind: str
    value: str
    pos: int


def tokenize(src: str):
    out = []
    for m in MASTER_RE.finditer(src):
        kind = m.lastgroup
        value = m.group(kind)
        if kind in {"WS", "COMMENT1", "COMMENT2"}:
            continue
        if kind == "IDENT" and value in KEYWORDS:
            kind = "KW"
        out.append(Token(kind, value, m.start()))
    out.append(Token("EOF", "", len(src)))
    return out


class ParseError(Exception):
    pass


@dataclass
class ClassDecl:
    name: str
    members: list


@dataclass
class FieldDecl:
    type_name: str
    name: str
    init: object | None


@dataclass
class Param:
    type_name: str
    name: str


@dataclass
class MethodDecl:
    name: str
    ret_type: str
    params: list
    body: object
    is_static: bool


@dataclass
class Block:
    stmts: list


@dataclass
class VarDecl:
    type_name: str
    name: str
    init: object | None


@dataclass
class Assign:
    name: str
    expr: object


@dataclass
class IfStmt:
    cond: object
    then_branch: object
    else_branch: object | None


@dataclass
class WhileStmt:
    cond: object
    body: object


@dataclass
class ForStmt:
    init: object | None
    cond: object | None
    step: object | None
    body: object


@dataclass
class ReturnStmt:
    expr: object | None


@dataclass
class ExprStmt:
    expr: object


@dataclass
class PrintStmt:
    expr: object | None


@dataclass
class Literal:
    value: str


@dataclass
class Name:
    value: str


@dataclass
class Paren:
    expr: object


@dataclass
class Binary:
    left: object
    op: str
    right: object


@dataclass
class Call:
    func: str
    args: list


class Parser:
    def __init__(self, tokens: list[Token]):
        self.t = tokens
        self.i = 0

    def cur(self) -> Token:
        return self.t[self.i]

    def eat(self, kind: str, value: str | None = None) -> Token:
        tok = self.cur()
        if tok.kind != kind:
            raise ParseError(f"Expected {kind}, got {tok.kind} at {tok.pos}")
        if value is not None and tok.value != value:
            raise ParseError(f"Expected {value}, got {tok.value} at {tok.pos}")
        self.i += 1
        return tok

    def match(self, kind: str, value: str | None = None) -> bool:
        tok = self.cur()
        if tok.kind != kind:
            return False
        return value is None or tok.value == value

    def kw(self, value: str) -> bool:
        return self.match("KW", value)

    def punc(self, value: str) -> bool:
        return self.match("PUNC", value)

    def op(self, value: str | None = None) -> bool:
        return self.match("OP") if value is None else self.match("OP", value)

    def parse_program(self) -> list[ClassDecl]:
        classes = []
        while not self.match("EOF"):
            classes.append(self.parse_class())
        return classes

    def parse_class(self) -> ClassDecl:
        self.eat("KW", "class")
        name = self.eat("IDENT").value
        self.eat("PUNC", "{")
        members = []
        while not self.punc("}"):
            members.append(self.parse_member())
        self.eat("PUNC", "}")
        return ClassDecl(name, members)

    def parse_member(self):
        is_static = False
        while self.match("KW") and self.cur().value in {"public", "private", "protected", "static"}:
            if self.cur().value == "static":
                is_static = True
            self.i += 1

        tname = self.parse_type_or_void()
        name = self.eat("IDENT").value

        if self.punc("("):
            params, body = self.parse_method_rest()
            return MethodDecl(name, tname, params, body, is_static)

        init = None
        if self.op("="):
            self.eat("OP", "=")
            init = self.parse_expr()
        self.eat("PUNC", ";")
        return FieldDecl(tname, name, init)

    def parse_method_rest(self):
        self.eat("PUNC", "(")
        params = []
        if not self.punc(")"):
            params.append(self.parse_param())
            while self.punc(","):
                self.eat("PUNC", ",")
                params.append(self.parse_param())
        self.eat("PUNC", ")")
        return params, self.parse_block()

    def parse_param(self) -> Param:
        tname = self.parse_type()
        name = self.eat("IDENT").value
        return Param(tname, name)

    def parse_type_or_void(self) -> str:
        if self.kw("void"):
            return self.eat("KW", "void").value
        return self.parse_type()

    def parse_type(self) -> str:
        if self.match("KW") and self.cur().value in PRIMITIVE_TYPES:
            return self.eat("KW").value
        return self.eat("IDENT").value

    def parse_block(self) -> Block:
        self.eat("PUNC", "{")
        stmts = []
        while not self.punc("}"):
            stmts.append(self.parse_stmt())
        self.eat("PUNC", "}")
        return Block(stmts)

    def parse_stmt(self):
        if self.punc("{"):
            return self.parse_block()

        if self.kw("if"):
            self.eat("KW", "if")
            self.eat("PUNC", "(")
            cond = self.parse_expr()
            self.eat("PUNC", ")")
            tb = self.parse_stmt()
            eb = None
            if self.kw("else"):
                self.eat("KW", "else")
                eb = self.parse_stmt()
            return IfStmt(cond, tb, eb)

        if self.kw("while"):
            self.eat("KW", "while")
            self.eat("PUNC", "(")
            cond = self.parse_expr()
            self.eat("PUNC", ")")
            return WhileStmt(cond, self.parse_stmt())

        if self.kw("for"):
            self.eat("KW", "for")
            self.eat("PUNC", "(")
            init = None
            if not self.punc(";"):
                init = self.parse_for_init()
            self.eat("PUNC", ";")
            cond = None
            if not self.punc(";"):
                cond = self.parse_expr()
            self.eat("PUNC", ";")
            step = None
            if not self.punc(")"):
                step = self.parse_for_step()
            self.eat("PUNC", ")")
            return ForStmt(init, cond, step, self.parse_stmt())

        if self.kw("return"):
            self.eat("KW", "return")
            expr = None
            if not self.punc(";"):
                expr = self.parse_expr()
            self.eat("PUNC", ";")
            return ReturnStmt(expr)

        if self.kw("System"):
            self.eat("KW", "System")
            self.eat("PUNC", ".")
            self.eat("KW", "out")
            self.eat("PUNC", ".")
            self.eat("KW", "println")
            self.eat("PUNC", "(")
            expr = None
            if not self.punc(")"):
                expr = self.parse_expr()
            self.eat("PUNC", ")")
            self.eat("PUNC", ";")
            return PrintStmt(expr)

        if self.match("KW") and self.cur().value in PRIMITIVE_TYPES:
            tname = self.eat("KW").value
            name = self.eat("IDENT").value
            init = None
            if self.op("="):
                self.eat("OP", "=")
                init = self.parse_expr()
            self.eat("PUNC", ";")
            return VarDecl(tname, name, init)

        if self.match("IDENT") and self.t[self.i + 1].kind == "OP" and self.t[self.i + 1].value == "=":
            name = self.eat("IDENT").value
            self.eat("OP", "=")
            expr = self.parse_expr()
            self.eat("PUNC", ";")
            return Assign(name, expr)

        expr = self.parse_expr()
        self.eat("PUNC", ";")
        return ExprStmt(expr)

    def parse_for_init(self):
        if self.match("KW") and self.cur().value in PRIMITIVE_TYPES:
            tname = self.eat("KW").value
            name = self.eat("IDENT").value
            init = None
            if self.op("="):
                self.eat("OP", "=")
                init = self.parse_expr()
            return VarDecl(tname, name, init)
        name = self.eat("IDENT").value
        self.eat("OP", "=")
        return Assign(name, self.parse_expr())

    def parse_for_step(self) -> Assign:
        name = self.eat("IDENT").value
        op = self.eat("OP").value
        if op == "++":
            return Assign(name, Binary(Name(name), "+", Literal("1")))
        if op == "--":
            return Assign(name, Binary(Name(name), "-", Literal("1")))
        if op == "=":
            return Assign(name, self.parse_expr())
        raise ParseError(f"Unsupported for-step operator: {op}")

    def parse_expr(self):
        return self.parse_or()

    def parse_or(self):
        left = self.parse_and()
        while self.op("||"):
            self.eat("OP", "||")
            left = Binary(left, "||", self.parse_and())
        return left

    def parse_and(self):
        left = self.parse_eq()
        while self.op("&&"):
            self.eat("OP", "&&")
            left = Binary(left, "&&", self.parse_eq())
        return left

    def parse_eq(self):
        left = self.parse_rel()
        while self.match("OP") and self.cur().value in {"==", "!="}:
            op = self.eat("OP").value
            left = Binary(left, op, self.parse_rel())
        return left

    def parse_rel(self):
        left = self.parse_add()
        while self.match("OP") and self.cur().value in {"<", ">", "<=", ">="}:
            op = self.eat("OP").value
            left = Binary(left, op, self.parse_add())
        return left

    def parse_add(self):
        left = self.parse_mul()
        while self.match("OP") and self.cur().value in {"+", "-"}:
            op = self.eat("OP").value
            left = Binary(left, op, self.parse_mul())
        return left

    def parse_mul(self):
        left = self.parse_primary()
        while self.match("OP") and self.cur().value in {"*", "/"}:
            op = self.eat("OP").value
            left = Binary(left, op, self.parse_primary())
        return left

    def parse_primary(self):
        tok = self.cur()

        if tok.kind == "NUMBER":
            self.i += 1
            return Literal(tok.value)

        if tok.kind == "STRING":
            self.i += 1
            return Literal(tok.value)

        if tok.kind == "KW" and tok.value in {"true", "false"}:
            self.i += 1
            return Literal("True" if tok.value == "true" else "False")

        if tok.kind == "KW" and tok.value == "this":
            self.i += 1
            self.eat("PUNC", ".")
            return Name("self." + self.eat("IDENT").value)

        if tok.kind == "IDENT":
            name = self.eat("IDENT").value
            if self.punc("("):
                self.eat("PUNC", "(")
                args = []
                if not self.punc(")"):
                    args.append(self.parse_expr())
                    while self.punc(","):
                        self.eat("PUNC", ",")
                        args.append(self.parse_expr())
                self.eat("PUNC", ")")
                return Call(name, args)
            return Name(name)

        if self.punc("("):
            self.eat("PUNC", "(")
            expr = self.parse_expr()
            self.eat("PUNC", ")")
            return Paren(expr)

        raise ParseError(f"Unexpected token {tok.kind}:{tok.value} at {tok.pos}")


class JavaToPythonTranspiler:
    def __init__(self):
        self.lines = []
        self.ind = 0

    def emit(self, s: str = ""):
        self.lines.append("    " * self.ind + s)

    def transpile(self, classes: list[ClassDecl]) -> str:
        for cls in classes:
            self.emit_class(cls)
            self.emit()
        return "\n".join(self.lines).rstrip() + "\n"

    def emit_class(self, cls: ClassDecl):
        self.emit(f"class {cls.name}:")
        self.ind += 1

        fields = [m for m in cls.members if isinstance(m, FieldDecl)]
        methods = [m for m in cls.members if isinstance(m, MethodDecl)]

        if not fields and not methods:
            self.emit("pass")
            self.ind -= 1
            return

        if fields:
            self.emit("def __init__(self):")
            self.ind += 1
            for f in fields:
                rhs = self.emit_expr(f.init) if f.init else "None"
                self.emit(f"self.{f.name} = {rhs}")
            self.ind -= 1
            self.emit()

        for m in methods:
            self.emit_method(m)

        self.ind -= 1

    def emit_method(self, m: MethodDecl):
        if m.is_static:
            self.emit("@staticmethod")

        params = [p.name for p in m.params]
        sig = ", ".join(params) if m.is_static else ", ".join(["self", *params])
        self.emit(f"def {m.name}({sig}):")
        self.ind += 1
        self.emit_stmt(m.body)
        self.ind -= 1
        self.emit()

    def emit_stmt(self, s):
        if isinstance(s, Block):
            if not s.stmts:
                self.emit("pass")
            else:
                for st in s.stmts:
                    self.emit_stmt(st)
            return

        if isinstance(s, VarDecl):
            rhs = self.emit_expr(s.init) if s.init else "None"
            self.emit(f"{s.name} = {rhs}")
            return

        if isinstance(s, Assign):
            self.emit(f"{s.name} = {self.emit_expr(s.expr)}")
            return

        if isinstance(s, PrintStmt):
            self.emit("print()" if s.expr is None else f"print({self.emit_expr(s.expr)})")
            return

        if isinstance(s, IfStmt):
            self.emit(f"if {self.emit_expr(s.cond)}:")
            self.ind += 1
            self.emit_stmt(s.then_branch)
            self.ind -= 1
            if s.else_branch is not None:
                self.emit("else:")
                self.ind += 1
                self.emit_stmt(s.else_branch)
                self.ind -= 1
            return

        if isinstance(s, WhileStmt):
            self.emit(f"while {self.emit_expr(s.cond)}:")
            self.ind += 1
            self.emit_stmt(s.body)
            self.ind -= 1
            return

        if isinstance(s, ForStmt):
            if s.init is not None:
                self.emit_stmt(s.init)
            cond = self.emit_expr(s.cond) if s.cond is not None else "True"
            self.emit(f"while {cond}:")
            self.ind += 1
            self.emit_stmt(s.body)
            if s.step is not None:
                self.emit_stmt(s.step)
            self.ind -= 1
            return

        if isinstance(s, ReturnStmt):
            self.emit("return" if s.expr is None else f"return {self.emit_expr(s.expr)}")
            return

        if isinstance(s, ExprStmt):
            self.emit(self.emit_expr(s.expr))
            return

        self.emit("pass")

    def emit_expr(self, e) -> str:
        if e is None:
            return "None"

        if isinstance(e, Literal):
            return e.value

        if isinstance(e, Name):
            return "None" if e.value == "null" else e.value

        if isinstance(e, Paren):
            return f"({self.emit_expr(e.expr)})"

        if isinstance(e, Binary):
            op = {"&&": "and", "||": "or"}.get(e.op, e.op)
            return f"{self.emit_expr(e.left)} {op} {self.emit_expr(e.right)}"

        if isinstance(e, Call):
            args = ", ".join(self.emit_expr(a) for a in e.args)
            return f"{e.func}({args})"

        return "None"


def translate_java_to_python(java_source: str) -> str:
    tokens = tokenize(java_source)
    classes = Parser(tokens).parse_program()
    return JavaToPythonTranspiler().transpile(classes)


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print("Usage: python translator.py <input.java>")
        return 2

    in_path = argv[1]
    out_path = "transl.py"

    with open(in_path, "r", encoding="utf-8") as f:
        java_src = f.read()

    py_src = translate_java_to_python(java_src)

    with open(out_path, "w", encoding="utf-8") as f:
        f.write(py_src)

    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
