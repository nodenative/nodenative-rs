#!/usr/bin/env python3
"""Compares the code of a typed publisher and handler with the same about no symbol.

crates/nodenative/benches/codegen.rs has the probes, the mirror of samples/msg_publisher_codegen.cpp of nodenative. This
script compiles it to assembly with the release profile and prints, for each pair, the instructions of both functions:
a publish through Publisher<OrderMsg, StockSym> and through Publisher<OrderMsg, NoSymbol>, and the code that calls a
handler taking SymbolIdOf<StockSym> and one taking a SymbolId. LLVM keeps one function of a pair whose code is the same:
the other is then an alias, or missing. Exits with 1 if a pair differs.

    python3 bench/codegen.py [TARGET_DIR]       # target/codegen by default
"""

import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TARGET = sys.argv[1] if len(sys.argv) > 1 else os.path.join(ROOT, "target", "codegen")


def assembly() -> str:
    """The path of the assembly of the probes, built now"""
    env = dict(os.environ, CARGO_TARGET_DIR=TARGET)
    command = ["cargo", "rustc", "-q", "--release", "-p", "nodenative", "--bench", "codegen", "--", "--emit", "asm"]
    subprocess.run(command, cwd=ROOT, env=env, check=True)
    found: list[str] = []
    for folder, _, files in os.walk(TARGET):
        found += [os.path.join(folder, f) for f in files if re.fullmatch(r"codegen-[0-9a-f]+\.s", f)]
    if not found:
        sys.exit(f"no assembly of the bench codegen in {TARGET}")
    return max(found, key=os.path.getmtime)


def functions(path: str) -> tuple[dict[str, list[str]], dict[str, str]]:
    """The instructions of each function, and the aliases (name: the function it is)"""
    bodies: dict[str, list[str]] = {}
    aliases: dict[str, str] = {}
    name: str | None = None
    with open(path) as f:
        for line in f:
            line = line.rstrip("\n")
            alias = re.fullmatch(r"(_\w+) = (_\w+)", line)
            if alias:
                aliases[alias.group(1)] = alias.group(2)
            elif re.fullmatch(r"_\w+:", line):
                name = line[:-1]
                bodies[name] = []
            elif name and line.startswith("\t.cfi_endproc"):
                name = None
            elif name and line.startswith("\t") and not line.startswith("\t.") and not line.startswith("\t#"):
                bodies[name].append(line.strip())
    return bodies, aliases


def thunk(bodies: dict[str, list[str]], symbol_type: str) -> str | None:
    """The function that calls the handler of the subscriber of `symbol_type`, or None"""
    names = [n for n in bodies if "Handler3new4call" in n and "9subscribe" in n and symbol_type in n]
    return names[0] if names else None


def main() -> None:
    path = assembly()
    bodies, aliases = functions(path)
    pairs = [
        ("publish()", "_probe_publish_typed", "_probe_publish_untyped"),
        ("the call of a handler", thunk(bodies, "8StockSym"), thunk(bodies, "8NoSymbol")),
    ]
    same = True
    print("pair                     typed  about no symbol")
    for what, typed, untyped in pairs:
        if typed is None:
            sys.exit(f"{what}: no typed function in {path}")
        if untyped is None or aliases.get(untyped) == typed:
            print(f"{what:<24} {len(bodies[typed]):>5}  the same function (LLVM keeps one)")
            continue
        a, b = bodies[typed], bodies[aliases.get(untyped, untyped)]
        print(f"{what:<24} {len(a):>5}  {len(b):>5}")
        same &= a == b
    print("the same instructions" if same else "different instructions")
    sys.exit(0 if same else 1)


if __name__ == "__main__":
    main()
