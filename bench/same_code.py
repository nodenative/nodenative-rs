"""Compares the code of two builds of a program, function by function, with addresses masked and hashes of symbols
dropped: prints the functions that differ, and those that only one build has. Build both with the same RUSTFLAGS.

    python3 bench/same_code.py <before> <after>
"""

import re
import subprocess
import sys


def functions(binary: str) -> dict[str, str]:
    """The code of each function of `binary`, by demangled name without its hash"""
    out = subprocess.run(
        ["objdump", "-d", "--demangle", "--no-show-raw-insn", "--no-leading-addr", binary],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    code: dict[str, list[str]] = {}
    name = ""
    for line in out.splitlines():
        header = re.match(r"^(\S.*):$", line)
        if header:
            name = re.sub(r"::h[0-9a-f]{16}", "", header.group(1))
            code.setdefault(name, [])
        elif name:
            line = re.sub(r"0x[0-9a-f]+|\b[0-9a-f]{6,}\b", "X", line)
            code[name].append(re.sub(r"<[^>]*>", "<>", line))
    return {name: "\n".join(lines) for name, lines in code.items()}


def main() -> None:
    before, after = functions(sys.argv[1]), functions(sys.argv[2])
    print(f"{len(before)} and {len(after)} functions")
    for name in sorted(before.keys() | after.keys()):
        if name not in before or name not in after:
            print("only in one:", name)
        elif before[name] != after[name]:
            print("differs:", name)


if __name__ == "__main__":
    main()
