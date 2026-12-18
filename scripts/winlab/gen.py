"""Firefox-shaped synthetic clang-cl project (measurement only, never merge).

Units live in <root>/obj/dK and are compiled from there, headers are reached
through <root>/obj/dist/include, and every unit takes a forced include from
the objdir, as a Firefox objdir build does.

usage: gen.py <root> <units> <headers> <includes per unit>
LAB_NO_STL=1 leaves the C++ standard library out of the units.
"""
import os
import random
import shutil
import sys

root, units, headers, per = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
root = os.path.abspath(root).replace("\\", "/")
rnd = random.Random(7)
stl = not os.environ.get("LAB_NO_STL")
os.makedirs(f"{root}/include/lab", exist_ok=True)
os.makedirs(f"{root}/obj/dist/include/lab", exist_ok=True)
linked = copied = 0
for h in range(headers):
    source = f"{root}/include/lab/h{h}.h"
    with open(source, "w", newline="\n") as f:
        f.write(f"#ifndef LAB_H{h}\n#define LAB_H{h}\n")
        for k in range(40):
            f.write(f"static inline int lab_h{h}_f{k}(int x) {{ return x * {k + 1} + {h}; }}\n")
        f.write("#endif\n")
    target = f"{root}/obj/dist/include/lab/h{h}.h"
    try:
        os.symlink(source, target)
        linked += 1
    except OSError:
        shutil.copyfile(source, target)
        copied += 1
with open(f"{root}/obj/lab-config.h", "w", newline="\n") as f:
    f.write("#define LAB_CONFIG 1\n")
rules = []
objs = []
for t in range(units):
    k = t % 40
    os.makedirs(f"{root}/src/d{k}", exist_ok=True)
    os.makedirs(f"{root}/obj/d{k}/.deps", exist_ok=True)
    local = f"{root}/src/d{k}/local.h"
    if not os.path.exists(local):
        with open(local, "w", newline="\n") as f:
            f.write(f"#define LAB_LOCAL {k}\n")
    inc = rnd.sample(range(headers), per)
    with open(f"{root}/obj/d{k}/Unified_{t}.cpp", "w", newline="\n") as f:
        f.write('#include "local.h"\n')
        f.write("#ifdef _WIN32\n#include <windows.h>\n#else\nstatic int GetTickCount() { return 0; }\n#endif\n")
        if stl:
            f.write("#include <algorithm>\n#include <memory>\n#include <string>\n")
            f.write("#include <unordered_map>\n#include <vector>\n")
        else:
            f.write("#include <stdio.h>\n#include <stdlib.h>\n#include <string.h>\n")
        for h in inc:
            f.write(f"#include <lab/h{h}.h>\n")
        calls = " + ".join(f"lab_h{h}_f{h % 40}(x)" for h in inc[:8])
        if stl:
            f.write(
                f"int lab_tu{t}(int x) {{\n"
                "  std::vector<int> v{x, LAB_LOCAL, LAB_CONFIG};\n"
                "  std::unordered_map<std::string, int> m;\n"
                "  m[std::to_string(x)] = static_cast<int>(GetTickCount());\n"
                "  std::sort(v.begin(), v.end());\n"
                f"  return v.front() + static_cast<int>(m.size()) + {calls};\n"
                "}\n"
            )
        else:
            f.write(
                f"int lab_tu{t}(int x) {{\n"
                "  char b[32];\n"
                '  snprintf(b, sizeof b, "%d", x + LAB_LOCAL + LAB_CONFIG);\n'
                f"  return static_cast<int>(strlen(b)) + static_cast<int>(GetTickCount()) + {calls};\n"
                "}\n"
            )
    name = f"Unified_{t}"
    objs.append(f"d{k}/{name}.obj")
    rules.append(
        f"d{k}/{name}.obj: d{k}/{name}.cpp\n"
        f"\t@cd d{k} && $(CC) -c -TP $(FLAGS) $(call depflags,{name}) -I$(ROOT)/src/d{k}"
        f" -I$(ROOT)/obj/dist/include -I$(ROOT)/obj/d{k} -FI$(ROOT)/obj/lab-config.h"
        f" -Fo{name}.obj $(ROOT)/obj/d{k}/{name}.cpp\n"
    )
with open(f"{root}/obj/Makefile", "w", newline="\n") as f:
    f.write("ROOT ?= $(abspath $(CURDIR)/..)\nFLAGS ?=\n")
    f.write("ifdef DEPS\n")
    f.write(
        "depflags = -Xclang -MP -Xclang -dependency-file -Xclang .deps/$(1).obj.pp"
        " -Xclang -MT -Xclang $(1).obj\n"
    )
    f.write("else\ndepflags =\nendif\n")
    f.write("all: " + " ".join(objs) + "\n" + "".join(rules))
    f.write("show-env:\n\t@echo \"MAKEFLAGS=$$MAKEFLAGS\"\n")
shape = "with the STL" if stl else "without the STL"
print(f"generated {units} units {shape}, {headers} headers ({linked} symlinked, {copied} copied) in {root}")
