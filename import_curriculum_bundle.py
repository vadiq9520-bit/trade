#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Importă pattern-urile din imports/curriculum_bundle.json în custom_patterns.db
și afișează modulele text pentru lipire în KB (Cunoștințe utilizator).

Rulare: python import_curriculum_bundle.py
"""
import json
import os
import sys

BASE = os.path.dirname(os.path.abspath(__file__))
if BASE not in sys.path:
    sys.path.insert(0, BASE)

BUNDLE = os.path.join(BASE, "imports", "curriculum_bundle.json")


def main():
    if not os.path.isfile(BUNDLE):
        print(f"Lipsește {BUNDLE}")
        sys.exit(1)

    with open(BUNDLE, encoding="utf-8") as f:
        bundle = json.load(f)

    from screener_custom import save_pattern

    patterns = bundle.get("patterns") or []
    ok_n = 0
    for p in patterns:
        name = str(p.get("name", "")).strip()
        desc = str(p.get("description", "")).strip()
        conds = p.get("conditions") or []
        score = float(p.get("score", 22))
        en = bool(p.get("enabled", True))
        if not name or not conds:
            print("SKIP (nume lipsă sau fără condiții):", name)
            continue
        r = save_pattern(name, desc, conds, score, en)
        if r.get("ok"):
            ok_n += 1
            print("OK #%s %s" % (r.get("id"), name))
        else:
            print("ERR %s: %s" % (name, r.get("error")))

    print(f"\nImport pattern-uri: {ok_n}/{len(patterns)}")

    mods = bundle.get("modules") or []
    if mods:
        out_md = os.path.join(BASE, "imports", "curriculum_modules_paste.txt")
        lines = [
            "=== Module curriculum — lipiți în UI „Cunoștințe” sau păstrați ca referință ===\n",
        ]
        for m in mods:
            lines.append(f"\n--- {m.get('title', '')} ---\n")
            lines.append(m.get("body", "") + "\n")
        with open(out_md, "w", encoding="utf-8") as f:
            f.writelines(lines)
        print(f"Module text: {len(mods)} secțiuni → {out_md}")


if __name__ == "__main__":
    main()
