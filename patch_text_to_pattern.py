#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Patch client — transformare text → pattern (condiții JSON).

Logica completă: screener_custom.natural_language_to_pattern()
Endpoint HTTP: POST /api/screener/text_to_pattern  (necesită auth admin / sesiune)

Exemplu din cod:
    from screener_custom import natural_language_to_pattern
    print(natural_language_to_pattern(
        "Creștere peste 5%, volum 3x, RSI sub 70"
    ))
"""

from screener_custom import natural_language_to_pattern

__all__ = ["natural_language_to_pattern"]
