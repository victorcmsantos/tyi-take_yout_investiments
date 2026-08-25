"""Padroes de simbolos B3 compartilhados pelo scanner."""

from __future__ import annotations

import re

# Raiz do emissor: 4 caracteres comecando por letra, com digitos permitidos
# (ex.: B3SA, alem dos casos usuais como WEGE/PETR).
B3_ISSUER_PATTERN = re.compile(r"[A-Z][A-Z0-9]{3}")

# Ticker negociado: raiz do emissor + 1-2 digitos + sufixo opcional (ex.: B3SA3,
# PETR4, ALUP11, AZUL98F).
B3_TICKER_PATTERN = re.compile(r"[A-Z][A-Z0-9]{3}\d{1,2}[A-Z]?")


def is_b3_issuer(value: str) -> bool:
    """Retorna se o codigo e uma raiz de emissor B3 valida."""

    return bool(B3_ISSUER_PATTERN.fullmatch(str(value or "").strip().upper()))


def is_b3_ticker(value: str) -> bool:
    """Retorna se o simbolo (sem sufixo `.SA`) e um ticker B3 valido."""

    return bool(B3_TICKER_PATTERN.fullmatch(str(value or "").strip().upper()))
