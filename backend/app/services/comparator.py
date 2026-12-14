"""Comparador de ativos: séries diárias de retorno total para a página /comparador.

- Renda variável: Yahoo Finance (fechamento ajustado = preço + dividendos + desdobramentos).
- Renda fixa: CDI, SELIC, IPCA e variações (110%CDI, CDI+2, IPCA+6), montadas a partir
  das séries do Banco Central (SGS). Se o BCB falhar, usa o Ipeadata; se os dois falharem,
  usa a última cópia salva em ``bcb_series_observations``.
"""

from __future__ import annotations

import datetime as dt
import json
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from ._legacy import _bcb_series_load, _bcb_series_store

# User-Agent curto de propósito: o Yahoo responde 429 para UA de navegador completo sem cookies.
_UA = "Mozilla/5.0"
_CACHE_TTL = 30 * 60
_RF_TTL = 6 * 3600
_RF_START = dt.date(2000, 1, 1)

_SGS = {"CDI": 12, "SELIC": 11, "IPCA": 433}
_IPEA = {12: ("GM366_TJOVER366", "aa"), 11: ("BM366_TJOVER366", "aa"), 433: ("PRECOS12_IPCAG12", "am")}

_cache: dict[str, tuple[float, dict]] = {}
_rf_rows: dict[int, tuple[float, list]] = {}
_lock = threading.Lock()


class ComparatorError(Exception):
    def __init__(self, message: str, status: int = 502):
        super().__init__(message)
        self.status = status


def _get_json(url: str, tries: int = 3, timeout: float = 25):
    last = None
    for attempt in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": _UA})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.load(resp)
        except urllib.error.HTTPError as exc:
            last = exc
            if exc.code == 404:
                raise
        except Exception as exc:  # rede, timeout, JSON inválido
            last = exc
        if attempt < tries - 1:
            time.sleep(1.0 + attempt)
    raise last


# ---------------------------------------------------------------- renda variável
def _yahoo_chart(symbol: str) -> dict:
    query = f"?period1=0&period2={int(time.time()) + 86400}&interval=1d&events=div%2Csplits&includeAdjustedClose=true"
    path = "/v8/finance/chart/" + urllib.parse.quote(symbol) + query
    payload, last = None, None
    for host in ("query1", "query2"):
        try:
            payload = _get_json(f"https://{host}.finance.yahoo.com{path}", tries=2)
            break
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                raise ComparatorError(f"Ativo '{symbol}' nao encontrado", 404)
            last = exc
        except Exception as exc:
            last = exc
    if payload is None:
        raise ComparatorError(f"Falha ao buscar {symbol} no Yahoo: {last}")

    result = (payload.get("chart") or {}).get("result")
    if not result:
        raise ComparatorError(f"Ativo '{symbol}' nao encontrado", 404)
    res = result[0]
    meta = res.get("meta") or {}
    offset = int(meta.get("gmtoffset") or 0)
    stamps = res.get("timestamp") or []
    indicators = res.get("indicators") or {}
    adj = ((indicators.get("adjclose") or [{}])[0] or {}).get("adjclose")
    close = ((indicators.get("quote") or [{}])[0] or {}).get("close") or []
    values = adj if adj and any(v is not None for v in adj) else close

    dates, out = [], []
    for ts, value in zip(stamps, values):
        if value is None or value <= 0:
            continue
        day = dt.datetime.fromtimestamp(ts + offset, dt.timezone.utc).strftime("%Y-%m-%d")
        if dates and dates[-1] == day:
            out[-1] = round(value, 6)
            continue
        dates.append(day)
        out.append(round(value, 6))
    if len(dates) < 2:
        raise ComparatorError(f"Sem historico para '{symbol}'", 404)
    return {
        "symbol": meta.get("symbol") or symbol,
        "name": meta.get("longName") or meta.get("shortName") or symbol,
        "currency": meta.get("currency"),
        "kind": "market",
        "dates": dates,
        "values": out,
    }


def search_symbols(query: str) -> list[dict]:
    query = (query or "").strip()
    if len(query) < 2:
        return []
    url = "https://query2.finance.yahoo.com/v1/finance/search?quotesCount=8&newsCount=0&q=" + urllib.parse.quote(query)
    try:
        payload = _get_json(url, tries=2, timeout=10)
    except Exception:
        return []
    out = []
    for item in payload.get("quotes", []):
        if item.get("symbol"):
            out.append({
                "symbol": item["symbol"],
                "name": item.get("shortname") or item.get("longname") or "",
                "exchange": item.get("exchDisp") or "",
                "type": item.get("typeDisp") or "",
            })
    return out


# ---------------------------------------------------------------- renda fixa
def _rows_from_bcb(code: int) -> list[tuple[str, float]]:
    """SGS em blocos de até 10 anos (limite da API para séries diárias). Valor em %."""
    out, start, today = [], _RF_START, dt.date.today()
    while start <= today:
        end = min(dt.date(start.year + 9, 12, 31), today)
        rows = _get_json(
            f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{code}/dados?formato=json"
            f"&dataInicial={start:%d/%m/%Y}&dataFinal={end:%d/%m/%Y}",
            tries=1,
            timeout=15,
        )
        for item in rows:
            day = dt.datetime.strptime(item["data"], "%d/%m/%Y").date().isoformat()
            out.append((day, float(item["valor"])))
        start = end + dt.timedelta(days=1)
    return out


def _rows_from_ipea(code: int) -> list[tuple[str, float]]:
    """Reserva: Ipeadata. CDI/Selic vêm em % a.a. e são convertidas para % a.d. (base 252)."""
    series, kind = _IPEA[code]
    payload = _get_json(f"https://www.ipeadata.gov.br/api/odata4/ValoresSerie(SERCODIGO='{series}')", tries=2, timeout=40)
    business_days = None
    if code == 11:
        # a Selic do Ipeadata vem com fins de semana/feriados repetidos; usa só os dias úteis do CDI
        business_days = {day for day, _ in _rows_from_ipea(12)}
    out = []
    for item in payload.get("value", []):
        day, value = (item.get("VALDATA") or "")[:10], item.get("VALVALOR")
        if value is None or day < _RF_START.isoformat():
            continue
        if kind == "aa" and dt.date.fromisoformat(day).weekday() >= 5:
            continue
        if business_days is not None and day not in business_days:
            continue
        pct = ((1 + value / 100) ** (1 / 252) - 1) * 100 if kind == "aa" else float(value)
        out.append((day, pct))
    out.sort()
    return out


def _rf_rows_for(code: int) -> list[tuple[dt.date, float]]:
    """Taxas (decimais) por data: memória → BCB (salva no banco) → Ipeadata → banco."""
    with _lock:
        hit = _rf_rows.get(code)
        if hit and time.time() - hit[0] < _RF_TTL:
            return hit[1]
    # cópia salva no banco é suficiente se estiver em dia (evita esperar o BCB a cada 6h)
    saved = _bcb_series_load(code, _RF_START.isoformat(), dt.date.today().isoformat())
    fresh_limit = (dt.date.today() - dt.timedelta(days=40 if code == 433 else 5)).isoformat()
    if saved and len(saved) > 100 and saved[0][0] <= "2000-01-31" and saved[-1][0] >= fresh_limit:
        parsed = [(dt.date.fromisoformat(day), value / 100) for day, value in saved]
        with _lock:
            _rf_rows[code] = (time.time(), parsed)
        return parsed
    rows = None
    try:
        rows = _rows_from_bcb(code)
        if len(rows) > 100:
            _bcb_series_store(code, rows)
        else:
            rows = None
    except Exception:
        rows = None
    if not rows:
        try:
            rows = _rows_from_ipea(code) or None
        except Exception:
            rows = None
    if not rows:
        rows = saved or None
    if not rows:
        raise ComparatorError("Banco Central e Ipeadata indisponiveis no momento. Tente novamente em alguns minutos.")
    parsed = [(dt.date.fromisoformat(day), value / 100) for day, value in rows]
    with _lock:
        _rf_rows[code] = (time.time(), parsed)
    return parsed


def _num(text: str) -> float:
    return float(text.replace(",", "."))


def parse_fixed_income(symbol: str):
    """CDI, SELIC, IPCA, 110%CDI, CDI+2, IPCA+6 → (base, multiplicador, spread a.a.)."""
    s = (symbol or "").upper().replace(" ", "")
    match = re.fullmatch(r"(\d+(?:[.,]\d+)?)%(CDI|SELIC)", s)
    if match:
        return match.group(2), _num(match.group(1)) / 100, 0.0
    match = re.fullmatch(r"(CDI|SELIC|IPCA)(?:\+(\d+(?:[.,]\d+)?)%?)?", s)
    if match:
        return match.group(1), 1.0, (_num(match.group(2)) / 100 if match.group(2) else 0.0)
    return None


def _fixed_income_series(symbol: str, base: str, mult: float, spread: float) -> dict:
    rows = _rf_rows_for(_SGS[base])
    dates, values, level = [], [], 1.0
    if base in ("CDI", "SELIC"):
        # a taxa do dia útil anterior rende até o dia seguinte
        prev = None
        for day, rate in rows:
            if prev is not None:
                level *= (1 + mult * prev) * (1 + spread) ** (1 / 252)
            dates.append(day.isoformat())
            values.append(round(level, 10))
            prev = rate
    else:
        # IPCA mensal distribuído pelos dias corridos do mês (só dias de semana na série)
        for first_day, rate in rows:
            nxt = dt.date(first_day.year + first_day.month // 12, first_day.month % 12 + 1, 1)
            n_days = (nxt - first_day).days
            for k in range(n_days):
                day = first_day + dt.timedelta(days=k)
                if day.weekday() < 5:
                    factor = (1 + rate) ** (k / n_days) * (1 + spread) ** (k / 365.25)
                    dates.append(day.isoformat())
                    values.append(round(level * factor, 10))
            level *= (1 + rate) * (1 + spread) ** (n_days / 365.25)

    label = {"CDI": "CDI", "SELIC": "Selic", "IPCA": "IPCA"}[base]
    if mult != 1:
        label = f"{mult * 100:g}% do {label}"
    if spread:
        label += f" + {spread * 100:g}% a.a."
    if not (base == "IPCA" and not spread):
        label += " (bruto, sem IR)"
    return {
        "symbol": symbol.upper().replace(" ", ""),
        "name": label,
        "currency": "BRL",
        "kind": "fixed_income",
        "dates": dates,
        "values": values,
    }


# ---------------------------------------------------------------- entrada pública
def get_comparison_series(symbol: str) -> dict:
    symbol = (symbol or "").strip()
    if not symbol:
        raise ComparatorError("Informe o ativo", 400)
    key = symbol.upper().replace(" ", "")
    with _lock:
        hit = _cache.get(key)
        if hit and time.time() - hit[0] < _CACHE_TTL:
            return hit[1]
    fixed = parse_fixed_income(symbol)
    data = _fixed_income_series(symbol, *fixed) if fixed else _yahoo_chart(symbol)
    with _lock:
        _cache[key] = (time.time(), data)
    return data
