"""Posicoes em staking.

A quantidade alocada em staking sai da custodia negociavel da corretora e nao
aparece em nenhuma API publica (checado no Mercado Bitcoin: nem a v4 nem a TAPI
v3 legada expoem o saldo em staking, e nenhuma delas tem endpoint de staking).
A recompensa, porem, rende de forma continua e ja representa valor real na
carteira.

Modelagem: em vez de gravar um lancamento sintetico por dia, guardamos a posicao
(principal + taxa) e calculamos a recompensa acumulada na LEITURA. A projecao
parte sempre de uma ancora - a ultima conferencia manual feita no app da
corretora - entao o numero nasce de um dado real e so extrapola dali pra frente:

    recompensa(t) = anchor_qty + principal * apy * (t - anchor_at) / 365

Reconciliar e so atualizar a ancora; a taxa pode ser re-derivada a partir de
duas ancoras consecutivas (ver `derive_apy`). Nao ha custo de aquisicao
associado - a recompensa entra como ganho em aberto na posicao.
"""

import logging
from datetime import date, datetime

from ..db import get_db

logger = logging.getLogger(__name__)

DAYS_IN_YEAR = 365.0


def _parse_date(value):
    if not value:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(text[: len(fmt) + 2], fmt).date()
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(text).date()
    except ValueError:
        return None


def accrued_reward(principal, apy, anchor_qty, anchor_at, as_of=None):
    """Recompensa total acumulada ate `as_of`, partindo da ancora.

    A projecao e linear sobre o principal (o MB mantem a quantidade alocada fixa
    e acumula a recompensa em separado, sem auto-compor), e nunca retrocede:
    datas anteriores a ancora devolvem a propria ancora."""
    principal = float(principal or 0.0)
    apy = float(apy or 0.0)
    anchor_qty = float(anchor_qty or 0.0)
    anchor_day = _parse_date(anchor_at)
    target = _parse_date(as_of) or date.today()
    if anchor_day is None or principal <= 0 or apy <= 0:
        return anchor_qty
    elapsed_days = (target - anchor_day).days
    if elapsed_days <= 0:
        return anchor_qty
    return anchor_qty + principal * apy * (elapsed_days / DAYS_IN_YEAR)


def derive_apy(principal, reward_delta, days):
    """Taxa anual implicita num intervalo observado (usada na reconciliacao)."""
    principal = float(principal or 0.0)
    days = float(days or 0.0)
    if principal <= 0 or days <= 0:
        return None
    return float(reward_delta) / principal * (DAYS_IN_YEAR / days)


def _staking_table_exists(db):
    row = db.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'staking_positions'"
    ).fetchone()
    return row is not None


def get_staking_rewards(portfolio_ids, as_of=None):
    """Mapa ticker -> dados da posicao em staking, com a recompensa acumulada.

    Devolve {} quando nao ha posicoes (ou a tabela ainda nao existe), pra que o
    snapshot da carteira siga funcionando sem staking configurado."""
    pids = [int(pid) for pid in (portfolio_ids or []) if str(pid).strip()]
    if not pids:
        return {}
    db = get_db()
    if not _staking_table_exists(db):
        return {}
    placeholders = ",".join(["?"] * len(pids))
    rows = db.execute(
        """
        SELECT ticker, principal, apy, anchor_qty, anchor_at, start_date, provider
        FROM staking_positions
        WHERE portfolio_id IN ("""
        + placeholders
        + """)
        """,
        tuple(pids),
    ).fetchall()

    rewards = {}
    for row in rows:
        ticker = str(row["ticker"]).strip().upper()
        if not ticker:
            continue
        principal = float(row["principal"] or 0.0)
        reward_qty = accrued_reward(
            principal,
            row["apy"],
            row["anchor_qty"],
            row["anchor_at"],
            as_of=as_of,
        )
        anchor_qty = float(row["anchor_qty"] or 0.0)
        entry = rewards.setdefault(
            ticker,
            {
                "principal": 0.0,
                "apy": float(row["apy"] or 0.0),
                "reward_qty": 0.0,
                "anchor_qty": 0.0,
                "anchor_at": row["anchor_at"],
                "start_date": row["start_date"],
                "provider": row["provider"] or "",
            },
        )
        entry["principal"] += principal
        entry["reward_qty"] += reward_qty
        entry["anchor_qty"] += anchor_qty
        entry["accrued_since_anchor"] = entry["reward_qty"] - entry["anchor_qty"]
    return rewards


def reconcile(portfolio_id, ticker, observed_reward_qty, observed_at=None, update_apy=True):
    """Reancora a posicao num valor conferido no app da corretora.

    Com duas ancoras consecutivas da pra re-derivar a taxa real do periodo, que
    e o que mantem a projecao honesta ao longo do tempo."""
    db = get_db()
    if not _staking_table_exists(db):
        return None
    ticker_up = str(ticker or "").strip().upper()
    row = db.execute(
        """
        SELECT id, principal, apy, anchor_qty, anchor_at
        FROM staking_positions
        WHERE portfolio_id = ? AND UPPER(ticker) = ?
        """,
        (int(portfolio_id), ticker_up),
    ).fetchone()
    if not row:
        return None

    observed_day = _parse_date(observed_at) or date.today()
    previous_day = _parse_date(row["anchor_at"])
    observed_qty = float(observed_reward_qty)
    new_apy = float(row["apy"] or 0.0)

    if update_apy and previous_day is not None:
        elapsed = (observed_day - previous_day).days
        delta = observed_qty - float(row["anchor_qty"] or 0.0)
        derived = derive_apy(row["principal"], delta, elapsed)
        if derived is not None and derived > 0:
            new_apy = derived

    db.execute(
        """
        UPDATE staking_positions
        SET anchor_qty = ?, anchor_at = ?, apy = ?, updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
        """,
        (observed_qty, observed_day.strftime("%Y-%m-%d"), new_apy, int(row["id"])),
    )
    db.commit()
    return {"ticker": ticker_up, "anchor_qty": observed_qty, "apy": new_apy}
