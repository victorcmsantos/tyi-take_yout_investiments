"""Builds a consolidated 'Visão geral' payload for the Finanças dashboard from
Pierre data: accounts + balances + credit limits, current-vs-previous month
spend (rhythm, heatmap, categories with variation), recent transactions, and
the cash-flow buckets (Receita/DespFixa/Cartao/DespAvulsa/Sobra).
"""

import calendar
import os
import unicodedata
from datetime import date, timedelta

import cashflow
import datasource
import manual
import overrides
import pierre
import recurring
import settings

# Pierre's own virtual wallet (not a real bank account) is hidden.
HIDDEN_ACCOUNT_NAMES = {"carteira pierre", "carteira"}
# Savings accounts are not checking accounts; excluded from "Contas correntes".
SAVINGS_SUBTYPES = {"SAVINGS", "SAVINGS_ACCOUNT", "POUPANCA"}
# Not real spending categories (card settlement / transfers between own accounts).
HIDDEN_SPEND_CATEGORIES = {
    "Pagamento de cartão de crédito",
    "Transferência mesma titularidade",
    "Movimentação interna",
}


def _norm(text):
    """Lowercase + strip accents, for matching bank/connector names."""
    return unicodedata.normalize("NFKD", str(text or "")).encode("ascii", "ignore").decode().lower()


def _amt(it):
    """BRL value of a transaction: effectiveAmount is the converted amount for
    international purchases; amount may be in the foreign currency."""
    v = it.get("effectiveAmount")
    if v is None:
        v = it.get("amount")
    try:
        return abs(float(v or 0.0))
    except (TypeError, ValueError):
        return 0.0


def _acc_list(accounts_raw):
    acc = (accounts_raw or {}).get("data")
    if isinstance(acc, dict):
        acc = acc.get("data")
    return acc or []


def _make_logo_fn(acc_list):
    """Resolve a bank/card logo for a transaction by matching its connector
    (from account_info.name) against the connected accounts."""
    conn_logo = []
    for a in acc_list:
        logo = a.get("connectorImageUrl")
        conn = _norm(a.get("connectorName"))
        if conn and logo:
            conn_logo.append((conn, logo))

    def fn(item):
        ai = item.get("account_info") or {}
        if ai.get("logo"):
            return ai["logo"]
        name = _norm(ai.get("name") or item.get("description"))
        for conn, logo in conn_logo:
            if conn in name:
                return logo
        return ""

    return fn


def _month_bounds(year, month):
    last = calendar.monthrange(year, month)[1]
    return f"{year:04d}-{month:02d}-01", f"{year:04d}-{month:02d}-{last:02d}", last


def _prev_month(year, month):
    return (year - 1, 12) if month == 1 else (year, month - 1)


def _next_month(year, month):
    return (year + 1, 1) if month == 12 else (year, month + 1)


def _shift_ym(ym, months):
    """'2026-08' shifted by N months -> 'YYYY-MM'."""
    idx = int(ym[:4]) * 12 + int(ym[5:7]) - 1 + months
    return f"{idx // 12:04d}-{idx % 12 + 1:02d}"


def _ym_diff(a, b):
    """Whole months from ym ``a`` to ym ``b``."""
    return (int(b[:4]) * 12 + int(b[5:7])) - (int(a[:4]) * 12 + int(a[5:7]))


def _is_bill_payment(it):
    """True when a credit on the card is the SETTLEMENT of a previous statement
    (the bank debiting the bill), as opposed to an estorno / crédito concedido —
    which is a real reduction of the current invoice.

    Desde ago/2026 o Santander manda a quitação como "DEB. AUTOM. DE FATURA EM
    C/C" (categoria "Transferência - Mesma instituição"), sem a palavra
    "pagamento" — por isso também vale qualquer crédito que cite a fatura e não
    seja estorno."""
    desc = _norm(it.get("description"))
    if "pagamento" in _norm(it.get("category")) + " " + desc:
        return True
    return "fatura" in desc and "estorno" not in desc


def _plastic(last4):
    """The physical card's last4, or None when the feed doesn't tag it (credits
    often come with a zeroed number)."""
    s = str(last4 or "").strip()[-4:]
    return s if s.strip("0") else None


def _collect_bills(month_ym):
    """The bank's CLOSED statements (get-bills) keyed by account, for the bill
    that CLOSES in ``month_ym`` — the debt the app books in that month. Most
    banks charge it on the 1st of M+1, but some close and charge inside the same
    month (Mercado Pago: fecha dia 15, vence dia 20), so the bill is matched by
    its own closing month instead of assuming the due date is a month later.

    Each bill also carries its SETTLEMENT (the ``payments`` the bank reports on
    it): ``paid`` is true once a FULL_PAYMENT shows up or the payments cover the
    total — which is what lets a card whose fatura já foi quitada restart on the
    cycle that is now open (ver ``rolled`` em build_overview).

    Also returns, per account, the due date's (offset in months, day) relative to
    the closing month — learned from that card's most recent bill, and used to
    date the statement that is still open."""
    bill_by_acct, due_pattern, newest = {}, {}, {}
    bdata = (datasource.get_bills() or {}).get("data")
    if isinstance(bdata, dict):
        bdata = bdata.get("data")
    for b in bdata or []:
        due = str(b.get("dueDate") or "")[:10]
        close = str(b.get("billClosingDate") or "")[:10]
        if not due:
            continue
        closes_ym = close[:7] if close else _shift_ym(due[:7], -1)
        aid = b.get("accountId")
        if close >= newest.get(aid, ""):
            newest[aid] = close
            due_pattern[aid] = (_ym_diff(closes_ym, due[:7]), int(due[8:10]))
        if closes_ym != month_ym:
            continue
        slot = bill_by_acct.setdefault(
            aid, {"total": 0.0, "min": 0.0, "due": due, "paid_amount": 0.0, "paid_date": None, "full": False})
        slot["total"] += float(b.get("totalAmount") or 0.0)
        slot["min"] += float(b.get("minimumPaymentAmount") or 0.0)
        for pay in b.get("payments") or []:
            slot["paid_amount"] += abs(float(pay.get("amount") or 0.0))
            slot["full"] = slot["full"] or str(pay.get("valueType") or "").upper() == "FULL_PAYMENT"
            pd = str(pay.get("paymentDate") or "")[:10]
            if pd > (slot["paid_date"] or ""):
                slot["paid_date"] = pd
    for slot in bill_by_acct.values():
        slot["paid_amount"] = round(slot["paid_amount"], 2)
        slot["paid"] = bool(slot["full"] or slot["paid_amount"] >= slot["total"] - 0.01)
    return bill_by_acct, due_pattern


def _open_due_date(month_ym, pattern):
    """Due date of the statement closing in ``month_ym`` while it is still open,
    from the card's own (offset, day) pattern. Defaults to the 1st of M+1."""
    offset, day = pattern or (1, 1)
    ym = _shift_ym(month_ym, offset)
    day = min(max(day, 1), calendar.monthrange(int(ym[:4]), int(ym[5:7]))[1])
    return f"{ym}-{day:02d}"


def _cycle_window(year, month, closing=None):
    """Purchase window for the statement that CLOSES in month M (on the closing
    day) — i.e. the card spending OF month M, which is paid on the 1st of M+1 and
    which the user budgets as month M's debt. Window = [day after the M-1 closing,
    the M closing]. ``closing`` defaults to the global setting; closing <= 1 falls
    back to the calendar month M."""
    if closing is None:
        closing = settings.card_closing_day()
    start, end, _ = _month_bounds(year, month)
    if closing >= 2:
        py, pm = _prev_month(year, month)
        end = date(year, month, min(closing, calendar.monthrange(year, month)[1])).isoformat()
        start = (date(py, pm, min(closing, calendar.monthrange(py, pm)[1])) + timedelta(days=1)).isoformat()
    return start, end


def _match_account(credit_accounts, x):
    """The credit account a purchase's ``account_info`` (name/brand/level) belongs
    to — the connector name inside the card name, plus brand/level when the feed
    tags them. ``x`` may already be a full account (returned as-is); None when
    nothing matches."""
    if isinstance(x, dict) and isinstance(x.get("creditData"), dict):
        return x
    if isinstance(x, dict):
        name = _norm(x.get("name"))
        brand = str(x.get("brand") or "").upper()
        level = str(x.get("level") or "").upper()
    else:
        name, brand, level = _norm(x), "", ""
    best = None
    for a in credit_accounts:
        conn = _norm(a.get("connectorName"))
        if not (conn and conn in name):
            continue
        acd = a.get("creditData") or {}
        ab = str(acd.get("brand") or "").upper()
        al = str(acd.get("level") or "").upper()
        if (not brand or ab == brand) and (not level or al == level):
            best = a
            if brand and level and ab == brand and al == level:
                break  # exact card match
    return best


def _closing_resolver(credit_accounts, ym=None):
    """Build fn(x) -> closing day for a card in month ``ym`` (YYYY-MM), resolving
    the MOST SPECIFIC rule via settings.closing_for: a per-month override, else the
    per-card default (by last4) when brand+level+connector pin one physical card,
    else the per-bank default, else the global default. ``x`` may be a purchase's
    ``account_info`` (name/brand/level), a full credit account (creditData +
    number), or a bare connector string."""
    def resolve(x):
        best = _match_account(credit_accounts, x)
        if best is not None:
            return settings.closing_for(best.get("connectorName"), str(best.get("number") or "")[-4:], ym)
        return settings.closing_for(x.get("name") if isinstance(x, dict) else x, None, ym)
    return resolve


def _pct_delta(cur, prev):
    if not prev:
        return None
    return round(((cur - prev) / prev) * 100.0, 1)


def _spend_by_category(accounts_tx, ym, collect=False, logo_fn=None, include_cards=True):
    """Aggregate real spending by category for transactions whose DATE falls in
    the given month (YYYY-MM) — installments keep their purchase-month, matching
    Pierre. Income and settlement/internal categories are excluded. When
    ``collect`` is set, also returns the underlying transactions per category.
    With ``include_cards=False`` only bank (conta) movements are counted — card
    spend is merged in separately from the invoice cycle (see build_overview)."""
    agg = {}
    items_by_cat = {}

    def add(items, source):
        for it in items or []:
            if str(it.get("date") or "")[:7] != ym:
                continue
            cat = it.get("category")
            if cat in HIDDEN_SPEND_CATEGORIES:
                continue
            value = _amt(it)
            agg[cat] = agg.get(cat, 0.0) + value
            if collect:
                items_by_cat.setdefault(cat, []).append({
                    "date": it.get("date"),
                    "description": it.get("description") or it.get("merchant") or cat,
                    "amount": round(value, 2),
                    "source": source,
                    "logo": logo_fn(it) if logo_fn else "",
                })

    for a in accounts_tx.values():
        if not isinstance(a, dict):
            continue
        add(a.get("bank_transfer"), "conta")
        if include_cards:
            for cv in (a.get("credit_cards") or {}).values():
                if isinstance(cv, dict):
                    add(cv.get("purchases"), "cartao")

    if collect:
        for items in items_by_cat.values():
            items.sort(key=lambda x: x["date"] or "", reverse=True)
        return agg, items_by_cat
    return agg


# Sai da conta, mas não é gasto: aporte em investimento. Conta como saída nos
# buckets (a Sobra tem de sentir o aporte), mas não no "Gasto no mês" — senão um
# CDB de R$ 87 mil vira "gasto do dia" e o mês inteiro fica ilegível.
NON_SPEND_CATEGORIES = {"Investimentos"}


def _non_spend_categories():
    raw = os.getenv("PIERRE_NON_SPEND_CATEGORIES")
    if raw is None:
        return set(NON_SPEND_CATEGORIES)
    return {part.strip() for part in raw.split(",") if part.strip()}


def _by_day_from_buckets(cf, ym):
    """Série diária de GASTO a partir dos buckets do cashflow: compras no cartão
    (pela data da compra, que é o que faz sentido num acumulado do mês) mais os
    débitos de conta que são despesa de verdade.

    A série vinha do `summary.by_day` da fonte, que somava TODO débito de conta —
    então quitação de fatura (gasto já contado como compra) e transferência
    entre contas próprias inflavam o "Gasto no mês". Em agosto/2026 eram
    R$ 34,1k de fatura + R$ 39,5k de movimentação interna em cima de ~R$ 21k de
    gasto real. Os buckets já excluem os dois; aqui tiramos também o aporte em
    investimento (ver NON_SPEND_CATEGORIES)."""
    skip = _non_spend_categories()
    by_day = {}
    for bucket in ("cartao", "despfixa", "despavulsa"):
        for it in (cf.get("bucket_items") or {}).get(bucket) or []:
            day = str(it.get("date") or "")[:10]
            if day[:7] != ym or it.get("category") in skip:
                continue
            by_day[day] = round(by_day.get(day, 0.0) + float(it.get("amount") or 0.0), 2)
    return by_day


def _cumulative(by_day, year, month, days_in_month):
    series = []
    running = 0.0
    for day in range(1, days_in_month + 1):
        key = f"{year:04d}-{month:02d}-{day:02d}"
        running += float(by_day.get(key) or 0.0)
        series.append(round(running, 2))
    return series


def build_ledger(year, month):
    """Flat, date-sorted list of the month's transactions for the Transações tab.
    Account movements (conta) follow the CALENDAR month; card purchases (cartão)
    follow the INVOICE that is due in month M (so they match the Cartões tab and
    the cash-flow model: purchases land in the month their statement is paid)."""
    start, end, _ = _month_bounds(year, month)
    acc_raw = _acc_list(datasource.get_accounts())
    logo_fn = _make_logo_fn(acc_raw)
    # overrides applied AFTER manual.inject (below) so rules reach manual txs too.
    card_by_id = {}
    credit_accounts = []
    for a in acc_raw:
        if a.get("type") == "CREDIT":
            cd = a.get("creditData") or {}
            card_by_id[a.get("id")] = (str(cd.get("brand") or "").upper(),
                                       str(cd.get("level") or "").upper(), a.get("connectorName"))
            credit_accounts.append(a)

    # Each card's statement closes on its own day (Itaú 22, Santander 25, or a
    # per-card default / per-month override...); the statement closing in month M
    # is the card spending OF month M.
    _closing = _closing_resolver(credit_accounts, ym=f"{year:04d}-{month:02d}")
    _win_cache = {}

    def _win_for(x):
        cl = _closing(x)
        if cl not in _win_cache:
            _win_cache[cl] = _cycle_window(year, month, cl)
        return _win_cache[cl]

    def row(it, source, flow, date_override=None):
        return {
            "date": date_override or it.get("date"),
            "description": it.get("description") or it.get("merchant") or it.get("category"),
            "category": it.get("category"),
            "amount": round(_amt(it), 2),
            "source": source,
            "flow": flow,
            "logo": logo_fn(it),
            "manual_id": it.get("manual_id"),
        }

    rows = []

    # Account movements: calendar month. inject first, then overrides (so rules
    # recategorize manual transactions too).
    tx = overrides.apply(manual.inject(datasource.get_transactions(start_date=start, end_date=end), start, end))
    accounts = ((tx.get("data") or {}).get("transactions") or {}).get("accounts") or {}
    for a in accounts.values():
        if not isinstance(a, dict):
            continue
        for it in a.get("received") or []:
            rows.append(row(it, "conta", "in"))
        for it in a.get("bank_transfer") or []:
            rows.append(row(it, "conta", "out"))

    # Card purchases: the statement closing in month M (paid 1st of M+1) = upfront
    # purchases in the window + installment portions due in month M, each card
    # using its own bank's closing day.
    _wins = [_win_for(a) for a in credit_accounts]
    fetch_start = min((w[0] for w in _wins), default=_cycle_window(year, month)[0])
    fetch_end = max((w[1] for w in _wins), default=_cycle_window(year, month)[1])
    cyc = overrides.apply(datasource.get_transactions(start_date=fetch_start, end_date=fetch_end, account_type="CREDIT"))
    cyc_accounts = ((cyc.get("data") or {}).get("transactions") or {}).get("accounts") or {}
    for a in cyc_accounts.values():
        if not isinstance(a, dict):
            continue
        for cv in (a.get("credit_cards") or {}).values():
            if not isinstance(cv, dict):
                continue
            for it in cv.get("purchases") or []:
                if it.get("installment_due_date"):
                    continue  # installment -> from /installments below
                ws, we = _win_for(it.get("account_info") or {})
                if not (ws <= (it.get("date") or "") <= we):
                    continue
                rows.append(row(it, "cartao", "out"))
            # Estornos / créditos concedidos abatem a fatura; o pagamento da
            # fatura anterior (débito do banco) não é movimento deste ciclo.
            for it in cv.get("payments") or []:
                if _is_bill_payment(it):
                    continue
                ws, we = _win_for(it.get("account_info") or {})
                if not (ws <= (it.get("date") or "") <= we):
                    continue
                rows.append(row(it, "cartao", "in"))

    # Parcelas follow the monthly schedule: a parcela due in calendar month M is
    # billed on the statement that closes in M (paid the 1st of M+1).
    cur_ym = f"{year:04d}-{month:02d}"
    try:
        inst_raw = datasource.get_installments(start_date=f"{year - 2}-01-01", end_date=end)
        inst_purchases = ((inst_raw.get("data") or {}).get("purchases")) or []
    except Exception:
        inst_purchases = []
    for p in inst_purchases:
        bl = card_by_id.get(p.get("accountId"))
        if not bl:
            continue
        for inst in p.get("installments") or []:
            due = str(inst.get("dueDate") or "")[:10]
            if due[:7] != cur_ym:
                continue
            rows.append({
                "date": due,
                "description": f"{p.get('description')} {inst.get('installmentNumber')}/{inst.get('totalInstallments')}",
                "category": inst.get("category") or "Parcelamento",
                "amount": round(abs(float(inst.get("amount") or 0.0)), 2),
                "source": "cartao",
                "flow": "out",
                "logo": "",
            })

    rows.sort(key=lambda r: r["date"] or "", reverse=True)
    return {"month": f"{year:04d}-{month:02d}", "transactions": rows}


def build_overview(year, month):
    cur_start, cur_end, cur_days = _month_bounds(year, month)
    py, pm = _prev_month(year, month)
    prev_start, prev_end, prev_days = _month_bounds(py, pm)

    # overrides AFTER manual.inject so recategorization rules also apply to manual
    # transactions (e.g. "Eliane -> Investimentos" on a manual ECS transfer).
    cur_tx = overrides.apply(manual.inject(datasource.get_transactions(start_date=cur_start, end_date=cur_end), cur_start, cur_end))
    prev_tx = overrides.apply(manual.inject(datasource.get_transactions(start_date=prev_start, end_date=prev_end), prev_start, prev_end))
    accounts_raw = datasource.get_accounts()

    cf = cashflow.summarize_cashflow(cur_tx)
    cf_prev = cashflow.summarize_cashflow(prev_tx)
    buckets = cf["buckets"]
    bucket_items = cf.get("bucket_items") or {"receita": [], "despfixa": [], "cartao": [], "despavulsa": []}

    cur_accounts_tx = ((cur_tx.get("data") or {}).get("transactions") or {}).get("accounts") or {}

    # Card id -> (brand, level, connector), to map installments (which carry
    # accountId) to the physical card and its bank (for the closing day).
    card_by_id = {}
    credit_accounts = []
    for a in _acc_list(accounts_raw):
        if a.get("type") == "CREDIT":
            cd = a.get("creditData") or {}
            card_by_id[a.get("id")] = (str(cd.get("brand") or "").upper(),
                                       str(cd.get("level") or "").upper(), a.get("connectorName"))
            credit_accounts.append(a)

    # The card spending OF month M = the statement that CLOSES in M (paid on the
    # 1st of M+1, which the user budgets as month M's debt). Its exact total is the
    # bank's CLOSED bill (get-bills, below); here we build the line items for that
    # cycle, since Pierre tags no billId. Closing day varies BY CARD (per-card
    # override by last4) and BY BANK (Itaú 22, Santander 25...), so each card uses
    # its own window, all closing in month M.
    month_ym = f"{year:04d}-{month:02d}"
    ny, nm = _next_month(year, month)
    next_ym = f"{ny:04d}-{nm:02d}"
    today = date.today().isoformat()
    try:
        bill_by_acct, due_pattern = _collect_bills(month_ym)
    except Exception:
        bill_by_acct, due_pattern = {}, {}

    # Cartão com a fatura do mês JÁ QUITADA recomeça do zero: no mês corrente ele
    # passa a mostrar o ciclo que está aberto agora (as compras feitas depois do
    # fechamento), não a fatura paga — "o que ainda tenho para pagar". Só vale
    # para bancos que fecham E cobram dentro do mesmo mês (Mercado Pago: fecha
    # 15, vence 20); Itaú/Santander vencem no 1º de M+1, então a fatura de M só
    # sai da tela no mês seguinte. Em meses passados nada rola — lá a fatura
    # fechada é o número certo.
    rolled = set()
    if month_ym == today[:7]:
        rolled = {aid for aid, b in bill_by_acct.items() if b.get("paid")}

    _closing = _closing_resolver(credit_accounts, ym=month_ym)
    _win_cache = {}

    def _win_for(x):
        a = _match_account(credit_accounts, x)
        key = (_closing(x), bool(a) and a.get("id") in rolled)
        if key not in _win_cache:
            cl, roll = key
            if roll:
                start, end = _cycle_window(ny, nm, cl)
                end = min(end, today)  # ciclo em curso: só até hoje
            else:
                start, end = _cycle_window(year, month, cl)
            _win_cache[key] = (start, end)
        return _win_cache[key]

    _wins = [_win_for(a) for a in credit_accounts]
    fetch_start = min((w[0] for w in _wins), default=_cycle_window(year, month)[0])
    fetch_end = max((w[1] for w in _wins), default=_cycle_window(year, month)[1])
    cycle_tx = overrides.apply(datasource.get_transactions(start_date=fetch_start, end_date=fetch_end))
    card_accounts_tx = ((cycle_tx.get("data") or {}).get("transactions") or {}).get("accounts") or {}

    # The invoice for the window = upfront purchases made in the window + the
    # installment PORTIONS due in the window (at the installment value, from
    # /installments), so a parcelada appears every month at its parcela amount.
    internal_cats = cashflow.DEFAULT_INTERNAL_CATEGORIES
    card_spend = {}
    # Espelho de card_spend com SÓ o que entra no bucket "Cartão" (fora as
    # categorias internas). É por conta que a fatura fechada substitui o ciclo,
    # então precisamos da parcela do total que pertence a cada cartão.
    card_spend_net = {}
    card_purchases = {}
    cartao_total = 0.0

    # 1) upfront (non-installment) purchases in the window
    for acct in card_accounts_tx.values():
        if not isinstance(acct, dict):
            continue
        for cv in (acct.get("credit_cards") or {}).values():
            if not isinstance(cv, dict):
                continue
            for it in cv.get("purchases") or []:
                if it.get("installment_due_date"):
                    continue  # installment -> from /installments below
                ai = it.get("account_info") or {}
                ws, we = _win_for(ai)
                d = it.get("date") or ""
                if not (ws <= d <= we):
                    continue
                key = (_norm(ai.get("name")), str(ai.get("brand") or "").upper(), str(ai.get("level") or "").upper())
                value = _amt(it)
                card_spend[key] = card_spend.get(key, 0.0) + value
                if it.get("category") not in internal_cats:
                    cartao_total += value
                    card_spend_net[key] = card_spend_net.get(key, 0.0) + value
                card_purchases.setdefault(key, []).append({
                    "date": it.get("date"),
                    "description": it.get("description") or it.get("merchant") or it.get("category"),
                    "category": it.get("category"),
                    "amount": round(value, 2),
                    "source": "cartao",
                    "card_last4": it.get("card_last4"),
                })

    # 1b) estornos / créditos concedidos in the window. A credit on the card that
    # is NOT the settlement of a previous statement lowers this invoice, exactly
    # like the "Pagamentos e créditos devolvidos" line of the fatura. The feed
    # rarely tags the plastic on a credit, so we borrow it from the purchase it
    # reverses (same description on the same card), keeping the per-plastic split
    # honest instead of inventing a "••0000" card.
    for acct in card_accounts_tx.values():
        if not isinstance(acct, dict):
            continue
        for cv in (acct.get("credit_cards") or {}).values():
            if not isinstance(cv, dict):
                continue
            for it in cv.get("payments") or []:
                if _is_bill_payment(it):
                    continue
                ai = it.get("account_info") or {}
                ws, we = _win_for(ai)
                if not (ws <= (it.get("date") or "") <= we):
                    continue
                key = (_norm(ai.get("name")), str(ai.get("brand") or "").upper(), str(ai.get("level") or "").upper())
                value = -_amt(it)
                desc = it.get("description") or it.get("merchant") or it.get("category")
                last4 = _plastic(it.get("card_last4"))
                if not last4:
                    last4 = next((p.get("card_last4") for p in card_purchases.get(key) or []
                                  if _norm(p.get("description")) == _norm(desc)), None)
                card_spend[key] = card_spend.get(key, 0.0) + value
                if it.get("category") not in internal_cats:
                    cartao_total += value
                    card_spend_net[key] = card_spend_net.get(key, 0.0) + value
                card_purchases.setdefault(key, []).append({
                    "date": it.get("date"),
                    "description": desc,
                    "category": it.get("category"),
                    "amount": round(value, 2),
                    "source": "cartao",
                    "card_last4": last4,
                })

    # 2) installment portions billed in this statement. Unlike upfront purchases
    # (which follow the closing-day window), a parcela follows the bank's monthly
    # schedule: a parcela DUE in calendar month M is billed on the statement that
    # closes in M (paid on the 1st of M+1). So we match by month M — this keeps the
    # final parcela on its real invoice (e.g. VINILICOS 2/2 due 27/05 lands on the
    # statement of May, paid 01/06).
    cur_ym = f"{year:04d}-{month:02d}"
    try:
        inst_raw = datasource.get_installments(start_date=f"{year - 2}-01-01", end_date=cur_end)
        inst_purchases = ((inst_raw.get("data") or {}).get("purchases")) or []
    except Exception:
        inst_purchases = []
    for p in inst_purchases:
        bl = card_by_id.get(p.get("accountId"))
        if not bl:
            continue
        brand, level, conn = bl
        key = (_norm(p.get("accountName")), brand, level)
        # Fatura quitada: as parcelas do mês já foram pagas com ela; o ciclo
        # aberto agora carrega as parcelas que vencem em M+1.
        want_ym = next_ym if p.get("accountId") in rolled else cur_ym
        for inst in p.get("installments") or []:
            due = str(inst.get("dueDate") or "")[:10]
            if due[:7] != want_ym:
                continue
            amt = abs(float(inst.get("amount") or 0.0))
            card_spend[key] = card_spend.get(key, 0.0) + amt
            cartao_total += amt
            card_spend_net[key] = card_spend_net.get(key, 0.0) + amt
            card_purchases.setdefault(key, []).append({
                "date": due,
                "description": f"{p.get('description')} {inst.get('installmentNumber')}/{inst.get('totalInstallments')}",
                "category": inst.get("category") or "Parcelamento",
                "amount": round(amt, 2),
                "source": "cartao",
                "card_last4": inst.get("cardLast4"),
            })

    # O bucket "Cartão" (fluxo do mês) é sempre a DÍVIDA do mês: a fatura fechada
    # do banco quando ela existe — inclusive a já quitada, que saiu da conta neste
    # mês —, e a soma do ciclo enquanto ela está aberta. É de propósito que ele
    # difere do painel de Cartões num cartão rolado: lá mostramos o que ainda há
    # para pagar; aqui, o que o mês custou.
    # É resolvido CARTÃO A CARTÃO: trocar o total inteiro pela soma das faturas
    # fechadas zerava todo cartão ainda aberto assim que UM banco fechava — no dia
    # 21/08 só o Mercado Pago (fecha dia 15) tinha bill, e o headline caía para a
    # fatura dele sozinha.
    acc_list = _acc_list(accounts_raw)
    logo_fn = _make_logo_fn(acc_list)
    for a in acc_list:
        if a.get("type") != "CREDIT":
            continue
        bill = bill_by_acct.get(a.get("id"))
        if not bill:
            continue
        cd = a.get("creditData") or {}
        brand = str(cd.get("brand") or "").upper()
        level = str(cd.get("level") or "").upper()
        conn = _norm(a.get("connectorName"))
        cycle = sum(v for (knm, kb, kl), v in card_spend_net.items()
                    if kb == brand and kl == level and conn and conn in knm)
        cartao_total += bill["total"] - cycle
    buckets["cartao"] = round(cartao_total, 2)
    buckets["sobra"] = round(buckets["receita"] - buckets["despfixa"] - buckets["cartao"] - buckets["despavulsa"], 2)

    # --- accounts -------------------------------------------------------------
    bank, credit = [], []
    total_bank = total_limit = total_available = total_used = 0.0
    for a in acc_list:
        kind = a.get("type")
        credit_data = a.get("creditData") or {}
        logo = a.get("connectorImageUrl") or ""
        if kind == "CREDIT":
            limit = float(credit_data.get("limit") or credit_data.get("creditLimit") or 0.0)
            available = float(credit_data.get("availableCreditLimit")
                              or credit_data.get("available") or a.get("balance") or 0.0)
            used = max(limit - available, 0.0)
            additional = [str(c.get("number")) for c in (credit_data.get("additionalCards") or []) if c.get("number")]
            brand = str(credit_data.get("brand") or "").upper()
            level = str(credit_data.get("level") or "").upper()
            conn = _norm(a.get("connectorName"))
            # Headline total = the bank's closed bill (exact). Fall back to the
            # cycle sum when that statement is still open — or when it is already
            # PAID (``rolled``), and the card restarts on the cycle now open.
            bill = bill_by_acct.get(a.get("id"))
            is_rolled = a.get("id") in rolled
            if bill and not is_rolled:
                spent = bill["total"]
                invoice_due = bill["due"]
                invoice_min = round(bill["min"], 2)
            else:
                spent = sum(
                    v for (knm, kb, kl), v in card_spend.items()
                    if kb == brand and kl == level and conn and conn in knm
                )
                # Open (not-yet-closed) statement: dated by this card's own due
                # pattern (Itaú/Santander vencem no 1º de M+1; o Mercado Pago, dia
                # 20 do próprio M). Rolado = a fatura em curso, que vence em M+1.
                invoice_due = _open_due_date(next_ym if is_rolled else month_ym,
                                             due_pattern.get(a.get("id")))
                invoice_min = None
            card_txs = []
            for (knm, kb, kl), items in card_purchases.items():
                if kb == brand and kl == level and conn and conn in knm:
                    card_txs.extend(items)
            card_txs.sort(key=lambda x: x["date"] or "", reverse=True)
            card_txs = [dict(x, logo=logo) for x in card_txs[:120]]
            # Reconciliation: the cycle line items can't sum exactly to the bank's
            # closed bill (purchase-date vs posting-date at the cycle boundary, and
            # Pierre tags no billId). Add an explicit adjustment row so the list
            # always totals the exact invoice. Positive = unlisted spend (shown as
            # an expense); negative = listed beyond the bill (shown as a credit).
            if bill and not is_rolled:
                adj = round(spent - sum(t["amount"] for t in card_txs), 2)
                if abs(adj) >= 0.01:
                    card_txs.append({
                        "date": bill["due"],
                        "description": "Ajuste de fechamento (data de corte)",
                        "category": "Ajuste",
                        "amount": adj,
                        "source": "cartao",
                        "logo": logo,
                        "adjustment": True,
                    })
            # Quebra por PLÁSTICO (titular + adicionais). O número da conta nem
            # sempre é o cartão mais usado — em várias contas todo o gasto está
            # num adicional — então listamos por final, com apelido opcional.
            labels = settings.card_labels_by_last4()
            by_card = {}
            for t in card_txs:
                if t.get("adjustment"):
                    continue
                n = t.get("card_last4")
                entry = by_card.setdefault(n, {"count": 0, "amount": 0.0})
                entry["count"] += 1
                entry["amount"] += t.get("amount") or 0.0
            acct_last4 = str(a.get("number") or "")[-4:]
            cards_breakdown = []
            listed_total = sum(e["amount"] for e in by_card.values()) or 0.0
            for n, e in sorted(by_card.items(), key=lambda x: -x[1]["amount"]):
                cards_breakdown.append({
                    "last4": n,
                    "label": labels.get(n or ""),
                    "is_account_card": bool(n) and n == acct_last4,
                    "count": e["count"],
                    "amount": round(e["amount"], 2),
                    "pct": round((e["amount"] / listed_total) * 100.0, 1) if listed_total else None,
                })
            total_limit += limit
            total_available += available
            total_used += used
            credit.append({
                "name": a.get("customName") or a.get("name"),
                "brand": credit_data.get("brand"),
                "level": credit_data.get("level"),
                "limit": round(limit, 2),
                "available": round(available, 2),
                "used": round(used, 2),
                "spent": round(spent, 2),
                "invoice_total": round(spent, 2),
                "invoice_min": invoice_min,
                "invoice_closed": bool(bill) and not is_rolled,
                # Fatura do mês já quitada: o valor acima é o ciclo que reabriu
                # (compras feitas depois do fechamento), e o pago fica como
                # histórico do mês.
                "invoice_paid": bool(is_rolled),
                "paid_amount": round(bill["total"], 2) if is_rolled else None,
                "paid_date": bill.get("paid_date") if is_rolled else None,
                "cycle_start": _win_for(a)[0] if is_rolled else None,
                # effective = what the cycle window uses this month; default = the
                # per-card/bank fallback (ignoring any month override); month = the
                # explicit override for THIS month (null if none).
                "closing_day": settings.closing_for(a.get("connectorName"), str(a.get("number") or "")[-4:], month_ym),
                "closing_day_default": settings.closing_for(a.get("connectorName"), str(a.get("number") or "")[-4:]),
                "closing_day_month": settings.card_closing_overrides().get(f"{str(a.get('number') or '')[-4:]}|{month_ym}"),
                "logo": logo,
                "last4": str(a.get("number") or "")[-4:],
                "additional_cards": additional,
                "cards_breakdown": cards_breakdown,
                "due_date": invoice_due,
                "transactions": card_txs,
            })
        elif kind == "BANK":
            name = a.get("customName") or a.get("name") or ""
            if name.strip().lower() in HIDDEN_ACCOUNT_NAMES:
                continue
            if str(a.get("subtype") or "").upper() in SAVINGS_SUBTYPES:
                continue
            bal = float(a.get("balance") or 0.0)
            total_bank += bal
            bank.append({
                "name": name,
                "balance": round(bal, 2),
                "logo": logo,
                "subtype": a.get("subtype"),
            })

    # Manual (non-Open-Finance) checking accounts.
    for m in manual.bank_accounts_for_overview():
        bank.append(m)
        total_bank += m["balance"]

    # --- spend rhythm + heatmap ----------------------------------------------
    cur_by_day = _by_day_from_buckets(cf, cur_ym)
    prev_by_day = _by_day_from_buckets(cf_prev, f"{py:04d}-{pm:02d}")
    cur_spent = round(sum(cur_by_day.values()), 2)
    prev_spent = round(sum(prev_by_day.values()), 2)

    # --- categories with variation (date-filtered spending, like Pierre) ------
    # Account (conta) spend follows the CALENDAR month; card spend follows the
    # INVOICE CYCLE (same basis as the Cartões tile and buckets.cartao), so the
    # card categories here reflect the real invoice being built — not just the
    # handful of purchases posted since the 1st. Current-month card spend is
    # reused from `card_purchases` (already installment-aware); the previous
    # month keeps its calendar-month card spend as an approximate baseline.
    prev_accounts_tx = ((prev_tx.get("data") or {}).get("transactions") or {}).get("accounts") or {}
    cur_cat, cur_cat_items = _spend_by_category(
        cur_accounts_tx, cur_ym, collect=True, logo_fn=logo_fn, include_cards=False)
    prev_cat = _spend_by_category(prev_accounts_tx, f"{py:04d}-{pm:02d}")

    # Merge the current invoice-cycle card purchases into the category totals.
    for items in card_purchases.values():
        for it in items:
            cat = it.get("category")
            if cat in HIDDEN_SPEND_CATEGORIES:
                continue
            cur_cat[cat] = cur_cat.get(cat, 0.0) + it.get("amount", 0.0)
            cur_cat_items.setdefault(cat, []).append({
                "date": it.get("date"),
                "description": it.get("description"),
                "amount": it.get("amount"),
                "source": "cartao",
                "logo": "",
            })
    for items in cur_cat_items.values():
        items.sort(key=lambda x: x["date"] or "", reverse=True)

    categories = []
    for name in set(cur_cat) | set(prev_cat):
        ct = cur_cat.get(name, 0.0)
        pt = prev_cat.get(name, 0.0)
        if ct <= 0 and pt <= 0:
            continue
        categories.append({
            "category": name,
            "total": round(ct, 2),
            "prev_total": round(pt, 2),
            "delta_pct": _pct_delta(ct, pt),
            "is_new": pt == 0 and ct > 0,
            "transactions": cur_cat_items.get(name, [])[:30],
        })
    categories.sort(key=lambda c: c["total"], reverse=True)
    top_category = categories[0] if categories else None

    # --- recent transactions, split by source (card vs bank account) ----------
    cur_accounts = ((cur_tx.get("data") or {}).get("transactions") or {}).get("accounts") or {}
    card_items, acct_items = [], []

    def _recent_row(it, flow):
        return {
            "date": it.get("date"),
            "description": it.get("description") or it.get("merchant") or it.get("category"),
            "category": it.get("category"),
            "amount": round(_amt(it), 2),
            "flow": flow,
            "logo": logo_fn(it),
        }

    for a in cur_accounts.values():
        if not isinstance(a, dict):
            continue
        for it in a.get("received") or []:
            acct_items.append(_recent_row(it, "in"))
        for it in a.get("bank_transfer") or []:
            acct_items.append(_recent_row(it, "out"))
    # Recent card items = the invoice items already computed per card (upfront +
    # installment portions), so they match the card totals.
    for c in credit:
        for t in c.get("transactions") or []:
            if t.get("adjustment"):
                continue  # reconciliation line, not a real purchase
            card_items.append(dict(t, flow="out"))

    card_items.sort(key=lambda x: x["date"] or "", reverse=True)
    acct_items.sort(key=lambda x: x["date"] or "", reverse=True)

    # --- planned (recurring) vs realized, with reconciliation ----------------
    plan = recurring.planned_for_month(f"{year:04d}-{month:02d}")
    actual_desc = []
    for a in cur_accounts_tx.values():
        if not isinstance(a, dict):
            continue
        for it in (a.get("received") or []) + (a.get("bank_transfer") or []):
            actual_desc.append(_norm(it.get("description") or it.get("merchant") or ""))
        for cv in (a.get("credit_cards") or {}).values():
            if isinstance(cv, dict):
                for it in cv.get("purchases") or []:
                    actual_desc.append(_norm(it.get("description") or it.get("merchant") or ""))

    def _posted(desc):
        d = _norm(desc)
        return bool(d) and any(d in ad for ad in actual_desc)

    plan_items, pending_total = [], 0.0
    for it in plan["items"]:
        posted = _posted(it["description"])
        if not posted:
            pending_total += float(it["amount"] or 0.0)
        plan_items.append({
            "id": it["id"],
            "description": it["description"],
            "bucket": it["bucket"],
            "amount": round(float(it["amount"] or 0.0), 2),
            "posted": posted,
            "installment_label": it.get("installment_label"),
        })

    return {
        "month": f"{year:04d}-{month:02d}",
        "planned": {
            "buckets": plan["buckets"],
            "sobra": plan["sobra"],
            "pending_total": round(pending_total, 2),
            "items": plan_items,
        },
        "accounts": {
            "bank": bank,
            "credit": credit,
            # Soma do que os cartões mostram AGORA (fatura em aberto de cada um;
            # a já quitada entra pelo ciclo que reabriu). Difere de buckets.cartao,
            # que é a dívida contábil do mês — ver o comentário lá.
            "credit_open_total": round(sum(c["spent"] for c in credit), 2),
            "total_bank_balance": round(total_bank, 2),
            "total_credit_limit": round(total_limit, 2),
            "total_credit_available": round(total_available, 2),
            "total_credit_used": round(total_used, 2),
        },
        "spend": {
            "month_total": round(cur_spent, 2),
            "prev_total": round(prev_spent, 2),
            "delta_pct": _pct_delta(cur_spent, prev_spent),
            "daily_avg": round(cur_spent / cur_days, 2) if cur_days else 0.0,
            "by_day": {k: round(float(v or 0.0), 2) for k, v in cur_by_day.items()},
            "cumulative": {
                "days": list(range(1, cur_days + 1)),
                "current": _cumulative(cur_by_day, year, month, cur_days),
                "previous": _cumulative(prev_by_day, py, pm, prev_days),
            },
            "top_category": top_category,
        },
        "categories": categories,
        "buckets": buckets,
        # Cartão bucket items = the real per-card invoice detail (incl. the
        # closing adjustment), so the Fluxo drill-down sums to the bill total.
        "bucket_items": {
            **bucket_items,
            "cartao": [
                {"date": t.get("date"), "description": t.get("description"),
                 "category": t.get("category"), "amount": t.get("amount"),
                 "source": "cartao", "adjustment": bool(t.get("adjustment"))}
                for c in credit for t in (c.get("transactions") or [])
            ],
        },
        "recent_card": card_items[:6],
        "recent_account": acct_items[:6],
    }


def build_accounts_activity(year, month):
    """Movimentação de cada conta bancária no mês — para a aba Contas (mesmo
    espírito da aba Cartões: um card expansível por conta com o extrato)."""
    start, end, _ = _month_bounds(year, month)
    acc_raw = _acc_list(datasource.get_accounts())
    tx = overrides.apply(manual.inject(datasource.get_transactions(start_date=start, end_date=end), start, end))
    groups = ((tx.get("data") or {}).get("transactions") or {}).get("accounts") or {}

    meta_by_label = {}
    for a in acc_raw:
        if a.get("type") != "BANK":
            continue
        label = a.get("connectorName") or a.get("name") or "Conta"
        entry = meta_by_label.setdefault(label, {"balance": 0.0, "logo": a.get("connectorImageUrl") or "", "numbers": []})
        try:
            entry["balance"] += float(a.get("balance") or 0.0)
        except (TypeError, ValueError):
            pass
        if a.get("number"):
            entry["numbers"].append(str(a.get("number")))
    # Contas manuais: o inject agrupa por chave interna "manual:<id>"; mapeia de
    # volta para nome/logo/saldo, e só cria card por NOME quando não há grupo.
    manual_names = {}
    for m in manual.bank_accounts_for_overview():
        key = f"manual:{m['id']}"
        manual_names[key] = m
        if key not in groups:
            meta_by_label.setdefault(m["name"], {
                "balance": float(m.get("balance") or 0.0),
                "logo": m.get("logo") or "",
                "numbers": [],
                "manual": True,
            })

    accounts = []
    for label in set(groups) | set(meta_by_label):
        g = groups.get(label) or {}
        mm = manual_names.get(label)
        if mm is not None:
            meta_by_label[label] = {
                "balance": float(mm.get("balance") or 0.0),
                "logo": mm.get("logo") or "",
                "numbers": [],
                "manual": True,
            }
            display_name = mm["name"]
        else:
            display_name = label
        movs = []
        for it in g.get("received") or []:
            movs.append({
                "date": it.get("date"),
                "description": it.get("description") or it.get("merchant") or it.get("category"),
                "category": it.get("category"),
                "amount": round(_amt(it), 2),
                "flow": "in",
            })
        for it in g.get("bank_transfer") or []:
            movs.append({
                "date": it.get("date"),
                "description": it.get("description") or it.get("merchant") or it.get("category"),
                "category": it.get("category"),
                "amount": round(_amt(it), 2),
                "flow": "out",
            })
        meta = meta_by_label.get(label)
        if not movs and meta is None:
            continue
        # grupo só de cartões (sem conta bancária nem movimentação) não entra
        if not movs and meta is not None and not meta.get("numbers") and not meta.get("manual") and not meta.get("balance"):
            continue
        movs.sort(key=lambda x: x.get("date") or "", reverse=True)
        total_in = round(sum(m["amount"] for m in movs if m["flow"] == "in"), 2)
        total_out = round(sum(m["amount"] for m in movs if m["flow"] == "out"), 2)
        accounts.append({
            "name": display_name,
            "logo": (meta or {}).get("logo") or "",
            "balance": round((meta or {}).get("balance") or 0.0, 2) if meta else None,
            "number": ((meta or {}).get("numbers") or [None])[0],
            "manual": bool((meta or {}).get("manual")),
            "total_in": total_in,
            "total_out": total_out,
            "net": round(total_in - total_out, 2),
            "transactions": movs,
        })
    accounts.sort(key=lambda a: -(a["total_in"] + a["total_out"]))
    return {"month": f"{year:04d}-{month:02d}", "accounts": accounts}
