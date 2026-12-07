"""Classify errors at a single order submission boundary, before reconciliation."""
import json
import re


def _error_fields(exc):
    message = str(exc).strip()
    start = message.find("{")
    if start >= 0:
        try:
            data, _ = json.JSONDecoder().raw_decode(message[start:])
        except ValueError:
            pass
        else:
            if isinstance(data, dict):
                return (str(data.get("label") or "").upper(), str(data.get("code") or ""),
                        str(data.get("message") or data.get("detail") or "").strip().lower())
    return "", "", message.lower()


def insufficient_funds_rejection(exc):
    import ccxt
    if isinstance(exc, ccxt.InsufficientFunds):
        return True
    if not isinstance(exc, ccxt.ExchangeError):
        return False
    label, _, reason = _error_fields(exc)
    if label:
        return label in {"BALANCE_NOT_ENOUGH", "FUTURES_BALANCE_NOT_ENOUGH",
                         "MARGIN_BALANCE_NOT_ENOUGH", "INSUFFICIENT_AVAILABLE"}
    return bool(re.fullmatch(
        r"(?:(?:gate|gateio|gate\.io)\s+)?(?:insufficient (?:available )?(?:funds|balance|margin)"
        r"|(?:available )?balance (?:not enough|is insufficient)|余额不足|订单金额超出账户余额)[.!]?", reason))


def definite_rejection(exc):
    import ccxt
    if not isinstance(exc, ccxt.ExchangeError):
        return False
    label, code, reason = _error_fields(exc)
    # Some of these are InvalidOrder subclasses. A duplicate can refer to an
    # earlier accepted request and a lookup failure says nothing about a POST.
    if (isinstance(exc, (ccxt.OrderNotFound, ccxt.OrderNotCached, ccxt.DuplicateOrderId))
            or any(w in (label + " " + reason).lower() for w in ("duplicate", "already exists", "not_found"))):
        return False
    return (isinstance(exc, (ccxt.InvalidOrder, ccxt.AuthenticationError, ccxt.PermissionDenied))
            or insufficient_funds_rejection(exc) or code in {"1027", "1030"}
            or label in {"POC_FILL_IMMEDIATELY", "ORDER_POC_IMMEDIATE"})


def definitely_unsent(exc):
    """Accept an explicit pre-send failure only; generic timeouts can lose an ACK."""
    from requests.exceptions import ConnectTimeout
    from urllib3.exceptions import NewConnectionError
    # CCXT wraps the underlying requests exception. MaxRetryError exposes the
    # connection failure in reason. Never infer delivery from free-form text.
    seen = set()
    while isinstance(exc, BaseException) and id(exc) not in seen:
        seen.add(id(exc))
        if isinstance(exc, (ConnectTimeout, NewConnectionError)):
            return True
        exc = exc.__cause__ or getattr(exc, "reason", None)
    return False
