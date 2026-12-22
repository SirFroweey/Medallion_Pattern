"""Finds likely personal data (PII) in text. Reports kinds and line numbers only, never the values."""

import re
from collections.abc import Callable

from pydantic import BaseModel, ConfigDict

from tools.quality_gate import constants
from tools.quality_gate.settings import Pii

EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@([A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,})")
US_PHONE = re.compile(r"(?<![\w.-])(?:\+?1[ .-]?)?\(?([2-9]\d{2})\)?[ .-](\d{3})[ .-](\d{4})(?![\w-])")
INTERNATIONAL_PHONE = re.compile(r"(?<![\w+])\+[1-9]\d{0,2}[ .-]?\d(?:[ .-]?\d){6,13}(?![\w-])")
SSN = re.compile(r"(?<![\d-])(?!000|666|9\d\d)\d{3}-(?!00)\d{2}-(?!0000)\d{4}(?![\d-])")
CARD = re.compile(r"(?<![\d-])(?:\d[ -]?){12,18}\d(?![\d-])")
IBAN = re.compile(r"\b[A-Z]{2}\d{2}(?: ?[A-Z0-9]){11,30}\b")
CARD_BRANDS = (
    (re.compile(r"4"), {13, 16, 19}),
    (re.compile(r"5[1-5]|2(?:2[2-9]|[3-6]\d|7[01]|720)"), {16}),
    (re.compile(r"3[47]"), {15}),
    (re.compile(r"6(?:011|5)"), {16, 19}),
)
FICTIONAL_LINES = range(constants.FICTIONAL_LINE_FIRST, constants.FICTIONAL_LINE_LAST + 1)
IBAN_LENGTHS = range(constants.IBAN_MIN_LENGTH, constants.IBAN_MAX_LENGTH + 1)


class Hit(BaseModel):
    model_config = ConfigDict(frozen=True)

    kind: str
    line: int


def _luhn(digits: str) -> bool:
    total = 0
    for index, char in enumerate(reversed(digits)):
        value = int(char) * (2 if index % 2 else 1)
        total += value - constants.LUHN_CARRY if value > constants.LUHN_CARRY else value
    return total % constants.LUHN_MODULUS == 0


def _emails(line: str, rules: Pii) -> bool:
    allowed_emails = {e.lower() for e in rules.allow_emails}
    for match in EMAIL.finditer(line):
        address, domain = match.group(0).lower(), match.group(1).lower()
        allowed = address in allowed_emails or any(
            domain == d or domain.endswith("." + d) for d in rules.allow_email_domains
        )
        if not allowed:
            return True
    return False


def _phones(line: str, rules: Pii) -> bool:
    for match in US_PHONE.finditer(line):
        _, exchange, number = match.groups()
        if not (exchange == constants.FICTIONAL_EXCHANGE and int(number) in FICTIONAL_LINES):
            return True
    return bool(INTERNATIONAL_PHONE.search(line))


def _ssns(line: str, rules: Pii) -> bool:
    return bool(SSN.search(line))


def _cards(line: str, rules: Pii) -> bool:
    for match in CARD.finditer(line):
        digits = re.sub(r"\D", "", match.group(0))
        brand = any(p.match(digits) and len(digits) in lengths for p, lengths in CARD_BRANDS)
        if brand and len(set(digits)) > 1 and _luhn(digits):
            return True
    return False


def _ibans(line: str, rules: Pii) -> bool:
    for match in IBAN.finditer(line):
        iban = match.group(0).replace(" ", "")
        if len(iban) in IBAN_LENGTHS:
            rearranged = iban[constants.IBAN_PREFIX_LENGTH :] + iban[: constants.IBAN_PREFIX_LENGTH]
            number = "".join(str(int(c, constants.IBAN_DIGIT_BASE)) for c in rearranged)
            if int(number) % constants.IBAN_MODULUS == constants.IBAN_VALID_REMAINDER:
                return True
    return False


DETECTORS: dict[str, Callable[[str, Pii], bool]] = {
    "email": _emails,
    "phone": _phones,
    "ssn": _ssns,
    "creditCard": _cards,
    "iban": _ibans,
}


def scan(text: str, rules: Pii, honor_marker: bool = False) -> list[Hit]:
    """Every (kind, line) with likely PII. `honor_marker` skips lines tagged as synthetic fixtures."""
    hits: list[Hit] = []
    for number, line in enumerate(text[: rules.max_scan_bytes].splitlines(), start=1):
        if honor_marker and rules.file_suppress_marker in line:
            continue
        hits.extend(Hit(kind=kind, line=number) for kind in rules.detectors if DETECTORS[kind](line, rules))
    return hits


def kinds(hits: list[Hit]) -> str:
    return ", ".join(sorted({hit.kind for hit in hits}))


def lines(hits: list[Hit]) -> str:
    return ", ".join(str(n) for n in sorted({hit.line for hit in hits}))
