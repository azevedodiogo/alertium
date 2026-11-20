"""Validation shared by node identifiers and topic segments."""


def valid_identifier(value: str) -> bool:
    return bool(value) and not any(c.isspace() or c == "\0" for c in value)
