# Validação comum aos identificadores de nós e aos segmentos de tópicos.


# Aceita um identificador não vazio, sem espaços em branco nem NUL.
def valid_identifier(value: str) -> bool:
    return bool(value) and not any(c.isspace() or c == "\0" for c in value)
