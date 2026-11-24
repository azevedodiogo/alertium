# Identifica uma pasta de ensaio e lê as configurações junto dos registos.

from pathlib import Path

from src.common.config import read_config
from src.protocols.subcontrol.messages import Role


ROOT = Path(__file__).resolve().parents[2]
DEFAULT_RUN = ROOT / "context/phase4-results/static"


# Associa cada configuração de cliente ao registo da pasta escolhida.
def load_clients(directory: Path, prefix: str, role: Role) -> dict:
    configs = {}
    for path in sorted(directory.glob(f"{prefix}[0-9]*.conf")):
        try:
            configs[path.stem] = read_config(path, role, log_override=path.with_suffix(".log"))
        except ValueError as exc:
            raise ValueError(f"{path.name}: {exc}") from exc
    return configs
