# Identifica ensaios arquivados e pastas brutas geradas pelo lançador.
from pathlib import Path

from src.common.config import read_config
from src.protocols.subcontrol.messages import Role

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_RUN = ROOT / "core-tests/phase-4/01-three-brokers"


def archived_phase(directory: Path) -> Path | None:
    phase = directory.parent
    if phase.name in {f"phase-{n}" for n in range(1, 5)} and (phase / "config").is_dir() and (directory / "captures").is_dir():
        return phase
    return None


def load_clients(directory: Path, prefix: str, role: Role) -> dict:
    directory = directory.resolve()
    configs = {}
    phase = archived_phase(directory)
    if phase is not None:
        number = int(phase.name[-1])
        log_dir = directory / "results"
        if not log_dir.is_dir():
            log_dir = phase / "results" / directory.name  # Compatibilidade com arquivos anteriores.
        count = (3 if prefix == "pub" else 6) if number >= 3 else 1
        for index in range(1, count + 1):
            name = f"{prefix}{index}"
            stem = "publisher" if prefix == "pub" else "subscriber"
            if number >= 3:
                stem += str(index)
            if number == 4 and name == "sub6" and directory.name == "02-timed-subscription":
                stem += "-timed"
            path = phase / "config" / f"{stem}.conf"
            configs[name] = read_config(path, role, log_override=log_dir / f"{name}.log")
        return configs
    # Compatibilidade com pastas brutas e arquivos no formato anterior.
    source = directory / "conf" if (directory / "conf").is_dir() else directory
    for path in sorted(source.glob(f"{prefix}[0-9]*.conf")):
        try:
            configs[path.stem] = read_config(path, role, log_override=path.with_suffix(".log"))
        except ValueError as exc:
            raise ValueError(f"{path.name}: {exc}") from exc
    return configs
