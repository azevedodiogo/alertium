# Cria o ZIP de entrega com run.sh e src na raiz.

import argparse
from pathlib import Path
import zipfile


ROOT = Path(__file__).resolve().parents[1]


# Reúne os ficheiros da entrega num ZIP com run.sh na raiz.
def build_archive(output: Path, final: bool = False) -> None:
    report = ROOT / "report" / "report.pdf"
    if final and not report.is_file():
        raise ValueError("Final submission requires report/report.pdf")
    files = [ROOT / "run.sh", ROOT / "README.md"]
    for folder in ("src", "core-tests", "phases", "tools", "tests"):
        files.extend(path for path in (ROOT / folder).rglob("*") if path.is_file() and not path.is_symlink() and "__pycache__" not in path.parts and path.suffix not in (".pyc", ".pid"))
    output.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(output, "x", compression=zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(files):
            if path.resolve() != output.resolve():
                archive.write(path, path.relative_to(ROOT))
        if final:
            archive.write(report, "relatorio.pdf")


# Lê o turno e o grupo e cria o ZIP de entrega pedido.
def main() -> None:
    parser = argparse.ArgumentParser(description='Create the submission ZIP with run.sh and src at its root.')
    parser.add_argument("--turn", required=True, type=int)
    parser.add_argument("--group", required=True, type=int)
    parser.add_argument("--final", action="store_true")
    arguments = parser.parse_args()
    if arguments.turn < 1 or arguments.group < 1:
        parser.error("Turn and group must be positive")
    output = ROOT / "dist" / f"CC-TP2-PL{arguments.turn}-G{arguments.group}.zip"
    try:
        build_archive(output, arguments.final)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(output)


if __name__ == "__main__":
    main()
