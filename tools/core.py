# Configura a topologia existente e executa ensaios numa sessão CORE ativa.

import argparse
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time
import xml.etree.ElementTree as ET


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.common.config import read_config
from src.protocols.subcontrol.messages import Role


# Define o atraso e as perdas nas quatro ligações entre routers.
def configure(path: Path, delay: float, loss: float) -> None:
    if not math.isfinite(delay) or not math.isfinite(loss) or delay < 0 or not 0 <= loss <= 100:
        raise ValueError("Delay must be nonnegative and loss must be between 0 and 100")
    tree = ET.parse(path)
    routers = {node.get("id") for node in tree.findall("./devices/device") if node.get("type") == "router"}
    count = 0
    for link in tree.findall("./links/link"):
        if link.get("node1") in routers and link.get("node2") in routers:
            options = link.find("options")
            if options is None:
                options = ET.SubElement(link, "options")
            options.set("delay", str(round(delay * 1000)))
            options.set("loss", str(loss))
            options.set("unidirectional", "0")
            count += 1
    if count != 4:
        raise ValueError(f"Expected four router links, found {count}")
    tree.write(path, encoding="UTF-8", xml_declaration=True)
    print(f"Updated {count} router links: delay={delay} ms, loss={loss}% in both directions")


# Executa um cenário na sessão CORE e recolhe os resultados.
def run_experiment(arguments) -> int:
    directory = arguments.output.resolve()
    directory.mkdir(parents=True, exist_ok=False)
    overrides = dict(entry.split("=", 1) for entry in arguments.channel)

    # Resolve o socket de comandos CORE de um nó.
    def channel(node):
        return overrides.get(node, str(arguments.session_dir.resolve() / node))

    # Constrói o comando a executar no nó CORE escolhido.
    def command(node, args):
        return ["vcmd", "-I", "-c", channel(node), "--", *map(str, args)]

    if arguments.phase == 4:
        participants = [(f"broker{number}", "broker", f"broker{number}.conf") for number in range(1, 4)]
    else:
        participants = [("broker1", "broker", "broker.conf")]
    if arguments.phase >= 3:
        participants.extend((f"sub{number}", "subscriber", f"subscriber{number}.conf") for number in range(1, 7))
        participants.extend((f"pub{number}", "publisher", f"publisher{number}.conf") for number in range(1, 4))
    else:
        participants.extend((("sub1", "subscriber", "subscriber.conf"), ("pub1", "publisher", "publisher.conf")))
    source = ROOT / "core"
    if arguments.phase >= 3:
        source /= f"phase{arguments.phase}"
    configs = {}
    validation = [sys.executable, "-B", str(ROOT / "tools/validate.py")]
    routing_deadline = time.monotonic() + 60
    for node, role, name in participants:
        if node == "sub6" and arguments.timed:
            name = "subscriber6-timed.conf"
        original = source / name
        contents = original.read_text()
        if role != "broker":
            contents = "\n".join(f"log={directory / (node + '.log')}" if line.partition("=")[0].strip() == "log" else line for line in contents.splitlines()) + "\n"
        config = directory / f"{node}.conf"
        config.write_text(contents)
        configs[node] = read_config(config, Role[role.upper()])
        if role != "broker" and not getattr(configs[node], "actions", ()):
            validation.extend((f"--validate-{role}", node, str(config), str(directory / f"{node}.log")))
        subprocess.run(command(node, ["test", "-r", config]), check=True, timeout=5)
        if role == "broker":
            addresses = [address for address, _ in configs[node].peers]
        else:
            addresses = [configs[node].broker_control[0]]
        for address in addresses:
            probe = command(node, ["ping", "-c", "5", "-i", "0.2", "-W", "2", address])
            while True:
                result = subprocess.run(probe, stdout=subprocess.DEVNULL, timeout=5)
                if not result.returncode:
                    break
                if time.monotonic() >= routing_deadline:
                    result.check_returncode()
    duration = max(getattr(config, "duration", 0) for config in configs.values()) + 10
    default_captures = ["broker1:eth0", "broker2:eth0", "broker3:eth0"] if arguments.phase == 4 else ["r1:eth0"]
    captures = arguments.capture or default_captures
    metadata = {"phase": arguments.phase, "timed": arguments.timed, "started_unix_ms": time.time_ns() // 1_000_000, "captures": captures, "channels": {node: channel(node) for node, _, _ in participants}, "router_links": [dict(link.find("options").attrib) for link in ET.parse(ROOT / "core/topology.xml").findall("./links/link") if link.find("options") is not None]}
    (directory / "conditions.json").write_text(json.dumps(metadata, indent=2) + "\n")
    processes = []
    files = []

    # Lança um comando no nó e regista o PID e a saída de terminal.
    def launch(node, label, args):
        output = (directory / f"{label}.terminal.log").open("w")
        files.append(output)
        pid = directory / f"{label}.pid"
        remote = ["python3", "-B", ROOT / "tools/core.py", "node", "--pid-file", pid, "--", *args]
        process = subprocess.Popen(command(node, remote), stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT)
        processes.append((node, label, pid, process))
        return process

    try:
        for index, capture in enumerate(captures):
            node, interface = capture.split(":", 1)
            path = directory / f"{node}-{interface}.pcap"
            process = launch(node, f"capture{index}", ["timeout", "--signal=INT", str(duration), "tcpdump", "-U", "-n", "-i", interface, "-w", str(path), "tcp port 7310 or udp port 7311"])
            deadline = time.monotonic() + 5
            while not path.exists() or path.stat().st_size < 24:
                if process.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError(f"Capture failed to start: {capture}; see capture{index}.terminal.log")
                time.sleep(0.05)
        applications = []
        for node, role, _ in participants:
            process = launch(node, node, [str(ROOT / "run.sh"), role, "--id", node, "--config", str(directory / f"{node}.conf")])
            applications.append((node, process))
        deadline = time.monotonic() + duration
        for node, process in applications:
            status = process.wait(timeout=max(0.1, deadline - time.monotonic()))
            if status:
                raise RuntimeError(f"{node} failed ({status}); see {node}.terminal.log")
        if arguments.timed:
            print("sub6 uses timed filters; compare its log with its SUBSCRIBE and UNSUBSCRIBE capture.")
        return subprocess.run(validation, check=False).returncode
    finally:
        for node, label, pid, process in reversed(processes):
            if process.poll() is None:
                if pid.exists():
                    number = int(pid.read_text())
                    subprocess.run(command(node, ["kill", "-TERM", str(number)]), check=False, timeout=5, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.terminate()
                    process.wait(timeout=5)
        for output in files:
            output.close()


# Lê o comando da ferramenta e seleciona a configuração, execução ou lançamento.
def main() -> int:
    parser = argparse.ArgumentParser(description='Configure the existing topology and run experiments in an active CORE session.')
    commands = parser.add_subparsers(dest="action", required=True)
    network = commands.add_parser("network", help="Edit the four router links before opening the CORE session")
    network.add_argument("--delay-ms", type=float, required=True)
    network.add_argument("--loss", type=float, required=True)
    run = commands.add_parser("run", help="Run in the same container as the active CORE session")
    run.add_argument("--phase", type=int, choices=(1, 2, 3, 4), required=True)
    run.add_argument("--timed", action="store_true", help="Add the timed sub6 scenario in phase 4")
    run.add_argument("--session-dir", type=Path, required=True)
    run.add_argument("--channel", action="append", default=[], metavar="NODE=SOCKET")
    run.add_argument("--capture", action="append", default=[], metavar="NODE:INTERFACE")
    run.add_argument("--output", type=Path, required=True)
    node = commands.add_parser("node", help=argparse.SUPPRESS)
    node.add_argument("--pid-file", type=Path, required=True)
    node.add_argument("command", nargs=argparse.REMAINDER)
    arguments = parser.parse_args()
    try:
        if arguments.action == "network":
            configure(ROOT / "core/topology.xml", arguments.delay_ms, arguments.loss)
            return 0
        if arguments.action == "node":
            arguments.pid_file.write_text(str(os.getpid()))
            command = arguments.command[1:] if arguments.command[:1] == ["--"] else arguments.command
            os.execvp(command[0], command)
        if arguments.timed and arguments.phase != 4:
            parser.error("--timed is supported only in phase 4")
        return run_experiment(arguments)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        print(f"CORE experiment: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
