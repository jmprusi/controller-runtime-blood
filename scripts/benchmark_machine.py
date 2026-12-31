"""Record the hardware and source revision of a measured operator pair."""
import os
from pathlib import Path
import platform
import re
import subprocess


def hardware():
    """Only collect public hardware specifications, never host or user names."""
    count = os.cpu_count()
    model, memory = "", 0
    try:
        if platform.system() == "Darwin":
            model, size = subprocess.check_output(
                ["sysctl", "-n", "machdep.cpu.brand_string", "hw.memsize"], text=True
            ).strip().splitlines()
            memory = int(size)
        elif platform.system() == "Linux":
            cpu = Path("/proc/cpuinfo").read_text()
            info = Path("/proc/meminfo").read_text()
            if match := re.search(r"^model name\s*:\s*([^\n]+)", cpu, re.M):
                model = match[1]
            if match := re.search(r"^MemTotal:\s*(\d+)\s*kB", info, re.M):
                memory = int(match[1]) * 1024
    except (OSError, ValueError, subprocess.SubprocessError):
        pass
    parts = []
    if re.fullmatch(r"[a-zA-Z0-9 .()+@/-]{1,120}", model.strip()):
        parts.append(model.strip())
    if count:
        parts.append(f"{count} logical CPUs")
    if memory > 0:
        parts.append(f"{memory / 2**30:.1f} GiB RAM")
    return "The host reported " + ", ".join(parts) + "." if parts else ""


def environment(root, build):
    result = hardware()
    match = re.search(r"vcs\.revision=([0-9a-f]{40})\b", build)
    if not match or not (root / ".git").exists():
        return result
    # Reports and test-only code can change while the timed programs are
    # identical. Only cite a revision for a clean set of binary sources.
    sources = ["pkg", "cmd", "examples", "workspace.blood", "scripts/blood-tls-client",
               "test/go.mod", "test/go.sum", "test/reference", "test/integration/upstream",
               "test/integration/upstream_greeting.go"]
    try:
        def git(*args):
            return subprocess.check_output(["git", *args], cwd=root, text=True, stderr=subprocess.DEVNULL).strip()

        if git("rev-parse", "HEAD") == match[1] and not git("status", "--porcelain", "--untracked-files=normal", "--", *sources):
            result += f" Operator sources matched Git revision `{match[1][:12]}`."
    except (OSError, subprocess.SubprocessError):
        pass
    return result.strip()
