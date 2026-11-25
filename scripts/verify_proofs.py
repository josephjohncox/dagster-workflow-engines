"""Run the pinned Nagini proofs and require every semantic mutant to be rejected.

Fails closed: a missing tool, wrong version, timeout, unparsable result,
unexpected diagnostic, or a mutant that is not rejected for its stated reason is
a failure. Nothing here imports the verifier into the project's own
environment. See docs/verification.md.
"""

import argparse
import ast
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SOURCE_ROOT = ROOT / "packages" / "workflow-ipc" / "src"
PROOF_FILE = "workflow_ipc/retirement_policy.py"
ANNOTATIONS_FILE = "workflow_ipc/proof_annotations.py"
PROVED_FUNCTIONS = ("published_retirable", "pending_retirable")
CALL_SITE = ("workflow_ipc/retention.py", "_classify_files")
JAVA_MAJOR = 17
PINNED = {"nagini": "1.3.1", "mypy": "1.5.0", "jpype1": "1.7.1"}
FORBIDDEN_IN_SUCCESS = re.compile(r"might not hold|error|unknown|timeout|traceback", re.I)
NOT_A_PROOF_FAILURE = re.compile(
    r"Translation failed|Type error|Traceback|ModuleNotFoundError|SyntaxError|Java|JVM"
)


class Failure(Exception):
    pass


@dataclass(frozen=True)
class Tools:
    nagini: Path
    z3: Path
    python: Path
    java_home: str


def find_java_home() -> str:
    candidates = []
    if os.environ.get("JAVA_HOME"):
        candidates.append(os.environ["JAVA_HOME"])
    if sys.platform == "darwin" and Path("/usr/libexec/java_home").exists():
        found = subprocess.run(
            ["/usr/libexec/java_home", "-v", str(JAVA_MAJOR)],
            capture_output=True,
            text=True,
            check=False,
        )
        if found.returncode == 0:
            candidates.append(found.stdout.strip())
    for home in candidates:
        java = Path(home) / "bin" / "java"
        if not java.exists():
            continue
        out = subprocess.run([str(java), "-version"], capture_output=True, text=True, check=False)
        match = re.search(r'version "(\d+)', out.stderr)
        if out.returncode == 0 and match and int(match.group(1)) == JAVA_MAJOR:
            return home
    raise Failure(
        f"A JDK {JAVA_MAJOR} is required: set JAVA_HOME to one "
        f"(found: {candidates or 'no candidate'})"
    )


def check_tools(env_dir: Path) -> Tools:
    python = env_dir / "bin" / "python"
    nagini, z3 = env_dir / "bin" / "nagini", env_dir / "bin" / "z3"
    for path in (python, nagini, z3):
        if not path.exists():
            raise Failure(f"{path} is missing; run `mise run verify:setup`")
    probe = subprocess.run(
        [
            str(python),
            "-c",
            "import json,sys\nfrom importlib import metadata\n"
            "print(json.dumps({'python': list(sys.version_info[:2]), 'dist': {n: "
            "metadata.version(n) for n in ('nagini', 'mypy', 'jpype1', 'z3-solver')}}))",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if probe.returncode != 0:
        raise Failure(f"The verification environment is unusable: {probe.stderr.strip()}")
    info = json.loads(probe.stdout)
    if info["python"] != [3, 13]:
        raise Failure(f"The verification environment must be Python 3.13, not {info['python']}")
    for name, version in PINNED.items():
        if info["dist"][name] != version:
            raise Failure(f"{name} must be {version}, found {info['dist'][name]}")
    z3_version = subprocess.run([str(z3), "--version"], capture_output=True, text=True, check=False)
    if z3_version.returncode != 0:
        raise Failure("The pinned z3 executable does not run")
    print(
        f"tools: nagini {info['dist']['nagini']}, mypy {info['dist']['mypy']}, "
        f"jpype1 {info['dist']['jpype1']}, z3-solver {info['dist']['z3-solver']} "
        f"({z3_version.stdout.strip()}), JDK {JAVA_MAJOR} at {find_java_home()}"
    )
    return Tools(nagini, z3, python, find_java_home())


def run_nagini(tools: Tools, source_root: Path, timeout: float) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "JAVA_HOME": tools.java_home}
    try:
        return subprocess.run(
            [str(tools.nagini), "--z3", str(tools.z3), PROOF_FILE],
            cwd=source_root,
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise Failure(f"Nagini timed out after {timeout:.0f}s; a timeout is not a proof") from exc


def check_positive(tools: Tools, source_root: Path, timeout: float) -> None:
    result = run_nagini(tools, source_root, timeout)
    lines = [line for line in result.stdout.splitlines() if line.strip()]
    if (
        result.returncode != 0
        or not lines
        or lines[0] != "Verification successful"
        or any(FORBIDDEN_IN_SUCCESS.search(line) for line in lines[:1])
        or result.stderr.strip()
    ):
        raise Failure("The proof did not verify:\n" + result.stdout[-2000:] + result.stderr[-2000:])
    print(f"proved: {PROOF_FILE} ({', '.join(PROVED_FUNCTIONS)}): {lines[0]}; {lines[-1]}")


def copy_sources(destination: Path) -> Path:
    shutil.copytree(
        SOURCE_ROOT / "workflow_ipc",
        destination / "workflow_ipc",
        ignore=shutil.ignore_patterns("__pycache__", ".mypy_cache*"),
    )
    return destination


def check_mutants(tools: Tools, timeout: float) -> None:
    spec = json.loads((ROOT / "verification" / "proof_mutants.json").read_text())
    target = spec["target"]
    if target != PROOF_FILE or not spec["mutants"]:
        raise Failure("proof_mutants.json does not name the proof target")
    original = (SOURCE_ROOT / target).read_text()
    for mutant in spec["mutants"]:
        if original.count(mutant["old"]) != 1:
            raise Failure(f"mutant {mutant['name']!r}: its edit does not match exactly once")
        with tempfile.TemporaryDirectory(prefix="nagini-mutant-") as temporary:
            root = copy_sources(Path(temporary))
            (root / target).write_text(original.replace(mutant["old"], mutant["new"], 1))
            result = run_nagini(tools, root, timeout)
        output = result.stdout + result.stderr
        rejected = (
            result.returncode != 0
            and result.stdout.startswith("Verification failed")
            and mutant["diagnostic"] in output
            and not NOT_A_PROOF_FAILURE.search(output)
        )
        if not rejected:
            raise Failure(
                f"mutant {mutant['name']!r} was not rejected for its stated reason "
                f"(rc={result.returncode}):\n{output[-1500:]}"
            )
        print(f"rejected: {mutant['name']}")


def call_names(function: ast.FunctionDef) -> set[str]:
    return {
        node.func.id
        for node in ast.walk(function)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    }


def check_linkage(tools: Tools) -> None:
    """The proved functions are defined here, called by the collector, and annotated."""
    tree = ast.parse((SOURCE_ROOT / PROOF_FILE).read_text())
    functions = {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef)}
    for name in PROVED_FUNCTIONS:
        function = functions.get(name)
        if function is None:
            raise Failure(f"{name} is not defined in {PROOF_FILE}")
        if "Ensures" not in call_names(function):
            raise Failure(f"{name} has no Ensures contract")
    path, caller = CALL_SITE
    module = ast.parse((SOURCE_ROOT / path).read_text())
    imported = {
        alias.name
        for node in module.body
        if isinstance(node, ast.ImportFrom) and node.module == "workflow_ipc.retirement_policy"
        for alias in node.names
    }
    scanner = next(
        n for n in ast.walk(module) if isinstance(n, ast.FunctionDef) and n.name == caller
    )
    for name in PROVED_FUNCTIONS:
        if name not in imported or name not in call_names(scanner):
            raise Failure(f"{path}:{caller} does not import and call {name}")
    upstream = subprocess.run(
        [
            str(tools.python),
            "-c",
            "import json\nimport nagini_contracts.contracts as c\n"
            "print(json.dumps(c.CONTRACT_FUNCS + c.CONTRACT_WRAPPER_FUNCS))",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if upstream.returncode != 0:
        raise Failure("Cannot read the upstream contract names")
    known = set(json.loads(upstream.stdout))
    annotations = ast.parse((SOURCE_ROOT / ANNOTATIONS_FILE).read_text())
    defined = {n.name for n in annotations.body if isinstance(n, ast.FunctionDef)}
    unknown = defined - known
    if not defined or unknown:
        raise Failure(
            f"{ANNOTATIONS_FILE} defines names Nagini does not treat as contracts: {unknown}"
        )
    used = {
        alias.name
        for node in tree.body
        if isinstance(node, ast.ImportFrom) and node.module == "workflow_ipc.proof_annotations"
        for alias in node.names
    }
    if not used <= defined:
        raise Failure("The proof file imports contract names that the runtime seam lacks")
    print(f"linkage: collector calls {', '.join(PROVED_FUNCTIONS)}; seam names {sorted(defined)}")


def check_distribution(dist: Path) -> None:
    wheels = sorted(dist.glob("workflow_ipc-*.whl"))
    if len(wheels) != 1:
        raise Failure(f"Expected exactly one workflow_ipc wheel in {dist}, found {len(wheels)}")
    with zipfile.ZipFile(wheels[0]) as wheel:
        for relative in (PROOF_FILE, ANNOTATIONS_FILE, CALL_SITE[0]):
            if wheel.read(relative) != (SOURCE_ROOT / relative).read_bytes():
                raise Failure(f"{relative} in {wheels[0].name} differs from the verified source")
        metadata_name = next(n for n in wheel.namelist() if n.endswith(".dist-info/METADATA"))
        requires = [
            line
            for line in wheel.read(metadata_name).decode().splitlines()
            if line.startswith("Requires-Dist:")
        ]
    heavy = [line for line in requires if re.search(r"nagini|jpype|z3|mypy", line, re.I)]
    if heavy:
        raise Failure(f"The runtime wheel requires verifier packages: {heavy}")
    print(f"parity: {wheels[0].name} ships the verified bytes and requires no verifier")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env", type=Path, default=ROOT / ".verify" / "nagini")
    parser.add_argument("--timeout", type=float, default=600)
    parser.add_argument("--dist", type=Path, help="directory with a built workflow_ipc wheel")
    args = parser.parse_args()
    try:
        tools = check_tools(args.env)
        check_linkage(tools)
        check_positive(tools, SOURCE_ROOT, args.timeout)
        check_mutants(tools, args.timeout)
        if args.dist is not None:
            check_distribution(args.dist)
    except Failure as failure:
        print(f"FAILED: {failure}", file=sys.stderr)
        return 1
    print("verify:proofs OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
