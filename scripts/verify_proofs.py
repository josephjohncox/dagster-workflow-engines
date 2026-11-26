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
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MANIFEST = ROOT / "verification" / "proofs.json"
JAVA_MAJOR = 17
PINNED = {"nagini": "1.3.1", "mypy": "1.5.0", "jpype1": "1.7.1"}
# The complete stdout of a successful run, and nothing else: a banner followed by any
# further finding (UNKNOWN, skipped, an error) is not a proof.
SUCCESS_OUTPUT = re.compile(
    r"Verification successful\nVerification took [0-9]+(\.[0-9]+)? seconds\.\n?"
)
# The z3-solver pin in verification/nagini.lock.txt, by Nagini's own platform marker.
Z3_ARM = ("4.16.0.0", "Z3 version 4.16.0")
Z3_OTHER = ("4.8.7.0", "Z3 version 4.8.7")
NOT_A_PROOF_FAILURE = re.compile(
    r"Translation failed|Type error|Traceback|ModuleNotFoundError|SyntaxError|Java|JVM"
)
# Contract calls that would let a source file assume what it should prove.
FORBIDDEN_CONTRACTS = {"Assume", "Refute"}
ANNOTATIONS_FILE = "workflow_ipc/proof_annotations.py"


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
    package, banner = Z3_ARM if platform.machine().lower() in {"arm64", "aarch64"} else Z3_OTHER
    if info["dist"]["z3-solver"] != package or not z3_version.stdout.startswith(banner):
        raise Failure(
            f"z3-solver must be {package} on this platform, found {info['dist']['z3-solver']} "
            f"({z3_version.stdout.strip()})"
        )
    print(
        f"tools: nagini {info['dist']['nagini']}, mypy {info['dist']['mypy']}, "
        f"jpype1 {info['dist']['jpype1']}, z3-solver {info['dist']['z3-solver']} "
        f"({z3_version.stdout.strip()}), JDK {JAVA_MAJOR} at {find_java_home()}"
    )
    return Tools(nagini, z3, python, find_java_home())


def source_roots(manifest: dict) -> list[Path]:
    return sorted({ROOT / target["root"] for target in manifest["targets"]})


def run_nagini(
    tools: Tools, root: Path, relative_file: str, mypy_path: str, timeout: float
) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "JAVA_HOME": tools.java_home, "MYPYPATH": mypy_path}
    try:
        return subprocess.run(
            [str(tools.nagini), "--z3", str(tools.z3), relative_file],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise Failure(f"Nagini timed out after {timeout:.0f}s; a timeout is not a proof") from exc


def check_positive(tools: Tools, target: dict, roots: list[Path], timeout: float) -> None:
    mypy_path = os.pathsep.join(str(root) for root in roots)
    result = run_nagini(tools, ROOT / target["root"], target["file"], mypy_path, timeout)
    lines = [line for line in result.stdout.splitlines() if line.strip()]
    if (
        result.returncode != 0
        or result.stderr.strip()
        or not SUCCESS_OUTPUT.fullmatch(result.stdout)
    ):
        raise Failure(
            f"{target['name']} did not verify:\n" + result.stdout[-2000:] + result.stderr[-2000:]
        )
    print(
        f"proved: {target['name']}: {target['file']} ({', '.join(target['functions'])}): "
        f"{lines[0]}; {lines[-1]}"
    )


def check_mutants(tools: Tools, target: dict, roots: list[Path], timeout: float) -> None:
    original = (ROOT / target["root"] / target["file"]).read_text()
    if not target["mutants"]:
        raise Failure(f"{target['name']} has no semantic mutants")
    for mutant in target["mutants"]:
        if original.count(mutant["old"]) != 1:
            raise Failure(f"mutant {mutant['name']!r}: its edit does not match exactly once")
        if mutant["old"] == mutant["new"]:
            raise Failure(f"mutant {mutant['name']!r} changes nothing")
        with tempfile.TemporaryDirectory(prefix="nagini-mutant-") as temporary:
            copies = []
            for root in roots:
                copy = Path(temporary) / root.relative_to(ROOT)
                for package in root.iterdir():
                    if package.is_dir() and (package / "__init__.py").exists():
                        shutil.copytree(
                            package,
                            copy / package.name,
                            ignore=shutil.ignore_patterns("__pycache__", ".mypy_cache*"),
                        )
                copies.append(copy)
            mutated = Path(temporary) / target["root"] / target["file"]
            mutated.write_text(original.replace(mutant["old"], mutant["new"], 1))
            result = run_nagini(
                tools,
                Path(temporary) / target["root"],
                target["file"],
                os.pathsep.join(str(copy) for copy in copies),
                timeout,
            )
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
        print(f"rejected: {target['name']}: {mutant['name']}")


def call_names(function: ast.AST) -> set[str]:
    return {
        node.func.id
        for node in ast.walk(function)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    }


def decorator_names(node: ast.FunctionDef) -> set[str]:
    return {d.id for d in node.decorator_list if isinstance(d, ast.Name)}


def check_linkage(tools: Tools, target: dict) -> None:
    """Proved functions carry contracts, are called by production code, and assume nothing."""
    root = ROOT / target["root"]
    tree = ast.parse((root / target["file"]).read_text())
    functions = {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef)}
    classes = {n.name: n for n in tree.body if isinstance(n, ast.ClassDef)}
    for name in target["functions"]:
        function = functions.get(name)
        if function is None:
            raise Failure(f"{name} is not defined in {target['file']}")
        if not call_names(function) & {"Ensures", "Exsures"}:
            raise Failure(f"{name} has no postcondition")
    forbidden = call_names(tree) & FORBIDDEN_CONTRACTS
    if forbidden:
        raise Failure(f"{target['file']} uses {sorted(forbidden)}, which assumes a property")
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "Requires"
            and node.args
            and isinstance(node.args[0], ast.Constant)
            and node.args[0].value is False
        ):
            raise Failure(f"{target['file']} has Requires(False)")
    contract_only = {
        f"{cls.name}.{method.name}"
        for cls in classes.values()
        for method in cls.body
        if isinstance(method, ast.FunctionDef) and "ContractOnly" in decorator_names(method)
    }
    trusted = {name for name in contract_only if name.split(".")[0] in target["ports"]}
    if contract_only != trusted:
        raise Failure(f"{target['file']} has contract-only methods outside {target['ports']}")
    for site in target["call_sites"]:
        module = ast.parse((root / site["file"]).read_text())
        imported = {
            alias.name
            for node in module.body
            if isinstance(node, ast.ImportFrom) and node.module == site["imports"]
            for alias in node.names
        }
        caller = next(
            (
                n
                for n in ast.walk(module)
                if isinstance(n, ast.FunctionDef) and n.name == site["function"]
            ),
            None,
        )
        if caller is None:
            raise Failure(f"{site['file']} has no {site['function']}")
        for name in site["calls"]:
            if name not in imported or name not in call_names(caller):
                raise Failure(f"{site['file']}:{site['function']} does not import and call {name}")
    print(
        f"linkage: {target['name']}: called from "
        f"{', '.join(s['file'] + ':' + s['function'] for s in target['call_sites'])}; "
        f"trusted port contracts {sorted(trusted) or 'none'}"
    )


def check_seam(tools: Tools) -> None:
    upstream = subprocess.run(
        [
            str(tools.python),
            "-c",
            "import json\nimport nagini_contracts.contracts as c\nprint(json.dumps(dir(c)))",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if upstream.returncode != 0:
        raise Failure("Cannot read the upstream contract names")
    known = set(json.loads(upstream.stdout))
    seam = ast.parse((ROOT / "packages/workflow-ipc/src" / ANNOTATIONS_FILE).read_text())
    defined = {n.name for n in seam.body if isinstance(n, ast.FunctionDef)}
    if not defined or not defined <= known:
        raise Failure(f"{ANNOTATIONS_FILE} defines non-contract names: {sorted(defined - known)}")
    print(f"seam: {sorted(defined)} are upstream contract names")


def check_distribution(dist: Path, manifest: dict) -> None:
    """Each wheel must ship byte-identical copies of the proved and calling files."""
    wheels = {
        "workflow-ipc": sorted(dist.glob("workflow_ipc-*.whl")),
        "dagster-workflow-engines": sorted(dist.glob("dagster_workflow_engines-*.whl")),
    }
    if any(len(found) != 1 for found in wheels.values()):
        raise Failure(f"Expected one wheel for each of the two packages in {dist}")
    expected: dict[str, dict[str, Path]] = {name: {} for name in wheels}
    seam = ROOT / "packages/workflow-ipc/src" / ANNOTATIONS_FILE
    expected["workflow-ipc"][ANNOTATIONS_FILE] = seam
    for target in manifest["targets"]:
        root = ROOT / target["root"]
        package = (
            "dagster-workflow-engines"
            if "dagster-workflow-engines" in target["root"]
            else ("workflow-ipc")
        )
        for relative in (target["file"], *(site["file"] for site in target["call_sites"])):
            expected[package][relative] = root / relative
    heavy: list[str] = []
    for package, files in expected.items():
        wheel_path = wheels[package][0]
        with zipfile.ZipFile(wheel_path) as wheel:
            for relative, source in sorted(files.items()):
                if wheel.read(relative) != source.read_bytes():
                    raise Failure(f"{relative} in {wheel_path.name} differs from the source")
            metadata_name = next(n for n in wheel.namelist() if n.endswith(".dist-info/METADATA"))
            for line in wheel.read(metadata_name).decode().splitlines():
                if line.startswith("Requires-Dist:") and re.search(
                    r"nagini|jpype|z3|mypy", line, re.I
                ):
                    heavy.append(line)
    if heavy:
        raise Failure(f"A runtime wheel requires verifier packages: {heavy}")
    names = ", ".join(found[0].name for found in wheels.values())
    print(f"parity: {names} ship the verified bytes; no verifier requirement")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env", type=Path, default=ROOT / ".verify" / "nagini")
    parser.add_argument("--timeout", type=float, default=600)
    parser.add_argument("--dist", type=Path, help="directory with the built wheels")
    parser.add_argument("--only", help="run only the named target")
    args = parser.parse_args()
    try:
        manifest = json.loads(MANIFEST.read_text())
        targets = [t for t in manifest["targets"] if args.only in (None, t["name"])]
        if not targets:
            raise Failure("No proof target selected")
        roots = source_roots(manifest)
        tools = check_tools(args.env)
        check_seam(tools)
        for target in targets:
            check_linkage(tools, target)
            check_positive(tools, target, roots, args.timeout)
            check_mutants(tools, target, roots, args.timeout)
        if args.dist is not None:
            check_distribution(args.dist, manifest)
    except Failure as failure:
        print(f"FAILED: {failure}", file=sys.stderr)
        return 1
    print("verify:proofs OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
