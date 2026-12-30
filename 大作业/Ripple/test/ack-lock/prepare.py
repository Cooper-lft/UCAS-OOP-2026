"""从当前 Ripple 源码及指定 SQLite 对照文件编译实验版本，并保存编译清单。"""

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[1]
sys.path.insert(0, str(HERE.parent))
from prepare_dependencies import prepare_dependencies
JAVA = Path(os.environ['JAVA_HOME']) / 'bin' if os.environ.get('JAVA_HOME') else Path(shutil.which('java.exe')).parent
MODULES = ['ripple-common', 'ripple-server', 'ripple-client']


def prepare(variant, extra_sources=()):
    """按 variant 选择 SQLite 实现，额外编译 extra_sources 中的探针。返回 Java 类路径和编译清单路径。"""
    original_files = sorted(path for module in MODULES
                            for path in (PROJECT / module / 'src/main/java').rglob('*.java'))
    override_dir = HERE / 'baseline' / variant
    files = []
    for path in original_files:
        override = override_dir / path.name
        files.append(override if path.parent.name == 'sqlite' and override.is_file() else path)
    files.extend(extra_sources)
    library = prepare_dependencies()
    hashes = {path.relative_to(PROJECT).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
              for path in files}
    digest = hashlib.sha256(json.dumps([hashes, library.name], sort_keys=True).encode()).hexdigest()
    runtime = HERE.parent / 'target' / 'ack-runtime' / (variant + '-' + digest[:12])
    manifest = runtime / 'compiled.json'
    lib = library / '*'
    if not manifest.exists():
        runtime.mkdir(parents=True, exist_ok=True)
        classes = runtime / 'classes'
        classes.mkdir(exist_ok=True)
        jars = ';'.join(p.as_posix() for p in sorted(library.glob('*.jar')))
        args = ['--release', '8', '-encoding', 'UTF-8', '-cp', f'"{jars}"', '-d', f'"{classes.as_posix()}"']
        args.extend(f'"{path.as_posix()}"' for path in files)
        argfile = runtime / 'javac.args'
        argfile.write_text('\n'.join(args), encoding='utf-8')
        compiled = subprocess.run([str(JAVA / 'javac.exe'), '@' + str(argfile)], capture_output=True)
        (runtime / 'compile.log').write_bytes(compiled.stdout + compiled.stderr)
        if compiled.returncode:
            raise RuntimeError(f'编译失败，参见 {runtime / "compile.log"}')
        manifest.write_text(json.dumps(dict(variant=variant, sha256=digest, inputs=hashes), indent=2), encoding='utf-8')
    return str(runtime / 'classes') + ';' + str(lib), manifest
