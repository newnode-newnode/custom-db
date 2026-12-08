import os
import shutil
from pathlib import Path
from setuptools import setup
from setuptools.command.build_py import build_py as _build_py

try:
    from wheel.bdist_wheel import bdist_wheel as _bdist_wheel

    class PlatformWheel(_bdist_wheel):
        def finalize_options(self):
            super().finalize_options()
            self.root_is_pure = False

    cmdclass = {"bdist_wheel": PlatformWheel}
except ImportError:
    cmdclass = {}

here = Path(__file__).resolve().parent
env_root = os.environ.get("CUSTOMDB_ROOT")
search_dirs = [here, here.parent.parent]
if env_root:
    search_dirs.insert(0, Path(env_root))


class BuildPyWithNative(_build_py):
    def run(self):
        super().run()
        build_dir = Path(self.build_lib)
        build_dir.mkdir(parents=True, exist_ok=True)
        for lib_name in ("libcustomdb.so", "libcustomdb.dylib"):
            for d in search_dirs:
                src = d / lib_name
                if src.exists():
                    shutil.copy2(src, build_dir / lib_name)
                    break


cmdclass["build_py"] = BuildPyWithNative

setup(
    name="customdb-engine",
    version="1.0.0",
    py_modules=["customdb"],
    cmdclass=cmdclass,
)
