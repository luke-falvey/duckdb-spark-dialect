"""The fdlibm ports (src/include/spark_fdlibm_*.hpp) are bit for bit Java 17's java.lang.Math (StrictMath) results.

Compiled with the extension's flags (-O3 -march=x86-64-v3, where GCC would contract a * b + c into an FMA unless the
headers turn that off), checked against test/fdlibm/fdlibm_reference.txt (GenFdlibmReference.java on Java 17).
"""
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
HERE = ROOT / "test" / "fdlibm"


@pytest.mark.parametrize("flags", [["-O3", "-march=x86-64-v3"], ["-O2"]])
def test_fdlibm_matches_java17(tmp_path, flags):
    compiler = shutil.which("g++") or shutil.which("c++")
    if compiler is None:
        pytest.skip("no C++ compiler")
    binary = tmp_path / "fdlibm_check"
    subprocess.run([compiler, "-std=c++17", *flags, "-I", str(ROOT / "src" / "include"), str(HERE / "fdlibm_check.cpp"),
                    "-o", str(binary)], check=True)
    with open(HERE / "fdlibm_reference.txt", "rb") as reference:
        run = subprocess.run([str(binary)], stdin=reference, capture_output=True, text=True)
    assert run.returncode == 0, run.stdout + run.stderr


@pytest.mark.parametrize("flags", [["-O3", "-march=x86-64-v3"], ["-O2"]])
def test_double_to_string_matches_java17(tmp_path, flags):
    """jdk_floating_decimal.hpp is Java 17's Double.toString / Float.toString (FloatingDecimal, JDK-4511638 included)."""
    compiler = shutil.which("g++") or shutil.which("c++")
    if compiler is None:
        pytest.skip("no C++ compiler")
    binary = tmp_path / "dtoa_check"
    subprocess.run([compiler, "-std=c++17", *flags, "-I", str(ROOT / "src" / "include"), str(HERE / "dtoa_check.cpp"),
                    "-o", str(binary)], check=True)
    with open(HERE / "dtoa_reference.txt", "rb") as reference:
        run = subprocess.run([str(binary)], stdin=reference, capture_output=True, text=True)
    assert run.returncode == 0, run.stdout + run.stderr
