"""An imported Arrow C stream is released once, without the GIL (#752, #1132).

Releasing a reader can wait for threads that need the interpreter, and arrow's
own ``Drop`` calls ``release`` with whatever the caller holds.
"""

from __future__ import annotations

import ctypes as ct
import shutil
import subprocess
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest

pa = pytest.importorskip("pyarrow")

# A ctypes callback takes the GIL before its body runs, so only native code can
# tell whether the caller held it.
PROBE = """
use std::ffi::c_void;
#[repr(C)]
pub struct Probe { gil_check: extern "C" fn() -> i32, held: i32, calls: i32 }
#[unsafe(no_mangle)]
pub unsafe extern "C" fn release(stream: *mut [*mut c_void; 5]) {
    let (stream, probe) = unsafe { (&mut *stream, &mut *((*stream)[4] as *mut Probe)) };
    probe.held = (probe.gil_check)();
    probe.calls += 1;
    stream[3] = std::ptr::null_mut();
}
"""


class Probe(ct.Structure):
    _fields_ = [("gil_check", ct.c_void_p), ("held", ct.c_int), ("calls", ct.c_int)]


class CStream(ct.Structure):
    _fields_ = [
        (name, ct.c_void_p)
        for name in ("get_schema", "get_next", "get_last_error", "release", "private_data")
    ]


CALLBACK = ct.CFUNCTYPE(ct.c_int, ct.c_void_p, ct.c_void_p)
new_capsule = ct.pythonapi.PyCapsule_New
new_capsule.argtypes = [ct.c_void_p, ct.c_char_p, ct.c_void_p]
new_capsule.restype = ct.py_object


def address(function: Any) -> int | None:
    return ct.cast(function, ct.c_void_p).value


@pytest.fixture(scope="module")
def native_release(tmp_path_factory: pytest.TempPathFactory) -> ct.CDLL:
    rustc = shutil.which("rustc")
    if rustc is None:
        pytest.skip("rustc builds the release callback")
    folder: Path = tmp_path_factory.mktemp("release_probe")
    (folder / "probe.rs").write_text(PROBE, encoding="utf-8")
    library = folder / "probe.library"
    subprocess.run(
        [rustc, "--edition=2024", "--crate-type=cdylib", "probe.rs", "-o", str(library)],
        cwd=folder,
        check=True,
    )
    return ct.CDLL(str(library))


@pytest.mark.parametrize(
    ("case", "error"),
    [
        ("success", None),
        ("no get_schema", (TypeError, "missing its get_schema")),
        ("no get_next", (TypeError, "missing its get_next")),
        ("schema error", (RuntimeError, "schema failed")),
        ("not a struct", (TypeError, "record-batch schema")),
        ("batch error", (RuntimeError, "batch failed")),
    ],
)
def test_release_runs_once_without_the_gil(
    native_release: ct.CDLL, case: str, error: tuple[type[Exception], str] | None
) -> None:
    @CALLBACK
    def get_schema(_stream, out):
        if case == "schema error":
            return 5
        field = pa.field("x", pa.int64())
        (field if case == "not a struct" else pa.schema([field]))._export_to_c(out)
        return 0

    @CALLBACK
    def get_next(_stream, _out):
        # The output stays released, which signals the end of the stream.
        return 5 if case == "batch error" else 0

    probe = Probe(address(ct.pythonapi.PyGILState_Check), -1, 0)
    stream = CStream(
        None if case == "no get_schema" else address(get_schema),
        None if case == "no get_next" else address(get_next),
        None,
        address(native_release.release),
        ct.addressof(probe),
    )

    class Producer:
        def __arrow_c_stream__(self, requested_schema=None):
            return new_capsule(ct.addressof(stream), b"arrow_array_stream", None)

    if error is None:
        assert dp.profile(Producer()).rows == 0
    else:
        with pytest.raises(error[0], match=error[1]):
            dp.profile(Producer())
    assert (probe.calls, probe.held) == (1, 0)
    assert stream.release is None  # ownership moved out of the capsule
