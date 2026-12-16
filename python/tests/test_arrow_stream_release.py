"""Guards for Arrow C Stream release ownership and GIL-detached Drop (#752, #1132)."""

import ctypes as ct
import shutil
import subprocess
import sys
import threading
from pathlib import Path

import dataprof
import pytest

pa = pytest.importorskip("pyarrow")


class _CStream(ct.Structure):
    _fields_ = [
        (name, ct.c_void_p)
        for name in ("get_schema", "get_next", "get_last_error", "release", "private_data")
    ]


_FETCH = ct.CFUNCTYPE(ct.c_int, ct.c_void_p, ct.c_void_p)
_RELEASE = ct.CFUNCTYPE(None, ct.c_void_p)

_NEW_CAPSULE = ct.pythonapi.PyCapsule_New
_NEW_CAPSULE.argtypes = [ct.c_void_p, ct.c_char_p, ct.c_void_p]
_NEW_CAPSULE.restype = ct.py_object


def _capsule_producer(stream: _CStream):
    class Producer:
        def __arrow_c_stream__(self, requested_schema=None):
            return _NEW_CAPSULE(ct.addressof(stream), b"arrow_array_stream", None)

    return Producer()


@pytest.mark.parametrize("missing", ["get_schema", "get_next"])
def test_missing_callback_releases_once(missing):
    """Errors inside ImportedStream::new before schema import still release the stream once."""
    released = []

    @_FETCH
    def get_schema(_stream, out):
        pa.schema([("x", pa.int64())])._export_to_c(out)
        return 0

    @_FETCH
    def get_next(_stream, _out):
        return 0

    @_RELEASE
    def release(stream_ptr):
        released.append(1)
        ct.cast(stream_ptr, ct.POINTER(_CStream)).contents.release = None

    stream = _CStream(
        None if missing == "get_schema" else ct.cast(get_schema, ct.c_void_p).value,
        None if missing == "get_next" else ct.cast(get_next, ct.c_void_p).value,
        None,
        ct.cast(release, ct.c_void_p).value,
        None,
    )

    with pytest.raises(TypeError, match=missing):
        dataprof.profile(_capsule_producer(stream))

    assert released == [1]
    assert stream.release is None


# A native `release` callback is required to test GIL detachment: a Python
# `ctypes.CFUNCTYPE` callback always calls `PyGILState_Ensure()` before running
# Python code, and any Python wait releases the GIL on its own, which would
# mask a missing `py.detach` in `Drop`.
_NATIVE_RELEASE_PROBE_RS = r"""
use std::ffi::c_void;
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

#[repr(C)]
pub struct RawStream {
    get_schema: *mut c_void,
    get_next: *mut c_void,
    get_last_error: *mut c_void,
    release: *mut c_void,
    private_data: *mut c_void,
}

struct Inner {
    worker_ready: bool,
    release_started: bool,
    worker_done: bool,
    worker_ran_during_release: bool,
    release_calls: usize,
    cancel: bool,
}

pub struct ProbeState {
    lock: Mutex<Inner>,
    cv: Condvar,
}

#[unsafe(no_mangle)]
pub extern "C" fn probe_new() -> *mut ProbeState {
    Box::into_raw(Box::new(ProbeState {
        lock: Mutex::new(Inner {
            worker_ready: false,
            release_started: false,
            worker_done: false,
            worker_ran_during_release: false,
            release_calls: 0,
            cancel: false,
        }),
        cv: Condvar::new(),
    }))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn probe_free(state: *mut ProbeState) {
    if !state.is_null() {
        drop(unsafe { Box::from_raw(state) });
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn probe_wait_for_release_start(state: *mut ProbeState) -> u8 {
    let state = unsafe { &*state };
    let mut inner = state.lock.lock().unwrap();
    inner.worker_ready = true;
    state.cv.notify_all();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !inner.release_started && !inner.cancel {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            break;
        };
        let (guard, _) = state.cv.wait_timeout(inner, remaining).unwrap();
        inner = guard;
    }
    u8::from(inner.release_started)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn probe_wait_until_worker_ready(state: *mut ProbeState) -> u8 {
    let state = unsafe { &*state };
    let mut inner = state.lock.lock().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !inner.worker_ready {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            break;
        };
        let (guard, _) = state.cv.wait_timeout(inner, remaining).unwrap();
        inner = guard;
    }
    u8::from(inner.worker_ready)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn probe_mark_worker_done(state: *mut ProbeState) {
    let state = unsafe { &*state };
    let mut inner = state.lock.lock().unwrap();
    inner.worker_done = true;
    state.cv.notify_all();
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn probe_cancel(state: *mut ProbeState) {
    let state = unsafe { &*state };
    let mut inner = state.lock.lock().unwrap();
    inner.cancel = true;
    state.cv.notify_all();
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn probe_worker_ran(state: *mut ProbeState) -> u8 {
    let state = unsafe { &*state };
    let inner = state.lock.lock().unwrap();
    u8::from(inner.worker_ran_during_release)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn probe_release_calls(state: *mut ProbeState) -> usize {
    let state = unsafe { &*state };
    let inner = state.lock.lock().unwrap();
    inner.release_calls
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn probe_release_stream(stream: *mut RawStream) {
    let stream = unsafe { &mut *stream };
    stream.release = std::ptr::null_mut();
    let state = unsafe { &*(stream.private_data as *mut ProbeState) };
    let mut inner = state.lock.lock().unwrap();
    inner.release_calls += 1;
    inner.release_started = true;
    state.cv.notify_all();
    let deadline = Instant::now() + Duration::from_millis(500);
    while !inner.worker_done {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            break;
        };
        let (guard, _) = state.cv.wait_timeout(inner, remaining).unwrap();
        inner = guard;
    }
    inner.worker_ran_during_release = inner.worker_done;
}
"""


@pytest.fixture(scope="module")
def release_probe_lib(tmp_path_factory):
    rustc = shutil.which("rustc")
    if rustc is None:
        pytest.skip("rustc not available to build native release probe")
    build_dir: Path = tmp_path_factory.mktemp("release_probe")
    src = build_dir / "probe.rs"
    src.write_text(_NATIVE_RELEASE_PROBE_RS, encoding="utf-8")
    ext = ".dll" if sys.platform == "win32" else ".dylib" if sys.platform == "darwin" else ".so"
    out = build_dir / f"release_probe{ext}"
    subprocess.run(
        [rustc, "--edition=2024", "--crate-type=cdylib", str(src), "-o", str(out)],
        check=True,
        capture_output=True,
        text=True,
    )
    lib = ct.CDLL(str(out))
    lib.probe_new.argtypes = []
    lib.probe_new.restype = ct.c_void_p
    lib.probe_free.argtypes = [ct.c_void_p]
    lib.probe_free.restype = None
    lib.probe_wait_for_release_start.argtypes = [ct.c_void_p]
    lib.probe_wait_for_release_start.restype = ct.c_uint8
    lib.probe_wait_until_worker_ready.argtypes = [ct.c_void_p]
    lib.probe_wait_until_worker_ready.restype = ct.c_uint8
    lib.probe_mark_worker_done.argtypes = [ct.c_void_p]
    lib.probe_mark_worker_done.restype = None
    lib.probe_cancel.argtypes = [ct.c_void_p]
    lib.probe_cancel.restype = None
    lib.probe_worker_ran.argtypes = [ct.c_void_p]
    lib.probe_worker_ran.restype = ct.c_uint8
    lib.probe_release_calls.argtypes = [ct.c_void_p]
    lib.probe_release_calls.restype = ct.c_size_t
    return lib


@pytest.mark.parametrize(
    "case",
    ["success", "missing_get_next", "schema_error", "wrong_format"],
)
def test_release_runs_detached_from_gil(release_probe_lib, case):
    """`release` waits for a Python thread that needs the GIL, with a bounded timeout."""
    lib = release_probe_lib
    state = lib.probe_new()
    assert state

    def worker():
        if lib.probe_wait_for_release_start(state):
            # Reaching this Python line requires acquiring the GIL after
            # `probe_wait_for_release_start` returns.
            lib.probe_mark_worker_done(state)

    thread = threading.Thread(target=worker)
    thread.start()
    try:
        assert lib.probe_wait_until_worker_ready(state) == 1

        @_FETCH
        def get_schema(_stream, out):
            if case == "schema_error":
                return 5
            if case == "wrong_format":
                pa.field("x", pa.int64())._export_to_c(out)
                return 0
            pa.schema([("x", pa.int64())])._export_to_c(out)
            return 0

        @_FETCH
        def get_next(_stream, _out):
            return 0

        release_addr = ct.cast(lib.probe_release_stream, ct.c_void_p).value
        stream = _CStream(
            ct.cast(get_schema, ct.c_void_p).value,
            None if case == "missing_get_next" else ct.cast(get_next, ct.c_void_p).value,
            None,
            release_addr,
            state,
        )

        if case == "success":
            report = dataprof.profile(_capsule_producer(stream))
            assert report.rows == 0
        elif case == "missing_get_next":
            with pytest.raises(TypeError, match="get_next"):
                dataprof.profile(_capsule_producer(stream))
        elif case == "schema_error":
            with pytest.raises(RuntimeError, match="Arrow stream schema failed"):
                dataprof.profile(_capsule_producer(stream))
        else:
            with pytest.raises(TypeError, match="record-batch schema"):
                dataprof.profile(_capsule_producer(stream))

        assert lib.probe_release_calls(state) == 1
        assert stream.release is None
        assert lib.probe_worker_ran(state) == 1, (
            f"Python thread could not acquire the GIL during stream release ({case})"
        )
    finally:
        lib.probe_cancel(state)
        thread.join(timeout=5)
        lib.probe_free(state)
