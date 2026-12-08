"""Zero-dependency Python ctypes SDK for Custom DB."""

from __future__ import annotations

import ctypes
import os
import sys
from pathlib import Path
from typing import Iterable, List, Optional, Sequence, Union


class CustomDBError(RuntimeError):
    """Raised when a Custom DB engine operation fails."""


class _CdbResult(ctypes.Structure):
    _fields_ = [
        ("row_ids", ctypes.POINTER(ctypes.c_uint32)),
        ("count", ctypes.c_size_t),
        ("exec_ns", ctypes.c_uint64),
    ]


def _find_library() -> str:
    env_path = os.environ.get("CUSTOMDB_LIB")
    if env_path and os.path.exists(env_path):
        return env_path

    ext = "dylib" if sys.platform == "darwin" else "so"
    lib_name = f"libcustomdb.{ext}"
    pkg_dir = Path(__file__).resolve().parent
    repo_root = pkg_dir.parent.parent
    candidates = [
        pkg_dir / lib_name,
        repo_root / lib_name,
        Path.cwd() / lib_name,
    ]
    for cand in candidates:
        if cand.exists():
            return str(cand)
    raise FileNotFoundError(
        f"Could not locate {lib_name}. Run `make shared` or set CUSTOMDB_LIB."
    )


def _load_lib() -> ctypes.CDLL:
    lib = ctypes.CDLL(_find_library())

    lib.cdb_open.argtypes = [ctypes.c_char_p]
    lib.cdb_open.restype = ctypes.c_void_p

    lib.cdb_close.argtypes = [ctypes.c_void_p]
    lib.cdb_close.restype = None

    lib.cdb_reset.argtypes = [ctypes.c_void_p, ctypes.c_int]
    lib.cdb_reset.restype = ctypes.c_int

    lib.cdb_exec.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    lib.cdb_exec.restype = _CdbResult

    lib.cdb_insert_tags_meta.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_uint32,
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_uint64),
        ctypes.c_size_t,
    ]
    lib.cdb_insert_tags_meta.restype = ctypes.c_int

    lib.cdb_append_tag_meta.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_uint32,
        ctypes.c_int64,
        ctypes.c_uint64,
    ]
    lib.cdb_append_tag_meta.restype = ctypes.c_int

    lib.cdb_remove_tag.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_uint32,
        ctypes.c_int64,
    ]
    lib.cdb_remove_tag.restype = ctypes.c_int

    lib.cdb_intersect_tags.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.POINTER(ctypes.c_int64),
        ctypes.c_size_t,
    ]
    lib.cdb_intersect_tags.restype = _CdbResult

    lib.cdb_insert_str_tags_meta.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_uint32,
        ctypes.POINTER(ctypes.c_char_p),
        ctypes.POINTER(ctypes.c_uint64),
        ctypes.c_size_t,
    ]
    lib.cdb_insert_str_tags_meta.restype = ctypes.c_int

    lib.cdb_append_str_tag_meta.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_uint32,
        ctypes.c_char_p,
        ctypes.c_uint64,
    ]
    lib.cdb_append_str_tag_meta.restype = ctypes.c_int

    lib.cdb_remove_str_tag.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_uint32,
        ctypes.c_char_p,
    ]
    lib.cdb_remove_str_tag.restype = ctypes.c_int

    lib.cdb_intersect_str_tags.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.POINTER(ctypes.c_char_p),
        ctypes.c_size_t,
    ]
    lib.cdb_intersect_str_tags.restype = _CdbResult

    lib.cdb_free_result.argtypes = [ctypes.POINTER(_CdbResult)]
    lib.cdb_free_result.restype = None

    lib.cdb_heap_bytes_used.argtypes = [ctypes.c_void_p]
    lib.cdb_heap_bytes_used.restype = ctypes.c_size_t

    lib.cdb_pool_unique_count.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
    ]
    lib.cdb_pool_unique_count.restype = ctypes.c_size_t

    lib.cdb_last_error.argtypes = [ctypes.c_void_p]
    lib.cdb_last_error.restype = ctypes.c_char_p

    return lib


class CustomDB:
    """Context-managed Python interface to a Custom DB instance."""

    def __init__(self, data_dir: Optional[str] = None) -> None:
        self._lib = _load_lib()
        dir_b = data_dir.encode("utf-8") if data_dir else None
        self._handle = self._lib.cdb_open(dir_b)
        if not self._handle:
            raise CustomDBError("Failed to open Custom DB instance")

    def __enter__(self) -> "CustomDB":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def close(self) -> None:
        if getattr(self, "_handle", None):
            self._lib.cdb_close(self._handle)
            self._handle = None

    def __del__(self) -> None:
        self.close()

    def _check_handle(self) -> None:
        if not self._handle:
            raise CustomDBError("CustomDB handle is closed")

    def _raise_if_error(self) -> None:
        err = self._lib.cdb_last_error(self._handle)
        if err:
            raise CustomDBError(err.decode("utf-8", errors="replace"))

    def exec(self, sql: str) -> List[int]:
        self._check_handle()
        res = self._lib.cdb_exec(self._handle, sql.encode("utf-8"))
        try:
            self._raise_if_error()
            return [res.row_ids[i] for i in range(res.count)]
        finally:
            self._lib.cdb_free_result(ctypes.byref(res))

    def insert_tags(
        self,
        table: str,
        col: str,
        row_id: int,
        tags: Sequence[Union[int, str]],
        metas: Optional[Sequence[int]] = None,
    ) -> None:
        self._check_handle()
        n = len(tags)
        meta_arr = None
        if metas is not None:
            if len(metas) != n:
                raise ValueError("metas length must match tags length")
            meta_arr = (ctypes.c_uint64 * n)(*metas)

        if n > 0 and isinstance(tags[0], str):
            enc = [str(t).encode("utf-8") for t in tags]
            tag_arr = (ctypes.c_char_p * n)(*enc)
            rc = self._lib.cdb_insert_str_tags_meta(
                self._handle,
                table.encode("utf-8"),
                col.encode("utf-8"),
                row_id,
                tag_arr,
                meta_arr,
                n,
            )
        else:
            tag_arr = (ctypes.c_int64 * n)(*(int(t) for t in tags))
            rc = self._lib.cdb_insert_tags_meta(
                self._handle,
                table.encode("utf-8"),
                col.encode("utf-8"),
                row_id,
                tag_arr,
                meta_arr,
                n,
            )
        if rc != 0:
            self._raise_if_error()

    def append_tag(
        self,
        table: str,
        col: str,
        row_id: int,
        tag: Union[int, str],
        meta: int = 0,
    ) -> None:
        self._check_handle()
        if isinstance(tag, str):
            rc = self._lib.cdb_append_str_tag_meta(
                self._handle,
                table.encode("utf-8"),
                col.encode("utf-8"),
                row_id,
                tag.encode("utf-8"),
                meta,
            )
        else:
            rc = self._lib.cdb_append_tag_meta(
                self._handle,
                table.encode("utf-8"),
                col.encode("utf-8"),
                row_id,
                int(tag),
                meta,
            )
        if rc != 0:
            self._raise_if_error()

    def remove_tag(
        self, table: str, col: str, row_id: int, tag: Union[int, str]
    ) -> None:
        self._check_handle()
        if isinstance(tag, str):
            rc = self._lib.cdb_remove_str_tag(
                self._handle,
                table.encode("utf-8"),
                col.encode("utf-8"),
                row_id,
                tag.encode("utf-8"),
            )
        else:
            rc = self._lib.cdb_remove_tag(
                self._handle,
                table.encode("utf-8"),
                col.encode("utf-8"),
                row_id,
                int(tag),
            )
        if rc != 0:
            self._raise_if_error()

    def intersect_tags(
        self, table: str, col: str, tags: Iterable[Union[int, str]]
    ) -> List[int]:
        self._check_handle()
        tag_list = list(tags)
        n = len(tag_list)
        if n == 0:
            return []
        if isinstance(tag_list[0], str):
            enc = [str(t).encode("utf-8") for t in tag_list]
            arr = (ctypes.c_char_p * n)(*enc)
            res = self._lib.cdb_intersect_str_tags(
                self._handle, table.encode("utf-8"), col.encode("utf-8"), arr, n
            )
        else:
            arr = (ctypes.c_int64 * n)(*(int(t) for t in tag_list))
            res = self._lib.cdb_intersect_tags(
                self._handle, table.encode("utf-8"), col.encode("utf-8"), arr, n
            )
        try:
            self._raise_if_error()
            return [res.row_ids[i] for i in range(res.count)]
        finally:
            self._lib.cdb_free_result(ctypes.byref(res))

    def heap_bytes_used(self) -> int:
        self._check_handle()
        return int(self._lib.cdb_heap_bytes_used(self._handle))

    def pool_unique_count(
        self, table: Optional[str] = None, col: Optional[str] = None
    ) -> int:
        self._check_handle()
        return int(
            self._lib.cdb_pool_unique_count(
                self._handle,
                table.encode("utf-8") if table else None,
                col.encode("utf-8") if col else None,
            )
        )
