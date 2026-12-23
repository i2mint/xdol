"""Failures that are not misses, arrays of other shapes, odd files and folder names."""

import pytest

from xdol.memoize import _is_miss
from xdol.pystores import PyFilesReader
from xdol.updating import _differ
from xdol.util import resolve_module_filepath, resolve_to_folder
from xdol.x_codecs import PairedStore


class Archived(KeyError):
    """A failure shaped like a missing key, as ``s3dol.ObjectArchived``."""


class _Archive(dict):
    archived = False

    def __getitem__(self, k):
        if self.archived and k in self:
            raise Archived(k)
        return super().__getitem__(k)


def test_a_paired_store_lets_a_failure_through():
    entries = _Archive()
    store = PairedStore(entries)
    store["k"] = ({"a": 1}, b"asset")
    entries.archived = True
    with pytest.raises(Archived) as excinfo:
        store["k"]
    assert not _is_miss(store, "k", excinfo.value)
    with pytest.raises(KeyError) as excinfo:
        store["absent"]
    assert type(excinfo.value) is KeyError


def test_arrays_of_other_shapes_differ():
    np = pytest.importorskip("numpy")
    zeros = np.zeros
    assert _differ(zeros((2, 3)), zeros(3)) and _differ(zeros((2, 3)), [0, 0, 0])
    assert _differ(np.array([]), 5) and _differ(zeros(3), 0)
    assert not _differ(zeros((2, 3)), zeros((2, 3)))
    assert not _differ(zeros(2), [0, 0]) and not _differ(np.array([]), np.array([]))
    assert not _differ(np.float64(1), 1.0) and _differ(zeros(2), np.array([0, 1]))


def test_dataframes_are_compared_by_element():
    pd = pytest.importorskip("pandas")
    df = pd.DataFrame({"a": [1, 2], "b": [3, 4]})
    assert not _differ(df, df.copy())
    assert _differ(df, df.assign(b=0)) and _differ(df, df[["a"]])
    assert _differ(df, df.rename(columns={"a": "c"}))


def test_a_file_that_is_not_utf8_reads_as_empty(tmp_path):
    (tmp_path / "good.py").write_text("x = 1", encoding="utf-8")
    (tmp_path / "latin.py").write_bytes(b"# caf\xe9")
    assert dict(PyFilesReader(str(tmp_path))) == {"good.py": "x = 1", "latin.py": ""}


def test_a_folder_whose_name_ends_in_c_is_kept(tmp_path):
    folder = tmp_path / "tec"
    folder.mkdir()
    init = folder / "__init__.py"
    init.write_text("")
    assert resolve_module_filepath(str(folder)) == str(init)
    assert resolve_to_folder(str(init) + "c") == str(folder)


def test_a_missing_value_differs_from_a_value():
    pd = pytest.importorskip("pandas")
    old = pd.DataFrame({"a": pd.array([1, None], dtype="Int64"), "b": [1, 2]})
    new = old.assign(a=pd.array([1, 7], dtype="Int64"))
    assert _differ(old, new) and _differ(old["a"], new["a"])
    assert not _differ(new, new.copy()) and not _differ(new["a"], new["a"].copy())


def test_equal_arrays_of_a_subclass_and_ranges_are_equal():
    np = pytest.importorskip("numpy")

    class Sub(np.ndarray):
        def any(self, *args, **kwargs):  # gives its own type, as lazy arrays do
            return np.asarray(super().any(*args, **kwargs)).view(Sub)

    zeros = np.zeros((2, 3)).view(Sub)
    assert not _differ(zeros, zeros.copy()) and _differ(zeros, zeros + 1)
    assert not _differ(np.arange(3), range(3))
    assert not _differ(b"abc", memoryview(b"abc"))
