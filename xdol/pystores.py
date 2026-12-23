"""Stores for python objects"""

import site
import os
from functools import wraps
from dol import wrap_kvs, filt_iter, KvReader, cached_keys, Pipe, Files, wrapped_self
from dol.filesys import mk_relative_path_store, DirCollection, FileBytesReader
from xdol.util import resolve_to_folder


@filt_iter(filt=lambda k: k.endswith(".py") and "__pycache__" not in k)
@mk_relative_path_store(prefix_attr="rootdir")
class PyFilesBytes(FileBytesReader):
    """Mapping interface to .py files' bytes"""


def bytes_decoder(contents: bytes) -> str:
    """The text of ``contents``, or an empty string if it is not UTF-8."""
    try:
        return contents.decode()
    except UnicodeDecodeError:
        return ""


py_files_wrap = Pipe(
    wrap_kvs(value_decoder=bytes_decoder),
    filt_iter(filt=lambda k: k.endswith(".py") and "__pycache__" not in k),
    mk_relative_path_store(prefix_attr="rootdir"),
)


# TODO: Extend PyFilesReader to take more kinds of src arguments.
#   for example: single .py filepaths or iterables thereof (use cached_keys for that)
# @wrap_kvs(value_decoder=bytes_decoder)
# @filt_iter(filt=lambda k: k.endswith('.py') and '__pycache__' not in k)
# @mk_relative_path_store(prefix_attr='rootdir')
@py_files_wrap
class PyFilesReader(FileBytesReader, KvReader):
    """Mapping interface to .py files of a folder.
    Keys are relative .py paths.
    Values are the string contents of the .py file.

    Important Note: If the byte contents of the .py file can't be decoded (with a simple bytes.decode()),
    an empty string will be returned as it's value (i.e. contents).

    >>> import asyncio
    >>> s = PyFilesReader(asyncio)
    >>> assert len(s) > 10  # to test length (currently asyncio has 29 modules
    >>> 'locks.py' in s
    True

    But you can also specify an __init__.py filepath or the directory containing it.

    >>> import os
    >>> init_filepath = asyncio.__file__
    >>> dirpath_to_asyncio_modules = os.path.dirname(init_filepath)
    >>> ss = PyFilesReader(init_filepath)
    >>> sss = PyFilesReader(dirpath_to_asyncio_modules)
    >>> assert list(s) == list(ss) == list(sss)

    """

    def __init__(self, src, *, max_levels=None):
        """Initialize with source directory (anything resolvable to a folder) and an optional ``max_levels``."""
        super().__init__(rootdir=resolve_to_folder(src), max_levels=max_levels)

    def init_file_contents(self):
        """Returns the string of contents of the __init__.py file if it exists, and None if not"""
        # wrapped_self: inside a wrap_kvs/filt_iter/relative-path-wrapped class, ``self`` is
        # the inner (unwrapped) store whose keys are absolute paths, so ``self.get`` would
        # miss the relativized '__init__.py' key (dol Issue #18).
        return wrapped_self(self).get("__init__.py", None)

    def is_pkg(self):
        """Returns True if, and only if, the root is a pkg folder (i.e. has an __init__.py file)"""
        return "__init__.py" in wrapped_self(self)


# TODO: Make it work
# @py_files_wrap
# class PyFilesText(Files):
#     def __init__(self, src, *, max_levels=None):
#         super().__init__(rootdir=resolve_to_folder(src), max_levels=max_levels)


PkgFilesReader = PyFilesReader  # back-compatibility alias

builtins_rootdir = os.path.dirname(os.__file__)
builtins_py_files = cached_keys(PyFilesReader(builtins_rootdir))

sitepackages_rootdir = next(iter(site.getsitepackages()))
sitepackages_py_files = cached_keys(PyFilesReader(sitepackages_rootdir))


@filt_iter(filt=lambda k: not k.endswith("__pycache__"))
@wrap_kvs(key_decoder=lambda x: x[:-1], key_encoder=lambda x: x + os.path.sep)
@mk_relative_path_store(prefix_attr="rootdir")
class PkgReader(DirCollection, KvReader):
    """Mapping from the sub-package directories of a package to :class:`PyFilesReader` of their contents."""

    @wraps(DirCollection.__init__)
    def __init__(self, rootdir, *args, **kwargs):
        """Resolve ``rootdir`` (a path, module or package) to a folder and initialize the reader."""
        super().__init__(rootdir=resolve_to_folder(rootdir), *args, **kwargs)

    def __getitem__(self, k):
        """The :class:`PyFilesReader` for the sub-directory ``k``."""
        k = os.path.join(self.rootdir, k)
        return PyFilesReader(k)


def _is_setup_cfg(filepath: str) -> bool:
    """Check if filepath is a setup.cfg file.

    >>> _is_setup_cfg('project/setup.cfg')
    True
    >>> _is_setup_cfg('project/pyproject.toml')
    False
    """
    return os.path.basename(filepath) == "setup.cfg"


def _is_pyproject_toml(filepath: str) -> bool:
    """Check if filepath is a pyproject.toml file.

    >>> _is_pyproject_toml('project/pyproject.toml')
    True
    >>> _is_pyproject_toml('project/setup.cfg')
    False
    """
    return os.path.basename(filepath) == "pyproject.toml"


@filt_iter(filt=_is_setup_cfg)
@mk_relative_path_store(prefix_attr="rootdir")
class SetupCfgReader(FileBytesReader, KvReader):
    """Mapping interface to setup.cfg files in a directory tree.
    Keys are relative paths to setup.cfg files.
    Values are the string contents of the setup.cfg files.

    >>> import tempfile, os
    >>> with tempfile.TemporaryDirectory() as tmpdir:
    ...     # Create some setup.cfg files
    ...     proj1_dir = os.path.join(tmpdir, 'proj1')
    ...     os.makedirs(proj1_dir)
    ...     cfg_path = os.path.join(proj1_dir, 'setup.cfg')
    ...     with open(cfg_path, 'w') as f:
    ...         _ = f.write('[options]\\ninstall_requires = requests')
    ...
    ...     reader = SetupCfgReader(tmpdir)
    ...     assert len(reader) == 1
    ...     key = os.path.join('proj1', 'setup.cfg')  # os-specific separator
    ...     assert key in reader
    ...     assert 'requests' in reader[key]
    """

    def __init__(self, src, *, max_levels=None):
        """Initialize with source directory.

        Args:
            src: Directory path, module, or any source resolvable to a folder
            max_levels: Maximum directory depth to search
        """
        super().__init__(rootdir=resolve_to_folder(src), max_levels=max_levels)

    def __getitem__(self, key):
        """Get setup.cfg content as string, handling decode errors gracefully."""
        try:
            return super().__getitem__(key).decode("utf-8")
        except UnicodeDecodeError:
            return ""  # Return empty string for undecodable files

    def dependencies_from_all(self):
        """Generate all dependencies from all setup.cfg files.

        Yields:
            Individual dependency strings from all setup.cfg files
        """

        def _extract_from_file(cfg_content: str):
            # Import here to avoid circular imports if needed
            from config2py import ConfigReader

            try:
                config = ConfigReader(cfg_content)
                install_requires = config.get("options", {}).get("install_requires", "")
                if isinstance(install_requires, str) and install_requires:
                    for line in install_requires.strip().splitlines():
                        line = line.strip()
                        if line and not line.startswith("#"):
                            yield line
            except Exception:
                # Skip malformed config files
                pass

        # wrapped_self: iterate the OUTER (filtered + relativized) store; ``self.values()``
        # here would hit the inner store and bypass the _is_setup_cfg filter (dol Issue #18).
        for cfg_content in wrapped_self(self).values():
            yield from _extract_from_file(cfg_content)


@filt_iter(filt=_is_pyproject_toml)
@mk_relative_path_store(prefix_attr="rootdir")
class PyprojectReader(FileBytesReader, KvReader):
    """Mapping interface to pyproject.toml files in a directory tree.
    Keys are relative paths to pyproject.toml files.
    Values are the string contents of the pyproject.toml files.

    >>> import tempfile, os
    >>> with tempfile.TemporaryDirectory() as tmpdir:
    ...     # Create a pyproject.toml file
    ...     proj1_dir = os.path.join(tmpdir, 'proj1')
    ...     os.makedirs(proj1_dir)
    ...     toml_path = os.path.join(proj1_dir, 'pyproject.toml')
    ...     with open(toml_path, 'w') as f:
    ...         _ = f.write('[project]\\ndependencies = ["requests>=2.0"]')
    ...
    ...     reader = PyprojectReader(tmpdir)
    ...     assert len(reader) == 1
    ...     key = os.path.join('proj1', 'pyproject.toml')  # os-specific separator
    ...     assert key in reader
    ...     assert 'requests' in reader[key]
    """

    def __init__(self, src, *, max_levels=None):
        """Initialize with source directory.

        Args:
            src: Directory path, module, or any source resolvable to a folder
            max_levels: Maximum directory depth to search
        """
        super().__init__(rootdir=resolve_to_folder(src), max_levels=max_levels)

    def __getitem__(self, key):
        """Get pyproject.toml content as string, handling decode errors gracefully."""
        try:
            return super().__getitem__(key).decode("utf-8")
        except UnicodeDecodeError:
            return ""  # Return empty string for undecodable files

    def dependencies_from_all(self):
        """Generate all dependencies from all pyproject.toml files.

        Yields:
            Individual dependency strings from all pyproject.toml files
        """

        def _extract_from_file(toml_content: str):
            try:
                import tomli
            except ImportError:
                try:
                    import tomllib as tomli  # Python 3.11+
                except ImportError:
                    # Skip if no TOML parser available
                    return

            try:
                data = tomli.loads(toml_content)
                # Handle [project] table dependencies
                dependencies = data.get("project", {}).get("dependencies", [])
                if dependencies:
                    for dep in dependencies:
                        if isinstance(dep, str) and dep.strip():
                            yield dep.strip()

                # Handle [build-system] requires
                build_requires = data.get("build-system", {}).get("requires", [])
                if build_requires:
                    for dep in build_requires:
                        if isinstance(dep, str) and dep.strip():
                            yield dep.strip()
            except Exception:
                # Skip malformed TOML files
                pass

        # wrapped_self: iterate the OUTER (filtered + relativized) store; ``self.values()``
        # here would hit the inner store and bypass the _is_pyproject_toml filter (Issue #18).
        for toml_content in wrapped_self(self).values():
            yield from _extract_from_file(toml_content)
