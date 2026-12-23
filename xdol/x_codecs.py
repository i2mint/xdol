"""Extra codecs: object <-> bytes pairs, and stores that apply them.

Besides :func:`resolve_values_to_bytes`, this module holds the value-encoding half of the
persistent memoizer (:mod:`xdol.memoize`):

- :class:`Codec` -- an ``encode``/``decode`` pair, with ready-made :data:`JSON_CODEC`
  (human-readable, diff-friendly), :data:`TEXT_CODEC` and :data:`BYTES_CODEC`
  (pass-through, for images/audio), looked up by name through :func:`get_codec`;
- :func:`with_codec` -- apply a codec to the values of a bytes store;
- :func:`paired_store` -- for a result that mixes metadata and a binary asset, a store
  whose value is ``(metadata, asset_bytes)``, persisted as ``<key>.json`` + ``<key>.bin``.

>>> store = with_codec({}, "json")
>>> store["k"] = {"b": 1, "a": [1, 2]}
>>> store["k"]
{'a': [1, 2], 'b': 1}
>>> raw = {}
>>> pairs = paired_store(raw)
>>> pairs["img1"] = ({"prompt": "a cat"}, b"PNGDATA")
>>> sorted(raw)
['img1.bin', 'img1.json']
>>> pairs["img1"]
({'prompt': 'a cat'}, b'PNGDATA')
"""

from collections.abc import Callable, Iterable, Iterator, MutableMapping
import hashlib
import re
import json
from typing import Any, NamedTuple
from dol import wrap_kvs


# TODO: Make it into a plugin (enable encoding registration)
#   See: [dol: Standard lib support for postget and preset](https://github.com/i2mint/dol/discussions/46#discussioncomment-13131631)
def _resolve_values_to_bytes(v, *, encoding="utf-8"):
    """
    >>> wrapped_dict = resolve_values_to_bytes(dict)
    >>> d = wrapped_dict()
    >>> d['a'] = 'hello'
    >>> d['b'] = 123
    >>> d['c'] = [1, 2, 3]
    >>> d['d'] = {'a': 1, 'b': 2}
    >>> d['e'] = None
    >>> d
    {'a': b'hello', 'b': b'123', 'c': b'[1, 2, 3]', 'd': b'{"a": 1, "b": 2}', 'e': b'null'}
    """
    if isinstance(v, bytes):
        return v
    if isinstance(v, str):
        return v.encode(encoding)
    elif isinstance(v, (list, tuple, dict, int, float, bool)) or v is None:
        return json.dumps(v).encode(encoding)
    elif isinstance(v, Iterable):
        return json.dumps(list(v)).encode(encoding)
    else:
        return v


resolve_values_to_bytes = wrap_kvs(value_encoder=_resolve_values_to_bytes)
resolve_values_to_bytes.__doc__ = (
    """
    Store wrapper that encodes values (bytes, str, iterables) to bytes.
    It uses json.dumps for lists, tuples, dicts, ints, floats, and bools.
    For other types, it uses the default encoding.

"""
    + _resolve_values_to_bytes.__doc__
)


# ---------------------------------------------------------------------------
# Codecs: object <-> bytes
# ---------------------------------------------------------------------------


class CodecDecodeError(ValueError):
    """A stored value could not be decoded (corrupt or truncated entry, wrong codec).

    Raised by :func:`with_codec` and :class:`PairedStore` in place of whatever the
    decoder raised (chained as ``__cause__``), so callers can tell "this entry is
    undecodable" apart from store, network or configuration failures.
    """


class Codec(NamedTuple):
    """An object <-> bytes pair, for the values of a store."""

    encode: Callable[[Any], bytes]
    decode: Callable[[bytes], Any]


def json_codec(*, indent: int | None = 2, default: Callable | None = None) -> Codec:
    """A JSON :class:`Codec`: keys sorted, non-ASCII kept, so stored files diff well.

    Strict by default: a value JSON cannot represent raises ``TypeError`` rather than
    being silently stringified. Pass ``default=`` (as in :func:`json.dumps`) to opt in.

    >>> c = json_codec(indent=None)
    >>> c.decode(c.encode({"b": "é", "a": 1}))
    {'a': 1, 'b': 'é'}
    >>> c.encode({"b": 1, "a": 2})
    b'{"a": 2, "b": 1}'
    """

    def encode(obj):
        kw = dict(indent=indent, ensure_ascii=False, default=default)
        try:
            text = json.dumps(obj, sort_keys=True, **kw)
        except TypeError:  # unsortable (mixed-type) keys, or an unserializable value
            text = json.dumps(obj, **kw)
        return text.encode("utf-8")

    return Codec(encode, lambda data: json.loads(data))


JSON_CODEC = json_codec()
"""Text / JSON results, stored human-readably so a committed cache is reviewable."""

TEXT_CODEC = Codec(lambda s: s.encode("utf-8"), lambda b: b.decode("utf-8"))
"""``str`` results, stored as UTF-8."""


def _as_bytes(obj) -> bytes:
    if not isinstance(obj, (bytes, bytearray, memoryview)):
        raise TypeError(f"Expected bytes-like, got {type(obj).__name__}")
    return bytes(obj)


BYTES_CODEC = Codec(_as_bytes, lambda data: data)
"""Pass-through, for binary assets (image / audio bytes)."""

CODECS: dict[str, Codec] = {
    "json": JSON_CODEC,
    "text": TEXT_CODEC,
    "bytes": BYTES_CODEC,
}
"""Named codecs. Register your own: ``CODECS["pickle"] = Codec(pickle.dumps, pickle.loads)``."""


def get_codec(codec: "Codec | str | tuple[Callable, Callable]") -> Codec:
    """Resolve a :class:`Codec`, a name in :data:`CODECS`, or an ``(encode, decode)`` pair.

    >>> get_codec("json") is JSON_CODEC
    True
    >>> get_codec((str.encode, bytes.decode)).decode(b"x")
    'x'
    """
    if isinstance(codec, str):
        try:
            return CODECS[codec]
        except KeyError:
            raise KeyError(
                f"Unknown codec {codec!r}; known: {sorted(CODECS)}"
            ) from None
    return codec if isinstance(codec, Codec) else Codec(*codec)


def _safe_decode(codec: Codec) -> Callable[[bytes], Any]:
    def decode(data: bytes):
        try:
            return codec.decode(data)
        except Exception as e:
            raise CodecDecodeError(f"{type(e).__name__}: {e}") from e

    return decode


def with_codec(store: MutableMapping, codec="json") -> MutableMapping:
    """Wrap a bytes ``store`` so its values are objects, encoded/decoded by ``codec``.

    A value that fails to decode raises :class:`CodecDecodeError`.
    """
    codec = get_codec(codec)
    return wrap_kvs(
        store, value_encoder=codec.encode, value_decoder=_safe_decode(codec)
    )


# ---------------------------------------------------------------------------
# Composite results: metadata + binary asset
# ---------------------------------------------------------------------------


_ENVELOPE_KEYS = {"asset_sha256", "meta"}
_SHA256_HEX = re.compile(r"[0-9a-f]{64}")


def _is_envelope(obj) -> bool:
    """Is ``obj`` the new-format envelope, rather than 0.1.15 bare metadata?

    Bare metadata that happens to have exactly the envelope keys is told apart by the
    digest: only a 64-hex-digit ``asset_sha256`` counts. (Bare metadata imitating that
    too remains indistinguishable.)
    """
    if not (isinstance(obj, dict) and set(obj) == _ENVELOPE_KEYS):
        return False
    digest = obj["asset_sha256"]
    return isinstance(digest, str) and _SHA256_HEX.fullmatch(digest) is not None


class PairedStore(MutableMapping):
    """Values are ``(metadata, asset_bytes)`` pairs, kept as two entries in a bytes store.

    ``store[k] = (meta, blob)`` writes ``k + asset_suffix`` (``blob`` verbatim) and
    ``k + meta_suffix`` (``{"asset_sha256": ..., "meta": meta}`` through ``meta_codec``).
    The metadata entry is written *last* and is what makes a key exist, so a crash
    mid-write leaves no half-entry that reads back as valid; ``in``/iteration/``len``
    only see keys whose both halves are present. The digest guards against two writers
    of the same key interleaving (A's metadata with B's asset): such a pair raises
    :class:`CodecDecodeError` on read instead of returning the chimera. Entries in the
    older bare-metadata layout are still read (unverified).
    """

    def __init__(
        self,
        store: MutableMapping,
        *,
        meta_codec="json",
        meta_suffix: str = ".json",
        asset_suffix: str = ".bin",
    ):
        """Wrap ``store``, encoding metadata with ``meta_codec`` under ``meta_suffix`` and the asset under ``asset_suffix``."""
        if (
            not meta_suffix
            or not asset_suffix
            or meta_suffix.endswith(asset_suffix)
            or asset_suffix.endswith(meta_suffix)
        ):
            raise ValueError(
                "meta_suffix and asset_suffix must be non-empty and neither may end "
                "with the other (the entries of different keys would overlap)"
            )
        self.store = store
        self.meta_codec = get_codec(meta_codec)
        self.meta_suffix = meta_suffix
        self.asset_suffix = asset_suffix

    def __contains__(self, key) -> bool:
        """Whether both halves (metadata and asset) of ``key`` are in the store."""
        return (
            isinstance(key, str)
            and (key + self.meta_suffix) in self.store
            and (key + self.asset_suffix) in self.store
        )

    def __getitem__(self, key):
        """The ``(meta, asset_bytes)`` pair for ``key``; ``CodecDecodeError`` if the halves do not belong together."""
        # Read the halves directly: a failure of the store must surface as itself, not
        # as the plain KeyError that "absent" would be.
        try:
            raw_meta = self.store[key + self.meta_suffix]
            asset = self.store[key + self.asset_suffix]
        except KeyError as error:
            if type(error) is not KeyError and key in self:
                raise  # a failure shaped like a KeyError (e.g. an archived object)
            raise KeyError(key) from None
        envelope = _safe_decode(self.meta_codec)(raw_meta)
        if not _is_envelope(envelope):
            return envelope, asset  # 0.1.15 layout: bare metadata, nothing to verify
        if envelope["asset_sha256"] != hashlib.sha256(asset).hexdigest():
            raise CodecDecodeError(
                f"metadata and asset of {key!r} do not belong together "
                "(interrupted or concurrent write)"
            )
        return envelope["meta"], asset

    def __setitem__(self, key, value):
        """Store a ``(meta, asset_bytes)`` pair; anything else is a ``TypeError``."""
        try:
            meta, asset = value
            asset = _as_bytes(asset)
        except (TypeError, ValueError):
            raise TypeError(
                "A paired store holds (metadata, asset_bytes) pairs; "
                f"got {type(value).__name__}"
            ) from None
        envelope = {"asset_sha256": hashlib.sha256(asset).hexdigest(), "meta": meta}
        encoded_meta = self.meta_codec.encode(envelope)  # fail before writing anything
        if (meta_key := key + self.meta_suffix) in self.store:
            del self.store[meta_key]  # un-commit first: a failed write below must not
            # leave the old metadata paired with the new asset
        self.store[key + self.asset_suffix] = asset
        self.store[key + self.meta_suffix] = encoded_meta

    def __delitem__(self, key):
        """Delete both halves of ``key``."""
        if key not in self:
            raise KeyError(key)
        del self.store[key + self.meta_suffix]  # un-commit first
        del self.store[key + self.asset_suffix]

    def __iter__(self) -> Iterator[str]:
        """Iterate over keys that have both halves."""
        n = len(self.meta_suffix)
        for k in list(self.store):
            if (
                k.endswith(self.meta_suffix)
                and (k[:-n] + self.asset_suffix) in self.store
            ):
                yield k[:-n]

    def __len__(self) -> int:
        """Number of complete keys."""
        return sum(1 for _ in self)


def paired_store(store: MutableMapping, **kwargs) -> PairedStore:
    """See :class:`PairedStore`. ``store`` is a bytes ``MutableMapping`` (files, S3, ...)."""
    return PairedStore(store, **kwargs)
