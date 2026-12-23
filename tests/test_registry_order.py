"""A registry is iterated in the order of registration."""

from xdol.registry import Registry

NAMES = [f"name{i}" for i in range(20)]  # enough for a set to shuffle them


def _registry(**kwargs):
    """Lazy and eager entries, alternately."""
    reg = Registry(**kwargs)
    for i, name in enumerate(NAMES):
        if i % 2:
            reg.register_lazy(name, lambda name=name: name.upper())
        else:
            reg.register(name, name.upper())
    return reg


def test_keys_values_and_search_follow_registration():
    reg = _registry()
    assert list(reg) == NAMES
    assert list(reg.values()) == reg.search() == [name.upper() for name in NAMES]


def test_building_a_lazy_entry_keeps_its_place():
    reg = _registry()
    reg[NAMES[1]]
    assert list(reg) == NAMES


def test_replacing_keeps_the_place_and_deleting_gives_it_up():
    reg = _registry(on_conflict="replace")
    reg.register(NAMES[3], "new")
    reg.register_lazy(NAMES[4], lambda: "new")
    reg[NAMES[5]] = "new"
    assert list(reg) == NAMES
    del reg[NAMES[0]]
    reg[NAMES[0]] = "back"
    assert list(reg) == [*NAMES[1:], NAMES[0]]
    assert len(reg) == len(NAMES)


def test_registering_while_iterating_is_allowed():
    reg = _registry()
    for name in reg:
        reg[f"{name}-copy"] = reg[name]
    assert list(reg) == [*NAMES, *(f"{name}-copy" for name in NAMES)]
