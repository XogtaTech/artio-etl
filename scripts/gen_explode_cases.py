"""Generate the generator (explode family) oracle cases for cmd/explodeconform
and scripts/spark_explode_eval.py.

Cell encoding: arrays are JSON arrays, structs are objects keyed by field
name, maps are {"$map": [[k, v], ...]} (entry order kept), null is null.
"""
import json
import random
import sys

M = lambda *pairs: {"$map": [list(p) for p in pairs]}

COLS = [
    {"name": "id", "type": "bigint"},
    {"name": "tag", "type": "string"},
    {"name": "w", "type": "double"},
]


def base_rows(arrs):
    return [[i + 1, None if i == 2 else f"t{i + 1}", i * 1.5, a] for i, a in enumerate(arrs)]


INTS = [[10, 20, 30], [], None, [5, None], [7], [-1, 0, 2147483648]]
STRS = [["a", None, ""], [], None, [None], ["x", "x", "y z"], ["é", "日本"]]
MAPS = [M(["a", 1], ["b", 2]), M(), None, M(["z", None]), M(["k", 5]), M(["q", 9], ["r", None])]
ST = [
    [{"x": 1, "y": "p"}, None, {"x": None, "y": "q"}],
    [], None, [{"x": 9, "y": "r"}], [None], [{"x": None, "y": None}],
]
NEST = [[[1, 2], [3]], [], None, [[], None, [4]], [[5]], [None]]
MAPLIST = [M(["a", ["x", None]], ["b", []]), M(), None, M(["c", None]), M(["d", ["y"]]), M(["e", ["z", "w"]])]

DATA = {
    "ints": ("array<bigint>", INTS),
    "strs": ("array<string>", STRS),
    "maps": ("map<string,bigint>", MAPS),
    "structs": ("array<struct<x bigint, y string>>", ST),
    "nested": ("array<array<bigint>>", NEST),
    "maplist": ("map<string,array<string>>", MAPLIST),
}

cases = []


def add(name, dataset, gen, **kw):
    typ, arrs = DATA[dataset]
    c = {"name": name, "columns": COLS + [{"name": "c", "type": typ}],
         "rows": base_rows(arrs), "generator": gen}
    c.update(kw)
    cases.append(c)


G = lambda fn, **kw: dict({"fn": fn, "column": "c"}, **kw)

for ds in ("ints", "strs", "nested"):
    for fn in ("explode", "explode_outer", "posexplode", "posexplode_outer"):
        for drop in (False, True):
            add(f"{fn}_{ds}{'_drop' if drop else ''}", ds, G(fn, dropInput=drop))
for ds in ("maps", "maplist"):
    for fn in ("explode", "explode_outer", "posexplode", "posexplode_outer"):
        for drop in (False, True):
            add(f"{fn}_{ds}{'_drop' if drop else ''}", ds, G(fn, dropInput=drop))
for fn in ("inline", "inline_outer"):
    for drop in (False, True):
        add(f"{fn}_structs{'_drop' if drop else ''}", "structs", G(fn, dropInput=drop))
# explode of an array of structs is not inline: the struct is one value.
add("explode_structs_as_values", "structs", G("explode", dropInput=True))

# aliases
add("alias_explode_array", "ints", G("explode", **{"as": ["x"]}, dropInput=True))
add("alias_explode_map", "maps", G("explode", **{"as": ["k", "v"]}, dropInput=True))
add("alias_posexplode_array", "ints", G("posexplode", **{"as": ["i", "x"]}, dropInput=True))
add("alias_posexplode_map", "maps", G("posexplode", **{"as": ["i", "k", "v"]}, dropInput=True))
add("alias_inline", "structs", G("inline", **{"as": ["a", "b"]}, dropInput=True))

# filters
add("filter_on_generated", "ints", G("explode", **{"as": ["x"]}, dropInput=True), filters=["x > 6"])
add("filter_on_generated_outer", "ints", G("explode_outer", **{"as": ["x"]}), filters=["x IS NULL"])
add("filter_on_pos", "ints", G("posexplode", dropInput=True), filters=["pos = 1"])
add("filter_on_source", "ints", G("explode", dropInput=True), filters=["id > 1"])
add("filter_on_source_outer", "ints", G("explode_outer", dropInput=True), filters=["id >= 2 AND id <= 4"])
add("filter_on_both", "ints", G("explode", **{"as": ["x"]}, dropInput=True), filters=["id < 5", "x >= 5"])
add("filter_on_inline_field", "structs", G("inline", dropInput=True), filters=["x IS NOT NULL"])
add("filter_on_map_value", "maps", G("explode", dropInput=True), filters=["value >= 2"])
# limit
add("limit_after_expansion", "ints", G("explode", dropInput=True), limit=2)
add("limit_after_outer", "ints", G("explode_outer", dropInput=True), limit=4)
add("limit_after_filter", "ints", G("explode", **{"as": ["x"]}, dropInput=True), filters=["x > 5"], limit=3)
add("limit_larger_than_result", "ints", G("explode", dropInput=True), limit=100)

# errors Spark gives
def bad(name, dataset, gen, **kw):
    add(name, dataset, gen, expect="error", **kw)

bad("err_explode_scalar", "ints", {"fn": "explode", "column": "id"})
bad("err_posexplode_scalar", "ints", {"fn": "posexplode", "column": "tag"})
bad("err_inline_array_of_int", "ints", G("inline"))
bad("err_inline_map", "maps", G("inline"))
bad("err_inline_scalar", "ints", {"fn": "inline", "column": "id"})
bad("err_alias_count_explode_array", "ints", G("explode", **{"as": ["a", "b"]}))
bad("err_alias_count_explode_map", "maps", G("explode", **{"as": ["a"]}))
bad("err_alias_count_posexplode_array", "ints", G("posexplode", **{"as": ["a"]}))
bad("err_alias_count_posexplode_map", "maps", G("posexplode", **{"as": ["a", "b"]}))
bad("err_alias_count_inline", "structs", G("inline", **{"as": ["a"]}))

# a larger randomised dataset, every shape of element at once
rng = random.Random(7)
rows = []
for i in range(1500):
    r = rng.random()
    if r < 0.1:
        a = None
    elif r < 0.25:
        a = []
    else:
        a = [None if rng.random() < 0.15 else rng.randint(-50, 50) for _ in range(rng.randint(1, 6))]
    rows.append([i, None if i % 7 == 0 else f"s{i % 13}", i / 4, a])
for fn in ("explode", "explode_outer", "posexplode", "posexplode_outer"):
    cases.append({"name": f"random_{fn}", "columns": COLS + [{"name": "c", "type": "array<bigint>"}],
                  "rows": rows, "generator": G(fn, **{"as": (["p", "x"] if "pos" in fn else ["x"])}, dropInput=True),
                  "filters": ["id % 3 <> 0"], "limit": 2000})

json.dump(cases, open(sys.argv[1], "w"))
print(len(cases), "cases", file=sys.stderr)
