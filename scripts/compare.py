"""Diff the Go engine's answers against Spark's, case by case.

A disagreement is reported with both answers so it can be read as a
specification rather than a failure: whatever Spark did is what the Go function
has to do.
"""
import json
import sys

def _render(o):
    if o.get("isNull"):
        return "NULL"
    return repr(o.get("value"))


go = {(o["expr"]): o for o in json.load(open(sys.argv[1]))}
sp = {(o["expr"]): o for o in json.load(open(sys.argv[2]))}

agree, differ, notimpl, sparkerr = [], [], [], []

for expr, g in go.items():
    s = sp.get(expr)
    if g.get("error") == "NOT_IMPLEMENTED":
        notimpl.append(expr)
        continue
    if s is None:
        continue
    if "error" in s:
        # Spark could not evaluate it: usually the signature differs from what
        # the case assumed, which is itself a finding.
        sparkerr.append((expr, s["error"], g.get("value"), g.get("error")))
        continue
    if "error" in g:
        differ.append((expr, "ERROR: " + g["error"], _render(s)))
        continue
    if g["isNull"] != s["isNull"] or (not g["isNull"] and g["value"] != s["value"]):
        differ.append((expr, _render(g), _render(s)))
    else:
        agree.append(expr)

total = len(agree) + len(differ) + len(notimpl) + len(sparkerr)
print("cases: %d" % total)
print("  agree           %d" % len(agree))
print("  DIFFER          %d" % len(differ))
print("  not implemented %d" % len(notimpl))
print("  spark error     %d" % len(sparkerr))

if differ:
    print("\n== disagreements (Spark is the specification) ==")
    for expr, g, s in sorted(differ):
        print("  %-42s go=%-22s spark=%s" % (expr[:42], g[:22], s))

if sparkerr:
    print("\n== spark could not evaluate (usually a signature mismatch) ==")
    for expr, err, gv, ge in sorted(sparkerr):
        print("  %-42s %s" % (expr[:42], err[:70]))

if notimpl:
    print("\n== not implemented in Go (%d) ==" % len(notimpl))
    print("  " + ", ".join(sorted({e.split("(")[0] for e in notimpl})))

sys.exit(1 if differ else 0)
