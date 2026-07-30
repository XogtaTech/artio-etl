"""Entrypoint: python -m etl_engine.main --pipeline <name> --ref <git-ref>

Run lifecycle (docs/SPEC.md §6):
  fetch -> validate -> plan -> execute -> manifest
Stub only — implementation begins at milestone M1 (validate + plan pretty-print).
"""

def main() -> None:
    raise NotImplementedError("M1: fetch + validate + plan pretty-print")

if __name__ == "__main__":
    main()
