"""``python -m spark`` runs the pandas local job (no Azure / no cluster)."""

from spark.local_run import main

if __name__ == "__main__":
    raise SystemExit(main())
