import subprocess
import sys
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent


def run_step(script_rel_path: str) -> None:
    script_full = str(BASE_DIR / script_rel_path)
    print(f"\n=== Exécution : {script_rel_path} ===")
    res = subprocess.run([sys.executable, "-u", script_full], check=False)
    if res.returncode != 0:
        raise RuntimeError(f"Échec de {script_rel_path} (code retour={res.returncode})")


def main() -> None:
    run_step("spark_jobs/stream_silver.py")
    run_step("spark_jobs/build_gold.py")
    print("\n[OK] Pipeline E2E Silver -> Gold -> Contrôles qualité terminé.")


if __name__ == "__main__":
    main()