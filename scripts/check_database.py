import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from ride_analytics.database import check_database_connection  # noqa: E402


def main():
    print("=" * 60)
    print("RIDE ANALYTICS - DATABASE CONNECTION TEST")
    print("=" * 60)

    result = check_database_connection()

    for key, value in result.items():
        print(f"{key.upper()}: {value}")

    if result["status"] != "connected":
        raise SystemExit("Database connection failed.")

    print("\nDATABASE CONNECTION TEST PASSED.")


if __name__ == "__main__":
    main()
