import json
import os
import sys
from pathlib import Path

import requests


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    payload_path = (
        Path(sys.argv[1])
        if len(sys.argv) > 1
        else root / "examples" / "test_publish_request.json"
    )
    api_url = os.getenv("DATASPACE_PUBLISHER_API_URL", "http://localhost:8013")
    api_token = os.getenv("DATASPACE_PUBLISHER_API_TOKEN", "")

    payload = json.loads(payload_path.read_text(encoding="utf-8"))
    headers = {"Content-Type": "application/json"}
    if api_token:
        headers["Authorization"] = f"Bearer {api_token}"

    api_url_clean = api_url.rstrip("/")
    response = requests.post(
        f"{api_url_clean}/publish", json=payload, headers=headers, timeout=30
    )
    print("STATUS:", response.status_code)
    print(response.text)
    response.raise_for_status()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
