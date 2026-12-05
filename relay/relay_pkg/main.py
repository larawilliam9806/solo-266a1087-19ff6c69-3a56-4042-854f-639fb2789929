"""联调 API 进程入口：uvicorn 承载 FastAPI。"""

from __future__ import annotations

import os

import uvicorn

from .api import app


def main() -> None:
    host = os.environ.get("RELAY_HOST", "0.0.0.0")
    port = int(os.environ.get("RELAY_PORT", "8080"))
    uvicorn.run(app, host=host, port=port, log_level="info", access_log=False)


if __name__ == "__main__":
    main()
