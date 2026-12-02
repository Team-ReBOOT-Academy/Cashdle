import os

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException


app = FastAPI(
    title="cashdle",
    version="0.1.0",
    openapi_url=None,
    redirect_slashes=False,
)


@app.get("/health")
def health() -> dict[str, object]:
    return {
        "status": "UP",
        "service": app.title,
        "version": app.version,
        "components": {},
    }


@app.exception_handler(HTTPException)
async def handle_http_error(_request: Request, error: HTTPException) -> JSONResponse:
    return JSONResponse(
        {"error": error.detail},
        status_code=error.status_code,
        headers=error.headers,
    )


def main() -> None:
    host = os.getenv("HOST", "127.0.0.1")
    try:
        port = int(os.getenv("PORT", "8080"))
    except ValueError:
        raise SystemExit("PORT must be an integer between 1 and 65535") from None
    if not 1 <= port <= 65535:
        raise SystemExit("PORT must be an integer between 1 and 65535")

    uvicorn.run(app, host=host, port=port, timeout_graceful_shutdown=8)


if __name__ == "__main__":
    main()
