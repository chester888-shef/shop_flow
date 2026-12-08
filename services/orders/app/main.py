from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from app.routes import router
from app.services import IdempotencyConflict

app = FastAPI(title="ShopFlow Orders")
app.include_router(router)


@app.exception_handler(IdempotencyConflict)
async def handle_idempotency_conflict(
    _request: Request, _exception: IdempotencyConflict
) -> JSONResponse:
    return JSONResponse(
        status_code=422,
        content={"detail": "Idempotency-Key was used for a different request"},
    )
