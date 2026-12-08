from fastapi import FastAPI

from app.routes import router

app = FastAPI(title="ShopFlow Payments")
app.include_router(router)
