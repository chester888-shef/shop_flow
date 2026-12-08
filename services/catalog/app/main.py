from fastapi import FastAPI

from app.routes import router

app = FastAPI(title="ShopFlow Catalog")
app.include_router(router)
