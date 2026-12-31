from fastapi import FastAPI
from app.api.routes.class_ import router as class_router
from app.api.routes.referentiel import router as referentiel_router
from app.api.routes.armament import router as armament_router
from app.api.routes.cs import router as cs_router
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(root_path="/api")
#app.include_router(class_router)
app.include_router(referentiel_router)
#app.include_router(armament_router)
app.include_router(cs_router)

origins = ["http://localhost:4200"]

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"]
)