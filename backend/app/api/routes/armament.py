from fastapi import APIRouter
from fastapi import HTTPException
from fastapi import Response
from pydantic import TypeAdapter
from app.services.armament_service import ArmamentService
from app.api.schema.armament_schema import ArmamentOut

router = APIRouter(prefix="/armament")

@router.get("/{name}")
def get_class(name:str):
    try:
        armaments = ArmamentService.get_armaments(name)
        return [ArmamentOut.model_validate(armament) for armament in armaments]
    except Exception as e:
        raise HTTPException(status_code=400,detail=str(e))