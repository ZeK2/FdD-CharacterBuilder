from fastapi import APIRouter
from fastapi import HTTPException
from fastapi import Response
from app.services.class_service import ClassService
from app.api.schema.class_schema import ClassOut

router = APIRouter(prefix="/class")

@router.get("/{name}")
def get_class(name:str):
    try:
        class_ = ClassService.get_class(name)
        return Response(status_code=200,content=ClassOut.model_validate(class_).model_dump_json())
    except Exception as e:
        raise HTTPException(status_code=400,detail=str(e))
