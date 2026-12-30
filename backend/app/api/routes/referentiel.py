from fastapi import APIRouter
from fastapi import HTTPException
from fastapi import Response
from app.services.referentiel_service import ReferentielService
from app.api.schema.referentiel_schema import ReferentielOut

router = APIRouter(prefix="/ref")

@router.get("")
def get_ref():
    try:
        ref = ReferentielService.get_ref()
        return Response(status_code=200,content=ReferentielOut.model_validate(ref).model_dump_json())
    except Exception as e:
        raise HTTPException(status_code=400,detail=str(e))
