from fastapi import APIRouter
from fastapi import HTTPException
from fastapi import Response
from app.services.character_sheet_service import CharacterSheetService

router = APIRouter(prefix="/cs")

cs = CharacterSheetService.get_file()

@router.get("")
def get_cs():
    try:
        return Response(status_code=200,content=cs)
    except Exception as e:
        raise HTTPException(status_code=400,detail=str(e))