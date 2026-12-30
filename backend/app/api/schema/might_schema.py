from pydantic import BaseModel

class MightOut(BaseModel):
    
    dice_number:int
    dice_type:int

    fix:int
    max:int|None

    class Config:
        from_attributes = True