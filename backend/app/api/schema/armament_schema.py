from pydantic import BaseModel

from app.api.schema.might_schema import MightOut

class ArmamentOut(BaseModel):
    name:str
    type:str
    element:str|None
    family:str|None
    range:tuple
    weight:int|None
    mp:int|None

    might:MightOut|None

    pre:int
    crit:int
    aff:int
    effect:str

    dmgtype:str|None

    price:int

    class Config:
        from_attributes = True