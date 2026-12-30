from pydantic import BaseModel

class MasteryOut(BaseModel):
    name:str
    type:str
    min:str
    alt:str

    class Config:
        from_attributes = True