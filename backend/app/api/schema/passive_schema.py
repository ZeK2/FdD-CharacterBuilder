from pydantic import BaseModel

class PassiveOut(BaseModel):
    name:str
    desc:str

    class Config:
        from_attributes = True