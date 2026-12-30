from pydantic import BaseModel

class SkillOut(BaseModel):
    name:str
    type:str
    slot:str
    desc:str
    energy:str
    init:str
    life:str
    otherunit:str
    othervalue:str

    class Config:
        from_attributes = True