from pydantic import BaseModel

from app.api.schema.mastery_schema import MasteryOut
from app.api.schema.passive_schema import PassiveOut
from app.api.schema.skill_schema import SkillOut

class ClassOut(BaseModel):
    name:str
    type:str
    desc:str
    stats:dict
    growths:dict
    masteries:list[MasteryOut]
    passives:list[PassiveOut]
    skills:list[SkillOut]
    skill_tree:list[list[str]]
    label:str

    class Config:
        from_attributes = True