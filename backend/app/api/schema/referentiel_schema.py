from pydantic import BaseModel
from app.api.schema.class_schema import ClassOut
from app.api.schema.skill_schema import SkillOut
from app.api.schema.armament_schema import ArmamentOut

class ReferentielOut(BaseModel):
    classes:list[ClassOut]
    skills:list[SkillOut]
    armaments:list[ArmamentOut]

    class Config:
        from_attributes = True