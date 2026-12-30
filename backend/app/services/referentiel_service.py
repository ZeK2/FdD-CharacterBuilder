from app.repositories.class_repo import ClassRepository
from app.repositories.mastery_repo import MasteryRepository
from app.repositories.passive_repo import PassiveRepository
from app.repositories.skill_repo import SkillRepository
from app.repositories.armament_repo import ArmamentRepository
from app.domain.referentiel import Referentiel




class ReferentielService:

    @staticmethod
    def get_ref() -> Referentiel:
        ref = Referentiel()
        ref.classes = [ClassRepository.get_class(class_name)\
                       .set_masteries(*MasteryRepository.get_class_masteries(class_name))\
                       .set_passives(*PassiveRepository.get_class_passives(class_name))\
                       .add_skills(*SkillRepository.get_class_class_skills(class_name))\
                            for class_name in ClassRepository.list_classes()]
        ref.skills = [SkillRepository.get_skill(skill_name)\
                      for skill_name in SkillRepository.list_ordinary_skills()]
        ref.armaments = ArmamentRepository.get_all_armaments()
        return ref
