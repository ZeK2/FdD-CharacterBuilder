from app.repositories.class_repo import ClassRepository
from app.repositories.mastery_repo import MasteryRepository
from app.repositories.passive_repo import PassiveRepository
from app.repositories.skill_repo import SkillRepository
from app.domain.class_ import Class




class ClassService:

    @staticmethod
    def get_class(name:str) -> Class:
        class_ = ClassRepository.get_class(name) 
        class_.set_masteries(*MasteryRepository.get_class_masteries(name))
        class_.set_passives(*PassiveRepository.get_class_passives(name))
        class_.add_skills(*SkillRepository.get_class_class_skills(name))
        return class_

    @staticmethod
    def get_classes():
        return ClassRepository.list_classes()