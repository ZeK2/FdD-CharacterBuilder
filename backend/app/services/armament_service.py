from app.repositories.armament_repo import ArmamentRepository


class ArmamentService:

    @staticmethod
    def get_armaments(type:str)-> list:
        return ArmamentRepository.get_armaments_per_type(type)

    @staticmethod
    def get_all_armaments() -> list:
        return ArmamentRepository.get_all_armaments()