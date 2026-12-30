from app.domain.armament import Armament
from app.core.neo4j import get_session

class ArmamentRepository:

    @staticmethod
    def get_armaments_per_type(weapon_type:str) -> list:
        with get_session() as session:
            result = session.run(f"MATCH (c:Armament:{weapon_type}) RETURN c").values()
            return [Armament(**dict(armament[0])) for armament in result]

    @staticmethod
    def get_all_armaments() -> list:
        with get_session() as session:
            result = session.run(f"MATCH (c:Armament) RETURN c").values()
            return [Armament(**dict(armament[0])) for armament in result]
    