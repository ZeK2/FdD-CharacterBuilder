from app.domain.passive import Passive
from app.core.neo4j import get_session

class PassiveRepository:

    @staticmethod
    def get_class_passives(class_name:str) -> list:
        with get_session() as session:
            result = session.run("MATCH (c:Class {name:$class_name})-[:Developed]->(p:Passive) RETURN p", class_name=class_name).values()
            return [Passive(**dict(mastery[0])) for mastery in result]

    @staticmethod
    def get_passive(name:str) -> Passive:
        with get_session() as session:
            result = session.run("MATCH (p:Passive {name:$name}) RETURN p limit 1", name=name).single()
            if not result:
                return None
            return Passive(**dict(result['p']))