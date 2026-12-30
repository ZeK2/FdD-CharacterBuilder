from app.domain.mastery import Mastery
from app.core.neo4j import get_session

class MasteryRepository:

    @staticmethod
    def get_class_masteries(class_name:str) -> list:
        with get_session() as session:
            result = session.run("MATCH p=(c:Class {name:$class_name})-[r:Master]->(m:Mastery) RETURN r,m.name", class_name=class_name).values()
            return [Mastery(name = mastery[1],**dict(mastery[0])) for mastery in result]
