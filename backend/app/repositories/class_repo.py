from app.domain.class_ import Class
from app.core.neo4j import get_session

class ClassRepository:

    @staticmethod
    def get_class(name:str) -> Class | None:
        with get_session() as session:
            result = session.run("MATCH (c:Class {name:$name}) RETURN c ,labels(c) as label limit 1", name=name).single()
            if not result:
                return None
            return Class(**dict(result['c']),label=result['label'][1])

    @staticmethod
    def list_classes():
        with get_session() as session:
            result = session.run("MATCH (u:Class) RETURN u.name AS name")
            return [r["name"] for r in result]