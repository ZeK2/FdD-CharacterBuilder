from app.domain.skill import Skill
from app.core.neo4j import get_session

class SkillRepository:

    @staticmethod
    def get_class_class_skills(class_name:str) -> list:
        with get_session() as session:
            result = session.run("MATCH (c:Class {name:$class_name})-[:Learn]->(s:ClassSkill) RETURN s", class_name=class_name).values()
            return [Skill(**dict(mastery[0])) for mastery in result]

    @staticmethod
    def get_class_ordinary_skills(class_name:str) -> list:
        with get_session() as session:
            result = session.run("MATCH (c:Class {name:$class_name})-[:Learn]->(s:OrdinarySkill) RETURN s", class_name=class_name).values()
            return [Skill(**dict(mastery[0])) for mastery in result]

    @staticmethod
    def get_class_skill_tree(class_name:str) -> dict:
        def class_tree_construction(unlock_relations:dict) -> list:
            final_list = []
            for unlock_relation in unlock_relations:
                lock = False
                for line in final_list:
                    if line[0] == unlock_relation[1]:
                        line.insert(0,unlock_relation[0])
                        lock = True
                        break
                    elif line[-1] == unlock_relation[0]:
                        line.append(unlock_relation[1])
                        lock = True
                        break
                if not lock:
                    final_list.append(unlock_relation)

            line_id = 1
            while line_id < len(final_list):
                for other_line_id in range(0,line_id):
                    if final_list[line_id][-1] == final_list[other_line_id][0]:
                        final_list[line_id].extend(final_list[other_line_id][1:])
                        final_list.pop(other_line_id)
                        line_id=line_id-1
                        break
                    elif final_list[line_id][0] == final_list[other_line_id][-1]:
                        final_list[other_line_id].extend(final_list[line_id][1:])
                        final_list.pop(line_id)
                        line_id=line_id-1
                        break
                line_id=line_id+1

            return final_list

        with get_session() as session:
            result = session.run("match (c:Class {name:'Warrior'}) match r=(a:Skill)-[u:Unlock]->(b:Skill) where u.class=elementId(c) return a.name as from, b.name as to").values()
            
            return class_tree_construction(result)
        

    @staticmethod
    def get_skill(name:str) -> Skill:
        with get_session() as session:
            result = session.run("MATCH (s:Skill {name:$name}) RETURN s limit 1", name=name).single()
            if not result:
                return None
            return Skill(**dict(result['s']))

    @staticmethod
    def list_ordinary_skills() -> list:
        with get_session() as session:
            result = session.run("MATCH (u:OrdinarySkill) RETURN u.name AS name")
            return [r["name"] for r in result]