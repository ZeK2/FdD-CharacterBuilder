import os

class Settings:
    NEO4J_URI = os.getenv("NEO4J_URI","bolt://localhost:7687")# "bolt://neo4j:7687")
    NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
    NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "password")

settings = Settings()