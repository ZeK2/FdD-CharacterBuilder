MODEL_PATH = "app/ressources/cs_template.typ"


class CharacterSheetService:

    @staticmethod
    def get_file():
        with open(MODEL_PATH,"r") as file:
            return file.read()
