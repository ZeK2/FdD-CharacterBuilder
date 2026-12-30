class Referentiel:

    def __init__(self):
        print("New_ref")

    def set_classes(self,*args):
        self.classes = [arg for arg in args]

    def set_skills(self,*args):
        self.skills = [arg for arg in args]