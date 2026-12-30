class Class:

    def __init__(self,name:str,desc:str,type:str,dex_base,agi_base,dex_growth,mag_growth,def_base,res_growth,res_base,def_growth,avo_base,hp_growth,avo_growth,mov_base,con_growth,agi_growth,luc_base,str_growth,hp_base,luc_growth,con_base,str_base,init_growth,mag_base,mov_growth,init_base,label):
        self.name = name
        self.desc = desc
        self.type = type
        self.stats = {
            "dex":dex_base,
            "agi":agi_base,
            "mag":mag_base,
            "res":res_base,
            "def":def_base,
            "avo":avo_base,
            "hp":hp_base,
            "mov":mov_base,
            "con":con_base,
            "luc":luc_base,
            "str":str_base,
            "init":init_base,
        }
        self.growths = {
            "dex":dex_growth,
            "agi":agi_growth,
            "mag":mag_growth,
            "res":res_growth,
            "def":def_growth,
            "avo":avo_growth,
            "hp":hp_growth,
            "mov":mov_growth,
            "con":con_growth,
            "luc":luc_growth,
            "str":str_growth,
            "init":init_growth,
        }
        self.label = label
        self.skills = []
        self.masteries = []
        self.passives = []
        self.skill_tree = []

    def set_masteries(self,*args):
        self.masteries = [arg for arg in args]
        return self

    def set_passives(self,*args) -> None:
        self.passives = [arg for arg in args]
        return self

    def set_class_skills(self,*args) -> None:
        self.class_skills = [arg for arg in args]
        return self

    def set_skill_tree(self,*args) -> None:
        self.skill_tree = [arg for arg in args]

    def add_skills(self,*args) -> None:
        self.skills.extend([arg for arg in args])
        return self

    

    
        

        