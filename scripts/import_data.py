import pdfplumber
from pathlib import Path
import pandas as pd
import unicodedata
import os
from neo4j import GraphDatabase
import re

RESSOURCES_FOLDER = "ressources/"

CLASS_TREE_PDF = "SoD_CCT_*.pdf"
ORDINARY_TECHNIQUES_PDF = "SoD_OSG_*.pdf"
CLASS_CODEX_PDF = "SoD_ClC_*.pdf"
SHOPPING_CATALOG_PDF = "SoD_ShC_*.pdf"


class Settings:
    NEO4J_URI = os.getenv("NEO4J_URI", "bolt://0.0.0.0:7687")
    NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
    NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "password")

settings = Settings()

driver = GraphDatabase.driver(
    settings.NEO4J_URI,
    auth=(settings.NEO4J_USER, settings.NEO4J_PASSWORD)
)

def get_session():
    return driver.session()

def open_ressource_file(file_name):
    ctfs = [file for file in Path(RESSOURCES_FOLDER).rglob(file_name) if file.is_file()]
    if len(ctfs) != 1:
        print("Error cannot find class tree file")
        exit(1)
    ctf = ctfs[0]
    return pdfplumber.open(ctf)

#Parsing de l'arbre des classes
def parse_class_tree():

    class_dict = dict()
    relation_dict = dict()

    Label = ["BasicClass","AdvancedClass","SupremeClass"]

    def to_id(name):
        return ''.join(
            c for c in unicodedata.normalize('NFD', name.lower())
            if unicodedata.category(c) != 'Mn'
        ).replace(' ', '').replace("’",'')
        

    def parse_table_column(serie):
        trim_serie = serie[serie.notnull()]
        label_special = Label[trim_serie.name]
        for classes in trim_serie:
            for classe in classes.split(' | '):
                id = to_id(classe)
                try :
                    class_dict[id]
                except:
                    class_dict[id]=f"({id}:Class:{label_special} {{name:'{classe}'}})"

    def link_table_line(serie,base):
        previous = base
        for classes in serie[serie.notnull()]:
            for classe in classes.split(" | "):
                clean_classe = to_id(classe)
                try:
                    relation_dict[f"{previous}-{clean_classe}"]
                except:
                    relation_dict[f"{previous}-{clean_classe}"] = f"({previous})-[:Evolve]->({to_id(classe)})"
            previous = to_id(classes)

    with open_ressource_file(CLASS_TREE_PDF) as pdf:
        for page_id in range(2,len(pdf.pages)):
            page = pdf.pages[page_id]
            for table in page.extract_tables():
                table_pd = pd.DataFrame(table)
                table_pd.apply(parse_table_column ,axis=0)

                base_class = to_id(table_pd.iloc[0,0])
                table_pd.iloc[:,1:].apply(lambda x: link_table_line(x,base_class),axis=1)

    query = f"CREATE {','.join(class_dict.values())},{','.join(relation_dict.values())}"
    get_session().run(query)

def parse_ordinary_techniques():
    TECHNIQUE_HEADER = r"(?P<name>.+?)\s+-\s+(?P<type>.+?)\s+-\s+((?P<energy>[\dX\+\-\*]+?) EP)?\s*(&)?\s*((?P<life>[\dX\+\-\*]+?) HP)?\s*(&)?\s*((?P<init>[\dX\+\-\*]+?) INIT)?\s+-\s+(?P<slot>\d+?) SP"

    tech_list= list()

    def save_n_tech(n_tech,n_tech_desc):         
        if n_tech is not None:
            n_tech["desc"]=" ".join(n_tech_desc)
            tech_list.append(n_tech)

    def transform_to_neo4j(skill_dict):
        values = ','.join([ f"{key}:'{skill_dict[key]}'" for key in skill_dict ])
        return f"(:Skill:OrdinarySkill {{{values}}})"

    with open_ressource_file(ORDINARY_TECHNIQUES_PDF) as pdf:
        for page_id in range(3,len(pdf.pages)):
            page = pdf.pages[page_id]
            n_tech = None
            n_tech_desc = []
            for line in page.extract_text().split("\n")[:-1]:
                match = re.fullmatch(TECHNIQUE_HEADER,line)
                if (match is not None):
                    save_n_tech(n_tech,n_tech_desc)
                    n_tech = match.groupdict()
                    n_tech_desc=[]
                else:
                    n_tech_desc.append(line)
            save_n_tech(n_tech,n_tech_desc)

    query = f"CREATE {','.join(map(transform_to_neo4j,tech_list))}"  
    get_session().run(query)

def parse_class_codex():

    TECHNIQUE_HEADER = r"(?P<name>.+?)\s+-\s+(?P<type>.+?)\s+-\s+((?P<energy>[\dX\+\-\*]+?) EP)?\s*(&)?\s*((?P<life>[\dX\+\-\*]+?) HP)?\s*(&)?\s*((?P<init>[\dX\+\-\*]+?) INIT)?(\s*(&)?\s*(?P<othervalue>[\dX\+\-\*]+?)\s*(?!PE|HP|INIT)(?P<otherunit>(\w+)?))*\s+-\s+(?P<slot>\d+?) SP"
    PASSIVE_HEADER = r"Passive\s+-\s+(?P<name>.+?)\s+-\s+(?P<descriptionfl>.+?)$"
    TYPE_HEADER = r"Type - .*"
    MASTERY_FORMAT =r"(?P<tag>^Choice\d?): ((?P<choice>.*\|.*)|(.*(?P<ref>Choice\d?))|.*(?P<rest>existing).*)|(?P<previous>\w+) mastery.+|^(?P<single>[A-Za-z0-9]+)\s*$"
    REF_MASTERY_FORMAT = r"(.*(?P<ref>Choice\d?))"
    MASTERY_NUM_FORMAT = r"^(Min )?(?P<min>[A-Z])?( or )?(?P<alt>\+[0-9]+)?$"


    tech_list= list()
    tech_linkage = list()
    class_list= list()
    class_tech_list = list()
    oskill_list = list()
    class_oskill_list = list()
    class_mastery_list = list()
    passive_list = list()
    passive_id_list = list()
    class_passive_list= list()

    class_dict = dict()

    def to_id(name):
        return ''.join(
            c for c in unicodedata.normalize('NFD', name.lower())
            if unicodedata.category(c) != 'Mn')\
                .replace(' ', '')\
                .replace("’",'')\
                .replace('!','')\
                .replace('(','')\
                .replace(')','')\
                .replace('[','')\
                .replace(']','')\
                .replace(':','')\
                .replace('&','')\
                .replace('œ', "oe")\
                .replace('-','')\
                .replace('?','')

    def save_class_oskill_link(class_name,oskill_name):
        class_oskill_list.append({"class":to_id(class_name),"skill":to_id(oskill_name)})
        if (oskill_name not in oskill_list):
            oskill_list.append(oskill_name)

    def save_skill_linkage(f_skill,l_skill,class_name):
        tech_linkage.append({"from":to_id(f_skill),'to':to_id(l_skill),'class':to_id(class_name)})

    def save_n_tech(n_tech,n_tech_desc):         
        if n_tech is not None:
            n_tech["desc"]=" ".join(n_tech_desc)
            tech_list.append(n_tech)
    
    def save_tech_link(class_name,tech_name):
        class_tech_list.append({"class":to_id(class_name),"skill":to_id(tech_name)})

    def save_n_passive(n_passive,n_passive_desc):
        if n_passive is not None:
            if (to_id(n_passive["name"]) in passive_id_list):
                return
            n_passive["desc"]=" ".join(n_passive_desc)
            passive_list.append(n_passive)
            passive_id_list.append(to_id(n_passive["name"]))

    def save_passive_link(class_name,tech_name):
        class_passive_list.append({"class":to_id(class_name),"passive":to_id(tech_name)})

    def save_class_type(class_name,class_type):
        class_dict[class_name]["type"] = class_type

    def save_class_desc_s(class_name,class_desc):
        class_dict[class_name]={'desc':class_desc}
        
    def save_class_desc(class_line):
        save_class_desc_s(*list(class_line))

    def transform_to_neo4j_class(class_name):
        return f"({to_id(class_name)}c:Class {{name:'{class_name}'}})"

    def transform_to_neo4j_skill(skill_dict):
        values = ','.join([ f"{key}:'{skill_dict[key]}'" for key in skill_dict ])

        return f"({to_id(skill_dict['name'])}s:Skill:ClassSkill {{{values}}})"
    
    def transform_to_neo4j_passive(passive_dict):
        values = ','.join([ f"{key}:'{passive_dict[key]}'" for key in passive_dict ])

        return f"({to_id(passive_dict['name'])}p:Passive {{{values}}})"

    def transform_to_neo4j_OrdiSkill(skill_name):
        return f"({to_id(skill_name)}s:OrdinarySkill {{name:'{skill_name}'}})"

    def transform_to_neo4j_skill_link(class_skill_link):
        return f"({class_skill_link['class']}c)-[:Learn]->({class_skill_link['skill']}s)"
    
    def transform_to_neo4j_skill_linkage(skill_skill_link):
        return f"({skill_skill_link['from']}s)-[:Unlock {{class:elementId({skill_skill_link['class']}c)}}]->({skill_skill_link['to']}s)"
    
    def transform_to_neo4j_passive_link(class_passive_link):
        return f"({class_passive_link['class']}c)-[:Developed]->({class_passive_link['passive']}p)"
    
    def transform_to_neo4j_mastery(mastery_name):
        return f"({to_id(mastery_name)}m:Mastery {{name:'{mastery_name}'}})"
    
    def transform_to_neo4j_mastery_link(class_mastery_link):
        return f"({to_id(class_mastery_link['class'])}c)-[:Master {{type:'{class_mastery_link['mastery']} ',min:'{class_mastery_link['min']}',alt:'{class_mastery_link['alt']}'}}]->({to_id(class_mastery_link['type'])}m)"
    
    def transform_to_neo4j_class_dict(class_dict_key):
        class_id = to_id(class_dict_key)+'c'
        class_value = class_dict[class_dict_key]
        return ','.join([ f"{class_id}.{key}='{class_value[key]}'" for key in class_value ])
    
    with open_ressource_file(CLASS_CODEX_PDF) as pdf:

        CLASS_KEYWORD = "Class"
        CLASS_TYPE_SERIES = pd.Series(["Infantry","Armored","Flying","Mounted","Dragon","Bestial"])

        MODE_ENUM = ["default","passive","skill"]

        class_name = None
        class_type = None
        n_tech = None
        n_tech_desc = []
        n_passif = None
        n_passif_desc = []

        current_mode = MODE_ENUM[0]

        def parse_class_tables(tables_extract):

            #Parser les 3 tables
            #0:class tree -> skip
            #1:Weapon mastery
            def parse_mastery_line(mastery_line):
                mastery_match = re.fullmatch(MASTERY_FORMAT,str.replace(mastery_line[1],'\n',' '))
                if mastery_match is not None:
                    weapon_list=[]
                    mastery_groups = mastery_match.groupdict()

                    if mastery_groups["choice"] != None:
                        for weapon in str.split(mastery_groups["choice"],' | '):
                            ref_match = re.fullmatch(REF_MASTERY_FORMAT,weapon)
                            if ref_match is not None:
                                mastery_groups["ref"]=ref_match["ref"]
                            else:
                                weapon_list.append(weapon)
                    if mastery_groups["ref"] != None:
                        previous_df = pd.DataFrame(class_mastery_list)
                        for previous_mastery in list(previous_df[(previous_df["class"]==class_name)& (previous_df["tag"]==mastery_groups["ref"])]["type"]) : 
                            weapon_list.append(previous_mastery)
                    if mastery_groups["single"] != None:
                        weapon_list.append(mastery_groups["single"])
                    if mastery_groups["rest"] != None:
                        #TODO faire une liste des armes pour eviter les previous
                        previous_df = pd.DataFrame(class_mastery_list)
                        for previous_mastery in list(previous_df["type"].drop_duplicates()) : 
                            weapon_list.append(previous_mastery)
                    if mastery_groups["previous"] != None:
                        weapon_list.append(mastery_groups["previous"])

                    num_mastery = re.fullmatch(MASTERY_NUM_FORMAT,mastery_line[2]).groupdict()
                    
                    
                    for final_weapon in weapon_list:
                        class_mastery_list.append({'class':class_name,'mastery':mastery_line[0],'tag':mastery_groups['tag'],'type':final_weapon,'min':num_mastery['min'],'alt':num_mastery['alt']})

                    

            mastery_df = pd.DataFrame(tables_extract[1]).iloc[1:,:]
            mastery_df.apply(parse_mastery_line, axis=1)
            

            #2:Stats
            def save_stat(stat_column):
                stat_name = stat_column[0].lower()
                class_dict[class_name][stat_name+"_base"]=stat_column[1]
                class_dict[class_name][stat_name+"_growth"]=stat_column[2]

            pd.DataFrame(tables_extract[2]).iloc[:,1:].apply(save_stat)

            #3 Skills
            def parse_skill_line(skill_line):
                skill_line = skill_line.map(lambda x: x.replace("\n"," ").replace("- ","-"))
                for window in skill_line.rolling(window=2):
                    window = list(window)
                    if len(window)==2:
                        save_class_oskill_link(class_name, window[1])
                        save_skill_linkage(*window,class_name)
                    else:
                        save_class_oskill_link(class_name, window[0])

            o_skill_df = pd.DataFrame(tables_extract[3]).iloc[:,1:]
            o_skill_df.apply(parse_skill_line, axis=1)

        def finish_previous():
            match current_mode:
                case "default":
                    if class_name is not None:
                        save_class_type(class_name,class_type)
                case "skill":
                    save_n_tech(n_tech,n_tech_desc)
                    save_tech_link(class_name,n_tech["name"])
                case "passive":
                    save_n_passive(n_passif,n_passif_desc)
                    save_passive_link(class_name,n_passif["name"])
        
        for page_id in range(3,len(pdf.pages)-1):
            page = pdf.pages[page_id]
            #Check what type of page it is: Overview or a new class
            #If Overview we add their name to the search then we can skip
            # On Class, register Name, description, type, masteries, bonus, skills (tree + class skill)

            
            tables_extract = page.extract_tables()
            if (len(tables_extract)>0 and pd.DataFrame(tables_extract[0]).iloc[0,0]==CLASS_KEYWORD):
                finish_previous()
                current_mode = MODE_ENUM[0]

                pd.DataFrame(tables_extract[0]).iloc[1:,[0,2]].map(lambda x: x.replace("\n"," ")).apply(save_class_desc,axis=1)
                continue

            for line in page.extract_text().split("\n")[:-1]:

                if (line in class_dict.keys() and line not in class_list):
                    finish_previous()
                    class_name = line
                    class_list.append(line)
                    current_mode = MODE_ENUM[0]
                    class_type = CLASS_TYPE_SERIES.get(0)
                    parse_class_tables(tables_extract)
                    continue

                match_technique = re.fullmatch(TECHNIQUE_HEADER,line)
                if (match_technique is not None):
                    finish_previous()
                    n_tech = match_technique.groupdict()
                    n_tech_desc=[]
                    current_mode = MODE_ENUM[2]
                    continue

                match_passive = re.fullmatch(PASSIVE_HEADER,line)
                if (match_passive is not None):
                    finish_previous()
                    n_passif = match_passive.groupdict()
                    n_passif_desc=[n_passif.pop("descriptionfl")]
                    current_mode = MODE_ENUM[1]
                    continue

                match_type_line = re.fullmatch(TYPE_HEADER,line)
                if (match_type_line is not None):
                    match_type = CLASS_TYPE_SERIES.map(lambda x : x in line)
                    class_type = CLASS_TYPE_SERIES[match_type].values[0]
                    continue

                match current_mode:
                    case "skill":
                        n_tech_desc.append(line)
                    case "passive":
                        n_passif_desc.append(line)

            

            
        finish_previous()

    #Verifications and error handling
    query_check = f"match (o:OrdinarySkill) where o.name in {oskill_list} return o.name"
    
    o_skill = pd.Series(oskill_list)
    check_skills = get_session().run(query_check).value()
    o_skill_unknown = o_skill[o_skill.isin(check_skills)==False]
    print("Skill not present in database:\n",o_skill_unknown)
    o_skill = o_skill[o_skill.isin(check_skills)]
   
    o_skill_ids = o_skill.map(to_id)
    o_skill_id_duplicated = o_skill_ids[o_skill_ids.duplicated()]
    o_skill_duplicated = o_skill[o_skill_ids.duplicated(keep=False)]
    print("Duplicated elements in Ordinary Skills :\n",o_skill_duplicated)
    o_skill_id_invalid = o_skill_ids[o_skill_ids.str.match(r"^\w+$") == False]
    print("Id not managed well in Ordinary Skills :\n",o_skill_id_invalid)

    n_o_skill = o_skill[o_skill_ids.duplicated(keep=False)==False]
    oskill_list = n_o_skill.to_list()

    o_skill_id_affected = pd.concat([o_skill_unknown.apply(to_id),o_skill_id_duplicated,o_skill_id_invalid],verify_integrity=True)

    class_oskill_df = pd.DataFrame(class_oskill_list)
    class_oskill_df.drop_duplicates(inplace=True)
    class_oskill_affected = class_oskill_df["skill"].isin(o_skill_id_affected)
    print("Class affected by the removal of contaminated Ordinary Skills :\n",class_oskill_df[class_oskill_affected]["class"])
    class_oskill_list = class_oskill_df[class_oskill_affected==False].T.to_dict().values()

    tech_linkage_df = pd.DataFrame(tech_linkage)
    tech_linkage_df.drop_duplicates(inplace=True)
    tech_linkage_affected = tech_linkage_df["from"].isin(o_skill_id_affected) | tech_linkage_df["to"].isin(o_skill_id_affected)
    print("Skill affected LOG TODO")
    tech_linkage = tech_linkage_df[tech_linkage_affected==False].T.to_dict().values()
    
    
    
    
  
        
    query_select_classes = f"MATCH {' MATCH '.join(map(transform_to_neo4j_class,class_list))}"

    query_select_oskills = f"MATCH {' MATCH '.join(map(transform_to_neo4j_OrdiSkill,oskill_list))}"

    query_create_class_skills = ','.join(map(transform_to_neo4j_skill,tech_list))

    query_create_linkage_class_skills = ','.join(map(transform_to_neo4j_skill_link,class_tech_list))

    query_create_passives = ','.join(map(transform_to_neo4j_passive,passive_list))

    query_create_linkage_class_passives = ','.join(map(transform_to_neo4j_passive_link,class_passive_list))

    query_create_linkage_class_oskills = ','.join(map(transform_to_neo4j_skill_link,class_oskill_list))

    query_create_skill_linkage = ','.join(map(transform_to_neo4j_skill_linkage,tech_linkage))

    query_set_class_values = ','.join(map(transform_to_neo4j_class_dict, class_dict))

    weapon_df = pd.DataFrame(class_mastery_list)

    query_create_mastery = ','.join(map(transform_to_neo4j_mastery,list(weapon_df["type"].drop_duplicates())))
    
    query_create_linkage_class_mastery = ','.join(map(transform_to_neo4j_mastery_link,class_mastery_list))


    final_query_class_skill_and_passive = query_select_classes+" CREATE "+query_create_class_skills+","+query_create_linkage_class_skills+","+query_create_passives+","+query_create_linkage_class_passives

    final_query_ordinary_skill = query_select_classes+" "+query_select_oskills +" CREATE "+query_create_linkage_class_oskills  +","+query_create_skill_linkage

    final_query_class_value = query_select_classes + " SET " + query_set_class_values


    final_query_class_mastery = query_select_classes + "CREATE "+query_create_mastery+","+query_create_linkage_class_mastery

    print("Inserting Class Skills and passives")
    get_session().run(final_query_class_skill_and_passive)
    print("Linking Ordinary Skills")
    get_session().run(final_query_ordinary_skill)
    print("Setting Class values")
    get_session().run(final_query_class_value)
    print("Inserting Class Masteries")
    get_session().run(final_query_class_mastery)

def parse_shopping_catalog():
    print("Begin parsing Shopping Catalog")

    TECHNIQUE_HEADER = r"(?P<name>.+?)\s+-\s+(?P<type>.+?)\s+-\s+((?P<energy>[\dX\+\-\*]+?) EP)?\s*(&)?\s*((?P<life>[\dX\+\-\*]+?) HP)?\s*(&)?\s*((?P<init>[\dX\+\-\*]+?) INIT)?(\s*(&)?\s*(?P<othervalue>[\dX\+\-\*]+?)\s*(?!PE|HP|INIT)(?P<otherunit>(\w+)?))*\s+-\s+(?P<slot>\d+?) SP"
    PASSIVE_HEADER = r"Passive\s+-\s+(?P<name>.+?)\s+-\s+(?P<descriptionfl>.+?)$"

    MODE_ENUM = ["Battle items","Roleplaying items","Stable","Shields","Equal weapons","Magical Weapons","WEAPON_PARSING","STRIKE_PARSING","Smithy","Elemental Spells","Neutral support spells","Enchantments"]

    object_list = []
    shield_list = []
    enchant_list = []
    weapon_dict = {}
    equal_weapon_dict = {}
    magical_weapon_dict = {}
    spell_list= []
    magical_weapon_type = []
    keyword_list = []

    def to_id(name):
            return ''.join(
                c for c in unicodedata.normalize('NFD', name.lower())
                if unicodedata.category(c) != 'Mn')\
                    .replace(' ', '')\
                    .replace("’",'')\
                    .replace('!','')\
                    .replace('(','')\
                    .replace(')','')\
                    .replace('[','')\
                    .replace(']','')\
                    .replace(':','')\
                    .replace('&','')\
                    .replace('œ', "oe")\
                    .replace('-','')\
                    .replace('?','')

    def copy_bonus_stats_in_effect_for_shield(shield_line):
        stats_desc = ("+{} DEF ".format(shield_line["DEF"]) if shield_line["DEF"]!="0" else "")+("+{} RES".format(shield_line["RES"]) if shield_line["RES"]!="0" else "")
        previous_desc = shield_line['Effect']
        if previous_desc=="-":
            previous_desc = ""
        new_desc = stats_desc+(", " if (len(stats_desc)>0) and (len(previous_desc)>0) else "")+previous_desc 
        shield_line['Effect'] = new_desc
        return shield_line


    def save_combat_object(object_line):
        object_list.append({"type":"combat",'name':object_line["Name"],'uses':object_line['Nb Us'],"effect":object_line['Effect'],"price":object_line['Price(in C)']})

    def save_roleplay_object(object_line):
        object_list.append({"type":"roleplay",'name':object_line["Name"],'uses':"-","effect":object_line['Effect'],"price":object_line['Price(in C)']})

    def save_shield(shield_line):
        shield_list.append({'name':shield_line["Name"],'def':shield_line["DEF"],'res':shield_line["RES"],'weight':shield_line["Weight"],'effect':shield_line['Effect'],'price':shield_line["Price (in C)"]})

    def save_equal_weapon(weapon_type,equal_weapon_line):
        if weapon_type not in equal_weapon_dict:
            equal_weapon_dict[weapon_type] = []
        equal_weapon_dict[weapon_type].append({'name':equal_weapon_line["Name"],'range':equal_weapon_line["Range"],'weight':equal_weapon_line["Weight"],'might':equal_weapon_line['fixed MIG'],'pre':equal_weapon_line['PRE%'],'crit':equal_weapon_line['CRIT%'],'effect':equal_weapon_line['Effect'],'dmgtype':equal_weapon_line["Dmg Type"]})

    def save_magical_weapon_type(magical_weapon_type_line):
        magical_weapon_type.append({})

    def save_weapon(weapon_type,weapon_line):
        print(weapon_line)
        if weapon_type not in weapon_dict:
            weapon_dict[weapon_type] = []
        weapon_dict[weapon_type].append({'name':weapon_line["Name"],'range':weapon_line["Range"],'weight':weapon_line["Weight"],'might':weapon_line['MIG'],'pre':weapon_line['PRE%'],'crit':weapon_line['CRIT%'],'effect':weapon_line['Effect'],'dmgtype':weapon_line["Dmg Type"],'price':weapon_line["Price (in C)"]})

    def save_magical_weapon(weapon_type,weapon_line):
        if weapon_type not in magical_weapon_dict:
            magical_weapon_dict[weapon_type] = []
        magical_weapon_dict[weapon_type].append({'name':weapon_line["Name"],'range':weapon_line["Range"],'weight':weapon_line["Weight"],'might':weapon_line['MIG'],'pre':weapon_line['PRE%'],'crit':weapon_line['CRIT%'],'aff':weapon_line['AFF%'],'effect':weapon_line['Effect'],'dmgtype':weapon_line["Dmg Type"],'price':weapon_line["Price (in C)"]})
    
    def add_spell_effects(current_effect,*args):
        n_effect = current_effect.replace(".","") if current_effect != "-" else ""
        for effect in args:
            if effect:
                n_effect = n_effect + (", " if n_effect != "" else "") + effect.replace(".","")
        return n_effect

    def save_spell(magic_line,magic_type,spell_type,magic_family,dmgtype):
        spell = {'name':magic_line["Name"],'range':magic_line["Range"],'mp':magic_line["MP"],'pre':magic_line["PRE%"],'crit':magic_line["CRIT%"],'effect':magic_line["Effect"],'price':magic_line["Price (in C)"],'type':spell_type,'element':magic_type,'family':magic_family}
        if spell_type == "Offensive":
            spell['might'] = magic_line["MIG"]
            spell['aff'] = magic_line["AFF%"]
            spell['dmgtype'] = dmgtype
        spell_list.append(spell)

    def transform_and_save_spell_df(magic_type,magic_family,dmgtype,aff,eff,spell_df):
        magic_type = magic_type.split(" ")[0]
        spell_type = spell_df.iloc[0,0].split(" ")[0]
        magic_family = magic_family.split(" ")[0]
        spell_df = spell_df.map(lambda x: x.replace('\n',' ') if x else None)
        spell_df.columns = spell_df.iloc[1,:]
        spell_df = spell_df.iloc[2:,:]

        if (spell_type == "Offensive"):
            spell_df["Effect"] = spell_df["Effect"].map(lambda x: add_spell_effects(x,aff,eff))
        spell_df.apply(lambda x:save_spell(x,magic_type,spell_type,magic_family,dmgtype),axis=1)

    def transform_to_neo4j_object(object_dict):
        values = ','.join([ f"{key}:'{object_dict[key]}'" for key in object_dict ])
        return f"(:Object:{'CombatObject' if object_dict['type']=='combat' else 'RoleplayObject'} {{{values}}})"

    def transform_to_neo4j_shield(shield_dict):
        values = ','.join([ f"{key}:'{shield_dict[key]}'" for key in shield_dict ])
        return f"(:Object:Armament:Shield{{{values},range:'1',might:'0',pre:'0',crit:'0',aff:'0',dmgtype:'BLU',type:'Shield'}})"

    def transform_to_neo4j_weapon_dict(weapon_dict):
        ret = ""
        for weapon_type in weapon_dict:
            for weapon in weapon_dict[weapon_type]:
                ret=ret+transform_to_neo4j_weapon(weapon_type,weapon)
        return ret
    
    def transform_to_neo4j_weapon(weapon_type, weapon_dict):
        values = ','.join([ f"{key}:'{weapon_dict[key]}'" for key in weapon_dict ])
        return f"(:Object:Armament:Weapon:{weapon_type} {{{values},type:'{weapon_type}'}}),"

    def transform_to_neo4j_spell(spell_dict):
        values = ','.join([ f"{key}:'{spell_dict[key]}'" for key in spell_dict ])
        return f"(:Armament:Spell:{spell_dict['type']}:{spell_dict['element']} {{{values}}})"


    

    
    with open_ressource_file(SHOPPING_CATALOG_PDF) as pdf:

        current_mode = -1
        magic_family_header = False
        magic_family=""
        

        for page_id in range(2,60):
            page = pdf.pages[page_id]

            tables_extract = page.extract_tables()
            last_line = ""
            last_table_index = 0
            print(page_id)
            for line in page.extract_text().split("\n")[:-1]:

                if line in MODE_ENUM:
                    current_mode = MODE_ENUM.index(line)
                    print(line,current_mode)

                if current_mode == 4:
                    if (line == "fixed Dmg") or (line == "Dmg"):
                        weapon = last_line
                        if weapon == "Crossbow":
                            last_table_index = last_table_index + 1
                            continue
                        df = pd.DataFrame(tables_extract[last_table_index]).map(lambda x: x.replace("-\n","-").replace(".\n",". ").replace("\n"," "))
                                                                        
                        df.columns = df.iloc[0,:]
                        df = df.iloc[1:,:]
                        df.apply(lambda x: save_equal_weapon(weapon,x),axis=1)

                        last_table_index = last_table_index + 1

                    else:
                        last_line = line

            if current_mode == 6:
                weapon = page.extract_text().split("\n")[0]
                if weapon == "Strike":
                    current_mode = 7

                    unarmed_df = pd.DataFrame(tables_extract[0]).map(lambda x: x.replace("-\n","-").replace(".\n",". ").replace("\n"," "))
                    unarmed_df.columns = unarmed_df.iloc[0,:]
                    unarmed_df = unarmed_df.iloc[1:,:]
                    unarmed_df["Price (in C)"] = 0
                    unarmed_df.apply(lambda x: save_weapon(weapon,x),axis=1)


                    weapon_df = pd.DataFrame(tables_extract[1]).map(lambda x: x.replace("-\n","-").replace(".\n",". ").replace("\n"," "))
                    weapon_df.columns = weapon_df.iloc[0,:]
                    weapon_df = weapon_df.iloc[1:,:]
                    weapon_df.apply(lambda x: save_weapon(weapon,x),axis=1)
                    continue

                weapon_df = pd.DataFrame(tables_extract[0]).map(lambda x: x.replace("-\n","-").replace(".\n",". ").replace("\n"," "))
                weapon_df.columns = weapon_df.iloc[0,:]
                weapon_df = weapon_df.iloc[1:,:]
                weapon_df.apply(lambda x: save_weapon(weapon,x),axis=1)
                    
                magical_weapon_df = pd.DataFrame(tables_extract[1]).map(lambda x: x.replace("-\n","-").replace(".\n",". ").replace("\n"," "))
                magical_weapon_df.columns = magical_weapon_df.iloc[0,:]
                magical_weapon_df = magical_weapon_df.iloc[1:,:]
                magical_weapon_df.apply(lambda x: save_magical_weapon(weapon,x),axis=1)

            if current_mode == 9:
                inc = 1 if page.extract_text().split("\n")[0] in MODE_ENUM else 0
                magic = page.extract_text().split("\n")[0+inc]
                magic_family_header = not magic_family_header
                if magic_family_header:
                    magic_family = page.extract_text().split("\n")[0+inc]
                dmgtype = re.match(r'Damage\sType\s:\s(?P<dmgtype>\w{3})',page.extract_text().split("\n")[1+inc]).groupdict()["dmgtype"]
                aff = page.extract_text().split("\n")[2+inc]
                eff_match =  re.match(r'^Effectiveness : .+$',page.extract_text().split("\n")[3+inc])
                eff = eff_match.group() if eff_match else None
                


            for table in tables_extract:
                match current_mode:
                    case 0:
                        df = pd.DataFrame(table).map(lambda x: x.replace("-\n","-").replace(".\n",". ").replace("\n",""))

                        df.columns = df.iloc[0,:]
                        df = df.iloc[1:,:]
                        df.apply(save_combat_object,axis=1)

                        print(df.shape[0])
                    case 1:
                        df = pd.DataFrame(table).map(lambda x: x.replace("-\n","-").replace(".\n",". ").replace("\n",""))

                        df.columns = df.iloc[0,:]
                        df = df.iloc[1:,:]
                        df.apply(save_roleplay_object,axis=1)

                        print(df.shape[0])
                    case 2:
                        continue
                    case 3:
                        df = pd.DataFrame(table).map(lambda x: x.replace("-\n","-").replace(".\n",". ").replace("\n"," "))
                        
                        df.columns = df.iloc[0,:]
                        df = df.iloc[1:,:]
                        df = df.apply(copy_bonus_stats_in_effect_for_shield, axis=1)
                        df.apply(save_shield,axis=1)

                    case 4:
                        continue

                    case 6: 
                        continue

                    case 7:
                        magical_weapon_df = pd.DataFrame(table).map(lambda x: x.replace("-\n","-").replace(".\n",". ").replace("\n"," "))
                        magical_weapon_df.columns = magical_weapon_df.iloc[0,:]
                        magical_weapon_df = magical_weapon_df.iloc[1:,:]
                        magical_weapon_df.apply(lambda x: save_magical_weapon("Strike",x),axis=1)

                    case 9:
                        spell_df = pd.DataFrame(table)
                        transform_and_save_spell_df(magic,magic_family,dmgtype,aff,eff,spell_df)

                    case 10:
                        spell_df = pd.DataFrame(table)
                        if (spell_df.iloc[0,0] == "Support spells"):
                            transform_and_save_spell_df("Neutral","Neutral",None,None,None,spell_df)

            if current_mode == 5:
                current_mode = 6
                continue

                        



        

    query_create_objects = 'CREATE '+','.join(map(transform_to_neo4j_object,object_list))

    query_create_armaments = 'CREATE '+transform_to_neo4j_weapon_dict(weapon_dict)+transform_to_neo4j_weapon_dict(magical_weapon_dict)+','.join(map(transform_to_neo4j_shield,shield_list))+","+','.join(map(transform_to_neo4j_spell,spell_list))

    print("Inserting objects")
    #get_session().run(query_create_objects)
    print("Inserting armaments")

    get_session().run(query_create_armaments)
    



def main():
    print("MAIN:")
    parse_class_tree()
    parse_ordinary_techniques()
    parse_class_codex()
    parse_shopping_catalog()

main()