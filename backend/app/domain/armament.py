import re

TUPLE_RANGE = r"(\d)-(\d)"
TUPLE_REGEX = re.compile(TUPLE_RANGE)

MIGHT_RANGE = r"((?P<dicenum>\d+)d(?P<dicesize>\d+))?((\+(?P<positivemight>\d+))|(-(?P<negativemight>\d+)))?(\s\(max\s(?P<max>\d+)\))?"
MIGHT_REGEX = re.compile(MIGHT_RANGE)

class Might:
    def __init__(self, dice_number=0, dice_type=0, fix=0, max=0):
        self.dice_number = dice_number
        self.dice_type = dice_type
        self.fix = fix
        self.max = max

class Armament:

    def __init__(self,**params):
        print(params)
        self.name = params['name']
        self.type = params['type']
        self.range = self.parse_range(params['range'])
        self.weight = self.ensure_number(params['weight']) if ('weight' in params) else 0
        self.mp = self.ensure_number(params["mp"]) if ('mp' in params) else 0
        self.might = self.parse_might(params['might']  if ('might' in params) else "0")
        self.pre = self.ensure_number(params['pre'])
        self.crit = self.ensure_number(params['crit'])
        self.aff = self.ensure_number(params['aff']) if ('aff' in params) else 0
        self.effect = params['effect']
        self.dmgtype = params['dmgtype'] if ('dmgtype' in params) else ""
        self.price = self.ensure_number(params['price'])
        self.family = params['family'] if ('family' in params) else None
        self.element = params['element'] if ('element' in params) else None

    @staticmethod
    def ensure_number(entry:str|None):
        try:
            return int(entry)
        except:
            return 0

    @staticmethod
    def parse_range(range_str:str|None):
        match = TUPLE_REGEX.fullmatch(range_str)
        if match is not None:
            return (match.group(1),match.group(2))
        else:
            try:
                return (int(range_str),int(range_str))
            except:
                return (0,0)

    @staticmethod
    def parse_might(might_str:str):
        dice_number=0 
        dice_type=0 
        fix=0
        max=None

        print(might_str)
        try:
            match_dict = MIGHT_REGEX.fullmatch(might_str).groupdict()
            dice_number = int(match_dict["dicenum"])
            dice_type = int(match_dict["dicesize"])
            if match_dict["positivemight"]:
                fix = int(match_dict["positivemight"])
            elif match_dict["negativemight"]:
                fix = -int(match_dict["negativemight"])
            if match_dict["max"]:
                max = int(match_dict["max"])
        finally:
            return Might(dice_number, dice_type, fix, max)

