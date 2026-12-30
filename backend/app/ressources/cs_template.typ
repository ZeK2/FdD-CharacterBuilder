
// -------------------------- Header a modifier pour chaque personnage --------------------------

//exemple:
// #let name = "Nom"
// #let class = "Classe"
// #let level = "Niveau 20"


// // Caractéristiques de combat
// #let hp = 1 + 5
// #let str = 2
// #let mag = 3
// #let def = 4
// #let res = 5
// #let dex = 6
// #let agi = 7
// #let luc = 8

// #let con = 9
// #let init = 10
// #let esc = 11
// #let mov = 12
// #let mp = 13

// // Traits

// #let age = "[] ans"
// #let height = "[] m"
// #let weight = "[] kg"
// #let eyes = "Rouge"
// #let skin = "Blanche"
// #let hair = "Bleus"

// #let weapons = (
//   (name:"A",range:"1",weight:"1",might:"1d10+6",pre:"60",crit:"20",aff:"0",effect:"[letal]"),
// )
// #let off_spells = ((name:"A",range:"1",mp:"1",might:"1d10+6",pre:"60",crit:"20",aff:"0",effect:"[letal]"),)
// #let sup_spells = ((name:"A",range:"1",mp:"1",pre:"60",crit:"20",effect:"[letal]"),)
// #let passives = (
//   (name: "A", desc: "A*"),
// )
// #let skills = ((name: "A",type:"Action Bonus",cost:"2 PE",desc: "A*"),)

// Caractéristiques sociales
#let type = "Infanterie"
#let origine = "Humain"
#let aff = "Fire"

#let théorie = 13
#let pratique = 14
#let instinct = 15
#let aplomb = 16
#let éloquence = 17
#let influence = 18
#let investigation = 19

// Couleur du background du perso
#let color_char = "ebc6c6"

// Design de fiche alternative
// - A activer (décommenter) pour avoir un design alternatif de la fiche qui ajoute des couleurs de fond, de bordure, etc.
// - A laisser désactivé (laisser en commentaire) si vous voulez minimiser les ressources utilisées par votre imprimante

// #set page(fill: rgb("E5C4AC"))
// #set table(stroke: rgb("5E4027"), fill: rgb(color_char))
// #set box(stroke: rgb("5E4027"), fill: rgb(color_char))
// #set text(fill: rgb("3F2816"))

// Based on a CV template made by @toyhugs on Discord
// Modifications and repurpose made by @xoraki_rkd on Discord

#set page(paper: "a4", flipped: true)
#set page(margin: (x: 30pt, y: 30pt))
#set text(font: "Centaur MT Std", lang: "fr", size: 10pt)
#set document(author: "XoRa", date: datetime.today(), keywords: ("Fiche Perso","Template", "Aperçu", "Section Combat"), title: "Fiche_Perso_FdD")
// --------------------------------------- Page 1 - Aperçu ---------------------------------------

// Nom & Classe

#place(
  top,
  text(size: 25pt,weight: 400)[#name - #class - #level]
)

// Titre de la page - Aperçu

#place(
  top + right,
  text(size: 25pt,weight: 400)[Aperçu]
)

// Traits

#place(
  dx : 34%, dy : 8%,
  table(
    columns : (10%, 10%),
    align: center + horizon,
    inset: 7pt,

    [Origine], [#origine],
    [Âge], [#age],
    [Taille], [#height],
    [Poids], [#weight],
    [Yeux], [#eyes],
    [Peau], [#skin],
    [Cheveux], [#hair],
  )
)


// Affinité / Personnalité / Contexte

#place(
  left, dy : 74%,
  table(
    columns : (7%, 8%, 9%, 30%),
    rows : (4.5%, 22.2%),
    align: center + horizon,
    inset: 10pt,
    
    [#text(size: 12pt)[Affinité]], [], [#text(size: 12pt)[Personnalité]], [/* Mots clés */],
      
    table.cell(colspan: 1)[#text(size: 12pt)[Contexte]],
    table.cell(colspan: 3)[],
    
  )
)

// Style de jeu

#place(
  right, dy : 74%,
  table(
    columns : (6%, 36%),
    rows : (4.5%, 22.2%),
    align: center + horizon,
    inset: 10pt,


    table.cell(rowspan: 2)[#text(size: 12pt)[Style de jeu]], [/* Mots clés du style de jeu (sur le visual guide)*/],
    [/* Style de jeu en détail */],
    
  )
)

// Grande image du perso

#place(dy : 20%,
    [#box(fill: rgb("#cdcdcd"),
    height: 50%,
    width: 30%,
    radius: (bottom : 15%),
    stroke: 2pt,

    place(center, dy : 93%, text(size: 14pt)[Name by Artist])
  )])

#place(
  dy: 8%,
  [#box(
      fill: rgb(color_char),
      height: 55%,
      width: 30%,
      radius: (top : 15%),
      stroke: 2pt,
      
      )
      // image("ressources/Micaiah_Light_Sage_by_kiyuu.png", width: 100%), clip: true)
  ]
)




// Caractéristiques

#place(
  dx : 34%, dy : 33%,
  table(
    columns : (5%,5%, 5%, 5%),
    rows : (auto, auto, 4%),
    align: center + horizon,
    inset: 10pt,
    table.header(table.cell(colspan: 4)[#text(size: 12pt)[Caractéristiques]]),

    table.cell(colspan: 2)[#text(size: 12pt, fill: red)[Combat]], table.cell(colspan: 2)[#text(size: 12pt, fill: blue)[Social]],
    
    [#text(size: 10pt)[FOR]], [#text(size: 10pt)[#str]],
    [#text(size: 10pt)[THE]], [#text(size: 10pt)[#théorie]],
    
    [#text(size: 10pt)[MAG]], [#text(size: 10pt)[#mag]],
    [#text(size: 10pt)[PRA]], [#text(size: 10pt)[#pratique]],
    
    [#text(size: 10pt)[DEF]], [#text(size: 10pt)[#def]],
    [#text(size: 10pt)[INS]], [#text(size: 10pt)[#instinct]],
    
    [#text(size: 10pt)[RES]], [#text(size: 10pt)[#res]],
    [#text(size: 10pt)[APL]], [#text(size: 10pt)[#aplomb]],
    
    [#text(size: 10pt)[DEX]], [#text(size: 10pt)[#dex]],
    [#text(size: 10pt)[ELO]], [#text(size: 10pt)[#éloquence]],

    [#text(size: 10pt)[AGI]], [#text(size: 10pt)[#agi]],
    [#text(size: 10pt)[INF]], [#text(size: 10pt)[#influence]],

    [#text(size: 10pt)[CHA]], [#text(size: 10pt)[#luc]],
    [#text(size: 10pt)[INV]], [#text(size: 10pt)[#investigation]],
    
  )
)

// Inventaire

#place(
  right, dy : 8%,
  table(
    columns : (8%, 6%, 28%),
    align: center + horizon,
    inset: 10pt,
    table.header(table.cell(colspan: 3)[#text(size: 12pt)[Inventaire]]),

    [Nom], [Nb Ut], [Effet],
    
    [a], [], [],
    
    [a], [], [],
    
    [a], [], [],
    
    [a], [], [],
    
    [a], [], [],
    
  )
)


// Enchantements

#place(
  right, dy : 45%,
  table(
    columns : (10%,32%),
    rows : (auto, auto, auto, 5%, 4%),
    align: center + horizon,
    inset: 9pt,
    table.header(table.cell(colspan: 2)[#text(size: 12pt)[Enchantements]]),

    [Nom], [Effet],

    /* Gratuit pour toutes les personnages joueurs */
    [#text(fill:gray)[Points de Vie 1 & In extremis 1]], [#text(fill:gray)[PV+5 & Si un ennemi attaque l'unité et qu'elle a au moins 100% de ses PV, elle survit au combat avec au minimum 1 PV.]],

    /* Enchantements spécifiques au personnage */
    [], [],
    
    [], [],
    
  )
)




// ------------------------------------ Page 2 - Section Combat ------------------------------------

#pagebreak()

#place(
  top,
  text(size: 25pt,weight: 400)[#name - #class - #level]
)

#place(
  top + right,
  text(size: 25pt,weight: 400)[Section Combat]
)

// Image

#place(
  dy: 8%,[
    #box(
      fill: rgb(color_char),
      height: 30%,
      width: 21%,
      radius: 100%,
      clip: true,
      stroke: 2pt,
      
     
    )
    ]
)

// PV & PE

// Old
// #place(
//   left, dy : 41%,
//   table(
//     columns : (7%,7%, 7%),
//     align: center + horizon,
//     inset: 10pt,

//     [#text(size: 16pt, fill: olive)[PV]], [], [#text(size: 16pt)[#hp]],
//     [#text(size: 16pt, fill: purple)[PE]], [], [#text(size: 16pt)[6]],
//   )
// )



// PV
#place(
  dx : 4%, dy : 39.5%,
  text(size: 12pt)[PV]
)
#place(
  dx : 7.5%, dy : 49.5%,
  text(size: 20pt)[/#hp]
)

// PE
#place(
  dx : 15.5%, dy : 39.5%,
  text(size: 12pt)[PE]
)

#place(
  dx : 18%, dy : 49.5%,
  text(size: 20pt)[/6]
)


// Old Type d'unité
// #place(
//   left, dy : 56.5%,
//   table(
//     columns : (10%,11%),
//     align: center + horizon,
//     inset: 10pt,
    
//     [#text(size: 16pt)[Type]], [#text(size: 16pt, fill: olive)[#type]],
//     // Infanterie : olive - Blindée : blue - Montée : orange - Bestial : red
    
//   )
// )
// 

// Type d'unité
#place(
  dx : 2.5%, dy : 54.5%,
  text(size: 12pt)[#type]
)
// #place(
//   left, dy : 59.5%,
//   text(size: 20pt)[#type]
// )


// Initiative
#place(
  dx : 14.5%, dy : 54.5%,
  text(size: 12pt)[INIT]
)
#place(
  dx : 14.5%, dy : 61%,
  text(size: 25pt)[#init]
)
// #place(
//   dx : 18.7%, dy : 64.5%,
//   text(size: 12pt)[INIT]
// )



// Caractéristiques

// Old
// #place(
//   left, dy : 65.5%,
//   table(
//     columns : (5%,6%, 5%, 5%),
//     align: center + horizon,
//     inset: 10pt,

//     table.header(table.cell(colspan: 4)[#text(fill: red, size:14pt)[Caractéristiques]]),
    
//     [FOR], [#str], [CON], [#con],
//     [MAG], [#mag], [INIT], [#init],

//     [DEF], [#def], [ESQ],[#esc],
//     [RES] , [#res], [MOV], [#mov],

//     [DEX],[#dex], table.cell(rowspan: 3, colspan: 2, fill: gray)[#text(size:14pt)[-]],
//     [AGI], [#agi], 

//     [CHA], [#luc],
//   )
// )


#place(
  left + bottom,
  table(
    columns : (5%, 6%, 5%, 5%),
    align: center + horizon,
    inset: 12pt,

    table.header(table.cell(colspan: 4)[#text(fill: red, size:15pt)[Caractéristiques]]),
    


    [#text(size:12pt)[FOR]], [#text(size:12pt)[#str]], [#text(size:12pt)[DEF]], [#text(size:12pt)[#def]], 
    [#text(size:12pt)[MAG]], [#text(size:12pt)[#mag]], [#text(size:12pt)[RES]] , [#text(size:12pt)[#res]], 

    [#text(size:12pt)[DEX]],[#text(size:12pt)[#dex]], [#text(size:12pt)[AGI]], [#text(size:12pt)[#agi]], 
    [#text(size:12pt)[CHA]], [#text(size:12pt)[#luc]], [#text(size:12pt)[MOV]], [#text(size:12pt)[#mov]],

    [#text(size:12pt)[CON]], [#text(size:12pt)[#con]], [#text(size:12pt)[ESQ]],[#text(size:12pt)[#esc]],

  )
)




// Armes

#place(
  right, dy : 8%,
  table(
    columns : (8%, 6%, 6%, 8%, 6%, 6%, 6%, 28%),
    // rows: (auto, auto, 10%, 10%, 18.5%, 20%, 20%),
    align: center + horizon,
    inset: 9pt,
    table.header(table.cell(colspan: 8)[#text(size: 16pt)[Armes]],
    [Nom], [Portée], [Poids], [Puissance], [Précision], [Critiques], [Affliction], [Effet]),

    ..weapons.map(w => (
      [#w.name], [#w.range], [#w.weight], [#w.might],
      [#w.pre], [#w.crit], [#w.aff], [#w.effect],
    )).flatten(),
    // Lignes vides pour compléter le tableau
    ..([],) * 8,
    
  )
)

// Sort Offensifs

#place(
  right, dy : 28%,
  table(
    columns : (8%, 6%, 6%, 8%, 6%, 6%, 6%, 28%),
    // rows: (auto, auto, 10%, 10%, 18.5%, 20%, 20%),
    align: center + horizon,
    inset: 9pt,
    table.header(table.cell(colspan: 8)[#text(size: 16pt)[Sort Offensifs]],
    [Nom], [Portée], [MP], [Puissance], [Précision], [Critiques], [Affliction], [Effet]),

    ..off_spells.map(w => (
      [#w.name], [#w.range], [#w.mp], [#w.might],
      [#w.pre], [#w.crit], [#w.aff], [#w.effect],
    )).flatten(),
    // Lignes vides pour compléter le tableau
    ..([],) * 8,
    
  )
)

// Sorts de soutien

#place(
  right, dy : 48%,
  table(
    columns : (8%, 6%, 6%, 8%, 6%, 40%),
    // rows: (auto, auto, 10%, 10%, 18.5%, 20%, 20%),
    align: center + horizon,
    inset: 9pt,
    table.header(table.cell(colspan: 6)[#text(size: 16pt)[Sorts de soutien]],
    [Nom], [Portée], [Poids], [Coût en PV], [Précision], [Effet]),

    ..sup_spells.map(w => (
      [#w.name], [#w.range], [#w.mp], [#w.pre], [#w.crit], [#w.effect],
    )).flatten(),
    // Lignes vides pour compléter le tableau
    ..([],) * 6,
    
  )
)



// Techniques

#place(
   right + bottom,
    table(
    columns : (74%),
    rows : (30%),
    align: left + horizon,
    inset: 10pt,
  

    passives.map(p => [
      #emph(text(weight: "bold", fill: navy)[Passif - #p.name]) - #p.desc


    ]).join(),

    skills.map(s => [
      #emph(text(weight: "bold", fill: rgb("#dbc430"))[#s.name]) - #emph(text(fill : olive)[#s.type]) - #emph(text(fill : rgb("EBB70E"))[#s.cost]) 
      #s.desc
      

    ]).join(),


  )
)


