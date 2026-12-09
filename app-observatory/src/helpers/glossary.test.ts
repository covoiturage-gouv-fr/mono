import { describe, expect, test } from "vitest";
import { glossaryTable } from "./glossary";

const PAGE = `Ce document présente les méthodes de calcul utilisées pour les indicateurs de l'observatoire.

## Trajets réalisés

- Unité : trajets réalisés
- Définition : Un trajet correspond à un couple passager / conducteur.

## Passagers transportés

- Unité : nombre de personne(s) transporté(s)
- Un passager transporté est une personne ayant réalisé un trajet sans conduire.

## Type d'incitateur

- Unité : part de trajets
- Définition : Répartition des types de financeurs :
-  "collectivité", trajets incités par les collectivités ;
-  "opérateur", trajets incités par les plateformes.
`;

describe("tableauGlossaire", () => {
  test("une ligne par section de la page glossaire du CMS, sans l'introduction ni l'unité", () => {
    expect(glossaryTable(PAGE)).toEqual({
      headers: ["Indicateur", "Définition"],
      rows: [
        ["Trajets réalisés", "Un trajet correspond à un couple passager / conducteur."],
        [
          "Passagers transportés",
          "Un passager transporté est une personne ayant réalisé un trajet sans conduire.",
        ],
        [
          "Type d'incitateur",
          "Répartition des types de financeurs : \"collectivité\", trajets incités par les collectivités ; \"opérateur\", trajets incités par les plateformes.",
        ],
      ],
    });
  });

  test("page vide : pas de tableau", () => {
    expect(glossaryTable("")).toBeUndefined();
    expect(glossaryTable("Seulement une introduction.")).toBeUndefined();
  });
});
