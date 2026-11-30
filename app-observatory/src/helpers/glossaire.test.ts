import { describe, expect, test } from "vitest";
import { tableauGlossaire } from "./glossaire";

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
    expect(tableauGlossaire(PAGE)).toEqual({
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
    expect(tableauGlossaire("")).toBeUndefined();
    expect(tableauGlossaire("Seulement une introduction.")).toBeUndefined();
  });
});
