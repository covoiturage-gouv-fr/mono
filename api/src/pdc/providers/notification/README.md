# Notification

Tous les e-mails transactionnels passent par `BrevoMailer` (`MailerInterfaceResolver`) : `send({ template, to, params })` poste `templateId`, destinataire et `params` à l'API Brevo (`POST /v3/smtp/email`). Le contenu, l'objet et l'expéditeur vivent dans le template Brevo. Dans le template, lire les paramètres avec `{{ params.<clé> }}`.

En production et démo (`NODE_ENV` ou `APP_ENV`), l'API refuse de démarrer si `BREVO_API_KEY` ou l'un des 5 IDs de template manque (le message liste les noms des variables).

Hors production/démo, sans `BREVO_API_KEY` (ou sans ID pour le template), rien n'est envoyé : le message est journalisé (clés des paramètres seulement) et gardé dans `BrevoMailer.outbox` pour les tests.

## Variables d'environnement

| Variable | Template |
| --- | --- |
| `BREVO_API_KEY` | Clé API (obligatoire pour envoyer) |
| `BREVO_API_URL` | Endpoint (défaut `https://api.brevo.com/v3/smtp/email`) |
| `BREVO_TEMPLATE_WELCOME` | `welcome` (repli : `BREVO_WELCOME_TEMPLATE_ID`) |
| `BREVO_TEMPLATE_PURGE_WARNING` | `purgeWarning` |
| `BREVO_TEMPLATE_EXPORT_SUCCESS` | `exportSuccess` |
| `BREVO_TEMPLATE_EXPORT_ERROR` | `exportError` |
| `BREVO_TEMPLATE_EXPORT_SUPPORT` | `exportSupport` |

Pied de page commun des anciens e-mails (à reprendre dans chaque template) : « Registre de preuve de covoiturage - https://covoiturage.beta.gouv.fr », « Un service fourni grâce au soutien financier de l'ADEME, puis de la DGITM et à l'appui stratégique et opérationnel de la DINUM. », contact@covoiturage.beta.gouv.fr, 20 avenue de Ségur, 75007 Paris.

## welcome

Création d'un utilisateur (`CreateUserAction`). Destinataire : l'adresse du compte.

| Paramètre | Contenu |
| --- | --- |
| `email` | adresse du compte |
| `siret` | SIRET de connexion (chaîne vide si aucun) |
| `login_url` | URL du front (`APP_APP_URL`) : lien du bouton, jamais d'URL en dur |

Objet : « Confirmation de la création de votre compte utilisateur sur l'espace partenaire ». Bouton : « Je me connecte avec ProConnect ». Texte :

> Un compte utilisateur vient d'être créé pour vous sur l'espace partenaire du Registre de preuve de covoiturage.
> SIRET de connexion fourni : {{ params.siret }} (seulement si renseigné)
> Adresse e-mail du compte : {{ params.email }}
>
> Connectez-vous avec ProConnect en utilisant cette adresse e-mail. Documentation : https://doc.covoiturage.beta.gouv.fr/nos-services/le-registre-de-preuve-de-covoiturage/comment-fonctionne-lespace-partenaire/ouvrir-son-compte

## purgeWarning

Avertissement avant suppression d'un compte inactif (`dashboard:purge-inactive-users`).

| Paramètre | Contenu |
| --- | --- |
| `fullname` | prénom et nom (à défaut l'adresse e-mail) |
| `login_url` | URL de reconnexion (`--app-url` ou `APP_APP_URL`) |

Objet : « Votre compte Registre de preuve de covoiturage va être supprimé ». Titre : « Votre compte va être supprimé ». Bouton : « Je me connecte au RPC ». Texte :

> Bonjour {{ params.fullname }},
>
> Nous avons remarqué que vous n'avez pas utilisé votre compte Registre de preuve de covoiturage depuis plus d'un an. Pour rappel, celui-ci vous donne accès à votre espace partenaire pour effectuer des exports de données ou consulter une campagne d'incitations financières.
>
> Conformément à notre politique de confidentialité et aux exigences du Règlement Général sur la Protection des Données (RGPD), nous tenons à vous informer que votre compte sera automatiquement supprimé dans 7 jours si aucune activité n'est détectée d'ici là.
>
> Si vous souhaitez conserver votre compte et l'accès à votre espace partenaire, reconnectez-vous en cliquant sur le bouton ci-dessous.
>
> En cas de suppression, toutes vos données personnelles seront définitivement effacées du Registre de preuve de covoiturage. Vous ne serez pas supprimé des newsletters auxquelles vous avez pu vous inscrire.

## exportSuccess

Export prêt (`CompleteAction`). Destinataire : le créateur de l'export.

| Paramètre | Contenu |
| --- | --- |
| `fullname` | nom du créateur |
| `exports_url` | `<APP_APP_URL>/activite/export/` |

Objet : « Export des données ». Titre : « Export des données ». Bouton : « Voir mes exports ». Texte :

> Bonjour {{ params.fullname }},
>
> Votre export des trajets est disponible. Retrouvez-le dans la liste de vos exports en cliquant sur le bouton ci-dessous (lien : {{ params.exports_url }}).
>
> Les données sont au format CSV compressé dans un fichier ZIP.

## exportError

Échec d'export (`FailAction`). Destinataire : le créateur de l'export.

| Paramètre | Contenu |
| --- | --- |
| `fullname` | nom du créateur |
| `support_email` | adresse du support technique (`technique@covoiturage.beta.gouv.fr`) |

Objet : « Erreur d'export des données ». Titre : « Erreur d'export des données ». Texte :

> Bonjour {{ params.fullname }},
>
> Une erreur s'est produite lors de l'export des données. L'équipe technique du Registre de preuve de covoiturage a été notifiée.
>
> Nous vous invitons à relancer un export ultérieurement ou nous contacter par mail : {{ params.support_email }}

## exportSupport

Notification du support technique (`FailAction`). Destinataire : le support (`config/contacts.ts`).

| Paramètre | Contenu |
| --- | --- |
| `export_id` | identifiant de l'export (nombre) |
| `uuid` | UUID de l'export |
| `target` | cible de l'export |
| `status` | statut de l'export |
| `error` | message d'erreur |

Objet : « Erreur d'export ». Titre : « Erreur d'export des données ». Texte :

> Une erreur s'est produite lors de l'export des données.
>
> _id: {{ params.export_id }}
> uuid: {{ params.uuid }}
> target: {{ params.target }}
> status: {{ params.status }}
> error: {{ params.error }}
