"""
Messages HTML selon le type d'utilisateur
SPDX-License-Identifier: LGPL-3.0-or-later
"""

USER_TYPE_CLIENT = 1
USER_TYPE_EMPLOYEE = 2
USER_TYPE_MANAGER = 3

WELCOME_MESSAGES = {
    USER_TYPE_CLIENT: (
        "Merci d'avoir visité notre magasin. Si vous avez des questions "
        "ou des problèmes concernant votre achat, n'hésitez pas à nous contacter."
    ),
    USER_TYPE_EMPLOYEE: "Salut et bienvenue dans l'équipe !",
    USER_TYPE_MANAGER: (
        "Bienvenue dans l'équipe de direction ! Nous sommes ravis de vous compter parmi nous."
    ),
}

GOODBYE_MESSAGES = {
    USER_TYPE_CLIENT: (
        "Nous supprimons votre compte à votre demande. Merci d'avoir été client "
        "de notre magasin. Si jamais vous voulez créer un nouveau compte, "
        "n'hésitez pas à nous contacter."
    ),
    USER_TYPE_EMPLOYEE: (
        "Merci pour votre contribution à l'équipe. Bonne continuation !"
    ),
    USER_TYPE_MANAGER: (
        "Merci pour votre leadership au Magasin du Coin. Nous vous souhaitons le meilleur pour la suite."
    ),
}


def resolve_message(messages: dict, user_type_id) -> str:
    """Retourne le message pour le type donné, défaut = Client."""
    try:
        type_id = int(user_type_id) if user_type_id is not None else USER_TYPE_CLIENT
    except (TypeError, ValueError):
        type_id = USER_TYPE_CLIENT
    return messages.get(type_id, messages[USER_TYPE_CLIENT])
