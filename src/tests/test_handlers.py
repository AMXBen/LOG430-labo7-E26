"""
Tests for Coolriel
SPDX - License - Identifier: LGPL - 3.0 - or -later
Auteurs : Gabriel C. Ullmann, Fabio Petrillo, 2025
"""
from datetime import datetime
from os.path import exists
from handlers.user_created_handler import UserCreatedHandler
from handlers.user_deleted_handler import UserDeletedHandler


def test_user_created_handler():
    user_creation = UserCreatedHandler()
    mock_event = {
        "id": 998,
        "name": 'Joanne Test',
        "email": 'joannetest@example.com',
        "user_type_id": 1,
        "datetime": str(datetime.now())
    }
    user_creation.handle(mock_event)
    file_exists = exists("output/welcome_998.html")
    assert file_exists == True
    with open("output/welcome_998.html", encoding="utf-8") as f:
        html = f.read()
    assert "Merci d'avoir visité notre magasin" in html


def test_user_created_handler_employee():
    user_creation = UserCreatedHandler()
    mock_event = {
        "id": 997,
        "name": 'Emp Test',
        "email": 'emptest@example.com',
        "user_type_id": 2,
        "datetime": str(datetime.now())
    }
    user_creation.handle(mock_event)
    with open("output/welcome_997.html", encoding="utf-8") as f:
        html = f.read()
    assert "Salut et bienvenue dans l'équipe !" in html


def test_user_deleted_handler():
    user_deletion = UserDeletedHandler()
    mock_event = {
        "id": 999,
        "name": 'Joe Test',
        "email": 'joetest@example.com',
        "user_type_id": 2,
        "datetime": str(datetime.now())
    }
    user_deletion.handle(mock_event)
    file_exists = exists("output/goodbye_999.html")
    assert file_exists == True
    with open("output/goodbye_999.html", encoding="utf-8") as f:
        html = f.read()
    assert "Merci pour votre contribution à l'équipe" in html
