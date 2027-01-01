"""The tables and the groups of the common vocabulary: whole, folded, and closed to whoever reads them."""

from __future__ import annotations

import ast
import datetime
import subprocess
import sys
from pathlib import Path
from types import MappingProxyType

import pytest

import cogno_homeo
from cogno_homeo.vocabulary import counting, courtesy, dates, names, switches
from cogno_homeo.vocabulary.counting import NUMBER_WORDS
from cogno_homeo.vocabulary.dates import MONTH_NAMES, MONTHS, MONTHS_AFTER_DE, WEEKDAY_CODES, WEEKDAY_NAMES, WEEKDAYS
from cogno_homeo.vocabulary.text import fold

LANGUAGES = {"pt", "en", "es"}
PACKAGE = Path(cogno_homeo.__file__).parent
FILES = sorted((PACKAGE / "vocabulary").glob("*.py"))

TABLES = {f"{module.__name__.rpartition('.')[2]}.{name}": getattr(module, name)
          for module in (counting, courtesy, dates, names, switches) for name in module.__all__
          if not callable(getattr(module, name))}
GROUPS = {name: table for name, table in TABLES.items() if isinstance(table, frozenset)}

#: Every group, word by word. A word that joins, leaves or changes group changes what every reader of that
#: group answers, so it changes here too.
WORDS = {
    "names.OF_PT": "da das de do dos", "names.IN_PT": "em na no", "names.AND_PT": "e",
    "names.OF_EN": "of", "names.AND_EN": "and", "names.OF_ES": "de del", "names.AND_ES": "y",
    "names.THE_PT": "a as o os", "names.A_PT": "um uma", "names.A_PLURAL_PT": "umas uns",
    "names.THE_EN": "the", "names.A_EN": "a an", "names.THE_ES": "la las los",
    "courtesy.GREETING_PT": "oi ola", "courtesy.GREETING_CASUAL_PT": "oie opa",
    "courtesy.GREETING_EN": "hello hey hi", "courtesy.GREETING_ES": "hola",
    "courtesy.GOOD_PT": "boa bom", "courtesy.GOOD_EN": "good", "courtesy.GOOD_ES": "buenas buenos",
    "courtesy.TIME_OF_DAY_PT": "dia noite tarde", "courtesy.TIME_OF_DAY_EN": "afternoon evening morning",
    "courtesy.TIME_OF_DAY_ES": "dias noches tardes", "courtesy.TIMES_OF_DAY_PT": "boas bons dias noites tardes",
    "courtesy.THANKS_PT": "obrigada obrigado", "courtesy.THANKS_PLURAL_PT": "obrigadas obrigados",
    "courtesy.THANKS_FORMAL_PT": "grata grato", "courtesy.THANKS_CASUAL_PT": "valeu vlw",
    "courtesy.THANKS_EN": "thank thanks", "courtesy.THANKS_ES": "gracias",
    "courtesy.GOODBYE_PT": "ate tchau", "courtesy.GOODBYE_HUGS_PT": "abraco abracos",
    "courtesy.GOODBYE_KISSES_PT": "beijo beijos", "courtesy.GOODBYE_FORMAL_PT": "atenciosamente cordialmente",
    "courtesy.GOODBYE_EN": "regards", "courtesy.GOODBYE_ES": "saludos",
    "courtesy.AGREEMENT_PT": "beleza blz certo ok okay",
    "courtesy.PRAISE_PT": "excelente otima otimo", "courtesy.PRAISE_CASUAL_PT": "legal perfeito show",
    "switches.ON": "1 on true yes", "switches.OFF": "0 false no off",
}


def read(table: object, path: str) -> "list[tuple[str, object]]":
    """The table and every table inside it."""
    if not isinstance(table, MappingProxyType):
        return [(path, table)]
    return [(path, table), *(found for key, value in table.items() for found in read(value, f"{path}[{key}]"))]


# ── the package ──────────────────────────────────────────────────────────────────────────────


def test_the_kernel_does_not_load_the_vocabulary():
    code = "import sys, cogno_homeo; print([name for name in sys.modules if 'vocabulary' in name])"
    ran = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, cwd=PACKAGE.parent, check=True)
    assert ran.stdout.strip() == "[]"


def test_it_stands_on_pure_modules_of_the_standard_library():
    """No log, no clock, no environment, no file: nothing that could do it is imported, nor called."""
    pure = {"__future__", "math", "re", "types", "typing", "unicodedata"}
    assert len(FILES) == 10
    for path in FILES:
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            imported = [alias.name for alias in node.names] if isinstance(node, ast.Import) else (
                [node.module or ""] if isinstance(node, ast.ImportFrom) else [])
            assert all(name in pure or name.startswith("cogno_homeo.vocabulary.") for name in imported), path.name
            assert not (isinstance(node, ast.Name) and node.id in {"open", "print", "input", "exec", "eval"}), path.name


# ── the shape of every table ─────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("name", TABLES)
def test_no_table_can_be_changed(name):
    for path, table in read(TABLES[name], name):
        assert isinstance(table, (MappingProxyType, frozenset, tuple, int)), path
        if isinstance(table, MappingProxyType):
            with pytest.raises(TypeError):
                table["another"] = 1  # type: ignore[index]
        elif isinstance(table, tuple):
            assert all(isinstance(item, str) for item in table), path


@pytest.mark.parametrize("name", TABLES)
def test_every_word_to_look_up_is_its_own_fold(name):
    for path, table in read(TABLES[name], name):
        words = set() if isinstance(table, (tuple, int)) else set(table)
        assert {word for word in words if fold(word) != word} == set(), path


def test_every_group_is_the_words_it_was_agreed_to_be():
    assert {name: " ".join(sorted(group)) for name, group in GROUPS.items()} == WORDS


def test_two_groups_of_one_language_and_one_module_share_no_word():
    """A word in two groups is one that a reader cannot leave out by leaving a group."""
    for name, group in GROUPS.items():
        module, language = name.partition(".")[0], name.rpartition("_")[2]
        for other, words in GROUPS.items():
            if other != name and other.startswith(f"{module}.") and other.endswith(f"_{language}"):
                assert not group & words, (name, other)


def test_the_particles_and_the_articles_by_language_are_the_groups():
    for table in (names.PARTICLES, names.ARTICLES):
        assert set(table) == LANGUAGES
    listed = [group for table in (names.PARTICLES, names.ARTICLES) for by in table.values() for group in by.values()]
    groups = [group for name, group in GROUPS.items() if name.startswith("names.")]
    assert sorted(map(sorted, listed)) == sorted(map(sorted, groups))
    for constant, by_language in (("OF", names.PARTICLES), ("AND", names.PARTICLES), ("THE", names.ARTICLES)):
        for language, table in by_language.items():
            assert table[constant.lower()] is getattr(names, f"{constant}_{language.upper()}")
    assert names.PARTICLES["pt"]["in"] is names.IN_PT
    assert (names.ARTICLES["pt"]["a"], names.ARTICLES["pt"]["a_plural"]) == (names.A_PT, names.A_PLURAL_PT)
    assert names.ARTICLES["en"]["a"] is names.A_EN


def test_a_word_that_says_yes_is_in_no_courtesy():
    said = frozenset().union(*(group for name, group in GROUPS.items() if name.startswith("courtesy.")))
    assert not said & {"sim", "si", "yes", "claro", "isso", "nao", "no", "pode"}


# ── titles ───────────────────────────────────────────────────────────────────────────────────


def test_what_a_title_says_and_its_gender():
    said: "dict[tuple[str, str], str]" = {}
    for title, meaning in names.TITLES.items():
        said[meaning] = f"{said.get(meaning, '')} {title}".strip()
    assert {meaning: " ".join(sorted(words.split())) for meaning, words in said.items()} == {
        ("professor", "m"): "prof prof.o professor", ("professor", "f"): "prof.a profa professora",
        ("doctor", "m"): "doutor dr dr.o", ("doctor", "f"): "doutora dr.a dra", ("doctor", ""): "ph.d phd",
        ("master", "m"): "me. mestre", ("master", "f"): "ma. mestra", ("master", ""): "m.sc msc",
        ("specialist", ""): "esp", ("courtesy", "m"): "sr", ("courtesy", "f"): "sr.a sra",
    }


def test_a_word_that_is_also_a_possessive_is_no_title():
    assert "seu" not in names.TITLES and "sua" not in names.TITLES


# ── dates ────────────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("language", sorted(LANGUAGES))
def test_every_language_has_the_seven_weekdays_and_the_twelve_months_in_order(language):
    weekdays = [fold(name).removesuffix("-feira") for name in WEEKDAY_NAMES[language]]
    months = [fold(name) for name in MONTH_NAMES[language]]
    assert [WEEKDAYS[name] for name in weekdays] == list(range(7))
    assert [MONTHS[name] for name in months] == list(range(1, 13))


def test_the_names_are_the_ones_people_write():
    monday = datetime.date(2024, 1, 1)
    for day in range(7):
        assert WEEKDAY_NAMES["en"][day] == (monday + datetime.timedelta(days=day)).strftime("%A")
        assert WEEKDAY_CODES[day] == WEEKDAY_NAMES["en"][day][:3].lower()
    assert MONTH_NAMES["en"] == tuple(datetime.date(2024, month, 1).strftime("%B") for month in range(1, 13))
    assert WEEKDAY_NAMES["pt"] == ("segunda-feira", "terça-feira", "quarta-feira", "quinta-feira", "sexta-feira",
                                   "sábado", "domingo")
    assert WEEKDAY_NAMES["es"] == ("lunes", "martes", "miércoles", "jueves", "viernes", "sábado", "domingo")
    assert MONTH_NAMES["pt"] == ("janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto",
                                 "setembro", "outubro", "novembro", "dezembro")
    assert MONTH_NAMES["es"] == ("enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto",
                                 "septiembre", "octubre", "noviembre", "diciembre")
    assert set(WEEKDAY_NAMES) == set(MONTH_NAMES) == LANGUAGES


def test_the_short_months_are_apart_from_the_words_they_could_be():
    full = {fold(name) for names_of in MONTH_NAMES.values() for name in names_of}
    assert {word: number for word, number in MONTHS.items() if word not in full} == {
        "setiembre": 9, "jan": 1, "ene": 1, "feb": 2, "fev": 2, "mar": 3, "abr": 4, "apr": 4, "mai": 5, "jun": 6,
        "jul": 7, "aug": 8, "sep": 9, "sept": 9, "oct": 10, "nov": 11, "dec": 12, "dic": 12}
    assert dict(MONTHS_AFTER_DE) == {"ago": 8, "set": 9, "out": 10, "dez": 12}
    assert not set(MONTHS) & set(MONTHS_AFTER_DE)
    assert len(WEEKDAYS) == 7 * 3 - 2, "sábado and domingo are written alike in two languages"


# ── numbers ──────────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("language, words", [("pt", 60 + 2 * 5 + 4), ("en", 60 + 4 * 9), ("es", 60 + 5)])
def test_every_number_from_0_to_59_has_its_words(language, words):
    assert set(NUMBER_WORDS) == LANGUAGES
    assert set(NUMBER_WORDS[language].values()) == set(range(60))
    assert len(NUMBER_WORDS[language]) == words


@pytest.mark.parametrize("language, number, words", [
    ("pt", 0, "zero"), ("pt", 1, "um|uma"), ("pt", 2, "dois|duas"), ("pt", 3, "tres"), ("pt", 10, "dez"),
    ("pt", 14, "catorze|quatorze"), ("pt", 16, "dezasseis|dezesseis"), ("pt", 17, "dezassete|dezessete"),
    ("pt", 19, "dezanove|dezenove"), ("pt", 20, "vinte"), ("pt", 21, "vinte e um|vinte e uma"),
    ("pt", 32, "trinta e dois|trinta e duas"), ("pt", 45, "quarenta e cinco"), ("pt", 59, "cinquenta e nove"),
    ("en", 0, "zero"), ("en", 11, "eleven"), ("en", 21, "twenty one|twenty-one"), ("en", 40, "forty"),
    ("en", 59, "fifty nine|fifty-nine"),
    ("es", 0, "cero"), ("es", 1, "una|uno"), ("es", 11, "once"), ("es", 16, "dieciseis"), ("es", 20, "veinte"),
    ("es", 21, "veintiuna|veintiuno"), ("es", 25, "veinticinco"), ("es", 29, "veintinueve"),
    ("es", 31, "treinta y una|treinta y uno"), ("es", 59, "cincuenta y nueve"),
])
def test_a_number_is_said_in_both_genders_and_both_spellings(language, number, words):
    assert sorted(word for word, said in NUMBER_WORDS[language].items() if said == number) == words.split("|")


# ── how a reader is written ──────────────────────────────────────────────────────────────────


def test_a_reader_takes_groups_and_adds_its_own_words():
    opening = courtesy.GREETING_PT | courtesy.THANKS_PT | frozenset({"prezados"})
    assert opening == {"oi", "ola", "obrigado", "obrigada", "prezados"}
    assert isinstance(opening, frozenset) and fold("Olá") in opening
    assert courtesy.GREETING_PT == {"oi", "ola"}, "the group is as it was"
