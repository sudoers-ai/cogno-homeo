"""The small readers of the common vocabulary: what each answers, and that none of them raises."""

from __future__ import annotations

import enum
import math
import sys
import unicodedata
from decimal import Decimal
from http import HTTPStatus
from types import SimpleNamespace

import pytest

from cogno_homeo.vocabulary.failures import http_status
from cogno_homeo.vocabulary.figures import finite, is_finite
from cogno_homeo.vocabulary.language import language_family
from cogno_homeo.vocabulary.switches import OFF, ON, read_switch
from cogno_homeo.vocabulary.text import fold


class Refuses:
    """An object that raises whatever it is asked, as an unbound proxy does."""

    def __getattribute__(self, name: str) -> object:
        raise RuntimeError("asked")

    def __bool__(self) -> bool:
        raise RuntimeError("asked")

    __str__ = __float__ = __int__ = __len__ = __hash__ = __bool__  # type: ignore[assignment]


class FloatThatRefuses(float):
    def __float__(self) -> float:
        raise RuntimeError("asked")


def test_a_value_that_refuses_every_question_makes_no_function_raise():
    refuses = Refuses()
    assert fold(refuses) == language_family(refuses) == ""  # type: ignore[arg-type]
    assert read_switch(refuses, "ask") == "ask"
    assert finite(refuses) is None and finite(FloatThatRefuses(2.0)) is None and is_finite(refuses) is False
    assert http_status(refuses) is None
    assert http_status(failed(status_code=refuses, response=answered(502))) == 502


NO_TEXT = [None, 0, 5, 1.5, True, b"pt", ["pt"], {"pt": 1}, object()]
NO_TEXT_IDS = [type(value).__name__ for value in NO_TEXT]


# ── fold ─────────────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("written, folded", [
    ("José", "jose"), ("JOSÉ", "jose"), ("Jose\u0301", "jose"), ("ção", "cao"), ("Señora", "senora"),
    ("STRASSE", "strasse"), ("Straße", "strasse"), ("𝐀", "a"), ("ﬁm", "fim"), ("Prof.ª", "prof.a"),
    ("łódź", "łodz"), ("Имя", "имя"), ("Terça-Feira", "terca-feira"), ("  Oi ", "  oi "), ("", ""),
])
def test_two_spellings_of_a_word_fold_to_one(written, folded):
    assert fold(written) == folded


def test_the_fold_of_every_character_is_decompose_then_drop_the_marks_then_casefold_and_is_final():
    """Every code point there is, the surrogates included. The order is the contract: casefold first gives
    another answer for the compatibility capitals."""
    not_final, another = [], []
    for point in range(sys.maxunicode + 1):
        char = chr(point)
        folded = fold(char)
        if fold(folded) != folded:
            not_final.append(hex(point))
        decomposed = unicodedata.normalize("NFKD", char)
        if folded != "".join(c for c in decomposed if not unicodedata.combining(c)).casefold():
            another.append(hex(point))
    assert (not_final, another) == ([], [])


@pytest.mark.parametrize("value", NO_TEXT, ids=NO_TEXT_IDS)
def test_what_is_no_text_folds_to_nothing(value):
    assert fold(value) == ""


# ── language_family ──────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("code, family", [
    ("pt", "pt"), ("pt-BR", "pt"), ("pt_BR", "pt"), (" PT ", "pt"), ("PT-br", "pt"), ("\tes-419\n", "es"),
    ("en.UTF-8", "en"), ("spa", "spa"), ("zh-Hans-CN", "zh"), ("tlh", "tlh"), ("pt BR", "pt"),
    ("", ""), ("   ", ""), ("-BR", ""), ("_", ""), ("419", ""), ("1pt", ""),
    ("рт", ""), ("日本", ""), ("ελ", ""), ("ｐｔ", ""), ("pté", "pt"),
])
def test_the_family_is_the_letters_before_anything_else(code, family):
    assert language_family(code) == family


@pytest.mark.parametrize("value", NO_TEXT, ids=NO_TEXT_IDS)
def test_what_is_no_text_has_no_language(value):
    assert language_family(value) == ""


# ── read_switch ──────────────────────────────────────────────────────────────────────────────


def test_no_word_turns_a_setting_both_on_and_off():
    assert ON == {"1", "true", "yes", "on"}
    assert OFF == {"0", "false", "no", "off"}
    assert not ON & OFF


@pytest.mark.parametrize("default", [True, False, None, "ask"])
@pytest.mark.parametrize("dress", [str, str.upper, str.title, "  {}\n".format], ids=["as is", "upper", "title", "spaces"])
def test_a_word_of_either_list_wins_over_any_default(default, dress):
    assert all(read_switch(dress(word), default) is True for word in ON)
    assert all(read_switch(dress(word), default) is False for word in OFF)


def test_a_bool_is_itself():
    assert read_switch(True, False) is True
    assert read_switch(False, True) is False


@pytest.mark.parametrize("value", ["", "  ", "maybe", "sim", "y", "2", "truee", 1, 0, 1.0, None, [], b"on"],
                         ids=lambda value: type(value).__name__ + (f" {value}" if isinstance(value, str) else ""))
def test_anything_else_is_the_default_itself(value):
    """Also the numbers 1 and 0: the ``1`` that is a switch is the word."""
    default = object()
    assert read_switch(value, default) is default


# ── finite ───────────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("value, number", [
    (0, 0.0), (7, 7.0), (-3, -3.0), (1.5, 1.5), (-0.0, 0.0), (5e-324, 5e-324), (sys.float_info.max,) * 2,
    (2 ** 1023, 2.0 ** 1023), (HTTPStatus.OK, 200.0),
])
def test_a_finite_number_is_a_float(value, number):
    read = finite(value)
    assert read == number and type(read) is float
    assert is_finite(value) is True


@pytest.mark.parametrize("value", [
    True, False, None, "", "1", "nan", b"1", math.nan, math.inf, -math.inf, 2 ** 1024, -(10 ** 400), 1 + 0j, [1],
    Decimal("1.5"), object(),
], ids=lambda value: type(value).__name__)
def test_what_is_no_finite_number_is_none(value):
    """Zero is a number and «no number» is not zero."""
    assert finite(value) is None
    assert is_finite(value) is False


# ── http_status ──────────────────────────────────────────────────────────────────────────────


def failed(**attributes: object) -> Exception:
    error = RuntimeError("503 for https://example.com/?key=not-to-be-read")
    for name, value in attributes.items():
        setattr(error, name, value)
    return error


def answered(status: object) -> SimpleNamespace:
    return SimpleNamespace(status_code=status)


def aws(status: object) -> "dict[str, object]":
    return {"Error": {"Code": "Throttling"}, "ResponseMetadata": {"HTTPStatusCode": status}}


@pytest.mark.parametrize("error, status", [
    (failed(status_code=429), 429),
    (failed(response=answered(502)), 502),
    (failed(response=aws(400)), 400),
    (failed(status_code=429, response=answered(502)), 429),
    (failed(status_code=None, response=answered(502)), 502),
    (failed(status_code="429", response=aws(400)), 400),
    (failed(status_code=True, response=answered(502)), 502),
], ids=["its own", "of its response", "of an aws answer", "its own comes first", "an empty one is passed over",
        "a text is passed over", "a bool is passed over"])
def test_the_status_is_read_from_each_place(error, status):
    assert http_status(error) == status


@pytest.mark.parametrize("wrong", [None, "502", 502.0, True, False, [502], b"502"],
                         ids=lambda value: type(value).__name__)
def test_only_a_whole_number_is_a_status(wrong):
    for error in (failed(status_code=wrong), failed(response=answered(wrong)), failed(response=aws(wrong))):
        assert http_status(error) is None


@pytest.mark.parametrize("error", [
    failed(), failed(response=None), failed(response={}), failed(response={"ResponseMetadata": None}),
    failed(response="HTTP 502"), failed(response=[]), None, 503, "503", object(),
], ids=lambda error: type(error).__name__)
def test_an_error_with_no_answer_has_no_status_and_its_text_is_not_read(error):
    assert http_status(error) is None


def test_an_attribute_that_raises_does_not_hide_the_next_place():
    class Closed(Exception):
        response = answered(504)

        @property
        def status_code(self) -> int:
            raise RuntimeError("no request")

    class ClosedToo(Exception):
        @property
        def response(self) -> object:
            raise RuntimeError("no response")

    assert http_status(Closed()) == 504
    assert http_status(ClosedToo()) is None


def test_a_status_of_an_enumeration_comes_back_as_a_plain_number():
    class Own(enum.IntEnum):
        GONE = 410

    for error, status in ((failed(status_code=HTTPStatus.BAD_GATEWAY), 502), (failed(status_code=Own.GONE), 410)):
        assert http_status(error) == status and type(http_status(error)) is int
